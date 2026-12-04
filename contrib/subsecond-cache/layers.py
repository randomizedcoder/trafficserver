#!/usr/bin/env python3
#
#  Licensed to the Apache Software Foundation (ASF) under one
#  or more contributor license agreements.  See the NOTICE file
#  distributed with this work for additional information
#  regarding copyright ownership.  The ASF licenses this file
#  to you under the Apache License, Version 2.0 (the
#  "License"); you may not use this file except in compliance
#  with the License.  You may obtain a copy of the License at
#
#      http://www.apache.org/licenses/LICENSE-2.0
#
#  Unless required by applicable law or agreed to in writing, software
#  distributed under the License is distributed on an "AS IS" BASIS,
#  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
#  See the License for the specific language governing permissions and
#  limitations under the License.
"""Compare how quickly an origin update crosses a chain of loopback caches.

One origin serves its own clock on two paths that differ only in
Cache-Control. A chain of caches sits in front, and wrk pulls both paths
through the last cache. The origin stamps every response with X-Origin-Time,
so the last cache's log gives the staleness of each response a client
received.

The method and the default chain are those of the nginx prototype's layers
script. The caches here are Traffic Server; --chain can put the nginx
prototype at some positions, to show the two implementations working
together. --wan adds an illustrative one-way delay to each hop with a small
TCP relay, since loopback has none.
"""

from __future__ import annotations

import argparse
import asyncio
import contextlib
import json
import math
import re
import socket
import subprocess
import sys
import tempfile
import threading
import time
from pathlib import Path
from typing import Iterator, Optional

sys.path.insert(0, str(Path(__file__).resolve().parent / 'tests'))
from integration import Ats, Rule  # noqa: E402

WARMUP = 2
# Cache sites from the origin outwards, with the illustrative one-way delay in
# milliseconds of the hop towards the origin. The origin is in New York.
SITES = [('New York', 1), ('Chicago', 10), ('Los Angeles', 25), ('Sydney', 75), ('Melbourne', 6)]
MODES = {'off': 0, 'origin': 1, 'trusted': 2}
COLLAPSE = {
    'proxy.config.http.cache.open_write_fail_action': 5,
    'proxy.config.http.cache.max_open_write_retries': 100,
    'proxy.config.http.cache.max_open_read_retries': 100,
    'proxy.config.http.cache.open_read_retry_time': 10,
}


def free_port() -> int:
    with socket.socket() as sock:
        sock.bind(('127.0.0.1', 0))
        return sock.getsockname()[1]


async def relay(port: int, target: int, delay: float) -> None:
    """Forward TCP both ways, holding every chunk for the one-way delay."""
    loop = asyncio.get_running_loop()

    async def pump(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        try:
            while data := await reader.read(65536):
                loop.call_later(delay, writer.write, data)
        finally:
            loop.call_later(delay, writer.close)

    async def accept(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        try:
            up_reader, up_writer = await asyncio.open_connection('127.0.0.1', target)
        except OSError:
            writer.close()
            return
        await asyncio.gather(pump(reader, up_writer), pump(up_reader, writer), return_exceptions=True)

    await asyncio.start_server(accept, '127.0.0.1', port)


def start_relays(links: list[tuple[int, int, float]]) -> None:
    """Run one relay per delayed hop on a background event loop."""
    loop = asyncio.new_event_loop()
    for link in links:
        loop.run_until_complete(relay(*link))
    threading.Thread(target=loop.run_forever, daemon=True).start()


def policies(fine_ms: int) -> dict[str, str]:
    return {
        'second': 'max-age=1',
        'fine': f'max-age=0, max-age-ms={fine_ms}',
    }


@contextlib.contextmanager
def nginx(directory: Path, binary: str, port: int, body: str) -> Iterator[None]:
    (directory / 'logs').mkdir(parents=True)
    conf = directory / 'nginx.conf'
    conf.write_text(
        f"""
daemon off;
worker_processes 1;
pid nginx.pid;
error_log logs/error.log notice;
events {{ worker_connections 1024; }}
http {{
    log_format stamp '$msec $uri $sent_http_x_origin_time $upstream_cache_status';
    {body}
}}
"""
    )
    proc = subprocess.Popen([binary, '-p', str(directory), '-c', str(conf)])
    try:
        for _ in range(100):
            if proc.poll() is not None:
                raise RuntimeError(f'nginx exited, see {directory}/logs')
            try:
                with socket.create_connection(('127.0.0.1', port), 0.1):
                    break
            except OSError:
                time.sleep(0.03)
        else:
            raise TimeoutError(f'nginx startup: {directory}')
        yield
    finally:
        if proc.poll() is None:
            proc.terminate()
        proc.wait(timeout=10)


def origin_conf(port: int, paths: dict[str, str]) -> str:
    locations = '\n'.join(
        f"""
        location = /{name} {{
            add_header Cache-Control "{policy}";
            add_header X-Origin-Time $msec;
            return 200 "$msec\\n";
        }}"""
        for name, policy in paths.items()
    )
    return f"""
    access_log logs/access.log stamp;
    server {{
        listen 127.0.0.1:{port};
        default_type text/plain;
        {locations}
    }}"""


def nginx_cache_conf(port: int, upstream: int, mode: str, lock: bool) -> str:
    return f"""
    access_log logs/access.log stamp buffer=1m flush=500ms;
    proxy_cache_path cache keys_zone=layer:8m;
    upstream previous {{ server 127.0.0.1:{upstream}; keepalive 64; }}
    server {{
        listen 127.0.0.1:{port};
        location / {{
            proxy_pass http://previous;
            proxy_http_version 1.1;
            proxy_set_header Connection "";
            proxy_cache layer;
            proxy_cache_fine_time {mode};
            proxy_cache_fine_age_header on;
            {'proxy_cache_lock on;' if lock else ''}
        }}
    }}"""


@contextlib.contextmanager
def ats(directory: Path, prefix: Path, port: int, upstream: int, mode: str, lock: bool) -> Iterator[None]:
    records = {
        'proxy.config.http.cache.fine_time': MODES[mode],
        'proxy.config.http.cache.fine_age_header': 1,
    }
    if lock:
        records.update(COLLAPSE)
    server = Ats(prefix, directory, upstream, [Rule('', records)])
    server.port = port
    # The time the response left is the time the request arrived plus the time taken.
    server.log_format = '%<cqtq> %<ttms> %<cqup> %<{X-Origin-Time}psh> %<crc>'
    server.start()
    try:
        yield
    finally:
        server.stop()


def percentile(values: list[float], fraction: float) -> float:
    """Nearest-rank percentile of a sorted list."""
    return values[max(0, math.ceil(fraction * len(values)) - 1)]


Rows = dict[str, list[tuple[float, str]]]


def read_nginx_log(path: Path, begin: float, end: float) -> Rows:
    """Group log lines inside the measurement window by path name."""
    rows: Rows = {}
    for line in path.read_text().splitlines():
        stamp, uri, sent, _ = line.split()
        if begin <= float(stamp) < end:
            rows.setdefault(uri[1:], []).append((float(stamp), sent))
    return rows


def read_ats_log(path: Path, begin: float, end: float) -> Rows:
    rows: Rows = {}
    for line in path.read_text().splitlines():
        parts = line.split()
        if len(parts) != 5:
            continue
        stamp = float(parts[0]) + float(parts[1]) / 1000
        if begin <= stamp < end:
            rows.setdefault(parts[2].lstrip('/'), []).append((stamp, parts[3]))
    return rows


def summarise(name: str, policy: str, edge: list[tuple[float, str]], origin: list[tuple[float, str]], seconds: int) -> dict:
    lag = sorted((stamp - float(sent)) * 1000 for stamp, sent in edge if sent != '-')
    if not lag:
        raise RuntimeError(f'no responses measured for /{name}')
    return {
        'path': f'/{name}',
        'policy': policy,
        'responses': len(lag),
        'staleness_ms': {
            'mean': round(sum(lag) / len(lag), 1),
            'p50': round(percentile(lag, 0.50), 1),
            'p90': round(percentile(lag, 0.90), 1),
            'p99': round(percentile(lag, 0.99), 1),
            'max': round(lag[-1], 1),
        },
        'origin_requests_per_second': round(len(origin) / seconds, 1),
    }


def table(results: list[dict]) -> str:
    head = ('Path', 'Cache-Control', 'Responses', 'Mean', 'p50', 'p90', 'p99', 'Max', 'Origin req/s')
    lines = ['| ' + ' | '.join(head) + ' |', '|---|---|' + '---:|' * (len(head) - 2)]
    for r in results:
        s = r['staleness_ms']
        lines.append(
            '| '
            + ' | '.join(
                str(v)
                for v in (
                    f"`{r['path']}`",
                    f"`{r['policy']}`",
                    r['responses'],
                    s['mean'],
                    s['p50'],
                    s['p90'],
                    s['p99'],
                    s['max'],
                    r['origin_requests_per_second'],
                )
            )
            + ' |'
        )
    return '\n'.join(lines)


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument('--ats', required=True, type=Path, help='install prefix of the Traffic Server build with fine time')
    p.add_argument('--nginx', required=True, help='nginx binary for the origin')
    p.add_argument('--nginx-fine', help='nginx binary with fine time, for the nginx positions of --chain')
    p.add_argument('--layers', type=int, default=len(SITES), help='caches in the chain')
    p.add_argument('--chain', help='ats or nginx for each cache, origin side first, comma separated')
    p.add_argument('--wan', action='store_true', help='add an illustrative one-way delay to each hop')
    p.add_argument('--delays', help='one-way delay of each hop in ms, origin side first, comma separated; overrides --wan')
    p.add_argument('--seconds', type=int, default=10, help='measured duration')
    p.add_argument('--connections', type=int, default=4, help='wrk connections per path')
    p.add_argument('--fine-ms', type=int, default=100, help='max-age-ms on the fine path')
    p.add_argument(
        '--path',
        action='append',
        metavar='NAME=POLICY',
        help='replace the default paths; repeat for each path, for example --path "paired=max-age=1, max-age-ms=1000"',
    )
    p.add_argument('--modes', help='off, origin or trusted for each cache, origin side first, comma separated')
    p.add_argument('--lock', action='store_true', help='collapse concurrent requests for one object in every cache')
    p.add_argument('--output', type=Path)
    args = p.parse_args()
    if min(args.layers, args.seconds, args.connections, args.fine_ms) < 1:
        p.error('layers, seconds, connections and fine-ms must be positive')

    root = (args.output or Path(tempfile.mkdtemp(prefix='ats-layers-'))).resolve()
    root.mkdir(exist_ok=True)
    paths = policies(args.fine_ms)
    if args.path:
        paths = dict(item.split('=', 1) for item in args.path if '=' in item)
        if len(paths) != len(args.path) or not all(
            re.fullmatch(r'[a-z0-9-]+', name) and '"' not in policy for name, policy in paths.items()
        ):
            p.error('--path takes NAME=POLICY with a distinct lower-case name')
    # Only the first cache hears the origin directly.
    modes = ['origin'] + ['trusted'] * (args.layers - 1)
    if args.modes:
        modes = args.modes.split(',')
        if len(modes) != args.layers or not all(mode in MODES for mode in modes):
            p.error('--modes needs off, origin or trusted for each cache')
    kinds = ['ats'] * args.layers
    if args.chain:
        kinds = args.chain.split(',')
        if len(kinds) != args.layers or not all(kind in ('ats', 'nginx') for kind in kinds):
            p.error('--chain needs ats or nginx for each cache')
        if 'nginx' in kinds and not args.nginx_fine:
            p.error('--chain with nginx needs --nginx-fine')

    named = args.layers == len(SITES)
    names = [site for site, _ in SITES] if named else [f'cache {i}' for i in range(1, args.layers + 1)]
    if args.delays:
        try:
            delays = [float(d) for d in args.delays.split(',')]
        except ValueError:
            delays = []
        if len(delays) != args.layers or min(delays) < 0:
            p.error('--delays needs one non-negative value per cache')
    elif args.wan:
        if not named:
            p.error(f'--wan describes {len(SITES)} caches; use --delays')
        delays = [delay for _, delay in SITES]
    else:
        delays = [0.0] * args.layers

    # ports[0] is the origin. A delayed hop goes through a relay in front of the upstream.
    ports = [free_port() for _ in range(args.layers + 1)]
    upstreams = list(ports[:-1])
    links = []
    for i in range(args.layers):
        if delays[i] > 0:
            upstreams[i] = free_port()
            links.append((upstreams[i], ports[i], delays[i] / 1000))
    start_relays(links)

    print(f"{ports[0]:<6} origin{', New York' if named else ''}")
    for i in range(args.layers):
        print(f'{ports[i + 1]:<6} {names[i]:<12} {kinds[i]:<6} {modes[i]:<8} +{delays[i]:g} ms each way')
    print(f'results  {root}\n', flush=True)

    with contextlib.ExitStack() as stack:
        stack.enter_context(nginx(root / 'origin', args.nginx, ports[0], origin_conf(ports[0], paths)))
        for i in range(1, args.layers + 1):
            directory = root / f'cache{i}'
            if kinds[i - 1] == 'nginx':
                stack.enter_context(
                    nginx(
                        directory, args.nginx_fine, ports[i], nginx_cache_conf(ports[i], upstreams[i - 1], modes[i - 1], args.lock)
                    )
                )
            else:
                stack.enter_context(ats(directory, args.ats, ports[i], upstreams[i - 1], modes[i - 1], args.lock))

        begin = time.time() + WARMUP
        end = begin + args.seconds
        url = f'http://127.0.0.1:{ports[-1]}'
        load = []
        for name in paths:
            log = stack.enter_context((root / f'wrk-{name}.txt').open('w'))
            load.append(
                subprocess.Popen(
                    ['wrk', '-t1', f'-c{args.connections}', f'-d{WARMUP + args.seconds}s', f'{url}/{name}'], stdout=log, stderr=log
                )
            )
        if any(proc.wait() for proc in load):
            raise RuntimeError(f'wrk failed, see {root}/wrk-*.txt')
        time.sleep(3)  # let the buffered logs flush

    last = root / f'cache{args.layers}'
    if kinds[-1] == 'nginx':
        edge = read_nginx_log(last / 'logs/access.log', begin, end)
    else:
        edge = read_ats_log(last / 'var/log/fine.log', begin, end)
    origin = read_nginx_log(root / 'origin/logs/access.log', begin, end)
    results = [summarise(name, policy, edge.get(name, []), origin.get(name, []), args.seconds) for name, policy in paths.items()]
    for r in results:
        report = (root / f"wrk-{r['path'][1:]}.txt").read_text()
        errors = re.search(r'Non-2xx or 3xx responses: (\d+)', report)
        r['wrk_non_2xx'] = int(errors.group(1)) if errors else 0
    (root / 'summary.json').write_text(
        json.dumps(
            {
                'layers': args.layers,
                'seconds': args.seconds,
                'connections': args.connections,
                'delays_ms': delays,
                'modes': modes,
                'chain': kinds,
                'lock': args.lock,
                'results': results,
            },
            indent=2,
        )
    )
    print(
        f'Staleness in ms of responses leaving {names[-1]}, {args.seconds} s, '
        f'{args.connections} connections per path, {sum(delays):g} ms one way from the origin\n'
    )
    print(table(results))


if __name__ == '__main__':
    main()

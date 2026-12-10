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
"""Measure how closely in time a set of edge caches refresh one object.

Several edge caches sit side by side in front of one upstream, and wrk keeps
a request in flight at each edge, so an edge asks the upstream again as soon
as its copy expires. The upstream's log gives the arrival time of every such
request. What is reported is how many arrive within the same few
milliseconds, with and without lifetime jitter at the sender.

The upstream is a shield cache in front of the origin (--shield ats or
nginx), or the origin itself (--shield none), which then has to be an nginx
with cache_fine_jitter. The origin answers no-store until every edge is
being polled and then starts to send the policy, so the edges all store
their first copy at the same moment: the worst case, which is what a
publication, a purge or a restart produces.
"""

from __future__ import annotations

import argparse
import contextlib
import json
import subprocess
import sys
import tempfile
import time
from pathlib import Path
from typing import Iterator

sys.path.insert(0, str(Path(__file__).resolve().parent))
sys.path.insert(0, str(Path(__file__).resolve().parent / 'tests'))
from integration import Ats, Rule  # noqa: E402
from layers import COLLAPSE, MODES, free_port, nginx, percentile  # noqa: E402

HOLD = 2.0  # seconds of no-store before the origin starts to send the policy
SETTLE = 1.0  # seconds after that which are not measured
OBJECT = 'object'


def origin_conf(port: int, hold: Path, policy: str, jitter: str, www: Path | None = None) -> str:
    """With @a www the object is a file there, so it has an ETag and the caches validate it; without, each response
    is generated and has no validator, so every refresh is a full fetch."""
    if www is not None:
        return f"""
    access_log logs/access.log stamp;
    server {{
        listen 127.0.0.1:{port};
        default_type text/plain;
        root {www};
        location = /{OBJECT} {{
            if (-f {hold}) {{
                add_header Cache-Control "no-store";
            }}
            add_header Cache-Control "{policy}";
            {jitter}
        }}
    }}"""
    return f"""
    access_log logs/access.log stamp;
    server {{
        listen 127.0.0.1:{port};
        default_type text/plain;
        location = /{OBJECT} {{
            if (-f {hold}) {{
                add_header Cache-Control "no-store";
                return 200 "$msec\\n";
            }}
            add_header Cache-Control "{policy}";
            {jitter}
            return 200 "$msec\\n";
        }}
    }}"""


def nginx_cache_conf(port: int, upstream: int, mode: str, lock: bool, jitter: str) -> str:
    return f"""
    access_log logs/access.log stamp;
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
            proxy_cache_revalidate on;
            {'proxy_cache_lock on;' if lock else ''}
            {jitter}
        }}
    }}"""


@contextlib.contextmanager
def ats(directory: Path, prefix: Path, port: int, upstream: int, mode: str, lock: bool, percent: int, both: bool) -> Iterator[None]:
    records = {
        'proxy.config.http.cache.fine_time': MODES[mode],
        'proxy.config.http.cache.fine_age_header': 1,
        'proxy.config.http.cache.fine_jitter': percent,
        'proxy.config.http.cache.fine_jitter_both': int(both),
    }
    if lock:
        records.update(COLLAPSE)
    server = Ats(prefix, directory, upstream, [Rule('', records)])
    server.port = port
    server.log_format = '%<cqtq> %<ttms> %<cqup> %<{X-Origin-Time}psh> %<crc>'
    server.start()
    try:
        yield
    finally:
        server.stop()


def arrivals(path: Path, begin: float, end: float) -> list[float]:
    """Times of the requests for the object inside the measurement window. Both log formats start with the time and
    have the path third or second; Traffic Server logs it without the leading slash."""
    times = []
    for line in path.read_text().splitlines():
        parts = line.split()
        if len(parts) < 3 or OBJECT not in (part.lstrip('/') for part in parts[1:3]):
            continue
        stamp = float(parts[0])
        if begin <= stamp < end:
            times.append(stamp)
    return sorted(times)


def largest_group(times: list[float], width: float) -> int:
    """The most requests inside any window of @a width seconds."""
    best = first = 0
    for last, stamp in enumerate(times):
        while stamp - times[first] >= width:
            first += 1
        best = max(best, last - first + 1)
    return best


def summarise(times: list[float], seconds: int, window_ms: int) -> dict:
    if not times:
        raise RuntimeError('no requests reached the upstream of the edges')
    width = window_ms / 1000
    bins: dict[int, int] = {}
    for stamp in times:
        bins[int(stamp / width)] = bins.get(int(stamp / width), 0) + 1
    counts = sorted(bins.values())
    return {
        'requests': len(times),
        'requests_per_second': round(len(times) / seconds, 1),
        'largest_group': largest_group(times, width),
        'bins_with_requests': len(counts),
        'bin_p50': percentile([float(c) for c in counts], 0.50),
        'bin_p90': percentile([float(c) for c in counts], 0.90),
        'bin_p99': percentile([float(c) for c in counts], 0.99),
    }


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument('--ats', type=Path, help='install prefix of the Traffic Server build')
    p.add_argument('--nginx', required=True, help='nginx binary for the origin; with --shield none it needs cache_fine_jitter')
    p.add_argument('--nginx-fine', help='nginx binary with fine time, for nginx caches')
    p.add_argument('--shield', choices=('ats', 'nginx', 'none'), default='ats', help='the cache between origin and edges')
    p.add_argument('--edge', choices=('ats', 'nginx'), default='ats', help='what the edge caches are')
    p.add_argument('--edges', type=int, default=10, help='edge caches')
    p.add_argument('--jitter', type=int, default=0, help='percentage at the sender the edges hear; 0 is off')
    p.add_argument('--both', action='store_true', help='let the jitter raise lifetimes as well as lower them')
    p.add_argument('--fine-ms', type=int, default=500, help='max-age-ms the origin sends')
    p.add_argument('--seconds', type=int, default=10, help='measured duration')
    p.add_argument('--window-ms', type=int, default=10, help='width of the window in which requests are counted together')
    p.add_argument('--lock', action='store_true', help='collapse concurrent requests for the object in the shield')
    p.add_argument('--validator', action='store_true', help='give the object an ETag, so that refreshes are validations')
    p.add_argument('--output', type=Path)
    args = p.parse_args()
    if min(args.edges, args.seconds, args.fine_ms, args.window_ms) < 1 or not 0 <= args.jitter <= 50:
        p.error('edges, seconds, fine-ms and window-ms must be positive, and jitter from 0 to 50')
    if 'ats' in (args.shield, args.edge) and not args.ats:
        p.error('Traffic Server caches need --ats')
    if 'nginx' in (args.shield, args.edge) and not args.nginx_fine:
        p.error('nginx caches need --nginx-fine')

    root = (args.output or Path(tempfile.mkdtemp(prefix='fanout-'))).resolve()
    root.mkdir(parents=True, exist_ok=True)
    hold = root / 'hold'
    hold.write_text('')
    www = None
    if args.validator:
        www = root / 'www'
        www.mkdir(exist_ok=True)
        (www / OBJECT).write_text('object\n')
    policy = f'max-age=0, max-age-ms={args.fine_ms}'
    directive = f"cache_fine_jitter {args.jitter}%{' both' if args.both else ''};" if args.jitter else ''
    origin_port, shield_port = free_port(), free_port()
    edge_ports = [free_port() for _ in range(args.edges)]
    sender = origin_port if args.shield == 'none' else shield_port

    with contextlib.ExitStack() as stack:
        stack.enter_context(
            nginx(
                root / 'origin',
                args.nginx,
                origin_port,
                origin_conf(origin_port, hold, policy, directive if args.shield == 'none' else '', www),
            )
        )
        if args.shield == 'nginx':
            conf = nginx_cache_conf(shield_port, origin_port, 'origin', args.lock, directive)
            stack.enter_context(nginx(root / 'shield', args.nginx_fine, shield_port, conf))
        elif args.shield == 'ats':
            stack.enter_context(
                ats(root / 'shield', args.ats, shield_port, origin_port, 'origin', args.lock, args.jitter, args.both)
            )
        # An edge behind a shield hears a cache, so it takes the age it is given.
        mode = 'origin' if args.shield == 'none' else 'trusted'
        for index, port in enumerate(edge_ports):
            directory = root / f'edge{index}'
            if args.edge == 'nginx':
                stack.enter_context(nginx(directory, args.nginx_fine, port, nginx_cache_conf(port, sender, mode, False, '')))
            else:
                stack.enter_context(ats(directory, args.ats, port, sender, mode, False, 0, False))

        duration = int(HOLD + SETTLE + args.seconds + 1)
        load = []
        for index, port in enumerate(edge_ports):
            log = stack.enter_context((root / f'wrk-{index}.txt').open('w'))
            command = ['wrk', '-t1', '-c1', f'-d{duration}s', f'http://127.0.0.1:{port}/{OBJECT}']
            load.append(subprocess.Popen(command, stdout=log, stderr=log))
        time.sleep(HOLD)
        hold.unlink()
        begin = time.time() + SETTLE
        end = begin + args.seconds
        if any(proc.wait() for proc in load):
            raise RuntimeError(f'wrk failed, see {root}/wrk-*.txt')
        time.sleep(3)  # let the logs be written

    if args.shield == 'ats':
        log = root / 'shield/var/log/fine.log'
    else:
        log = root / ('origin' if args.shield == 'none' else 'shield') / 'logs/access.log'
    result = {
        'shield': args.shield,
        'edge': args.edge,
        'edges': args.edges,
        'policy': policy,
        'jitter_percent': args.jitter,
        'both': args.both,
        'lock': args.lock,
        'validator': args.validator,
        'seconds': args.seconds,
        'window_ms': args.window_ms,
        'edge_requests': summarise(arrivals(log, begin, end), args.seconds, args.window_ms),
        'origin_requests_per_second': round(len(arrivals(root / 'origin/logs/access.log', begin, end)) / args.seconds, 1),
    }
    (root / 'summary.json').write_text(json.dumps(result, indent=2))
    print(json.dumps(result, indent=2))


if __name__ == '__main__':
    main()

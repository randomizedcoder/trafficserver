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
"""Measure HLS segment discovery through a shield and an edge on loopback.

The origin, the publisher, the players, the load and the metrics are those of
the nginx prototype's workload, so the two sets of results can be compared.
Only the two caches differ: here they are Traffic Server.

    workload.py demo|bench --ats <prefix> --baseline <prefix> --nginx <binary>
                [--output <dir>] [--seconds N] [--players N] [--only <policy>]

The dates mode is a test, not a measurement: it runs the players once for each
row of DATE_ROWS, with the origin's Date field altered, and fails if the Date
changed what the caches did.

    workload.py dates --ats <prefix> --nginx <binary> [--output <dir>]
"""

from __future__ import annotations

import argparse
import concurrent.futures
import contextlib
import csv
import datetime
import email.utils
import http.client
import http.server
import json
import math
import random
import re
import shutil
import socket
import statistics
import subprocess
import sys
import tempfile
import threading
import time
import urllib.request
from pathlib import Path
from typing import Iterator, Optional

sys.path.insert(0, str(Path(__file__).resolve().parent / 'tests'))
from integration import Ats, Rule  # noqa: E402

POLICIES = {
    'zero': 'max-age=0',
    'second': 'max-age=1',
    'fine': 'max-age=0, max-age-ms=200',
    'background': 'max-age=0, max-age-ms=200, stale-while-revalidate=0, stale-while-revalidate-ms=200',
    # The shortest whole second window the plugin honours: it counts the second in progress as spent.
    'second-stale': 'max-age=1, stale-while-revalidate=3',
}
FINE_POLICIES = ('fine', 'background')
STALE_POLICIES = ('background', 'second-stale')
CLOCK = time.monotonic

# Requests for a playlist that another request is fetching wait for it instead of each going upstream.
COLLAPSE = {
    'proxy.config.http.cache.open_write_fail_action': 5,
    'proxy.config.http.cache.max_open_write_retries': 100,
    'proxy.config.http.cache.max_open_read_retries': 100,
    'proxy.config.http.cache.open_read_retry_time': 10,
}
# A fine age is made of intervals each cache measures itself, so the Date an origin sends must not
# change it. Each row runs the players against an origin whose Date is altered as 'date' says: None
# leaves it alone, ('offset', seconds) moves it, ('raw', text) replaces it and ('absent',) removes it.
# 'expected' bounds what the players saw:
#
#   hit_ratio_min, hit_ratio_max   share of playlist reloads the edge answered from its cache
#   age_ms_max                     largest Age-Ms on a playlist
#   discovery_p95_max_ms           publication to discovery, 95th percentile
#
# A cache that aged a response by its Date would reuse nothing in the rows with an old Date, and
# would label every playlist at least a second old.
REUSED = dict(hit_ratio_min=0.5, age_ms_max=999, discovery_p95_max_ms=1500)
DATE_ROWS = [
    dict(
        kind='positive',
        policy='fine',
        date=None,
        description="the origin's own Date: the edge reuses the playlist",
        expected=REUSED,
    ),
    dict(
        kind='positive',
        policy='fine',
        date=('offset', -3600),
        description='a Date an hour behind does not age the playlist',
        expected=REUSED,
    ),
    dict(
        kind='positive',
        policy='fine',
        date=('offset', 3600),
        description='a Date an hour ahead does not extend reuse',
        expected=REUSED,
    ),
    dict(
        kind='boundary',
        policy='fine',
        date=('offset', -1),
        description='a Date one second behind, five lifetimes, is still reused',
        expected=REUSED,
    ),
    dict(
        kind='corner',
        policy='fine',
        date=('raw', 'Thu, 01 Jan 1970 00:00:10 GMT'),
        description='a Date in 1970 does not age the playlist',
        expected=REUSED,
    ),
    dict(
        kind='corner',
        policy='fine',
        date=('raw', 'yesterday'),
        description='a Date that does not parse: reused as with one',
        expected=REUSED,
    ),
    dict(kind='corner', policy='fine', date=('absent',), description='no Date: reused as with one', expected=REUSED),
    dict(
        kind='negative',
        policy='zero',
        date=('offset', 3600),
        description='a Date an hour ahead does not make max-age=0 reusable',
        expected=dict(hit_ratio_max=0.0, discovery_p95_max_ms=1500),
    ),
]
LOG_FORMAT = '%<cqtq> %<ttms> %<cqup> %<pssc> %<crc> CFS %<{X-Player-Poll}cqh> %<{Age}psh> %<{Age-Ms}psh>'


def wait_until(deadline: float) -> None:
    time.sleep(max(0, deadline - CLOCK()))


def port() -> int:
    with socket.socket() as sock:
        sock.bind(('127.0.0.1', 0))
        return sock.getsockname()[1]


def encode(media: Path, count: int) -> None:
    subprocess.run(
        [
            'ffmpeg',
            '-nostdin',
            '-loglevel',
            'error',
            '-f',
            'lavfi',
            '-i',
            'testsrc2=size=160x90:rate=25',
            '-t',
            str(count),
            '-c:v',
            'mpeg2video',
            '-g',
            '25',
            '-sc_threshold',
            '1000000000',
            '-f',
            'segment',
            '-segment_time',
            '1',
            '-segment_format',
            'mpegts',
            str(media / '%05d.ts'),
        ],
        check=True,
    )
    if len(list(media.glob('*.ts'))) != count:
        raise RuntimeError('encoder did not produce one segment per second')


def publish(root: Path, media: Path, index: int) -> float:
    # Hard-link immutable segments before making their URIs discoverable.
    target = root / f'{index:05}.ts'
    target.hardlink_to(media / target.name)
    first = max(0, index - 5)
    text = ['#EXTM3U', '#EXT-X-VERSION:3', '#EXT-X-TARGETDURATION:1', f'#EXT-X-MEDIA-SEQUENCE:{first}']
    for seq in range(first, index + 1):
        text.extend(['#EXTINF:1.000,', f'{seq:05}.ts'])
    tmp = root / 'next.m3u8'
    tmp.write_text('\n'.join(text) + '\n')
    tmp.replace(root / 'live.m3u8')
    return CLOCK()


@contextlib.contextmanager
def nginx_origin(directory: Path, binary: str, locations: str) -> Iterator[int]:
    directory.mkdir()
    (directory / 'logs').mkdir()
    listen = port()
    conf = directory / 'nginx.conf'
    conf.write_text(
        f"""
daemon off;
worker_processes 1;
pid nginx.pid;
error_log logs/error.log notice;
events {{ worker_connections 1024; }}
http {{
    log_format events '$msec $uri $status';
    access_log logs/access.log events;
    server {{ listen 127.0.0.1:{listen}; {locations} }}
}}
"""
    )
    proc = subprocess.Popen([binary, '-p', str(directory), '-c', str(conf)])
    try:
        for _ in range(100):
            if proc.poll() is not None:
                raise RuntimeError(f'nginx exited: {directory}')
            try:
                with socket.create_connection(('127.0.0.1', listen), 0.1):
                    break
            except OSError:
                time.sleep(0.03)
        else:
            raise TimeoutError(f'nginx startup: {directory}')
        yield listen
    finally:
        if proc.poll() is None:
            proc.terminate()
        proc.wait(timeout=10)


@contextlib.contextmanager
def cache(
    directory: Path, prefix: Path, upstream: int, name: str, records: dict[str, int], stale: bool, hide_age_ms: bool = False
) -> Iterator[int]:
    """One Traffic Server cache. It reports its lookup result in an X-<name> response field."""
    rewrite = f'cond %{{SEND_RESPONSE_HDR_HOOK}}\nset-header X-{name} %{{CACHE}}\n'
    if hide_age_ms:
        rewrite += 'rm-header Age-Ms\n'
    plugins = ['@plugin=header_rewrite.so @pparam=rewrite.config']
    if stale:
        plugins.append('@plugin=stale_response.so @pparam=--max-memory-usage=268435456')
    server = Ats(prefix, directory, upstream, [Rule('', records, plugins=tuple(plugins))])
    server.files['rewrite.config'] = rewrite
    server.log_format = LOG_FORMAT
    server.start()
    try:
        yield server.port
    finally:
        server.stop()


def altered_date(date: tuple, received: str) -> Optional[str]:
    """The Date field value to send in place of the origin's, or None."""
    if date[0] == 'absent':
        return None
    if date[0] == 'raw':
        return date[1]
    moved = email.utils.parsedate_to_datetime(received) + datetime.timedelta(seconds=date[1])
    return email.utils.format_datetime(moved, usegmt=True)


class DateShim(http.server.BaseHTTPRequestHandler):
    """Forwards a GET to the origin and alters only the Date of the reply."""

    protocol_version = 'HTTP/1.1'

    def do_GET(self) -> None:
        upstream = http.client.HTTPConnection('127.0.0.1', self.server.origin, timeout=5)
        try:
            upstream.request(
                'GET', self.path, headers={name: value for name, value in self.headers.items() if name.lower() != 'connection'}
            )
            reply = upstream.getresponse()
            body = reply.read()
            fields = reply.getheaders()
        finally:
            upstream.close()
        # Not send_response(), which would add a Date of its own.
        self.send_response_only(reply.status)
        for name, value in fields:
            if name.lower() == 'date':
                value = altered_date(self.server.date, value)
            if value is not None and name.lower() != 'connection':
                self.send_header(name, value)
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, *args: object) -> None:
        pass


@contextlib.contextmanager
def date_shim(origin: int, date: tuple) -> Iterator[int]:
    shim = http.server.ThreadingHTTPServer(('127.0.0.1', 0), DateShim)
    shim.daemon_threads = True
    shim.origin = origin
    shim.date = date
    threading.Thread(target=shim.serve_forever, daemon=True).start()
    try:
        yield shim.server_address[1]
    finally:
        shim.shutdown()
        shim.server_close()


def player(number: int, url: str, start: float, stop: float, paced: bool, seed: int) -> tuple[list[tuple], int, list[tuple]]:
    wait_until(start + random.Random(seed + number).random())
    last = None
    buffer = 0.0
    playing = False
    previous = CLOCK()
    events = []

    def advance(now: float) -> float:
        nonlocal buffer, previous
        elapsed = now - previous if playing else 0.0
        stall = max(0.0, elapsed - buffer)
        buffer = max(0.0, buffer - elapsed)
        previous = now
        return stall

    poll = 0
    failed = 0
    polls = []
    while CLOCK() < stop:
        sent = CLOCK()
        poll += 1
        request_id = f'{number}-{poll}'
        request = urllib.request.Request(url + '/live.m3u8', headers={'X-Player-Poll': request_id})
        try:
            with urllib.request.urlopen(request, timeout=5) as reply:
                names = [n for n in reply.read().decode().splitlines() if n and not n.startswith('#')]
                status = reply.headers.get('X-Edge', '')
                age = reply.headers.get('Age-Ms', '')
        except OSError:
            # A reload that fails or times out is a result, so count it.
            failed += 1
            continue
        discovered = CLOCK()
        polls.append((status, age))
        if last is None:
            last = int(names[-3][:-3]) - 1
        fresh = [n for n in names if int(n[:-3]) > last]
        for name in fresh:
            seq = int(name[:-3])
            missed = seq - last - 1
            began = CLOCK()
            with urllib.request.urlopen(url + '/' + name, timeout=5) as reply:
                size = int(reply.headers['Content-Length'])
                received = 0
                while chunk := reply.read(4096):
                    received += len(chunk)
                    if paced:
                        wait_until(began + 0.75 * received / size)
                if received != size:
                    raise IOError('incomplete segment')
            done = CLOCK()
            stall = advance(done)
            if missed:
                buffer = 0.0
                playing = False
            before = buffer
            buffer += 1.0
            playing |= buffer >= 3
            events.append((number, seq, discovered, began, done, before, stall, missed, status, age, request_id))
            last = seq
        wait_until(sent + (1.0 if fresh else 0.5))
    return events, failed, polls


def percentile(values: list[float], fraction: float) -> Optional[float]:
    return sorted(values)[math.ceil(fraction * len(values)) - 1] if values else None


def run(
    args: argparse.Namespace,
    media: Path,
    out: Path,
    policy: str,
    paced: bool,
    loaded: bool,
    rep: int,
    mixed: bool = False,
    date: Optional[tuple] = None,
) -> dict:
    if (out / 'summary.json').exists():
        # Keep completed runs so an interrupted benchmark can resume.
        return json.loads((out / 'summary.json').read_text())
    shutil.rmtree(out, ignore_errors=True)
    out.mkdir(parents=True)
    root = out / 'media'
    root.mkdir()
    published = {i: publish(root, media, i) for i in range(6)}
    with contextlib.ExitStack() as stack:

        def origin(name: str, header: str, extra: str = '') -> int:
            return stack.enter_context(
                nginx_origin(
                    out / name,
                    args.nginx,
                    f"""
                root "{root}";
                location = /live.m3u8 {{ add_header Cache-Control "{header}"; {extra} }}
                location / {{ add_header Cache-Control "max-age=60"; }}
            """,
                )
            )

        if mixed and policy == 'second':
            # A response that claims a fine age the caches in front of it have no reason to believe.
            origin_port = origin('origin', 'max-age=1, max-age-ms=200', 'add_header Age 0; add_header Age-Ms 175;')
        else:
            origin_port = origin('origin', POLICIES[policy])
        if date is not None:
            origin_port = stack.enter_context(date_shim(origin_port, date))

        fine = policy in FINE_POLICIES and not mixed
        stale = policy in STALE_POLICIES and not mixed
        shield_records = dict(COLLAPSE)
        edge_records = dict(COLLAPSE)
        if fine:
            # Age-Ms is withheld unless enabled. The shield sends it to the edge, and the edge to the players.
            shield_records.update({'proxy.config.http.cache.fine_time': 1, 'proxy.config.http.cache.fine_age_header': 1})
            edge_records.update({'proxy.config.http.cache.fine_time': 2, 'proxy.config.http.cache.fine_age_header': 1})
        # In a mixed chain the shield is an unmodified build, outside the fine age trust boundary, and
        # the edge drops whatever Age-Ms comes through it.
        shield = stack.enter_context(
            cache(out / 'shield', args.baseline if mixed else args.ats, origin_port, 'Shield', shield_records, stale)
        )
        edge_port = stack.enter_context(cache(out / 'edge', args.ats, shield, 'Edge', edge_records, stale, hide_age_ms=mixed))
        edge = f'http://127.0.0.1:{edge_port}'

        start = CLOCK() + 0.2
        wall_start = time.time() + start - CLOCK()
        stop = start + args.warmup + args.seconds
        if loaded:
            log = stack.enter_context((out / 'wrk.txt').open('w'))
            load = subprocess.Popen(
                ['wrk', '-t2', '-c16', '--latency', f'-d{args.seconds + args.warmup}s', edge + '/live.m3u8'], stdout=log, stderr=log
            )

            def stop_load() -> None:
                if load.poll() is None:
                    load.terminate()
                load.wait()

            stack.callback(stop_load)
        with concurrent.futures.ThreadPoolExecutor(args.players) as pool:
            futures = [pool.submit(player, n, edge, start, stop, paced, rep * 100) for n in range(args.players)]
            for i in range(args.seconds + args.warmup):
                wait_until(start + i)
                published[i + 6] = publish(root, media, i + 6)
            results = [future.result() for future in futures]
            events = [event for found, _, _ in results for event in found]
            failed = sum(count for _, count, _ in results)
            polls = [poll for _, _, seen in results for poll in seen]
        if loaded and load.wait(timeout=10):
            raise RuntimeError('wrk failed; see wrk.txt')

    fields = 'player seq published discovered fetch_start complete buffer_s stall_s missed edge age_ms poll_id'
    with (out / 'events.csv').open('w') as f:
        writer = csv.writer(f)
        writer.writerow(fields.split())
        writer.writerows((n, seq, published[seq], *rest) for n, seq, *rest in events)
    selected = [e for e in events if start + args.warmup <= e[2] < stop]
    discovery = [(e[2] - published[e[1]]) * 1000 for e in selected]
    completion = [(e[4] - published[e[1]]) * 1000 for e in selected]
    window = (wall_start + args.warmup, wall_start + args.warmup + args.seconds)
    origin_gets = 0
    for line in (out / 'origin/logs/access.log').read_text().splitlines():
        stamp, uri, *_ = line.split()
        origin_gets += uri == '/live.m3u8' and window[0] <= float(stamp) < window[1]
    if not selected:
        raise RuntimeError('no measured segment discoveries')
    if mixed and any(e[9] or (policy == 'fine' and e[8] == 'hit-fresh') for e in selected):
        raise AssertionError('mixed path violated its whole-second fallback')
    # Allow a full target duration for discovery before the measurement ends.
    cohort = {seq for seq, stamp in published.items() if start + args.warmup <= stamp < stop - 1.0}
    before_end = {(e[0], e[1]) for e in events if e[1] in cohort and e[2] < stop}
    stats = dict(
        server='trafficserver',
        policy=policy,
        paced=paced,
        load=loaded,
        rep=rep,
        mixed=mixed,
        discoveries=len(selected),
        discovery_p50_ms=percentile(discovery, 0.5),
        discovery_p95_ms=percentile(discovery, 0.95),
        completion_p95_ms=percentile(completion, 0.95),
        buffer_p05_s=percentile([e[5] for e in selected], 0.05),
        stalled_player_seconds=sum(e[6] for e in selected),
        undiscovered_player_segments=args.players * len(cohort) - len(before_end),
        late_downloads=sum(e[6] > 0 for e in selected),
        missed=sum(e[7] for e in selected),
        failed_playlist_requests=failed,
        origin_playlist_gets_per_segment=origin_gets / args.seconds,
        playlist_reloads=len(polls),
        edge_hit_ratio=sum(s == 'hit-fresh' for s, _ in polls) / len(polls),
        age_ms_max=max((int(a) for _, a in polls if a), default=None),
        age_ms_missing=sum(not a for _, a in polls),
    )
    if loaded:
        report = (out / 'wrk.txt').read_text()
        rate = re.search(r'Requests/sec:\s+([\d.]+)', report)
        if rate is None:
            raise RuntimeError('missing wrk request rate')
        stats['wrk_requests_per_second'] = float(rate.group(1))
        stats['wrk_errors'] = [line.strip() for line in report.splitlines() if 'errors:' in line or 'Non-2xx' in line]
    events_in_order = sorted(selected, key=lambda e: e[2])
    sample = events_in_order[len(events_in_order) // 2]
    stats['sample'] = dict(
        player=sample[0],
        segment=sample[1],
        published=published[sample[1]],
        discovered=sample[2],
        fetch_start=sample[3],
        complete=sample[4],
        edge=sample[8],
        age_ms=sample[9],
        poll_id=sample[10],
    )
    (out / 'summary.json').write_text(json.dumps(stats, indent=2))
    # The caches are large and of no use once the run is summarised.
    for cache_dir in out.glob('*/var/cache'):
        shutil.rmtree(cache_dir, ignore_errors=True)
    print(json.dumps(stats), flush=True)
    return stats


def check_dates(args: argparse.Namespace, media: Path, root: Path) -> int:
    """Run every row of DATE_ROWS; return the number that failed."""
    failures = 0
    for number, row in enumerate(DATE_ROWS):
        stats = run(args, media, root / f'dates-{number}', row['policy'], False, False, 0, date=row['date'])
        expected = row['expected']
        wrong = []
        if stats['failed_playlist_requests']:
            wrong.append(f"{stats['failed_playlist_requests']} reloads failed")
        if stats['edge_hit_ratio'] < expected.get('hit_ratio_min', 0):
            wrong.append(f"hit ratio {stats['edge_hit_ratio']:.2f}")
        if stats['edge_hit_ratio'] > expected.get('hit_ratio_max', 1):
            wrong.append(f"hit ratio {stats['edge_hit_ratio']:.2f}")
        if 'age_ms_max' in expected:
            if stats['age_ms_missing']:
                wrong.append(f"{stats['age_ms_missing']} reloads without Age-Ms")
            elif stats['age_ms_max'] > expected['age_ms_max']:
                wrong.append(f"Age-Ms {stats['age_ms_max']}")
        if stats['discovery_p95_ms'] > expected['discovery_p95_max_ms']:
            wrong.append(f"discovery p95 {stats['discovery_p95_ms']:.0f} ms")
        failures += bool(wrong)
        print(
            f"{'FAIL' if wrong else 'ok'} - {row['kind']}: {row['description']}"
            f" (expected {expected}; hit ratio {stats['edge_hit_ratio']:.2f},"
            f" largest Age-Ms {stats['age_ms_max']}, discovery p95 {stats['discovery_p95_ms']:.0f} ms)"
            + (': ' + ', '.join(wrong) if wrong else ''),
            flush=True,
        )
    print(f'{len(DATE_ROWS) - failures} of {len(DATE_ROWS)} rows passed')
    return failures


def compare(root: Path) -> None:
    groups: dict[tuple, list[dict]] = {}
    for summary in sorted(root.glob('*/summary.json')):
        run_stats = json.loads(summary.read_text())
        key = tuple(run_stats[k] for k in ('policy', 'paced', 'load', 'mixed'))
        groups.setdefault(key, []).append(run_stats)
    metrics = (
        'discovery_p50_ms',
        'discovery_p95_ms',
        'completion_p95_ms',
        'buffer_p05_s',
        'stalled_player_seconds',
        'late_downloads',
        'undiscovered_player_segments',
        'failed_playlist_requests',
        'origin_playlist_gets_per_segment',
    )
    # Preserve paired per-run observations in the original summaries.
    with (root / 'comparison.csv').open('w') as stream:
        writer = csv.writer(stream)
        writer.writerow(('policy', 'paced', 'load', 'mixed', 'repetitions', *metrics))
        for key, repetitions in sorted(groups.items()):
            writer.writerow((*key, len(repetitions), *(statistics.median(r.get(m, 0) for r in repetitions) for m in metrics)))
    print(f"Comparison (median of per-run metrics): {root / 'comparison.csv'}")


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument('mode', choices=['demo', 'bench', 'dates'])
    p.add_argument('--ats', required=True, type=Path, help='install prefix of the build under test')
    p.add_argument('--baseline', type=Path, help='install prefix of an unmodified build; not used by dates')
    p.add_argument('--nginx', required=True, help='nginx binary for the origin')
    p.add_argument('--output', type=Path)
    p.add_argument('--seconds', type=int)
    p.add_argument('--players', type=int, default=20)
    p.add_argument('--only', action='append', help='run only this policy; can be repeated')
    args = p.parse_args()
    bench = args.mode == 'bench'
    if args.seconds is None:
        args.seconds = 60 if bench else 6
    args.warmup = 10 if bench else 2
    if args.seconds < 1 or args.players < 1:
        p.error('seconds and players must be positive')
    if args.mode != 'dates' and not args.baseline:
        p.error('--baseline is required')
    root = (args.output or Path(tempfile.mkdtemp(prefix='ats-hls-'))).resolve()
    root.mkdir(exist_ok=True)
    print(f'Results: {root}', flush=True)
    media = root / 'encoded'
    if not media.exists():
        media.mkdir()
        encode(media, 6 + args.seconds + args.warmup)
    if args.mode == 'dates':
        sys.exit(1 if check_dates(args, media, root) else 0)
    policies = [policy for policy in POLICIES if not args.only or policy in args.only]
    for rep in range(3 if bench else 1):
        for paced in [False, True] if bench else [False]:
            for loaded in [False, True] if bench else [False]:
                for policy in policies:
                    run(args, media, root / f'{policy}-{rep}-{int(paced)}-{int(loaded)}', policy, paced, loaded, rep)
    for policy in ('fine', 'second'):
        if not args.only or f'mixed-{policy}' in args.only:
            run(args, media, root / f'mixed-{policy}', policy, False, False, 0, mixed=True)
    compare(root)


if __name__ == '__main__':
    main()

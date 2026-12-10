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
"""Integration tests for millisecond cache freshness.

Every row runs against real traffic_server processes in private runroots, with
a scripted origin. Only the Python standard library is used, so the suite runs
without network access.

    integration.py --ats <install prefix> [--baseline <prefix>] [--workdir <dir>]
                   [--group <name>] [--row <text>] [--jobs N] [--debug]

Each row has a kind (positive, negative, boundary, corner), a description, the
steps to run and the expected outcome of each request among them.
"""

from __future__ import annotations

import argparse
import concurrent.futures
import dataclasses
import functools
import http.client
import http.server
import json
import os
import pathlib
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import threading
import time
from typing import Callable, Optional, Union

P, N, B, C = 'positive', 'negative', 'boundary', 'corner'
KINDS = (P, N, B, C)

ABSENT = 'absent'
Range = tuple[int, int]
Field = Union[None, str, int, Range]

# ----------------------------------------------------------------------------
# Origin
# ----------------------------------------------------------------------------


@dataclasses.dataclass
class Reply:
    """What the origin sends for one request to a path."""

    cc: Optional[str] = 'max-age=0, max-age-ms=400'
    status: int = 200
    headers: tuple[tuple[str, str], ...] = ()
    delay_ms: int = 0
    etag: Optional[str] = '"v1"'
    # Seconds added to the origin's clock for its Date, so that the origin can disagree with the caches; None sends no
    # Date at all.
    date_offset_s: Optional[int] = 0
    # A Date sent as this text, for values that are not a time the formatter can produce.
    date_raw: Optional[str] = None


@dataclasses.dataclass
class Seen:
    """One request as the origin saw it."""

    at: float
    headers: dict[str, str]


class Origin:
    """Serves each path from its own list of replies; the last one repeats."""

    def __init__(self) -> None:
        self.replies: dict[str, list[Reply]] = {}
        self.seen: dict[str, list[Seen]] = {}
        self.lock = threading.Lock()
        origin = self

        class Handler(http.server.BaseHTTPRequestHandler):
            protocol_version = 'HTTP/1.1'

            def do_GET(self) -> None:
                # The cache rewrites the first path segment, which names its configuration. What
                # follows names the row.
                key = self.path.split('/', 2)[-1]
                with origin.lock:
                    seen = origin.seen.setdefault(key, [])
                    seen.append(Seen(time.monotonic(), {k.lower(): v for k, v in self.headers.items()}))
                    number = len(seen)
                    replies = origin.replies.get(key) or [Reply(cc='no-store')]
                    reply = replies[min(number, len(replies)) - 1]
                if reply.delay_ms:
                    time.sleep(reply.delay_ms / 1000)
                body = b'' if reply.status == 304 else f'n={number}'.encode()
                # send_response would add a Date from the true clock.
                self.log_request(reply.status)
                self.send_response_only(reply.status)
                self.send_header('Server', self.version_string())
                if reply.date_raw is not None:
                    self.send_header('Date', reply.date_raw)
                elif reply.date_offset_s is not None:
                    self.send_header('Date', self.date_time_string(time.time() + reply.date_offset_s))
                if reply.cc is not None:
                    self.send_header('Cache-Control', reply.cc)
                if reply.etag is not None:
                    self.send_header('ETag', reply.etag)
                for name, value in reply.headers:
                    self.send_header(name, value)
                if reply.status != 304:
                    self.send_header('Content-Type', 'text/plain')
                    self.send_header('Content-Length', str(len(body)))
                self.end_headers()
                self.wfile.write(body)

            def log_message(self, *args: object) -> None:
                pass

        class Server(http.server.ThreadingHTTPServer):
            daemon_threads = True
            request_queue_size = 256

            def handle_error(self, request: object, client_address: object) -> None:
                # A cache closing an idle connection is not an error worth a traceback.
                pass

        self.server = Server(('127.0.0.1', 0), Handler)
        self.port = self.server.server_address[1]
        threading.Thread(target=self.server.serve_forever, daemon=True).start()

    def count(self, key: str) -> int:
        with self.lock:
            return len(self.seen.get(key, []))

    def stop(self) -> None:
        self.server.shutdown()
        self.server.server_close()


# ----------------------------------------------------------------------------
# Traffic Server
# ----------------------------------------------------------------------------


def free_port() -> int:
    with socket.socket() as s:
        s.bind(('127.0.0.1', 0))
        return s.getsockname()[1]


@dataclasses.dataclass
class Rule:
    """One remap rule: requests under /<name>/ go to <upstream>/<to>/ with these records."""

    name: str
    records: dict[str, int]
    to: Optional[str] = None
    upstream: Optional[int] = None
    plugins: tuple[str, ...] = ()


class Ats:
    """A traffic_server process in its own runroot."""

    def __init__(
        self,
        prefix: pathlib.Path,
        root: pathlib.Path,
        upstream: int,
        rules: list[Rule],
        records: Optional[dict[str, object]] = None,
        debug: Optional[str] = None,
    ) -> None:
        self.prefix = prefix
        self.root = root
        self.upstream = upstream
        self.rules = rules
        self.records = records or {}
        self.debug = debug
        self.port = free_port()
        self.process: Optional[subprocess.Popen[bytes]] = None
        # Further configuration files by name, and a log format in place of the one the rows read.
        self.files: dict[str, str] = {}
        self.global_plugins: list[str] = []
        self.log_format: Optional[str] = None

    def plugin_dir(self) -> pathlib.Path:
        found = next(self.prefix.joinpath('libexec').rglob('conf_remap.so'), None)
        if found is None:
            raise RuntimeError(f'conf_remap.so not found under {self.prefix}/libexec')
        return found.parent

    def write_config(self) -> None:
        etc = self.root / 'etc'
        if not etc.exists():
            source = self.prefix / 'etc' / 'trafficserver'
            if source.exists():
                shutil.copytree(source, etc)
            else:
                etc.mkdir(parents=True)
        (etc / 'body_factory' / 'default').mkdir(parents=True, exist_ok=True)
        for sub in ('var/log', 'var/run', 'var/cache', 'share'):
            (self.root / sub).mkdir(parents=True, exist_ok=True)

        layout = {
            'prefix': self.root,
            'exec_prefix': self.root,
            'bindir': self.prefix / 'bin',
            'sbindir': self.prefix / 'bin',
            'sysconfdir': etc,
            'datadir': self.root / 'share',
            'includedir': self.prefix / 'include',
            'libdir': self.prefix / 'lib',
            'libexecdir': self.plugin_dir(),
            'localstatedir': self.root / 'var',
            'runtimedir': self.root / 'var/run',
            'logdir': self.root / 'var/log',
            'cachedir': self.root / 'var/cache',
        }
        (self.root / 'runroot.yaml').write_text(''.join(f'{k}: {v}\n' for k, v in layout.items()))

        records: dict[str, object] = {
            'proxy.config.http.server_ports': str(self.port),
            'proxy.config.http.cache.http': 1,
            'proxy.config.http.cache.required_headers': 2,
            'proxy.config.http.insert_response_via_str': 0,
            'proxy.config.http.wait_for_cache': 1,
            'proxy.config.exec_thread.autoconfig.enabled': 0,
            'proxy.config.exec_thread.limit': 4,
            'proxy.config.log.max_secs_per_buffer': 1,
            # A nearly full disk would otherwise suspend the access log the rows read.
            'proxy.config.log.max_space_mb_headroom': 1,
            'proxy.config.diags.debug.enabled': 1 if self.debug else 0,
            'proxy.config.diags.debug.tags': self.debug or 'http_fine',
            'proxy.config.url_remap.remap_required': 1,
            'proxy.config.body_factory.template_sets_dir': str(etc / 'body_factory'),
        }
        records.update(self.records)
        (etc / 'records.yaml').write_text(records_yaml(records))

        lines = []
        for rule in self.rules:
            target = rule.to or rule.name
            upstream = rule.upstream or self.upstream
            # A rule without a name maps everything, whatever Host the previous hop sent.
            source = f'http://127.0.0.1:{self.port}/{rule.name}/' if rule.name else '/'
            to = f'http://127.0.0.1:{upstream}/' + (f'{target}/' if target else '')
            options = ''
            if rule.records:
                options += ' @plugin=conf_remap.so' + ''.join(f' @pparam={k}={v}' for k, v in rule.records.items())
            for plugin in rule.plugins:
                options += ' ' + plugin
            lines.append(f'map {source} {to}{options}')
            if rule.plugins:
                # stale_response as a remap plugin refetches the remapped URL through this proxy, so that URL
                # needs a rule of its own, with the same cache key and configuration.
                lines.append(f'map {to} {to}{options}')
        (etc / 'remap.config').write_text('\n'.join(lines) + '\n')
        (etc / 'storage.yaml').write_text('cache:\n  spans:\n    - name: disk-1\n      path: var/cache\n      size: 256M\n')
        (etc / 'plugin.config').write_text(''.join(f'{plugin}\n' for plugin in self.global_plugins))
        (etc / 'ip_allow.yaml').write_text(
            'ip_allow:\n  - apply: in\n    ip_addrs: 127.0.0.1\n    action: allow\n    methods: ALL\n'
        )
        # The control socket path would exceed the limit for a socket address in a deep work directory.
        (etc / 'jsonrpc.yaml').write_text('rpc:\n  enabled: false\n')
        for name, text in self.files.items():
            (etc / name).write_text(text)
        status = '%<cfs>' if self.has_fine_log() else '-'
        log_format = (self.log_format or '%<{X-Req}cqh> %<pssc> %<crc> CFS').replace('CFS', status)
        (etc / 'logging.yaml').write_text(
            "logging:\n"
            "  formats:\n"
            "    - name: fine\n"
            f"      format: '{log_format}'\n"
            "  logs:\n"
            "    - filename: fine\n"
            "      format: fine\n"
            "      mode: ascii\n"
        )

    def has_fine_log(self) -> bool:
        """Whether this build knows the cfs log field; a baseline build does not."""
        binary = (self.prefix / 'bin' / 'traffic_server').resolve()
        libraries = list(self.prefix.joinpath('lib').glob('libtsproxy*')) + [binary]
        return any(b'cache_fine_status' in path.read_bytes() for path in libraries if path.is_file())

    def start(self, wrapper: tuple[str, ...] = ()) -> None:
        self.write_config()
        environment = dict(os.environ, TS_RUNROOT=str(self.root))
        with open(self.root / 'var/log/stdout', 'ab') as out:
            self.process = subprocess.Popen(
                [*wrapper, str(self.prefix / 'bin' / 'traffic_server'), f'--run-root={self.root}'],
                cwd=self.root,
                env=environment,
                stdout=out,
                stderr=subprocess.STDOUT,
            )
        deadline = time.monotonic() + 60
        while time.monotonic() < deadline:
            if self.process.poll() is not None:
                raise RuntimeError(f'traffic_server exited with {self.process.returncode}; see {self.root}/var/log')
            try:
                with socket.create_connection(('127.0.0.1', self.port), timeout=0.2):
                    return
            except OSError:
                time.sleep(0.1)
        raise RuntimeError(f'traffic_server did not listen on {self.port}; see {self.root}/var/log')

    def stop(self) -> None:
        if self.process is None:
            return
        self.process.send_signal(signal.SIGTERM)
        try:
            self.process.wait(timeout=30)
        except subprocess.TimeoutExpired:
            self.process.kill()
            self.process.wait()
        self.process = None

    def log_lines(self) -> list[str]:
        path = self.root / 'var/log/fine.log'
        return path.read_text().splitlines() if path.exists() else []

    def counters(self) -> dict[str, int]:
        """The fine time metrics by their last name part; needs stats_over_http.so among the global plugins."""
        connection = http.client.HTTPConnection('127.0.0.1', self.port, timeout=30)
        try:
            connection.request('GET', '/_stats')
            metrics = json.loads(connection.getresponse().read())['global']
        finally:
            connection.close()
        return {name[len(COUNTER_PREFIX) :]: int(value) for name, value in metrics.items() if name.startswith(COUNTER_PREFIX)}


def records_yaml(flat: dict[str, object]) -> str:
    """Render dotted record names as the nested mapping records.yaml wants."""
    tree: dict[str, object] = {}
    for name, value in flat.items():
        node = tree
        parts = name.removeprefix('proxy.config.').split('.')
        for part in parts[:-1]:
            node = node.setdefault(part, {})  # type: ignore[assignment]
        node[parts[-1]] = value

    def render(node: dict[str, object], depth: int) -> list[str]:
        out = []
        for key, value in node.items():
            pad = '  ' * depth
            if isinstance(value, dict):
                out.append(f'{pad}{key}:')
                out.extend(render(value, depth + 1))
            elif isinstance(value, str):
                out.append(f"{pad}{key}: '{value}'")
            else:
                out.append(f'{pad}{key}: {value}')
        return out

    return 'records:\n' + '\n'.join(render(tree, 1)) + '\n'


# ----------------------------------------------------------------------------
# Rows
# ----------------------------------------------------------------------------


@dataclasses.dataclass
class Get:
    """Request the row's resource through the rule called @a rule on the server called @a server."""

    rule: str
    headers: tuple[tuple[str, str], ...] = ()
    server: str = 'main'


@dataclasses.dataclass
class Wait:
    ms: int
    # Then wait until this many ms into a second of the wall clock, so that a whole second Date sent next is at least
    # that far behind. Waiting in the test and not at the origin keeps the wait out of the request delay.
    into_second_ms: int = 0


@dataclasses.dataclass
class Burst:
    """Concurrent requests; each is checked against the same expected outcome."""

    rule: str
    count: int
    server: str = 'main'


@dataclasses.dataclass
class Expect:
    """Outcome of one request. A field left as None is not checked."""

    n: Union[None, int, Range] = None  # which origin response the body is
    status: int = 200
    age: Field = None
    age_ms: Field = None
    cfs: Optional[str] = None
    origin: Union[None, int, Range] = None  # origin requests for the row so far
    conditional: Optional[bool] = None  # whether the last origin request was a validation
    cc: Optional[dict[str, Field]] = None  # arguments of Cache-Control directives, by name
    cc_is: Optional[str] = None  # the whole Cache-Control field
    hit: Optional[bool] = None  # whether the server answered from its cache without asking upstream, by the logged crc


@dataclasses.dataclass
class Row:
    kind: str
    description: str
    origin: list[Reply]
    steps: list[Union[Get, Wait, Burst]]
    expected: list[Expect]
    timing: bool = True  # the outcome depends on waits, so a slow host can fail it


@dataclasses.dataclass
class Result:
    row: Row
    group: str
    failures: list[str]
    attempts: int = 1


def in_range(value: int, wanted: Union[int, Range]) -> bool:
    if isinstance(wanted, tuple):
        return wanted[0] <= value <= wanted[1]
    return value == wanted


def cache_control(fields: dict[str, list[str]]) -> dict[str, str]:
    """Directive arguments by lower-case name. For fields without quoted strings, which is all the origin here sends."""
    arguments = {}
    for member in ','.join(fields.get('cache-control', [])).split(','):
        name, _, argument = member.strip().partition('=')
        if name:
            arguments[name.lower()] = argument
    return arguments


def check_field(name: str, got: Optional[str], wanted: Field, failures: list[str], where: str) -> None:
    if wanted is None:
        return
    if wanted == ABSENT:
        if got is not None:
            failures.append(f'{where}: {name} is {got!r}, expected none')
        return
    if got is None:
        failures.append(f'{where}: no {name}, expected {wanted!r}')
        return
    if isinstance(wanted, str):
        if got != wanted:
            failures.append(f'{where}: {name} is {got!r}, expected {wanted!r}')
        return
    if not got.isdigit() or not in_range(int(got), wanted):
        failures.append(f'{where}: {name} is {got!r}, expected {wanted!r}')


class Runner:
    def __init__(self, origin: Origin, servers: dict[str, Ats]) -> None:
        self.origin = origin
        self.servers = servers
        self.sequence = 0
        self.lock = threading.Lock()
        self.logged: dict[str, tuple[Expect, str, Result]] = {}

    def next_id(self) -> int:
        with self.lock:
            self.sequence += 1
            return self.sequence

    def fetch(
        self, server: str, rule: str, key: str, headers: tuple[tuple[str, str], ...]
    ) -> tuple[int, dict[str, list[str]], str, str]:
        request_id = f'r{self.next_id()}'
        connection = http.client.HTTPConnection('127.0.0.1', self.servers[server].port, timeout=30)
        try:
            connection.request('GET', f'/{rule}/{key}', headers={'X-Req': request_id, **dict(headers)})
            response = connection.getresponse()
            body = response.read().decode()
            fields: dict[str, list[str]] = {}
            for name, value in response.getheaders():
                fields.setdefault(name.lower(), []).append(value)
            return response.status, fields, body, request_id
        finally:
            connection.close()

    def check(
        self, result: Result, where: str, expect: Expect, server: str, key: str, got: tuple[int, dict[str, list[str]], str, str]
    ) -> None:
        status, fields, body, request_id = got
        failures = result.failures

        if status != expect.status:
            failures.append(f'{where}: status {status}, expected {expect.status}')
        if expect.n is not None:
            served = int(body[2:]) if body.startswith('n=') and body[2:].isdigit() else -1
            if not in_range(served, expect.n):
                failures.append(f'{where}: body {body!r}, expected origin response {expect.n}')
        for name, wanted in (('age', expect.age), ('age-ms', expect.age_ms)):
            values = fields.get(name)
            if values is not None and len(values) > 1:
                failures.append(f'{where}: {name} sent {len(values)} times')
            check_field(name, values[0] if values else None, wanted, failures, where)
        if expect.cc is not None:
            arguments = cache_control(fields)
            for name, wanted in expect.cc.items():
                check_field(name, arguments.get(name), wanted, failures, where)
        if expect.cc_is is not None and ', '.join(fields.get('cache-control', [])) != expect.cc_is:
            failures.append(f"{where}: Cache-Control is {fields.get('cache-control')!r}, expected {expect.cc_is!r}")
        if expect.origin is not None and not in_range(self.origin.count(key), expect.origin):
            failures.append(f'{where}: origin saw {self.origin.count(key)} requests, expected {expect.origin}')
        if expect.conditional is not None:
            with self.origin.lock:
                last = self.origin.seen[key][-1].headers if self.origin.seen.get(key) else {}
            conditional = 'if-none-match' in last or 'if-modified-since' in last
            if conditional != expect.conditional:
                failures.append(f'{where}: last origin request conditional={conditional}, expected {expect.conditional}')
        if expect.cfs is not None or expect.hit is not None:
            with self.lock:
                self.logged[f'{server}:{request_id}'] = (expect, where, result)

    def run(self, group: str, index: int, row: Row, attempt: int) -> Result:
        result = Result(row, group, [], attempt)
        key = f'{group}-{index}-{attempt}'.replace(' ', '-')
        self.origin.replies[key] = row.origin
        expected = iter(row.expected)
        number = 0

        try:
            for step in row.steps:
                if isinstance(step, Wait):
                    time.sleep(step.ms / 1000)
                    while time.time() % 1 * 1000 < step.into_second_ms:
                        time.sleep(0.005)
                    continue
                number += 1
                expect = next(expected)
                if isinstance(step, Get):
                    got = self.fetch(step.server, step.rule, key, step.headers)
                    self.check(result, f'request {number}', expect, step.server, key, got)
                    continue
                with concurrent.futures.ThreadPoolExecutor(step.count) as pool:
                    futures = [pool.submit(self.fetch, step.server, step.rule, key, ()) for _ in range(step.count)]
                    burst = [future.result() for future in futures]
                for position, got in enumerate(burst):
                    self.check(result, f'request {number}.{position + 1}', expect, step.server, key, got)
        except (OSError, http.client.HTTPException) as error:
            result.failures.append(f'request {number}: {error!r}')
        return result

    def check_logs(self) -> None:
        """Compare the logged crc and cfs of every request that expected one. The log is written a second or so late."""
        deadline = time.monotonic() + 15
        seen: dict[str, tuple[str, str]] = {}
        while time.monotonic() < deadline:
            for name, server in self.servers.items():
                for line in server.log_lines():
                    parts = line.split()
                    if len(parts) == 4:
                        seen[f'{name}:{parts[0]}'] = (parts[2], parts[3])
            if all(key in seen for key in self.logged):
                break
            time.sleep(0.5)
        for key, (expect, where, result) in self.logged.items():
            crc, cfs = seen.get(key, (None, None))
            if expect.cfs is not None and cfs != expect.cfs:
                result.failures.append(f'{where}: cfs is {cfs!r}, expected {expect.cfs!r}')
            # A refresh hit asked upstream; only these were answered from the cache alone.
            hit = crc in ('TCP_HIT', 'TCP_MEM_HIT')
            if expect.hit is not None and (crc is None or hit != expect.hit):
                result.failures.append(f'{where}: crc is {crc!r}, expected {"a hit" if expect.hit else "not a hit"}')
        self.logged.clear()


def max_attempts(row: Row) -> int:
    return 3 if row.timing else 1


# ----------------------------------------------------------------------------
# Tables
# ----------------------------------------------------------------------------

FINE = 'max-age=0, max-age-ms=400'
FRESH_MS = (0, 399)
SLOW = 'max-age=0, max-age-ms=5000'  # long enough for a stored response to be a second old and still fresh
SECOND = 'max-age=0, max-age-ms=1000'
SECOND_BASE = 'max-age=60, max-age-ms=1000'
MATCH = (('If-None-Match', '"v1"'),)
AGED_200 = (('Age', '0'), ('Age-Ms', '200'))  # what an upstream cache sends with a response 200 ms old


def served(n: Union[int, Range], **fields: object) -> Expect:
    return Expect(n=n, **fields)  # type: ignore[arg-type]


def fallback_row(kind: str, description: str, cc: str, cfs: str, status: int = 200) -> Row:
    """A response whose companion does not apply is governed by its base directive, here max-age=1 or more."""
    return Row(
        kind,
        description,
        origin=[Reply(cc=cc, status=status)],
        steps=[Get('age'), Wait(500), Get('age')],
        expected=[served(1, status=status, age_ms=ABSENT, cfs=cfs), served(1, status=status, age_ms=ABSENT, origin=1)],
    )


GROUPS: dict[str, list[Row]] = {
    'basic': [
        Row(
            P,
            'a response is fresh inside its millisecond lifetime and refetched after it',
            origin=[Reply(cc=FINE)],
            steps=[Get('fine'), Wait(100), Get('fine'), Wait(600), Get('fine')],
            expected=[served(1, cfs='used', origin=1), served(1, cfs='used', origin=1), served(2, cfs='used', origin=2)],
        ),
        Row(
            P,
            'a companion above its base extends the lifetime past the base',
            origin=[Reply(cc='max-age=0, max-age-ms=1500')],
            steps=[Get('fine'), Wait(700), Get('fine'), Wait(1300), Get('fine')],
            expected=[served(1), served(1, origin=1), served(2, origin=2)],
        ),
        Row(
            P,
            'a companion below its base shortens the lifetime',
            origin=[Reply(cc='max-age=60, max-age-ms=400')],
            steps=[Get('fine'), Wait(100), Get('fine'), Wait(600), Get('fine')],
            expected=[served(1), served(1, origin=1), served(2, origin=2)],
        ),
        Row(
            P,
            's-maxage-ms governs a shared cache over the max-age pair',
            origin=[Reply(cc='max-age=60, max-age-ms=60000, s-maxage=0, s-maxage-ms=400')],
            steps=[Get('fine'), Wait(100), Get('fine'), Wait(600), Get('fine')],
            expected=[served(1, cfs='used'), served(1, origin=1), served(2, origin=2)],
        ),
        Row(
            P,
            'the companion is honoured in a targeted field',
            origin=[Reply(cc='max-age=60', headers=(('CDN-Cache-Control', 'max-age=0, max-age-ms=400'),))],
            steps=[Get('fine'), Wait(100), Get('fine'), Wait(600), Get('fine')],
            expected=[served(1, cfs='used'), served(1, origin=1), served(2, origin=2)],
        ),
        Row(
            B,
            'a zero millisecond lifetime is never fresh',
            origin=[Reply(cc='max-age=0, max-age-ms=0')],
            steps=[Get('fine'), Get('fine')],
            expected=[served(1, cfs='used'), served((1, 2), origin=2)],
            timing=False,
        ),
        Row(
            B,
            'a companion equal to its base behaves as the base',
            origin=[Reply(cc='max-age=1, max-age-ms=1000')],
            steps=[Get('fine'), Wait(300), Get('fine'), Wait(1200), Get('fine')],
            expected=[served(1, cfs='used'), served(1, origin=1), served(2, origin=2)],
        ),
        fallback_row(
            N,
            'a companion without its base is ignored: s-maxage-ms beside max-age',
            'max-age=60, s-maxage-ms=0',
            'fallback:companion',
        ),
        fallback_row(N, 'a companion with a fraction is ignored', 'max-age=60, max-age-ms=0.2', 'fallback:companion'),
        fallback_row(N, 'a companion with a unit is ignored', 'max-age=60, max-age-ms=200ms', 'fallback:companion'),
        fallback_row(N, 'a negative companion is ignored', 'max-age=60, max-age-ms=-1', 'fallback:companion'),
        fallback_row(N, 'a quoted companion is ignored', 'max-age=60, max-age-ms="0"', 'fallback:companion'),
        fallback_row(N, 'a companion without an argument is ignored', 'max-age=60, max-age-ms', 'fallback:companion'),
        fallback_row(N, 'a repeated companion is ignored', 'max-age=60, max-age-ms=0, max-age-ms=0', 'fallback:companion'),
        fallback_row(B, 'a sixteen digit companion is ignored', 'max-age=60, max-age-ms=1000000000000000', 'fallback:companion'),
        Row(
            C,
            'pairing does not cross fields: a companion in Cache-Control beside a targeted field',
            origin=[Reply(cc='max-age=0, max-age-ms=0', headers=(('CDN-Cache-Control', 'max-age=60'),))],
            steps=[Get('age'), Wait(500), Get('age')],
            expected=[served(1, age_ms=ABSENT, cfs='coarse'), served(1, age_ms=ABSENT, origin=1)],
        ),
        Row(
            C,
            'a longer directive name is not the companion',
            origin=[Reply(cc='max-age=60, max-age-msx=0')],
            steps=[Get('age'), Wait(500), Get('age')],
            expected=[served(1, age_ms=ABSENT, cfs='coarse'), served(1, origin=1)],
        ),
        Row(
            N,
            'a companion on a 404 is ignored and the base applies',
            origin=[Reply(cc='max-age=60, max-age-ms=0', status=404)],
            steps=[Get('negative'), Wait(500), Get('negative')],
            expected=[served(1, status=404, age_ms=ABSENT, cfs='fallback:policy'), served(1, status=404, age_ms=ABSENT, origin=1)],
        ),
        Row(
            N,
            'no-store with a pair is not stored',
            origin=[Reply(cc='no-store, max-age=0, max-age-ms=60000')],
            steps=[Get('fine'), Get('fine')],
            expected=[served(1, cfs='coarse'), served(2, origin=2)],
            timing=False,
        ),
    ],
    'exposure': [
        Row(
            P,
            'Age-Ms is sent with Age when configured, from one estimate',
            origin=[Reply(cc='max-age=0, max-age-ms=3000')],
            steps=[Get('age'), Wait(1200), Get('age')],
            expected=[served(1, age='0', age_ms=(0, 900), cfs='used'), served(1, age='1', age_ms=(1200, 1999), cfs='used')],
        ),
        Row(
            N,
            'Age-Ms is not sent unless configured',
            origin=[Reply(cc='max-age=0, max-age-ms=3000')],
            steps=[Get('fine'), Wait(200), Get('fine')],
            expected=[served(1, age_ms=ABSENT, cfs='used'), served(1, age='0', age_ms=ABSENT, cfs='used')],
        ),
        Row(
            N,
            'Age-Ms is not sent for a whole second entry',
            origin=[Reply(cc='max-age=60')],
            steps=[Get('age'), Wait(200), Get('age')],
            expected=[served(1, age_ms=ABSENT, cfs='coarse'), served(1, age_ms=ABSENT, cfs='coarse', origin=1)],
        ),
        Row(
            N,
            'an origin that sends Age has no fine age: the base applies',
            origin=[Reply(cc='max-age=60, max-age-ms=0', headers=(('Age', '0'),))],
            steps=[Get('age'), Wait(500), Get('age')],
            expected=[served(1, age_ms=ABSENT, cfs='fallback:age'), served(1, age_ms=ABSENT, origin=1)],
        ),
        Row(
            N,
            'an Age-Ms from an origin is neither used nor forwarded',
            origin=[Reply(cc='max-age=60, max-age-ms=0', headers=(('Age-Ms', '5'),))],
            steps=[Get('age'), Wait(500), Get('age')],
            expected=[served(1, age_ms=ABSENT, cfs='fallback:age'), served(1, age_ms=ABSENT, origin=1)],
        ),
        Row(
            C,
            'an upstream Age-Ms on a whole second response is not forwarded or stored',
            origin=[Reply(cc='max-age=60', headers=(('Age-Ms', '5'),))],
            steps=[Get('age'), Get('age')],
            expected=[served(1, age_ms=ABSENT, cfs='coarse'), served(1, age_ms=ABSENT, origin=1)],
            timing=False,
        ),
        Row(
            B,
            'the delay of a slow origin counts towards the age',
            origin=[Reply(cc='max-age=0, max-age-ms=3000', delay_ms=300)],
            steps=[Get('age'), Get('age')],
            expected=[served(1, age_ms=(300, 1500)), served(1, age_ms=(300, 2500), origin=1)],
        ),
    ],
    'trusted': [
        Row(
            P,
            'a trusted upstream cache gives the age: a consistent pair is deducted from the lifetime',
            origin=[Reply(cc='max-age=0, max-age-ms=1000', headers=(('Age', '0'), ('Age-Ms', '700')))],
            steps=[Get('trusted'), Wait(100), Get('trusted'), Wait(500), Get('trusted')],
            expected=[
                served(1, age='0', age_ms=(700, 999), cfs='used'),
                served(1, age_ms=(800, 999), origin=1),
                served(2, origin=2),
            ],
        ),
        Row(
            B,
            'a received age at the lifetime is stale on arrival',
            origin=[Reply(cc='max-age=0, max-age-ms=1000', headers=(('Age', '1'), ('Age-Ms', '1000')))],
            steps=[Get('trusted'), Get('trusted')],
            expected=[served(1, age='1', age_ms=(1000, 1999), cfs='used'), served(2, origin=2)],
            timing=False,
        ),
        Row(
            N,
            'an inconsistent pair gives no fine age: the base applies',
            origin=[Reply(cc='max-age=60, max-age-ms=0', headers=(('Age', '1'), ('Age-Ms', '999')))],
            steps=[Get('trusted'), Wait(300), Get('trusted')],
            expected=[served(1, age_ms=ABSENT, cfs='fallback:age'), served(1, age_ms=ABSENT, origin=1)],
        ),
        Row(
            N,
            'a trusted upstream that sends neither field is not an origin',
            origin=[Reply(cc='max-age=60, max-age-ms=0')],
            steps=[Get('trusted'), Wait(300), Get('trusted')],
            expected=[served(1, age_ms=ABSENT, cfs='fallback:age'), served(1, origin=1)],
        ),
        Row(
            N,
            'Age without Age-Ms from a trusted upstream gives no fine age',
            origin=[Reply(cc='max-age=60, max-age-ms=0', headers=(('Age', '0'),))],
            steps=[Get('trusted'), Wait(300), Get('trusted')],
            expected=[served(1, age_ms=ABSENT, cfs='fallback:age'), served(1, origin=1)],
        ),
        Row(
            B,
            'a received age beyond what Age can hold falls back',
            origin=[Reply(cc='max-age=60, max-age-ms=0', headers=(('Age', '999999999999'), ('Age-Ms', '999999999999999')))],
            steps=[Get('trusted')],
            expected=[served(1, age_ms=ABSENT, cfs='fallback:range')],
            timing=False,
        ),
        Row(
            P,
            'two caches in a chain: the edge counts the time spent in the shield',
            # No validator, so the edge cannot turn the new response at the shield into a 304 for itself.
            origin=[Reply(cc='max-age=0, max-age-ms=1500', etag=None)],
            steps=[
                Get('age'),
                Wait(700),
                Get('chain', server='edge'),
                Wait(300),
                Get('chain', server='edge'),
                Wait(900),
                Get('chain', server='edge'),
            ],
            expected=[
                served(1, cfs='used'),
                served(1, age='0', age_ms=(700, 999), cfs='used', origin=1),
                served(1, age='1', age_ms=(1000, 1499), cfs='used', origin=1),
                served(2, origin=2),
            ],
        ),
        Row(
            P,
            'a miss at the shield reaches the edge with a pair, so the edge has fine age',
            # No validator, as in the row above.
            origin=[Reply(cc='max-age=0, max-age-ms=800', etag=None)],
            steps=[Get('chain', server='edge'), Wait(200), Get('chain', server='edge'), Wait(900), Get('chain', server='edge')],
            expected=[served(1, age='0', age_ms=(0, 500), cfs='used'), served(1, cfs='used', origin=1), served(2, origin=2)],
        ),
        Row(
            C,
            'an edge with fine time off uses the base and passes Age-Ms through untouched',
            origin=[Reply(cc='max-age=0, max-age-ms=1500')],
            steps=[Get('age'), Get('chain-off', server='edge'), Get('chain-off', server='edge')],
            expected=[served(1), served(1, cfs='-', origin=1), served(1, cfs='-', origin=1)],
        ),
        Row(
            N,
            'an edge told its upstream is an origin refuses the pair a cache sends',
            origin=[Reply(cc='max-age=60, max-age-ms=30000')],
            steps=[Get('age'), Wait(100), Get('chain-origin', server='edge')],
            expected=[served(1), served(1, age_ms=ABSENT, cfs='fallback:age')],
        ),
        # Through a chain each cache counts its whole request delay, which holds the delays of the caches above it.
        # A loaded host only adds time, so these rows bound the age from below and the reuse from above.
        Row(
            P,
            'the shield counts the time the origin took to answer',
            origin=[Reply(cc=SLOW, delay_ms=100)],
            steps=[Get('age')],
            expected=[served(1, age='0', age_ms=(100, 199), cfs='used')],
        ),
        Row(
            P,
            'the edge counts the shield\'s age and its own delay, which holds the origin\'s again',
            origin=[Reply(cc=SLOW, delay_ms=100, etag=None)],
            steps=[Get('chain', server='edge')],
            expected=[served(1, age_ms=(200, 4999), cfs='used')],
        ),
        Row(
            P,
            'a Date an hour behind does not age the response: the edge reuses it inside its lifetime',
            origin=[Reply(cc='max-age=0, max-age-ms=500', etag=None, date_offset_s=-3600)],
            steps=[Get('chain', server='edge'), Wait(100), Get('chain', server='edge')],
            expected=[served(1, cfs='used'), served(1, age_ms=(100, 499), hit=True, origin=1)],
        ),
        Row(
            P,
            'a Date an hour ahead does not make the response younger: the edge reuses it inside its lifetime',
            origin=[Reply(cc='max-age=0, max-age-ms=500', etag=None, date_offset_s=3600)],
            steps=[Get('chain', server='edge'), Wait(100), Get('chain', server='edge')],
            expected=[served(1, cfs='used'), served(1, age_ms=(100, 499), hit=True, origin=1)],
        ),
        Row(
            B,
            'an edge age of 200 ms or more leaves less than 100 ms of a 300 ms lifetime: reused, then not',
            origin=[Reply(cc='max-age=0, max-age-ms=300', delay_ms=100, etag=None)],
            steps=[Get('chain', server='edge'), Get('chain', server='edge'), Wait(150), Get('chain', server='edge')],
            expected=[
                served(1, age_ms=(200, 4999), hit=False),
                served(1, age_ms=(200, 299), hit=True, origin=1),
                Expect(hit=False),
            ],
        ),
        Row(
            B,
            'a lifetime shorter than the age the edge counts: the edge forwards the next request',
            # The shield's own age is about 100 ms, inside the lifetime, so it stores and may reuse the response.
            origin=[Reply(cc='max-age=0, max-age-ms=150', delay_ms=100, etag=None)],
            steps=[Get('chain', server='edge'), Get('chain', server='edge')],
            expected=[served(1, age_ms=(200, 4999), hit=False), Expect(hit=False)],
            timing=False,
        ),
        Row(
            N,
            'an edge whose path has a cache with fine time off takes no fine age from it, applies the base and drops Age-Ms',
            # Configured as for an origin, the edge refuses any received Age-Ms, so the legacy cache cannot pass on a
            # stale one.
            origin=[Reply(cc='max-age=60, max-age-ms=200', etag=None)],
            steps=[Get('chain-legacy', server='edge'), Wait(300), Get('chain-legacy', server='edge')],
            expected=[
                served(1, age_ms=ABSENT, cfs='fallback:age'),
                served(1, age_ms=ABSENT, hit=True, origin=1),
            ],
        ),
        Row(
            C,
            'edge wrongly trusts a path with a legacy cache: time held there within the first second is hidden',
            # The legacy cache forwards the shield's Age-Ms unchanged. While its own whole second Age is still 0 the
            # pair is consistent, so the edge takes it and misses whatever time the legacy cache held the response.
            # Once that Age reaches 1 the pair disagrees and the edge falls back to the base. A known limit of mixed
            # paths, not a fault of the edge.
            origin=[Reply(cc='max-age=60, max-age-ms=200', etag=None)],
            steps=[
                Get('chain-legacy-trusted', server='edge'),
                Wait(1500),
                Get('chain-legacy-trusted', server='edge'),
            ],
            expected=[
                served(1, age='0', age_ms=(0, 999), cfs='used'),
                served(1, age=(1, 59), age_ms=ABSENT, cfs='fallback:age', origin=1),
            ],
        ),
        Row(
            B,
            'a Date truncated by 850 ms or more does not age the response: the edge reuses it inside its lifetime',
            # An age taken from this Date would be past the 500 ms lifetime on arrival.
            origin=[Reply(cc='max-age=0, max-age-ms=500', etag=None)],
            steps=[Wait(0, into_second_ms=850), Get('chain', server='edge'), Get('chain', server='edge')],
            expected=[served(1, cfs='used'), served(1, age_ms=(0, 499), hit=True, origin=1)],
        ),
        Row(
            C,
            'a Date in 1970 does not age the response: the edge reuses it inside its lifetime',
            origin=[Reply(cc='max-age=0, max-age-ms=500', etag=None, date_raw='Thu, 01 Jan 1970 00:00:10 GMT')],
            steps=[Get('chain', server='edge'), Get('chain', server='edge')],
            expected=[served(1, cfs='used'), served(1, age_ms=(0, 499), hit=True, origin=1)],
        ),
        Row(
            C,
            'a Date that does not parse: the fine age is counted as with one',
            origin=[Reply(cc='max-age=0, max-age-ms=500', etag=None, date_raw='yesterday')],
            steps=[Get('chain', server='edge'), Get('chain', server='edge')],
            expected=[served(1, cfs='used'), served(1, age_ms=(0, 499), hit=True, origin=1)],
        ),
        Row(
            C,
            'an origin that sends no Date: the fine age is counted as with one',
            origin=[Reply(cc=FINE, date_offset_s=None)],
            steps=[Get('age'), Wait(100), Get('age')],
            expected=[served(1, age_ms=(0, 399), cfs='used'), served(1, age_ms=(100, 399), hit=True, origin=1)],
        ),
    ],
    'validation': [
        Row(
            P,
            'a 304 gives the entry a new fine age',
            origin=[Reply(cc=FINE), Reply(cc=FINE, status=304)],
            steps=[Get('age'), Wait(600), Get('age'), Wait(100), Get('age'), Wait(600), Get('age')],
            expected=[
                served(1, cfs='used'),
                served(1, age='0', age_ms=(0, 300), cfs='used', origin=2, conditional=True),
                served(1, age_ms=(100, 399), origin=2),
                served(1, origin=3, conditional=True),
            ],
        ),
        Row(
            C,
            'a 304 that drops the companion leaves a whole second entry',
            origin=[Reply(cc=FINE), Reply(cc='max-age=60', status=304)],
            steps=[Get('age'), Wait(600), Get('age'), Wait(600), Get('age')],
            expected=[
                served(1, cfs='used'),
                served(1, age_ms=ABSENT, origin=2, conditional=True),
                served(1, age_ms=ABSENT, cfs='coarse', origin=2),
            ],
        ),
        Row(
            C,
            'a 304 that adds a companion makes a whole second entry fine',
            origin=[Reply(cc='max-age=0'), Reply(cc='max-age=0, max-age-ms=3000', status=304)],
            steps=[Get('age'), Get('age'), Wait(200), Get('age')],
            expected=[
                served(1, age_ms=ABSENT, cfs='coarse'),
                served(1, age_ms=(0, 500), cfs='used', origin=2, conditional=True),
                served(1, age_ms=(200, 1500), cfs='used', origin=2),
            ],
        ),
        Row(
            P,
            'a 304 answered from a stored response a second old says so in Age and Age-Ms',
            origin=[Reply(cc=SLOW)],
            steps=[Get('age'), Wait(1100), Get('age', headers=MATCH)],
            expected=[served(1, cfs='used'), Expect(status=304, age='1', age_ms=(1100, 1900), origin=1)],
        ),
        Row(
            N,
            'where Age-Ms is withheld a 304 from a stored response still carries Age',
            origin=[Reply(cc=SLOW)],
            steps=[Get('fine'), Wait(1100), Get('fine', headers=MATCH)],
            expected=[served(1), Expect(status=304, age='1', age_ms=ABSENT, origin=1)],
        ),
        Row(
            N,
            'with fine time off a 304 from a stored response is sent as before, without an age',
            origin=[Reply(cc='max-age=60')],
            steps=[Get('default'), Wait(1100), Get('default', headers=MATCH)],
            expected=[served(1), Expect(status=304, age=ABSENT, age_ms=ABSENT, origin=1)],
        ),
        Row(
            B,
            'a 304 from a stored response just received carries an age below one second',
            origin=[Reply(cc=SLOW)],
            steps=[Get('age'), Get('age', headers=MATCH)],
            expected=[served(1), Expect(status=304, age='0', age_ms=(0, 500), origin=1)],
        ),
        Row(
            P,
            'a 304 from an upstream cache with a consistent pair gives the entry that age',
            origin=[Reply(cc=SECOND, headers=AGED_200), Reply(cc=SECOND, status=304, headers=(('Age', '0'), ('Age-Ms', '100')))],
            steps=[Get('trusted'), Wait(900), Get('trusted'), Get('trusted')],
            expected=[
                served(1, age_ms=(200, 700), cfs='used'),
                served(1, age='0', age_ms=(100, 600), cfs='used', origin=2, conditional=True),
                served(1, age_ms=(100, 700), origin=2),
            ],
        ),
        Row(
            N,
            'a 304 from an upstream cache with no age does not renew the entry: it keeps the age it had',
            origin=[Reply(cc=SECOND, headers=AGED_200), Reply(cc=SECOND, status=304)],
            steps=[Get('trusted'), Wait(900), Get('trusted'), Get('trusted')],
            expected=[
                served(1, age_ms=(200, 700), cfs='used'),
                served(1, age='1', age_ms=(1100, 1900), cfs='kept', origin=2, conditional=True),
                served(1, age='1', age_ms=(1100, 1999), cfs='kept', origin=3, conditional=True),
            ],
        ),
        Row(
            N,
            'a 304 from an upstream cache with Age alone keeps the age the entry had',
            origin=[Reply(cc=SECOND, headers=AGED_200), Reply(cc=SECOND, status=304, headers=(('Age', '0'),))],
            steps=[Get('trusted'), Wait(900), Get('trusted')],
            expected=[
                served(1, age_ms=(200, 700), cfs='used'),
                served(1, age='1', age_ms=(1100, 1900), cfs='kept', origin=2, conditional=True),
            ],
        ),
        Row(
            C,
            'a 304 with no age for an entry whose base still allows reuse: the kept age governs, not the base',
            origin=[Reply(cc=SECOND_BASE, headers=AGED_200), Reply(cc=SECOND_BASE, status=304)],
            steps=[Get('trusted'), Wait(900), Get('trusted'), Wait(300), Get('trusted')],
            expected=[
                served(1, cfs='used'),
                served(1, age='1', age_ms=(1100, 1900), cfs='kept', origin=2, conditional=True),
                served(1, age='1', age_ms=(1400, 1999), origin=3, conditional=True),
            ],
        ),
        Row(
            C,
            'an edge that validates early against a shield takes the shield\'s age: the origin is asked once a lifetime',
            origin=[Reply(cc='max-age=2, max-age-ms=2000')],
            steps=[
                Get('chain-jitter', server='edge'),
                Wait(1000),
                Get('chain-jitter', server='edge'),
                Wait(700),
                Get('chain-jitter', server='edge'),
                Wait(700),
                Get('chain-jitter', server='edge'),
                Wait(1000),
                Get('chain-jitter', server='edge'),
                Wait(1100),
                Get('chain-jitter', server='edge'),
            ],
            expected=[
                served(1, origin=1),
                served(1, age='1', age_ms=(1000, 1699), origin=1),
                served(1, age='1', age_ms=(1700, 1999), origin=1),
                # The origin keeps its validator, so the body stays the first one; its request count shows the fetches.
                Expect(age='0', age_ms=(0, 999), origin=2),
                Expect(age='1', age_ms=(1000, 1999), origin=2),
                Expect(origin=3),
            ],
        ),
        Row(
            P,
            'a 200 on validation replaces the entry and its age',
            origin=[Reply(cc=FINE), Reply(cc=FINE, etag='"v2"')],
            steps=[Get('age'), Wait(600), Get('age'), Wait(100), Get('age')],
            expected=[served(1), served(2, age_ms=(0, 300), origin=2), served(2, age_ms=(100, 399), origin=2)],
        ),
    ],
    'off': [
        Row(
            P,
            'a fine entry read with fine time off is never fresh past its millisecond deadline',
            origin=[Reply(cc='max-age=60, max-age-ms=400')],
            steps=[Get('age'), Wait(100), Get('age-off'), Wait(600), Get('age-off')],
            expected=[
                served(1, cfs='used'),
                served(1, age_ms=ABSENT, cfs='-', origin=1),
                served(2, age_ms=ABSENT, cfs='-', origin=2),
            ],
        ),
        Row(
            C,
            'a fine entry whose base is shorter is governed by the base when fine time is off',
            origin=[Reply(cc='max-age=0, max-age-ms=60000')],
            steps=[Get('age'), Get('age-off')],
            expected=[served(1), served((1, 2), age_ms=ABSENT, origin=2)],
            timing=False,
        ),
        Row(
            N,
            'an entry stored with fine time off is a whole second entry when it is turned on',
            origin=[Reply(cc='max-age=60, max-age-ms=0')],
            steps=[Get('age-off'), Wait(300), Get('age')],
            expected=[served(1, cfs='-'), served(1, age_ms=ABSENT, cfs='coarse', origin=1)],
        ),
        Row(
            N,
            'an Age-Ms received with fine time on is not stored, so turning fine time off does not replay it',
            origin=[Reply(cc='max-age=60', headers=(('Age-Ms', '5'),))],
            steps=[Get('age'), Get('age-off')],
            expected=[served(1, age_ms=ABSENT), served(1, age_ms=ABSENT, origin=1)],
            timing=False,
        ),
    ],
    'request': [
        Row(
            P,
            'a request max-age-ms above the age is satisfied from the cache',
            origin=[Reply(cc='max-age=0, max-age-ms=5000')],
            steps=[Get('req'), Wait(600), Get('req', headers=(('Cache-Control', 'max-age=0, max-age-ms=3000'),))],
            expected=[served(1), served(1, origin=1)],
        ),
        Row(
            N,
            'a request max-age-ms below the age forces validation',
            origin=[Reply(cc='max-age=0, max-age-ms=5000')],
            steps=[Get('req'), Wait(600), Get('req', headers=(('Cache-Control', 'max-age=1, max-age-ms=300'),))],
            expected=[served(1), served((1, 2), origin=2)],
        ),
        Row(
            N,
            'a request min-fresh-ms above what remains forces validation',
            origin=[Reply(cc='max-age=0, max-age-ms=1500')],
            steps=[Get('req'), Wait(600), Get('req', headers=(('Cache-Control', 'min-fresh=0, min-fresh-ms=1200'),))],
            expected=[served(1), served((1, 2), origin=2)],
        ),
        Row(
            P,
            'a request min-fresh-ms below what remains is satisfied',
            origin=[Reply(cc='max-age=0, max-age-ms=5000')],
            steps=[Get('req'), Wait(300), Get('req', headers=(('Cache-Control', 'min-fresh=0, min-fresh-ms=1200'),))],
            expected=[served(1), served(1, origin=1)],
        ),
        Row(
            N,
            'a request companion without its base is ignored',
            origin=[Reply(cc='max-age=0, max-age-ms=5000')],
            steps=[Get('req'), Wait(600), Get('req', headers=(('Cache-Control', 'max-age-ms=300'),))],
            expected=[served(1), served(1, origin=1)],
        ),
        Row(
            C,
            'with request companions off the base alone applies, in milliseconds',
            origin=[Reply(cc='max-age=0, max-age-ms=5000')],
            steps=[
                Get('req-off'),
                Wait(600),
                Get('req-off', headers=(('Cache-Control', 'max-age=5, max-age-ms=300'),)),
                Wait(600),
                Get('req-off', headers=(('Cache-Control', 'max-age=1, max-age-ms=30000'),)),
            ],
            expected=[served(1), served(1, origin=1), served((1, 2), origin=2)],
        ),
        Row(
            B,
            'a request max-age=0 always validates',
            origin=[Reply(cc='max-age=0, max-age-ms=5000')],
            steps=[Get('req'), Get('req', headers=(('Cache-Control', 'max-age=0'),))],
            expected=[served(1), served((1, 2), origin=2)],
            timing=False,
        ),
    ],
    'collapse': [
        Row(
            P,
            'concurrent requests on an expired entry share few origin requests and none is served past the deadline',
            origin=[Reply(cc=FINE), Reply(cc=FINE, delay_ms=150)],
            steps=[Get('lock'), Wait(600), Burst('lock', 20)],
            expected=[served(1, cfs='used'), served(2, age_ms=(0, 399), origin=(2, 6))],
        ),
        Row(
            P,
            'concurrent requests on a fresh entry are all served from the cache',
            origin=[Reply(cc='max-age=0, max-age-ms=3000')],
            steps=[Get('lock'), Wait(100), Burst('lock', 20)],
            expected=[served(1), served(1, age_ms=(100, 2999), origin=1)],
        ),
    ],
    'stale': [
        Row(
            P,
            'inside the millisecond stale-while-revalidate window the stale response is served and refreshed behind it',
            origin=[Reply(cc='max-age=0, max-age-ms=400, stale-while-revalidate=0, stale-while-revalidate-ms=800')],
            steps=[Get('swr'), Wait(700), Get('swr'), Wait(300), Get('swr')],
            expected=[served(1, cfs='used', origin=1), served(1, age_ms=(700, 1199)), served(2, age_ms=(0, 399), origin=2)],
        ),
        Row(
            N,
            'past the millisecond stale-while-revalidate window the response is fetched before it is served',
            origin=[Reply(cc='max-age=0, max-age-ms=400, stale-while-revalidate=0, stale-while-revalidate-ms=800')],
            steps=[Get('swr'), Wait(1500), Get('swr')],
            expected=[served(1), served(2, age_ms=(0, 399), origin=2)],
        ),
        Row(
            B,
            'a zero millisecond window serves nothing stale',
            origin=[Reply(cc='max-age=0, max-age-ms=400, stale-while-revalidate=1, stale-while-revalidate-ms=0')],
            steps=[Get('swr'), Wait(600), Get('swr')],
            expected=[served(1), served(2, origin=2)],
        ),
        Row(
            N,
            'a window companion without its base opens no window',
            origin=[Reply(cc='max-age=0, max-age-ms=400, stale-while-revalidate-ms=5000')],
            steps=[Get('swr'), Wait(600), Get('swr')],
            expected=[served(1), served(2, origin=2)],
        ),
        Row(
            C,
            'must-revalidate closes the window whatever the companion says',
            origin=[
                Reply(cc='max-age=0, max-age-ms=400, stale-while-revalidate=0, stale-while-revalidate-ms=800, must-revalidate')
            ],
            steps=[Get('swr'), Wait(600), Get('swr')],
            expected=[served(1), served(2, origin=2)],
        ),
        Row(
            P,
            'inside the millisecond stale-if-error window a 503 from the origin gives the stale response',
            origin=[
                Reply(cc='max-age=0, max-age-ms=400, stale-if-error=0, stale-if-error-ms=5000'),
                Reply(cc='no-store', status=503),
            ],
            steps=[Get('swr'), Wait(600), Get('swr')],
            expected=[served(1), served(1, origin=(2, 3))],
        ),
        Row(
            N,
            'past the millisecond stale-if-error window a 503 from the origin is passed on',
            origin=[
                Reply(cc='max-age=0, max-age-ms=400, stale-if-error=0, stale-if-error-ms=300'),
                Reply(cc='no-store', status=503),
            ],
            steps=[Get('swr'), Wait(900), Get('swr')],
            expected=[served(1), Expect(status=503)],
        ),
        Row(
            C,
            'with fine time off the whole second window is applied as before',
            origin=[Reply(cc='max-age=1, stale-while-revalidate=4')],
            steps=[Get('swr-off'), Wait(2300), Get('swr-off'), Wait(700), Get('swr-off')],
            expected=[served(1, cfs='-', origin=1), served(1, age_ms=ABSENT), served(2, origin=2)],
        ),
    ],
    'default': [
        Row(
            N,
            'with every record at its default a companion changes nothing and no Age-Ms is sent',
            origin=[Reply(cc='max-age=60, max-age-ms=0')],
            steps=[Get('default'), Wait(300), Get('default')],
            expected=[served(1, age_ms=ABSENT, cfs='-'), served(1, age_ms=ABSENT, cfs='-', origin=1)],
        ),
        Row(
            C,
            'with every record at its default max-age=0 beside a long companion is stale at once',
            origin=[Reply(cc='max-age=0, max-age-ms=60000')],
            steps=[Get('default'), Get('default')],
            expected=[served(1, cfs='-'), served((1, 2), origin=2)],
            timing=False,
        ),
        Row(
            C,
            'with every record at its default an upstream Age-Ms is an unknown field and passes through',
            origin=[Reply(cc='max-age=60', headers=(('Age-Ms', '5'),))],
            steps=[Get('default')],
            expected=[served(1, age_ms='5', cfs='-')],
            timing=False,
        ),
        Row(
            P,
            'with every record at its default whole second freshness works as before',
            origin=[Reply(cc='max-age=1')],
            steps=[Get('default'), Wait(200), Get('default'), Wait(2300), Get('default')],
            expected=[served(1), served(1, origin=1), served(2, origin=2)],
        ),
    ],
    'jitter': [
        Row(
            P,
            'a forwarded response and a cache hit both carry a lowered lifetime, the base and the ages as they were',
            origin=[Reply(cc=FINE)],
            steps=[Get('jitter'), Get('jitter')],
            expected=[
                served(1, cc={'max-age': '0', 'max-age-ms': (360, 400)}, origin=1),
                served(1, cc={'max-age': '0', 'max-age-ms': (360, 400)}, age='0', age_ms=FRESH_MS, origin=1),
            ],
            timing=False,
        ),
        Row(
            P,
            'a stale window is lowered with the lifetime and its base is not',
            origin=[Reply(cc='max-age=0, max-age-ms=400, stale-while-revalidate=0, stale-while-revalidate-ms=1000')],
            steps=[Get('jitter')],
            expected=[
                served(
                    1,
                    cc={
                        'max-age': '0',
                        'max-age-ms': (360, 400),
                        'stale-while-revalidate': '0',
                        'stale-while-revalidate-ms': (900, 1000),
                    },
                )
            ],
            timing=False,
        ),
        Row(
            P,
            'the cache keeps the lifetime it received: fresh past the lowest value it sends, stale after its own',
            origin=[Reply(cc=FINE)],
            steps=[Get('jitter-half'), Wait(300), Get('jitter-half'), Wait(300), Get('jitter-half')],
            expected=[
                served(1, cc={'max-age-ms': (200, 400)}),
                served(1, cc={'max-age-ms': (200, 400)}, origin=1),
                served(2, origin=2),
            ],
        ),
        Row(
            P,
            'a 304 to a conditional client carries a lowered lifetime',
            origin=[Reply(cc=FINE)],
            steps=[Get('jitter'), Get('jitter', headers=(('If-None-Match', '"v1"'),))],
            expected=[served(1), Expect(status=304, cc={'max-age': '0', 'max-age-ms': (360, 400)}, origin=1)],
            timing=False,
        ),
        Row(
            N,
            "with the setting at 0 the field is the origin's",
            origin=[Reply(cc=FINE)],
            steps=[Get('fine'), Get('fine')],
            expected=[served(1, cc_is=FINE), served(1, cc_is=FINE, origin=1)],
            timing=False,
        ),
        Row(
            N,
            'a response without a companion is sent as received',
            origin=[Reply(cc='public, max-age=60')],
            steps=[Get('jitter'), Get('jitter')],
            expected=[served(1, cc_is='public, max-age=60'), served(1, cc_is='public, max-age=60', origin=1)],
            timing=False,
        ),
        Row(
            N,
            'a malformed companion is sent as received',
            origin=[Reply(cc='max-age=60, max-age-ms=0.4')],
            steps=[Get('jitter')],
            expected=[served(1, cc_is='max-age=60, max-age-ms=0.4')],
            timing=False,
        ),
        Row(
            B,
            'the largest percentage, without fine time: a forwarded response is lowered by up to half',
            origin=[Reply(cc=FINE)],
            steps=[Get('jitter-plain')],
            expected=[served(1, cc={'max-age': '0', 'max-age-ms': (200, 400)}, age_ms=ABSENT)],
            timing=False,
        ),
        Row(
            B,
            'both ways stays inside the percentage on either side',
            origin=[Reply(cc=FINE)],
            steps=[Get('jitter-both'), Get('jitter-both')],
            expected=[served(1, cc={'max-age-ms': (360, 440)}), served(1, cc={'max-age-ms': (360, 440)}, origin=1)],
            timing=False,
        ),
        Row(
            C,
            "the stored response is not changed: served again with the setting at 0 it is the origin's",
            origin=[Reply(cc=FINE)],
            steps=[Get('jitter'), Get('jitter'), Get('jitter-off')],
            expected=[served(1), served(1, origin=1), served(1, cc_is=FINE, origin=1)],
            timing=False,
        ),
        Row(
            C,
            'a companion on a second field line is lowered and the first line is not touched',
            origin=[Reply(cc='max-age=0', headers=(('Cache-Control', 'max-age-ms=400'),))],
            steps=[Get('jitter-plain')],
            expected=[served(1, cc={'max-age': '0', 'max-age-ms': (200, 400)})],
            timing=False,
        ),
    ],
}

FINE_TIME = 'proxy.config.http.cache.fine_time'
AGE_HEADER = 'proxy.config.http.cache.fine_age_header'
FINE_REQUEST = 'proxy.config.http.cache.fine_request'
IGNORE_MAX_AGE = 'proxy.config.http.cache.ignore_client_cc_max_age'
JITTER = 'proxy.config.http.cache.fine_jitter'
JITTER_BOTH = 'proxy.config.http.cache.fine_jitter_both'


def main_rules() -> list[Rule]:
    return [
        Rule('default', {}),
        Rule('fine', {FINE_TIME: 1}),
        Rule('age', {FINE_TIME: 1, AGE_HEADER: 1}),
        Rule('age-off', {FINE_TIME: 0, AGE_HEADER: 1}, to='age'),
        Rule('negative', {FINE_TIME: 1, AGE_HEADER: 1, 'proxy.config.http.negative_caching_enabled': 1}),
        Rule('trusted', {FINE_TIME: 2, AGE_HEADER: 1}),
        Rule('req', {FINE_TIME: 1, AGE_HEADER: 1, FINE_REQUEST: 1, IGNORE_MAX_AGE: 0}),
        Rule('req-off', {FINE_TIME: 1, AGE_HEADER: 1, FINE_REQUEST: 0, IGNORE_MAX_AGE: 0}),
        Rule('jitter', {FINE_TIME: 1, AGE_HEADER: 1, JITTER: 10}),
        Rule('jitter-off', {FINE_TIME: 1, AGE_HEADER: 1, JITTER: 0}, to='jitter'),
        Rule('jitter-both', {FINE_TIME: 1, AGE_HEADER: 1, JITTER: 10, JITTER_BOTH: 1}),
        Rule('jitter-half', {FINE_TIME: 1, AGE_HEADER: 1, JITTER: 50}),
        Rule('jitter-plain', {JITTER: 50}),
        Rule(
            'lock',
            {
                FINE_TIME: 1,
                AGE_HEADER: 1,
                'proxy.config.http.cache.open_write_fail_action': 5,
                'proxy.config.http.cache.max_open_write_retries': 100,
                'proxy.config.http.cache.max_open_read_retries': 100,
                'proxy.config.http.cache.open_read_retry_time': 10,
            },
        ),
    ]


def stale_rules() -> list[Rule]:
    # The plugin does not start without an argument.
    plugin = ('@plugin=stale_response.so @pparam=--max-memory-usage=268435456',)
    return [
        Rule('swr', {FINE_TIME: 1, AGE_HEADER: 1, 'proxy.config.http.negative_revalidating_enabled': 0}, plugins=plugin),
        Rule('swr-off', {}, plugins=plugin),
    ]


def mid_rules(shield: int) -> list[Rule]:
    # A cache with fine time off between the edge and the shield's fine rule.
    return [Rule('mid-off', {}, to='age', upstream=shield)]


def edge_rules(shield: int, mid: int) -> list[Rule]:
    return [
        Rule('chain', {FINE_TIME: 2, AGE_HEADER: 1}, to='age', upstream=shield),
        Rule('chain-off', {}, to='age', upstream=shield),
        Rule('chain-origin', {FINE_TIME: 1, AGE_HEADER: 1}, to='age', upstream=shield),
        # A path through a cache with fine time off is not a fine-age source. Mode 1 refuses a fine age whenever Age is
        # present, which a cache sends, and removes Age-Ms.
        Rule('chain-legacy', {FINE_TIME: 1, AGE_HEADER: 1}, to='mid-off', upstream=mid),
        # The same path wrongly trusted.
        Rule('chain-legacy-trusted', {FINE_TIME: 2, AGE_HEADER: 1}, to='mid-off', upstream=mid),
        # The shield lowers the lifetime it sends by up to half, so the edge validates while the shield's copy is fresh.
        Rule('chain-jitter', {FINE_TIME: 2, AGE_HEADER: 1}, to='jitter-half', upstream=shield),
    ]


COMMON_RECORDS: dict[str, object] = {
    'proxy.config.http.cache.targeted_cache_control_headers': 'CDN-Cache-Control',
}

# ----------------------------------------------------------------------------
# Running
# ----------------------------------------------------------------------------


def run_tables(runner: Runner, groups: dict[str, list[Row]], jobs: int, only: Optional[str]) -> list[Result]:
    work = [
        (group, index, row)
        for group, rows in groups.items()
        for index, row in enumerate(rows)
        if only is None or only in row.description
    ]
    with concurrent.futures.ThreadPoolExecutor(jobs) as pool:
        results = list(pool.map(lambda item: runner.run(item[0], item[1], item[2], 1), work))
    runner.check_logs()

    # A row that waits can fail because the host stalled. Such rows run again alone, where a second
    # failure is far more likely to be the code.
    for position, (group, index, row) in enumerate(work):
        attempt = 1
        while results[position].failures and attempt < max_attempts(row):
            attempt += 1
            results[position] = runner.run(group, index, row, attempt)
            runner.check_logs()
    return results


def check_kinds(groups: dict[str, list[Row]]) -> list[str]:
    """Every row has a known kind and a description, and the suite as a whole has rows of every kind."""
    problems = []
    seen = set()
    for group, rows in groups.items():
        for row in rows:
            seen.add(row.kind)
            if row.kind not in KINDS or not row.description:
                problems.append(f'{group}: a row has no kind or description')
            gets = sum(1 for step in row.steps if not isinstance(step, Wait))
            if gets != len(row.expected):
                problems.append(f'{group}: "{row.description}" has {gets} requests and {len(row.expected)} expected outcomes')
    for group, scenarios in SCENARIOS.items():
        for scenario in scenarios:
            seen.add(scenario.kind)
            if scenario.kind not in KINDS or not scenario.description or not scenario.expected:
                problems.append(f'{group}: a scenario has no kind, description or expected outcome')
    problems.extend(f'no {kind} row in the suite' for kind in KINDS if kind not in seen)
    return problems


# ----------------------------------------------------------------------------
# Scenarios: rows that stop and start servers, so they run alone and in order
# ----------------------------------------------------------------------------


@dataclasses.dataclass
class Scenario:
    kind: str
    description: str
    expected: str
    run: Callable[['Lifecycle'], list[str]]
    needs_baseline: bool = False
    needs_time_namespace: bool = False


TIME_NAMESPACE = ('unshare', '--user', '--map-current-user', '--time', '--fork', '--monotonic', '1000')


def time_namespace_works() -> bool:
    try:
        return subprocess.run([*TIME_NAMESPACE, 'true'], capture_output=True, timeout=10).returncode == 0
    except (OSError, subprocess.TimeoutExpired):
        return False


class Lifecycle:
    """One runroot whose cache outlives the servers started on it."""

    AGE_RULE = Rule('age', {FINE_TIME: 1, AGE_HEADER: 1})
    PLAIN_RULE = Rule('age', {})

    def __init__(
        self, origin: Origin, patched: pathlib.Path, baseline: Optional[pathlib.Path], root: pathlib.Path, debug: Optional[str]
    ) -> None:
        self.origin = origin
        self.patched = patched
        self.baseline = baseline
        self.root = root
        self.debug = debug
        self.server: Optional[Ats] = None
        self.key = root.name
        self.sequence = 0
        # What a scenario changes before it starts this build: the rule and records beyond the common ones.
        self.rule = self.AGE_RULE
        self.records: dict[str, object] = {}

    def start(self, baseline: bool = False, wrapper: tuple[str, ...] = ()) -> None:
        self.stop()
        prefix = self.baseline if baseline else self.patched
        assert prefix is not None
        # An unmodified build does not know the new records, so its rule carries none.
        records = COMMON_RECORDS if baseline else {**COMMON_RECORDS, **self.records}
        self.server = Ats(prefix, self.root, self.origin.port, [self.PLAIN_RULE if baseline else self.rule], records, self.debug)
        if not baseline:
            self.server.global_plugins = ['stats_over_http.so']
        self.server.start(wrapper)

    def stop(self) -> None:
        if self.server is not None:
            self.server.stop()
            self.server = None

    def get(self, headers: tuple[tuple[str, str], ...] = ()) -> tuple[int, dict[str, list[str]], str, str]:
        assert self.server is not None
        self.sequence += 1
        request_id = f's{self.sequence}'
        connection = http.client.HTTPConnection('127.0.0.1', self.server.port, timeout=30)
        try:
            connection.request('GET', f'/age/{self.key}', headers={'X-Req': request_id, **dict(headers)})
            response = connection.getresponse()
            body = response.read().decode()
            fields: dict[str, list[str]] = {}
            for name, value in response.getheaders():
                fields.setdefault(name.lower(), []).append(value)
            return response.status, fields, body, request_id
        finally:
            connection.close()

    def cfs(self, request_id: str) -> Optional[str]:
        assert self.server is not None
        deadline = time.monotonic() + 15
        while time.monotonic() < deadline:
            for line in self.server.log_lines():
                parts = line.split()
                if len(parts) == 4 and parts[0] == request_id:
                    return parts[3]
            time.sleep(0.5)
        return None


def expect_get(
    life: Lifecycle,
    failures: list[str],
    where: str,
    body: Optional[str] = None,
    cfs: Optional[str] = None,
    age_ms: Field = None,
    status: int = 200,
) -> None:
    got_status, fields, got_body, request_id = life.get()
    if got_status != status:
        failures.append(f'{where}: status {got_status}, expected {status}')
    if body is not None and got_body != body:
        failures.append(f'{where}: body {got_body!r}, expected {body!r}')
    values = fields.get('age-ms')
    check_field('age-ms', values[0] if values else None, age_ms, failures, where)
    if cfs is not None:
        logged = life.cfs(request_id)
        if logged != cfs:
            failures.append(f'{where}: cfs is {logged!r}, expected {cfs!r}')


def scenario_baseline_cache_read(life: Lifecycle) -> list[str]:
    failures: list[str] = []
    life.origin.replies[life.key] = [Reply(cc='max-age=600, max-age-ms=0')]
    life.start(baseline=True)
    expect_get(life, failures, 'unmodified build, first request', body='n=1')
    expect_get(life, failures, 'unmodified build, second request', body='n=1')
    life.start()
    expect_get(life, failures, 'this build', body='n=1', cfs='coarse', age_ms=ABSENT)
    return failures


def scenario_patched_cache_under_baseline(life: Lifecycle) -> list[str]:
    failures: list[str] = []
    life.origin.replies[life.key] = [Reply(cc='max-age=600, max-age-ms=600000')]
    life.start()
    expect_get(life, failures, 'this build, first request', body='n=1', cfs='used')
    expect_get(life, failures, 'this build, second request', body='n=1', cfs='used')
    life.start(baseline=True)
    expect_get(life, failures, 'unmodified build, first request', body='n=2')
    expect_get(life, failures, 'unmodified build, second request', body='n=2')
    life.start()
    expect_get(life, failures, 'this build again', body='n=2', cfs='coarse', age_ms=ABSENT)
    return failures


def scenario_restart_keeps_age(life: Lifecycle) -> list[str]:
    failures: list[str] = []
    life.origin.replies[life.key] = [Reply(cc='max-age=0, max-age-ms=600000')]
    life.start()
    stored = time.monotonic()
    expect_get(life, failures, 'before the restart', body='n=1', cfs='used')
    life.start()
    elapsed = int((time.monotonic() - stored) * 1000)
    expect_get(life, failures, 'after the restart', body='n=1', cfs='used', age_ms=(elapsed - 1000, elapsed + 5000))
    return failures


def scenario_clock_fault(life: Lifecycle) -> list[str]:
    failures: list[str] = []
    life.origin.replies[life.key] = [Reply(cc='max-age=0, max-age-ms=600000')]
    life.start()
    expect_get(life, failures, 'before the restart', body='n=1', cfs='used')
    # A monotonic clock moved by 1000 s is what a reboot or a stepped wall clock looks like to the stored entry.
    life.start(wrapper=TIME_NAMESPACE)
    expect_get(life, failures, 'after the clocks moved apart', body='n=2', cfs='clock')
    expect_counters(life, failures, 'after the clocks moved apart', {}, 'clock')
    expect_get(life, failures, 'the refetched entry', body='n=2', cfs='used', age_ms=(0, 30000))
    return failures


def scenario_clock_fault_not_stale(life: Lifecycle) -> list[str]:
    failures: list[str] = []
    life.origin.replies[life.key] = [Reply(cc='max-age=0, max-age-ms=600000'), Reply(cc='no-store', status=503)]
    life.start()
    expect_get(life, failures, 'before the restart', body='n=1', cfs='used')
    life.start(wrapper=TIME_NAMESPACE)
    # The server would answer a failed revalidation with the stale entry if it could tell how old that is.
    expect_get(life, failures, 'after the clocks moved apart', cfs='clock', status=503)
    return failures


COUNTER_PREFIX = 'proxy.process.http.cache.fine.'
COUNTERS = ('used', 'fallback_policy', 'fallback_companion', 'fallback_age', 'fallback_range', 'clock', 'kept', 'jittered')


def expect_counters(life: Lifecycle, failures: list[str], where: str, before: dict[str, int], expected: Optional[str]) -> None:
    """Exactly the @a expected counter is one more than @a before, or none is. A transaction is counted as it ends."""
    assert life.server is not None
    wanted = {name: before.get(name, 0) + (name == expected) for name in COUNTERS}
    deadline = time.monotonic() + 5
    while True:
        got = life.server.counters()
        if got == wanted or time.monotonic() > deadline:
            break
        time.sleep(0.1)
    if expected is None:
        # Nothing to wait for, so give a wrong count the time to show.
        time.sleep(0.5)
        got = life.server.counters()
    for name in COUNTERS:
        if got.get(name) != wanted[name]:
            failures.append(f'{where}: counter {name} is {got.get(name)}, expected {wanted[name]}')


@dataclasses.dataclass
class CounterRow:
    kind: str
    description: str
    mode: int  # proxy.config.http.cache.fine_time
    reply: Reply
    expected: Optional[str]  # the one counter that rises by one; None: no counter moves


COUNTER_ROWS = [
    CounterRow(P, 'a response with millisecond freshness is counted as used', 1, Reply(cc='max-age=0, max-age-ms=400'), 'used'),
    CounterRow(
        N,
        'a malformed companion is counted as a companion fallback',
        1,
        Reply(cc='max-age=1, max-age-ms=0.2'),
        'fallback_companion',
    ),
    CounterRow(
        N,
        'a companion on a 404 is counted as a policy fallback',
        1,
        Reply(cc='max-age=1, max-age-ms=200', status=404),
        'fallback_policy',
    ),
    CounterRow(
        N,
        'an origin that sends Age is counted as an age fallback',
        1,
        Reply(cc='max-age=60, max-age-ms=0', headers=(('Age', '0'),)),
        'fallback_age',
    ),
    CounterRow(
        B,
        'a received age beyond what Age can hold is counted as a range fallback',
        2,
        Reply(cc='max-age=60, max-age-ms=0', headers=(('Age', '999999999999'), ('Age-Ms', '999999999999999'))),
        'fallback_range',
    ),
    CounterRow(C, 'a response that asks for nothing finer than seconds moves no counter', 1, Reply(cc='max-age=1'), None),
    CounterRow(C, 'with fine time off a companion moves no counter', 0, Reply(cc='max-age=0, max-age-ms=400'), None),
]


def scenario_counter(row: CounterRow, life: Lifecycle) -> list[str]:
    failures: list[str] = []
    life.origin.replies[life.key] = [row.reply]
    life.rule = Rule('age', {FINE_TIME: row.mode, AGE_HEADER: 1})
    life.start()
    before = life.server.counters() if life.server else {}
    life.get()
    expect_counters(life, failures, 'after one request', before, row.expected)
    return failures


@dataclasses.dataclass
class CoarseRow:
    kind: str
    description: str
    lifetime_ms: int
    wait_ms: int
    expected: str  # 'reused': from the cache with Age-Ms no less than the time elapsed; 'refetched': a new response


REUSED = 'reused'
REFETCHED = 'refetched'

COARSE_CLOCK = {'proxy.config.system_clock': 5}  # CLOCK_REALTIME_COARSE
COARSE_ROUNDS = 12

COARSE_ROWS = [
    CoarseRow(P, 'coarse server clock: a reused response reports no less than the time elapsed', 600000, 40, REUSED),
    CoarseRow(B, 'coarse server clock: one millisecond later the age is not below the time elapsed', 600000, 1, REUSED),
    CoarseRow(B, 'coarse server clock: a response is not reused at its deadline', 150, 150, REFETCHED),
    CoarseRow(N, 'coarse server clock: a response is not reused past its deadline', 150, 300, REFETCHED),
    CoarseRow(C, 'coarse server clock: a lifetime of a few clock ticks is not outlived', 12, 12, REFETCHED),
]


def scenario_coarse(row: CoarseRow, life: Lifecycle) -> list[str]:
    failures: list[str] = []
    life.origin.replies[life.key] = [Reply(cc=f'max-age=0, max-age-ms={row.lifetime_ms}')]
    life.records = dict(COARSE_CLOCK)
    life.start()
    for step in range(COARSE_ROUNDS):
        _, _, first, _ = life.get()
        received = time.monotonic()
        # A different fraction of a clock tick each round, so the reading falls on both sides of a tick.
        time.sleep((row.wait_ms + step / 4) / 1000)
        sent = time.monotonic()
        _, fields, second, _ = life.get()
        elapsed = int((sent - received) * 1000)
        if row.expected == REFETCHED:
            if second == first:
                failures.append(f'round {step + 1}: reused {elapsed} ms after it was received, lifetime {row.lifetime_ms} ms')
            continue
        age = (fields.get('age-ms') or [''])[0]
        if second != first:
            failures.append(f'round {step + 1}: body {second!r}, expected {first!r} from the cache')
        elif not age.isdigit() or int(age) < elapsed:
            failures.append(f'round {step + 1}: Age-Ms {age!r} after {elapsed} ms')
    return failures


@dataclasses.dataclass
class JitterRow:
    """Many requests for one stored response, for what a single response cannot show."""

    kind: str
    description: str
    percent: int
    both: bool
    conditional: bool  # whether the client validates, so that every answer is a 304
    expected: Range  # every lifetime sent is within this
    spread: Optional[Range]  # some lifetime is below the first and some above the second; None: all are the origin's


JITTER_LIFETIME = 60000
JITTER_REQUESTS = 40
JITTER_POLICY = f'max-age=0, max-age-ms={JITTER_LIFETIME}'

JITTER_ROWS = [
    JitterRow(
        P, "cache hits at 10% get different lifetimes, none above the origin's", 10, False, False, (54000, 60000), (56000, 58000)
    ),
    JitterRow(P, "304s at 10% get different lifetimes, none above the origin's", 10, False, True, (54000, 60000), (56000, 58000)),
    JitterRow(P, "both ways at 10% gives lifetimes on each side of the origin's", 10, True, False, (54000, 66000), (58000, 62000)),
    JitterRow(N, "at 0 every cache hit has the origin's lifetime and nothing is counted", 0, False, False, (60000, 60000), None),
    JitterRow(B, 'at 50% lifetimes reach down past what 10% allows', 50, False, False, (30000, 60000), (45000, 50000)),
    JitterRow(B, 'at 1% lifetimes stay within one part in a hundred', 1, False, False, (59400, 60000), (59700, 59800)),
    JitterRow(C, 'both ways with the percentage at 0 changes nothing', 0, True, False, (60000, 60000), None),
]


def scenario_jitter(row: JitterRow, life: Lifecycle) -> list[str]:
    failures: list[str] = []
    life.origin.replies[life.key] = [Reply(cc=JITTER_POLICY)]
    life.rule = Rule('age', {FINE_TIME: 1, AGE_HEADER: 1, JITTER: row.percent, JITTER_BOTH: int(row.both)})
    life.start()
    assert life.server is not None
    life.get()
    before = life.server.counters().get('jittered', 0)
    headers = (('If-None-Match', '"v1"'),) if row.conditional else ()
    lifetimes = []
    for _ in range(JITTER_REQUESTS):
        status, fields, _, _ = life.get(headers)
        if status != (304 if row.conditional else 200):
            failures.append(f'status {status}')
        arguments = cache_control(fields)
        if arguments.get('max-age') != '0' or not arguments.get('max-age-ms', '').isdigit():
            failures.append(f"Cache-Control is {fields.get('cache-control')!r}")
            continue
        lifetimes.append(int(arguments['max-age-ms']))
    if life.origin.count(life.key) != 1:
        failures.append(f'origin saw {life.origin.count(life.key)} requests, expected 1')
    if not lifetimes:
        return failures
    low, high = min(lifetimes), max(lifetimes)
    if low < row.expected[0] or high > row.expected[1]:
        failures.append(f'lifetimes from {low} to {high}, expected within {row.expected}')
    if row.spread is not None and not (low < row.spread[0] and high > row.spread[1]):
        failures.append(f'lifetimes from {low} to {high}, expected some below {row.spread[0]} and some above {row.spread[1]}')
    # The draw that leaves a value alone is not counted, and it is rare.
    wanted = (JITTER_REQUESTS - 2, JITTER_REQUESTS) if row.spread is not None else (0, 0)
    deadline = time.monotonic() + 5
    while True:
        counted = life.server.counters().get('jittered', 0) - before
        if in_range(counted, wanted) or time.monotonic() > deadline:
            break
        time.sleep(0.1)
    if not in_range(counted, wanted):
        failures.append(f'counter jittered rose by {counted}, expected {wanted}')
    return failures


@dataclasses.dataclass
class JitterAgeRow:
    """Responses sent with an age: only what is left of the lifetime can be taken away."""

    kind: str
    description: str
    percent: int
    both: bool
    mode: int  # fine_time: 1 takes the origin's response as new, 2 takes the age it sends
    age_header: bool  # whether Age-Ms is sent to the client
    upstream_age_ms: Optional[int]  # the age the origin's response claims, as Age and Age-Ms
    wait_ms: int  # between storing the response and asking for it
    conditional: bool
    expected: str  # 'narrowed': inside the range the age allows, and not all the same; 'raised': also some above the
    # origin's; 'alive': inside the range; 'untouched': the origin's lifetime every time


JITTER_AGE_LIFETIME = 2000
JITTER_AGE_REQUESTS = 20
JITTER_AGE_ROWS = [
    JitterAgeRow(
        P, 'hits part of the way through a lifetime lose a share of what is left', 50, False, 1, True, None, 700, False, 'narrowed'
    ),
    JitterAgeRow(
        P,
        'both ways: lowered by a share of the rest, raised by a share of the whole',
        50,
        True,
        1,
        True,
        None,
        700,
        False,
        'raised',
    ),
    JitterAgeRow(
        N, 'a response already past its lifetime is sent with the lifetime it had', 50, True, 2, True, 2500, 0, False, 'untouched'
    ),
    JitterAgeRow(B, 'hits at the end of a lifetime are not stale on arrival', 50, False, 1, True, None, 1900, False, 'alive'),
    JitterAgeRow(C, 'where Age-Ms is withheld the share follows Age', 50, False, 1, False, None, 1200, False, 'narrowed'),
    JitterAgeRow(C, 'an age inherited from an upstream cache counts', 50, False, 2, True, 1000, 0, False, 'narrowed'),
    JitterAgeRow(
        C,
        'a 304 carries the age of the stored response and loses a share of what is left',
        50,
        False,
        1,
        True,
        None,
        700,
        True,
        'narrowed',
    ),
]


def scenario_jitter_age(row: JitterAgeRow, life: Lifecycle) -> list[str]:
    failures: list[str] = []
    lifetime = JITTER_AGE_LIFETIME
    claimed: tuple[tuple[str, str], ...] = ()
    if row.upstream_age_ms is not None:
        claimed = (('Age', str(row.upstream_age_ms // 1000)), ('Age-Ms', str(row.upstream_age_ms)))
    life.origin.replies[life.key] = [Reply(cc=f'max-age=0, max-age-ms={lifetime}', headers=claimed)]
    life.rule = Rule('age', {FINE_TIME: row.mode, AGE_HEADER: int(row.age_header), JITTER: row.percent, JITTER_BOTH: int(row.both)})
    life.start()
    assert life.server is not None
    life.get()
    time.sleep(row.wait_ms / 1000)
    headers = (('If-None-Match', '"v1"'),) if row.conditional else ()
    carries_age_ms = row.age_header
    lifetimes = []
    ages = []
    for _ in range(JITTER_AGE_REQUESTS):
        status, fields, _, _ = life.get(headers)
        if status != (304 if row.conditional else 200):
            failures.append(f'status {status}')
        if ('age-ms' in fields) != carries_age_ms:
            failures.append(f"Age-Ms is {fields.get('age-ms')!r}")
        sent = cache_control(fields).get('max-age-ms', '')
        if not sent.isdigit():
            failures.append(f"Cache-Control is {fields.get('cache-control')!r}")
            continue
        value = int(sent)
        # The age the recipient will subtract: Age-Ms, or Age where that is all there is.
        age = int(fields['age-ms'][0]) if 'age-ms' in fields else int(fields.get('age', ['0'])[0]) * 1000
        lifetimes.append(value)
        ages.append(age)
        if row.expected == 'untouched' or age >= lifetime:
            if value != lifetime:
                failures.append(f'lifetime {value} at age {age}, expected {lifetime}')
            continue
        if value <= age:
            failures.append(f'lifetime {value} at age {age} is stale on arrival')
        if value < lifetime - (lifetime - age) * row.percent / 100:
            failures.append(f'lifetime {value} at age {age} is below what the age allows')
        if value > lifetime + (lifetime * row.percent // 100 if row.both else 0):
            failures.append(f'lifetime {value} at age {age} is too high')
    if not lifetimes:
        return failures or ['no lifetimes']
    wanted_age = row.upstream_age_ms if row.upstream_age_ms is not None else row.wait_ms
    if not row.age_header:
        wanted_age = wanted_age // 1000 * 1000
    if min(ages) < wanted_age:
        failures.append(f'ages from {min(ages)}, expected at least {wanted_age}')
    if row.expected in ('narrowed', 'raised') and len(set(lifetimes)) < 2:
        failures.append(f'every lifetime is {lifetimes[0]}')
    if row.expected == 'raised' and max(lifetimes) <= lifetime:
        failures.append(f'no lifetime above {lifetime}')
    return failures


SCENARIOS: dict[str, list[Scenario]] = {
    'jitter': [
        Scenario(
            row.kind,
            row.description,
            f'{JITTER_REQUESTS} responses from one stored response: lifetimes within {row.expected}'
            + (f', some below {row.spread[0]} and some above {row.spread[1]}' if row.spread else ', all the same'),
            functools.partial(scenario_jitter, row),
        )
        for row in JITTER_ROWS
    ]
    + [
        Scenario(
            row.kind,
            row.description,
            f'{JITTER_AGE_REQUESTS} responses, each checked against the age it carries: {row.expected}',
            functools.partial(scenario_jitter_age, row),
        )
        for row in JITTER_AGE_ROWS
    ],
    'counters': [
        Scenario(
            row.kind,
            row.description,
            f'counter {row.expected} rises by one, no other moves' if row.expected else 'no counter moves',
            functools.partial(scenario_counter, row),
        )
        for row in COUNTER_ROWS
    ],
    'coarse': [
        Scenario(
            row.kind,
            row.description,
            'every round is refetched'
            if row.expected == REFETCHED
            else 'every round: from the cache, Age-Ms no less than the wait',
            functools.partial(scenario_coarse, row),
        )
        for row in COARSE_ROWS
    ],
    'upgrade': [
        Scenario(
            P,
            'a cache written by an unmodified build is read by this build',
            'the entry is served from the cache as a whole second entry: cfs coarse, no Age-Ms',
            scenario_baseline_cache_read,
            needs_baseline=True,
        ),
        Scenario(
            N,
            'a cache written by this build is not read by an unmodified build',
            'the unmodified build refetches without error; what it stores is a whole second entry here',
            scenario_patched_cache_under_baseline,
            needs_baseline=True,
        ),
    ],
    'restart': [
        Scenario(
            P,
            'a fine entry survives a restart and its age continues',
            'served from the cache with Age-Ms no less than the time elapsed',
            scenario_restart_keeps_age,
        ),
        Scenario(
            C,
            'a fine entry is refused when the wall and monotonic clocks have moved apart',
            'the entry is not served: cfs clock, counter clock is one, the response is refetched and the new entry is fine',
            scenario_clock_fault,
            needs_time_namespace=True,
        ),
        Scenario(
            N,
            'an entry refused for its clock is not served stale when the origin fails',
            'the 503 from the origin is passed on: cfs clock',
            scenario_clock_fault_not_stale,
            needs_time_namespace=True,
        ),
    ],
}


def run_scenarios(origin: Origin, arguments: argparse.Namespace, workdir: pathlib.Path) -> tuple[int, int, int]:
    """Returns the number of scenarios passed, failed and not run."""
    passed = failed = skipped = 0
    namespaces = time_namespace_works()
    for group, scenarios in SCENARIOS.items():
        if arguments.group and group not in arguments.group:
            continue
        for index, scenario in enumerate(scenarios):
            if arguments.row and arguments.row not in scenario.description:
                continue
            reason = None
            if scenario.needs_baseline and arguments.baseline is None:
                reason = 'no --baseline build given'
            elif scenario.needs_time_namespace and not namespaces:
                reason = 'this host does not allow an unprivileged time namespace'
            if reason:
                print(f'SKIP {group:<10} {scenario.kind:<8} {scenario.description}: {reason}')
                skipped += 1
                continue
            life = Lifecycle(origin, arguments.ats, arguments.baseline, workdir / f'{group}-{index}', arguments.debug)
            try:
                failures = scenario.run(life)
            except (OSError, RuntimeError, http.client.HTTPException) as error:
                failures = [repr(error)]
            finally:
                life.stop()
            print(f"{'FAIL' if failures else 'ok  '} {group:<10} {scenario.kind:<8} {scenario.description}")
            for failure in failures:
                print(f'       {failure}')
            failed += bool(failures)
            passed += not failures
    return passed, failed, skipped


def report(results: list[Result]) -> int:
    failed = 0
    for result in results:
        mark = 'ok  ' if not result.failures else 'FAIL'
        retried = f' (attempt {result.attempts})' if result.attempts > 1 else ''
        print(f'{mark} {result.group:<10} {result.row.kind:<8} {result.row.description}{retried}')
        for failure in result.failures:
            print(f'       {failure}')
        failed += bool(result.failures)
    return failed


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument('--ats', required=True, type=pathlib.Path, help='install prefix of the build under test')
    parser.add_argument('--baseline', type=pathlib.Path, help='install prefix of an unmodified build')
    parser.add_argument('--workdir', type=pathlib.Path, help='where runroots are made; kept when given')
    parser.add_argument('--group', action='append', help='run only this group; can be repeated')
    parser.add_argument('--row', help='run only rows whose description contains this text')
    parser.add_argument('--jobs', type=int, default=6)
    parser.add_argument('--coarse-clock', action='store_true', help='run every server on the coarse system clock')
    parser.add_argument('--debug', nargs='?', const='http_fine', help='turn on debug tags, http_fine unless given')
    arguments = parser.parse_args()

    if arguments.coarse_clock:
        COMMON_RECORDS.update(COARSE_CLOCK)
    problems = check_kinds(GROUPS)
    if problems:
        print('\n'.join(problems))
        return 2

    keep = arguments.workdir is not None
    workdir = arguments.workdir or pathlib.Path(tempfile.mkdtemp(prefix='ats-fine-'))
    if workdir.exists() and keep:
        shutil.rmtree(workdir)
    workdir.mkdir(parents=True, exist_ok=True)

    groups = {name: rows for name, rows in GROUPS.items() if not arguments.group or name in arguments.group}
    origin = Origin()
    main_server = Ats(arguments.ats, workdir / 'main', origin.port, main_rules() + stale_rules(), COMMON_RECORDS, arguments.debug)
    mid_server = Ats(arguments.ats, workdir / 'mid', origin.port, mid_rules(main_server.port), COMMON_RECORDS, arguments.debug)
    edge_server = Ats(
        arguments.ats, workdir / 'edge', origin.port, edge_rules(main_server.port, mid_server.port), COMMON_RECORDS, arguments.debug
    )
    servers = {'main': main_server, 'mid': mid_server, 'edge': edge_server}
    failed = 0

    try:
        results: list[Result] = []
        if groups:
            for server in servers.values():
                server.start()
            results = run_tables(Runner(origin, servers), groups, arguments.jobs, arguments.row)
            for server in servers.values():
                server.stop()
        failed = report(results)
        passed, scenarios_failed, skipped = run_scenarios(origin, arguments, workdir)
        failed += scenarios_failed
        total = len(results) + passed + scenarios_failed
        print(f'{total - failed} of {total} rows passed' + (f', {skipped} not run' if skipped else ''))
    finally:
        for server in servers.values():
            server.stop()
        origin.stop()
        if not keep:
            shutil.rmtree(workdir, ignore_errors=True)
    return 1 if failed else 0


if __name__ == '__main__':
    sys.exit(main())

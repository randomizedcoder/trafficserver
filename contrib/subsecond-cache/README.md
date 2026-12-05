# Millisecond cache freshness: tests and measurements

Prototype of draft-seddon-httpbis-subsecond-freshness in Traffic Server.
Everything is off by default.

| Record | Values | Meaning |
|---|---|---|
| `proxy.config.http.cache.fine_time` | 0, 1, 2 | Off; upstream is an origin; upstream is a cache that sends `Age-Ms` |
| `proxy.config.http.cache.fine_age_header` | 0, 1 | Send `Age-Ms` |
| `proxy.config.http.cache.fine_request` | 0, 1 | Apply request `max-age-ms`, `min-fresh-ms`, `max-stale-ms` |

All three can be set per remap rule with `conf_remap`. The log field `cfs`
says why a response did or did not get millisecond freshness, and the
metrics `proxy.process.http.cache.fine.*` count the same outcomes: `used`,
the four fallbacks and `clock`. The stale windows are applied by the
`stale_response` plugin, through `TSHttpTxnCacheFineInfoGet`.

## Required with short lifetimes

By default every request that finds a stale response goes to the origin,
so a busy object with a 200 ms lifetime sends its origin a burst five times
a second. Set these wherever `fine_time` is set:

| Record | Value | Why |
|---|---|---|
| `proxy.config.http.cache.open_write_fail_action` | 5 | A request that finds another refreshing the object waits for it instead of going to the origin |
| `proxy.config.http.cache.open_read_retry_time` | 10 (the default), in ms | How often a waiting request looks again. It has to be well below the lifetime: a request that looks again after the response has expired fetches it again |
| `proxy.config.http.cache.max_open_read_retries`, `max_open_write_retries` | enough to cover the origin's response time at that interval; the defaults are -1 (no retry) and 1 | A request that runs out of retries goes to the origin |

Waiting requests are not woken when the refresh ends; they poll. A lifetime
shorter than the origin's response time cannot be shared by the requests
that waited for it, with any setting; give such a response a stale window.

## Tests

Every table row has a kind (positive, negative, boundary, corner), a
description and an expected outcome. Each suite fails if a kind is missing.

| Suite | Where | Run |
|---|---|---|
| Rules: parsing, pairing, age, freshness, storage word | `src/proxy/http/unit_tests/test_HttpCacheFine.cc` | `test_http '[fine]'` |
| Cache documents from older versions | `src/iocore/cache/unit_tests/test_Unmarshal_Compat.cc` | `CacheUnmarshalCompat '[fine]'` |
| Records | `src/records/unit_tests/test_RecFineTime.cc` | `test_records '[fine]'` |
| Plugin stale windows | `plugins/experimental/stale_response/unit_tests/test_FineWindow.cc` | `test_stale_response '[fine]'` |
| Real servers and a scripted origin | `tests/integration.py` | below |
| Each mistake is caught | `tests/mutants.sh`, `tests/mutants/` | below |

    python3 contrib/subsecond-cache/tests/integration.py --ats <install prefix> \
        [--baseline <prefix of an unmodified build>]

The integration suite uses only the Python standard library. Rows that
depend on waits run again alone if they fail, up to three times. The upgrade
rows need `--baseline`; the clock rows need an unprivileged time namespace
(`unshare --user --time`). Rows that cannot run are reported as not run.

The `coarse` rows run the server on `CLOCK_REALTIME_COARSE`
(`proxy.config.system_clock`) and check, at different fractions of a clock
tick, that no response is reused past its deadline and that `Age-Ms` is
never below the time elapsed. `--coarse-clock` runs every other row that
way too. The freshness code reads the precise clock itself, so what these
rows show is that nothing in it depends on the server's configured clock.

    sh contrib/subsecond-cache/tests/mutants.sh

builds a scratch copy, checks that every suite passes, then applies each
patch in `tests/mutants/` in turn and requires at least one row to fail.
The working tree is not patched.

## Mutants

Numbers 1 to 19 are those of the nginx prototype, so the two lists can be
compared. Numbers from 20 are specific to this implementation.

Not applicable here:

| nginx | Why |
|---|---|
| 5, time width | A 64-bit `time_t` is checked at start-up; a 64-bit host cannot show the failure |
| 10, lock wait | Traffic Server retries the cache read on its own timer |
| 13, shared zone | No shared memory zone holds cache times |
| 14, test clock in the binary | No test clock is compiled in; the pure functions take every time as an argument |
| 17, fine entry unreadable without fine time | Not a mutant here: the `off` rows read fine entries with fine time off |
| 18, `Age-Ms` per location | `Age-Ms` is governed by one record, covered by mutant 6 |
| 19, no wake | Specific to how nginx wakes requests waiting on a fetch |

## Measurements

Both scripts run every server on loopback, with stock nginx as the origin.
They need `nginx`, `wrk` and `ffmpeg` on the path.

| Script | What it measures |
|---|---|
| `workload.py demo` | One short run of each policy: HLS players behind a shield and an edge, time from a segment's publication to its discovery |
| `workload.py bench` | The same, repeated, paced and unpaced, idle and loaded |
| `layers.py` | Staleness of responses leaving the last of a chain of caches, `max-age=1` against `max-age=0, max-age-ms=100` |

    python3 contrib/subsecond-cache/workload.py demo --ats <prefix> \
        --baseline <prefix of an unmodified build> --nginx <nginx binary>
    python3 contrib/subsecond-cache/layers.py --ats <prefix> --nginx <nginx binary> [--wan]

`layers.py --chain ats,nginx,...` mixes in nginx caches; those positions need
`--nginx-fine`, an nginx built with the same proposal. `workload.py` always
sets `proxy.config.http.cache.open_write_fail_action` to 5, so that requests
arriving during a refresh wait for it instead of each going to the origin;
`layers.py` does so with `--lock`.

`flake.nix` builds this tree and the commit it branches from with Nix and
wraps the scripts as `nix run` apps.

## Known limits

- With millisecond freshness the plugin's default and forced windows
  (`--stale-while-revalidate-default` and the like) are not applied; the
  response's own directives are.
- The plugin does not start without an argument.
- As a remap plugin, `stale_response` refetches the remapped URL through
  the proxy, so that URL needs a remap rule of its own.

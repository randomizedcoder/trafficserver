# Millisecond cache freshness: tests and measurements

Prototype of draft-seddon-httpbis-subsecond-freshness in Traffic Server.
Everything is off by default.

| Record | Values | Meaning |
|---|---|---|
| `proxy.config.http.cache.fine_time` | 0, 1, 2 | Off; upstream is an origin; upstream is a cache that sends `Age-Ms` |
| `proxy.config.http.cache.fine_age_header` | 0, 1 | Send `Age-Ms` |
| `proxy.config.http.cache.fine_request` | 0, 1 | Apply request `max-age-ms`, `min-fresh-ms`, `max-stale-ms` |
| `proxy.config.http.cache.fine_jitter` | 0 to 50 | Percentage by which each response sent has its millisecond lifetimes lowered at random; 0 is off |
| `proxy.config.http.cache.fine_jitter_both` | 0, 1 | Let the jitter raise lifetimes as well as lower them |

All five can be set per remap rule with `conf_remap`. The log field `cfs`
says why a response did or did not get millisecond freshness, and the
metrics `proxy.process.http.cache.fine.*` count the same outcomes: `used`,
the four fallbacks, `clock` and `kept`. The stale windows are applied by the
`stale_response` plugin, through `TSHttpTxnCacheFineInfoGet`.

## A 304 and the age

Unmodified, Traffic Server answers a conditional request from a stored
response with a 304 that has `Date` and `Cache-Control` and no `Age`. The
recipient replaces its fields with those and takes the response as new: an
edge behind such a shield reused a response for 4.5 s on a 2 s lifetime.

- With `fine_time` on, a 304 answered from a stored response carries `Age`,
  and `Age-Ms` where `fine_age_header` is on. With `fine_time` off the 304
  is as before.
- With `fine_time` at 2, a 304 from upstream that has no usable `Age` and
  `Age-Ms` does not renew the stored response: it keeps the age it had.
  `cfs` is `kept`. The response is sent for that request and stays as stale
  as it was, so each request validates until upstream sends an age.

## Lifetime jitter

Caches that are sent the same lifetime at the same moment all ask again at
the same moment. With `fine_jitter` at 10, a response received with
`max-age-ms=500` is sent with a value from 450 to 500, different for each
response.

- The arguments of `max-age-ms`, `s-maxage-ms`, `stale-while-revalidate-ms`
  and `stale-if-error-ms` in `Cache-Control` move, all on one random
  number in a response. The directives in whole seconds, `Age` and `Age-Ms` do
  not.
- It applies to every response sent to a client: forwarded, from the cache,
  and a 304. It does not need `fine_time`.
- The stored response is not changed, and the cache expires it at the
  lifetime it received.
- By default lifetimes are only lowered, so at age zero the average sent
  falls by half the percentage. With `fine_jitter_both` it is kept, and a
  lifetime sent can be longer than the origin's.
- A `Cache-Control` line longer than 1 KiB is sent as received.
- The random numbers come from the event thread's own generator: no lock,
  no system call. They are not for anything secret.
- `proxy.process.http.cache.fine.jittered` counts the responses changed.
- A response sent with an age loses only a share of what is left of its
  lifetime: with `Age-Ms: 1000` and `max-age-ms=2000`, 10 sends 1900 to
  2000, so the response never arrives already stale. The age is the one in
  the response, `Age-Ms` or else `Age`. With `fine_jitter_both` it can
  still rise by a share of the whole. Stale windows are not reduced by the
  age. A 304 carries the age, and is varied like a 200.
- Use lowering alone on the server whose recipients see an age of zero,
  normally the origin. On a shield it costs requests and does not spread
  the edges: each expires before the shield's copy does, is given the same
  copy, and asks again with the others. `fine_jitter_both` on a shield does
  spread them. `fanout.py`, this server as shield and ten edges, 500 ms
  lifetime, 4 December 2026:

| Setting | Edge requests/s | Most in any 10 ms |
|---|---|---|
| off | 38.5 | 17 |
| 10 | 55.1 | 20 |
| 10 with `fine_jitter_both` | 29.6 | 6 |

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

### Fine age with Date and through chains

Added 9 December 2026. The fine age never uses `Date`, and through a chain
each cache counts its whole request delay, which holds the delays of every
cache above it: 30 ms to the origin and 10 ms between tiers give 30, 70 and
120. The sum can overstate the age, never understate it.

| Table | Where | Positive | Negative | Boundary | Corner |
|---|---|---|---|---|---|
| Age does not depend on `Date` | `test_HttpCacheFine.cc`, `date_rows` | 5 | 2 | 2 | 3 |
| Age through a chain of caches | `test_HttpCacheFine.cc`, `chain_rows` | 3 | 2 | 3 | 3 |
| Origin delay, `Date` skew and a legacy cache, on real servers | `integration.py`, group `trusted` | 4 | 1 | 3 | 4 |

`date_rows` shows that the functions which calculate the age take no
`Date`; it cannot fail if the transaction were to read one. The integration
rows cover that: a `Date` an hour behind, one truncated by 850 ms or more,
one in 1970, one that does not parse and none at all.

`workload.py dates` runs the scripted HLS players as a test. Each row of
its `DATE_ROWS` table alters the origin's `Date`: an hour behind, an hour
ahead, one second behind, in 1970, not parseable, absent. With `max-age=0,
max-age-ms=200` the edge has to answer at least half of the playlist
reloads from its cache, no playlist may carry an `Age-Ms` of a second or
more, and players have to find a new segment within 1500 ms at the 95th
percentile. One negative row checks that a `Date` an hour ahead does not
make `max-age=0` reusable. It takes about 80 seconds and needs no baseline
build. All 8 rows pass; with patch 49 applied, 7 fail, including the row
with the origin's own `Date`, where the edge answered 25% of reloads from
its cache instead of 79%. It is not part of `mutants.sh`.

The integration rows only bound ages from below and reuse from above, so a
loaded host cannot fail them. The legacy cache runs on a third server. The
draft requires that such a path is not treated as a fine-age source; the
negative row gives the edge `fine_time` 1 for it, which refuses a fine age
whenever `Age` is present and removes `Age-Ms`. The corner row shows the
limit below.

## Mutants

Numbers 1 to 19 are those of the nginx prototype, so the two lists can be
compared. Numbers from 20 are this implementation's own and do not match the
nginx patches with those numbers. 35 to 45 are the jitter mutants and 46
to 48 those for the age on a 304.

Mutants 49 and 50, 9 December 2026:

| Mutant | Caught by |
|---|---|
| 49, fine age is the larger of the apparent age from `Date` and the corrected age | 9 and 12 integration rows in two full runs. In three further runs of the `trusted` group, "a Date an hour behind", "a Date truncated by 850 ms or more" and "a Date in 1970" failed every time; other rows fail by chance, because a whole second `Date` adds up to 999 ms of apparent age. "a Date an hour ahead" cannot catch it by construction: the apparent age is then negative and the larger is the corrected age. The unit tables cannot either, since `Date` is not an input to the functions they call |
| 50, the received `Age-Ms` is left out of the sum | 26 unit rows: 10 of the 12 `Date` rows, 8 of the 11 chain rows (every row with two or more caches and a non-zero delay) and the `received_age`, `current_age_ms` and `kept_age` rows that carry an age |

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
| `workload.py dates` | A test, not a measurement: the same players, with the origin's `Date` altered in each row of `DATE_ROWS` |
| `layers.py` | Staleness of responses leaving the last of a chain of caches, `max-age=1` against `max-age=0, max-age-ms=100` |
| `fanout.py` | How many of a set of edge caches refresh one object within the same few milliseconds, with and without jitter at the sender |

    python3 contrib/subsecond-cache/workload.py demo --ats <prefix> \
        --baseline <prefix of an unmodified build> --nginx <nginx binary>
    python3 contrib/subsecond-cache/layers.py --ats <prefix> --nginx <nginx binary> [--wan]

    python3 contrib/subsecond-cache/fanout.py --ats <prefix> --nginx <nginx binary> --jitter 10

`fanout.py` takes `--shield ats|nginx|none` and `--edge ats|nginx`. With
`--shield none` the edges hear the origin, which then has to be an nginx
with `cache_fine_jitter`. `--validator` gives the object an `ETag`, so that
an edge whose copy expires validates it; without, every refresh is a full
fetch and no 304 is exchanged.

`layers.py --chain ats,nginx,...` mixes in nginx caches; those positions need
`--nginx-fine`, an nginx built with the same proposal. `workload.py` always
sets `proxy.config.http.cache.open_write_fail_action` to 5, so that requests
arriving during a refresh wait for it instead of each going to the origin;
`layers.py` does so with `--lock`.

`flake.nix` builds this tree and the commit it branches from with Nix and
wraps the scripts as `nix run` apps.

## Known limits

- A cache with fine time off forwards the `Age-Ms` it received unchanged.
  An edge that trusts a path through it takes that value while the legacy
  cache's whole second `Age` is still 0, so up to a second held there is
  not counted; once `Age` reaches 1 the pair disagrees and is refused. The
  corner row "edge wrongly trusts a path with a legacy cache" shows this.
  Such a path is not a fine-age source. `fine_time` 1 refuses a fine age
  on it whenever the legacy cache sends `Age`; an unmodified Traffic Server
  sends a 304 without `Age`, so use `fine_time` 0 and remove `Age-Ms` where
  a 304 can come from such a cache.

- With millisecond freshness the plugin's default and forced windows
  (`--stale-while-revalidate-default` and the like) are not applied; the
  response's own directives are.
- The plugin does not start without an argument.
- As a remap plugin, `stale_response` refetches the remapped URL through
  the proxy, so that URL needs a remap rule of its own.

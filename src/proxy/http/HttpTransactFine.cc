/** @file

  Millisecond cache freshness: the steps of a transaction that use it.

  @section license License

  Licensed to the Apache Software Foundation (ASF) under one
  or more contributor license agreements.  See the NOTICE file
  distributed with this work for additional information
  regarding copyright ownership.  The ASF licenses this file
  to you under the Apache License, Version 2.0 (the
  "License"); you may not use this file except in compliance
  with the License.  You may obtain a copy of the License at

      http://www.apache.org/licenses/LICENSE-2.0

  Unless required by applicable law or agreed to in writing, software
  distributed under the License is distributed on an "AS IS" BASIS,
  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
  See the License for the specific language governing permissions and
  limitations under the License.
 */

#include "proxy/http/HttpTransactFine.h"

#include "proxy/http/HttpCacheFine.h"
#include "proxy/hdrs/HTTP.h"
#include "proxy/http/HttpSM.h"
#include "proxy/http/HttpTransactHeaders.h"
#include "tscore/Diags.h"

#include <algorithm>
#include <cinttypes>
#include <ctime>
#include <limits>
#include <string_view>
#include <vector>

using HttpCacheFine::Mode;
using HttpCacheFine::Status;
using State = HttpTransact::State;

namespace
{
DbgCtl dbg_ctl_http_fine{"http_fine"};

constexpr std::string_view AGE_MS_FIELD{"Age-Ms"};

/// One reading of both clocks, in milliseconds.
struct Clock {
  int64_t wall       = 0;
  int64_t monotonic  = 0;
  int64_t resolution = 1; ///< Step of the wall clock.

  /// What is kept with a stored response: it changes only when the wall clock is stepped or the host restarts.
  uint32_t
  offset() const
  {
    return static_cast<uint32_t>(static_cast<uint64_t>(wall - monotonic));
  }
};

int64_t
to_ms(const timespec &ts)
{
  return static_cast<int64_t>(ts.tv_sec) * 1000 + ts.tv_nsec / 1'000'000;
}

/// Step of the wall clock in milliseconds, rounded up, never below one.
int64_t
wall_resolution()
{
  timespec ts;

  if (clock_getres(CLOCK_REALTIME, &ts) != 0) {
    return 1;
  }

  int64_t ns = static_cast<int64_t>(ts.tv_sec) * 1'000'000'000 + ts.tv_nsec;

  return std::max<int64_t>(1, (ns + 999'999) / 1'000'000);
}

/** Whether this platform can keep fine times at all.
 *
 * Stored times are whole seconds in a time_t plus a fraction, and elapsed
 * time is checked against the monotonic clock.
 */
bool
platform_usable()
{
  static const bool usable = [] {
    timespec ts;

    if (sizeof(time_t) < sizeof(int64_t) || clock_gettime(CLOCK_MONOTONIC, &ts) != 0) {
      Error("proxy.config.http.cache.fine_time needs a monotonic clock and a 64 bit time_t; whole seconds are used");
      return false;
    }
    return true;
  }();

  return usable;
}

Clock
read_clock()
{
  static const int64_t resolution = wall_resolution();
  timespec             wall;
  timespec             monotonic;
  Clock                clock;

  clock_gettime(CLOCK_REALTIME, &wall);
  clock_gettime(CLOCK_MONOTONIC, &monotonic);
  clock.wall       = to_ms(wall);
  clock.monotonic  = to_ms(monotonic);
  clock.resolution = resolution;
  return clock;
}

Mode
mode_of(const State *s)
{
  switch (s->txn_conf->cache_fine_time) {
  case 1:
    return platform_usable() ? Mode::ORIGIN : Mode::OFF;
  case 2:
    return platform_usable() ? Mode::TRUSTED : Mode::OFF;
  default:
    return Mode::OFF;
  }
}

std::vector<std::string_view>
field_lines(const HTTPHdr &hdr, std::string_view name)
{
  std::vector<std::string_view> lines;

  for (const MIMEField *field = hdr.field_find(name); field != nullptr; field = field->m_next_dup) {
    lines.push_back(field->value_get());
  }
  return lines;
}

HttpCacheFine::Policy
policy_of(const State *s, const HTTPHdr &response)
{
  const auto &targeted = s->txn_conf->targeted_cache_control_headers;

  return HttpCacheFine::response_policy(HttpCacheFine::collect(response, targeted.get_headers(), targeted.get_count()), true,
                                        static_cast<int>(response.status_get()));
}

/// The lifetime this cache applies: the configured bounds hold for a fine lifetime as they do for a whole second one.
int64_t
bounded_lifetime(const State *s, int64_t lifetime, int64_t resolution)
{
  int64_t lowest  = std::max<int64_t>(0, s->txn_conf->cache_guaranteed_min_lifetime) * 1000;
  int64_t highest = std::max<int64_t>(0, s->txn_conf->cache_guaranteed_max_lifetime) * 1000;

  lifetime = std::min(lifetime, highest);
  lifetime = std::max(lifetime, lowest);
  return HttpCacheFine::round_down(lifetime, resolution);
}

/// Record why the response is or is not fine, with a diagnostic for the reasons an operator has to act on.
void
set_status(State *s, Status status, int64_t now_ms)
{
  thread_local HttpCacheFine::LogLimiter limiter;

  // A cached entry refused for its clock is why the request went upstream; the response that came back does not
  // replace that in the log.
  if (s->fine.status == Status::CLOCK) {
    return;
  }
  s->fine.status = status;
  if (status == Status::USED || status == Status::COARSE || status == Status::NONE || !dbg_ctl_http_fine.on()) {
    return;
  }
  if (auto skipped = HttpCacheFine::log_due(limiter, status, now_ms); skipped) {
    std::string_view name = HttpCacheFine::status_name(status);

    Dbg(dbg_ctl_http_fine, "[%" PRId64 "] whole seconds used: %.*s (%u more not reported)", s->state_machine->sm_id,
        static_cast<int>(name.size()), name.data(), *skipped);
  }
}

/// Decide from @a policy and the received age whether the response from upstream is fine, and what to store with it.
void
settle(State *s, const HttpCacheFine::Policy &policy)
{
  HttpCacheFine::TxnState &fine = s->fine;

  fine.times.reset();
  fine.store_times = 0;
  fine.store_clock = 0;

  if (!policy.fine()) {
    set_status(s, policy.status, fine.response_received);
    return;
  }
  if (!fine.received_age || fine.request_sent <= 0) {
    set_status(s, Status::FALLBACK_AGE, fine.response_received);
    return;
  }
  // The whole seconds are kept in the Age field of the stored response.
  if (*fine.received_age / 1000 > std::numeric_limits<int32_t>::max()) {
    set_status(s, Status::FALLBACK_RANGE, fine.response_received);
    return;
  }
  if (fine.response_received < fine.request_sent) {
    set_status(s, Status::CLOCK, fine.response_received);
    return;
  }

  fine.times = HttpCacheFine::Times{fine.request_sent, fine.response_received, *fine.received_age};
  fine.store_times =
    HttpCacheFine::pack({static_cast<uint16_t>(fine.request_sent % 1000), static_cast<uint16_t>(fine.response_received % 1000),
                         static_cast<uint16_t>(*fine.received_age % 1000)});
  fine.store_clock = fine.response_clock;
  set_status(s, fine.age_kept ? Status::KEPT : Status::USED, fine.response_received);
}

} // end anonymous namespace

namespace HttpTransactFine
{
void
request_sent(State *s)
{
  if (mode_of(s) == Mode::OFF) {
    s->fine.request_sent = 0;
    return;
  }

  Clock clock = read_clock();

  s->fine.request_sent = clock.wall;
  s->request_sent_time = clock.wall / 1000;
  s->current.now       = s->request_sent_time;
}

void
response_received(State *s)
{
  HTTPHdr &response = s->hdr_info.server_response;
  Mode     mode     = mode_of(s);

  std::optional<HttpCacheFine::Times> validated = s->fine.times;

  // What is known about the cached entry stays: a validation that fails must not bring a refused entry back.
  s->fine.forget_times();
  if (mode == Mode::OFF) {
    return;
  }

  Clock clock = read_clock();

  s->fine.response_received = clock.wall;
  s->fine.response_clock    = clock.offset();
  if (s->fine.request_sent > 0) {
    s->response_received_time = std::max<ink_time_t>(clock.wall / 1000, s->request_sent_time);
    s->current.now            = s->response_received_time;
  }
  if (!response.valid()) {
    return;
  }

  auto age    = field_lines(response, static_cast<std::string_view>(MIME_FIELD_AGE));
  auto age_ms = field_lines(response, AGE_MS_FIELD);

  s->fine.received_age = HttpCacheFine::received_age(mode, age, age_ms);
  if (!s->fine.received_age && response.status_get() == HTTPStatus::NOT_MODIFIED) {
    s->fine.received_age = HttpCacheFine::kept_age(mode, validated ? &*validated : nullptr, s->fine.request_sent);
    s->fine.age_kept     = s->fine.received_age.has_value();
  }
  response.field_delete(AGE_MS_FIELD);
  settle(s, policy_of(s, response));
}

void
cache_hit(State *s, HTTPInfo *obj)
{
  s->fine.forget_response();
  if (obj == nullptr || !platform_usable()) {
    return;
  }

  Mode mode      = mode_of(s);
  auto fractions = HttpCacheFine::unpack(obj->fine_times_get());

  if (!fractions) {
    if (mode != Mode::OFF) {
      set_status(s, Status::COARSE, 0);
    }
    return;
  }

  Clock clock = read_clock();

  if (!HttpCacheFine::clock_continuous(obj->fine_clock_get(), clock.offset())) {
    if (mode != Mode::OFF) {
      s->fine.clock_fault = true;
      set_status(s, Status::CLOCK, clock.wall);
    }
    return;
  }

  int64_t age_seconds = std::max<int64_t>(0, obj->response_get()->get_age());

  s->fine.times = HttpCacheFine::Times{static_cast<int64_t>(obj->request_sent_time_get()) * 1000 + fractions->request,
                                       static_cast<int64_t>(obj->response_received_time_get()) * 1000 + fractions->response,
                                       age_seconds * 1000 + fractions->age};
  if (mode != Mode::OFF) {
    set_status(s, Status::USED, clock.wall);
  }
}

void
headers_merged(State *s, HTTPHdr *cached_hdr)
{
  if (mode_of(s) == Mode::OFF) {
    return;
  }

  settle(s, policy_of(s, *cached_hdr));
  if (!s->fine.times) {
    return;
  }

  // The stored Age is the whole seconds of the fine age_value, so the two cannot disagree when the entry is read.
  if (int64_t seconds = s->fine.times->age_value / 1000; seconds > 0) {
    cached_hdr->set_age(seconds);
  } else {
    cached_hdr->field_delete(static_cast<std::string_view>(MIME_FIELD_AGE));
  }
}

void
store_times(const State *s, HTTPInfo *info)
{
  info->fine_times_set(s->fine.store_times, s->fine.store_clock);
}

std::optional<HttpTransact::Freshness_t>
freshness(State *s, HTTPHdr *client_request, bool os_specifies_revalidate)
{
  using Freshness_t = HttpTransact::Freshness_t;

  Mode      mode = mode_of(s);
  HTTPInfo *obj  = s->cache_info.object_read;

  if (obj == nullptr) {
    return std::nullopt;
  }
  if (mode != Mode::OFF && s->fine.clock_fault) {
    return Freshness_t::STALE;
  }
  if (!s->fine.times) {
    return std::nullopt;
  }

  HttpCacheFine::Policy policy = policy_of(s, *obj->response_get());
  Clock                 clock  = read_clock();

  if (!policy.fine() || !policy.lifetime_ms) {
    if (mode != Mode::OFF) {
      set_status(s, policy.status, clock.wall);
    }
    return std::nullopt;
  }

  const HttpCacheFine::Times &times = *s->fine.times;
  auto age = HttpCacheFine::current_age_ms(times.age_value, times.request, times.response, clock.wall, clock.resolution);

  if (!age) {
    if (mode == Mode::OFF) {
      return std::nullopt;
    }
    s->fine.clock_fault = true;
    set_status(s, Status::CLOCK, clock.wall);
    return Freshness_t::STALE;
  }

  int64_t lifetime = bounded_lifetime(s, *policy.lifetime_ms, clock.resolution);

  if (mode == Mode::OFF) {
    // Whole seconds decide, but a response stored with a millisecond deadline is never fresh past it.
    if (*age >= lifetime) {
      return Freshness_t::STALE;
    }
    return std::nullopt;
  }

  HttpCacheFine::RequestLimits limits =
    HttpCacheFine::request_limits(HttpCacheFine::collect(*client_request, nullptr, 0), s->txn_conf->cache_fine_request != 0);

  if (s->cache_control.ignore_client_cc_max_age) {
    limits.max_age_ms.reset();
  }
  if (os_specifies_revalidate) {
    limits.max_stale_ms.reset();
    limits.max_stale_any = false;
  }

  set_status(s, Status::USED, clock.wall);
  Dbg(dbg_ctl_http_fine, "[%" PRId64 "] age %" PRId64 " ms, lifetime %" PRId64 " ms", s->state_machine->sm_id, *age, lifetime);

  // A request for max-age=0 asks for validation whatever the age.
  if ((limits.max_age_ms && *limits.max_age_ms == 0) || !HttpCacheFine::request_acceptable(*age, lifetime, limits)) {
    return Freshness_t::STALE;
  }
  return *age < lifetime ? Freshness_t::FRESH : Freshness_t::WARNING;
}

bool
refuse_stale(const State *s)
{
  return s->fine.clock_fault && mode_of(s) != Mode::OFF;
}

void
set_age_fields(State *s, HTTPHdr *outgoing, bool insert_age)
{
  if (mode_of(s) == Mode::OFF) {
    return;
  }

  // An Age-Ms stored before fine time was turned on is someone else's estimate.
  outgoing->field_delete(AGE_MS_FIELD);
  if (!insert_age || !s->fine.times) {
    return;
  }

  const HttpCacheFine::Times &times = *s->fine.times;
  Clock                       clock = read_clock();
  auto age = HttpCacheFine::current_age_ms(times.age_value, times.request, times.response, clock.wall, clock.resolution);

  if (!age) {
    return;
  }

  HttpCacheFine::AgeFields fields = HttpCacheFine::age_fields(*age);

  outgoing->set_age(fields.age);
  if (s->txn_conf->cache_fine_age_header != 0 && fields.age_ms) {
    outgoing->value_set_int64(AGE_MS_FIELD, *fields.age_ms);
  }
}

void
set_not_modified_age(State *s, HTTPHdr *stored, HTTPHdr *outgoing)
{
  if (mode_of(s) == Mode::OFF || s->txn_conf->insert_age_in_response == 0) {
    return;
  }
  HttpTransactHeaders::insert_time_and_age_headers_in_response(s->request_sent_time, s->response_received_time, s->current.now,
                                                               stored, outgoing);
  set_age_fields(s, outgoing, true);
}

void
jitter_cache_control(State *s, HTTPHdr *outgoing)
{
  int percent = s->txn_conf->cache_fine_jitter;

  if (percent <= 0) {
    return;
  }

  // A line that does not fit is sent as received: an unvaried lifetime is still a valid one.
  char     line[1024];
  bool     both    = s->txn_conf->cache_fine_jitter_both != 0;
  bool     changed = false;
  uint32_t draw    = static_cast<uint32_t>(this_ethread()->generator.random() >> 32);

  // The age the recipient will subtract is the one in this header: Age-Ms where it is sent, Age otherwise.
  int64_t age = 0;

  if (MIMEField *fine = outgoing->field_find(AGE_MS_FIELD); fine != nullptr) {
    age = HttpCacheFine::parse_delta_ms(fine->value_get()).value_or(0);
  } else if (outgoing->presence(MIME_PRESENCE_AGE)) {
    age = static_cast<int64_t>(outgoing->get_age()) * 1000;
  }

  for (MIMEField *field = outgoing->field_find(static_cast<std::string_view>(MIME_FIELD_CACHE_CONTROL)); field != nullptr;
       field            = field->m_next_dup) {
    size_t len = 0;

    if (HttpCacheFine::jitter_line(field->value_get(), age, percent, both, draw, line, sizeof(line), len)) {
      outgoing->field_value_set(field, std::string_view{line, len});
      changed = true;
    }
  }
  if (changed) {
    Metrics::Counter::increment(http_rsb.cache_fine_jittered);
  }
}

bool
cached_info(State *s, TSCacheFineInfo *info)
{
  HTTPInfo *obj = s->cache_info.object_read;

  if (mode_of(s) == Mode::OFF || obj == nullptr || !s->fine.times || s->fine.clock_fault) {
    return false;
  }

  HttpCacheFine::Policy policy = policy_of(s, *obj->response_get());

  if (!policy.fine() || !policy.lifetime_ms) {
    return false;
  }

  const HttpCacheFine::Times &times = *s->fine.times;
  Clock                       clock = read_clock();
  auto age = HttpCacheFine::current_age_ms(times.age_value, times.request, times.response, clock.wall, clock.resolution);

  if (!age) {
    return false;
  }

  info->age_ms                    = *age;
  info->lifetime_ms               = bounded_lifetime(s, *policy.lifetime_ms, clock.resolution);
  info->stale_while_revalidate_ms = HttpCacheFine::round_down(policy.swr_ms, clock.resolution);
  info->stale_if_error_ms         = HttpCacheFine::round_down(policy.sie_ms, clock.resolution);
  return true;
}

void
count(const State *s)
{
  switch (s->fine.status) {
  case Status::USED:
    Metrics::Counter::increment(http_rsb.cache_fine_used);
    break;
  case Status::FALLBACK_POLICY:
    Metrics::Counter::increment(http_rsb.cache_fine_fallback_policy);
    break;
  case Status::FALLBACK_COMPANION:
    Metrics::Counter::increment(http_rsb.cache_fine_fallback_companion);
    break;
  case Status::FALLBACK_AGE:
    Metrics::Counter::increment(http_rsb.cache_fine_fallback_age);
    break;
  case Status::FALLBACK_RANGE:
    Metrics::Counter::increment(http_rsb.cache_fine_fallback_range);
    break;
  case Status::CLOCK:
    Metrics::Counter::increment(http_rsb.cache_fine_clock);
    break;
  case Status::KEPT:
    Metrics::Counter::increment(http_rsb.cache_fine_kept);
    break;
  case Status::NONE:
  case Status::COARSE:
    break;
  }
}

} // namespace HttpTransactFine

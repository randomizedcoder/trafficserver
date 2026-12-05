/** @file

  Millisecond cache freshness: companion directives, fine age and deadlines.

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

#include "proxy/http/HttpCacheFine.h"

#include <algorithm>
#include <cinttypes>
#include <cstdio>
#include <cstring>
#include <limits>
#include <vector>

#include "proxy/hdrs/HTTP.h"
#include "proxy/hdrs/MIME.h"

namespace HttpCacheFine
{
namespace
{
  constexpr int64_t INT64_TOP = std::numeric_limits<int64_t>::max();

  /// The value a delta-seconds argument too large to represent is taken as (RFC 9111 section 1.2.2).
  constexpr int64_t DELTA_SECONDS_OVERFLOW = int64_t{1} << 31;

  constexpr uint32_t VALID_BIT     = 0x80000000;
  constexpr uint32_t RESERVED_BIT  = 0x40000000;
  constexpr uint32_t FRACTION_MASK = 0x3FF;

  bool
  is_digit(char c)
  {
    return c >= '0' && c <= '9';
  }

  bool
  is_ows(char c)
  {
    return c == ' ' || c == '\t';
  }

  bool
  is_token_char(char c)
  {
    if ((c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || is_digit(c)) {
      return true;
    }
    return std::string_view{"!#$%&'*+-.^_`|~"}.find(c) != std::string_view::npos;
  }

  char
  lower(char c)
  {
    return (c >= 'A' && c <= 'Z') ? static_cast<char>(c - 'A' + 'a') : c;
  }

  std::string_view
  trim(std::string_view text)
  {
    while (!text.empty() && is_ows(text.front())) {
      text.remove_prefix(1);
    }
    while (!text.empty() && is_ows(text.back())) {
      text.remove_suffix(1);
    }
    return text;
  }

  bool
  equal_nocase(std::string_view text, std::string_view lower_name)
  {
    if (text.size() != lower_name.size()) {
      return false;
    }
    for (size_t i = 0; i < text.size(); ++i) {
      if (lower(text[i]) != lower_name[i]) {
        return false;
      }
    }
    return true;
  }

  int64_t
  add_saturating(int64_t a, int64_t b)
  {
    int64_t sum;

    if (__builtin_add_overflow(a, b, &sum)) {
      return b > 0 ? INT64_TOP : std::numeric_limits<int64_t>::min();
    }
    return sum;
  }

  /// @a b is not above @a a, so only the top of the range can be exceeded.
  int64_t
  subtract_saturating(int64_t a, int64_t b)
  {
    int64_t difference;

    if (__builtin_sub_overflow(a, b, &difference)) {
      return INT64_TOP;
    }
    return difference;
  }

  int64_t
  seconds_to_ms(int64_t seconds)
  {
    int64_t ms;

    if (__builtin_mul_overflow(seconds, int64_t{1000}, &ms)) {
      return INT64_TOP;
    }
    return ms;
  }

  /// A delta-seconds argument: digits only. A value too large is 2^31, as for the Age field.
  std::optional<int64_t>
  parse_delta_seconds(std::string_view text)
  {
    int64_t value = 0;

    if (text.empty()) {
      return std::nullopt;
    }
    for (char c : text) {
      if (!is_digit(c)) {
        return std::nullopt;
      }
      if (value <= DELTA_SECONDS_OVERFLOW) {
        value = value * 10 + (c - '0');
      }
    }
    return value > DELTA_SECONDS_OVERFLOW ? DELTA_SECONDS_OVERFLOW : value;
  }

  /// Split off the next list member of @a rest at a comma that is not inside a quoted string.
  std::string_view
  next_member(std::string_view &rest)
  {
    bool   quoted = false;
    size_t i      = 0;

    for (; i < rest.size(); ++i) {
      char c = rest[i];

      if (quoted) {
        if (c == '\\' && i + 1 < rest.size()) {
          ++i;
        } else if (c == '"') {
          quoted = false;
        }
      } else if (c == '"') {
        quoted = true;
      } else if (c == ',') {
        break;
      }
    }

    std::string_view member = rest.substr(0, i);

    rest.remove_prefix(i < rest.size() ? i + 1 : i);
    return member;
  }

  struct Slot {
    std::string_view name;
    Directive Directives::*member;
    bool                   companion;
  };

  // clang-format off
  constexpr Slot SLOTS[] = {
    {"max-age",                   &Directives::max_age,                   false},
    {"max-age-ms",                &Directives::max_age_ms,                true },
    {"s-maxage",                  &Directives::s_maxage,                  false},
    {"s-maxage-ms",               &Directives::s_maxage_ms,               true },
    {"stale-while-revalidate",    &Directives::stale_while_revalidate,    false},
    {"stale-while-revalidate-ms", &Directives::stale_while_revalidate_ms, true },
    {"stale-if-error",            &Directives::stale_if_error,            false},
    {"stale-if-error-ms",         &Directives::stale_if_error_ms,         true },
    {"min-fresh",                 &Directives::min_fresh,                 false},
    {"min-fresh-ms",              &Directives::min_fresh_ms,              true },
    {"max-stale",                 &Directives::max_stale,                 false},
    {"max-stale-ms",              &Directives::max_stale_ms,              true },
  };

  struct Flag {
    std::string_view  name;
    bool Directives::*member;
  };

  constexpr Flag FLAGS[] = {
    {"no-store",         &Directives::no_store        },
    {"no-cache",         &Directives::no_cache        },
    {"private",          &Directives::is_private      },
    {"must-revalidate",  &Directives::must_revalidate },
    {"proxy-revalidate", &Directives::proxy_revalidate},
  };
  // clang-format on

  /// The Integer of a Structured Fields member value, without its parameters.
  std::optional<int64_t>
  parse_sf_integer(std::string_view text)
  {
    if (!text.empty() && text.front() == '-') {
      return std::nullopt;
    }
    return parse_delta_ms(text);
  }

  void
  collect_member(Directives &out, std::string_view member, bool structured)
  {
    size_t name_length = 0;

    while (name_length < member.size() && is_token_char(member[name_length])) {
      ++name_length;
    }

    std::string_view name = member.substr(0, name_length);
    std::string_view rest = member.substr(name_length);

    for (const auto &flag : FLAGS) {
      if (equal_nocase(name, flag.name)) {
        out.*flag.member = true;
        return;
      }
    }

    for (const auto &slot : SLOTS) {
      // A Dictionary key is lower case only, so in a targeted field another case names something else.
      bool match = (slot.companion && structured) ? name == slot.name : equal_nocase(name, slot.name);

      if (!match) {
        continue;
      }

      Directive &directive = out.*slot.member;

      if (rest.empty() && slot.member == &Directives::max_stale && !directive.present()) {
        out.max_stale_any = true;
        return;
      }
      if (directive.present() || rest.empty() || rest.front() != '=') {
        directive.state = Directive::State::INVALID;
        return;
      }

      std::string_view argument = rest.substr(1);

      if (structured) {
        argument = argument.substr(0, argument.find(';'));
      }

      std::optional<int64_t> value;

      if (!slot.companion) {
        value = parse_delta_seconds(argument);
      } else if (structured) {
        value = parse_sf_integer(argument);
      } else {
        value = parse_delta_ms(argument);
      }

      if (value) {
        directive.state = Directive::State::VALID;
        directive.value = *value;
      } else {
        directive.state = Directive::State::INVALID;
      }
      return;
    }
  }

  /// A companion that is present and cannot be used with its base.
  bool
  defective(const Directive &base, const Directive &companion)
  {
    return companion.present() && !(companion.valid() && base.valid());
  }

  bool
  paired(const Directive &base, const Directive &companion)
  {
    return companion.valid() && base.valid();
  }

  /// One value of an integer field such as Age: digits only, with optional surrounding space.
  std::optional<int64_t>
  parse_age_seconds(std::string_view text)
  {
    constexpr size_t MAX_DIGITS = 18;
    int64_t          value      = 0;

    text = trim(text);
    if (text.empty() || text.size() > MAX_DIGITS) {
      return std::nullopt;
    }
    for (char c : text) {
      if (!is_digit(c)) {
        return std::nullopt;
      }
      value = value * 10 + (c - '0');
    }
    return value;
  }

  /// The Age-Ms field value: one Structured Fields Item that is a non-negative Integer. Parameters are ignored.
  std::optional<int64_t>
  parse_age_ms_item(std::string_view text)
  {
    text = trim(text);

    size_t digits = 0;

    while (digits < text.size() && is_digit(text[digits])) {
      ++digits;
    }

    std::string_view parameters = text.substr(digits);

    if (!parameters.empty()) {
      if (parameters.front() != ';') {
        return std::nullopt;
      }

      // A comma outside a parameter's quoted string starts a second list member.
      std::string_view remaining = parameters;

      next_member(remaining);
      if (remaining.data() != parameters.data() + parameters.size()) {
        return std::nullopt;
      }
    }
    return parse_delta_ms(text.substr(0, digits));
  }
} // namespace

std::string_view
status_name(Status status)
{
  switch (status) {
  case Status::USED:
    return "used";
  case Status::COARSE:
    return "coarse";
  case Status::FALLBACK_POLICY:
    return "fallback:policy";
  case Status::FALLBACK_COMPANION:
    return "fallback:companion";
  case Status::FALLBACK_AGE:
    return "fallback:age";
  case Status::FALLBACK_RANGE:
    return "fallback:range";
  case Status::CLOCK:
    return "clock";
  case Status::KEPT:
    return "kept";
  case Status::NONE:
    break;
  }
  return "-";
}

std::optional<int64_t>
parse_delta_ms(std::string_view text)
{
  constexpr size_t MAX_DIGITS = 15;
  int64_t          value      = 0;

  if (text.empty() || text.size() > MAX_DIGITS) {
    return std::nullopt;
  }
  for (char c : text) {
    if (!is_digit(c)) {
      return std::nullopt;
    }
    value = value * 10 + (c - '0');
  }
  return value;
}

bool
Directives::any_companion() const
{
  return max_age_ms.present() || s_maxage_ms.present() || stale_while_revalidate_ms.present() || stale_if_error_ms.present() ||
         min_fresh_ms.present() || max_stale_ms.present();
}

Directives
collect(std::span<const std::string_view> lines, bool structured)
{
  Directives out;

  for (std::string_view rest : lines) {
    while (!rest.empty()) {
      std::string_view member = trim(next_member(rest));

      if (!member.empty()) {
        collect_member(out, member, structured);
      }
    }
  }
  return out;
}

Directives
collect(const HTTPHdr &hdr, const std::string_view *targeted, size_t targeted_count)
{
  const MIMEField *field      = nullptr;
  bool             structured = false;

  for (size_t i = 0; i < targeted_count && field == nullptr; ++i) {
    field = hdr.field_find(targeted[i]);
  }
  if (field != nullptr) {
    structured = true;
  } else {
    field = hdr.field_find(static_cast<std::string_view>(MIME_FIELD_CACHE_CONTROL));
  }

  std::vector<std::string_view> lines;

  for (; field != nullptr; field = field->m_next_dup) {
    lines.push_back(field->value_get());
  }
  return collect(lines, structured);
}

Policy
response_policy(const Directives &d, bool shared, int http_status)
{
  Policy policy;

  if (d.no_store || d.no_cache || (shared && d.is_private)) {
    return policy;
  }

  bool             by_s_maxage  = shared && d.s_maxage.present();
  const Directive &base         = by_s_maxage ? d.s_maxage : d.max_age;
  const Directive &companion    = by_s_maxage ? d.s_maxage_ms : d.max_age_ms;
  bool             stale_ok     = !by_s_maxage && !d.must_revalidate && !(shared && d.proxy_revalidate);
  bool             fine_allowed = http_status == 200;
  bool             effective    = false;

  if (base.valid()) {
    if (fine_allowed && companion.valid()) {
      policy.lifetime_ms = companion.value;
      effective          = true;
    } else {
      policy.lifetime_ms = seconds_to_ms(base.value);
    }
  }

  if (stale_ok) {
    auto window = [&](const Directive &window_base, const Directive &window_companion) -> int64_t {
      if (!window_base.valid()) {
        return 0;
      }
      if (fine_allowed && window_companion.valid()) {
        effective = true;
        return window_companion.value;
      }
      return seconds_to_ms(window_base.value);
    };

    policy.swr_ms = window(d.stale_while_revalidate, d.stale_while_revalidate_ms);
    policy.sie_ms = window(d.stale_if_error, d.stale_if_error_ms);
  }

  if (!fine_allowed) {
    policy.status = d.any_companion() ? Status::FALLBACK_POLICY : Status::COARSE;
  } else if (effective) {
    policy.status = Status::USED;
  } else if (defective(d.max_age, d.max_age_ms) || defective(d.s_maxage, d.s_maxage_ms) ||
             defective(d.stale_while_revalidate, d.stale_while_revalidate_ms) || defective(d.stale_if_error, d.stale_if_error_ms)) {
    policy.status = Status::FALLBACK_COMPANION;
  } else {
    policy.status = Status::COARSE;
  }
  return policy;
}

std::optional<int64_t>
received_age(Mode mode, std::span<const std::string_view> age, std::span<const std::string_view> age_ms)
{
  switch (mode) {
  case Mode::ORIGIN:
    // Either field says the response was not generated or validated by the origin for this request.
    if (age.empty() && age_ms.empty()) {
      return 0;
    }
    return std::nullopt;
  case Mode::TRUSTED: {
    if (age.size() != 1 || age_ms.size() != 1) {
      return std::nullopt;
    }

    auto seconds = parse_age_seconds(age[0]);
    auto ms      = parse_age_ms_item(age_ms[0]);

    if (!seconds || !ms || *seconds != *ms / 1000) {
      return std::nullopt;
    }
    return ms;
  }
  case Mode::OFF:
    break;
  }
  return std::nullopt;
}

std::optional<int64_t>
kept_age(Mode mode, const Times *previous, int64_t request_sent)
{
  if (mode != Mode::TRUSTED || previous == nullptr) {
    return std::nullopt;
  }
  return current_age_ms(previous->age_value, previous->request, previous->response, request_sent, 1);
}

std::optional<int64_t>
current_age_ms(int64_t age_value, int64_t request, int64_t response, int64_t now, int64_t resolution)
{
  if (age_value < 0 || response < request || now < response) {
    return std::nullopt;
  }
  if (resolution < 1) {
    resolution = 1;
  }

  int64_t response_delay = subtract_saturating(response, request);
  int64_t resident_time  = subtract_saturating(now, response);
  int64_t age            = add_saturating(add_saturating(age_value, response_delay), resident_time);

  // Up, so that a coarse clock never makes a response look younger than it is.
  if (int64_t remainder = age % resolution; remainder != 0) {
    age = add_saturating(age, resolution - remainder);
  }
  return age;
}

int64_t
round_down(int64_t duration, int64_t resolution)
{
  if (duration <= 0) {
    return 0;
  }
  if (resolution < 1) {
    resolution = 1;
  }
  return duration - duration % resolution;
}

Freshness
freshness(int64_t age, int64_t lifetime, int64_t swr, int64_t sie)
{
  Freshness result;

  if (age < 0) {
    return result;
  }
  if (lifetime < 0) {
    lifetime = 0;
  }
  if (age < lifetime) {
    result.fresh = true;
    return result;
  }

  // Compared as time spent stale, so that a large lifetime and window cannot overflow a sum.
  int64_t staleness = age - lifetime;

  result.stale_while_revalidate = staleness < swr;
  result.stale_if_error         = staleness < sie;
  return result;
}

RequestLimits
request_limits(const Directives &d, bool use_companions)
{
  RequestLimits limits;

  auto limit = [&](const Directive &base, const Directive &companion) -> std::optional<int64_t> {
    if (!base.valid()) {
      return std::nullopt;
    }
    if (use_companions && paired(base, companion)) {
      return companion.value;
    }
    return seconds_to_ms(base.value);
  };

  limits.max_age_ms    = limit(d.max_age, d.max_age_ms);
  limits.min_fresh_ms  = limit(d.min_fresh, d.min_fresh_ms);
  limits.max_stale_any = d.max_stale_any;
  if (!limits.max_stale_any) {
    limits.max_stale_ms = limit(d.max_stale, d.max_stale_ms);
  }
  return limits;
}

bool
request_acceptable(int64_t age, int64_t lifetime, const RequestLimits &limits)
{
  if (age < 0) {
    return false;
  }
  if (limits.max_age_ms && age > *limits.max_age_ms) {
    return false;
  }
  if (age < lifetime) {
    return !limits.min_fresh_ms || lifetime - age >= *limits.min_fresh_ms;
  }

  // A stale response has no freshness left for min-fresh to be satisfied by.
  if (limits.min_fresh_ms) {
    return false;
  }
  if (limits.max_stale_any) {
    return true;
  }
  return limits.max_stale_ms && age - (lifetime < 0 ? 0 : lifetime) <= *limits.max_stale_ms;
}

uint32_t
pack(const Fractions &fractions)
{
  return VALID_BIT | (static_cast<uint32_t>(fractions.age % 1000) << 20) |
         (static_cast<uint32_t>(fractions.response % 1000) << 10) | static_cast<uint32_t>(fractions.request % 1000);
}

std::optional<Fractions>
unpack(uint32_t word)
{
  if ((word & VALID_BIT) == 0 || (word & RESERVED_BIT) != 0) {
    return std::nullopt;
  }

  Fractions fractions;

  fractions.request  = word & FRACTION_MASK;
  fractions.response = (word >> 10) & FRACTION_MASK;
  fractions.age      = (word >> 20) & FRACTION_MASK;
  if (fractions.request > 999 || fractions.response > 999 || fractions.age > 999) {
    return std::nullopt;
  }
  return fractions;
}

bool
clock_continuous(uint32_t stored, uint32_t current)
{
  uint32_t forwards  = current - stored;
  uint32_t backwards = stored - current;

  return forwards <= CLOCK_TOLERANCE_MS || backwards <= CLOCK_TOLERANCE_MS;
}

AgeFields
age_fields(int64_t age_ms)
{
  AgeFields fields;

  if (age_ms < 0) {
    return fields;
  }
  fields.age = age_ms / 1000;
  if (age_ms <= MAX_DELTA_MS) {
    fields.age_ms = age_ms;
  }
  return fields;
}

std::optional<uint32_t>
log_due(LogLimiter &limiter, Status reason, int64_t now_ms)
{
  size_t index = static_cast<size_t>(reason);

  if (index >= STATUS_COUNT) {
    return std::nullopt;
  }

  int64_t second = now_ms / 1000;

  if (limiter.seen[index] && second == limiter.second[index]) {
    ++limiter.skipped[index];
    return std::nullopt;
  }

  // After a step backwards the count belongs to a second that has not happened yet.
  uint32_t skipped = (limiter.seen[index] && second < limiter.second[index]) ? 0 : limiter.skipped[index];

  limiter.seen[index]    = true;
  limiter.second[index]  = second;
  limiter.skipped[index] = 0;
  return skipped;
}

int64_t
jitter(int64_t v, int64_t age, int percent, bool both, uint32_t draw)
{
  constexpr int64_t MAX_SPAN = std::numeric_limits<int32_t>::max();

  if (v <= 0 || v > MAX_DELTA_MS || percent <= 0 || age >= v) {
    return v;
  }
  percent = std::min(percent, MAX_JITTER_PERCENT);

  // Only what the recipient has left can be taken away: a lifetime lowered below the age it is sent with arrives stale,
  // and the recipient asks again at once. Each span has to fit 31 bits for the product below to fit 64.
  int64_t lower = std::min((v - std::max<int64_t>(age, 0)) * percent / 100, MAX_SPAN);
  int64_t raise = both ? std::min(v * percent / 100, MAX_SPAN) : 0;

  if (lower + raise == 0) {
    return v;
  }

  uint64_t width  = static_cast<uint64_t>(lower + raise) + 1;
  int64_t  offset = static_cast<int64_t>((static_cast<uint64_t>(draw) * width) >> 32);

  return std::min(v - lower + offset, MAX_DELTA_MS);
}

bool
jitter_line(std::string_view in, int64_t age, int percent, bool both, uint32_t draw, char *out, size_t cap, size_t &len)
{
  static constexpr std::string_view LIFETIMES[] = {"max-age-ms", "s-maxage-ms"};
  static constexpr std::string_view WINDOWS[]   = {"stale-while-revalidate-ms", "stale-if-error-ms"};

  std::string_view rest    = in;
  const char      *copied  = in.data(); // everything before this is already in out
  size_t           used    = 0;
  bool             changed = false;

  auto append = [&](const char *data, size_t size) {
    if (size > cap - used) {
      return false;
    }
    memcpy(out + used, data, size);
    used += size;
    return true;
  };

  while (!rest.empty()) {
    std::string_view member      = trim(next_member(rest));
    size_t           name_length = 0;

    while (name_length < member.size() && is_token_char(member[name_length])) {
      ++name_length;
    }
    if (name_length + 1 >= member.size() || member[name_length] != '=') {
      continue;
    }

    std::string_view name     = member.substr(0, name_length);
    bool             lifetime = false;
    bool             window   = false;

    for (std::string_view companion : LIFETIMES) {
      lifetime = lifetime || equal_nocase(name, companion);
    }
    for (std::string_view companion : WINDOWS) {
      window = window || equal_nocase(name, companion);
    }

    std::string_view argument = member.substr(name_length + 1);
    auto             value    = lifetime || window ? parse_delta_ms(argument) : std::nullopt;

    if (!value) {
      continue;
    }

    // A stale window starts where the lifetime ends, so the age takes nothing from it.
    int64_t varied = jitter(*value, lifetime ? age : 0, percent, both, draw);

    if (varied == *value) {
      continue;
    }

    char digits[24];
    int  count = snprintf(digits, sizeof(digits), "%" PRId64, varied);

    if (!append(copied, argument.data() - copied) || !append(digits, count)) {
      return false;
    }
    copied  = argument.data() + argument.size();
    changed = true;
  }

  if (!changed || !append(copied, in.data() + in.size() - copied)) {
    return false;
  }
  len = used;
  return true;
}

} // namespace HttpCacheFine

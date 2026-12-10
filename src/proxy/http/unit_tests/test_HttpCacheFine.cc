/** @file

  Tables for millisecond cache freshness. Each row names its kind, says what
  it shows and gives the expected outcome.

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

#include <cstdint>
#include <limits>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

#include "proxy/http/HttpCacheFine.h"
#include "proxy/hdrs/HTTP.h"
#include "proxy/hdrs/MIME.h"
#include "tsutil/PostScript.h"

#include <catch2/catch_test_macros.hpp>
#include <catch2/generators/catch_generators.hpp>
#include <catch2/generators/catch_generators_range.hpp>

using namespace std::string_view_literals;
using namespace HttpCacheFine;

namespace
{
enum class Kind { POSITIVE, NEGATIVE, BOUNDARY, CORNER };

constexpr Kind P = Kind::POSITIVE;
constexpr Kind N = Kind::NEGATIVE;
constexpr Kind B = Kind::BOUNDARY;
constexpr Kind C = Kind::CORNER;

constexpr std::nullopt_t NONE      = std::nullopt;
constexpr int64_t        INT64_TOP = std::numeric_limits<int64_t>::max();

/// A table that loses one kind of row no longer tests what it claims to.
template <typename Row>
void
require_every_kind(const std::vector<Row> &rows)
{
  int count[4] = {0, 0, 0, 0};

  for (const auto &row : rows) {
    ++count[static_cast<int>(row.kind)];
  }
  CHECK(count[static_cast<int>(P)] > 0);
  CHECK(count[static_cast<int>(N)] > 0);
  CHECK(count[static_cast<int>(B)] > 0);
  CHECK(count[static_cast<int>(C)] > 0);
}

void
append(std::string &out, std::string_view name, const Directive &directive)
{
  if (!directive.present()) {
    return;
  }
  if (!out.empty()) {
    out += ' ';
  }
  out += name;
  out += '=';
  out += directive.valid() ? std::to_string(directive.value) : "!";
}

void
append(std::string &out, std::string_view name, bool flag)
{
  if (flag) {
    if (!out.empty()) {
      out += ' ';
    }
    out += name;
  }
}

/// Directives as text, in a fixed order: `name=value`, or `name=!` when invalid. Absent ones are left out.
std::string
summarize(const Directives &d)
{
  std::string out;

  append(out, "max-age", d.max_age);
  append(out, "max-age-ms", d.max_age_ms);
  append(out, "s-maxage", d.s_maxage);
  append(out, "s-maxage-ms", d.s_maxage_ms);
  append(out, "swr", d.stale_while_revalidate);
  append(out, "swr-ms", d.stale_while_revalidate_ms);
  append(out, "sie", d.stale_if_error);
  append(out, "sie-ms", d.stale_if_error_ms);
  append(out, "min-fresh", d.min_fresh);
  append(out, "min-fresh-ms", d.min_fresh_ms);
  append(out, "max-stale", d.max_stale);
  append(out, "max-stale-ms", d.max_stale_ms);
  append(out, "max-stale-any", d.max_stale_any);
  append(out, "no-store", d.no_store);
  append(out, "no-cache", d.no_cache);
  append(out, "private", d.is_private);
  append(out, "must-revalidate", d.must_revalidate);
  append(out, "proxy-revalidate", d.proxy_revalidate);
  return out;
}

Directives
collect_one(std::string_view line, bool structured = false)
{
  std::string_view lines[] = {line};

  return collect(lines, structured);
}
} // namespace

// ---------------------------------------------------------------------------
// U1 parse_delta_ms
// ---------------------------------------------------------------------------

namespace
{
struct ParseRow {
  Kind                   kind;
  const char            *description;
  std::string_view       input;
  std::optional<int64_t> expected;
};

// clang-format off
const std::vector<ParseRow> parse_rows = {
  {P, "zero is a value",                                   "0",                0},
  {P, "typical value",                                     "200",              200},
  {P, "leading zeros are digits",                          "000200",           200},
  {B, "one digit",                                         "7",                7},
  {B, "2^31 seconds in milliseconds fits",                 "2147483648000",    2147483648000},
  {B, "fifteen digits is the largest value",               "999999999999999",  999999999999999},
  {B, "sixteen digits is invalid",                         "1000000000000000", NONE},
  {C, "sixteen zeros: the digit count governs",            "0000000000000000", NONE},
  {C, "fifteen zeros",                                     "000000000000000",  0},
  {N, "no digits",                                         "",                 NONE},
  {N, "plus sign",                                         "+200",             NONE},
  {N, "minus sign",                                        "-1",               NONE},
  {N, "fraction",                                          "0.2",              NONE},
  {N, "fraction with a zero part",                         "200.0",            NONE},
  {N, "unit suffix",                                       "200ms",            NONE},
  {N, "quoted-string form",                                "\"200\"",          NONE},
  {N, "exponent",                                          "1e3",              NONE},
  {N, "hexadecimal",                                       "0x10",             NONE},
  {N, "leading space",                                     " 200",             NONE},
  {N, "trailing space",                                    "200 ",             NONE},
  {C, "inner space",                                       "2 00",             NONE},
  {C, "digits that are not ASCII",                         "٢٠٠", NONE},
  {C, "digit followed by a NUL",                           "2\0"sv,            NONE},
};
// clang-format on
} // namespace

TEST_CASE("fine: parse_delta_ms", "[fine][parse]")
{
  auto row = GENERATE(from_range(parse_rows));

  CAPTURE(row.description);
  CHECK(parse_delta_ms(row.input) == row.expected);
}

TEST_CASE("fine: parse_delta_ms table has every kind", "[fine][parse]")
{
  require_every_kind(parse_rows);
}

// ---------------------------------------------------------------------------
// U2 collect
// ---------------------------------------------------------------------------

namespace
{
struct CollectRow {
  Kind                          kind;
  const char                   *description;
  std::vector<std::string_view> lines;
  bool                          structured;
  const char                   *expected; ///< Output of summarize().
};

// clang-format off
const std::vector<CollectRow> collect_rows = {
  {P, "base and companion on one line",
   {"max-age=0, max-age-ms=200"}, false, "max-age=0 max-age-ms=200"},
  {P, "split across two field lines",
   {"max-age=0", "max-age-ms=200"}, false, "max-age=0 max-age-ms=200"},
  {P, "name is case-insensitive",
   {"Max-Age=0, MAX-AGE-MS=200"}, false, "max-age=0 max-age-ms=200"},
  {P, "all four response companions",
   {"max-age=0, max-age-ms=200, stale-while-revalidate=0, stale-while-revalidate-ms=200, "
    "stale-if-error=1, stale-if-error-ms=1500, s-maxage=0, s-maxage-ms=100"},
   false, "max-age=0 max-age-ms=200 s-maxage=0 s-maxage-ms=100 swr=0 swr-ms=200 sie=1 sie-ms=1500"},
  {P, "request directives",
   {"max-age=1, max-age-ms=1750, min-fresh=0, min-fresh-ms=500, max-stale=0, max-stale-ms=300"},
   false, "max-age=1 max-age-ms=1750 min-fresh=0 min-fresh-ms=500 max-stale=0 max-stale-ms=300"},
  {P, "flags are recorded",
   {"no-store, no-cache, private, must-revalidate, proxy-revalidate"},
   false, "no-store no-cache private must-revalidate proxy-revalidate"},
  {P, "no space after the comma",
   {"max-age=0,max-age-ms=200"}, false, "max-age=0 max-age-ms=200"},
  {P, "extra space and empty members",
   {" max-age=0 ,, \tmax-age-ms=200 ,"}, false, "max-age=0 max-age-ms=200"},
  {N, "companion repeated",
   {"max-age=0, max-age-ms=200, max-age-ms=300"}, false, "max-age=0 max-age-ms=!"},
  {C, "companion repeated with equal values",
   {"max-age=0, max-age-ms=200, max-age-ms=200"}, false, "max-age=0 max-age-ms=!"},
  {C, "companion repeated across field lines",
   {"max-age=0, max-age-ms=200", "max-age-ms=200"}, false, "max-age=0 max-age-ms=!"},
  {C, "companion repeated in another case",
   {"max-age=0, max-age-ms=200, Max-Age-Ms=200"}, false, "max-age=0 max-age-ms=!"},
  {N, "companion without argument",
   {"max-age=0, max-age-ms"}, false, "max-age=0 max-age-ms=!"},
  {N, "companion with empty argument",
   {"max-age=0, max-age-ms="}, false, "max-age=0 max-age-ms=!"},
  {N, "companion quoted",
   {"max-age=0, max-age-ms=\"200\""}, false, "max-age=0 max-age-ms=!"},
  {N, "companion with a fraction",
   {"max-age=0, max-age-ms=0.2"}, false, "max-age=0 max-age-ms=!"},
  {N, "companion with sixteen digits",
   {"max-age=0, max-age-ms=1000000000000000"}, false, "max-age=0 max-age-ms=!"},
  {N, "companion with a parameter outside a targeted field",
   {"max-age=0, max-age-ms=200;x=1"}, false, "max-age=0 max-age-ms=!"},
  {N, "base repeated",
   {"max-age=1, max-age=2, max-age-ms=200"}, false, "max-age=! max-age-ms=200"},
  {N, "base without argument",
   {"max-age, max-age-ms=200"}, false, "max-age=! max-age-ms=200"},
  {N, "base negative",
   {"max-age=-1, max-age-ms=200"}, false, "max-age=! max-age-ms=200"},
  {N, "base quoted",
   {"max-age=\"1\", max-age-ms=200"}, false, "max-age=! max-age-ms=200"},
  {B, "base above 2^31 is 2^31",
   {"max-age=99999999999999999999"}, false, "max-age=2147483648"},
  {B, "base at the largest 31-bit value",
   {"max-age=2147483647"}, false, "max-age=2147483647"},
  {B, "empty field",
   {""}, false, ""},
  {B, "no field lines",
   {}, false, ""},
  {C, "longer name is another directive",
   {"max-age=0, max-age-msx=200"}, false, "max-age=0"},
  {C, "prefixed name is another directive",
   {"max-age=0, x-max-age-ms=200"}, false, "max-age=0"},
  {C, "companion is never read as its base",
   {"max-age-ms=200"}, false, "max-age-ms=200"},
  {C, "text inside another directive's quoted string",
   {"max-age=0, ext=\"a, max-age-ms=5\""}, false, "max-age=0"},
  {C, "escaped quote inside a quoted string",
   {"max-age=0, ext=\"a\\\", max-age-ms=5\""}, false, "max-age=0"},
  {C, "space before the equals sign",
   {"max-age=0, max-age-ms =200"}, false, "max-age=0 max-age-ms=!"},
  {C, "space after the equals sign",
   {"max-age=0, max-age-ms= 200"}, false, "max-age=0 max-age-ms=!"},
  {C, "max-stale without argument accepts anything",
   {"max-stale, max-stale-ms=100"}, false, "max-stale-ms=100 max-stale-any"},
  {P, "targeted field",
   {"max-age=0, max-age-ms=200"}, true, "max-age=0 max-age-ms=200"},
  {C, "targeted member with a parameter",
   {"max-age=0, max-age-ms=200;x=1"}, true, "max-age=0 max-age-ms=200"},
  {N, "targeted member is a Decimal",
   {"max-age=0, max-age-ms=200.0"}, true, "max-age=0 max-age-ms=!"},
  {N, "targeted member is negative",
   {"max-age=0, max-age-ms=-1"}, true, "max-age=0 max-age-ms=!"},
  {N, "targeted member is a String",
   {"max-age=0, max-age-ms=\"200\""}, true, "max-age=0 max-age-ms=!"},
  {N, "targeted member without a value is a Boolean",
   {"max-age=0, max-age-ms"}, true, "max-age=0 max-age-ms=!"},
  {C, "targeted key in upper case is not the companion",
   {"max-age=0, MAX-AGE-MS=200"}, true, "max-age=0"},
};
// clang-format on
} // namespace

TEST_CASE("fine: collect", "[fine][collect]")
{
  auto row = GENERATE(from_range(collect_rows));

  CAPTURE(row.description);
  CHECK(summarize(collect(row.lines, row.structured)) == row.expected);
}

TEST_CASE("fine: collect table has every kind", "[fine][collect]")
{
  require_every_kind(collect_rows);
}

namespace
{
struct Field {
  std::string_view name;
  std::string_view value;
};

struct HeaderRow {
  Kind               kind;
  const char        *description;
  std::vector<Field> fields;
  const char        *expected;
};

// The targeted list for every row is CDN-Cache-Control, then Example-Cache-Control.
// clang-format off
const std::vector<HeaderRow> header_rows = {
  {P, "Cache-Control when no targeted field is present",
   {{"Cache-Control", "max-age=0, max-age-ms=200"}}, "max-age=0 max-age-ms=200"},
  {P, "targeted field is chosen over Cache-Control",
   {{"CDN-Cache-Control", "max-age=0, max-age-ms=200"}, {"Cache-Control", "max-age=60"}}, "max-age=0 max-age-ms=200"},
  {P, "Cache-Control on two field lines",
   {{"Cache-Control", "max-age=0"}, {"Cache-Control", "max-age-ms=200"}}, "max-age=0 max-age-ms=200"},
  {N, "companion only in Cache-Control, targeted field chosen",
   {{"CDN-Cache-Control", "max-age=0"}, {"Cache-Control", "max-age=0, max-age-ms=200"}}, "max-age=0"},
  {N, "base only in Cache-Control, companion in the targeted field",
   {{"CDN-Cache-Control", "max-age-ms=200"}, {"Cache-Control", "max-age=0"}}, "max-age-ms=200"},
  {B, "no cache control field at all",
   {{"Content-Type", "text/plain"}}, ""},
  {B, "first listed targeted field wins",
   {{"Example-Cache-Control", "max-age=5"}, {"CDN-Cache-Control", "max-age=0, max-age-ms=200"}}, "max-age=0 max-age-ms=200"},
  {C, "second listed targeted field when the first is absent",
   {{"Example-Cache-Control", "max-age=0, max-age-ms=200"}, {"Cache-Control", "max-age=60"}}, "max-age=0 max-age-ms=200"},
  {C, "upper-case companion key in a targeted field is not used",
   {{"CDN-Cache-Control", "max-age=0, MAX-AGE-MS=200"}}, "max-age=0"},
  {C, "upper-case companion name in Cache-Control is used",
   {{"Cache-Control", "max-age=0, MAX-AGE-MS=200"}}, "max-age=0 max-age-ms=200"},
  {C, "companion repeated across Cache-Control lines",
   {{"Cache-Control", "max-age=0, max-age-ms=200"}, {"Cache-Control", "max-age-ms=200"}}, "max-age=0 max-age-ms=!"},
};
// clang-format on
} // namespace

TEST_CASE("fine: collect from a header", "[fine][collect]")
{
  static const std::string_view targeted[] = {"CDN-Cache-Control"sv, "Example-Cache-Control"sv};

  url_init();
  mime_init();
  http_init();

  auto row = GENERATE(from_range(header_rows));

  CAPTURE(row.description);

  HTTPHdr        hdr;
  ts::PostScript hdr_defer([&]() -> void { hdr.destroy(); });

  hdr.create(HTTPType::RESPONSE);
  for (const auto &f : row.fields) {
    MIMEField *field = hdr.field_create(f.name);

    hdr.field_value_set(field, f.value);
    hdr.field_attach(field);
  }
  CHECK(summarize(collect(hdr, targeted, 2)) == row.expected);
}

TEST_CASE("fine: collect from a header table has every kind", "[fine][collect]")
{
  require_every_kind(header_rows);
}

// ---------------------------------------------------------------------------
// U3 response_policy
// ---------------------------------------------------------------------------

namespace
{
struct PolicyRow {
  Kind                   kind;
  const char            *description;
  std::string_view       cache_control;
  bool                   shared;
  int                    http_status;
  std::optional<int64_t> lifetime;
  int64_t                swr;
  int64_t                sie;
  Status                 status;
};

// clang-format off
const std::vector<PolicyRow> policy_rows = {
  {P, "canonical pair",
   "max-age=0, max-age-ms=200", true, 200, 200, 0, 0, Status::USED},
  {P, "companion above its base",
   "max-age=1, max-age-ms=1250", true, 200, 1250, 0, 0, Status::USED},
  {P, "companion below its base",
   "max-age=60, max-age-ms=200", true, 200, 200, 0, 0, Status::USED},
  {P, "base only is converted",
   "max-age=1", true, 200, 1000, 0, 0, Status::COARSE},
  {P, "stale windows paired",
   "max-age=0, max-age-ms=200, stale-while-revalidate=0, stale-while-revalidate-ms=200, stale-if-error=1, stale-if-error-ms=1500",
   true, 200, 200, 200, 1500, Status::USED},
  {P, "window companion with a whole-second lifetime",
   "max-age=1, stale-while-revalidate=0, stale-while-revalidate-ms=200", true, 200, 1000, 200, 0, Status::USED},
  {P, "whole-second windows are converted",
   "max-age=1, stale-while-revalidate=3, stale-if-error=5", true, 200, 1000, 3000, 5000, Status::COARSE},
  {P, "s-maxage pair wins over the max-age pair",
   "max-age=0, max-age-ms=200, s-maxage=0, s-maxage-ms=100", true, 200, 100, 0, 0, Status::USED},
  {P, "private cache ignores the s-maxage pair",
   "max-age=0, max-age-ms=200, s-maxage=0, s-maxage-ms=100", false, 200, 200, 0, 0, Status::USED},
  {B, "companion equals its base",
   "max-age=1, max-age-ms=1000", true, 200, 1000, 0, 0, Status::USED},
  {B, "zero companion",
   "max-age=0, max-age-ms=0", true, 200, 0, 0, 0, Status::USED},
  {B, "largest companion",
   "max-age=0, max-age-ms=999999999999999", true, 200, 999999999999999, 0, 0, Status::USED},
  {B, "largest 31-bit base is converted without overflow",
   "max-age=2147483647", true, 200, 2147483647000, 0, 0, Status::COARSE},
  {N, "companion without its base",
   "max-age-ms=200", true, 200, NONE, 0, 0, Status::FALLBACK_COMPANION},
  {N, "companion malformed",
   "max-age=1, max-age-ms=0.2", true, 200, 1000, 0, 0, Status::FALLBACK_COMPANION},
  {N, "companion repeated",
   "max-age=1, max-age-ms=200, max-age-ms=200", true, 200, 1000, 0, 0, Status::FALLBACK_COMPANION},
  {N, "base repeated",
   "max-age=1, max-age=2, max-age-ms=200", true, 200, NONE, 0, 0, Status::FALLBACK_COMPANION},
  {N, "s-maxage-ms on a max-age base",
   "max-age=1, s-maxage-ms=200", true, 200, 1000, 0, 0, Status::FALLBACK_COMPANION},
  {N, "max-age-ms on an s-maxage base",
   "s-maxage=1, max-age-ms=200", true, 200, 1000, 0, 0, Status::FALLBACK_COMPANION},
  {C, "s-maxage present, only max-age paired",
   "s-maxage=1, max-age=0, max-age-ms=200", true, 200, 1000, 0, 0, Status::COARSE},
  {C, "stale window with s-maxage at a shared cache",
   "s-maxage=0, s-maxage-ms=200, stale-while-revalidate=0, stale-while-revalidate-ms=200, stale-if-error=1, stale-if-error-ms=1500",
   true, 200, 200, 0, 0, Status::USED},
  {C, "stale window with s-maxage at a private cache",
   "max-age=0, max-age-ms=200, s-maxage=0, stale-while-revalidate=0, stale-while-revalidate-ms=200",
   false, 200, 200, 200, 0, Status::USED},
  {C, "stale window with must-revalidate",
   "max-age=0, max-age-ms=200, must-revalidate, stale-while-revalidate=0, stale-while-revalidate-ms=200",
   true, 200, 200, 0, 0, Status::USED},
  {C, "stale window with proxy-revalidate at a shared cache",
   "max-age=0, max-age-ms=200, proxy-revalidate, stale-while-revalidate=0, stale-while-revalidate-ms=200, stale-if-error=1, "
   "stale-if-error-ms=1500",
   true, 200, 200, 0, 0, Status::USED},
  {C, "stale window with proxy-revalidate at a private cache",
   "max-age=0, max-age-ms=200, proxy-revalidate, stale-while-revalidate=0, stale-while-revalidate-ms=200",
   false, 200, 200, 200, 0, Status::USED},
  {C, "invalid window companion beside a valid lifetime pair",
   "max-age=0, max-age-ms=200, stale-while-revalidate=1, stale-while-revalidate-ms=x", true, 200, 200, 1000, 0, Status::USED},
  {C, "window companion without its base",
   "max-age=0, max-age-ms=200, stale-while-revalidate-ms=200", true, 200, 200, 0, 0, Status::USED},
  {C, "invalid lifetime companion beside a valid window pair",
   "max-age=1, max-age-ms=x, stale-while-revalidate=0, stale-while-revalidate-ms=200", true, 200, 1000, 200, 0, Status::USED},
  {C, "window pair made useless by must-revalidate, nothing else fine",
   "max-age=1, must-revalidate, stale-while-revalidate=0, stale-while-revalidate-ms=200", true, 200, 1000, 0, 0, Status::COARSE},
  {N, "no-store with a pair",
   "no-store, max-age=0, max-age-ms=200", true, 200, NONE, 0, 0, Status::COARSE},
  {N, "private with a pair at a shared cache",
   "private, max-age=0, max-age-ms=200", true, 200, NONE, 0, 0, Status::COARSE},
  {N, "no-cache with a pair",
   "no-cache, max-age=0, max-age-ms=200", true, 200, NONE, 0, 0, Status::COARSE},
  {N, "status 404 with a pair",
   "max-age=1, max-age-ms=200", true, 404, 1000, 0, 0, Status::FALLBACK_POLICY},
  {N, "status 206 with a pair",
   "max-age=1, max-age-ms=200", true, 206, 1000, 0, 0, Status::FALLBACK_POLICY},
  {N, "status 404 without a companion",
   "max-age=1", true, 404, 1000, 0, 0, Status::COARSE},
  {C, "no cache control directives",
   "", true, 200, NONE, 0, 0, Status::COARSE},
  {C, "private with a pair at a private cache",
   "private, max-age=0, max-age-ms=200", false, 200, 200, 0, 0, Status::USED},
};
// clang-format on
} // namespace

TEST_CASE("fine: response_policy", "[fine][policy]")
{
  auto row = GENERATE(from_range(policy_rows));

  CAPTURE(row.description);

  Policy policy = response_policy(collect_one(row.cache_control), row.shared, row.http_status);

  CHECK(policy.lifetime_ms == row.lifetime);
  CHECK(policy.swr_ms == row.swr);
  CHECK(policy.sie_ms == row.sie);
  CHECK(status_name(policy.status) == status_name(row.status));
}

TEST_CASE("fine: response_policy table has every kind", "[fine][policy]")
{
  require_every_kind(policy_rows);
}

// ---------------------------------------------------------------------------
// U4 received_age
// ---------------------------------------------------------------------------

namespace
{
struct AgeRow {
  Kind                          kind;
  const char                   *description;
  Mode                          mode;
  std::vector<std::string_view> age;
  std::vector<std::string_view> age_ms;
  std::optional<int64_t>        expected;
};

// clang-format off
const std::vector<AgeRow> age_rows = {
  {P, "origin sends neither field",                    Mode::ORIGIN,  {},         {},               0},
  {N, "origin sends Age: 0",                           Mode::ORIGIN,  {"0"},      {},               NONE},
  {N, "origin sends Age-Ms alone",                     Mode::ORIGIN,  {},         {"150"},          NONE},
  {N, "origin sends a consistent pair",                Mode::ORIGIN,  {"0"},      {"150"},          NONE},
  {C, "origin sends an empty Age field",               Mode::ORIGIN,  {""},       {},               NONE},
  {P, "trusted, consistent pair",                      Mode::TRUSTED, {"0"},      {"150"},          150},
  {P, "trusted, pair above one second",                Mode::TRUSTED, {"1"},      {"1999"},         1999},
  {P, "trusted, space around the values",              Mode::TRUSTED, {" 1 "},    {" 1999\t"},      1999},
  {B, "trusted, exactly one second",                   Mode::TRUSTED, {"1"},      {"1000"},         1000},
  {B, "trusted, one below a second",                   Mode::TRUSTED, {"0"},      {"999"},          999},
  {B, "trusted, both zero",                            Mode::TRUSTED, {"0"},      {"0"},            0},
  {B, "trusted, fifteen-digit pair",                   Mode::TRUSTED, {"999999999999"}, {"999999999999999"}, 999999999999999},
  {N, "Age one ahead",                                 Mode::TRUSTED, {"1"},      {"999"},          NONE},
  {N, "Age one behind",                                Mode::TRUSTED, {"0"},      {"1000"},         NONE},
  {N, "Age-Ms missing",                                Mode::TRUSTED, {"1"},      {},               NONE},
  {N, "Age missing",                                   Mode::TRUSTED, {},         {"150"},          NONE},
  {N, "neither field: a cache is not an origin",       Mode::TRUSTED, {},         {},               NONE},
  {N, "Age list on one line",                          Mode::TRUSTED, {"0, 0"},   {"150"},          NONE},
  {N, "Age on two lines",                              Mode::TRUSTED, {"0", "0"}, {"150"},          NONE},
  {N, "Age-Ms on two lines",                           Mode::TRUSTED, {"0"},      {"150", "150"},   NONE},
  {N, "Age-Ms list on one line",                       Mode::TRUSTED, {"0"},      {"150, 150"},     NONE},
  {N, "Age-Ms not a number",                           Mode::TRUSTED, {"0"},      {"abc"},          NONE},
  {N, "Age-Ms negative",                               Mode::TRUSTED, {"0"},      {"-5"},           NONE},
  {N, "Age-Ms Decimal",                                Mode::TRUSTED, {"0"},      {"150.0"},        NONE},
  {N, "Age-Ms sixteen digits",                         Mode::TRUSTED, {"1000000000000"}, {"1000000000000000"}, NONE},
  {N, "Age-Ms empty",                                  Mode::TRUSTED, {"0"},      {""},             NONE},
  {N, "Age not a number",                              Mode::TRUSTED, {"x"},      {"150"},          NONE},
  {N, "Age negative",                                  Mode::TRUSTED, {"-0"},     {"150"},          NONE},
  {N, "Age with a fraction",                           Mode::TRUSTED, {"0.1"},    {"150"},          NONE},
  {C, "Age-Ms Item with a parameter",                  Mode::TRUSTED, {"0"},      {"150;a=1"},      150},
  {C, "comma inside a parameter string is one value",  Mode::TRUSTED, {"0"},      {"150;n=\"a,b\""}, 150},
  {C, "comma after a parameter is a second value",     Mode::TRUSTED, {"0"},      {"150;a=1, 150"}, NONE},
  {C, "Age-Ms followed by text that is not a parameter", Mode::TRUSTED, {"0"},    {"150 ms"},       NONE},
  {C, "Age with leading zeros",                        Mode::TRUSTED, {"01"},     {"1500"},         1500},
  {C, "Age too long to be a consistent value",         Mode::TRUSTED, {"99999999999999999999"}, {"150"}, NONE},
  {C, "fine time off",                                 Mode::OFF,     {"0"},      {"150"},          NONE},
  {C, "fine time off, no fields",                      Mode::OFF,     {},         {},               NONE},
};
// clang-format on
} // namespace

TEST_CASE("fine: received_age", "[fine][age]")
{
  auto row = GENERATE(from_range(age_rows));

  CAPTURE(row.description);
  CHECK(received_age(row.mode, row.age, row.age_ms) == row.expected);
}

TEST_CASE("fine: received_age table has every kind", "[fine][age]")
{
  require_every_kind(age_rows);
}

// ---------------------------------------------------------------------------
// U5 current_age_ms and round_down
// ---------------------------------------------------------------------------

namespace
{
struct CurrentAgeRow {
  Kind                   kind;
  const char            *description;
  int64_t                age_value;
  int64_t                request;
  int64_t                response;
  int64_t                now;
  int64_t                resolution;
  std::optional<int64_t> expected;
};

// clang-format off
const std::vector<CurrentAgeRow> current_age_rows = {
  {P, "delay plus residence",                          0,   1000, 1010, 1100, 1,  100},
  {P, "received age is added",                         150, 1000, 1010, 1100, 1,  250},
  {P, "times below zero, as a monotonic clock may give", 0, -500, -490, -400, 1,  100},
  {B, "read at the instant of receipt",                0,   1000, 1010, 1010, 1,  10},
  {B, "all three times equal",                         0,   1000, 1000, 1000, 1,  0},
  {B, "resolution of one does not round",              0,   0,    0,    999,  1,  999},
  {B, "999 rounds up to a 10 ms step",                 0,   0,    0,    999,  10, 1000},
  {B, "exact multiple is unchanged",                   0,   0,    0,    1000, 10, 1000},
  {B, "one above a multiple",                          0,   0,    0,    991,  10, 1000},
  {B, "4 ms step",                                     0,   0,    0,    1,    4,  4},
  {C, "zero stays zero when rounding",                 0,   0,    0,    0,    10, 0},
  {C, "resolution below one is taken as one",          0,   0,    0,    999,  0,  999},
  {N, "response before request",                       0,   1010, 1000, 1100, 1,  NONE},
  {N, "now before response",                           0,   1000, 1010, 1005, 1,  NONE},
  {N, "negative age_value",                            -1,  1000, 1010, 1100, 1,  NONE},
  {C, "largest age_value does not wrap",               MAX_DELTA_MS, 0, 10, 20, 1, MAX_DELTA_MS + 20},
  {C, "sum near the top of the range saturates",       INT64_TOP - 5, 0, 10, 20, 1, INT64_TOP},
  {C, "rounding near the top of the range saturates",  INT64_TOP - 25, 0, 10, 20, 10, INT64_TOP},
};
// clang-format on

struct RoundRow {
  Kind        kind;
  const char *description;
  int64_t     duration;
  int64_t     resolution;
  int64_t     expected;
};

// clang-format off
const std::vector<RoundRow> round_rows = {
  {P, "between steps",                  205, 10, 200},
  {B, "exact multiple",                 200, 10, 200},
  {B, "below one step",                 9,   10, 0},
  {B, "zero",                           0,   10, 0},
  {C, "resolution of one",              205, 1,  205},
  {C, "resolution below one is one",    205, 0,  205},
  {N, "negative duration is zero",      -5,  10, 0},
};
// clang-format on
} // namespace

TEST_CASE("fine: current_age_ms", "[fine][age]")
{
  auto row = GENERATE(from_range(current_age_rows));

  CAPTURE(row.description);
  CHECK(current_age_ms(row.age_value, row.request, row.response, row.now, row.resolution) == row.expected);
}

TEST_CASE("fine: round_down", "[fine][age]")
{
  auto row = GENERATE(from_range(round_rows));

  CAPTURE(row.description);
  CHECK(round_down(row.duration, row.resolution) == row.expected);
}

TEST_CASE("fine: age tables have every kind", "[fine][age]")
{
  require_every_kind(current_age_rows);
  require_every_kind(round_rows);
}

namespace
{
struct KeptAgeRow {
  Kind                   kind;
  const char            *description;
  Mode                   mode;
  std::optional<Times>   previous;
  int64_t                request_sent;
  std::optional<int64_t> expected;
};

// clang-format off
const std::vector<KeptAgeRow> kept_age_rows = {
  {P, "a cache's 304 without an age: the stored age carries on",   Mode::TRUSTED, Times{1000, 1010, 150}, 2500, 1650},
  {P, "a stored response that arrived with age zero",              Mode::TRUSTED, Times{1000, 1010, 0},   3000, 2000},
  {N, "an origin's 304 has no age to keep: it starts at zero",     Mode::ORIGIN,  Times{1000, 1010, 150}, 2500, NONE},
  {N, "fine time off",                                             Mode::OFF,     Times{1000, 1010, 150}, 2500, NONE},
  {N, "the stored response has no fine age",                       Mode::TRUSTED, std::nullopt,           2500, NONE},
  {B, "validated at the instant it was received",                  Mode::TRUSTED, Times{1000, 1010, 150}, 1010, 160},
  {B, "one millisecond later",                                     Mode::TRUSTED, Times{1000, 1010, 150}, 1011, 161},
  {C, "the clock ran backwards since the response was stored",     Mode::TRUSTED, Times{1000, 1010, 150}, 1005, NONE},
  {C, "an age near the top of the range saturates",                Mode::TRUSTED, Times{0, 10, INT64_TOP - 5}, 20, INT64_TOP},
};
// clang-format on
} // namespace

TEST_CASE("fine: kept_age", "[fine][age]")
{
  auto row = GENERATE(from_range(kept_age_rows));

  CAPTURE(row.description);
  CHECK(kept_age(row.mode, row.previous ? &*row.previous : nullptr, row.request_sent) == row.expected);
}

TEST_CASE("fine: kept_age table has every kind", "[fine][age]")
{
  require_every_kind(kept_age_rows);
}

namespace
{
/** A response header with a Date, read the way the transaction reads one.
 *
 * Date is the origin's clock, which the cache does not share; a fine age built from response_time - Date would carry
 * that skew. The fine age takes Age and Age-Ms from the header and the cache's own request and response times, so
 * every row here but the inconsistent pair has the same age whatever the Date says.
 */
struct DateRow {
  Kind                   kind;
  const char            *description;
  Mode                   mode;
  std::vector<Field>     fields;   ///< Age and Age-Ms lines.
  std::optional<int64_t> date_s;   ///< Date set from seconds since the epoch, as a cache would format it.
  std::string_view       date_raw; ///< Date as text, for values the formatter cannot produce; used when not empty.
  int64_t                response; ///< When the response arrived, in milliseconds since the epoch.
  int64_t                residence;
  std::optional<int64_t> expected;
};

constexpr int64_t T_S      = 1'780'000'000; ///< A second in 2026.
constexpr int64_t T_MS     = T_S * 1000;
constexpr int64_t DELAY_MS = 30; ///< From request sent to response received, in every row.
constexpr int64_t HOUR_S   = 3600;

const std::vector<Field> FROM_CACHE = {
  {"Age",    "0"  },
  {"Age-Ms", "100"}
};

// clang-format off
const std::vector<DateRow> date_rows = {
  {P, "Date equal to the response time",              Mode::TRUSTED, FROM_CACHE, T_S,          {}, T_MS,       45, 175},
  {P, "Date an hour behind",                          Mode::TRUSTED, FROM_CACHE, T_S - HOUR_S, {}, T_MS,       45, 175},
  {P, "Date an hour ahead",                           Mode::TRUSTED, FROM_CACHE, T_S + HOUR_S, {}, T_MS,       45, 175},
  {P, "no Date",                                      Mode::TRUSTED, FROM_CACHE, NONE,         {}, T_MS,       45, 175},
  {P, "from an origin with Date an hour behind: delay plus residence", Mode::ORIGIN, {}, T_S - HOUR_S, {}, T_MS, 45, 75},
  {B, "Date truncated 999 ms below the response time", Mode::TRUSTED, FROM_CACHE, T_S,         {}, T_MS + 999, 45, 175},
  {B, "Date 1 ms behind the response time",           Mode::TRUSTED, FROM_CACHE, T_S,          {}, T_MS + 1,   45, 175},
  {C, "unparseable Date",                             Mode::TRUSTED, FROM_CACHE, NONE, "yesterday",          T_MS, 45, 175},
  {C, "Date at the 1970 epoch",                       Mode::TRUSTED, FROM_CACHE, 0,            {}, T_MS,       45, 175},
  {C, "Date in the year 9999",                        Mode::TRUSTED, FROM_CACHE, NONE,
   "Fri, 31 Dec 9999 23:59:59 GMT", T_MS, 45, 175},
  {N, "from a cache, Age 0 and Age-Ms 175, Date skewed: 175 plus the delay", Mode::TRUSTED,
   {{"Age", "0"}, {"Age-Ms", "175"}}, T_S - HOUR_S, {}, T_MS, 0, 205},
  {N, "inconsistent Age 1 and Age-Ms 175 with a correct Date: no fine age", Mode::TRUSTED,
   {{"Age", "1"}, {"Age-Ms", "175"}}, T_S, {}, T_MS, 45, NONE},
};
// clang-format on

/// The values of every line of @a name in @a hdr, as the transaction collects them for received_age.
std::vector<std::string_view>
field_lines(const HTTPHdr &hdr, std::string_view name)
{
  std::vector<std::string_view> lines;

  for (const MIMEField *field = hdr.field_find(name); field != nullptr; field = field->m_next_dup) {
    lines.push_back(field->value_get());
  }
  return lines;
}
} // namespace

TEST_CASE("fine: age does not depend on Date", "[fine][age]")
{
  url_init();
  mime_init();
  http_init();

  auto row = GENERATE(from_range(date_rows));

  CAPTURE(row.description);

  HTTPHdr        hdr;
  ts::PostScript hdr_defer([&]() -> void { hdr.destroy(); });

  hdr.create(HTTPType::RESPONSE);
  for (const auto &f : row.fields) {
    MIMEField *field = hdr.field_create(f.name);

    hdr.field_value_set(field, f.value);
    hdr.field_attach(field);
  }
  if (!row.date_raw.empty()) {
    MIMEField *field = hdr.field_create(static_cast<std::string_view>(MIME_FIELD_DATE));

    hdr.field_value_set(field, row.date_raw);
    hdr.field_attach(field);
  } else if (row.date_s) {
    hdr.set_date(*row.date_s);
    // The skew the row is about has to be in the header, or the row shows nothing.
    REQUIRE(hdr.get_date() == *row.date_s);
  }

  auto age_value =
    received_age(row.mode, field_lines(hdr, static_cast<std::string_view>(MIME_FIELD_AGE)), field_lines(hdr, "Age-Ms"sv));
  auto age =
    age_value ? current_age_ms(*age_value, row.response - DELAY_MS, row.response, row.response + row.residence, 1) : std::nullopt;

  CHECK(age == row.expected);
}

TEST_CASE("fine: Date table has every kind", "[fine][age]")
{
  require_every_kind(date_rows);
}

// ---------------------------------------------------------------------------
// U6 freshness
// ---------------------------------------------------------------------------

namespace
{
struct FreshnessRow {
  Kind        kind;
  const char *description;
  int64_t     age;
  int64_t     lifetime;
  int64_t     swr;
  int64_t     sie;
  Freshness   expected; ///< fresh, stale-while-revalidate, stale-if-error
};

// clang-format off
const std::vector<FreshnessRow> freshness_rows = {
  {P, "well inside the lifetime",                 50,    200, 0,   0,    {true,  false, false}},
  {B, "one below the lifetime",                   199,   200, 0,   0,    {true,  false, false}},
  {B, "at the lifetime",                          200,   200, 0,   0,    {false, false, false}},
  {B, "zero lifetime at age zero",                0,     0,   0,   0,    {false, false, false}},
  {P, "fresh: the windows are not open",          50,    200, 200, 1500, {true,  false, false}},
  {P, "inside the stale-while-revalidate window", 300,   200, 200, 0,    {false, true,  false}},
  {B, "window opens at the lifetime",             200,   200, 200, 0,    {false, true,  false}},
  {B, "last millisecond of the window",           399,   200, 200, 0,    {false, true,  false}},
  {B, "window closed",                            400,   200, 200, 0,    {false, false, false}},
  {N, "zero window",                              200,   200, 0,   0,    {false, false, false}},
  {P, "stale-if-error outlasts stale-while-revalidate", 400, 200, 200, 1500, {false, false, true}},
  {P, "both windows open",                        300,   200, 200, 1500, {false, true,  true}},
  {B, "last millisecond of stale-if-error",       1699,  200, 200, 1500, {false, false, true}},
  {B, "stale-if-error closed",                    1700,  200, 200, 1500, {false, false, false}},
  {C, "stale-if-error shorter than stale-while-revalidate", 300, 200, 200, 50, {false, true, false}},
  {C, "windows with a zero lifetime",             100,   0,   200, 0,    {false, true,  false}},
  {C, "before a second boundary",                 999,   1250, 0,  0,    {true,  false, false}},
  {C, "on a second boundary",                     1000,  1250, 0,  0,    {true,  false, false}},
  {C, "lifetime plus window above the range",     10, INT64_TOP - 1, 100, 0, {true, false, false}},
  {C, "stale with a window that reaches the top of the range", INT64_TOP - 1, 10, INT64_TOP, 0, {false, true, false}},
  {N, "far past everything",                      10000, 200, 200, 1500, {false, false, false}},
  {N, "negative lifetime is never fresh",         0,     -1,  0,   0,    {false, false, false}},
};
// clang-format on
} // namespace

TEST_CASE("fine: freshness", "[fine][freshness]")
{
  auto row = GENERATE(from_range(freshness_rows));

  CAPTURE(row.description);

  Freshness got = freshness(row.age, row.lifetime, row.swr, row.sie);

  CHECK(got.fresh == row.expected.fresh);
  CHECK(got.stale_while_revalidate == row.expected.stale_while_revalidate);
  CHECK(got.stale_if_error == row.expected.stale_if_error);
}

TEST_CASE("fine: freshness table has every kind", "[fine][freshness]")
{
  require_every_kind(freshness_rows);
}

// ---------------------------------------------------------------------------
// U7 request_limits and request_acceptable
// ---------------------------------------------------------------------------

namespace
{
struct RequestRow {
  Kind             kind;
  const char      *description;
  int64_t          age;
  int64_t          lifetime;
  std::string_view cache_control;
  bool             use_companions;
  bool             expected;
};

// clang-format off
const std::vector<RequestRow> request_rows = {
  {P, "draft example: max-age-ms=1750 is satisfied",      1600, 2000, "max-age=1, max-age-ms=1750",   true,  true},
  {N, "draft example: min-fresh-ms=500 is not satisfied", 1600, 2000, "min-fresh=0, min-fresh-ms=500", true, false},
  {P, "no request directives",                            1600, 2000, "",                             true,  true},
  {N, "no request directives, stale response",            2000, 2000, "",                             true,  false},
  {B, "max-age-ms equal to the age",                      1600, 2000, "max-age=1, max-age-ms=1600",   true,  true},
  {B, "max-age-ms one below the age",                     1600, 2000, "max-age=1, max-age-ms=1599",   true,  false},
  {B, "max-age-ms of zero at age zero",                   0,    2000, "max-age=0, max-age-ms=0",      true,  true},
  {B, "max-age-ms of zero at age one",                    1,    2000, "max-age=0, max-age-ms=0",      true,  false},
  {B, "min-fresh-ms equal to what remains",               1600, 2000, "min-fresh=0, min-fresh-ms=400", true, true},
  {B, "min-fresh-ms one above what remains",              1600, 2000, "min-fresh=0, min-fresh-ms=401", true, false},
  {P, "both satisfied",                                   100,  2000, "max-age=0, max-age-ms=200, min-fresh=1, min-fresh-ms=1000", true, true},
  {N, "max-age-ms fails, min-fresh-ms passes",            300,  2000, "max-age=0, max-age-ms=200, min-fresh=1, min-fresh-ms=1000", true, false},
  {N, "max-age-ms passes, min-fresh-ms fails",            100,  1000, "max-age=0, max-age-ms=200, min-fresh=1, min-fresh-ms=1000", true, false},
  {C, "base alone is applied in milliseconds",            1600, 2000, "max-age=1",                    true,  false},
  {C, "base alone, satisfied",                            1600, 2000, "max-age=2",                    true,  true},
  {N, "companion without its base is ignored",            1600, 2000, "max-age-ms=100",               true,  true},
  {N, "malformed companion: the base applies",            1600, 2000, "max-age=2, max-age-ms=1.5",    true,  true},
  {N, "repeated companion: the base applies",             1600, 2000, "max-age=1, max-age-ms=1750, max-age-ms=1750", true, false},
  {P, "max-stale-ms accepts a response stale within it",  2250, 2000, "max-stale=0, max-stale-ms=300", true, true},
  {B, "stale by exactly max-stale-ms",                    2300, 2000, "max-stale=0, max-stale-ms=300", true, true},
  {B, "stale by one more than max-stale-ms",              2301, 2000, "max-stale=0, max-stale-ms=300", true, false},
  {C, "max-stale without argument accepts any staleness", 9000, 2000, "max-stale, max-stale-ms=100",  true,  true},
  {C, "max-stale base in seconds",                        2900, 2000, "max-stale=1",                  true,  true},
  {C, "max-stale and max-age-ms together: max-age-ms still limits", 2250, 2000, "max-stale=1, max-age=0, max-age-ms=2100", true, false},
  {C, "min-fresh-ms with a stale response inside max-stale-ms", 2100, 2000, "max-stale=1, min-fresh=0, min-fresh-ms=1", true, false},
  {C, "companions not applied: the base decides, in milliseconds", 1600, 2000, "max-age=1, max-age-ms=1750", false, false},
  {C, "companions not applied: a companion cannot restrict either", 1600, 2000, "max-age=2, max-age-ms=100", false, true},
};
// clang-format on
} // namespace

TEST_CASE("fine: request_acceptable", "[fine][request]")
{
  auto row = GENERATE(from_range(request_rows));

  CAPTURE(row.description);

  RequestLimits limits = request_limits(collect_one(row.cache_control), row.use_companions);

  CHECK(request_acceptable(row.age, row.lifetime, limits) == row.expected);
}

TEST_CASE("fine: request_acceptable table has every kind", "[fine][request]")
{
  require_every_kind(request_rows);
}

// ---------------------------------------------------------------------------
// U8 pack, unpack and clock_continuous
// ---------------------------------------------------------------------------

namespace
{
struct PackRow {
  Kind        kind;
  const char *description;
  Fractions   fractions;
};

// clang-format off
const std::vector<PackRow> pack_rows = {
  {P, "three different fractions",          {123, 456, 789}},
  {B, "all zero still gives a non-zero word", {0, 0, 0}},
  {B, "all 999",                            {999, 999, 999}},
  {C, "only the request fraction",          {999, 0, 0}},
  {C, "only the response fraction",         {0, 999, 0}},
  {C, "only the age fraction",              {0, 0, 999}},
  {N, "a fraction of 1000 is reduced to stay below a second", {1000, 0, 0}},
};
// clang-format on

struct UnpackRow {
  Kind                     kind;
  const char              *description;
  uint32_t                 word;
  std::optional<Fractions> expected;
};

constexpr uint32_t VALID_BIT = 0x80000000;

// clang-format off
const std::vector<UnpackRow> unpack_rows = {
  {P, "valid word",                               VALID_BIT | (789u << 20) | (456u << 10) | 123u, Fractions{123, 456, 789}},
  {B, "valid bit alone",                          VALID_BIT, Fractions{0, 0, 0}},
  {B, "request fraction 999",                     VALID_BIT | 999u, Fractions{999, 0, 0}},
  {C, "zero word, as an older document holds",    0x00000000, NONE},
  {N, "valid bit clear, fractions set",           0x0001E240, NONE},
  {N, "request fraction of 1000",                 VALID_BIT | 1000u, NONE},
  {N, "response fraction of 1023",                VALID_BIT | (1023u << 10), NONE},
  {N, "age fraction of 1000",                     VALID_BIT | (1000u << 20), NONE},
  {C, "reserved bit set",                         VALID_BIT | 0x40000000, NONE},
  {C, "all bits set",                             0xFFFFFFFF, NONE},
};
// clang-format on

struct ClockRow {
  Kind        kind;
  const char *description;
  uint32_t    stored;
  uint32_t    current;
  bool        expected;
};

// clang-format off
const std::vector<ClockRow> clock_rows = {
  {P, "unchanged offset",                       5000,       5000,       true},
  {B, "10 ms forwards",                         5000,       5010,       true},
  {B, "11 ms forwards",                         5000,       5011,       false},
  {B, "10 ms backwards",                        5000,       4990,       true},
  {B, "11 ms backwards",                        5000,       4989,       false},
  {N, "one second back",                        5000,       4000,       false},
  {N, "suspended for a minute",                 5000,       65000,      false},
  {C, "10 ms across the 32-bit wrap",           0xFFFFFFFB, 0x00000005, true},
  {C, "11 ms across the wrap",                  0xFFFFFFFA, 0x00000005, false},
  {C, "10 ms backwards across the wrap",        0x00000005, 0xFFFFFFFB, true},
  {N, "half the range apart",                   0,          0x80000000, false},
};
// clang-format on
} // namespace

TEST_CASE("fine: pack round trip", "[fine][storage]")
{
  auto row = GENERATE(from_range(pack_rows));

  CAPTURE(row.description);

  uint32_t word = pack(row.fractions);

  CHECK(word != 0);

  auto got = unpack(word);

  REQUIRE(got.has_value());
  CHECK(got->request == row.fractions.request % 1000);
  CHECK(got->response == row.fractions.response % 1000);
  CHECK(got->age == row.fractions.age % 1000);
}

TEST_CASE("fine: unpack", "[fine][storage]")
{
  auto row = GENERATE(from_range(unpack_rows));

  CAPTURE(row.description);
  CHECK(unpack(row.word) == row.expected);
}

TEST_CASE("fine: clock_continuous", "[fine][storage]")
{
  auto row = GENERATE(from_range(clock_rows));

  CAPTURE(row.description);
  CHECK(clock_continuous(row.stored, row.current) == row.expected);
}

TEST_CASE("fine: storage tables have every kind", "[fine][storage]")
{
  require_every_kind(pack_rows);
  require_every_kind(unpack_rows);
  require_every_kind(clock_rows);
}

// ---------------------------------------------------------------------------
// U9 age_fields
// ---------------------------------------------------------------------------

namespace
{
struct AgeFieldsRow {
  Kind                   kind;
  const char            *description;
  int64_t                age_ms;
  int64_t                expected_age;
  std::optional<int64_t> expected_age_ms;
};

// clang-format off
const std::vector<AgeFieldsRow> age_fields_rows = {
  {P, "sub-second age",                     250,              0,             250},
  {B, "zero",                               0,                0,             0},
  {B, "one below a second",                 999,              0,             999},
  {B, "exactly a second",                   1000,             1,             1000},
  {B, "one below two seconds",              1999,             1,             1999},
  {C, "largest wire value",                 MAX_DELTA_MS,     999999999999,  MAX_DELTA_MS},
  {N, "above the wire range: Age alone",    MAX_DELTA_MS + 1, 1000000000000, NONE},
  {N, "negative estimate is reported as zero, without Age-Ms", -5, 0,        NONE},
};
// clang-format on
} // namespace

TEST_CASE("fine: age_fields", "[fine][age]")
{
  auto row = GENERATE(from_range(age_fields_rows));

  CAPTURE(row.description);

  AgeFields got = age_fields(row.age_ms);

  CHECK(got.age == row.expected_age);
  CHECK(got.age_ms == row.expected_age_ms);
  if (got.age_ms) {
    CHECK(got.age == *got.age_ms / 1000);
  }
}

TEST_CASE("fine: age_fields table has every kind", "[fine][age]")
{
  require_every_kind(age_fields_rows);
}

// ---------------------------------------------------------------------------
// U9b fine age through a chain of caches
// ---------------------------------------------------------------------------

namespace
{
/** A fill through @c tiers caches, all missing, with the edge's request sent at time zero.
 *
 * Each cache sends its request upstream @c rtt_ms after the cache below it, and the shield's answer from the origin
 * takes @c origin_ms. The whole round trip is put on the way out so that the times stay whole milliseconds; only the
 * difference between a cache's request and response times counts. Every cache upstream of the edge holds the response
 * for @c hold_ms before forwarding it, and the edge reads its age @c residence_ms after receipt.
 */
struct ChainRow {
  Kind                   kind;
  const char            *description;
  int                    tiers;
  int64_t                origin_ms;
  int64_t                rtt_ms;
  int64_t                hold_ms;
  int64_t                residence_ms;
  int64_t                lifetime_ms;
  std::optional<int64_t> expected;       ///< Age at the edge; nothing when the edge has no fine age.
  bool                   expected_fresh; ///< Whether that age is inside the lifetime.
};

// Each cache's request delay already holds every upstream cache's delay, so an upstream leg is counted once per tier
// below it: with 30 ms to the origin and 10 ms between tiers the shield counts 30, the next 30 + 40 and the next
// 70 + 50. The sum overstates the age; it never understates it.
// clang-format off
const std::vector<ChainRow> chain_rows = {
  {P, "one cache, origin 30 ms",                                       1, 30,  10, 0, 0,  200, 30,   true},
  {P, "two caches, 10 ms between them",                                2, 30,  10, 0, 0,  200, 70,   true},
  {P, "three caches: each tier counts the delays above it again",      3, 30,  10, 0, 0,  200, 120,  true},
  {B, "zero delays give age zero",                                     3, 0,   0,  0, 0,  200, 0,    true},
  {B, "counted age equal to the lifetime is stale",                    3, 30,  10, 0, 80, 200, 200,  false},
  {B, "one below the lifetime is fresh",                               3, 30,  10, 0, 79, 200, 199,  true},
  {C, "no residence anywhere: the age is the sum of the nested delays", 4, 25, 6,  0, 0,  200, 136,  true},
  {C, "each tier holds 5 ms: every hold reaches the edge",             3, 30,  10, 5, 5,  200, 150,  true},
  {C, "an Age-Ms past a second is passed on with a consistent Age",    3, 600, 10, 0, 0,  2000, 1830, true},
  {N, "five tiers: no hop's age is below the Age-Ms it received",      5, 1,   1,  0, 0,  200, 15,   true},
  {N, "an age above the wire range leaves the next cache no fine age", 2, MAX_DELTA_MS + 1, 10, 0, 0, 200, NONE, false},
};
// clang-format on
} // namespace

TEST_CASE("fine: age through a chain of caches", "[fine][age]")
{
  auto row = GENERATE(from_range(chain_rows));

  CAPTURE(row.description);

  // What the cache upstream of the current one sent; the shield's upstream is the origin, which sends neither.
  std::optional<AgeFields> upstream;
  std::optional<int64_t>   edge_age;
  int64_t                  delays   = 0;
  int64_t                  answered = 0; ///< When the cache upstream of the current one sent its response.

  for (int depth = row.tiers - 1; depth >= 0; --depth) {
    bool    shield  = depth == row.tiers - 1;
    int64_t request = depth * row.rtt_ms;
    int64_t receipt = shield ? request + row.origin_ms : answered;
    int64_t now     = receipt + (depth == 0 ? row.residence_ms : row.hold_ms);

    std::string                   age_text;
    std::string                   age_ms_text;
    std::vector<std::string_view> age;
    std::vector<std::string_view> age_ms;

    if (upstream) {
      age_text = std::to_string(upstream->age);
      age.push_back(age_text);
      if (upstream->age_ms) {
        age_ms_text = std::to_string(*upstream->age_ms);
        age_ms.push_back(age_ms_text);
      }
    }

    auto age_value = received_age(shield ? Mode::ORIGIN : Mode::TRUSTED, age, age_ms);

    if (!age_value) {
      break;
    }
    if (upstream && upstream->age_ms) {
      CHECK(*age_value == *upstream->age_ms);
    }

    auto age_now = current_age_ms(*age_value, request, receipt, now, 1);

    REQUIRE(age_now.has_value());
    // Monotonic: a hop never reports a response as younger than its upstream did.
    CHECK(*age_now >= *age_value);
    delays += receipt - request;
    if (depth == 0) {
      edge_age = age_now;
    } else {
      upstream = age_fields(*age_now);
      answered = now;
    }
  }

  CHECK(edge_age == row.expected);
  if (edge_age) {
    CHECK(freshness(*edge_age, row.lifetime_ms, 0, 0).fresh == row.expected_fresh);
    if (row.hold_ms == 0 && row.residence_ms == 0) {
      CHECK(*edge_age == delays);
    }
  }
}

TEST_CASE("fine: chain table has every kind", "[fine][age]")
{
  require_every_kind(chain_rows);
}

// ---------------------------------------------------------------------------
// U10 log_due
// ---------------------------------------------------------------------------

namespace
{
struct LogStep {
  Status                  reason;
  int64_t                 now_ms;
  std::optional<uint32_t> expected; ///< Suppressed count when due, nothing when suppressed.
};

struct LogRow {
  Kind                 kind;
  const char          *description;
  std::vector<LogStep> steps;
};

constexpr Status AGE = Status::FALLBACK_AGE;

// clang-format off
const std::vector<LogRow> log_rows = {
  {P, "first fallback for a reason is due",
   {{AGE, 100000, 0}}},
  {N, "second in the same second is suppressed",
   {{AGE, 100000, 0}, {AGE, 100500, NONE}}},
  {P, "next second reports what was suppressed",
   {{AGE, 100000, 0}, {AGE, 100100, NONE}, {AGE, 100200, NONE}, {AGE, 101000, 2}}},
  {B, "last millisecond of the second is suppressed",
   {{AGE, 100000, 0}, {AGE, 100999, NONE}}},
  {B, "first millisecond of the next second is due",
   {{AGE, 100999, 0}, {AGE, 101000, 0}}},
  {C, "reasons are counted separately",
   {{AGE, 100000, 0}, {Status::CLOCK, 100001, 0}, {AGE, 100002, NONE}, {Status::CLOCK, 101000, 0}, {AGE, 101001, 1}}},
  {C, "clock moves backwards: due, and the count starts again",
   {{AGE, 100000, 0}, {AGE, 100001, NONE}, {AGE, 99000, 0}, {AGE, 99001, NONE}}},
  {C, "first fallback at time zero is due",
   {{AGE, 0, 0}, {AGE, 1, NONE}}},
};
// clang-format on
} // namespace

TEST_CASE("fine: log_due", "[fine][log]")
{
  auto row = GENERATE(from_range(log_rows));

  CAPTURE(row.description);

  LogLimiter limiter;
  int        step = 0;

  for (const auto &s : row.steps) {
    CAPTURE(step);
    CHECK(log_due(limiter, s.reason, s.now_ms) == s.expected);
    ++step;
  }
}

TEST_CASE("fine: log_due table has every kind", "[fine][log]")
{
  require_every_kind(log_rows);
}

// ---------------------------------------------------------------------------
// Status names are written to logs and read by tools.
// ---------------------------------------------------------------------------

namespace
{
struct NameRow {
  Kind             kind;
  const char      *description;
  Status           status;
  std::string_view expected;
};

// clang-format off
const std::vector<NameRow> name_rows = {
  {P, "fine age used",                Status::USED,               "used"},
  {P, "nothing fine asked for",       Status::COARSE,             "coarse"},
  {N, "policy fallback",              Status::FALLBACK_POLICY,    "fallback:policy"},
  {N, "companion fallback",           Status::FALLBACK_COMPANION, "fallback:companion"},
  {N, "age fallback",                 Status::FALLBACK_AGE,       "fallback:age"},
  {N, "range fallback",               Status::FALLBACK_RANGE,     "fallback:range"},
  {N, "clock fault",                  Status::CLOCK,              "clock"},
  {N, "age kept across a 304",        Status::KEPT,               "kept"},
  {B, "no status is the empty field", Status::NONE,               "-"},
  {C, "value outside the enumeration", static_cast<Status>(200),  "-"},
};
// clang-format on
} // namespace

TEST_CASE("fine: status_name", "[fine][log]")
{
  auto row = GENERATE(from_range(name_rows));

  CAPTURE(row.description);
  CHECK(status_name(row.status) == row.expected);
}

TEST_CASE("fine: status_name table has every kind", "[fine][log]")
{
  require_every_kind(name_rows);
}

namespace
{
constexpr uint32_t LOWEST  = 0;
constexpr uint32_t MIDDLE  = uint32_t{1} << 31;
constexpr uint32_t HIGHEST = std::numeric_limits<uint32_t>::max();
constexpr bool     DOWN    = false;
constexpr bool     BOTH    = true;

struct JitterRow {
  Kind        kind;
  const char *description;
  int64_t     value;
  int         percent;
  bool        both;
  uint32_t    draw;
  int64_t     expected;
};

// clang-format off
const std::vector<JitterRow> jitter_rows = {
  {P, "the middle draw leaves the value",                    500,             10, BOTH, MIDDLE,  500},
  {P, "a draw part of the way down",                         1000,            20, DOWN, MIDDLE,  900},
  {B, "lowest draw, both ways",                              500,             10, BOTH, LOWEST,  450},
  {B, "highest draw, both ways",                             500,             10, BOTH, HIGHEST, 550},
  {B, "lowest draw, down only",                              500,             10, DOWN, LOWEST,  450},
  {B, "highest draw, down only, is the value itself",        500,             10, DOWN, HIGHEST, 500},
  {B, "largest percentage, lowest draw",                     500,             50, BOTH, LOWEST,  250},
  {B, "largest percentage, highest draw",                    500,             50, BOTH, HIGHEST, 750},
  {B, "a percentage above the largest is the largest",       500,             90, BOTH, LOWEST,  250},
  {B, "smallest value with a range, lowest draw",            10,              10, DOWN, LOWEST,  9},
  {N, "percentage zero",                                     500,             0,  BOTH, LOWEST,  500},
  {N, "negative percentage",                                 500,             -5, BOTH, LOWEST,  500},
  {N, "negative value is returned as it is",                 -5,              50, BOTH, LOWEST,  -5},
  {N, "value above the wire maximum is returned as it is",   MAX_DELTA_MS + 1, 50, BOTH, LOWEST, MAX_DELTA_MS + 1},
  {C, "a range that rounds to nothing leaves the value",     5,               10, BOTH, LOWEST,  5},
  {C, "zero stays zero",                                     0,               50, BOTH, HIGHEST, 0},
  {C, "one stays one at the largest percentage",             1,               50, BOTH, LOWEST,  1},
  {C, "the wire maximum is not exceeded",                    MAX_DELTA_MS,    50, BOTH, HIGHEST, MAX_DELTA_MS},
  {C, "the range is capped at 31 bits, lowest draw",         100000000000000, 50, BOTH, LOWEST,  100000000000000 - 2147483647},
  {C, "the range is capped at 31 bits, highest draw",        100000000000000, 50, BOTH, HIGHEST, 100000000000000 + 2147483647},
  {C, "a result may gain a digit",                           99,              50, BOTH, HIGHEST, 148},
};
// clang-format on

struct JitterLineRow {
  Kind             kind;
  const char      *description;
  std::string_view input;
  int              percent;
  bool             both;
  uint32_t         draw;
  size_t           capacity;
  std::string_view expected; ///< Empty when the line is to be left as it is.
};

constexpr std::string_view UNCHANGED;

// clang-format off
const std::vector<JitterLineRow> jitter_line_rows = {
  {P, "the companion moves and the base does not",
   "max-age=0, max-age-ms=500", 10, DOWN, LOWEST, 1024, "max-age=0, max-age-ms=450"},
  {P, "one draw moves all four companions by the same fraction",
   "max-age=0, max-age-ms=500, s-maxage-ms=200, stale-while-revalidate=0, stale-while-revalidate-ms=1000, stale-if-error-ms=2000",
   10, DOWN, LOWEST, 1024,
   "max-age=0, max-age-ms=450, s-maxage-ms=180, stale-while-revalidate=0, stale-while-revalidate-ms=900, stale-if-error-ms=1800"},
  {P, "both ways, highest draw, raises",
   "max-age=0, max-age-ms=500", 10, BOTH, HIGHEST, 1024, "max-age=0, max-age-ms=550"},
  {N, "a base directive alone",                       "max-age=1",                    50, BOTH, LOWEST, 1024, UNCHANGED},
  {N, "base directives with large arguments",         "max-age=600, stale-while-revalidate=600, s-maxage=600", 50, BOTH, LOWEST, 1024, UNCHANGED},
  {N, "a decimal argument",                           "max-age=0, max-age-ms=0.5",    50, BOTH, LOWEST, 1024, UNCHANGED},
  {N, "a quoted argument",                            "max-age=0, max-age-ms=\"500\"", 50, BOTH, LOWEST, 1024, UNCHANGED},
  {N, "a signed argument",                            "max-age=0, max-age-ms=+500",   50, BOTH, LOWEST, 1024, UNCHANGED},
  {N, "sixteen digits",                               "max-age-ms=1000000000000000",  50, BOTH, LOWEST, 1024, UNCHANGED},
  {N, "no argument",                                  "max-age-ms, max-age-ms=",      50, BOTH, LOWEST, 1024, UNCHANGED},
  {N, "a longer name",                                "max-age-msx=500",              50, BOTH, LOWEST, 1024, UNCHANGED},
  {N, "a prefixed name",                              "x-max-age-ms=500",             50, BOTH, LOWEST, 1024, UNCHANGED},
  {N, "a request companion",                          "min-fresh-ms=500, max-stale-ms=500", 50, BOTH, LOWEST, 1024, UNCHANGED},
  {N, "a space before the equals sign",               "max-age-ms =500",              50, BOTH, LOWEST, 1024, UNCHANGED},
  {N, "percentage zero",                              "max-age=0, max-age-ms=500",    0,  BOTH, LOWEST, 1024, UNCHANGED},
  {N, "the draw that leaves every value",             "max-age=0, max-age-ms=500",    10, DOWN, HIGHEST, 1024, UNCHANGED},
  {N, "an empty line",                                "",                             50, BOTH, LOWEST, 1024, UNCHANGED},
  {C, "a name inside a quoted string",                "ext=\"a, max-age-ms=500\"",    50, BOTH, LOWEST, 1024, UNCHANGED},
  {C, "an escaped quote does not end the string",     "ext=\"a\\\", max-age-ms=500\"", 50, BOTH, LOWEST, 1024, UNCHANGED},
  {C, "a whole directive inside a quoted string",     "ext=\"a, max-age-ms=500, b\"", 50, BOTH, LOWEST, 1024, UNCHANGED},
  {C, "a companion after a quoted string",
   "ext=\"a, b\", max-age-ms=500", 10, DOWN, LOWEST, 1024, "ext=\"a, b\", max-age-ms=450"},
  {C, "an upper-case name keeps its bytes",           "MAX-AGE-MS=500",               10, DOWN, LOWEST, 1024, "MAX-AGE-MS=450"},
  {C, "the result gains a digit",                     "max-age-ms=99",                50, BOTH, HIGHEST, 1024, "max-age-ms=148"},
  {C, "the result loses a digit",                     "max-age-ms=100,public",        50, DOWN, LOWEST, 1024, "max-age-ms=50,public"},
  {C, "spacing and other directives are kept",
   "public ,max-age=0 ,\tmax-age-ms=500 ,immutable", 10, DOWN, LOWEST, 1024, "public ,max-age=0 ,\tmax-age-ms=450 ,immutable"},
  {C, "a repeated companion has each occurrence moved",
   "max-age-ms=500, max-age-ms=300", 10, DOWN, LOWEST, 1024, "max-age-ms=450, max-age-ms=270"},
  {C, "a malformed companion beside a good one",
   "max-age-ms=abc, s-maxage-ms=200", 10, DOWN, LOWEST, 1024, "max-age-ms=abc, s-maxage-ms=180"},
  {C, "leading zeros are not kept",                   "max-age-ms=0500",              10, DOWN, LOWEST, 1024, "max-age-ms=450"},
  {B, "the result exactly fills the buffer",          "max-age-ms=500",               10, DOWN, LOWEST, 14,   "max-age-ms=450"},
  {B, "the result is one byte too long",              "max-age-ms=99",                50, BOTH, HIGHEST, 13,  UNCHANGED},
  {B, "the unchanged tail does not fit",              "max-age-ms=500, public",       10, DOWN, LOWEST, 20,   UNCHANGED},
  {B, "no room at all",                               "max-age-ms=500",               10, DOWN, LOWEST, 0,    UNCHANGED},
};
// clang-format on
} // namespace

TEST_CASE("fine: jitter", "[fine][jitter]")
{
  auto row = GENERATE(from_range(jitter_rows));

  CAPTURE(row.description);
  CHECK(jitter(row.value, 0, row.percent, row.both, row.draw) == row.expected);
}

TEST_CASE("fine: jitter table has every kind", "[fine][jitter]")
{
  require_every_kind(jitter_rows);
}

TEST_CASE("fine: jitter stays in its range for every draw", "[fine][jitter]")
{
  // Draws spread over the 32 bits, the ends included.
  for (uint64_t draw = 0; draw <= HIGHEST; draw += 0x00FFFFFF) {
    int64_t down = jitter(500, 0, 10, DOWN, static_cast<uint32_t>(draw));
    int64_t both = jitter(500, 0, 10, BOTH, static_cast<uint32_t>(draw));

    CAPTURE(draw);
    CHECK((down >= 450 && down <= 500));
    CHECK((both >= 450 && both <= 550));
  }
}

TEST_CASE("fine: jitter_line", "[fine][jitter]")
{
  auto row = GENERATE(from_range(jitter_line_rows));

  CAPTURE(row.description);

  std::string out(row.capacity + 1, '#'); // one guard byte past the capacity
  size_t      len     = 0;
  bool        changed = jitter_line(row.input, 0, row.percent, row.both, row.draw, out.data(), row.capacity, len);

  CHECK(changed == !row.expected.empty());
  if (changed) {
    CHECK(std::string_view(out.data(), len) == row.expected);
  }
  CHECK(out[row.capacity] == '#');
}

TEST_CASE("fine: jitter_line table has every kind", "[fine][jitter]")
{
  require_every_kind(jitter_line_rows);
}

// The age a response is sent with: only what is left of a lifetime can be taken away.

struct JitterAgeRow {
  Kind        kind;
  const char *description;
  int64_t     value;
  int64_t     age;
  int         percent;
  bool        both;
  uint32_t    draw;
  int64_t     expected;
};

// clang-format off
const std::vector<JitterAgeRow> jitter_age_rows = {
  {P, "age zero lowers by a share of the whole",              2000, 0,    10, DOWN, LOWEST,  1800},
  {P, "half way through lowers by a share of the rest",       2000, 1000, 10, DOWN, LOWEST,  1900},
  {P, "both ways lowers by a share of the rest",              2000, 1000, 10, BOTH, LOWEST,  1900},
  {P, "both ways raises by a share of the whole",             2000, 1000, 10, BOTH, HIGHEST, 2200},
  {N, "age equal to the lifetime, lowering",                  2000, 2000, 10, DOWN, LOWEST,  2000},
  {N, "age equal to the lifetime is not raised either",       2000, 2000, 10, BOTH, HIGHEST, 2000},
  {N, "age above the lifetime, lowering",                     2000, 5000, 10, DOWN, LOWEST,  2000},
  {N, "age above the lifetime is not raised either",          2000, 5000, 10, BOTH, HIGHEST, 2000},
  {B, "one millisecond left cannot be lowered",               2000, 1999, 10, DOWN, LOWEST,  2000},
  {B, "one millisecond left, both ways, lowest draw",         2000, 1999, 10, BOTH, LOWEST,  2000},
  {B, "one millisecond left, both ways, is still raised",     2000, 1999, 10, BOTH, HIGHEST, 2200},
  {B, "the rest just large enough to lose one millisecond",   2000, 1990, 10, DOWN, LOWEST,  1999},
  {B, "the rest one millisecond too small",                   2000, 1991, 10, DOWN, LOWEST,  2000},
  {C, "a negative age counts as none",                        2000, -5,   10, DOWN, LOWEST,  1800},
  {C, "largest value, one millisecond left, lowering",        MAX_DELTA_MS, MAX_DELTA_MS - 1, 50, DOWN, LOWEST,  MAX_DELTA_MS},
  {C, "largest value, one millisecond left, raised and held", MAX_DELTA_MS, MAX_DELTA_MS - 1, 50, BOTH, HIGHEST, MAX_DELTA_MS},
};
// clang-format on

TEST_CASE("fine: jitter with an age", "[fine][jitter]")
{
  auto row = GENERATE(from_range(jitter_age_rows));

  CAPTURE(row.description);
  CHECK(jitter(row.value, row.age, row.percent, row.both, row.draw) == row.expected);
}

TEST_CASE("fine: jitter age table has every kind", "[fine][jitter]")
{
  require_every_kind(jitter_age_rows);
}

TEST_CASE("fine: a jittered lifetime is never at or below its age", "[fine][jitter]")
{
  for (int64_t age : {0, 1, 500, 1000, 1900, 1990, 1999}) {
    for (uint64_t draw = 0; draw <= HIGHEST; draw += 0x00FFFFFF) {
      int64_t down = jitter(2000, age, 10, DOWN, static_cast<uint32_t>(draw));
      int64_t both = jitter(2000, age, 10, BOTH, static_cast<uint32_t>(draw));

      CAPTURE(age, draw);
      CHECK((down > age && down >= 2000 - (2000 - age) / 10 && down <= 2000));
      CHECK((both > age && both >= 2000 - (2000 - age) / 10 && both <= 2200));
    }
  }
}

struct JitterAgeLineRow {
  Kind             kind;
  const char      *description;
  std::string_view input;
  int64_t          age;
  std::string_view expected; ///< Empty when the line is to be left as it is.
};

// clang-format off
const std::vector<JitterAgeLineRow> jitter_age_line_rows = {
  {P, "each lifetime loses a share of what it has left",
   "max-age-ms=2000, s-maxage-ms=4000", 1000, "max-age-ms=1900, s-maxage-ms=3700"},
  {N, "the age is past the only lifetime",                 "max-age=0, max-age-ms=500",  1000, UNCHANGED},
  {B, "the age is exactly the lifetime",                   "max-age=1, max-age-ms=1000", 1000, UNCHANGED},
  {C, "a stale window is not reduced by the age",
   "max-age=0, max-age-ms=2000, stale-while-revalidate-ms=2000", 1000,
   "max-age=0, max-age-ms=1900, stale-while-revalidate-ms=1800"},
  {C, "past one lifetime and inside the other",
   "max-age-ms=500, s-maxage-ms=2000", 1000, "max-age-ms=500, s-maxage-ms=1900"},
  {C, "a stale response keeps its lifetime and its window still moves",
   "max-age-ms=500, stale-if-error-ms=1000", 700, "max-age-ms=500, stale-if-error-ms=900"},
};
// clang-format on

TEST_CASE("fine: jitter_line with an age", "[fine][jitter]")
{
  auto row = GENERATE(from_range(jitter_age_line_rows));

  CAPTURE(row.description);

  char   out[256];
  size_t len     = 0;
  bool   changed = jitter_line(row.input, row.age, 10, DOWN, LOWEST, out, sizeof(out), len);

  CHECK(changed == !row.expected.empty());
  if (changed) {
    CHECK(std::string_view(out, len) == row.expected);
  }
}

TEST_CASE("fine: jitter_line age table has every kind", "[fine][jitter]")
{
  require_every_kind(jitter_age_line_rows);
}

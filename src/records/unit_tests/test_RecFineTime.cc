/** @file

  The records of millisecond cache freshness: defaults and accepted values.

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

#include <catch2/catch_test_macros.hpp>

#include "records/RecordsConfig.h"
#include "../P_RecUtils.h"

#include <algorithm>
#include <string_view>
#include <vector>

namespace
{
enum class Kind { POSITIVE, NEGATIVE, BOUNDARY, CORNER };

struct Row {
  Kind        kind;
  const char *description;
  const char *record;
  const char *value; ///< A value to set, or nullptr to look at the default.
  bool        expected_accepted;
  const char *expected_default = nullptr;
};

constexpr const char *FINE_TIME    = "proxy.config.http.cache.fine_time";
constexpr const char *AGE_HEADER   = "proxy.config.http.cache.fine_age_header";
constexpr const char *FINE_REQUEST = "proxy.config.http.cache.fine_request";
constexpr const char *JITTER       = "proxy.config.http.cache.fine_jitter";
constexpr const char *JITTER_BOTH  = "proxy.config.http.cache.fine_jitter_both";

const std::vector<Row> rows = {
  {Kind::POSITIVE, "fine_time 0 is off", FINE_TIME, "0", true},
  {Kind::POSITIVE, "fine_time 1 says the upstream is an origin", FINE_TIME, "1", true},
  {Kind::BOUNDARY, "fine_time 2 is the largest value", FINE_TIME, "2", true},
  {Kind::BOUNDARY, "fine_time 3 is refused", FINE_TIME, "3", false},
  {Kind::NEGATIVE, "fine_time -1 is refused", FINE_TIME, "-1", false},
  {Kind::NEGATIVE, "fine_time is not a word", FINE_TIME, "on", false},
  {Kind::POSITIVE, "fine_age_header 1 turns Age-Ms on", AGE_HEADER, "1", true},
  {Kind::BOUNDARY, "fine_age_header 2 is refused", AGE_HEADER, "2", false},
  {Kind::POSITIVE, "fine_request 1 applies request companions", FINE_REQUEST, "1", true},
  {Kind::BOUNDARY, "fine_request 2 is refused", FINE_REQUEST, "2", false},
  {Kind::NEGATIVE, "fine_request is not a fraction", FINE_REQUEST, "0.5", false},
  {Kind::POSITIVE, "fine_jitter 10 is a percentage", JITTER, "10", true},
  {Kind::BOUNDARY, "fine_jitter 0 is off", JITTER, "0", true},
  {Kind::BOUNDARY, "fine_jitter 50 is the largest value", JITTER, "50", true},
  {Kind::BOUNDARY, "fine_jitter 51 is refused", JITTER, "51", false},
  {Kind::NEGATIVE, "fine_jitter -1 is refused", JITTER, "-1", false},
  {Kind::NEGATIVE, "fine_jitter does not take a percent sign", JITTER, "10%", false},
  {Kind::POSITIVE, "fine_jitter_both 1 lets lifetimes rise", JITTER_BOTH, "1", true},
  {Kind::BOUNDARY, "fine_jitter_both 2 is refused", JITTER_BOTH, "2", false},
  {Kind::CORNER, "fine_time is off unless configured", FINE_TIME, nullptr, true, "0"},
  {Kind::CORNER, "fine_age_header is off unless configured", AGE_HEADER, nullptr, true, "0"},
  {Kind::CORNER, "fine_request is off unless configured", FINE_REQUEST, nullptr, true, "0"},
  {Kind::CORNER, "fine_jitter is off unless configured", JITTER, nullptr, true, "0"},
  {Kind::CORNER, "fine_jitter_both is off unless configured", JITTER_BOTH, nullptr, true, "0"},
};

struct Lookup {
  std::string_view     name;
  const RecordElement *found = nullptr;
};

const RecordElement *
find_record(const char *name)
{
  Lookup lookup{name};

  RecordsConfigIterate(
    [](const RecordElement *element, void *data) {
      auto *wanted = static_cast<Lookup *>(data);

      if (wanted->name == element->name) {
        wanted->found = element;
      }
    },
    &lookup);
  return lookup.found;
}
} // end anonymous namespace

TEST_CASE("fine time records", "[librecords][fine]")
{
  for (const Row &row : rows) {
    CAPTURE(row.description);

    const RecordElement *element = find_record(row.record);

    REQUIRE(element != nullptr);
    CHECK(element->type == RECT_CONFIG);
    CHECK(element->value_type == RECD_INT);
    // A change takes effect without a restart, as a per remap override needs.
    CHECK(element->update == RECU_DYNAMIC);
    if (row.value == nullptr) {
      CHECK(std::string_view{element->value} == row.expected_default);
    } else {
      CHECK(RecordValidityCheck(row.value, element->check, element->regex) == row.expected_accepted);
    }
  }
}

TEST_CASE("fine time records table has rows of every kind", "[librecords][fine]")
{
  for (Kind kind : {Kind::POSITIVE, Kind::NEGATIVE, Kind::BOUNDARY, Kind::CORNER}) {
    CHECK(std::ranges::any_of(rows, [kind](const Row &row) { return row.kind == kind; }));
  }
}

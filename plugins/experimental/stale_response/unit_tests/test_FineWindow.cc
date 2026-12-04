/** @file

  Tests for the stale window decision.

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

#include "FineWindow.h"

#include <catch2/catch_test_macros.hpp>

#include <algorithm>
#include <cstdint>
#include <limits>
#include <optional>
#include <vector>

namespace
{
enum class Kind { POSITIVE, NEGATIVE, BOUNDARY, CORNER };

struct Row {
  Kind                   kind;
  const char            *description;
  std::optional<FineAge> fine;
  CoarseAge              coarse;
  StaleWindows           expected; ///< {stale-while-revalidate, stale-if-error}
};

constexpr time_t DATE = 1'700'000'000;

/// A response with max-age=1, stale-while-revalidate=3 seen @a age seconds after its Date.
CoarseAge
coarse_at(time_t age, time_t swr = 3, time_t sie = 0)
{
  return CoarseAge{DATE + age, DATE, 1, swr, sie};
}

/// Whole second values that would give the opposite answer, to show they are not consulted.
const CoarseAge COARSE_SAYS_ACTIVE   = CoarseAge{DATE, DATE, 60, 60, 60};
const CoarseAge COARSE_SAYS_INACTIVE = CoarseAge{DATE + 1000, DATE, 0, 0, 0};

const std::vector<Row> rows = {
  // Millisecond age from the core.
  {Kind::POSITIVE,
   "fine: inside the stale-while-revalidate window", FineAge{300, 200, 200, 0},
   COARSE_SAYS_INACTIVE, {true, false}},
  {Kind::BOUNDARY, "fine: the window opens at the lifetime", FineAge{200, 200, 200, 0}, COARSE_SAYS_INACTIVE, {true, false}},
  {Kind::BOUNDARY, "fine: last millisecond of the window", FineAge{399, 200, 200, 0}, COARSE_SAYS_INACTIVE, {true, false}},
  {Kind::BOUNDARY,
   "fine: the window is closed at lifetime plus window", FineAge{400, 200, 200, 0},
   COARSE_SAYS_ACTIVE, {false, false}},
  {Kind::NEGATIVE, "fine: a zero window is never active", FineAge{200, 200, 0, 0}, COARSE_SAYS_ACTIVE, {false, false}},
  {Kind::NEGATIVE, "fine: far past both windows", FineAge{10000, 200, 200, 1500}, COARSE_SAYS_ACTIVE, {false, false}},
  {Kind::POSITIVE,
   "fine: stale-if-error outlasts stale-while-revalidate", FineAge{400, 200, 200, 1500},
   COARSE_SAYS_INACTIVE, {false, true}},
  {Kind::BOUNDARY, "fine: last millisecond of stale-if-error", FineAge{1699, 200, 200, 1500}, COARSE_SAYS_INACTIVE, {false, true}},
  {Kind::BOUNDARY, "fine: stale-if-error closed", FineAge{1700, 200, 200, 1500}, COARSE_SAYS_ACTIVE, {false, false}},
  {Kind::CORNER,
   "fine: stale-if-error shorter than stale-while-revalidate", FineAge{300, 200, 200, 50},
   COARSE_SAYS_INACTIVE, {true, false}},
  {Kind::CORNER, "fine: windows with a zero lifetime", FineAge{100, 0, 200, 0}, COARSE_SAYS_INACTIVE, {true, false}},
  {Kind::CORNER,
   "fine: a lifetime and window whose sum would overflow", FineAge{std::numeric_limits<int64_t>::max(), std::numeric_limits<int64_t>::max() - 1, std::numeric_limits<int64_t>::max(), 0},
   COARSE_SAYS_INACTIVE, {true, false}},

  // No millisecond age: the whole second values decide, as they did before.
  {Kind::CORNER, "coarse: max-age=1, stale-while-revalidate=3 at age 1", std::nullopt, coarse_at(1), {true, false}},
  {Kind::POSITIVE, "coarse: max-age=1, stale-while-revalidate=3 at age 2", std::nullopt, coarse_at(2), {true, false}},
  {Kind::BOUNDARY, "coarse: max-age=1, stale-while-revalidate=3 at age 3", std::nullopt, coarse_at(3), {false, false}},
  {Kind::NEGATIVE, "coarse: a one second window is closed as soon as it is stale", std::nullopt, coarse_at(2, 1), {false, false}},
  {Kind::NEGATIVE, "coarse: a zero window is never active", std::nullopt, coarse_at(1, 0), {false, false}},
  {Kind::POSITIVE, "coarse: stale-if-error inside its window", std::nullopt, coarse_at(5, 3, 10), {false, true}},
  {Kind::BOUNDARY, "coarse: stale-if-error at max-age plus window", std::nullopt, coarse_at(10, 3, 10), {false, false}},
  {Kind::CORNER, "coarse: an absent directive is held as -1 and counts as set", std::nullopt, coarse_at(-2, -1, -1), {true, true}},
};
} // end anonymous namespace

TEST_CASE("stale_windows", "[stale_response][fine]")
{
  for (const Row &row : rows) {
    CAPTURE(row.description);
    CHECK(stale_windows(row.fine, row.coarse) == row.expected);
  }
}

TEST_CASE("stale_windows table has rows of every kind", "[stale_response][fine]")
{
  for (Kind kind : {Kind::POSITIVE, Kind::NEGATIVE, Kind::BOUNDARY, Kind::CORNER}) {
    CHECK(std::ranges::any_of(rows, [kind](const Row &row) { return row.kind == kind; }));
  }
}

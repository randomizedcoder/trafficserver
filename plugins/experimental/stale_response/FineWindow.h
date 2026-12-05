/** @file

  Whether a stale cached response is inside its stale windows.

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

#pragma once

#include <cstdint>
#include <ctime>
#include <optional>

/// Millisecond age and freshness of a cached response, as the core reports it.
struct FineAge {
  int64_t age_ms                    = 0;
  int64_t lifetime_ms               = 0;
  int64_t stale_while_revalidate_ms = 0;
  int64_t stale_if_error_ms         = 0;
};

/// What the response was stored with, in whole seconds, and when it was generated.
struct CoarseAge {
  time_t now                    = 0;
  time_t date                   = 0;
  time_t max_age                = 0;
  time_t stale_while_revalidate = 0;
  time_t stale_if_error         = 0;
};

struct StaleWindows {
  bool stale_while_revalidate = false;
  bool stale_if_error         = false;

  bool operator==(const StaleWindows &) const = default;
};

/** Which stale windows a stale response is inside.
 *
 * With @a fine the windows open at the end of the lifetime and each lasts
 * its length in milliseconds. Without it the whole second values decide,
 * from the Date of the response.
 */
inline StaleWindows
stale_windows(const std::optional<FineAge> &fine, const CoarseAge &coarse)
{
  StaleWindows windows;

  if (fine) {
    // Compared as time spent stale, so a large lifetime and window cannot overflow a sum.
    int64_t staleness = fine->age_ms - fine->lifetime_ms;

    windows.stale_while_revalidate = staleness < fine->stale_while_revalidate_ms;
    windows.stale_if_error         = staleness < fine->stale_if_error_ms;
    return windows;
  }

  time_t elapsed = coarse.now - coarse.date + 1;

  windows.stale_while_revalidate = coarse.stale_while_revalidate != 0 && elapsed < coarse.max_age + coarse.stale_while_revalidate;
  windows.stale_if_error         = coarse.stale_if_error != 0 && elapsed < coarse.max_age + coarse.stale_if_error;
  return windows;
}

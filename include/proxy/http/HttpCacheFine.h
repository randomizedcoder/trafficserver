/** @file

  Millisecond cache freshness: companion directives, fine age and deadlines.

  Everything here is a function of its arguments. Clock readings are taken by
  the transaction code and passed in, so the unit tests can fix every time.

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

#include <array>
#include <cstddef>
#include <cstdint>
#include <optional>
#include <span>
#include <string_view>

class HTTPHdr;

namespace HttpCacheFine
{
/// Largest value of the delta-milliseconds rule: fifteen digits.
inline constexpr int64_t MAX_DELTA_MS = 999'999'999'999'999;

/// Largest difference, in milliseconds, between the stored and the current
/// wall-minus-monotonic offset for elapsed time to count as accounted for.
inline constexpr uint32_t CLOCK_TOLERANCE_MS = 10;

/// What kind of sender the configured upstream is (proxy.config.http.cache.fine_time).
enum class Mode : uint8_t {
  OFF     = 0,
  ORIGIN  = 1, ///< An origin server: a response without Age and Age-Ms has age zero.
  TRUSTED = 2, ///< An implementing cache: a consistent Age and Age-Ms pair gives the age.
};

/// Why a response did or did not get fine age. The names are those of the log field.
enum class Status : uint8_t {
  NONE = 0,           ///< Fine time is off, or the cache was not used.
  USED,               ///< The response has fine age and a companion applies.
  COARSE,             ///< Nothing fine was asked for, or the response is not storable.
  FALLBACK_POLICY,    ///< A companion was present but the response status is not 200.
  FALLBACK_COMPANION, ///< Every companion present was unpaired, repeated or malformed.
  FALLBACK_AGE,       ///< Age and Age-Ms were missing, invalid or inconsistent, or an origin sent either.
  FALLBACK_RANGE,     ///< The received age is too large to give a deadline.
  CLOCK,              ///< A stored entry was refused: its elapsed time cannot be accounted for.
  KEPT,               ///< A 304 from a cache came without a usable age, so the stored response kept the age it had.
};

inline constexpr size_t STATUS_COUNT = 9;

std::string_view status_name(Status status);

/** Parse a delta-milliseconds argument in its token form.
 *
 * @return The value, or nothing unless @a text is one to fifteen ASCII digits.
 */
std::optional<int64_t> parse_delta_ms(std::string_view text);

/// One directive as found in a field.
struct Directive {
  enum class State : uint8_t { ABSENT, VALID, INVALID };

  State   state = State::ABSENT;
  int64_t value = 0; ///< Seconds for a base directive, milliseconds for a companion.

  bool
  valid() const
  {
    return state == State::VALID;
  }

  bool
  present() const
  {
    return state != State::ABSENT;
  }
};

/// The base directives and companions of one cache control field.
struct Directives {
  Directive max_age, max_age_ms;
  Directive s_maxage, s_maxage_ms;
  Directive stale_while_revalidate, stale_while_revalidate_ms;
  Directive stale_if_error, stale_if_error_ms;
  Directive min_fresh, min_fresh_ms;
  Directive max_stale, max_stale_ms;

  bool max_stale_any    = false; ///< max-stale without an argument: any staleness is accepted.
  bool no_store         = false;
  bool no_cache         = false;
  bool is_private       = false;
  bool must_revalidate  = false;
  bool proxy_revalidate = false;

  /// Whether any companion appears, usable or not.
  bool any_companion() const;
};

/** Read the directives of one field from its field line values.
 *
 * A directive that appears more than once, in one line or across lines, is
 * invalid. A companion in the quoted-string form is invalid.
 *
 * @param lines Field line values, in order.
 * @param structured The field is a targeted cache control field, a Structured
 *   Fields Dictionary: companion keys are lower case only, a member can carry
 *   parameters, and its value is an Integer.
 */
Directives collect(std::span<const std::string_view> lines, bool structured = false);

/** Read the directives from the field that decides caching for @a hdr.
 *
 * This is the first of @a targeted present in the header, otherwise
 * Cache-Control: the choice made when the header is cooked. Pairing never
 * crosses from one field to another.
 */
Directives collect(const HTTPHdr &hdr, const std::string_view *targeted, size_t targeted_count);

/// The millisecond policy of a response.
struct Policy {
  Status                 status = Status::COARSE;
  std::optional<int64_t> lifetime_ms; ///< Absent when no max-age or s-maxage decides the lifetime.
  int64_t                swr_ms = 0;  ///< Stale-while-revalidate window, from the end of the lifetime.
  int64_t                sie_ms = 0;  ///< Stale-if-error window, from the end of the lifetime.

  /// Whether a companion changes what the base directives alone would give.
  bool
  fine() const
  {
    return status == Status::USED;
  }
};

/** Apply the pairing and precedence rules to a response's directives.
 *
 * A companion is used only with a valid base in the same field. s-maxage
 * decides for a shared cache when present, and then no stale window applies;
 * neither does one with must-revalidate or, for a shared cache,
 * proxy-revalidate.
 */
Policy response_policy(const Directives &directives, bool shared, int http_status);

/** The fine age_value of a response as received.
 *
 * @param age Values of the Age field lines.
 * @param age_ms Values of the Age-Ms field lines.
 * @return Nothing when the response has no fine age_value.
 */
std::optional<int64_t> received_age(Mode mode, std::span<const std::string_view> age, std::span<const std::string_view> age_ms);

/** Current age in milliseconds.
 *
 * @param age_value Fine age_value received with the response.
 * @param request When the request was sent.
 * @param response When the response was received.
 * @param now The time of the decision. The three times are readings of one clock.
 * @param resolution Step of that clock in milliseconds; the age is rounded up to it.
 * @return Nothing when the times run backwards. The sum saturates instead of wrapping.
 */
std::optional<int64_t> current_age_ms(int64_t age_value, int64_t request, int64_t response, int64_t now, int64_t resolution);

/// Round a lifetime or a stale window down to the clock resolution.
int64_t round_down(int64_t duration, int64_t resolution);

/// What an age permits.
struct Freshness {
  bool fresh                  = false;
  bool stale_while_revalidate = false; ///< Stale, and inside the stale-while-revalidate window.
  bool stale_if_error         = false; ///< Stale, and inside the stale-if-error window.

  bool operator==(const Freshness &) const = default;
};

/// Fresh while @a age is below @a lifetime. Both windows open at the lifetime.
Freshness freshness(int64_t age, int64_t lifetime, int64_t swr, int64_t sie);

/// What a request accepts, in milliseconds.
struct RequestLimits {
  std::optional<int64_t> max_age_ms;
  std::optional<int64_t> min_fresh_ms;
  std::optional<int64_t> max_stale_ms;
  bool                   max_stale_any = false;
};

/** The limits a request places on a stored response that has fine age.
 *
 * @param use_companions Whether request companions are applied
 *   (proxy.config.http.cache.fine_request). Base directives are converted to
 *   milliseconds either way.
 */
RequestLimits request_limits(const Directives &directives, bool use_companions);

/// Whether a stored response of this age and lifetime satisfies the request without validation.
bool request_acceptable(int64_t age, int64_t lifetime, const RequestLimits &limits);

/// Millisecond parts of the three times kept with a stored response.
struct Fractions {
  uint16_t request  = 0;
  uint16_t response = 0;
  uint16_t age      = 0;

  bool operator==(const Fractions &) const = default;
};

/// Encode @a fractions, each below 1000, in a word that is never zero.
uint32_t pack(const Fractions &fractions);

/// Decode a stored word. Nothing for zero, which is what an older document holds, and for any malformed word.
std::optional<Fractions> unpack(uint32_t word);

/** Whether elapsed time since storage can be accounted for.
 *
 * @param stored Low 32 bits of wall clock minus monotonic clock, in milliseconds, at storage.
 * @param current The same difference now.
 */
bool clock_continuous(uint32_t stored, uint32_t current);

/// Values for the Age and Age-Ms fields, from one estimate.
struct AgeFields {
  int64_t                age = 0;
  std::optional<int64_t> age_ms; ///< Absent when the estimate is outside the wire range.
};

AgeFields age_fields(int64_t age_ms);

/// The three times of the age calculation, as wall clock milliseconds.
struct Times {
  int64_t request   = 0; ///< When the request was sent.
  int64_t response  = 0; ///< When the response was received.
  int64_t age_value = 0; ///< Fine age_value received with the response.
};

/** The age_value to take for a 304 that arrived without a fine age_value of its own.
 *
 * A cache that answers 304 from a stored response is expected to say how old that response is. One that does not
 * would make the validated response look newly generated, to be reused for a whole lifetime more. The age the stored
 * response already had is an upper bound that needs no trust in the sender.
 *
 * @param previous Times of the stored response that was validated; null when it has no fine age.
 * @param request_sent When the validation request was sent, on the clock of @a previous.
 * @return The age of the stored response at @a request_sent, or nothing when @a mode expects no age from upstream or
 *   there is no fine age to keep.
 */
std::optional<int64_t> kept_age(Mode mode, const Times *previous, int64_t request_sent);

/// Fine time state of one transaction.
struct TxnState {
  /// Times of the response in hand: one read from the cache, or one just received. Absent when it has no fine age.
  std::optional<Times> times;

  /// Fine age_value of the last response from upstream, before its directives say whether it is used.
  std::optional<int64_t> received_age;

  int64_t  request_sent      = 0; ///< Wall clock milliseconds when the last request went upstream; zero for none.
  int64_t  response_received = 0; ///< Wall clock milliseconds when its response arrived.
  uint32_t response_clock    = 0; ///< Wall minus monotonic clock at that moment.
  uint32_t store_times       = 0; ///< Packed fractions to keep with the response if it is stored; zero for none.
  uint32_t store_clock       = 0; ///< Wall minus monotonic clock to keep with them.
  Status   status            = Status::NONE;
  bool     clock_fault       = false; ///< The cached entry's elapsed time is unknown: it is not served, fresh or stale.
  bool     age_kept          = false; ///< @c received_age is the stored response's own age, not one that upstream sent.

  /// Forget the times of the response in hand, when another one arrives from upstream.
  void
  forget_times()
  {
    times.reset();
    received_age.reset();
    age_kept    = false;
    store_times = 0;
    store_clock = 0;
  }

  /// Forget the response in hand and the cached entry, when the transaction starts over.
  void
  forget_response()
  {
    forget_times();
    clock_fault = false;
  }
};

/// Rate limit for diagnostics: one line per reason per second.
struct LogLimiter {
  std::array<int64_t, STATUS_COUNT>  second{};
  std::array<uint32_t, STATUS_COUNT> skipped{};
  std::array<bool, STATUS_COUNT>     seen{};
};

/** Whether a diagnostic for @a reason is due at @a now_ms.
 *
 * @return The number of diagnostics suppressed since the last one that was due, or nothing when this one is suppressed.
 */
std::optional<uint32_t> log_due(LogLimiter &limiter, Status reason, int64_t now_ms);

inline constexpr int MAX_JITTER_PERCENT = 50;

/** Move a millisecond value by a random amount within @a percent of it.
 *
 * Integer arithmetic and one multiplication: the draw is scaled, not reduced, so its low bits do not need to be good.
 *
 * @param age The age the response is sent with, in milliseconds. The value is lowered by a share of what is left after it,
 *   so that it never arrives already stale; at or past @a v nothing moves. Zero for a stale window.
 * @param both Whether the value may rise as well as fall. It rises by a share of the whole value.
 * @param draw 32 uniformly distributed bits.
 * @return A value from 0 to @c MAX_DELTA_MS; @a v itself when it is outside that range or the range of movement is empty.
 */
int64_t jitter(int64_t v, int64_t age, int percent, bool both, uint32_t draw);

/** Copy a Cache-Control field line to @a out with the argument of each response companion moved by @c jitter.
 *
 * Every other byte is copied as it is. One @a draw moves every companion. @a age applies to the lifetimes and not to the
 * stale windows.
 *
 * @return Whether @a out holds a line that differs from @a in. False also when the result does not fit in @a cap.
 */
bool jitter_line(std::string_view in, int64_t age, int percent, bool both, uint32_t draw, char *out, size_t cap, size_t &len);

} // namespace HttpCacheFine

/** @file

  Millisecond cache freshness: the steps of a transaction that use it.

  The rules are in HttpCacheFine. These functions read the clocks and the
  transaction, apply the rules, and leave the result in State::fine.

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

#include "proxy/http/HttpTransact.h"

#include <optional>

namespace HttpTransactFine
{
/// A request is about to go upstream. Takes the request time, whole seconds included, from one clock reading.
void request_sent(HttpTransact::State *s);

/** A response arrived from upstream.
 *
 * Takes the response time, decides whether the response has fine age and a
 * companion that applies, and removes Age-Ms, which is never stored or
 * forwarded as received.
 */
void response_received(HttpTransact::State *s);

/// The transaction has @a obj from the cache: take its fine times, or note that their elapsed time cannot be trusted.
void cache_hit(HttpTransact::State *s, HTTPInfo *obj);

/** A validation response was merged into @a cached_hdr, which is about to be stored.
 *
 * The merged directives decide whether the entry is fine, and the validation
 * exchange gives its age.
 */
void headers_merged(HttpTransact::State *s, HTTPHdr *cached_hdr);

/// Keep with @a info the fine times of the response being stored, or mark it as having none.
void store_times(const HttpTransact::State *s, HTTPInfo *info);

/** Millisecond freshness of the cached object.
 *
 * @param os_specifies_revalidate The response forbids serving it stale, so a request's max-stale is not applied.
 * @return Nothing when whole seconds decide.
 */
std::optional<HttpTransact::Freshness_t> freshness(HttpTransact::State *s, HTTPHdr *client_request, bool os_specifies_revalidate);

/// Whether the cached object must not be served stale because its elapsed time is unknown.
bool refuse_stale(const HttpTransact::State *s);

/** Set Age and Age-Ms in @a outgoing from one estimate when the response in hand has fine age.
 *
 * @param insert_age Whether this proxy adds Age to responses at all.
 */
void set_age_fields(HttpTransact::State *s, HTTPHdr *outgoing, bool insert_age);

/** Put the age of @a stored on a 304 generated from it.
 *
 * The recipient replaces what it holds with the fields of the 304. Without an age it would take the response for
 * newly generated and reuse it for a whole lifetime more.
 */
void set_not_modified_age(HttpTransact::State *s, HTTPHdr *stored, HTTPHdr *outgoing);

/** Vary the millisecond lifetimes in the Cache-Control of a response about to be sent to the client.
 *
 * Recipients given the same lifetime at the same moment all revalidate together; a different value for each spreads
 * them out. @a outgoing has to be the client's own copy: what is stored keeps the lifetime that was received.
 */
void jitter_cache_control(HttpTransact::State *s, HTTPHdr *outgoing);

/// Age, lifetime and stale windows of the cached object. False when it has no fine age or no companion applies.
bool cached_info(HttpTransact::State *s, TSCacheFineInfo *info);

/// Add the finished transaction to the count of its outcome, so that a path which fell back to whole seconds shows
/// in the metrics and not only in the log.
void count(const HttpTransact::State *s);

} // namespace HttpTransactFine

.. Licensed to the Apache Software Foundation (ASF) under one or more
   contributor license agreements.  See the NOTICE file distributed
   with this work for additional information regarding copyright
   ownership.  The ASF licenses this file to you under the Apache
   License, Version 2.0 (the "License"); you may not use this file
   except in compliance with the License.  You may obtain a copy of
   the License at

      http://www.apache.org/licenses/LICENSE-2.0

   Unless required by applicable law or agreed to in writing, software
   distributed under the License is distributed on an "AS IS" BASIS,
   WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or
   implied.  See the License for the specific language governing
   permissions and limitations under the License.

.. include:: ../../../common.defs

.. default-domain:: cpp

TSHttpTxnCacheFineInfoGet
*************************

Synopsis
========

.. code-block:: cpp

    #include <ts/ts.h>

.. function:: TSReturnCode TSHttpTxnCacheFineInfoGet(TSHttpTxn txnp, TSCacheFineInfo *info)

Description
===========

Get the age and freshness, in milliseconds, of the cached object the
transaction looked up. It is valid from
:enumerator:`TS_HTTP_CACHE_LOOKUP_COMPLETE_HOOK` on.

.. type:: TSCacheFineInfo

   .. member:: int64_t age_ms

      Current age of the object.

   .. member:: int64_t lifetime_ms

      Freshness lifetime. The object is fresh while its age is below this.

   .. member:: int64_t stale_while_revalidate_ms

      Time after the end of the lifetime during which the object can be
      served stale while it is revalidated. Zero when the response does not
      allow that.

   .. member:: int64_t stale_if_error_ms

      Time after the end of the lifetime during which the object can be
      served stale when revalidation fails. Zero when the response does not
      allow that.

A plugin that applies a stale window can decide with these values instead of
whole seconds:

.. code-block:: cpp

    TSCacheFineInfo info;
    if (TSHttpTxnCacheFineInfoGet(txnp, &info) == TS_SUCCESS) {
      bool revalidate_in_background = info.age_ms - info.lifetime_ms < info.stale_while_revalidate_ms;
    }

Returns :enumerator:`TS_SUCCESS` when the object has millisecond age and one
of the millisecond directives applies to it, see
:ts:cv:`proxy.config.http.cache.fine_time`. Returns :enumerator:`TS_ERROR`
in every other case, including when there is no cached object; *info* is
then not written, and the freshness of the object is what whole seconds
give.

/*
 * Copyright 2026 Couchbase, Inc.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 * https://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package com.couchbase.client.core.msg;

import com.couchbase.client.core.annotation.Stability;

/**
 * Requests implementing this interface are never reported by the threshold logging tracer,
 * however long they take.
 * <p>
 * Use it for requests whose latency is not a useful signal. For example, RFC 73 excludes
 * KV range scans from threshold logging: a range scan continue request lasts until the caller
 * has consumed its batch, so its latency depends on the caller, not the server.
 * <p>
 * Unlike {@link UnmonitoredRequest}, this does not affect orphan reporting or retry logging.
 */
@Stability.Internal
public interface ThresholdLoggingExemptRequest {
}

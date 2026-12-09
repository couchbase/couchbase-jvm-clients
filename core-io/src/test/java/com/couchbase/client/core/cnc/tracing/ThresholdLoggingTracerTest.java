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

package com.couchbase.client.core.cnc.tracing;

import com.couchbase.client.core.msg.Request;
import com.couchbase.client.core.msg.kv.GetRequest;
import com.couchbase.client.core.msg.kv.RangeScanCancelRequest;
import com.couchbase.client.core.msg.kv.RangeScanContinueRequest;
import com.couchbase.client.core.msg.kv.RangeScanCreateRequest;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;

class ThresholdLoggingTracerTest {

  /**
   * RFC 73 excludes KV range scans from threshold logging.
   */
  @ParameterizedTest
  @ValueSource(classes = {
    RangeScanCreateRequest.class,
    RangeScanContinueRequest.class,
    RangeScanCancelRequest.class,
  })
  void excludesRangeScanRequests(Class<? extends Request<?>> requestClass) {
    assertTrue(ThresholdLoggingTracer.excludedFromThresholdLogging(mock(requestClass)));
  }

  @ParameterizedTest
  @ValueSource(classes = {
    GetRequest.class,
  })
  void includesOtherRequests(Class<? extends Request<?>> requestClass) {
    assertFalse(ThresholdLoggingTracer.excludedFromThresholdLogging(mock(requestClass)));
  }
}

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

import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;

class RangeScanTracingAttributeTest {

  /**
   * RFC 73 names the range scan span attributes, and the names don't depend on the semantic convention.
   */
  @ParameterizedTest
  @EnumSource(value = TracingAttribute.class, mode = EnumSource.Mode.MATCH_ANY, names = "RANGE_SCAN_.*")
  void rangeScanAttributeNamesAreSameInEveryConvention(TracingAttribute attribute) {
    String v0Name = new TracingDecoratorImplV0().attributeName(attribute);
    assertNotNull(v0Name);
    assertEquals(v0Name, new TracingDecoratorImplV1().attributeName(attribute));
  }
}

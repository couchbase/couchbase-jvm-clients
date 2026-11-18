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

package com.couchbase.client.java.query.conversational;

import com.couchbase.client.core.CoreKeyspace;
import com.couchbase.client.core.error.InvalidArgumentException;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

class ConversationalKeyspaceTest {
  @Test
  void equality() {
    assertEquals(ConversationalKeyspace.create("b", "s", "c"), ConversationalKeyspace.create("b", "s", "c"));
    assertEquals(ConversationalKeyspace.create("b", "s", "c").hashCode(), ConversationalKeyspace.create("b", "s", "c").hashCode());
    assertNotEquals(ConversationalKeyspace.create("b", "s", "c"), ConversationalKeyspace.create("b", "s", "c2"));
  }

  @Test
  void convertsToCore() {
    assertEquals(new CoreKeyspace("tenant.eu", "s", "c"), ConversationalKeyspace.create("tenant.eu", "s", "c").toCore());
  }

  @Test
  void rejectsEmptyNames() {
    assertThrows(InvalidArgumentException.class, () -> ConversationalKeyspace.create("", "s", "c"));
    assertThrows(InvalidArgumentException.class, () -> ConversationalKeyspace.create("b", null, "c"));
  }
}

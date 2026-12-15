/*
 * Copyright (c) 2026 Couchbase, Inc.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package com.couchbase.client.core.periodicstats;

import com.couchbase.client.core.endpoint.DisconnectReason;
import com.couchbase.client.core.periodicstats.Window.ServiceConns;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

class ServiceConnectionRecorderTest {
  @Test
  void nothingRecordedHarvestsNull() {
    assertNull(new ServiceConnectionRecorder().harvest());
  }

  @Test
  void recordsAndResets() {
    ServiceConnectionRecorder r = new ServiceConnectionRecorder();
    r.ok();
    r.ok();
    r.failure(ConnectionFailure.TlsFailure);
    r.failure(ConnectionFailure.TlsFailure);
    r.failure(ConnectionFailure.ConnectionRefused);
    r.unexpected();
    r.closed(DisconnectReason.IDLE);
    r.closed(DisconnectReason.UNSPECIFIED);

    ServiceConns c = r.harvest();
    assertEquals(2, c.ok);
    assertEquals(2, c.failures[ConnectionFailure.TlsFailure.ordinal()]);
    assertEquals(1, c.failures[ConnectionFailure.ConnectionRefused.ordinal()]);
    assertEquals(0, c.failures[ConnectionFailure.Other.ordinal()]);
    assertEquals(1, c.unexpected);
    // Idle closes are a subset of closes.
    assertEquals(2, c.closed);
    assertEquals(1, c.closedIdle);

    assertNull(r.harvest());
    r.failure(ConnectionFailure.Other);
    c = r.harvest();
    assertEquals(0, c.ok);
    assertEquals(1, c.failures[ConnectionFailure.Other.ordinal()]);
    assertEquals(0, c.failures[ConnectionFailure.TlsFailure.ordinal()]);
  }
}

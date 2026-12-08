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

import com.couchbase.client.core.annotation.Stability;
import com.couchbase.client.core.endpoint.DisconnectReason;
import com.couchbase.client.core.periodicstats.Window.ServiceConns;
import org.jspecify.annotations.Nullable;

import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicLongArray;

// Records connection activity for one service.  Recording is lock-free and may happen on any thread; harvest() is
// called by the collector, one thread at a time, and returns what was recorded since the previous harvest.
// Connection events are rare, so plain atomics reset on harvest are fine (getAndSet loses nothing).
@Stability.Internal
final class ServiceConnectionRecorder {
  private final AtomicLong ok = new AtomicLong();
  // Indexed by ConnectionFailure ordinal.
  private final AtomicLongArray failures = new AtomicLongArray(ConnectionFailure.all().length);
  private final AtomicLong unexpected = new AtomicLong();
  private final AtomicLong closed = new AtomicLong();
  private final AtomicLong closedIdle = new AtomicLong();

  void ok() {
    ok.incrementAndGet();
  }

  void failure(ConnectionFailure failure) {
    failures.incrementAndGet(failure.ordinal());
  }

  void unexpected() {
    unexpected.incrementAndGet();
  }

  // Idle closes are a subset of closes.
  void closed(DisconnectReason reason) {
    closed.incrementAndGet();
    if (reason == DisconnectReason.IDLE) {
      closedIdle.incrementAndGet();
    }
  }

  // Null if nothing happened since the last harvest.
  @Nullable ServiceConns harvest() {
    long[] f = new long[failures.length()];
    for (int i = 0; i < f.length; i++) {
      f[i] = failures.getAndSet(i, 0);
    }
    ServiceConns c = new ServiceConns(ok.getAndSet(0), f, unexpected.getAndSet(0),
      closed.getAndSet(0), closedIdle.getAndSet(0));
    return c.hasActivity() ? c : null;
  }
}

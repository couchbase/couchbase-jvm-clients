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

import com.couchbase.client.core.periodicstats.Window.ServiceOps;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static java.util.Collections.singletonMap;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

// recordCompletion isn't covered: it needs a RequestContext, which can't be built without a Core.
class ServiceOperationRecorderTest {
  @Test
  void nothingRecordedHarvestsNull() {
    assertNull(new ServiceOperationRecorder(true).harvest());
  }

  @Test
  void recordsAttemptsAndLatencies() {
    ServiceOperationRecorder r = new ServiceOperationRecorder(true);
    Instant before = Instant.ofEpochMilli(System.currentTimeMillis());
    r.record(100, 40);
    r.record(900, 0);
    r.record(500, 70);
    Instant after = Instant.ofEpochMilli(System.currentTimeMillis());

    ServiceOps o = r.harvest();
    assertEquals(3, o.ops);
    assertTrue(o.errors.isEmpty());
    assertEquals(3, o.client.histogram.getTotalCount());
    assertEquals(900, o.client.maxMicros);
    assertFalse(o.client.maxAt.isBefore(before));
    assertFalse(o.client.maxAt.isAfter(after));
    // Server latency of 0 means not reported.
    assertEquals(2, o.server.histogram.getTotalCount());
    assertEquals(70, o.server.maxMicros);
    assertNull(o.server.maxAt);
    assertNull(o.callback);
    assertNull(o.reqPhases);
  }

  @Test
  void serverLatencyIgnoredWhereNotReported() {
    ServiceOperationRecorder r = new ServiceOperationRecorder(false);
    r.record(100, 40);
    ServiceOps o = r.harvest();
    assertEquals(1, o.ops);
    assertNull(o.server);
  }

  @Test
  void negativeLatencyRecordedAsZero() {
    ServiceOperationRecorder r = new ServiceOperationRecorder(false);
    r.record(-5, 0);
    ServiceOps o = r.harvest();
    assertEquals(1, o.ops);
    assertEquals(0, o.client.maxMicros);
  }

  @Test
  void unsampledAddedToOpsWithoutLatency() {
    ServiceOperationRecorder r = new ServiceOperationRecorder(false);
    r.countUnsampled(3);
    r.countUnsampled(2);
    ServiceOps o = r.harvest();
    assertEquals(5, o.ops);
    assertNull(o.client);

    r.record(10, 0);
    r.countUnsampled(4);
    o = r.harvest();
    assertEquals(5, o.ops);
    assertEquals(1, o.client.histogram.getTotalCount());
  }

  @Test
  void errorsByNameAsDeltas() {
    ServiceOperationRecorder r = new ServiceOperationRecorder(false);
    r.recordError("TimeoutException");
    r.recordError("TimeoutException");
    r.recordError("DocumentNotFoundException");
    ServiceOps o = r.harvest();
    // An error without ops is still reported: see the class comment.
    assertEquals(0, o.ops);
    Map<String, Long> expected = new HashMap<>();
    expected.put("TimeoutException", 2L);
    expected.put("DocumentNotFoundException", 1L);
    assertEquals(expected, o.errors);

    r.recordError("TimeoutException");
    assertEquals(singletonMap("TimeoutException", 1L), r.harvest().errors);
    assertNull(r.harvest());
  }

  @Test
  void resetBetweenHarvests() {
    ServiceOperationRecorder r = new ServiceOperationRecorder(true);
    r.record(1000, 500);
    r.countUnsampled(7);
    r.recordError("TimeoutException");
    assertEquals(8, r.harvest().ops);
    assertNull(r.harvest());

    // Both tallies get used: check the flipped-back one was reset too.
    for (int i = 0; i < 3; i++) {
      r.record(10 + i, 5);
      ServiceOps o = r.harvest();
      assertEquals(1, o.ops);
      assertEquals(10 + i, o.client.maxMicros);
      assertEquals(1, o.client.histogram.getTotalCount());
      assertEquals(5, o.server.maxMicros);
      assertTrue(o.errors.isEmpty());
    }
  }

  @Test
  void mergesThreadsIncludingOnesThatHaveEnded() throws Exception {
    ServiceOperationRecorder r = new ServiceOperationRecorder(false);
    int threads = 8;
    int perThread = 1000;
    List<Thread> ts = new ArrayList<>();
    for (int t = 0; t < threads; t++) {
      long max = 100 + t;
      ts.add(new Thread(() -> {
        for (int i = 0; i < perThread; i++) {
          r.record(i % 50, 0);
        }
        r.record(max, 0);
        r.countUnsampled(10);
        r.recordError("TimeoutException");
      }));
    }
    for (Thread t : ts) {
      t.start();
    }
    for (Thread t : ts) {
      t.join();
    }
    r.record(1, 0);

    ServiceOps o = r.harvest();
    assertEquals(threads * (perThread + 1 + 10) + 1, o.ops);
    assertEquals(threads * (perThread + 1) + 1, o.client.histogram.getTotalCount());
    assertEquals(100 + threads - 1, o.client.maxMicros);
    assertEquals(singletonMap("TimeoutException", (long) threads), o.errors);

    // The ended threads' recorders were collected and dropped; this thread's is reset.
    assertNull(r.harvest());
  }

  @Test
  void concurrentRecordingAcrossHarvestsLosesNothing() throws Exception {
    ServiceOperationRecorder r = new ServiceOperationRecorder(false);
    int perThread = 200_000;
    Thread writer = new Thread(() -> {
      for (int i = 0; i < perThread; i++) {
        r.record(i % 1000, 0);
        if (i % 3 == 0) {
          r.countUnsampled(1);
        }
      }
    });
    long ops = 0;
    long recorded = 0;
    writer.start();
    while (writer.isAlive()) {
      ServiceOps o = r.harvest();
      if (o != null) {
        ops += o.ops;
        recorded += o.client == null ? 0 : o.client.histogram.getTotalCount();
      }
    }
    writer.join();
    ServiceOps o = r.harvest();
    if (o != null) {
      ops += o.ops;
      recorded += o.client == null ? 0 : o.client.histogram.getTotalCount();
    }
    assertEquals(perThread, recorded);
    assertEquals(perThread + (perThread + 2) / 3, ops);
  }
}

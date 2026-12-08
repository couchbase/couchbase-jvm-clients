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
import com.couchbase.client.core.deps.org.HdrHistogram.Histogram;
import com.couchbase.client.core.deps.org.HdrHistogram.Recorder;
import com.couchbase.client.core.periodicstats.Window.LatencyData;
import com.couchbase.client.core.periodicstats.Window.ServiceOps;
import org.jspecify.annotations.Nullable;

import java.time.Instant;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.atomic.LongAdder;

// Records operations for one service.
//
// record() is called on the hot path, from any thread, and is lock-free.  harvest() is called by the collector, one
// thread at a time, and returns what was recorded since the previous harvest.
//
// Nothing is lost or double counted, but an operation recorded while a harvest is running may be split across the two
// windows (e.g. its count in one, its error or latency in the next).  This only affects the few operations completing
// within microseconds of the boundary, which is itself only accurate to the scheduler's lag, and making it atomic would
// put a shared phaser on the hot path.  One consequence: a window can have an error but no ops, so such windows must
// still be shown.
@Stability.Internal
final class ServiceOperationRecorder {
  // Counters are never reset (LongAdder.sumThenReset can lose concurrent updates); harvest takes the difference.
  private final LongAdder ops = new LongAdder();
  private final ConcurrentHashMap<String, LongAdder> errors = new ConcurrentHashMap<>();
  // Records application latency.
  private final LatencyRecorder client = new LatencyRecorder(true);
  // Records server_duration (KV only).
  private final @Nullable LatencyRecorder server;
  // Records callback time (see Window.ServiceOps.callback).  Every request, not just counted operations.
  private final LatencyRecorder callback = new LatencyRecorder(true);

  // Only touched by harvest().
  private long opsHarvested;
  private final Map<String, Long> errorsHarvested = new HashMap<>();

  ServiceOperationRecorder(boolean recordServerLatency) {
    this.server = recordServerLatency ? new LatencyRecorder(false) : null;
  }

  // errorName: null if the operation succeeded, or failed with an error that isn't counted.
  // serverMicros: 0 if not reported.
  void record(@Nullable String errorName, long latencyMicros, long serverMicros) {
    ops.increment();
    if (errorName != null) {
      errors.computeIfAbsent(errorName, k -> new LongAdder()).increment();
    }
    client.record(latencyMicros);
    if (server != null && serverMicros > 0) {
      server.record(serverMicros);
    }
  }

  void recordCallback(long micros) {
    callback.record(micros);
  }

  // Havesting is done at the end of each subwindow.  Capture the metrics during this subwindow and reset
  // for the next.
  // Null if nothing happened since the last harvest.
  @Nullable ServiceOps harvest() {
    long opsTotal = ops.sum();
    long opsDelta = opsTotal - opsHarvested;
    opsHarvested = opsTotal;

    Map<String, Long> errorsDelta = new HashMap<>();
    errors.forEach((name, adder) -> {
      long total = adder.sum();
      Long previous = errorsHarvested.put(name, total);
      long delta = total - (previous == null ? 0 : previous);
      if (delta != 0) {
        errorsDelta.put(name, delta);
      }
    });

    LatencyData clientData = client.harvest();
    LatencyData serverData = server == null ? null : server.harvest();
    LatencyData callbackData = callback.harvest();

    if (opsDelta == 0 && errorsDelta.isEmpty() && clientData == null && serverData == null && callbackData == null) {
      return null;
    }
    return new ServiceOps(opsDelta, errorsDelta, clientData, serverData, callbackData);
  }

  // Essentially an HdrHistogram Recorder, customised to our needs.
  static final class LatencyRecorder {
    // 2 significant digits (1% resolution) is plenty for p50/p99.  Auto-resizing, so memory follows the range seen.
    private static final int SIGNIFICANT_DIGITS = 2;

    private final Recorder histogram = new Recorder(SIGNIFICANT_DIGITS);
    // Exact max, since the histogram's is rounded to a bucket boundary.
    private final AtomicReference<@Nullable Max> max = new AtomicReference<>();
    private final boolean trackMaxTime;

    LatencyRecorder(boolean trackMaxTime) {
      this.trackMaxTime = trackMaxTime;
    }

    void record(long micros) {
      long value = Math.max(0, micros);
      histogram.recordValue(value);

      // Only allocates, and reads the wall clock, on a new max.  Strictly greater, so the first time is kept.
      Max current = max.get();
      if (current != null && value <= current.micros) {
        return;
      }
      Max candidate = new Max(value, trackMaxTime ? System.currentTimeMillis() : 0);
      while (current == null || value > current.micros) {
        if (max.compareAndSet(current, candidate)) {
          return;
        }
        current = max.get();
      }
    }

    @Nullable LatencyData harvest() {
      Histogram h = histogram.getIntervalHistogram();
      Max m = max.getAndSet(null);
      if (h.getTotalCount() == 0 && m == null) {
        return null;
      }
      // A max can land in a different window to its histogram entry, if recorded during a harvest.
      long maxMicros = m != null ? m.micros : h.getMaxValue();
      Instant maxAt = m != null && trackMaxTime ? Instant.ofEpochMilli(m.epochMillis) : null;
      return new LatencyData(h, maxMicros, maxAt);
    }
  }

  private static final class Max {
    final long micros;
    final long epochMillis;

    Max(long micros, long epochMillis) {
      this.micros = micros;
      this.epochMillis = epochMillis;
    }
  }
}

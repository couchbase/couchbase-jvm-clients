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
import com.couchbase.client.core.periodicstats.PeriodicStatsSnapshot.Connections;
import com.couchbase.client.core.periodicstats.PeriodicStatsSnapshot.Latency;
import com.couchbase.client.core.periodicstats.PeriodicStatsSnapshot.Net;
import com.couchbase.client.core.periodicstats.PeriodicStatsSnapshot.ServiceStats;
import com.couchbase.client.core.periodicstats.PeriodicStatsSnapshot.Sys;
import com.couchbase.client.core.service.ServiceType;
import org.jspecify.annotations.Nullable;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.EnumMap;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Function;

import static java.util.Objects.requireNonNull;

// Raw data harvested for one sub-window.  An interval is the merge of its sub-windows.
// Only touched by the collector, under its lock.  Immutable once built: merge() and toSnapshot() don't modify it.
// Some data sections are added in later stages; until then they are empty.
@Stability.Internal
final class Window {
  final Instant start;
  final Instant end;
  // How late the collector's own tick ran, for the tick that ended this window.
  final Duration schedLag;
  // Only services with activity in the window.
  final Map<ServiceType, ServiceOps> ops;

  Window(Instant start, Instant end, Duration schedLag, Map<ServiceType, ServiceOps> ops) {
    this.start = requireNonNull(start);
    this.end = requireNonNull(end);
    this.schedLag = requireNonNull(schedLag);
    this.ops = ops.isEmpty() ? Collections.emptyMap() : Collections.unmodifiableMap(new EnumMap<>(ops));
  }

  static Window merge(List<Window> windows) {
    if (windows.isEmpty()) {
      throw new IllegalArgumentException("Cannot merge zero windows");
    }
    Duration maxSchedLag = Duration.ZERO;
    for (Window w : windows) {
      if (w.schedLag.compareTo(maxSchedLag) > 0) {
        maxSchedLag = w.schedLag;
      }
    }

    Map<ServiceType, List<ServiceOps>> opsByService = new EnumMap<>(ServiceType.class);
    for (Window w : windows) {
      w.ops.forEach((type, o) -> opsByService.computeIfAbsent(type, k -> new ArrayList<>()).add(o));
    }
    Map<ServiceType, ServiceOps> mergedOps = new EnumMap<>(ServiceType.class);
    opsByService.forEach((type, list) -> mergedOps.put(type, ServiceOps.merge(list)));

    return new Window(windows.get(0).start, windows.get(windows.size() - 1).end, maxSchedLag, mergedOps);
  }

  PeriodicStatsSnapshot toSnapshot(List<String> breakdownReasons, List<PeriodicStatsSnapshot> subWindows) {
    Map<ServiceType, ServiceStats> services = new EnumMap<>(ServiceType.class);
    ops.forEach((type, o) -> {
      if (o.ops > 0 || !o.errors.isEmpty()) {
        services.put(type, o.toServiceStats(type));
      }
    });

    return new PeriodicStatsSnapshot(
      start,
      Duration.between(start, end),
      services,
      new Net(Collections.emptyMap(), 0, 0, 0, 0, schedLag),
      new Sys(null, null, null, null, 0, 0, 0, null, null, null, 0, Duration.ZERO, Duration.ZERO, null),
      breakdownReasons,
      subWindows
    );
  }

  static final class ServiceOps {
    final long ops;
    // Unexpected errors only, by name.  Includes timeouts.
    final Map<String, Long> errors;
    final @Nullable LatencyData client;
    final @Nullable LatencyData server;

    ServiceOps(long ops, Map<String, Long> errors, @Nullable LatencyData client, @Nullable LatencyData server) {
      this.ops = ops;
      this.errors = Collections.unmodifiableMap(new HashMap<>(errors));
      this.client = client;
      this.server = server;
    }

    static ServiceOps merge(List<ServiceOps> list) {
      long ops = 0;
      Map<String, Long> errors = new HashMap<>();
      for (ServiceOps o : list) {
        ops += o.ops;
        o.errors.forEach((name, n) -> errors.merge(name, n, Long::sum));
      }
      return new ServiceOps(ops, errors, LatencyData.merge(list, o -> o.client), LatencyData.merge(list, o -> o.server));
    }

    ServiceStats toServiceStats(ServiceType type) {
      // Most frequent first, then by name, so output is stable.
      List<Map.Entry<String, Long>> sorted = new ArrayList<>(errors.entrySet());
      sorted.sort(Map.Entry.<String, Long>comparingByValue().reversed().thenComparing(Map.Entry.comparingByKey()));
      Map<String, Long> sortedErrors = new LinkedHashMap<>();
      sorted.forEach(e -> sortedErrors.put(e.getKey(), e.getValue()));

      // Connections come in a later stage.
      Connections connections = new Connections(0, 0, Collections.emptyMap(), 0, 0, type == ServiceType.KV ? null : 0L);
      return new ServiceStats(
        ops,
        sortedErrors,
        client == null ? null : client.toLatency(),
        server == null ? null : server.toLatency(),
        connections
      );
    }
  }

  static final class LatencyData {
    // In microseconds.  Never modified after construction.
    final Histogram histogram;
    final long maxMicros;
    // When the max was first reached.  Null where not tracked (server latency).
    final @Nullable Instant maxAt;

    LatencyData(Histogram histogram, long maxMicros, @Nullable Instant maxAt) {
      this.histogram = requireNonNull(histogram);
      this.maxMicros = maxMicros;
      this.maxAt = maxAt;
    }

    static @Nullable LatencyData merge(List<ServiceOps> list, Function<ServiceOps, @Nullable LatencyData> getter) {
      Histogram merged = null;
      long maxMicros = -1;
      Instant maxAt = null;
      // In window order, and only on strictly greater, so a tied max keeps its earliest time.
      for (ServiceOps o : list) {
        LatencyData d = getter.apply(o);
        if (d == null) {
          continue;
        }
        if (merged == null) {
          merged = new Histogram(d.histogram.getNumberOfSignificantValueDigits());
        }
        merged.add(d.histogram);
        if (d.maxMicros > maxMicros) {
          maxMicros = d.maxMicros;
          maxAt = d.maxAt;
        }
      }
      return merged == null ? null : new LatencyData(merged, maxMicros, maxAt);
    }

    Latency toLatency() {
      // Percentiles are rounded up to a bucket boundary, so may slightly exceed the exact max.
      long p50 = Math.min(histogram.getValueAtPercentile(50.0), maxMicros);
      long p99 = Math.min(histogram.getValueAtPercentile(99.0), maxMicros);
      return new Latency(micros(p50), micros(p99), micros(maxMicros), maxAt);
    }

    private static Duration micros(long micros) {
      return Duration.ofNanos(micros * 1_000);
    }
  }
}

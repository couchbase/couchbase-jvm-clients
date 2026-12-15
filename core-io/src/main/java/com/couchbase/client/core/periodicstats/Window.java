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
import java.util.EnumSet;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Function;

import static java.util.Objects.requireNonNull;

// Raw data harvested for one sub-window.  An interval is the merge of its sub-windows.
// Only touched by the collector, under its lock.  Immutable once built: merge() and toSnapshot() don't modify it.
@Stability.Internal
final class Window {
  final Instant start;
  final Instant end;
  // How late the collector's own tick ran, for the tick that ended this window.
  final Duration schedLag;
  // Peak bytes waiting to be written, summed across all connections, from the 1s samples.
  final long writeBufMaxBytes;
  // Peak in-flight requests, and peak waiting on a retry backoff, from the 1s samples.  Sampled independently.
  final long inflightMax;
  final long retryWaitMax;
  // Only services with activity in the window.
  final Map<ServiceType, ServiceOps> ops;
  final Map<ServiceType, ServiceConns> conns;
  // By retry reason name (JVM RetryReason name), non-zero only.
  final Map<String, Long> retries;
  final SysData sys;

  Window(Instant start, Instant end, Duration schedLag, long writeBufMaxBytes, long inflightMax, long retryWaitMax, Map<ServiceType, ServiceOps> ops, Map<ServiceType, ServiceConns> conns, Map<String, Long> retries, SysData sys) {
    this.start = requireNonNull(start);
    this.end = requireNonNull(end);
    this.schedLag = requireNonNull(schedLag);
    this.writeBufMaxBytes = writeBufMaxBytes;
    this.inflightMax = inflightMax;
    this.retryWaitMax = retryWaitMax;
    this.retries = retries.isEmpty() ? Collections.emptyMap() : Collections.unmodifiableMap(new HashMap<>(retries));
    this.ops = ops.isEmpty() ? Collections.emptyMap() : Collections.unmodifiableMap(new EnumMap<>(ops));
    this.conns = conns.isEmpty() ? Collections.emptyMap() : Collections.unmodifiableMap(new EnumMap<>(conns));
    this.sys = requireNonNull(sys);
  }

  // Unexpected disconnects (as defined in RFC 0087), across all services.
  long unexpectedDisconnects() {
    long total = 0;
    for (ServiceConns c : conns.values()) {
      total += c.unexpected;
    }
    return total;
  }

  static Window merge(List<Window> windows) {
    if (windows.isEmpty()) {
      throw new IllegalArgumentException("Cannot merge zero windows");
    }
    Duration maxSchedLag = Duration.ZERO;
    long maxWriteBuf = 0;
    long maxInflight = 0;
    long maxRetryWait = 0;
    for (Window w : windows) {
      if (w.schedLag.compareTo(maxSchedLag) > 0) {
        maxSchedLag = w.schedLag;
      }
      maxWriteBuf = Math.max(maxWriteBuf, w.writeBufMaxBytes);
      maxInflight = Math.max(maxInflight, w.inflightMax);
      maxRetryWait = Math.max(maxRetryWait, w.retryWaitMax);
    }

    Map<ServiceType, List<ServiceOps>> opsByService = new EnumMap<>(ServiceType.class);
    for (Window w : windows) {
      w.ops.forEach((type, o) -> opsByService.computeIfAbsent(type, k -> new ArrayList<>()).add(o));
    }
    Map<ServiceType, ServiceOps> mergedOps = new EnumMap<>(ServiceType.class);
    opsByService.forEach((type, list) -> mergedOps.put(type, ServiceOps.merge(list)));

    Map<ServiceType, List<ServiceConns>> connsByService = new EnumMap<>(ServiceType.class);
    for (Window w : windows) {
      w.conns.forEach((type, c) -> connsByService.computeIfAbsent(type, k -> new ArrayList<>()).add(c));
    }
    Map<ServiceType, ServiceConns> mergedConns = new EnumMap<>(ServiceType.class);
    connsByService.forEach((type, list) -> mergedConns.put(type, ServiceConns.merge(list)));

    Map<String, Long> mergedRetries = new HashMap<>();
    for (Window w : windows) {
      w.retries.forEach((reason, n) -> mergedRetries.merge(reason, n, Long::sum));
    }

    List<SysData> sys = new ArrayList<>();
    for (Window w : windows) {
      sys.add(w.sys);
    }

    return new Window(windows.get(0).start, windows.get(windows.size() - 1).end, maxSchedLag, maxWriteBuf, maxInflight, maxRetryWait, mergedOps, mergedConns, mergedRetries, SysData.merge(sys));
  }

  PeriodicStatsSnapshot toSnapshot(List<String> breakdownReasons, List<PeriodicStatsSnapshot> subWindows) {
    return toSnapshot(breakdownReasons, subWindows, 1);
  }

  PeriodicStatsSnapshot toSnapshot(List<String> breakdownReasons, List<PeriodicStatsSnapshot> subWindows,
                                   int sampleEvery) {
    Set<ServiceType> active = EnumSet.noneOf(ServiceType.class);
    ops.forEach((type, o) -> {
      if (o.ops > 0 || !o.errors.isEmpty()) {
        active.add(type);
      }
    });
    conns.forEach((type, c) -> {
      if (c.hasActivity()) {
        active.add(type);
      }
    });
    Map<ServiceType, ServiceStats> services = new EnumMap<>(ServiceType.class);
    for (ServiceType type : active) {
      services.put(type, serviceStats(type, ops.get(type), conns.get(type)));
    }

    return new PeriodicStatsSnapshot(
      start,
      Duration.between(start, end),
      services,
      new Net(sortedByCount(retries), inflightMax, retryWaitMax, writeBufMaxBytes, schedLag),
      sys.toSys(),
      breakdownReasons,
      subWindows,
      sampleEvery
    );
  }

  // Raw readings for the sys line.  Percentages are only worked out in toSys(), so merging never averages them.
  static final class SysData {
    static final SysData NONE = new SysData(-1, 0, -1, -1, -1, -1, 0, 0, -1, -1, -1, 0, 0, -1, -1, 0, null);

    // Process CPU time used, or -1 if not available.
    final long cpuNanos;
    // Wall time multiplied by available cores: the CPU time that would mean every core fully busy.
    final long cpuCapacityNanos;
    // Highest process CPU % between two samples, or -1 if none.
    final double processCpuMaxPercent;
    // Whole-host CPU ticks busy, and in total, over all cores.  Both -1 if not available.
    final long hostBusyTicks;
    final long hostTotalTicks;
    // Highest host CPU % between two samples, or -1 if none.
    final double hostCpuMaxPercent;
    // Heap used, summed over samples, for the average.
    final long heapUsedSumBytes;
    final long heapSamples;
    // -1 if no samples.
    final long heapMaxUsedBytes;
    // -1 if not available.
    final long rssMaxBytes;
    // Last reading, not a delta.  -1 if no limit, or not available.
    final long rssLimitBytes;
    final long gcCount;
    final long gcMillis;
    // Longest GC, or -1 if not available (0 if none happened).  When it began, epoch millis, or -1 if none.
    final long gcMaxMillis;
    final long gcMaxAtMillis;
    // Last reading, not a delta.
    final long heapLimitBytes;
    // Last reading, not a delta.
    final @Nullable Long heapAfterGcBytes;

    SysData(
      long cpuNanos,
      long cpuCapacityNanos,
      double processCpuMaxPercent,
      long hostBusyTicks,
      long hostTotalTicks,
      double hostCpuMaxPercent,
      long heapUsedSumBytes,
      long heapSamples,
      long heapMaxUsedBytes,
      long rssMaxBytes,
      long rssLimitBytes,
      long gcCount,
      long gcMillis,
      long gcMaxMillis,
      long gcMaxAtMillis,
      long heapLimitBytes,
      @Nullable Long heapAfterGcBytes
    ) {
      this.cpuNanos = cpuNanos;
      this.cpuCapacityNanos = cpuCapacityNanos;
      this.processCpuMaxPercent = processCpuMaxPercent;
      this.hostBusyTicks = hostBusyTicks;
      this.hostTotalTicks = hostTotalTicks;
      this.hostCpuMaxPercent = hostCpuMaxPercent;
      this.heapUsedSumBytes = heapUsedSumBytes;
      this.heapSamples = heapSamples;
      this.heapMaxUsedBytes = heapMaxUsedBytes;
      this.rssMaxBytes = rssMaxBytes;
      this.rssLimitBytes = rssLimitBytes;
      this.gcCount = gcCount;
      this.gcMillis = gcMillis;
      this.gcMaxMillis = gcMaxMillis;
      this.gcMaxAtMillis = gcMaxAtMillis;
      this.heapLimitBytes = heapLimitBytes;
      this.heapAfterGcBytes = heapAfterGcBytes;
    }

    // Sums the deltas, takes the max of the maxes, and takes the last window's readings.
    static SysData merge(List<SysData> list) {
      long cpuNanos = 0;
      long cpuCapacityNanos = 0;
      double processCpuMaxPercent = -1;
      long hostBusyTicks = 0;
      long hostTotalTicks = 0;
      double hostCpuMaxPercent = -1;
      long heapUsedSumBytes = 0;
      long heapSamples = 0;
      long heapMaxUsedBytes = -1;
      long rssMaxBytes = -1;
      long gcCount = 0;
      long gcMillis = 0;
      long gcMaxMillis = -1;
      long gcMaxAtMillis = -1;
      for (SysData s : list) {
        cpuNanos = cpuNanos < 0 || s.cpuNanos < 0 ? -1 : cpuNanos + s.cpuNanos;
        cpuCapacityNanos += s.cpuCapacityNanos;
        boolean hostOk = hostBusyTicks >= 0 && s.hostBusyTicks >= 0;
        hostBusyTicks = hostOk ? hostBusyTicks + s.hostBusyTicks : -1;
        hostTotalTicks = hostOk ? hostTotalTicks + s.hostTotalTicks : -1;
        processCpuMaxPercent = Math.max(processCpuMaxPercent, s.processCpuMaxPercent);
        hostCpuMaxPercent = Math.max(hostCpuMaxPercent, s.hostCpuMaxPercent);
        heapUsedSumBytes += s.heapUsedSumBytes;
        heapSamples += s.heapSamples;
        heapMaxUsedBytes = Math.max(heapMaxUsedBytes, s.heapMaxUsedBytes);
        rssMaxBytes = Math.max(rssMaxBytes, s.rssMaxBytes);
        gcCount += s.gcCount;
        gcMillis += s.gcMillis;
        if (s.gcMaxMillis > gcMaxMillis) {
          gcMaxMillis = s.gcMaxMillis;
          gcMaxAtMillis = s.gcMaxAtMillis;
        }
      }
      SysData last = list.get(list.size() - 1);
      return new SysData(cpuNanos, cpuCapacityNanos, processCpuMaxPercent, hostBusyTicks, hostTotalTicks, hostCpuMaxPercent, heapUsedSumBytes, heapSamples, heapMaxUsedBytes, rssMaxBytes, last.rssLimitBytes, gcCount, gcMillis, gcMaxMillis, gcMaxAtMillis, last.heapLimitBytes, last.heapAfterGcBytes);
    }

    Sys toSys() {
      Double processCpuAvg = cpuNanos < 0 || cpuCapacityNanos <= 0 ? null : 100.0 * cpuNanos / cpuCapacityNanos;
      Double hostCpuAvg = hostBusyTicks < 0 || hostTotalTicks <= 0 ? null : 100.0 * hostBusyTicks / hostTotalTicks;
      return new Sys(
        processCpuAvg, processCpuMaxPercent < 0 ? null : processCpuMaxPercent,
        hostCpuAvg, hostCpuMaxPercent < 0 ? null : hostCpuMaxPercent,
        heapSamples == 0 ? null : heapUsedSumBytes / heapSamples,
        heapMaxUsedBytes < 0 ? null : heapMaxUsedBytes,
        heapLimitBytes, heapAfterGcBytes,
        rssMaxBytes < 0 ? null : rssMaxBytes,
        rssLimitBytes < 0 ? null : rssLimitBytes,
        gcCount, Duration.ofMillis(gcMillis),
        gcMaxMillis < 0 ? null : Duration.ofMillis(gcMaxMillis),
        gcMaxAtMillis < 0 ? null : Instant.ofEpochMilli(gcMaxAtMillis)
      );
    }
  }

  static final class ServiceOps {
    final long ops;
    // Unexpected errors only, by name.  Includes timeouts.
    final Map<String, Long> errors;
    final @Nullable LatencyData client;
    final @Nullable LatencyData server;
    // Time spent completing requests' futures, which runs callbacks attached to them (incl. the application's).
    final @Nullable LatencyData callback;
    // Max time per phase over requests completing in the window.  Null if none.
    final @Nullable ReqPhases reqPhases;

    ServiceOps(
      long ops,
      Map<String, Long> errors,
      @Nullable LatencyData client,
      @Nullable LatencyData server,
      @Nullable LatencyData callback,
      @Nullable ReqPhases reqPhases
    ) {
      this.ops = ops;
      this.errors = Collections.unmodifiableMap(new HashMap<>(errors));
      this.client = client;
      this.server = server;
      this.callback = callback;
      this.reqPhases = reqPhases;
    }

    static ServiceOps merge(List<ServiceOps> list) {
      long ops = 0;
      Map<String, Long> errors = new HashMap<>();
      for (ServiceOps o : list) {
        ops += o.ops;
        o.errors.forEach((name, n) -> errors.merge(name, n, Long::sum));
      }
      return new ServiceOps(
        ops,
        errors,
        LatencyData.merge(list, o -> o.client),
        LatencyData.merge(list, o -> o.server),
        LatencyData.merge(list, o -> o.callback),
        ReqPhases.merge(list)
      );
    }
  }

  // Where requests' time went: the RequestContext phases, with `net` split into `net` and `srv`.  In output order.
  // `in` and `decode` can't be measured in the JVM.
  enum ReqPhase {
    // RequestContext.encodeLatency.
    ENCODE("encode"),
    SDK("sdk"),
    CONN("conn"),
    IO_WAIT("io_wait"),
    COMPRESS("compress"),
    OUT("out"),
    NET("net"),
    SRV("srv"),
    RETRY("retry"),
    // Streaming responses: the rest of the stream after the first response.
    STREAM("stream"),
    // Not recorded in ReqPhases: it is ServiceOps.callback's max.
    USER("user");

    static final ReqPhase[] VALUES = values();

    // The RFC name.
    final String label;

    ReqPhase(String label) {
      this.label = label;
    }
  }

  static final class ReqPhases {
    // Indexed by ReqPhase.  Each taken independently, so they need not come from the same request.
    final long[] maxNanos;
    // False for services where the server doesn't report its duration (non-KV): `srv` is then included in `net`.
    final boolean srvReported;

    ReqPhases(long[] maxNanos, boolean srvReported) {
      this.maxNanos = maxNanos;
      this.srvReported = srvReported;
    }

    long maxNanos(ReqPhase phase) {
      return maxNanos[phase.ordinal()];
    }

    static @Nullable ReqPhases merge(List<ServiceOps> list) {
      long[] merged = null;
      boolean srvReported = false;
      for (ServiceOps o : list) {
        if (o.reqPhases == null) {
          continue;
        }
        if (merged == null) {
          merged = new long[ReqPhase.VALUES.length];
        }
        for (int i = 0; i < merged.length; i++) {
          merged[i] = Math.max(merged[i], o.reqPhases.maxNanos[i]);
        }
        srvReported |= o.reqPhases.srvReported;
      }
      return merged == null ? null : new ReqPhases(merged, srvReported);
    }
  }

  // A service may have had operations but no connection activity in the window, or vice versa.
  private static ServiceStats serviceStats(ServiceType type, @Nullable ServiceOps o, @Nullable ServiceConns c) {
    return new ServiceStats(
      o == null ? 0 : o.ops,
      o == null ? Collections.emptyMap() : sortedByCount(o.errors),
      o == null || o.client == null ? null : o.client.toLatency(),
      o == null || o.server == null ? null : o.server.toLatency(),
      (c == null ? ServiceConns.NONE : c).toConnections(type),
      o == null ? Collections.emptyMap() : reqMax(o)
    );
  }

  private static Map<String, @Nullable Duration> reqMax(ServiceOps o) {
    ReqPhases p = o.reqPhases;
    if (p == null && o.callback == null) {
      return Collections.emptyMap();
    }
    Map<String, @Nullable Duration> m = new LinkedHashMap<>();
    for (ReqPhase phase : ReqPhase.VALUES) {
      m.put(phase.label, reqMax(o, phase));
    }
    return m;
  }

  // Null if not reported (`-`).
  private static @Nullable Duration reqMax(ServiceOps o, ReqPhase phase) {
    ReqPhases p = o.reqPhases;
    switch (phase) {
      case USER:
        return o.callback == null ? Duration.ZERO : Duration.ofNanos(o.callback.maxMicros * 1000);
      case SRV:
        return p == null || !p.srvReported ? null : Duration.ofNanos(p.maxNanos(phase));
      default:
        return p == null ? Duration.ZERO : Duration.ofNanos(p.maxNanos(phase));
    }
  }

  // Most frequent first, then by name, so output is stable.
  private static Map<String, Long> sortedByCount(Map<String, Long> counts) {
    List<Map.Entry<String, Long>> sorted = new ArrayList<>(counts.entrySet());
    sorted.sort(Map.Entry.<String, Long>comparingByValue().reversed().thenComparing(Map.Entry.comparingByKey()));
    Map<String, Long> result = new LinkedHashMap<>();
    sorted.forEach(e -> result.put(e.getKey(), e.getValue()));
    return result;
  }

  static final class ServiceConns {
    static final ServiceConns NONE = new ServiceConns(0, new long[ConnectionFailure.all().length], 0, 0, 0);

    final long ok;
    // Indexed by ConnectionFailure ordinal.  Never modified after construction.
    final long[] failures;
    // Established connections that ended in a way the SDK didn't plan.
    final long unexpected;
    // Established connections the SDK closed, including idle ones.
    final long closed;
    final long closedIdle;

    ServiceConns(long ok, long[] failures, long unexpected, long closed, long closedIdle) {
      this.ok = ok;
      this.failures = failures;
      this.unexpected = unexpected;
      this.closed = closed;
      this.closedIdle = closedIdle;
    }

    boolean hasActivity() {
      if (ok != 0 || unexpected != 0 || closed != 0 || closedIdle != 0) {
        return true;
      }
      for (long f : failures) {
        if (f != 0) {
          return true;
        }
      }
      return false;
    }

    static ServiceConns merge(List<ServiceConns> list) {
      long ok = 0;
      long[] failures = new long[ConnectionFailure.all().length];
      long unexpected = 0;
      long closed = 0;
      long closedIdle = 0;
      for (ServiceConns c : list) {
        ok += c.ok;
        for (int i = 0; i < failures.length; i++) {
          failures[i] += c.failures[i];
        }
        unexpected += c.unexpected;
        closed += c.closed;
        closedIdle += c.closedIdle;
      }
      return new ServiceConns(ok, failures, unexpected, closed, closedIdle);
    }

    Connections toConnections(ServiceType type) {
      Map<String, Long> byName = new HashMap<>();
      for (ConnectionFailure f : ConnectionFailure.all()) {
        long n = failures[f.ordinal()];
        if (n != 0) {
          byName.put(f.name(), n);
        }
      }
      // Idle closes only apply to the pooled HTTP services; KV connections are long-lived.
      Long idle = type == ServiceType.KV ? null : closedIdle;
      return new Connections(ok, sortedByCount(byName), unexpected, closed, idle);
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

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
import com.couchbase.client.core.service.ServiceType;
import org.jspecify.annotations.Nullable;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.EnumMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static java.util.Objects.requireNonNull;

// Stats for one interval, or one sub-window of an interval.
// Internal: the public face is PeriodicStatsResult, which only exposes the text and an opaque JSON form.
@Stability.Internal
public final class PeriodicStatsSnapshot {
  private final Instant start;
  private final Duration duration;
  private final Map<ServiceType, ServiceStats> services;
  private final Net net;
  private final Sys sys;
  private final List<String> breakdownReasons;
  private final List<PeriodicStatsSnapshot> subWindows;
  // See PeriodicStatsConfig.sampleEvery.
  private final int sampleEvery;

  public PeriodicStatsSnapshot(
    Instant start,
    Duration duration,
    Map<ServiceType, ServiceStats> services,
    Net net,
    Sys sys,
    List<String> breakdownReasons,
    List<PeriodicStatsSnapshot> subWindows
  ) {
    this(start, duration, services, net, sys, breakdownReasons, subWindows, 1);
  }

  public PeriodicStatsSnapshot(
    Instant start,
    Duration duration,
    Map<ServiceType, ServiceStats> services,
    Net net,
    Sys sys,
    List<String> breakdownReasons,
    List<PeriodicStatsSnapshot> subWindows,
    int sampleEvery
  ) {
    this.sampleEvery = sampleEvery;
    this.start = requireNonNull(start);
    this.duration = requireNonNull(duration);
    this.services = Collections.unmodifiableMap(services.isEmpty() ? new EnumMap<>(ServiceType.class) : new EnumMap<>(services));
    this.net = requireNonNull(net);
    this.sys = requireNonNull(sys);
    this.breakdownReasons = Collections.unmodifiableList(new ArrayList<>(breakdownReasons));
    this.subWindows = Collections.unmodifiableList(new ArrayList<>(subWindows));
  }

  public Instant start() {
    return start;
  }

  public Duration duration() {
    return duration;
  }

  // Iterates in ServiceType order.
  public Map<ServiceType, ServiceStats> services() {
    return services;
  }

  public Net net() {
    return net;
  }

  public Sys sys() {
    return sys;
  }

  public List<String> breakdownReasons() {
    return breakdownReasons;
  }

  // Present whenever sub-windows are enabled, whether or not the breakdown was triggered.  Empty for a sub-window.
  public List<PeriodicStatsSnapshot> subWindows() {
    return subWindows;
  }

  // Timings (percentiles, maxima, phases) come from 1 request in this many.  1: every request.
  public int sampleEvery() {
    return sampleEvery;
  }

  public boolean breakdownTriggered() {
    return !breakdownReasons.isEmpty();
  }

  @Override
  public String toString() {
    return String.join("\n", PeriodicStatsFormatter.format(this));
  }

  // Backs PeriodicStatsResult.exportToJson().  The structure is deliberately undocumented and may change.
  public Map<String, Object> exportAsMap() {
    Map<String, Object> m = new LinkedHashMap<>();
    m.put("start", start.toString());
    m.put("duration_ms", duration.toMillis());
    Map<String, Object> svcs = new LinkedHashMap<>();
    services.forEach((type, svc) -> svcs.put(type.id(), svc.exportAsMap()));
    m.put("services", svcs);
    m.put("net", net.exportAsMap());
    m.put("sys", sys.exportAsMap());
    if (sampleEvery > 1) {
      m.put("sample_every", sampleEvery);
    }
    if (!breakdownReasons.isEmpty()) {
      m.put("breakdown", breakdownReasons);
    }
    if (!subWindows.isEmpty()) {
      List<Map<String, Object>> subs = new ArrayList<>();
      subWindows.forEach(sub -> subs.add(sub.exportAsMap()));
      m.put("sub_windows", subs);
    }
    return m;
  }

  private static void putIfNotNull(Map<String, Object> m, String key, @Nullable Object value) {
    if (value != null) {
      m.put(key, value);
    }
  }

  private static long micros(Duration d) {
    return d.toNanos() / 1_000;
  }

  public static final class ServiceStats {
    private final long ops;
    private final Map<String, Long> errors;
    private final @Nullable Latency client;
    private final @Nullable Latency server;
    private final Connections connections;
    private final Map<String, @Nullable Duration> reqMax;

    // errors: by error name (RFC name where one exists), unexpected errors only.  client: null if no ops.  server: null if none reported.
    // reqMax: max time per request phase, by RFC name, in output order.  Null value = not reported (`-`).  Empty if no data.
    public ServiceStats(long ops, Map<String, Long> errors, @Nullable Latency client, @Nullable Latency server, Connections connections,
                        Map<String, @Nullable Duration> reqMax) {
      this.ops = ops;
      this.errors = Collections.unmodifiableMap(new LinkedHashMap<>(errors));
      this.client = client;
      this.server = server;
      this.connections = requireNonNull(connections);
      this.reqMax = Collections.unmodifiableMap(new LinkedHashMap<>(reqMax));
    }

    public long ops() {
      return ops;
    }

    public boolean hasActivity() {
      return ops > 0 || errorCount() > 0 || connections.ok() > 0 || connections.failureCount() > 0
        || connections.unexpected() > 0 || connections.closed() > 0;
    }

    public long errorCount() {
      return errors.values().stream().mapToLong(Long::longValue).sum();
    }

    public Map<String, Long> errors() {
      return errors;
    }

    public @Nullable Latency client() {
      return client;
    }

    public @Nullable Latency server() {
      return server;
    }

    public Connections connections() {
      return connections;
    }

    public Map<String, @Nullable Duration> reqMax() {
      return reqMax;
    }

    Map<String, Object> exportAsMap() {
      Map<String, Object> m = new LinkedHashMap<>();
      m.put("ops", ops);
      m.put("errors", errors);
      putIfNotNull(m, "client_us", client == null ? null : client.exportAsMap());
      putIfNotNull(m, "server_us", server == null ? null : server.exportAsMap());
      m.put("connect", connections.exportConnectAsMap());
      m.put("disconnect", connections.exportDisconnectAsMap());
      if (!reqMax.isEmpty()) {
        Map<String, Object> req = new LinkedHashMap<>();
        reqMax.forEach((phase, max) -> putIfNotNull(req, phase, max == null ? null : micros(max)));
        m.put("req_max_us", req);
      }
      return m;
    }
  }

  public static final class Latency {
    private final Duration p50;
    private final Duration p99;
    private final Duration max;
    private final @Nullable Instant maxAt;

    public Latency(Duration p50, Duration p99, Duration max, @Nullable Instant maxAt) {
      this.p50 = requireNonNull(p50);
      this.p99 = requireNonNull(p99);
      this.max = requireNonNull(max);
      this.maxAt = maxAt;
    }

    public Duration p50() {
      return p50;
    }

    public Duration p99() {
      return p99;
    }

    public Duration max() {
      return max;
    }

    public @Nullable Instant maxAt() {
      return maxAt;
    }

    Map<String, Object> exportAsMap() {
      Map<String, Object> m = new LinkedHashMap<>();
      m.put("p50", micros(p50));
      m.put("p99", micros(p99));
      m.put("max", micros(max));
      putIfNotNull(m, "max_at", maxAt == null ? null : maxAt.toString());
      return m;
    }
  }

  public static final class Connections {
    private final long ok;
    private final Map<String, Long> failures;
    private final long unexpected;
    private final long closed;
    private final @Nullable Long closedIdle;

    // failures: by category (ConnectTimeout, ConnectionRefused, TlsFailure, AuthenticationFailure, BucketNotAccessible,
    // BucketNotOnNode, Other).
    // closedIdle: null where not applicable (KV).
    public Connections(long ok, Map<String, Long> failures, long unexpected, long closed, @Nullable Long closedIdle) {
      this.ok = ok;
      this.failures = Collections.unmodifiableMap(new LinkedHashMap<>(failures));
      this.unexpected = unexpected;
      this.closed = closed;
      this.closedIdle = closedIdle;
    }

    public long ok() {
      return ok;
    }

    public long failureCount() {
      return failures.values().stream().mapToLong(Long::longValue).sum();
    }

    public Map<String, Long> failures() {
      return failures;
    }

    public long unexpected() {
      return unexpected;
    }

    public long closed() {
      return closed;
    }

    public @Nullable Long closedIdle() {
      return closedIdle;
    }

    Map<String, Object> exportConnectAsMap() {
      Map<String, Object> m = new LinkedHashMap<>();
      m.put("ok", ok);
      m.put("fail", failures);
      return m;
    }

    Map<String, Object> exportDisconnectAsMap() {
      Map<String, Object> m = new LinkedHashMap<>();
      m.put("unexpected", unexpected);
      m.put("closed", closed);
      putIfNotNull(m, "closed_idle", closedIdle);
      return m;
    }
  }

  public static final class Net {
    private final Map<String, Long> retries;
    private final long inflightMax;
    private final long retryWaitMax;
    private final long writeBufMaxBytes;
    private final Duration schedLagMax;

    // Maxes are sampled independently.  retries: by JVM RetryReason name, non-zero only.
    // schedLagMax: how far past their due time the SDK's own scheduled tasks ran, e.g. due to GC pauses or blocked threads.
    public Net(Map<String, Long> retries, long inflightMax, long retryWaitMax, long writeBufMaxBytes, Duration schedLagMax) {
      this.retries = Collections.unmodifiableMap(new LinkedHashMap<>(retries));
      this.inflightMax = inflightMax;
      this.retryWaitMax = retryWaitMax;
      this.writeBufMaxBytes = writeBufMaxBytes;
      this.schedLagMax = requireNonNull(schedLagMax);
    }

    public Map<String, Long> retries() {
      return retries;
    }

    public long inflightMax() {
      return inflightMax;
    }

    public long retryWaitMax() {
      return retryWaitMax;
    }

    public long writeBufMaxBytes() {
      return writeBufMaxBytes;
    }

    public Duration schedLagMax() {
      return schedLagMax;
    }

    Map<String, Object> exportAsMap() {
      Map<String, Object> m = new LinkedHashMap<>();
      m.put("retries", retries);
      m.put("inflight_max", inflightMax);
      m.put("retry_wait_max", retryWaitMax);
      m.put("write_buf_max_bytes", writeBufMaxBytes);
      m.put("sched_lag_max_us", micros(schedLagMax));
      return m;
    }
  }

  public static final class Sys {
    private final @Nullable Double processCpuAvgPercent;
    private final @Nullable Double processCpuMaxPercent;
    private final @Nullable Double hostCpuAvgPercent;
    private final @Nullable Double hostCpuMaxPercent;
    private final @Nullable Long heapAvgBytes;
    private final @Nullable Long heapMaxUsedBytes;
    private final long heapLimitBytes;
    private final @Nullable Long heapAfterGcBytes;
    private final @Nullable Long rssMaxBytes;
    private final @Nullable Long rssLimitBytes;
    private final long gcCount;
    private final Duration gcTotal;
    private final @Nullable Duration gcMax;
    private final @Nullable Instant gcMaxAt;

    // Nullable fields are null where the platform does not provide them (e.g. RSS off Linux).
    public Sys(
      @Nullable Double processCpuAvgPercent,
      @Nullable Double processCpuMaxPercent,
      @Nullable Double hostCpuAvgPercent,
      @Nullable Double hostCpuMaxPercent,
      @Nullable Long heapAvgBytes,
      @Nullable Long heapMaxUsedBytes,
      long heapLimitBytes,
      @Nullable Long heapAfterGcBytes,
      @Nullable Long rssMaxBytes,
      @Nullable Long rssLimitBytes,
      long gcCount,
      Duration gcTotal,
      @Nullable Duration gcMax,
      @Nullable Instant gcMaxAt
    ) {
      this.processCpuAvgPercent = processCpuAvgPercent;
      this.processCpuMaxPercent = processCpuMaxPercent;
      this.hostCpuAvgPercent = hostCpuAvgPercent;
      this.hostCpuMaxPercent = hostCpuMaxPercent;
      this.heapAvgBytes = heapAvgBytes;
      this.heapMaxUsedBytes = heapMaxUsedBytes;
      this.heapLimitBytes = heapLimitBytes;
      this.heapAfterGcBytes = heapAfterGcBytes;
      this.rssMaxBytes = rssMaxBytes;
      this.rssLimitBytes = rssLimitBytes;
      this.gcCount = gcCount;
      this.gcTotal = requireNonNull(gcTotal);
      this.gcMax = gcMax;
      this.gcMaxAt = gcMaxAt;
    }

    public @Nullable Double processCpuAvgPercent() {
      return processCpuAvgPercent;
    }

    public @Nullable Double processCpuMaxPercent() {
      return processCpuMaxPercent;
    }

    public @Nullable Double hostCpuAvgPercent() {
      return hostCpuAvgPercent;
    }

    public @Nullable Double hostCpuMaxPercent() {
      return hostCpuMaxPercent;
    }

    public @Nullable Long heapAvgBytes() {
      return heapAvgBytes;
    }

    public @Nullable Long heapMaxUsedBytes() {
      return heapMaxUsedBytes;
    }

    public long heapLimitBytes() {
      return heapLimitBytes;
    }

    public @Nullable Long heapAfterGcBytes() {
      return heapAfterGcBytes;
    }

    public @Nullable Long rssMaxBytes() {
      return rssMaxBytes;
    }

    public @Nullable Long rssLimitBytes() {
      return rssLimitBytes;
    }

    public long gcCount() {
      return gcCount;
    }

    public Duration gcTotal() {
      return gcTotal;
    }

    public @Nullable Duration gcMax() {
      return gcMax;
    }

    public @Nullable Instant gcMaxAt() {
      return gcMaxAt;
    }

    Map<String, Object> exportAsMap() {
      Map<String, Object> m = new LinkedHashMap<>();
      putIfNotNull(m, "cpu_proc_avg_pct", processCpuAvgPercent);
      putIfNotNull(m, "cpu_proc_max_pct", processCpuMaxPercent);
      putIfNotNull(m, "cpu_host_avg_pct", hostCpuAvgPercent);
      putIfNotNull(m, "cpu_host_max_pct", hostCpuMaxPercent);
      putIfNotNull(m, "heap_avg_bytes", heapAvgBytes);
      putIfNotNull(m, "heap_max_bytes", heapMaxUsedBytes);
      m.put("heap_limit_bytes", heapLimitBytes);
      putIfNotNull(m, "heap_after_gc_bytes", heapAfterGcBytes);
      putIfNotNull(m, "rss_max_bytes", rssMaxBytes);
      putIfNotNull(m, "rss_limit_bytes", rssLimitBytes);
      m.put("gc_count", gcCount);
      m.put("gc_total_us", micros(gcTotal));
      putIfNotNull(m, "gc_max_us", gcMax == null ? null : micros(gcMax));
      putIfNotNull(m, "gc_max_at", gcMaxAt == null ? null : gcMaxAt.toString());
      return m;
    }
  }
}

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
  private final List<String> breakdownReasons;
  private final List<PeriodicStatsSnapshot> subWindows;

  public PeriodicStatsSnapshot(
    Instant start,
    Duration duration,
    Map<ServiceType, ServiceStats> services,
    Net net,
    List<String> breakdownReasons,
    List<PeriodicStatsSnapshot> subWindows
  ) {
    this.start = requireNonNull(start);
    this.duration = requireNonNull(duration);
    this.services = Collections.unmodifiableMap(services.isEmpty() ? new EnumMap<>(ServiceType.class) : new EnumMap<>(services));
    this.net = requireNonNull(net);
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

  public List<String> breakdownReasons() {
    return breakdownReasons;
  }

  // Present whenever sub-windows are enabled, whether or not the breakdown was triggered.  Empty for a sub-window.
  public List<PeriodicStatsSnapshot> subWindows() {
    return subWindows;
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

    // errors: by error name (RFC name where one exists), unexpected errors only.  client: null if no ops.  server: null if none reported.
    public ServiceStats(long ops, Map<String, Long> errors, @Nullable Latency client, @Nullable Latency server, Connections connections) {
      this.ops = ops;
      this.errors = Collections.unmodifiableMap(new LinkedHashMap<>(errors));
      this.client = client;
      this.server = server;
      this.connections = requireNonNull(connections);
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

    Map<String, Object> exportAsMap() {
      Map<String, Object> m = new LinkedHashMap<>();
      m.put("ops", ops);
      m.put("errors", errors);
      putIfNotNull(m, "client_us", client == null ? null : client.exportAsMap());
      putIfNotNull(m, "server_us", server == null ? null : server.exportAsMap());
      m.put("connect", connections.exportConnectAsMap());
      m.put("disconnect", connections.exportDisconnectAsMap());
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
    private final Duration schedLagMax;

    // retries: by JVM RetryReason name, non-zero only.
    // schedLagMax: how far past their due time the SDK's own scheduled tasks ran, e.g. due to GC pauses or blocked threads.
    public Net(Map<String, Long> retries, Duration schedLagMax) {
      this.retries = Collections.unmodifiableMap(new LinkedHashMap<>(retries));
      this.schedLagMax = requireNonNull(schedLagMax);
    }

    public Map<String, Long> retries() {
      return retries;
    }

    public Duration schedLagMax() {
      return schedLagMax;
    }

    Map<String, Object> exportAsMap() {
      Map<String, Object> m = new LinkedHashMap<>();
      m.put("retries", retries);
      m.put("sched_lag_max_us", micros(schedLagMax));
      return m;
    }
  }

}

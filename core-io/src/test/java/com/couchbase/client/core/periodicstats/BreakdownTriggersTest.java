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

import com.couchbase.client.core.env.PeriodicStatsConfig;
import com.couchbase.client.core.periodicstats.PeriodicStatsSnapshot.Connections;
import com.couchbase.client.core.periodicstats.PeriodicStatsSnapshot.Net;
import com.couchbase.client.core.periodicstats.PeriodicStatsSnapshot.ServiceStats;
import com.couchbase.client.core.periodicstats.PeriodicStatsSnapshot.Sys;
import com.couchbase.client.core.service.ServiceType;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.time.Instant;
import java.util.EnumMap;
import java.util.LinkedHashMap;
import java.util.Map;

import static com.couchbase.client.core.util.CbCollections.listOf;
import static java.util.Collections.emptyList;
import static java.util.Collections.emptyMap;
import static org.junit.jupiter.api.Assertions.assertEquals;

class BreakdownTriggersTest {
  private static final PeriodicStatsConfig CONFIG = new PeriodicStatsConfig.Builder()
    .breakdownOnOperationErrors(1)
    .breakdownOnOperationTimeouts(3)
    .breakdownOnUnexpectedDisconnects(1)
    .breakdownOnSdkDelay(Duration.ofSeconds(1))
    .breakdownOnAvgProcessCpuPercent(90)
    .breakdownOnGcPause(Duration.ofMillis(500))
    .breakdownOnHeapAfterGcPercent(90)
    .build();

  @Test
  void allTriggersInOrder() {
    Map<String, Long> kvErrors = new LinkedHashMap<>();
    kvErrors.put("UnambiguousTimeout", 2L);
    kvErrors.put("AmbiguousTimeout", 2L);
    kvErrors.put("Couchbase", 3L);
    Map<String, Duration> reqMax = new LinkedHashMap<>();
    reqMax.put("sdk", Duration.ofMillis(1_200));
    reqMax.put("io_wait", Duration.ofMillis(1_500)); // the largest SDK delay phase is the one reported
    reqMax.put("net", Duration.ofSeconds(5)); // not an SDK delay phase
    reqMax.put("user", Duration.ofMillis(1_100));

    Map<ServiceType, ServiceStats> services = new EnumMap<>(ServiceType.class);
    services.put(ServiceType.KV, service(kvErrors, 1, reqMax));
    services.put(ServiceType.QUERY, service(singleError("ParsingFailure", 1), 0, emptyMap()));

    assertEquals(listOf(
      "kv op_errors=3≥1",
      "kv timeouts=4≥3",
      "kv disconnects=1≥1",
      "kv io_wait max=1.5s≥1s",
      "query op_errors=1≥1",
      "cpu avg=95%≥90%",
      "gc max=600ms≥500ms",
      "heap after_gc=95%≥90%"
    ), BreakdownTriggers.evaluate(CONFIG, snapshot(services, sys(95.0, 600, 950L))));
  }

  @Test
  void thresholdsMetAtEqual() {
    Map<String, Duration> reqMax = new LinkedHashMap<>();
    reqMax.put("user", Duration.ofSeconds(1));
    Map<ServiceType, ServiceStats> services = new EnumMap<>(ServiceType.class);
    services.put(ServiceType.KV, service(singleError("UnambiguousTimeout", 3), 0, reqMax));

    assertEquals(listOf(
      "kv timeouts=3≥3",
      "kv user max=1s≥1s",
      "cpu avg=90%≥90%",
      "gc max=500ms≥500ms",
      "heap after_gc=90%≥90%"
    ), BreakdownTriggers.evaluate(CONFIG, snapshot(services, sys(90.0, 500, 900L))));
  }

  @Test
  void justBelowThresholds() {
    Map<String, Duration> reqMax = new LinkedHashMap<>();
    reqMax.put("sdk", Duration.ofMillis(999));
    Map<ServiceType, ServiceStats> services = new EnumMap<>(ServiceType.class);
    services.put(ServiceType.KV, service(singleError("AmbiguousTimeout", 2), 0, reqMax));

    assertEquals(emptyList(), BreakdownTriggers.evaluate(CONFIG, snapshot(services, sys(89.9, 499, 899L))));
  }

  @Test
  void zeroDisables() {
    PeriodicStatsConfig config = new PeriodicStatsConfig.Builder()
      .breakdownOnOperationErrors(0)
      .breakdownOnOperationTimeouts(0)
      .breakdownOnUnexpectedDisconnects(0)
      .breakdownOnSdkDelay(Duration.ZERO)
      .breakdownOnAvgProcessCpuPercent(0)
      .breakdownOnGcPause(Duration.ZERO)
      .breakdownOnHeapAfterGcPercent(0)
      .build();
    Map<String, Duration> reqMax = new LinkedHashMap<>();
    reqMax.put("sdk", Duration.ofSeconds(10));
    Map<ServiceType, ServiceStats> services = new EnumMap<>(ServiceType.class);
    services.put(ServiceType.KV, service(singleError("UnambiguousTimeout", 100), 100, reqMax));

    assertEquals(emptyList(), BreakdownTriggers.evaluate(config, snapshot(services, sys(100.0, 10_000, 1_000L))));
  }

  @Test
  void missingSysValuesDoNotTrigger() {
    Sys noData = new Sys(null, null, null, null, null, null, 0, null, null, null, 0, Duration.ZERO, null, null);
    assertEquals(emptyList(), BreakdownTriggers.evaluate(CONFIG, snapshot(emptyMap(), noData)));

    // Heap after GC known, but no limit.
    Sys noLimit = new Sys(null, null, null, null, null, null, 0, 1_000L, null, null, 0, Duration.ZERO, null, null);
    assertEquals(emptyList(), BreakdownTriggers.evaluate(CONFIG, snapshot(emptyMap(), noLimit)));
  }

  private static Map<String, Long> singleError(String name, long count) {
    Map<String, Long> errors = new LinkedHashMap<>();
    errors.put(name, count);
    return errors;
  }

  private static ServiceStats service(Map<String, Long> errors, long unexpectedDisconnects, Map<String, @Nullable Duration> reqMax) {
    return new ServiceStats(100, errors, null, null, new Connections(0, emptyMap(), unexpectedDisconnects, 0, null), reqMax);
  }

  // Heap limit is 1000 bytes, so heapAfterGcBytes reads as tenths of a percent.
  private static Sys sys(double cpuAvgPercent, long gcMaxMillis, long heapAfterGcBytes) {
    return new Sys(cpuAvgPercent, null, null, null, null, null, 1_000, heapAfterGcBytes, null, null,
      1, Duration.ofMillis(gcMaxMillis), Duration.ofMillis(gcMaxMillis), null);
  }

  private static PeriodicStatsSnapshot snapshot(Map<ServiceType, ServiceStats> services, Sys sys) {
    return new PeriodicStatsSnapshot(Instant.EPOCH, Duration.ofMinutes(1), services,
      new Net(emptyMap(), 0, 0, 0, Duration.ZERO), sys, emptyList(), emptyList());
  }
}

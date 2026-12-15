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

import com.couchbase.client.core.deps.org.HdrHistogram.Histogram;
import com.couchbase.client.core.periodicstats.PeriodicStatsSnapshot.Sys;
import com.couchbase.client.core.periodicstats.Window.LatencyData;
import com.couchbase.client.core.periodicstats.Window.ReqPhase;
import com.couchbase.client.core.periodicstats.Window.ReqPhases;
import com.couchbase.client.core.periodicstats.Window.ServiceConns;
import com.couchbase.client.core.periodicstats.Window.ServiceOps;
import com.couchbase.client.core.periodicstats.Window.SysData;
import com.couchbase.client.core.service.ServiceType;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.time.Instant;
import java.util.Arrays;
import java.util.EnumSet;
import java.util.EnumMap;
import java.util.HashMap;
import java.util.Map;

import static java.util.Collections.emptyList;
import static java.util.Collections.emptyMap;
import static java.util.Collections.singletonMap;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class WindowMergeTest {
  private static final Instant T0 = Instant.ofEpochSecond(1_000_000);

  private static LatencyData latency(long maxMicros, Instant maxAt, long... values) {
    Histogram h = new Histogram(2);
    for (long v : values) {
      h.recordValue(v);
    }
    return new LatencyData(h, maxMicros, maxAt);
  }

  private static ServiceOps ops(long n, Map<String, Long> errors, LatencyData client) {
    return new ServiceOps(n, errors, client, null, null, null);
  }

  private static ServiceConns conns(long ok, long unexpected, long closed, long closedIdle, ConnectionFailure failure) {
    long[] f = new long[ConnectionFailure.all().length];
    if (failure != null) {
      f[failure.ordinal()] = 1;
    }
    return new ServiceConns(ok, f, unexpected, closed, closedIdle);
  }

  private static Window window(int index, Duration schedLag, long writeBuf, long inflight, long retryWait,
                               Map<ServiceType, ServiceOps> ops, Map<ServiceType, ServiceConns> conns,
                               Map<String, Long> retries, SysData sys) {
    return new Window(T0.plusSeconds(10L * index), T0.plusSeconds(10L * (index + 1)), schedLag, writeBuf, inflight,
      retryWait, ops, conns, retries, sys);
  }

  private static Window empty(int index) {
    return window(index, Duration.ZERO, 0, 0, 0, emptyMap(), emptyMap(), emptyMap(), SysData.NONE);
  }

  @Test
  void mergeOfZeroWindowsIsRejected() {
    assertThrows(IllegalArgumentException.class, () -> Window.merge(emptyList()));
  }

  @Test
  void startOfFirstAndEndOfLast() {
    Window m = Window.merge(Arrays.asList(empty(0), empty(1), empty(2)));
    assertEquals(T0, m.start);
    assertEquals(T0.plusSeconds(30), m.end);
  }

  @Test
  void netMaximaAreMaxedAndRetriesSummedByReason() {
    Map<String, Long> r1 = new HashMap<>();
    r1.put("ENDPOINT_NOT_WRITABLE", 2L);
    r1.put("KV_LOCKED", 1L);
    Window a = window(0, Duration.ofMillis(5), 100, 7, 1, emptyMap(), emptyMap(), r1, SysData.NONE);
    Window b = window(1, Duration.ofMillis(50), 20, 9, 0, emptyMap(), emptyMap(),
      singletonMap("ENDPOINT_NOT_WRITABLE", 3L), SysData.NONE);
    Window c = window(2, Duration.ofMillis(1), 0, 0, 4, emptyMap(), emptyMap(),
      singletonMap("KV_TEMPORARY_FAILURE", 1L), SysData.NONE);

    Window m = Window.merge(Arrays.asList(a, b, c));
    assertEquals(Duration.ofMillis(50), m.schedLag);
    assertEquals(100, m.writeBufMaxBytes);
    assertEquals(9, m.inflightMax);
    assertEquals(4, m.retryWaitMax);
    Map<String, Long> expected = new HashMap<>();
    expected.put("ENDPOINT_NOT_WRITABLE", 5L);
    expected.put("KV_LOCKED", 1L);
    expected.put("KV_TEMPORARY_FAILURE", 1L);
    assertEquals(expected, m.retries);
  }

  @Test
  void opsSummedAcrossWindowsIncludingServicesInOnlySome() {
    Map<ServiceType, ServiceOps> o1 = new EnumMap<>(ServiceType.class);
    o1.put(ServiceType.KV, ops(10, singletonMap("TimeoutException", 1L), latency(500, T0.plusSeconds(1), 100, 500)));
    Map<ServiceType, ServiceOps> o2 = new EnumMap<>(ServiceType.class);
    o2.put(ServiceType.QUERY, ops(3, emptyMap(), latency(9000, T0.plusSeconds(12), 9000)));
    Map<ServiceType, ServiceOps> o3 = new EnumMap<>(ServiceType.class);
    Map<String, Long> e3 = new HashMap<>();
    e3.put("TimeoutException", 2L);
    e3.put("DocumentNotFoundException", 4L);
    o3.put(ServiceType.KV, ops(5, e3, latency(200, T0.plusSeconds(21), 200)));

    Window m = Window.merge(Arrays.asList(
      window(0, Duration.ZERO, 0, 0, 0, o1, emptyMap(), emptyMap(), SysData.NONE),
      window(1, Duration.ZERO, 0, 0, 0, o2, emptyMap(), emptyMap(), SysData.NONE),
      window(2, Duration.ZERO, 0, 0, 0, o3, emptyMap(), emptyMap(), SysData.NONE)));

    assertEquals(2, m.ops.size());
    ServiceOps kv = m.ops.get(ServiceType.KV);
    assertEquals(15, kv.ops);
    Map<String, Long> expectedErrors = new HashMap<>();
    expectedErrors.put("TimeoutException", 3L);
    expectedErrors.put("DocumentNotFoundException", 4L);
    assertEquals(expectedErrors, kv.errors);
    assertEquals(3, kv.client.histogram.getTotalCount());
    assertEquals(500, kv.client.maxMicros);
    assertEquals(T0.plusSeconds(1), kv.client.maxAt);
    assertNull(kv.server);
    assertNull(kv.reqPhases);

    ServiceOps query = m.ops.get(ServiceType.QUERY);
    assertEquals(3, query.ops);
    assertEquals(9000, query.client.maxMicros);
    assertEquals(T0.plusSeconds(12), query.client.maxAt);
  }

  @Test
  void latencyMaxTimeIsFromTheWindowWithTheMaxAndTiesKeepTheEarliest() {
    LatencyData merged = LatencyData.merge(Arrays.asList(
      ops(1, emptyMap(), latency(300, T0.plusSeconds(1), 300)),
      ops(1, emptyMap(), latency(800, T0.plusSeconds(11), 800)),
      ops(1, emptyMap(), latency(800, T0.plusSeconds(21), 800)),
      ops(1, emptyMap(), null)
    ), o -> o.client);
    assertEquals(800, merged.maxMicros);
    assertEquals(T0.plusSeconds(11), merged.maxAt);
    assertEquals(3, merged.histogram.getTotalCount());
  }

  @Test
  void latencyMergeOfNoneIsNull() {
    assertNull(LatencyData.merge(Arrays.asList(ops(1, emptyMap(), null), ops(2, emptyMap(), null)), o -> o.client));
  }

  @Test
  void mergeDoesNotModifyInputs() {
    LatencyData a = latency(100, T0, 100);
    LatencyData b = latency(200, T0, 200);
    LatencyData.merge(Arrays.asList(ops(1, emptyMap(), a), ops(1, emptyMap(), b)), o -> o.client);
    assertEquals(1, a.histogram.getTotalCount());
    assertEquals(1, b.histogram.getTotalCount());
  }

  @Test
  void reqPhasesMaxedPerPhaseAndSrvReportedIfAny() {
    long[] p1 = new long[ReqPhase.VALUES.length];
    p1[ReqPhase.NET.ordinal()] = 50;
    p1[ReqPhase.SDK.ordinal()] = 7;
    long[] p2 = new long[ReqPhase.VALUES.length];
    p2[ReqPhase.NET.ordinal()] = 20;
    p2[ReqPhase.SRV.ordinal()] = 30;
    ReqPhases merged = ReqPhases.merge(Arrays.asList(
      new ServiceOps(1, emptyMap(), null, null, null, new ReqPhases(p1, false)),
      new ServiceOps(1, emptyMap(), null, null, null, null),
      new ServiceOps(1, emptyMap(), null, null, null, new ReqPhases(p2, true))));
    assertEquals(50, merged.maxNanos(ReqPhase.NET));
    assertEquals(7, merged.maxNanos(ReqPhase.SDK));
    assertEquals(30, merged.maxNanos(ReqPhase.SRV));
    assertTrue(merged.srvReported);
  }

  @Test
  void connsSummedIncludingServicesInOnlySome() {
    Window a = window(0, Duration.ZERO, 0, 0, 0, emptyMap(),
      singletonMap(ServiceType.KV, conns(1, 1, 0, 0, ConnectionFailure.ConnectTimeout)), emptyMap(), SysData.NONE);
    Window b = window(1, Duration.ZERO, 0, 0, 0, emptyMap(),
      singletonMap(ServiceType.QUERY, conns(2, 0, 3, 2, null)), emptyMap(), SysData.NONE);
    Window c = window(2, Duration.ZERO, 0, 0, 0, emptyMap(),
      singletonMap(ServiceType.KV, conns(4, 2, 1, 0, ConnectionFailure.ConnectTimeout)), emptyMap(), SysData.NONE);

    Window m = Window.merge(Arrays.asList(a, b, c));
    ServiceConns kv = m.conns.get(ServiceType.KV);
    assertEquals(5, kv.ok);
    assertEquals(3, kv.unexpected);
    assertEquals(1, kv.closed);
    assertEquals(2, kv.failures[ConnectionFailure.ConnectTimeout.ordinal()]);
    assertEquals(3, m.unexpectedDisconnects());
    ServiceConns query = m.conns.get(ServiceType.QUERY);
    assertEquals(2, query.ok);
    assertEquals(3, query.closed);
    assertEquals(2, query.closedIdle);
  }

  @Test
  void connsHasActivity() {
    assertFalse(ServiceConns.NONE.hasActivity());
    assertTrue(conns(0, 0, 0, 0, ConnectionFailure.Other).hasActivity());
    assertTrue(conns(0, 0, 0, 1, null).hasActivity());
  }

  private static SysData sys(long cpuNanos, long cpuCapacityNanos, double processCpuMax, long hostBusy, long hostTotal,
                             double hostCpuMax, long heapSum, long heapSamples, long heapMax, long rssMax,
                             long rssLimit, long gcCount, long gcMillis, long gcMaxMillis, long gcMaxAt,
                             long heapLimit, Long heapAfterGc) {
    return new SysData(cpuNanos, cpuCapacityNanos, processCpuMax, hostBusy, hostTotal, hostCpuMax, heapSum, heapSamples,
      heapMax, rssMax, rssLimit, gcCount, gcMillis, gcMaxMillis, gcMaxAt, heapLimit, heapAfterGc);
  }

  @Test
  void sysMergedWithoutAveragingPercentages() {
    // Window 1: 10% of capacity, window 2: 90% of 4x the capacity.  Averaging the percentages would give 50%.
    SysData a = sys(10, 100, 15.0, 1, 10, 20.0, 300, 3, 150, 1000, 5000, 1, 20, 20, 111, 4096, 64L);
    SysData b = sys(360, 400, 95.0, 9, 10, 40.0, 700, 1, 700, 2000, 6000, 2, 30, 25, 222, 8192, 128L);

    SysData m = SysData.merge(Arrays.asList(a, b));
    assertEquals(370, m.cpuNanos);
    assertEquals(500, m.cpuCapacityNanos);
    assertEquals(10, m.hostBusyTicks);
    assertEquals(20, m.hostTotalTicks);
    assertEquals(25, m.gcMaxMillis);
    assertEquals(222, m.gcMaxAtMillis);

    Sys s = m.toSys();
    assertEquals(74.0, s.processCpuAvgPercent(), 1e-9);
    assertEquals(95.0, s.processCpuMaxPercent());
    assertEquals(50.0, s.hostCpuAvgPercent(), 1e-9);
    assertEquals(40.0, s.hostCpuMaxPercent());
    assertEquals(250L, s.heapAvgBytes());
    assertEquals(700L, s.heapMaxUsedBytes());
    assertEquals(2000L, s.rssMaxBytes());
    assertEquals(3, s.gcCount());
    assertEquals(Duration.ofMillis(50), s.gcTotal());
    assertEquals(Duration.ofMillis(25), s.gcMax());
    assertEquals(Instant.ofEpochMilli(222), s.gcMaxAt());
    // Last readings, not deltas.
    assertEquals(6000L, s.rssLimitBytes());
    assertEquals(8192, s.heapLimitBytes());
    assertEquals(128L, s.heapAfterGcBytes());
  }

  @Test
  void sysGcMaxTieKeepsEarliest() {
    SysData a = sys(0, 0, -1, 0, 0, -1, 0, 0, -1, -1, -1, 1, 20, 20, 111, 0, null);
    SysData b = sys(0, 0, -1, 0, 0, -1, 0, 0, -1, -1, -1, 1, 20, 20, 222, 0, null);
    assertEquals(111, SysData.merge(Arrays.asList(a, b)).gcMaxAtMillis);
  }

  @Test
  void sysUnavailableInAnyWindowIsUnavailable() {
    SysData ok = sys(10, 100, 10.0, 1, 10, 10.0, 0, 0, -1, -1, -1, 0, 0, 0, -1, 0, null);
    SysData missing = sys(-1, 100, -1, -1, -1, -1, 0, 0, -1, -1, -1, 0, 0, 0, -1, 0, null);
    Sys s = SysData.merge(Arrays.asList(ok, missing, ok)).toSys();
    assertNull(s.processCpuAvgPercent());
    assertNull(s.hostCpuAvgPercent());
    assertEquals(10.0, s.processCpuMaxPercent());
    assertNull(s.heapAvgBytes());
    assertNull(s.heapMaxUsedBytes());
    assertNull(s.rssMaxBytes());
    assertNull(s.rssLimitBytes());
  }

  @Test
  void snapshotShowsServicesWithErrorsButNoOpsAndHidesInactive() {
    Map<ServiceType, ServiceOps> o = new EnumMap<>(ServiceType.class);
    o.put(ServiceType.KV, ops(0, singletonMap("TimeoutException", 1L), null));
    o.put(ServiceType.QUERY, ops(0, emptyMap(), null));
    Map<ServiceType, ServiceConns> c = new EnumMap<>(ServiceType.class);
    c.put(ServiceType.SEARCH, conns(1, 0, 0, 0, null));
    c.put(ServiceType.ANALYTICS, ServiceConns.NONE);
    PeriodicStatsSnapshot snap = window(0, Duration.ZERO, 0, 0, 0, o, c, emptyMap(), SysData.NONE)
      .toSnapshot(emptyList(), emptyList());

    assertEquals(EnumSet.of(ServiceType.KV, ServiceType.SEARCH), snap.services().keySet());
    assertEquals(1, snap.services().get(ServiceType.KV).errorCount());
    assertEquals(1, snap.services().get(ServiceType.SEARCH).connections().ok());
    assertNull(snap.services().get(ServiceType.KV).connections().closedIdle(), "KV has no idle closes");
    assertEquals(0L, snap.services().get(ServiceType.SEARCH).connections().closedIdle());
    assertEquals(Duration.ofSeconds(10), snap.duration());
  }

  @Test
  void snapshotPercentilesNeverExceedMax() {
    // 2 significant digits: 1001 lands in a bucket whose upper bound is above 1001.
    LatencyData d = latency(1001, T0, 1001);
    assertEquals(Duration.ofNanos(1001 * 1000), d.toLatency().p99());
    assertEquals(Duration.ofNanos(1001 * 1000), d.toLatency().p50());
  }
}

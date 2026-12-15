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

import com.couchbase.client.core.periodicstats.PeriodicStatsSnapshot.Connections;
import com.couchbase.client.core.periodicstats.PeriodicStatsSnapshot.Latency;
import com.couchbase.client.core.periodicstats.PeriodicStatsSnapshot.Net;
import com.couchbase.client.core.periodicstats.PeriodicStatsSnapshot.ServiceStats;
import com.couchbase.client.core.periodicstats.PeriodicStatsSnapshot.Sys;
import com.couchbase.client.core.service.ServiceType;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.Collections;
import java.util.EnumMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static com.couchbase.client.core.util.CbCollections.listOf;
import static java.util.Collections.emptyList;
import static java.util.Collections.emptyMap;
import static org.junit.jupiter.api.Assertions.assertEquals;

class PeriodicStatsFormatterTest {
  private static final Instant START = Instant.parse("2026-12-08T10:00:00Z");
  private static final long MB = 1024 * 1024;

  private static final Net NET = new Net(emptyMap(), 3, 1, 2048, Duration.ofMillis(2));
  private static final String NET_LINE = "net   inflight max=3(retry_wait=1) · write_buf max=2KB · sched_lag max=2ms";

  private static final Sys SYS = new Sys(10.4, 55.0, null, null, 100 * MB, 200 * MB, 1024 * MB, 50 * MB, null, null,
    0, Duration.ZERO, null, null);
  private static final String SYS_LINE =
    "sys   cpu proc avg=10% max=55% host avg=- max=- · heap avg=100MB max=200MB/1GB after_gc=50MB · gc n=0 total=0ms max=-";

  @Test
  void numberFormatting() {
    assertEquals("999", PeriodicStatsFormatter.count(999));
    assertEquals("1k", PeriodicStatsFormatter.count(1_000));
    assertEquals("1.5k", PeriodicStatsFormatter.count(1_500));
    assertEquals("12k", PeriodicStatsFormatter.count(12_345));
    assertEquals("2M", PeriodicStatsFormatter.count(2_000_000));

    assertEquals("0", PeriodicStatsFormatter.ms(Duration.ZERO));
    assertEquals("0.05", PeriodicStatsFormatter.ms(us(50)));
    assertEquals("1.3", PeriodicStatsFormatter.ms(us(1_250)));
    assertEquals("100", PeriodicStatsFormatter.ms(Duration.ofMillis(100)));

    assertEquals("999ms", PeriodicStatsFormatter.duration(Duration.ofMillis(999)));
    assertEquals("1.5s", PeriodicStatsFormatter.duration(Duration.ofMillis(1_500)));

    assertEquals("1023B", PeriodicStatsFormatter.bytes(1023));
    assertEquals("1.5KB", PeriodicStatsFormatter.bytes(1536));
    assertEquals("10MB", PeriodicStatsFormatter.bytes(10 * MB));

    assertEquals("-", PeriodicStatsFormatter.percent(null));
    assertEquals("13%", PeriodicStatsFormatter.percent(12.6));
  }

  @Test
  void quietIntervalShowsOnlyNetAndSys() {
    PeriodicStatsSnapshot s = snapshot(emptyMap(), emptyList(), emptyList());

    assertEquals(listOf(NET_LINE, SYS_LINE), format(s));
  }

  @Test
  void serviceLines() {
    Map<ServiceType, ServiceStats> services = new EnumMap<>(ServiceType.class);
    services.put(ServiceType.KV, kv());
    // Activity from a closed connection only, so shown.
    services.put(ServiceType.QUERY, new ServiceStats(0, emptyMap(), null, null,
      new Connections(0, emptyMap(), 0, 1, 1L), emptyMap()));
    // No activity, so hidden.
    services.put(ServiceType.ANALYTICS, new ServiceStats(0, emptyMap(), null, null,
      new Connections(0, emptyMap(), 0, 0, 0L), emptyMap()));

    PeriodicStatsSnapshot s = snapshot(services, emptyList(), emptyList());

    assertEquals(listOf(
      KV_LINE,
      "query n=0 err=0 ms p50=- p99=- max=- · connect ok=0 fail=0 · disconnect unexpected=0 closed=1(idle=1)",
      NET_LINE,
      SYS_LINE
    ), format(s));
  }

  @Test
  void issuesGoOnFirstLine() {
    PeriodicStatsSnapshot s = snapshot(Collections.singletonMap(ServiceType.KV, kv()),
      listOf("kv timeouts=2≥1", "gc max=1.9s≥500ms"), emptyList());

    assertEquals(listOf(
      KV_LINE + " · issue detected: kv timeouts=2≥1, gc max=1.9s≥500ms",
      NET_LINE,
      SYS_LINE
    ), format(s));
  }

  @Test
  void issuesGoOnNetLineIfNoServices() {
    PeriodicStatsSnapshot s = snapshot(emptyMap(), listOf("gc max=1.9s≥500ms"), emptyList());

    assertEquals(listOf(NET_LINE + " · issue detected: gc max=1.9s≥500ms", SYS_LINE), format(s));
  }

  @Test
  void subWindowsHiddenWithoutIssues() {
    PeriodicStatsSnapshot sub = new PeriodicStatsSnapshot(START, Duration.ofSeconds(30),
      Collections.singletonMap(ServiceType.KV, kv()), NET, SYS, emptyList(), emptyList());
    PeriodicStatsSnapshot s = snapshot(Collections.singletonMap(ServiceType.KV, kv()), emptyList(), listOf(sub));

    assertEquals(listOf(KV_LINE, NET_LINE, SYS_LINE), format(s));
  }

  @Test
  void breakdown() {
    Map<String, Duration> reqMax = new LinkedHashMap<>();
    reqMax.put("sdk", us(400));
    reqMax.put("srv", null);
    ServiceStats kvWithReq = new ServiceStats(1, emptyMap(), new Latency(ms(2), ms(2), ms(2), null), null,
      new Connections(0, emptyMap(), 0, 0, null), reqMax);

    PeriodicStatsSnapshot sub1 = new PeriodicStatsSnapshot(START, Duration.ofSeconds(30),
      Collections.singletonMap(ServiceType.KV, kvWithReq), NET, SYS, emptyList(), emptyList());
    // No KV activity in this sub-window.
    PeriodicStatsSnapshot sub2 = new PeriodicStatsSnapshot(START.plusSeconds(30), Duration.ofSeconds(30),
      emptyMap(), NET, SYS, emptyList(), emptyList());
    PeriodicStatsSnapshot s = snapshot(Collections.singletonMap(ServiceType.KV, kvWithReq),
      listOf("kv req_errors=2≥1"), listOf(sub1, sub2));

    String kvSub1 = "kv    n=1 err=0 srv/app ms p50=-/2 p99=-/2 max=-/2 · connect ok=0 fail=0 · disconnect unexpected=0 closed=0";
    String kvSub2 = "kv    n=0 err=0 srv/app ms p50=-/- p99=-/- max=-/- · connect ok=0 fail=0 · disconnect unexpected=0 closed=0";
    // Sub-windows drop the heap limit.
    String sysSub = "sys   cpu proc avg=10% max=55% host avg=- max=- · heap avg=100MB max=200MB after_gc=50MB · gc n=0 total=0ms max=-";

    assertEquals(listOf(
      kvSub1 + " · issue detected: kv req_errors=2≥1",
      "      req max ms sdk=0.4 srv=-",
      " └ 10:00:00 " + kvSub1,
      " └ 10:00:00 kv    req max ms sdk=0.4 srv=-",
      " └ 10:00:30 " + kvSub2,
      NET_LINE,
      " └ 10:00:00 " + NET_LINE,
      " └ 10:00:30 " + NET_LINE,
      SYS_LINE,
      " └ 10:00:00 " + sysSub,
      " └ 10:00:30 " + sysSub
    ), format(s));
  }

  @Test
  void subWindowTimesDropSecondsOnMinuteBoundaries() {
    PeriodicStatsSnapshot sub = new PeriodicStatsSnapshot(START, Duration.ofMinutes(1),
      emptyMap(), NET, SYS, emptyList(), emptyList());
    PeriodicStatsSnapshot s = snapshot(emptyMap(), listOf("gc max=1.9s≥500ms"), listOf(sub));

    assertEquals(" └ 10:00 " + NET_LINE, format(s).get(1));
  }

  private static final String KV_LINE = "kv    n=1.5k err=3(UnambiguousTimeout=2 RequestCanceled=1)"
    + " srv/app ms p50=0.3/1.2 p99=2/8 max=40/250@10:00:42"
    + " · connect ok=2 fail=1(ConnectTimeout=1) · disconnect unexpected=1 closed=0";

  private static ServiceStats kv() {
    Map<String, Long> errors = new LinkedHashMap<>();
    errors.put("UnambiguousTimeout", 2L);
    errors.put("RequestCanceled", 1L);
    Map<String, Long> connectFailures = new LinkedHashMap<>();
    connectFailures.put("ConnectTimeout", 1L);
    connectFailures.put("Other", 0L); // zero categories are skipped
    return new ServiceStats(
      1_500,
      errors,
      new Latency(us(1_200), ms(8), ms(250), START.plusSeconds(42)),
      new Latency(us(300), ms(2), ms(40), null),
      new Connections(2, connectFailures, 1, 0, null),
      emptyMap()
    );
  }

  private static PeriodicStatsSnapshot snapshot(
    Map<ServiceType, ServiceStats> services,
    List<String> breakdownReasons,
    List<PeriodicStatsSnapshot> subWindows
  ) {
    return new PeriodicStatsSnapshot(START, Duration.ofMinutes(1), services, NET, SYS, breakdownReasons, subWindows);
  }

  private static List<String> format(PeriodicStatsSnapshot s) {
    return PeriodicStatsFormatter.format(s, ZoneOffset.UTC);
  }

  private static Duration ms(long millis) {
    return Duration.ofMillis(millis);
  }

  private static Duration us(long micros) {
    return Duration.ofNanos(micros * 1_000);
  }
}

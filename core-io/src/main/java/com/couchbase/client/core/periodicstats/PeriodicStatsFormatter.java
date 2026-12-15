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
import com.couchbase.client.core.periodicstats.PeriodicStatsSnapshot.Connections;
import com.couchbase.client.core.periodicstats.PeriodicStatsSnapshot.Latency;
import com.couchbase.client.core.periodicstats.PeriodicStatsSnapshot.Net;
import com.couchbase.client.core.periodicstats.PeriodicStatsSnapshot.ServiceStats;
import com.couchbase.client.core.periodicstats.PeriodicStatsSnapshot.Sys;
import org.jspecify.annotations.Nullable;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.function.BiConsumer;
import java.util.function.Function;

@Stability.Internal
public final class PeriodicStatsFormatter {
  static final String SEP = " \u00B7 "; // middle dot
  static final String SUB_WINDOW_PREFIX = " \u2514 "; // box drawing up-and-right
  private static final int LABEL_WIDTH = 6;

  private static final DateTimeFormatter HH_MM = DateTimeFormatter.ofPattern("HH:mm");
  private static final DateTimeFormatter HH_MM_SS = DateTimeFormatter.ofPattern("HH:mm:ss");

  private PeriodicStatsFormatter() {
  }

  public static List<String> format(PeriodicStatsSnapshot s) {
    return format(s, ZoneId.systemDefault());
  }

  public static List<String> format(PeriodicStatsSnapshot s, ZoneId zone) {
    boolean breakdown = s.breakdownTriggered() && !s.subWindows().isEmpty();
    List<ServiceType> services = servicesToShow(s);
    String issues = s.breakdownTriggered() ? SEP + "issue detected: " + String.join(", ", s.breakdownReasons()) : "";
    List<String> lines = new ArrayList<>();
    // Sampled maxima are only the largest of the sample, so are labelled as such.
    String max = s.sampleEvery() > 1 ? "samp_max" : "max";
    if (s.sampleEvery() > 1) {
      issues = " sample=1/" + s.sampleEvery() + issues;
    }

    for (ServiceType type : services) {
      boolean kv = type == ServiceType.KV;
      String summary = service(type.id(), s.services().get(type), kv, true, zone, max);
      if (lines.isEmpty()) {
        summary += issues;
      }
      // In a breakdown, each service line is followed by a `req` line.
      addWithSubWindows(lines, summary, req(pad(""), s.services().get(type), max), breakdown, s, zone,
        (sub, sb) -> sb.append(service(type.id(), subService(sub, type), kv, false, zone, max)),
        sub -> req(pad(type.id()), subService(sub, type), max));
    }

    String net = net(s.net());
    if (lines.isEmpty()) {
      net += issues;
    }
    addWithSubWindows(lines, net, null, breakdown, s, zone, (sub, sb) -> sb.append(net(sub.net())), null);
    addWithSubWindows(lines, sys(s.sys(), true, zone), null, breakdown, s, zone, (sub, sb) -> sb.append(sys(sub.sys(), false, zone)), null);

    return lines;
  }

  private static List<ServiceType> servicesToShow(PeriodicStatsSnapshot s) {
    List<ServiceType> result = new ArrayList<>();
    s.services().forEach((type, svc) -> {
      if (svc.hasActivity()) {
        result.add(type);
      }
    });
    return result;
  }

  // A service active in the interval may have had no activity in a given sub-window.
  private static ServiceStats subService(PeriodicStatsSnapshot sub, ServiceType type) {
    ServiceStats svc = sub.services().get(type);
    if (svc != null) {
      return svc;
    }
    return new ServiceStats(0, Collections.emptyMap(), null, null,
      new Connections(0, Collections.emptyMap(), 0, 0, type == ServiceType.KV ? null : 0L), Collections.emptyMap());
  }

  private static void addWithSubWindows(
    List<String> lines,
    String summary,
    // Extra lines, shown only in a breakdown, after the summary and after each sub-window line.  Null to skip.
    @Nullable String summaryExtra,
    boolean breakdown,
    PeriodicStatsSnapshot s,
    ZoneId zone,
    BiConsumer<PeriodicStatsSnapshot, StringBuilder> subFormatter,
    @Nullable Function<PeriodicStatsSnapshot, @Nullable String> subExtra
  ) {
    lines.add(summary);
    if (!breakdown) {
      return;
    }
    if (summaryExtra != null) {
      lines.add(summaryExtra);
    }
    boolean showSeconds = s.subWindows().stream()
      .anyMatch(sub -> sub.start().getEpochSecond() % 60 != 0 || sub.duration().getSeconds() % 60 != 0);
    DateTimeFormatter timeFormat = (showSeconds ? HH_MM_SS : HH_MM).withZone(zone);

    for (PeriodicStatsSnapshot sub : s.subWindows()) {
      StringBuilder sb = new StringBuilder(SUB_WINDOW_PREFIX).append(timeFormat.format(sub.start())).append(' ');
      subFormatter.accept(sub, sb);
      lines.add(sb.toString());
      String extra = subExtra == null ? null : subExtra.apply(sub);
      if (extra != null) {
        lines.add(SUB_WINDOW_PREFIX + timeFormat.format(sub.start()) + ' ' + extra);
      }
    }
  }

  // E.g. `req max ms sdk=0.4 conn=0 io_wait=15000 ... srv=- retry=0 user=2000`.  Null if there's no data.
  private static @Nullable String req(String prefix, @Nullable ServiceStats svc, String maxLabel) {
    if (svc == null || svc.reqMax().isEmpty()) {
      return null;
    }
    StringBuilder sb = new StringBuilder(prefix).append("req ").append(maxLabel).append(" ms");
    svc.reqMax().forEach((phase, max) -> sb.append(' ').append(phase).append('=').append(max == null ? "-" : ms(max)));
    return sb.toString();
  }

  private static String service(String label, ServiceStats svc, boolean showServer, boolean detailed, ZoneId zone,
                                String max) {
    StringBuilder sb = new StringBuilder(pad(label));
    sb.append("n=").append(count(svc.ops()));
    sb.append(" err=").append(withBreakdown(svc.errorCount(), svc.errors()));

    Latency c = svc.client();
    if (showServer) {
      Latency s = svc.server();
      sb.append(" srv/app ms");
      sb.append(" p50=").append(s == null ? "-" : ms(s.p50())).append('/').append(c == null ? "-" : ms(c.p50()));
      sb.append(" p99=").append(s == null ? "-" : ms(s.p99())).append('/').append(c == null ? "-" : ms(c.p99()));
      sb.append(' ').append(max).append('=').append(s == null ? "-" : ms(s.max()))
        .append('/').append(c == null ? "-" : ms(c.max()));
    } else {
      sb.append(" ms");
      sb.append(" p50=").append(c == null ? "-" : ms(c.p50()));
      sb.append(" p99=").append(c == null ? "-" : ms(c.p99()));
      sb.append(' ').append(max).append('=').append(c == null ? "-" : ms(c.max()));
    }
    if (detailed && c != null) {
      sb.append(at(c.maxAt(), zone));
    }

    Connections conn = svc.connections();
    sb.append(SEP).append("connect");
    sb.append(" ok=").append(count(conn.ok()));
    sb.append(" fail=").append(withBreakdown(conn.failureCount(), conn.failures()));
    sb.append(SEP).append("disconnect");
    sb.append(" unexpected=").append(count(conn.unexpected()));
    sb.append(" closed=").append(count(conn.closed()));
    if (conn.closedIdle() != null) {
      sb.append("(idle=").append(count(conn.closedIdle())).append(')');
    }
    return sb.toString();
  }

  private static String net(Net net) {
    StringBuilder sb = new StringBuilder(pad("net"));
    if (!net.retries().isEmpty()) {
      sb.append("retry");
      net.retries().forEach((reason, n) -> sb.append(' ').append(reason).append('=').append(count(n)));
      sb.append(SEP);
    }
    sb.append("inflight max=").append(count(net.inflightMax()))
      .append("(retry_wait=").append(count(net.retryWaitMax())).append(')');
    sb.append(SEP).append("write_buf max=").append(bytes(net.writeBufMaxBytes()));
    sb.append(SEP).append("sched_lag max=").append(duration(net.schedLagMax()));
    return sb.toString();
  }

  private static String sys(Sys sys, boolean detailed, ZoneId zone) {
    StringBuilder sb = new StringBuilder(pad("sys"));
    sb.append("cpu proc avg=").append(percent(sys.processCpuAvgPercent()))
      .append(" max=").append(percent(sys.processCpuMaxPercent()))
      .append(" host avg=").append(percent(sys.hostCpuAvgPercent()))
      .append(" max=").append(percent(sys.hostCpuMaxPercent()));

    sb.append(SEP).append("heap avg=").append(bytesOrDash(sys.heapAvgBytes()))
      .append(" max=").append(bytesOrDash(sys.heapMaxUsedBytes()));
    if (detailed) {
      sb.append('/').append(bytes(sys.heapLimitBytes()));
    }
    sb.append(" after_gc=").append(bytesOrDash(sys.heapAfterGcBytes()));

    if (sys.rssMaxBytes() != null) {
      sb.append(SEP).append("rss max=").append(bytes(sys.rssMaxBytes()));
      if (detailed && sys.rssLimitBytes() != null) {
        sb.append('/').append(bytes(sys.rssLimitBytes()));
      }
    }

    sb.append(SEP).append("gc n=").append(count(sys.gcCount()))
      .append(" total=").append(duration(sys.gcTotal()))
      .append(" max=").append(durationOrDash(sys.gcMax()));
    if (detailed && sys.gcCount() > 0) {
      sb.append(at(sys.gcMaxAt(), zone));
    }
    return sb.toString();
  }

  // Fixed width, so fields line up across lines and intervals.  Longer service names overflow rather than truncate.
  private static String pad(String label) {
    StringBuilder sb = new StringBuilder(label);
    while (sb.length() < LABEL_WIDTH) {
      sb.append(' ');
    }
    if (sb.charAt(sb.length() - 1) != ' ') {
      sb.append(' ');
    }
    return sb.toString();
  }

  private static String withBreakdown(long total, Map<String, Long> byCategory) {
    StringBuilder sb = new StringBuilder(count(total));
    if (total > 0 && !byCategory.isEmpty()) {
      sb.append('(');
      boolean first = true;
      for (Map.Entry<String, Long> e : byCategory.entrySet()) {
        if (e.getValue() == 0) {
          continue;
        }
        if (!first) {
          sb.append(' ');
        }
        sb.append(e.getKey()).append('=').append(count(e.getValue()));
        first = false;
      }
      sb.append(')');
    }
    return sb.toString();
  }

  private static String at(@Nullable Instant instant, ZoneId zone) {
    return instant == null ? "" : "@" + HH_MM_SS.withZone(zone).format(instant);
  }

  static String count(long n) {
    if (n < 1_000) {
      return Long.toString(n);
    }
    if (n < 1_000_000) {
      return decimal(n / 1e3) + "k";
    }
    if (n < 1_000_000_000) {
      return decimal(n / 1e6) + "M";
    }
    return decimal(n / 1e9) + "G";
  }

  static String ms(Duration d) {
    return decimal(d.toNanos() / 1e6);
  }

  static String duration(Duration d) {
    double ms = d.toNanos() / 1e6;
    if (ms < 1000) {
      return decimal(ms) + "ms";
    }
    return decimal(ms / 1000) + "s";
  }

  static String bytesOrDash(@Nullable Long b) {
    return b == null ? "-" : bytes(b);
  }

  static String durationOrDash(@Nullable Duration d) {
    return d == null ? "-" : duration(d);
  }

  static String bytes(long b) {
    if (b < 1024) {
      return b + "B";
    }
    if (b < 1024L * 1024) {
      return decimal(b / 1024.0) + "KB";
    }
    if (b < 1024L * 1024 * 1024) {
      return decimal(b / (1024.0 * 1024)) + "MB";
    }
    return decimal(b / (1024.0 * 1024 * 1024)) + "GB";
  }

  static String percent(@Nullable Double p) {
    return p == null ? "-" : Math.round(p) + "%";
  }

  static String decimal(double v) {
    int scale = v < 0.1 ? 2 : v < 10 ? 1 : 0;
    BigDecimal bd = BigDecimal.valueOf(v).setScale(scale, RoundingMode.HALF_UP).stripTrailingZeros();
    return bd.scale() < 0 ? bd.setScale(0).toPlainString() : bd.toPlainString();
  }
}

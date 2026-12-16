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
import com.couchbase.client.core.periodicstats.PeriodicStatsSnapshot.Net;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.time.Duration;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.List;
import java.util.function.BiConsumer;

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
    String issues = s.breakdownTriggered() ? SEP + "issue detected: " + String.join(", ", s.breakdownReasons()) : "";
    List<String> lines = new ArrayList<>();
    addWithSubWindows(lines, net(s.net()) + issues, breakdown, s, zone, (sub, sb) -> sb.append(net(sub.net())));
    return lines;
  }

  private static void addWithSubWindows(
    List<String> lines,
    String summary,
    boolean breakdown,
    PeriodicStatsSnapshot s,
    ZoneId zone,
    BiConsumer<PeriodicStatsSnapshot, StringBuilder> subFormatter
  ) {
    lines.add(summary);
    if (!breakdown) {
      return;
    }
    boolean showSeconds = s.subWindows().stream()
      .anyMatch(sub -> sub.start().getEpochSecond() % 60 != 0 || sub.duration().getSeconds() % 60 != 0);
    DateTimeFormatter timeFormat = (showSeconds ? HH_MM_SS : HH_MM).withZone(zone);

    for (PeriodicStatsSnapshot sub : s.subWindows()) {
      StringBuilder sb = new StringBuilder(SUB_WINDOW_PREFIX).append(timeFormat.format(sub.start())).append(' ');
      subFormatter.accept(sub, sb);
      lines.add(sb.toString());
    }
  }

  private static String net(Net net) {
    StringBuilder sb = new StringBuilder(pad("net"));
    sb.append("sched_lag max=").append(duration(net.schedLagMax()));
    return sb.toString();
  }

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

  static String duration(Duration d) {
    double ms = d.toNanos() / 1e6;
    if (ms < 1000) {
      return decimal(ms) + "ms";
    }
    return decimal(ms / 1000) + "s";
  }

  static String decimal(double v) {
    int scale = v < 0.1 ? 2 : v < 10 ? 1 : 0;
    BigDecimal bd = BigDecimal.valueOf(v).setScale(scale, RoundingMode.HALF_UP).stripTrailingZeros();
    return bd.scale() < 0 ? bd.setScale(0).toPlainString() : bd.toPlainString();
  }
}

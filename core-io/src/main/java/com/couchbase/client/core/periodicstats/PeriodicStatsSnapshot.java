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

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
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
  private final Net net;
  private final List<String> breakdownReasons;
  private final List<PeriodicStatsSnapshot> subWindows;

  public PeriodicStatsSnapshot(
    Instant start,
    Duration duration,
    Net net,
    List<String> breakdownReasons,
    List<PeriodicStatsSnapshot> subWindows
  ) {
    this.start = requireNonNull(start);
    this.duration = requireNonNull(duration);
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

  private static long micros(Duration d) {
    return d.toNanos() / 1_000;
  }

  public static final class Net {
    private final Duration schedLagMax;

    // schedLagMax: how far past their due time the SDK's own scheduled tasks ran, e.g. due to GC pauses or blocked threads.
    public Net(Duration schedLagMax) {
      this.schedLagMax = requireNonNull(schedLagMax);
    }

    public Duration schedLagMax() {
      return schedLagMax;
    }

    Map<String, Object> exportAsMap() {
      Map<String, Object> m = new LinkedHashMap<>();
      m.put("sched_lag_max_us", micros(schedLagMax));
      return m;
    }
  }

}

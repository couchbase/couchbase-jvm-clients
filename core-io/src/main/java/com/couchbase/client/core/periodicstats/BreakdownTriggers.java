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
import com.couchbase.client.core.env.PeriodicStatsConfig;
import com.couchbase.client.core.error.AmbiguousTimeoutException;
import com.couchbase.client.core.error.UnambiguousTimeoutException;
import com.couchbase.client.core.periodicstats.PeriodicStatsSnapshot.ServiceStats;
import com.couchbase.client.core.periodicstats.PeriodicStatsSnapshot.Sys;
import com.couchbase.client.core.periodicstats.Window.ReqPhase;
import org.jspecify.annotations.Nullable;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

import static com.couchbase.client.core.periodicstats.PeriodicStatsFormatter.duration;
import static com.couchbase.client.core.periodicstats.PeriodicStatsFormatter.percent;

// Decides whether an interval gets a breakdown, and why.  Evaluated once per interval, over the whole interval.
// A threshold is met when the value is >= it.  A null threshold disables that trigger.
// Reasons are formatted as in the RFC, e.g. `kv op_errors=2≥1, kv disconnects=1≥1, gc max=1.9s≥500ms`.
@Stability.Internal
final class BreakdownTriggers {
  private static final List<String> TIMEOUTS = Arrays.asList(
    ErrorNames.name(UnambiguousTimeoutException.class),
    ErrorNames.name(AmbiguousTimeoutException.class)
  );
  // The phases that point to the SDK being slow, starved or blocked.
  private static final List<ReqPhase> SDK_DELAY_PHASES = Arrays.asList(ReqPhase.SDK, ReqPhase.IO_WAIT, ReqPhase.USER);

  private BreakdownTriggers() {
  }

  static List<String> evaluate(PeriodicStatsConfig config, PeriodicStatsSnapshot s) {
    List<String> reasons = new ArrayList<>();

    s.services().forEach((type, svc) -> {
      String id = type.id();
      long timeouts = timeouts(svc);
      count(reasons, id + " op_errors", svc.errorCount() - timeouts, config.breakdownOnOperationErrors());
      count(reasons, id + " timeouts", timeouts, config.breakdownOnOperationTimeouts());
      count(reasons, id + " disconnects", svc.connections().unexpected(), config.breakdownOnUnexpectedDisconnects());
      sdkDelay(reasons, id, svc, config.breakdownOnSdkDelay());
    });

    Sys sys = s.sys();
    Integer cpuThreshold = config.breakdownOnAvgProcessCpuPercent();
    Double cpu = sys.processCpuAvgPercent();
    if (cpuThreshold != null && cpu != null && cpu >= cpuThreshold) {
      reasons.add("cpu avg=" + percent(cpu) + "≥" + cpuThreshold + "%");
    }

    Duration gcThreshold = config.breakdownOnGcPause();
    Duration gcMax = sys.gcMax();
    if (gcThreshold != null && gcMax != null && gcMax.compareTo(gcThreshold) >= 0) {
      reasons.add("gc max=" + duration(gcMax) + "≥" + duration(gcThreshold));
    }

    Integer heapThreshold = config.breakdownOnHeapAfterGcPercent();
    Long heapAfterGc = sys.heapAfterGcBytes();
    if (heapThreshold != null && heapAfterGc != null && sys.heapLimitBytes() > 0) {
      double heapPercent = 100.0 * heapAfterGc / sys.heapLimitBytes();
      if (heapPercent >= heapThreshold) {
        reasons.add("heap after_gc=" + percent(heapPercent) + "≥" + heapThreshold + "%");
      }
    }

    return reasons;
  }

  private static long timeouts(ServiceStats svc) {
    long n = 0;
    for (String name : TIMEOUTS) {
      Long count = svc.errors().get(name);
      n += count == null ? 0 : count;
    }
    return n;
  }

  private static void count(List<String> reasons, String label, long value, @Nullable Integer threshold) {
    if (threshold != null && value >= threshold) {
      reasons.add(label + "=" + value + "≥" + threshold);
    }
  }

  // Reports the largest of the SDK delay phases, if it meets the threshold.
  private static void sdkDelay(List<String> reasons, String id, ServiceStats svc, @Nullable Duration threshold) {
    if (threshold == null) {
      return;
    }
    String worstPhase = null;
    Duration worst = Duration.ZERO;
    for (ReqPhase phase : SDK_DELAY_PHASES) {
      Duration max = svc.reqMax().get(phase.label);
      if (max != null && max.compareTo(worst) > 0) {
        worstPhase = phase.label;
        worst = max;
      }
    }
    if (worstPhase != null && worst.compareTo(threshold) >= 0) {
      reasons.add(id + " " + worstPhase + " max=" + duration(worst) + "≥" + duration(threshold));
    }
  }
}

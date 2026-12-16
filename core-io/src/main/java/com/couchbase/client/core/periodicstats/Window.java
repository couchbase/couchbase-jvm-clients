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

import java.time.Duration;
import java.time.Instant;
import java.util.List;

import static java.util.Objects.requireNonNull;

// Raw data harvested for one sub-window.  An interval is the merge of its sub-windows.
// Only touched by the collector, under its lock.  Immutable once built: merge() and toSnapshot() don't modify it.
@Stability.Internal
final class Window {
  final Instant start;
  final Instant end;
  // How late the collector's own tick ran, for the tick that ended this window.
  final Duration schedLag;

  Window(Instant start, Instant end, Duration schedLag) {
    this.start = requireNonNull(start);
    this.end = requireNonNull(end);
    this.schedLag = requireNonNull(schedLag);
  }

  static Window merge(List<Window> windows) {
    if (windows.isEmpty()) {
      throw new IllegalArgumentException("Cannot merge zero windows");
    }
    Duration maxSchedLag = Duration.ZERO;
    for (Window w : windows) {
      if (w.schedLag.compareTo(maxSchedLag) > 0) {
        maxSchedLag = w.schedLag;
      }
    }

    return new Window(windows.get(0).start, windows.get(windows.size() - 1).end, maxSchedLag);
  }

  PeriodicStatsSnapshot toSnapshot(List<String> breakdownReasons, List<PeriodicStatsSnapshot> subWindows) {
    return new PeriodicStatsSnapshot(
      start,
      Duration.between(start, end),
      new Net(schedLag),
      breakdownReasons,
      subWindows
    );
  }
}

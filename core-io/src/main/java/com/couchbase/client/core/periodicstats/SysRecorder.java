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

// Process-wide (JVM and OS) readings for the `sys` line.  One per collector, so one per Core.
//
// Keeps its own previous readings and reports deltas, rather than using JDK APIs that measure "since the last call"
// (e.g. getProcessCpuLoad()), as that state is shared JVM-wide: other Cores, or metrics libraries, would skew it.
//
// Only touched by the collector, under its lock, except GcRecorder's listener.
@Stability.Internal
final class SysRecorder {
  private final CpuRecorder cpu = new CpuRecorder();
  private final HeapRecorder heap = new HeapRecorder();
  private final RssRecorder rss = new RssRecorder();
  private final GcRecorder gc = new GcRecorder();

  // Called by the 1s sampler, and at the start of each harvest, so the end of a window is covered.
  void sample() {
    cpu.sample();
    heap.sample();
    rss.sample();
  }

  // Called once, when the collector stops.
  void close() {
    gc.close();
  }

  Window.SysData harvest() {
    sample();
    cpu.harvest();
    heap.harvest();
    rss.harvest();
    gc.harvest();
    return new Window.SysData(
      cpu.cpuNanos,
      cpu.cpuCapacityNanos,
      cpu.processCpuMaxPercent,
      cpu.hostBusyTicks,
      cpu.hostTotalTicks,
      cpu.hostCpuMaxPercent,
      heap.heapUsedSumBytes,
      heap.heapSamples,
      heap.heapMaxUsedBytes,
      rss.rssMaxBytes,
      rss.rssLimitBytes,
      gc.gcCount,
      gc.gcMillis,
      gc.gcMaxMillis,
      gc.gcMaxAtMillis,
      heap.heapLimitBytes,
      heap.heapAfterGcBytes
    );
  }
}

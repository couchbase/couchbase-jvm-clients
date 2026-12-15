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
import com.sun.management.OperatingSystemMXBean;
import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.BufferedReader;
import java.io.IOException;
import java.lang.management.ManagementFactory;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.concurrent.TimeUnit;

// Process and whole-host CPU, averages and peaks.  Part of SysRecorder.
@Stability.Internal
final class CpuRecorder {
  private static final Logger logger = LoggerFactory.getLogger(CpuRecorder.class);
  private static final Path PROC_STAT = Paths.get("/proc/stat");
  // Shorter gaps between samples are skipped (rolled into the next): /proc/stat counts in 10ms steps, so e.g. a 5ms
  // gap would read as 0% or 100%.
  private static final long MIN_SAMPLE_GAP_NANOS = TimeUnit.MILLISECONDS.toNanos(500);

  private final @Nullable OperatingSystemMXBean os;
  // Cleared on the first failed read, so non-Linux platforms don't retry every sample.
  private boolean hostCpuAvailable = true;

  // Latest readings, taken by sample().
  private long nowNanos;
  private long nowCpuNanos;
  private long nowHostBusyTicks = -1;
  private long nowHostTotalTicks = -1;

  // Readings at the last harvest, for the averages.
  private long lastNanos;
  private long lastCpuNanos;
  private long lastHostBusyTicks;
  private long lastHostTotalTicks;

  // Readings at the last sample that counted towards the peaks.
  private long sampleNanos;
  private long sampleCpuNanos;
  private long sampleHostBusyTicks;
  private long sampleHostTotalTicks;

  // Peaks since the last harvest, or -1 if none.
  private double processMaxPercent = -1;
  private double hostMaxPercent = -1;

  // Set by harvest().  See Window.SysData.
  long cpuNanos;
  long cpuCapacityNanos;
  double processCpuMaxPercent;
  long hostBusyTicks;
  long hostTotalTicks;
  double hostCpuMaxPercent;

  CpuRecorder() {
    this.os = processOsBean();

    // Baseline, so the first window covers only time since the collector started.
    read();
    lastNanos = sampleNanos = nowNanos;
    lastCpuNanos = sampleCpuNanos = nowCpuNanos;
    lastHostBusyTicks = sampleHostBusyTicks = nowHostBusyTicks;
    lastHostTotalTicks = sampleHostTotalTicks = nowHostTotalTicks;
  }

  void sample() {
    read();
    long wallNanos = nowNanos - sampleNanos;
    if (wallNanos < MIN_SAMPLE_GAP_NANOS) {
      return;
    }

    long cpuCapacityNanos = wallNanos * Runtime.getRuntime().availableProcessors();
    if (nowCpuNanos >= 0 && sampleCpuNanos >= 0) {
      double percent = 100.0 * Math.max(0, nowCpuNanos - sampleCpuNanos) / cpuCapacityNanos;
      processMaxPercent = Math.max(processMaxPercent, percent);
    }
    long hostTotalDelta = nowHostTotalTicks - sampleHostTotalTicks;
    if (nowHostBusyTicks >= 0 && sampleHostBusyTicks >= 0 && hostTotalDelta > 0) {
      double percent = 100.0 * Math.max(0, nowHostBusyTicks - sampleHostBusyTicks) / hostTotalDelta;
      hostMaxPercent = Math.max(hostMaxPercent, percent);
    }

    sampleNanos = nowNanos;
    sampleCpuNanos = nowCpuNanos;
    sampleHostBusyTicks = nowHostBusyTicks;
    sampleHostTotalTicks = nowHostTotalTicks;
  }

  // Uses the readings of the sample() just before.
  void harvest() {
    long wallNanos = Math.max(0, nowNanos - lastNanos);
    cpuNanos = nowCpuNanos < 0 || lastCpuNanos < 0 ? -1 : Math.max(0, nowCpuNanos - lastCpuNanos);
    // availableProcessors() follows container CPU limits, and is read each time as it can change.
    cpuCapacityNanos = wallNanos * Runtime.getRuntime().availableProcessors();
    boolean hostOk = nowHostBusyTicks >= 0 && lastHostBusyTicks >= 0;
    hostBusyTicks = hostOk ? Math.max(0, nowHostBusyTicks - lastHostBusyTicks) : -1;
    hostTotalTicks = hostOk ? Math.max(0, nowHostTotalTicks - lastHostTotalTicks) : -1;
    processCpuMaxPercent = processMaxPercent;
    hostCpuMaxPercent = hostMaxPercent;

    lastNanos = nowNanos;
    lastCpuNanos = nowCpuNanos;
    lastHostBusyTicks = nowHostBusyTicks;
    lastHostTotalTicks = nowHostTotalTicks;
    processMaxPercent = -1;
    hostMaxPercent = -1;
  }

  private void read() {
    nowNanos = System.nanoTime();
    nowCpuNanos = processCpuNanos();
    long[] host = hostCpuTicks();
    nowHostBusyTicks = host == null ? -1 : host[0];
    nowHostTotalTicks = host == null ? -1 : host[1];
  }

  // -1 if not available.
  private long processCpuNanos() {
    if (os == null) {
      return -1;
    }
    try {
      return os.getProcessCpuTime();
    } catch (RuntimeException e) {
      return -1;
    }
  }

  // Whole-host {busy, total} CPU ticks since boot, summed over all cores, from the first line of /proc/stat (Linux):
  // "cpu user nice system idle iowait irq softirq steal guest guest_nice".  Idle and iowait count as not busy.  guest
  // and guest_nice are already included in user and nice, so are skipped.  Null if not available.
  // grahamp: It does have to be /proc/stat, and hence Linux only.  Neither com.sun.management.OperatingSystemMXBean.getCpuLoad() nor
  // getSystemLoadAverage() is reason for several reasons.
  private long @Nullable [] hostCpuTicks() {
    if (!hostCpuAvailable) {
      return null;
    }
    try (BufferedReader reader = Files.newBufferedReader(PROC_STAT, StandardCharsets.US_ASCII)) {
      String line = reader.readLine();
      String[] parts = line == null ? new String[0] : line.trim().split("\\s+");
      if (parts.length < 6 || !parts[0].equals("cpu")) {
        throw new IOException("Unexpected first line in " + PROC_STAT + ": " + line);
      }
      long total = 0;
      long idle = 0;
      for (int i = 1; i < parts.length && i <= 8; i++) {
        long ticks = Long.parseLong(parts[i]);
        total += ticks;
        if (i == 4 || i == 5) {
          idle += ticks;
        }
      }
      return new long[]{total - idle, total};
    } catch (IOException | RuntimeException e) {
      hostCpuAvailable = false;
      logger.debug("Host CPU not available for periodic stats", e);
      return null;
    }
  }

  // Null on JVMs without com.sun.management (e.g. some non-HotSpot JVMs).
  private static @Nullable OperatingSystemMXBean processOsBean() {
    try {
      java.lang.management.OperatingSystemMXBean bean = ManagementFactory.getOperatingSystemMXBean();
      return bean instanceof OperatingSystemMXBean ? (OperatingSystemMXBean) bean : null;
    } catch (Throwable t) {
      logger.debug("Process CPU time not available for periodic stats", t);
      return null;
    }
  }
}

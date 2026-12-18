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

package com.couchbase.client.core.env;

import com.couchbase.client.core.annotation.Stability;
import com.couchbase.client.core.error.InvalidArgumentException;
import org.jspecify.annotations.Nullable;

import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.Map;

import static com.couchbase.client.core.util.Validators.notNull;

/**
 * Configures the periodic stats: a compact summary of SDK operations, connections, internal pressure and
 * process resources, collected over a fixed interval.
 * <p>
 * The interval can be divided into sub-windows. If any breakdown threshold is met during an interval, the
 * per-sub-window stats are logged as well, so the interval containing the issue can be seen at finer resolution.
 * <p>
 * Any setting not specified gets an appropriate default, chosen by the SDK.  Defaults may change between releases.
 */
@Stability.Volatile
public class PeriodicStatsConfig {

  /**
   * Controls whether periodic stats are collected and logged.
   */
  public enum Mode {
    /**
     * Collect stats, and log them every interval.
     * <p>
     * Each interval's stats are published as a
     * {@link com.couchbase.client.core.cnc.events.metrics.PeriodicStatsEvent} on the event bus, which the SDK logs.
     */
    LOG,

    /**
     * Collect stats, but do not log them.
     * <p>
     * Each interval's stats are still published as a
     * {@link com.couchbase.client.core.cnc.events.metrics.PeriodicStatsEvent} on the event bus, for the application to
     * consume, but the SDK does not log it.
     */
    COLLECT_ONLY,

    /**
     * Do not collect stats.
     */
    DISABLED,
  }

  @Stability.Internal
  public static class Defaults {
    public static final Mode DEFAULT_MODE = Mode.LOG;
    public static final Duration DEFAULT_INTERVAL = Duration.ofMinutes(5);
    public static final int DEFAULT_SUB_WINDOWS = 5;
    public static final int DEFAULT_SAMPLE_EVERY = 100;

    public static final Integer DEFAULT_BREAKDOWN_ON_REQUEST_ERRORS = 1;
    public static final Integer DEFAULT_BREAKDOWN_ON_REQUEST_TIMEOUTS = 10;
    public static final Integer DEFAULT_BREAKDOWN_ON_UNEXPECTED_DISCONNECTS = 1;
    public static final Duration DEFAULT_BREAKDOWN_ON_GC_PAUSE = Duration.ofMillis(500);
    public static final Integer DEFAULT_BREAKDOWN_ON_AVG_PROCESS_CPU_PERCENT = 90;
    public static final Integer DEFAULT_BREAKDOWN_ON_HEAP_AFTER_GC_PERCENT = 90;
    public static final Duration DEFAULT_BREAKDOWN_ON_SDK_DELAY = Duration.ofSeconds(1);
  }

  private static final Duration MIN_INTERVAL = Duration.ofSeconds(10);

  private final Mode mode;
  private final Duration interval;
  private final int subWindows;
  private final int sampleEvery;

  private final @Nullable Integer breakdownOnRequestErrors;
  private final @Nullable Integer breakdownOnRequestTimeouts;
  private final @Nullable Integer breakdownOnUnexpectedDisconnects;
  private final @Nullable Duration breakdownOnGcPause;
  private final @Nullable Integer breakdownOnAvgProcessCpuPercent;
  private final @Nullable Integer breakdownOnHeapAfterGcPercent;
  private final @Nullable Duration breakdownOnSdkDelay;

  PeriodicStatsConfig(final Builder builder) {
    this.mode = builder.mode;
    this.interval = builder.interval;
    this.subWindows = builder.subWindows;
    this.sampleEvery = builder.sampleEvery;
    this.breakdownOnRequestErrors = builder.breakdownOnRequestErrors;
    this.breakdownOnRequestTimeouts = builder.breakdownOnRequestTimeouts;
    this.breakdownOnUnexpectedDisconnects = builder.breakdownOnUnexpectedDisconnects;
    this.breakdownOnGcPause = builder.breakdownOnGcPause;
    this.breakdownOnAvgProcessCpuPercent = builder.breakdownOnAvgProcessCpuPercent;
    this.breakdownOnHeapAfterGcPercent = builder.breakdownOnHeapAfterGcPercent;
    this.breakdownOnSdkDelay = builder.breakdownOnSdkDelay;
  }

  public Mode mode() {
    return mode;
  }

  public Duration interval() {
    return interval;
  }

  /**
   * Number of sub-windows each interval is divided into.  0 or 1 means no breakdown.
   */
  public int subWindows() {
    return subWindows;
  }

  /**
   * Per-request timings (latency percentiles, maxima and the request phase breakdown) are taken for 1 request in
   * this many.  1 means every request.  Counts (operations, errors, retries, connections) are always exact.
   */
  public int sampleEvery() {
    return sampleEvery;
  }

  @Stability.Internal
  public boolean breakdownEnabled() {
    return subWindows > 1;
  }

  public @Nullable Integer breakdownOnRequestErrors() {
    return breakdownOnRequestErrors;
  }

  public @Nullable Integer breakdownOnRequestTimeouts() {
    return breakdownOnRequestTimeouts;
  }

  public @Nullable Integer breakdownOnUnexpectedDisconnects() {
    return breakdownOnUnexpectedDisconnects;
  }

  public @Nullable Duration breakdownOnGcPause() {
    return breakdownOnGcPause;
  }

  public @Nullable Integer breakdownOnAvgProcessCpuPercent() {
    return breakdownOnAvgProcessCpuPercent;
  }

  public @Nullable Integer breakdownOnHeapAfterGcPercent() {
    return breakdownOnHeapAfterGcPercent;
  }

  public @Nullable Duration breakdownOnSdkDelay() {
    return breakdownOnSdkDelay;
  }

  Map<String, Object> exportAsMap() {
    Map<String, Object> export = new LinkedHashMap<>();
    export.put("mode", mode.name());
    export.put("intervalMs", interval.toMillis());
    export.put("subWindows", subWindows);
    export.put("sampleEvery", sampleEvery);
    export.put("breakdownOnRequestErrors", breakdownOnRequestErrors);
    export.put("breakdownOnRequestTimeouts", breakdownOnRequestTimeouts);
    export.put("breakdownOnUnexpectedDisconnects", breakdownOnUnexpectedDisconnects);
    export.put("breakdownOnGcPauseMs", breakdownOnGcPause == null ? null : breakdownOnGcPause.toMillis());
    export.put("breakdownOnAvgProcessCpuPercent", breakdownOnAvgProcessCpuPercent);
    export.put("breakdownOnHeapAfterGcPercent", breakdownOnHeapAfterGcPercent);
    export.put("breakdownOnSdkDelayMs", breakdownOnSdkDelay == null ? null : breakdownOnSdkDelay.toMillis());
    return export;
  }

  /**
   * Breakdown thresholds are all "met or exceeded" thresholds.  Passing null or 0 to any of them disables that
   * trigger.  Negative values are rejected.
   */
  public static class Builder {
    private Mode mode = Defaults.DEFAULT_MODE;
    private Duration interval = Defaults.DEFAULT_INTERVAL;
    private int subWindows = Defaults.DEFAULT_SUB_WINDOWS;
    private int sampleEvery = Defaults.DEFAULT_SAMPLE_EVERY;

    private @Nullable Integer breakdownOnRequestErrors = Defaults.DEFAULT_BREAKDOWN_ON_REQUEST_ERRORS;
    private @Nullable Integer breakdownOnRequestTimeouts = Defaults.DEFAULT_BREAKDOWN_ON_REQUEST_TIMEOUTS;
    private @Nullable Integer breakdownOnUnexpectedDisconnects = Defaults.DEFAULT_BREAKDOWN_ON_UNEXPECTED_DISCONNECTS;
    private @Nullable Duration breakdownOnGcPause = Defaults.DEFAULT_BREAKDOWN_ON_GC_PAUSE;
    private @Nullable Integer breakdownOnAvgProcessCpuPercent = Defaults.DEFAULT_BREAKDOWN_ON_AVG_PROCESS_CPU_PERCENT;
    private @Nullable Integer breakdownOnHeapAfterGcPercent = Defaults.DEFAULT_BREAKDOWN_ON_HEAP_AFTER_GC_PERCENT;
    private @Nullable Duration breakdownOnSdkDelay = Defaults.DEFAULT_BREAKDOWN_ON_SDK_DELAY;

    public Builder mode(final Mode mode) {
      this.mode = notNull(mode, "Mode");
      return this;
    }

    /**
     * How often stats are rolled over and (in {@link Mode#LOG}) logged.  Must be at least 10 seconds.
     */
    public Builder interval(final Duration interval) {
      notNull(interval, "Interval");
      if (interval.compareTo(MIN_INTERVAL) < 0) {
        throw InvalidArgumentException.fromMessage("Periodic stats interval must be at least " + MIN_INTERVAL.getSeconds()
          + " seconds, but was " + interval);
      }
      this.interval = interval;
      return this;
    }

    /**
     * Number of sub-windows each interval is divided into, for the breakdown logged when a threshold is met.
     * 0 or 1 disables the breakdown.
     */
    public Builder subWindows(final int subWindows) {
      if (subWindows < 0) {
        throw InvalidArgumentException.fromMessage("Periodic stats subWindows must not be negative, but was " + subWindows);
      }
      this.subWindows = subWindows;
      return this;
    }

    /**
     * Time 1 request in this many: latency percentiles, maxima (shown as {@code samp_max}) and the request phase
     * breakdown then come from that sample.  Counts stay exact.  1 times every request.
     * <p>
     * Timing a request costs a little on the thread completing it, often an IO event loop; sampling cuts that cost.
     */
    public Builder sampleEvery(final int sampleEvery) {
      if (sampleEvery < 1) {
        throw InvalidArgumentException.fromMessage(
          "Periodic stats sampleEvery must be at least 1, but was " + sampleEvery);
      }
      this.sampleEvery = sampleEvery;
      return this;
    }

    /**
     * Number of failed requests in an interval, excluding timeouts (see {@link #breakdownOnRequestTimeouts})
     * and expected errors such as document-not-found.
     */
    public Builder breakdownOnRequestErrors(final @Nullable Integer count) {
      this.breakdownOnRequestErrors = requireNonNegative(count, "breakdownOnRequestErrors");
      return this;
    }

    /**
     * Number of requests that timed out ({@code UnambiguousTimeoutException} or {@code AmbiguousTimeoutException})
     * in an interval.
     * <p>
     * This is separate from {@link #breakdownOnRequestErrors}.
     */
    public Builder breakdownOnRequestTimeouts(final @Nullable Integer count) {
      this.breakdownOnRequestTimeouts = requireNonNegative(count, "breakdownOnRequestTimeouts");
      return this;
    }

    /**
     * Number of unexpected disconnects in an interval: established connections that ended in a way the SDK didn't
     * plan, whoever initiated it (e.g. the server or network closing them, or the SDK closing them after an error).
     * Idle HTTP connections closing don't count.
     */
    public Builder breakdownOnUnexpectedDisconnects(final @Nullable Integer count) {
      this.breakdownOnUnexpectedDisconnects = requireNonNegative(count, "breakdownOnUnexpectedDisconnects");
      return this;
    }

    /**
     * Longest single GC pause in an interval.
     */
    public Builder breakdownOnGcPause(final @Nullable Duration pause) {
      if (pause != null && pause.isNegative()) {
        throw InvalidArgumentException.fromMessage("breakdownOnGcPause must not be negative, but was " + pause);
      }
      this.breakdownOnGcPause = pause == null || pause.isZero() ? null : pause;
      return this;
    }

    /**
     * Mean process CPU usage over an interval, as a percentage of all available cores.
     * <p>
     * This is the mean rather than the peak, so that brief spikes do not trigger it.
     */
    public Builder breakdownOnAvgProcessCpuPercent(final @Nullable Integer percent) {
      this.breakdownOnAvgProcessCpuPercent = requirePercent(percent, "breakdownOnAvgProcessCpuPercent");
      return this;
    }

    /**
     * Heap still in use after the most recent GC, as a percentage of max heap.
     */
    public Builder breakdownOnHeapAfterGcPercent(final @Nullable Integer percent) {
      this.breakdownOnHeapAfterGcPercent = requirePercent(percent, "breakdownOnHeapAfterGcPercent");
      return this;
    }

    /**
     * Longest {@code sdk}, {@code io_wait} or {@code user} phase time of any request in an interval.
     * <p>
     * These point to the SDK being slow, starved or blocked, e.g. by application code running on SDK threads.
     */
    public Builder breakdownOnSdkDelay(final @Nullable Duration delay) {
      if (delay != null && delay.isNegative()) {
        throw InvalidArgumentException.fromMessage("breakdownOnSdkDelay must not be negative, but was " + delay);
      }
      this.breakdownOnSdkDelay = delay == null || delay.isZero() ? null : delay;
      return this;
    }

    public PeriodicStatsConfig build() {
      return new PeriodicStatsConfig(this);
    }

    // 0 is normalised to null, so null means "disabled" everywhere downstream.
    private static @Nullable Integer requireNonNegative(final @Nullable Integer value, final String name) {
      if (value != null && value < 0) {
        throw InvalidArgumentException.fromMessage(name + " must not be negative, but was " + value);
      }
      return value == null || value == 0 ? null : value;
    }

    private static @Nullable Integer requirePercent(final @Nullable Integer value, final String name) {
      if (value != null && (value < 0 || value > 100)) {
        throw InvalidArgumentException.fromMessage(name + " must be between 0 and 100, but was " + value);
      }
      return value == null || value == 0 ? null : value;
    }
  }
}

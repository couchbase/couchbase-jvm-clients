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
package com.couchbase.client.scala.env

import com.couchbase.client.core
import com.couchbase.client.core.annotation.Stability.Volatile
import com.couchbase.client.scala.util.DurationConversions._

import scala.concurrent.duration.Duration

/** Configures the periodic stats: a compact summary of SDK operations, connections, internal pressure and process
  * resources, collected over a fixed interval.
  *
  * Each interval's stats are published on the event bus as a
  * `com.couchbase.client.core.cnc.events.metrics.PeriodicStatsEvent`, and logged unless the mode says otherwise.
  * See that event's docs for how to consume it.
  *
  * Any setting not given here keeps the SDK default.
  *
  * @see `com.couchbase.client.core.env.PeriodicStatsConfig`
  */
@Volatile
case class PeriodicStatsConfig(
    private[scala] val mode: Option[core.env.PeriodicStatsConfig.Mode] = None,
    private[scala] val interval: Option[Duration] = None,
    private[scala] val subWindows: Option[Int] = None,
    private[scala] val sampleEvery: Option[Int] = None,
    private[scala] val breakdownOnOperationErrors: Option[Int] = None,
    private[scala] val breakdownOnOperationTimeouts: Option[Int] = None,
    private[scala] val breakdownOnUnexpectedDisconnects: Option[Int] = None,
    private[scala] val breakdownOnGcPause: Option[Duration] = None,
    private[scala] val breakdownOnAvgProcessCpuPercent: Option[Int] = None,
    private[scala] val breakdownOnHeapAfterGcPercent: Option[Int] = None,
    private[scala] val breakdownOnSdkDelay: Option[Duration] = None
) {

  /** Whether periodic stats are collected, and whether they are logged.
    *
    * @return this, for chaining
    */
  def mode(value: core.env.PeriodicStatsConfig.Mode): PeriodicStatsConfig = {
    copy(mode = Some(value))
  }

  /** How often stats are rolled over and logged.  Must be at least 10 seconds.
    *
    * @return this, for chaining
    */
  def interval(value: Duration): PeriodicStatsConfig = {
    copy(interval = Some(value))
  }

  /** Number of sub-windows each interval is divided into, for the breakdown logged when a threshold is met.
    * 0 or 1 disables the breakdown.
    *
    * @return this, for chaining
    */
  def subWindows(value: Int): PeriodicStatsConfig = {
    copy(subWindows = Some(value))
  }

  /** Time 1 request in this many: latency percentiles, maxima (shown as `samp_max`) and the request phase
    * breakdown then come from that sample.  Counts stay exact.  1 (the default) times every request.
    *
    * Timing a request costs a little on the thread completing it, often an IO event loop; sampling cuts that cost.
    *
    * @return this, for chaining
    */
  def sampleEvery(value: Int): PeriodicStatsConfig = {
    copy(sampleEvery = Some(value))
  }

  /** Breakdown threshold: number of failed operations in an interval, excluding timeouts and expected errors such as
    * document-not-found.  0 disables this trigger.
    *
    * @return this, for chaining
    */
  def breakdownOnOperationErrors(value: Int): PeriodicStatsConfig = {
    copy(breakdownOnOperationErrors = Some(value))
  }

  /** Breakdown threshold: number of operations that timed out in an interval.  0 disables this trigger.
    *
    * @return this, for chaining
    */
  def breakdownOnOperationTimeouts(value: Int): PeriodicStatsConfig = {
    copy(breakdownOnOperationTimeouts = Some(value))
  }

  /** Breakdown threshold: number of unexpected disconnects in an interval.  0 disables this trigger.
    *
    * @return this, for chaining
    */
  def breakdownOnUnexpectedDisconnects(value: Int): PeriodicStatsConfig = {
    copy(breakdownOnUnexpectedDisconnects = Some(value))
  }

  /** Breakdown threshold: longest single GC pause in an interval.  `Duration.Zero` disables this trigger.
    *
    * @return this, for chaining
    */
  def breakdownOnGcPause(value: Duration): PeriodicStatsConfig = {
    copy(breakdownOnGcPause = Some(value))
  }

  /** Breakdown threshold: mean process CPU usage over an interval, as a percentage of all available cores.
    * 0 disables this trigger.
    *
    * @return this, for chaining
    */
  def breakdownOnAvgProcessCpuPercent(value: Int): PeriodicStatsConfig = {
    copy(breakdownOnAvgProcessCpuPercent = Some(value))
  }

  /** Breakdown threshold: heap still in use after the most recent GC, as a percentage of max heap.
    * 0 disables this trigger.
    *
    * @return this, for chaining
    */
  def breakdownOnHeapAfterGcPercent(value: Int): PeriodicStatsConfig = {
    copy(breakdownOnHeapAfterGcPercent = Some(value))
  }

  /** Breakdown threshold: longest time any request spent in the SDK itself, waiting for an I/O thread, or in
    * application code running on SDK threads, in an interval.  `Duration.Zero` disables this trigger.
    *
    * @return this, for chaining
    */
  def breakdownOnSdkDelay(value: Duration): PeriodicStatsConfig = {
    copy(breakdownOnSdkDelay = Some(value))
  }

  private[scala] def applyTo(builder: core.env.PeriodicStatsConfig.Builder): Unit = {
    mode.foreach(v => builder.mode(v))
    interval.foreach(v => builder.interval(v))
    subWindows.foreach(v => builder.subWindows(v))
    sampleEvery.foreach(v => builder.sampleEvery(v))
    breakdownOnOperationErrors.foreach(v => builder.breakdownOnOperationErrors(v))
    breakdownOnOperationTimeouts.foreach(v => builder.breakdownOnOperationTimeouts(v))
    breakdownOnUnexpectedDisconnects.foreach(v => builder.breakdownOnUnexpectedDisconnects(v))
    breakdownOnGcPause.foreach(v => builder.breakdownOnGcPause(v))
    breakdownOnAvgProcessCpuPercent.foreach(v => builder.breakdownOnAvgProcessCpuPercent(v))
    breakdownOnHeapAfterGcPercent.foreach(v => builder.breakdownOnHeapAfterGcPercent(v))
    breakdownOnSdkDelay.foreach(v => builder.breakdownOnSdkDelay(v))
  }
}

/*
 * Copyright 2026 Couchbase, Inc.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package com.couchbase.client.kotlin.env.dsl

import com.couchbase.client.core.env.PeriodicStatsConfig
import com.couchbase.client.core.env.PeriodicStatsConfig.Defaults.DEFAULT_BREAKDOWN_ON_AVG_PROCESS_CPU_PERCENT
import com.couchbase.client.core.env.PeriodicStatsConfig.Defaults.DEFAULT_BREAKDOWN_ON_GC_PAUSE
import com.couchbase.client.core.env.PeriodicStatsConfig.Defaults.DEFAULT_BREAKDOWN_ON_HEAP_AFTER_GC_PERCENT
import com.couchbase.client.core.env.PeriodicStatsConfig.Defaults.DEFAULT_BREAKDOWN_ON_OPERATION_ERRORS
import com.couchbase.client.core.env.PeriodicStatsConfig.Defaults.DEFAULT_BREAKDOWN_ON_OPERATION_TIMEOUTS
import com.couchbase.client.core.env.PeriodicStatsConfig.Defaults.DEFAULT_BREAKDOWN_ON_SDK_DELAY
import com.couchbase.client.core.env.PeriodicStatsConfig.Defaults.DEFAULT_BREAKDOWN_ON_UNEXPECTED_DISCONNECTS
import com.couchbase.client.core.env.PeriodicStatsConfig.Defaults.DEFAULT_INTERVAL
import com.couchbase.client.core.env.PeriodicStatsConfig.Defaults.DEFAULT_MODE
import com.couchbase.client.core.env.PeriodicStatsConfig.Defaults.DEFAULT_SAMPLE_EVERY
import com.couchbase.client.core.env.PeriodicStatsConfig.Defaults.DEFAULT_SUB_WINDOWS
import com.couchbase.client.kotlin.annotations.VolatileCouchbaseApi
import kotlin.properties.Delegates.observable
import kotlin.time.Duration
import kotlin.time.toJavaDuration
import kotlin.time.toKotlinDuration

/**
 * DSL counterpart to [PeriodicStatsConfig.Builder].
 *
 * For the breakdown thresholds, null or zero disables that trigger.
 *
 * Each interval's stats are published on the event bus as a
 * [com.couchbase.client.core.cnc.events.metrics.PeriodicStatsEvent]; see its docs for how to consume it.
 */
@VolatileCouchbaseApi
@ClusterEnvironmentDslMarker
public class PeriodicStatsConfigDslBuilder(private val wrapped: PeriodicStatsConfig.Builder) {
    /**
     * @see PeriodicStatsConfig.Builder.mode
     */
    public var mode: PeriodicStatsConfig.Mode
            by observable(DEFAULT_MODE) { _, _, it -> wrapped.mode(it) }

    /**
     * @see PeriodicStatsConfig.Builder.interval
     */
    public var interval: Duration
            by observable(DEFAULT_INTERVAL.toKotlinDuration()) { _, _, it -> wrapped.interval(it.toJavaDuration()) }

    /**
     * @see PeriodicStatsConfig.Builder.subWindows
     */
    public var subWindows: Int
            by observable(DEFAULT_SUB_WINDOWS) { _, _, it -> wrapped.subWindows(it) }

    /**
     * @see PeriodicStatsConfig.Builder.sampleEvery
     */
    public var sampleEvery: Int
            by observable(DEFAULT_SAMPLE_EVERY) { _, _, it -> wrapped.sampleEvery(it) }

    /**
     * @see PeriodicStatsConfig.Builder.breakdownOnOperationErrors
     */
    public var breakdownOnOperationErrors: Int?
            by observable(DEFAULT_BREAKDOWN_ON_OPERATION_ERRORS) { _, _, it -> wrapped.breakdownOnOperationErrors(it) }

    /**
     * @see PeriodicStatsConfig.Builder.breakdownOnOperationTimeouts
     */
    public var breakdownOnOperationTimeouts: Int?
            by observable(DEFAULT_BREAKDOWN_ON_OPERATION_TIMEOUTS) { _, _, it -> wrapped.breakdownOnOperationTimeouts(it) }

    /**
     * @see PeriodicStatsConfig.Builder.breakdownOnUnexpectedDisconnects
     */
    public var breakdownOnUnexpectedDisconnects: Int?
            by observable(DEFAULT_BREAKDOWN_ON_UNEXPECTED_DISCONNECTS) { _, _, it ->
                wrapped.breakdownOnUnexpectedDisconnects(it)
            }

    /**
     * @see PeriodicStatsConfig.Builder.breakdownOnGcPause
     */
    public var breakdownOnGcPause: Duration?
            by observable(DEFAULT_BREAKDOWN_ON_GC_PAUSE.toKotlinDuration()) { _, _, it ->
                wrapped.breakdownOnGcPause(it?.toJavaDuration())
            }

    /**
     * @see PeriodicStatsConfig.Builder.breakdownOnAvgProcessCpuPercent
     */
    public var breakdownOnAvgProcessCpuPercent: Int?
            by observable(DEFAULT_BREAKDOWN_ON_AVG_PROCESS_CPU_PERCENT) { _, _, it ->
                wrapped.breakdownOnAvgProcessCpuPercent(it)
            }

    /**
     * @see PeriodicStatsConfig.Builder.breakdownOnHeapAfterGcPercent
     */
    public var breakdownOnHeapAfterGcPercent: Int?
            by observable(DEFAULT_BREAKDOWN_ON_HEAP_AFTER_GC_PERCENT) { _, _, it ->
                wrapped.breakdownOnHeapAfterGcPercent(it)
            }

    /**
     * @see PeriodicStatsConfig.Builder.breakdownOnSdkDelay
     */
    public var breakdownOnSdkDelay: Duration?
            by observable(DEFAULT_BREAKDOWN_ON_SDK_DELAY.toKotlinDuration()) { _, _, it ->
                wrapped.breakdownOnSdkDelay(it?.toJavaDuration())
            }
}

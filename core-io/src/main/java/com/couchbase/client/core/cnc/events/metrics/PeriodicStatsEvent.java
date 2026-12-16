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

package com.couchbase.client.core.cnc.events.metrics;

import com.couchbase.client.core.CoreContext;
import com.couchbase.client.core.annotation.Stability;
import com.couchbase.client.core.cnc.AbstractEvent;
import com.couchbase.client.core.periodicstats.PeriodicStatsResult;

import static java.util.Objects.requireNonNull;

/**
 * Emitted at the end of each periodic stats interval, unless periodic stats are disabled.
 * <p>
 * Whether the SDK logs it depends on {@link com.couchbase.client.core.env.PeriodicStatsConfig.Mode}.  Either way,
 * applications can subscribe to it on the event bus.
 * <p>
 * The description is a header line identifying the SDK instance, followed by the stats.  As with
 * {@link PeriodicStatsResult}, the format is undefined and may change in any release.
 * <p>
 * To store the stats somewhere other than the log, subscribe to the event bus, and optionally use
 * {@link com.couchbase.client.core.env.PeriodicStatsConfig.Mode#COLLECT_ONLY} so the SDK doesn't log them too:
 * <pre>{@code
 * cluster.environment().eventBus().subscribe(event -> {
 *   if (event instanceof PeriodicStatsEvent) {
 *     String json = ((PeriodicStatsEvent) event).result().exportToJson();
 *     // Store json as an opaque blob, e.g. to attach to a support ticket later.
 *     // The JSON structure itself is very subject to change, and may vary between
 *     // environments.  It should not be interpreted programmatically.
 *   }
 * });
 * }</pre>
 * Subscribers run on the event bus thread, so hand off any slow work (such as I/O) to another thread.
 */
@Stability.Volatile
public class PeriodicStatsEvent extends AbstractEvent {

  private final CoreContext coreContext;
  private final PeriodicStatsResult result;
  private final boolean logged;

  @Stability.Internal
  public PeriodicStatsEvent(final CoreContext coreContext, final PeriodicStatsResult result, final boolean logged) {
    // The context is deliberately not passed up: the logging consumer would append it after the last line.
    // The core id goes on the header line instead.
    super(Severity.INFO, Category.METRICS, result.snapshot().duration(), null);
    this.coreContext = requireNonNull(coreContext);
    this.result = requireNonNull(result);
    this.logged = logged;
  }

  /**
   * The context of the SDK instance these stats are for.
   */
  public CoreContext coreContext() {
    return coreContext;
  }

  public PeriodicStatsResult result() {
    return result;
  }

  @Override
  public boolean logged() {
    return logged;
  }

  @Override
  public String description() {
    // Formatted as in the HELLO connection ID, which the server logs verbatim.
    return "coreId=" + String.format("%016X", coreContext.id()) + "\n" + result;
  }
}

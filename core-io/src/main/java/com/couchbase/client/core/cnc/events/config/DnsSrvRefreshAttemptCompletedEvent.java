/*
 * Copyright (c) 2022 Couchbase, Inc.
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
package com.couchbase.client.core.cnc.events.config;

import com.couchbase.client.core.annotation.Stability;
import com.couchbase.client.core.cnc.AbstractEvent;
import com.couchbase.client.core.cnc.Context;
import org.jspecify.annotations.Nullable;

import java.time.Duration;
import java.util.List;

import static com.couchbase.client.core.logging.RedactableArgument.redactSystem;
import static java.util.Objects.requireNonNull;

/**
 * This event is raised if a DNS SRV refresh attempt completed successfully.
 */
public class DnsSrvRefreshAttemptCompletedEvent extends AbstractEvent {

  private final List<String> newSeeds;
  private final @Nullable String hostname;
  private final @Nullable String recordName;
  private final boolean differFromCurrentSeeds;

  public DnsSrvRefreshAttemptCompletedEvent(final Duration duration, final Context context,
                                            final List<String> newSeeds) {
    super(Severity.INFO, Category.CONFIG, duration, context);
    this.newSeeds = newSeeds;
    this.hostname = null;
    this.recordName = null;
    this.differFromCurrentSeeds = false;
  }

  @Stability.Internal
  public DnsSrvRefreshAttemptCompletedEvent(
    final Duration duration,
    final Context context,
    final List<String> newSeeds,
    final String hostname,
    final String recordName,
    final boolean differFromCurrentSeeds
  ) {
    super(Severity.INFO, Category.CONFIG, duration, context);
    this.newSeeds = newSeeds;
    this.hostname = requireNonNull(hostname);
    this.recordName = requireNonNull(recordName);
    this.differFromCurrentSeeds = differFromCurrentSeeds;
  }

  @Override
  public String description() {
    if (hostname != null) {
      return "DNS SRV re-resolution for " + redactSystem(hostname) + " (" + redactSystem(recordName) + ") found "
        + newSeeds.size() + (newSeeds.size() == 1 ? " record" : " records")
        + (differFromCurrentSeeds ? ", which differ from" : ", which match")
        + " the current seed nodes: " + redactSystem(String.join(", ", newSeeds));
    }
    return "DNS SRV Refresh attempt completed successfully. New Seeds: " + newSeeds;
  }

}

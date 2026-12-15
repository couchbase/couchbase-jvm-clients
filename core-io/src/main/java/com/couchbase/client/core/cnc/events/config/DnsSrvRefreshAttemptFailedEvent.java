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
import com.couchbase.client.core.cnc.events.core.DnsSrvLookupFailedEvent;
import org.jspecify.annotations.Nullable;

import java.time.Duration;
import java.util.List;

import static com.couchbase.client.core.logging.RedactableArgument.redactSystem;
import static java.util.Collections.emptyList;
import static java.util.Objects.requireNonNull;

/**
 * This event is raised in case a DNS SRV refresh attempt failed (see description for more details).
 */
public class DnsSrvRefreshAttemptFailedEvent extends AbstractEvent {

  private final Throwable cause;
  private final Reason reason;
  private final @Nullable String hostname;
  private final List<String> recordNames;
  private final DnsSrvLookupFailedEvent.@Nullable Reason lookupFailure;
  private final @Nullable String evidence;

  public DnsSrvRefreshAttemptFailedEvent(final Duration duration, final Context context, final Reason reason,
                                         final Throwable cause) {
    super(reason.severity(), Category.CONFIG, duration, context);
    this.cause = cause;
    this.reason = reason;
    this.hostname = null;
    this.recordNames = emptyList();
    this.lookupFailure = null;
    this.evidence = null;
  }

  // For when the DNS SRV lookup itself failed.  evidence: as for DnsSrvLookupFailedEvent.
  @Stability.Internal
  public DnsSrvRefreshAttemptFailedEvent(
    final Severity severity,
    final Duration duration,
    final Context context,
    final Throwable cause,
    final String hostname,
    final List<String> recordNames,
    final DnsSrvLookupFailedEvent.Reason lookupFailure,
    final @Nullable String evidence
  ) {
    super(severity, Category.CONFIG, duration, context);
    this.cause = cause;
    this.reason = Reason.OTHER;
    this.hostname = requireNonNull(hostname);
    this.recordNames = requireNonNull(recordNames);
    this.lookupFailure = requireNonNull(lookupFailure);
    this.evidence = evidence;
  }

  @Override
  public String description() {
    if (hostname != null) {
      String records = redactSystem(String.join(", ", recordNames)).toString();
      String outcome = DnsSrvLookupFailedEvent.outcome(lookupFailure, cause);

      if (evidence != null) {
        return "DNS SRV re-resolution for " + redactSystem(hostname) + " (" + records + "): " + outcome
          + ", keeping the current seed nodes.  " + evidence + ".";
      }
      return "Keeping the current seed nodes, as DNS SRV re-resolution for " + redactSystem(hostname) + " "
        + DnsSrvLookupFailedEvent.outcomeInWords(lookupFailure) + " (" + records + ", " + outcome + ")";
    }
    return "DNS SRV Refresh attempt failed: " + reason;
  }

  @Override
  public Throwable cause() {
    // The lookup failure lines describe the error inline, without a stack trace.
    return hostname != null ? null : cause;
  }

  public enum Reason {
    NO_NEW_SEEDS_RETURNED(Severity.DEBUG),
    OTHER(Severity.WARN);

    private final Severity severity;
    Reason(final Severity severity) {
      this.severity = severity;
    }

    public Severity severity() {
      return severity;
    }
  }

}

/*
 * Copyright (c) 2020 Couchbase, Inc.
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

package com.couchbase.client.core.cnc.events.core;

import com.couchbase.client.core.annotation.Stability;
import com.couchbase.client.core.cnc.AbstractEvent;
import org.jspecify.annotations.Nullable;

import java.time.Duration;
import java.util.List;

import static com.couchbase.client.core.logging.RedactableArgument.redactSystem;
import static com.couchbase.client.core.util.CbThrowables.rootCause;
import static java.util.Collections.emptyList;
import static java.util.Objects.requireNonNull;

/**
 * The client attempted a DNS SRV lookup but it failed.
 */
public class DnsSrvLookupFailedEvent extends AbstractEvent {

  private final Throwable cause;
  private final Reason reason;
  private final @Nullable String hostname;
  private final List<String> recordNames;
  private final @Nullable String evidence;

  public DnsSrvLookupFailedEvent(final Severity severity, final Duration duration, final Throwable cause, final Reason reason) {
    this(severity, duration, cause, reason, null, emptyList(), null);
  }

  // evidence: why DNS SRV was expected to be used, as a sentence fragment (e.g. "This is a Capella hostname, which
  // requires DNS SRV"), or null if there is none.
  @Stability.Internal
  public DnsSrvLookupFailedEvent(
    final Severity severity,
    final Duration duration,
    final Throwable cause,
    final Reason reason,
    final @Nullable String hostname,
    final List<String> recordNames,
    final @Nullable String evidence
  ) {
    super(severity, Category.CORE, duration, null);
    this.cause = cause;
    this.reason = reason;
    this.hostname = hostname;
    this.recordNames = requireNonNull(recordNames);
    this.evidence = evidence;
  }

  @Override
  public String description() {
    if (hostname != null) {
      String records = redactSystem(String.join(", ", recordNames)).toString();
      String outcome = outcome(reason, cause);

      if (evidence != null) {
        return "DNS SRV lookup for " + redactSystem(hostname) + " (" + records + "): " + outcome
          + ", so treating it as a regular hostname.  " + evidence
          + ", so bootstrap will likely fail.  Check DNS resolution from this machine.";
      }
      if (reason == Reason.NAME_NOT_FOUND) {
        return "No DNS SRV record for " + redactSystem(hostname)
          + " (" + records + ", " + outcome + "), so treating it as a regular hostname";
      }
      return "Treating " + redactSystem(hostname) + " as a regular hostname, as its DNS SRV lookup " + outcomeInWords(reason)
        + " (" + records + ", " + outcome + ")";
    }

    String cause = "";
    if (this.cause != null) {
      cause = " (" + this.cause.getMessage() + ")";
    } else if (reason != null) {
      cause = " (" + reason.identifier() + ")";
    }
    return "DNS SRV lookup failed"+ cause +"." +
        " This is expected if the there is no DNS SRV record associated with the hostname in the connection string." +
        " Will now try to bootstrap directly from the given hostname." +
        " To suppress this message, specify an IP address instead of a hostname (for example: 127.0.0.1 instead of localhost)," +
        " specify more than one hostname, or set the `io.enableDnsSrv` client setting to false.";
  }

  // The RFC 0087 outcome: NO_RECORD, TIMEOUT, or ERROR with the underlying error.
  @Stability.Internal
  public static String outcome(Reason reason, @Nullable Throwable cause) {
    return reason == Reason.NAME_NOT_FOUND ? "NO_RECORD"
      : reason == Reason.TIMED_OUT ? "TIMEOUT"
      : "ERROR: " + describeRootCause(cause);
  }

  // Completes "DNS SRV lookup ...".
  @Stability.Internal
  public static String outcomeInWords(Reason reason) {
    return reason == Reason.NAME_NOT_FOUND ? "found no record"
      : reason == Reason.TIMED_OUT ? "did not complete in time"
      : "did not succeed";
  }

  private static String describeRootCause(@Nullable Throwable t) {
    if (t == null) {
      return "unknown";
    }
    Throwable root = rootCause(t);
    return root.getMessage() == null
      ? root.getClass().getSimpleName()
      : root.getClass().getSimpleName() + ": " + root.getMessage();
  }

  @Override
  public Throwable cause() {
    // The new-style lines describe the error inline, and have no stack trace, as falling back to the
    // hostname is normal operation.
    return hostname != null ? null : cause;
  }

  public Reason reason() {
    return reason;
  }

  public enum Reason {
    NAME_NOT_FOUND("name not found"),
    TIMED_OUT("timed out"),
    OTHER("other");

    private final String identifier;

    Reason(String identifier) {
      this.identifier = identifier;
    }

    public String identifier() {
      return identifier;
    }
  }

}

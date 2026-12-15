/*
 * Copyright (c) 2018 Couchbase, Inc.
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
import java.util.Optional;

import static com.couchbase.client.core.logging.RedactableArgument.redactSystem;

public class ConfigIgnoredEvent extends AbstractEvent {

  private static final int MAX_LOGGED_CONFIG_LENGTH = 4096;

  private final Optional<String> config;
  private final Reason reason;
  private final Optional<Exception> cause;
  private final Optional<String> bucketName;
  private final @Nullable String origin;

  public ConfigIgnoredEvent(final Context context, final Reason reason,
                            final Optional<Exception> cause, final Optional<String> config,
                            final Optional<String> bucketName) {
    this(context, reason, cause, config, bucketName, null);
  }

  @Stability.Internal
  public ConfigIgnoredEvent(final Context context, final Reason reason,
                            final Optional<Exception> cause, final Optional<String> config,
                            final Optional<String> bucketName, final @Nullable String origin) {
    super(reason.severity(), Category.CONFIG, Duration.ZERO, context);
    this.reason = reason;
    this.cause = cause;
    this.config = config;
    this.bucketName = bucketName;
    this.origin = origin;
  }

  public Reason reason() {
    return reason;
  }

  @Override
  public Exception cause() {
    return cause.orElse(null);
  }

  public Optional<String> config() {
    return config;
  }

  @Override
  public String description() {
    String msg = "The proposed configuration (" + bucketName.orElse("<global>") + ") was ignored because of: " + reason();
    if (origin != null) {
      msg += "; Node: " + redactSystem(origin);
    }
    if (reason == Reason.PARSE_FAILURE && config.isPresent()) {
      // Truncated, in case of extremely malformed input.
      String c = config.get();
      if (c.length() > MAX_LOGGED_CONFIG_LENGTH) {
        c = c.substring(0, MAX_LOGGED_CONFIG_LENGTH) + "...";
      }
      msg += "; Config: " + redactSystem(c);
    }
    if (cause.isPresent()) {
      msg += "; Cause: " + cause.get().getMessage();
    }
    return msg;
  }

  /**
   * The reason why the proposed config got ignored.
   */
  public enum Reason {
    /**
     * The proposed config has the same or an older revision number.
     */
    OLD_OR_SAME_REVISION(Severity.VERBOSE),
    /**
     * The provider is already shutdown when the config was provided.
     */
    ALREADY_SHUTDOWN(Severity.VERBOSE),
    /**
     * The config could not be parsed. see cause for more information.
     */
    PARSE_FAILURE(Severity.WARN);

    private final Severity severity;

    Reason(Severity severity) {
      this.severity = severity;
    }

    public Severity severity() {
      return severity;
    }
  }

}

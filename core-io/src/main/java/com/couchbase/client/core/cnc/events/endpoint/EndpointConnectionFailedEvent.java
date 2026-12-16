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

package com.couchbase.client.core.cnc.events.endpoint;

import com.couchbase.client.core.cnc.AbstractEvent;
import com.couchbase.client.core.endpoint.ConnectStage;
import com.couchbase.client.core.endpoint.ConnectionFailure;
import com.couchbase.client.core.endpoint.EndpointContext;
import reactor.util.annotation.Nullable;

import java.time.Duration;

/**
 * This event is published when an endpoint connect attempt failed.
 *
 * @since 2.0.0
 */
public class EndpointConnectionFailedEvent extends AbstractEvent {

  private final long attempt;
  private final Throwable cause;
  private final @Nullable Boolean targetInCurrentTopology;
  private final @Nullable ConnectStage stage;
  private final @Nullable ConnectionFailure category;
  private final boolean tls;

  public EndpointConnectionFailedEvent(Severity severity, Duration duration, EndpointContext context,
                                       long attempt, Throwable cause,
                                       @Nullable Boolean targetInCurrentTopology) {
    super(severity, Category.ENDPOINT, duration, context);
    this.attempt = attempt;
    this.cause = cause;
    this.targetInCurrentTopology = targetInCurrentTopology;
    this.stage = null;
    this.category = null;
    this.tls = false;
  }

  /**
   * @param stage the stage the attempt reached, if known.
   * @param category why the attempt failed.
   * @param tls whether the connection uses TLS.
   */
  public EndpointConnectionFailedEvent(Severity severity, Duration duration, EndpointContext context,
                                       long attempt, Throwable cause,
                                       @Nullable Boolean targetInCurrentTopology,
                                       @Nullable ConnectStage stage, ConnectionFailure category, boolean tls) {
    super(severity, Category.ENDPOINT, duration, context);
    this.attempt = attempt;
    this.cause = cause;
    this.targetInCurrentTopology = targetInCurrentTopology;
    this.stage = stage;
    this.category = category;
    this.tls = tls;
  }

  public long attempt() {
    return attempt;
  }

  @Override
  public Throwable cause() {
    return cause;
  }

  @Override
  public String description() {
    if (category != null) {
      String at = stage == null ? "" : " at stage " + stage;
      // The category already says what kind of error it was, except for Other.
      String err = cause == null ? "" : " (" + errorDetail(category, cause) + ")";
      String topology = Boolean.FALSE.equals(targetInCurrentTopology) ? "; node is no longer in the topology" : "";
      return "Connect attempt " + attempt + " failed" + at + " (" + (tls ? "TLS" : "no TLS") + "): "
        + category + err + topology;
    }
    String msg = cause == null ? "" : " because of " + cause.getClass().getSimpleName() + ": " + cause.getMessage();
    String isTargetInTopology = targetInCurrentTopology == null
      ? ""
      : " (targetInCurrentTopology=" + targetInCurrentTopology + ")";
    return "Connect attempt " + attempt + " failed" + msg + isTargetInTopology;
  }

  private static String errorDetail(ConnectionFailure category, Throwable cause) {
    String type = cause.getClass().getSimpleName();
    if (cause.getMessage() == null) {
      return type;
    }
    return category == ConnectionFailure.OTHER ? type + ": " + cause.getMessage() : cause.getMessage();
  }

}

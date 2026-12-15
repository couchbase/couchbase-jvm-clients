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
import com.couchbase.client.core.endpoint.EndpointContext;
import com.couchbase.client.core.service.ServiceType;
import com.couchbase.client.core.util.CbDurations;
import reactor.util.annotation.Nullable;

import java.time.Duration;

/**
 * This event is generated when an endpoint is correctly disconnected.
 *
 * @since 2.0.0
 */
public class EndpointDisconnectedEvent extends AbstractEvent {

  private final @Nullable Duration uptime;
  private final @Nullable String reason;

  /**
   * Creates a new endpoint disconnected event.
   *
   * @param duration the duration of the event.
   * @param context the context.
   */
  public EndpointDisconnectedEvent(final Duration duration, final EndpointContext context) {
    super(Severity.DEBUG, Category.ENDPOINT, duration, context);
    this.uptime = null;
    this.reason = null;
  }

  /**
   * Creates a new endpoint disconnected event, for a connection that was in use.
   *
   * @param duration how long closing took.
   * @param context the context.
   * @param uptime how long the connection was up.
   * @param reason why the SDK closed it.
   */
  public EndpointDisconnectedEvent(final Duration duration, final EndpointContext context,
                                   final Duration uptime, final String reason) {
    // KV connections should stay up, so closing one is significant.  HTTP connections come and go.
    super(context.serviceType() == ServiceType.KV ? Severity.INFO : Severity.DEBUG, Category.ENDPOINT, duration, context);
    this.uptime = uptime;
    this.reason = reason;
  }

  @Override
  public String description() {
    if (uptime == null) {
      return "Endpoint disconnected successfully";
    }
    return "Closed after " + CbDurations.formatForLog(uptime) + ": " + reason;
  }
}

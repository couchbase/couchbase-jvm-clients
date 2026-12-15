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

import java.time.Duration;
import java.util.SortedMap;

/**
 * This event is published when an endpoint is connected properly.
 *
 * @since 2.0.0
 */
public class EndpointConnectedEvent extends AbstractEvent {

  private final SortedMap<String, Duration> timings;
  private final int attempt;
  private final String tls;
  private final String stageTimings;

  public EndpointConnectedEvent(Duration duration, EndpointContext context,
                                final SortedMap<String, Duration> timings) {
    super(Severity.DEBUG, Category.ENDPOINT, duration, context);
    this.timings = timings;
    this.attempt = 0;
    this.tls = null;
    this.stageTimings = null;
  }

  /**
   * @param attempt the attempt number, starting at 1.
   * @param tls the TLS protocol and cipher suite, or "no TLS".
   * @param stageTimings how long each connect stage took, for the log line, or "" if none.
   */
  public EndpointConnectedEvent(Duration duration, EndpointContext context,
                                final SortedMap<String, Duration> timings, final int attempt, final String tls,
                                final String stageTimings) {
    // KV connections should stay up, so each one is significant.  HTTP connections come and go.
    super(context.serviceType() == ServiceType.KV ? Severity.INFO : Severity.DEBUG, Category.ENDPOINT, duration, context);
    this.timings = timings;
    this.attempt = attempt;
    this.tls = tls;
    this.stageTimings = stageTimings;
  }

  @Override
  public String description() {
    if (tls == null) {
      String tm = timings == null || timings.isEmpty() ? "no timings" : "Timings: " + timings;
      return "Endpoint connected successfully (" + tm + ")";
    }
    return "Connected (" + tls + "), attempt " + attempt + (stageTimings.isEmpty() ? "" : " (" + stageTimings + ")");
  }

  /**
   * Returns the timings captured as part of the endpoint connection process.
   *
   * @return the connect timings if present.
   */
  public SortedMap<String, Duration> timings() {
    return timings;
  }
}

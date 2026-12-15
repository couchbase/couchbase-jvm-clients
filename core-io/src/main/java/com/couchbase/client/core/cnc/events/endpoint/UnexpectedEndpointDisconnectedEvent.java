/*
 * Copyright (c) 2019 Couchbase, Inc.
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

import com.couchbase.client.core.cnc.AbstractContext;
import com.couchbase.client.core.cnc.AbstractEvent;
import com.couchbase.client.core.cnc.Context;
import com.couchbase.client.core.endpoint.EndpointContext;
import com.couchbase.client.core.util.CbDurations;
import reactor.util.annotation.Nullable;

import java.time.Duration;
import java.util.Map;
import java.util.concurrent.TimeUnit;

/**
 * This event is usually raised if the server closes the socket and the client didn't expect it.
 */
public class UnexpectedEndpointDisconnectedEvent extends AbstractEvent {

  /**
   * How many requests were outstanding when the socket is closed.
   */
  private final int outstandingBeforeInactive;

  /**
   * For how long the socket was connected in nanoseconds.
   */
  private final long connectedForNs;

  private final EndpointContext endpointContext;

  private final boolean detailed;
  private final @Nullable Boolean targetInCurrentTopology;
  private final @Nullable String reason;
  private final boolean tracksOutstanding;

  public UnexpectedEndpointDisconnectedEvent(final EndpointContext context, final int outstandingBeforeInactive,
                                             final long connectedForNs) {
    super(Severity.WARN, Category.ENDPOINT, Duration.ZERO, context);
    this.outstandingBeforeInactive = outstandingBeforeInactive;
    this.connectedForNs = connectedForNs;
    this.endpointContext = context;
    this.detailed = false;
    this.targetInCurrentTopology = null;
    this.reason = null;
    this.tracksOutstanding = false;
  }

  /**
   * @param targetInCurrentTopology whether the node is in the current topology, or null if unknown.
   * @param reason why the connection ended, e.g. the underlying error or "closed by server".
   * @param tracksOutstanding whether the endpoint counts outstanding requests (non-pipelined, i.e. HTTP),
   *   so outstandingBeforeInactive tells whether it was idle.
   */
  public UnexpectedEndpointDisconnectedEvent(final EndpointContext context, final int outstandingBeforeInactive,
                                             final long connectedForNs,
                                             final @Nullable Boolean targetInCurrentTopology,
                                             final String reason,
                                             final boolean tracksOutstanding) {
    super(severity(targetInCurrentTopology, tracksOutstanding && outstandingBeforeInactive == 0),
      Category.ENDPOINT, Duration.ZERO, context);
    this.outstandingBeforeInactive = outstandingBeforeInactive;
    this.connectedForNs = connectedForNs;
    this.endpointContext = context;
    this.detailed = true;
    this.targetInCurrentTopology = targetInCurrentTopology;
    this.reason = reason;
    this.tracksOutstanding = tracksOutstanding;
  }

  private static Severity severity(@Nullable Boolean targetInCurrentTopology, boolean idle) {
    // An HTTP connection lost while idle is routine, e.g. the server or a load balancer closing a keep-alive.
    if (idle) {
      return Severity.DEBUG;
    }
    // Once the node has left the topology, losing the connection to it is expected.
    return Boolean.FALSE.equals(targetInCurrentTopology) ? Severity.INFO : Severity.WARN;
  }

  @Override
  public String description() {
    if (!detailed) {
      return "The remote side disconnected the endpoint unexpectedly";
    }
    String uptime = CbDurations.formatForLog(Duration.ofNanos(connectedForNs));
    String start;
    if (!tracksOutstanding) {
      start = "Disconnected unexpectedly after " + uptime;
    } else if (outstandingBeforeInactive == 0) {
      start = "Idle connection closed after " + uptime;
    } else {
      start = "Disconnected unexpectedly after " + uptime + " with "
        + (outstandingBeforeInactive == 1 ? "a request" : outstandingBeforeInactive + " requests") + " in flight";
    }
    return start + ": " + reason
      + (Boolean.FALSE.equals(targetInCurrentTopology) ? "; node is no longer in the topology" : "; reconnecting");
  }

  @Override
  public Context context() {
    return new AbstractContext() {
      @Override
      public void injectExportableParams(final Map<String, Object> input) {
        endpointContext.injectExportableParams(input);

        input.put("connectedForMs", TimeUnit.NANOSECONDS.toMillis(connectedForNs));
        input.put("numOutstandingRequests", outstandingBeforeInactive);
      }
    };
  }

}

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

package com.couchbase.client.core.endpoint;

import com.couchbase.client.core.deps.io.netty.channel.Channel;
import com.couchbase.client.core.io.netty.kv.ChannelAttributes;
import com.couchbase.client.core.util.HostAndPort;
import org.jspecify.annotations.Nullable;

import java.net.InetSocketAddress;
import java.time.Duration;
import java.util.Optional;

// One attempt by an endpoint to connect.
final class ConnectAttempt {
  private final int number;
  private final long startNanos = System.nanoTime();
  private volatile @Nullable Channel channel;

  ConnectAttempt(int number) {
    this.number = number;
  }

  int number() {
    return number;
  }

  Duration elapsed() {
    return Duration.ofNanos(System.nanoTime() - startNanos);
  }

  @Nullable Channel channel() {
    return channel;
  }

  void channel(Channel channel) {
    this.channel = channel;
  }

  static @Nullable HostAndPort localSocket(Channel channel) {
    if (channel.localAddress() instanceof InetSocketAddress) {
      // it will always be an inet socket address, but to safeguard for testing mocks...
      InetSocketAddress so = (InetSocketAddress) channel.localAddress();
      return new HostAndPort(so.getHostString(), so.getPort());
    }
    return null;
  }

  // The endpoint context, plus the local address and connection ID of the given channel.
  static EndpointContext withConnection(EndpointContext endpointContext, @Nullable HostAndPort localSocket, Channel channel) {
    return new EndpointContext(
      endpointContext,
      endpointContext.remoteSocket(),
      endpointContext.circuitBreaker(),
      endpointContext.serviceType(),
      Optional.ofNullable(localSocket),
      endpointContext.bucket(),
      Optional.ofNullable(channel.attr(ChannelAttributes.CHANNEL_ID_KEY).get())
    );
  }
}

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
import com.couchbase.client.core.deps.io.netty.channel.ChannelHandler;
import com.couchbase.client.core.deps.io.netty.channel.ChannelHandlerContext;
import com.couchbase.client.core.deps.io.netty.channel.ChannelInboundHandlerAdapter;
import com.couchbase.client.core.deps.io.netty.handler.ssl.SslHandler;
import com.couchbase.client.core.deps.io.netty.util.concurrent.Future;
import com.couchbase.client.core.io.netty.kv.ChannelAttributes;
import com.couchbase.client.core.io.netty.kv.ConnectTimings;
import com.couchbase.client.core.io.netty.kv.ErrorMapLoadingHandler;
import com.couchbase.client.core.io.netty.kv.FeatureNegotiatingHandler;
import com.couchbase.client.core.io.netty.kv.SaslAuthenticationHandler;
import com.couchbase.client.core.io.netty.kv.SaslListMechanismsHandler;
import com.couchbase.client.core.io.netty.kv.SelectBucketHandler;
import com.couchbase.client.core.util.HostAndPort;
import org.jspecify.annotations.Nullable;

import java.net.InetSocketAddress;
import java.time.Duration;
import java.util.Optional;

// One attempt by an endpoint to connect: what the connected and connect failed lines report about it.
final class ConnectAttempt {
  private final int number;
  private final long startNanos = System.nanoTime();
  private volatile @Nullable Channel channel;
  // Set once TCP connected.
  private volatile @Nullable HostAndPort localSocket;
  // Set once TCP connected, if TLS is enabled.  Kept here because Netty removes the SslHandler when the channel closes.
  private volatile @Nullable Future<Channel> tlsHandshake;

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

  // Add first to the channel's pipeline, to record when TCP connects.
  ChannelHandler tcpConnectedRecorder() {
    return new ChannelInboundHandlerAdapter() {
      @Override
      public void channelActive(ChannelHandlerContext ctx) {
        localSocket = localSocket(ctx.channel());
        SslHandler sslHandler = ctx.pipeline().get(SslHandler.class);
        tlsHandshake = sslHandler == null ? null : sslHandler.handshakeFuture();
        ctx.fireChannelActive();
        ctx.pipeline().remove(this);
      }
    };
  }

  // The context for a failed attempt: once TCP connected, the server may have logged the connection, so add its ID.
  EndpointContext failedContext(EndpointContext endpointContext) {
    Channel ch = channel;
    HostAndPort local = localSocket;
    return ch == null || local == null ? endpointContext : withConnection(endpointContext, local, ch);
  }

  // The stage a failed attempt reached.  Never throws.
  @Nullable ConnectStage failedStage() {
    try {
      Channel ch = channel;
      if (ch == null) {
        return null;
      }
      if (localSocket == null) {
        return ConnectStage.TCP;
      }
      Future<Channel> tls = tlsHandshake;
      if (tls != null && !tls.isSuccess()) {
        return ConnectStage.TLS;
      }
      Class<?> step = ConnectTimings.firstNotSucceeded(ch);
      if (step == null) {
        // No handshake step has started (so the failure came before HELLO was sent), or all of them succeeded.
        return ConnectTimings.toMap(ch).isEmpty() ? ConnectStage.HELLO : null;
      }
      if (step == FeatureNegotiatingHandler.class || step == ErrorMapLoadingHandler.class) {
        return ConnectStage.HELLO;
      }
      if (step == SaslListMechanismsHandler.class || step == SaslAuthenticationHandler.class) {
        return ConnectStage.AUTH;
      }
      if (step == SelectBucketHandler.class) {
        return ConnectStage.SELECT_BUCKET;
      }
      return null;
    } catch (Throwable t) {
      return null;
    }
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

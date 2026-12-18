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

package com.couchbase.client.core.endpoint;

import com.couchbase.client.core.CoreResources;
import com.couchbase.client.core.annotation.Stability;
import com.couchbase.client.core.cnc.Event;
import com.couchbase.client.core.cnc.events.endpoint.EndpointConnectedEvent;
import com.couchbase.client.core.cnc.events.endpoint.EndpointConnectionAbortedEvent;
import com.couchbase.client.core.cnc.events.endpoint.EndpointConnectionFailedEvent;
import com.couchbase.client.core.cnc.events.endpoint.EndpointConnectionIgnoredEvent;
import com.couchbase.client.core.cnc.events.endpoint.EndpointDisconnectedEvent;
import com.couchbase.client.core.cnc.events.endpoint.EndpointDisconnectionFailedEvent;
import com.couchbase.client.core.cnc.events.endpoint.EndpointStateChangedEvent;
import com.couchbase.client.core.cnc.events.endpoint.EndpointWriteFailedEvent;
import com.couchbase.client.core.cnc.events.endpoint.UnexpectedEndpointConnectionFailedEvent;
import com.couchbase.client.core.cnc.events.endpoint.UnexpectedEndpointDisconnectedEvent;
import com.couchbase.client.core.config.ClusterConfig;
import com.couchbase.client.core.deps.io.netty.bootstrap.Bootstrap;
import com.couchbase.client.core.deps.io.netty.buffer.ByteBufAllocator;
import com.couchbase.client.core.deps.io.netty.buffer.PooledByteBufAllocator;
import com.couchbase.client.core.deps.io.netty.channel.Channel;
import com.couchbase.client.core.deps.io.netty.channel.ChannelFuture;
import com.couchbase.client.core.deps.io.netty.channel.ChannelFutureListener;
import com.couchbase.client.core.deps.io.netty.channel.ChannelInitializer;
import com.couchbase.client.core.deps.io.netty.channel.ChannelOutboundBuffer;
import com.couchbase.client.core.deps.io.netty.channel.ChannelOption;
import com.couchbase.client.core.deps.io.netty.channel.ChannelPipeline;
import com.couchbase.client.core.deps.io.netty.channel.WriteBufferWaterMark;
import com.couchbase.client.core.deps.io.netty.channel.epoll.EpollChannelOption;
import com.couchbase.client.core.deps.io.netty.handler.ssl.SslHandler;
import com.couchbase.client.core.deps.io.netty.handler.codec.DecoderException;
import com.couchbase.client.core.diagnostics.EndpointDiagnostics;
import com.couchbase.client.core.diagnostics.InternalEndpointDiagnostics;
import com.couchbase.client.core.env.CoreEnvironment;
import com.couchbase.client.core.env.IoConfig;
import com.couchbase.client.core.env.SecurityConfig;
import com.couchbase.client.core.error.SecurityException;
import com.couchbase.client.core.io.netty.EventLoopGroupAndType;
import com.couchbase.client.core.io.netty.PipelineErrorHandler;
import com.couchbase.client.core.io.netty.SslHandlerFactory;
import com.couchbase.client.core.io.netty.SslSessionLoggingHandler;
import com.couchbase.client.core.io.netty.TrafficCaptureHandler;
import com.couchbase.client.core.io.netty.kv.ChannelAttributes;
import com.couchbase.client.core.io.netty.kv.ConnectTimings;
import com.couchbase.client.core.io.netty.kv.KeyValueMessageHandler;
import com.couchbase.client.core.msg.CancellationReason;
import com.couchbase.client.core.msg.Request;
import com.couchbase.client.core.msg.RequestContext;
import com.couchbase.client.core.msg.Response;
import com.couchbase.client.core.periodicstats.PeriodicStatsCollector;
import com.couchbase.client.core.retry.RetryOrchestrator;
import com.couchbase.client.core.retry.RetryReason;
import com.couchbase.client.core.retry.reactor.Retry;
import com.couchbase.client.core.retry.reactor.RetryContext;
import com.couchbase.client.core.service.ServiceContext;
import com.couchbase.client.core.service.ServiceType;
import com.couchbase.client.core.util.CbDurations;
import com.couchbase.client.core.util.HostAndPort;
import com.couchbase.client.core.util.SingleStateful;
import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.publisher.SignalType;
import reactor.util.context.Context;

import java.net.ConnectException;
import java.net.InetSocketAddress;
import java.net.SocketAddress;
import java.time.Duration;
import java.util.Optional;
import java.util.Random;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.function.Supplier;


import static com.couchbase.client.core.logging.RedactableArgument.redactMeta;
import static com.couchbase.client.core.logging.RedactableArgument.redactSystem;
import static com.couchbase.client.core.util.CbStrings.toPaddedHexUpper;
import static com.couchbase.client.core.util.CbThrowables.filterStackTrace;

/**
 * This {@link BaseEndpoint} implements all common logic for endpoints that wrap the IO layer.
 *
 * <p>In addition to just wrapping a netty channel, this implementation is also a circuit breaker
 * which is configurable and then determines base on the config if the circuit should be open
 * or closed. Half-Open states will allow canaries to go in and eventually open it again if they
 * are deemed okay.</p>
 *
 * @since 2.0.0
 */
public abstract class BaseEndpoint implements Endpoint {
  private static final Logger log = LoggerFactory.getLogger(BaseEndpoint.class);

  /**
   * The context key of a subscription's own onErrorDropped hook, which Reactor uses instead of the global one.
   * The same as Reactor's {@code Hooks.KEY_ON_ERROR_DROPPED}, which isn't public.
   */
  private static final String REACTOR_LOCAL_ON_ERROR_DROPPED_HOOK = "reactor.onErrorDropped.local";

  private static final String ALLOCATOR_SYSTEM_PROPERTY_NAME = "com.couchbase.client.core.deps.io.netty.allocator.type";
  private static final Duration TARGET_ABSENT_BEFORE_DISCONNECT = Duration.ofSeconds(
    Long.parseLong(System.getProperty("com.couchbase.endpoint.targetAbsentBeforeDisconnectSeconds", "60")));
  private static final ByteBufAllocator allocator;

  // Netty 4.2 changed the default allocator from `pooled` to `adaptive`.
  // To minimize risk, we'll continue defaulting to `pooled` for a while
  // as recommended by https://netty.io/wiki/netty-4.2-migration-guide.html
  static {
    String propertyValue = System.getProperty(ALLOCATOR_SYSTEM_PROPERTY_NAME);
    if (propertyValue == null) {
      allocator = PooledByteBufAllocator.DEFAULT;

      log.debug("ByteBufAllocator: Defaulting to {}." +
          " A future version of the Couchbase SDK might default to AdaptiveByteBufAllocator instead." +
          " If you'd like to use AdaptiveByteBufAllocator now, set the Java system property '{}' to 'adaptive'." +
          " If you'd like to isolate yourself from future changes to the default, set the property to 'pooled'.",
        allocator,
        ALLOCATOR_SYSTEM_PROPERTY_NAME
      );

    } else {
      allocator = ByteBufAllocator.DEFAULT;

      log.debug("ByteBufAllocator: Using {} because the Java system property '{}' was set to '{}'.",
        allocator,
        ALLOCATOR_SYSTEM_PROPERTY_NAME,
        propertyValue
      );
    }
  }

  /**
   * Holds the current state of this endpoint.
   */
  private final SingleStateful<EndpointState> state;

  /**
   * The related context to use.
   */
  final AtomicReference<EndpointContext> endpointContext;

  /**
   * If instructed to disconnect, disrupts any connecting attempts
   * and shuts down the underlying channel if any.
   */
  private final AtomicBoolean disconnect;

  /**
   * The circuit breaker used for this endpoint.
   */
  private final CircuitBreaker circuitBreaker;

  /**
   * Check if the circuit breaker is enabled.
   */
  private final boolean circuitBreakerEnabled;

  /**
   * If the current endpoint is free or not.
   *
   * <p>Note that the value is not tracked if pipelined = true, since we only need it
   * to check if the endpoint is free or not. And it is always free for pipelined endpoints.</p>
   */
  private final AtomicInteger outstandingRequests;

  /**
   * The event loop group used for this endpoint, passed to netty.
   */
  private final EventLoopGroupAndType eventLoopGroup;

  private final CircuitBreaker.CompletionCallback circuitBreakerCallback;

  private final ServiceType serviceType;

  /**
   * If this endpoint supports pipelining.
   */
  private final boolean pipelined;

  private final String hostname;

  private final int port;

  /**
   * Once connected, contains the channel to work with.
   */
  volatile Channel channel;

  // The channel whose end was already logged as an unexpected disconnect, so closing it later doesn't log it again.
  private volatile @Nullable Channel reportedDisconnect;

  /**
   * Holds the unix nanotime when the last response completed.
   */
  private volatile long lastResponseTimestamp;

  /**
   * Holds the timestamp this endpoint was last successfully connected.
   */
  private volatile long lastConnectedAt;

  /**
   * Holds the reason why the last connect attempt failed, if any.
   * <p>
   * Note that once the endpoint connects successfully, this error is discarded.
   */
  private volatile Throwable lastConnectAttemptFailure;

  private long firstSawTargetAbsentNanos = 0;

  /**
   * Set while a connection is established and not yet counted in the periodic stats as an unexpected disconnect
   * or closed, so each connection is counted as exactly one of the two.
   */
  private final AtomicBoolean establishedNotYetCounted = new AtomicBoolean(false);

  /**
   * Why the SDK is disconnecting this endpoint, for the periodic stats.
   *
   * <p>Set before disconnect() runs, as that may be deferred.</p>
   */
  private volatile DisconnectReason disconnectReason = DisconnectReason.UNSPECIFIED;

  /**
   * Constructor to create a new endpoint, usually called by subclasses.
   *
   * @param hostname the remote hostname.
   * @param port the remote port.
   * @param eventLoopGroup the netty event loop group to use.
   * @param serviceContext the core context.
   * @param circuitBreakerConfig the circuit breaker config used.
   */
  BaseEndpoint(final String hostname, final int port, final EventLoopGroupAndType eventLoopGroup,
               final ServiceContext serviceContext, final CircuitBreakerConfig circuitBreakerConfig,
               final ServiceType serviceType, final boolean pipelined) {
    disconnect = new AtomicBoolean(false);
    this.hostname = hostname;
    this.port = port;
    this.pipelined = pipelined;
    if (circuitBreakerConfig.enabled()) {
      this.circuitBreaker = new LazyCircuitBreaker(circuitBreakerConfig);
      this.circuitBreakerEnabled = true;
    } else {
      this.circuitBreaker = NoopCircuitBreaker.INSTANCE;
      this.circuitBreakerEnabled = false;
    }
    this.circuitBreakerCallback = circuitBreakerConfig.completionCallback();

    this.endpointContext = new AtomicReference<>(
      new EndpointContext(serviceContext, new HostAndPort(hostname, port), circuitBreaker, serviceType,
        Optional.empty(), serviceContext.bucket(), Optional.empty())
    );
    this.state = SingleStateful.fromInitial(
      EndpointState.DISCONNECTED,
      (from, to) -> serviceContext.environment().eventBus().publish(new EndpointStateChangedEvent(endpointContext.get(), from, to))
    );

    this.outstandingRequests = new AtomicInteger(0);
    this.lastResponseTimestamp = 0;
    this.eventLoopGroup = eventLoopGroup;
    this.serviceType = serviceType;
  }

  @Override
  public EndpointContext context() {
    return endpointContext.get();
  }

  /**
   * Returns the initialize which adds endpoint-specific handlers to the pipeline.
   */
  protected abstract PipelineInitializer pipelineInitializer();

  /**
   * Starts the connect process of this endpoint.
   *
   * <p>Note that if the current state is not {@link EndpointState#DISCONNECTED}, this method
   * will do nothing.</p>
   */
  @Override
  public void connect() {
    if (state.compareAndTransition(EndpointState.DISCONNECTED, EndpointState.CONNECTING)) {
      reconnect();
    }
  }

  /**
   * Helper method to create the remote address this endpoint will (re)connect to.
   *
   * <p>Note that this method has been refactored out so it can be overridden for local testing.</p>
   */
  protected SocketAddress remoteAddress() {
    final EndpointContext ctx = endpointContext.get();
    return InetSocketAddress.createUnresolved(ctx.remoteSocket().host(), ctx.remoteSocket().port());
  }

  /**
   * Pad the long input into a string encoded hex value.
   *
   * @param input the number to format.
   * @return the padded long hex value.
   */
  private static String paddedHex(long input) {
    return toPaddedHexUpper(input);
  }

  private static String getChannelId(Channel channel, EndpointContext endpointContext) {
    String channelId = "0x" + channel.id().asShortText();

    long convertedChannelId;
    try {
      convertedChannelId = channelId.equals("0xembedded") ? 1L : Long.decode(channelId);
    } catch (NumberFormatException ex) {
      // This is just a safeguard in place should the netty channel ID
      // format ever change and trigger a failure of decoding the channel ID into a long
      convertedChannelId = new Random().nextInt();
    }

    String paddedChannelId = paddedHex(convertedChannelId);
    return paddedHex(endpointContext.id()) + "/" + paddedChannelId;
  }

  /**
   * This method performs the actual connecting logic.
   *
   * <p>It is called reconnect since it works both in the case where an initial attempt is made
   * but also when the underlying channel is closed or the previous connect attempt was
   * unsuccessful.</p>
   */
  private void reconnect() {
    if (disconnect.get()) {
      return;
    }
    state.transition(EndpointState.CONNECTING);

    final EndpointContext endpointContext = this.endpointContext.get();

    final AtomicInteger attemptCount = new AtomicInteger();
    final AtomicReference<ConnectAttempt> currentAttempt = new AtomicReference<>(new ConnectAttempt(0));
    // Periodic stats: whether the current attempt got as far as connecting, so its failure is counted.
    final AtomicBoolean attemptStarted = new AtomicBoolean(false);
    Mono
      .defer((Supplier<Mono<Channel>>) () -> {
        ConnectAttempt attempt = new ConnectAttempt(attemptCount.incrementAndGet());
        currentAttempt.set(attempt);
        CoreEnvironment env = endpointContext.environment();

        long connectTimeoutMs = env
          .timeoutConfig()
          .connectTimeout()
          .toMillis();

        if (eventLoopGroup.group().isShutdown()) {
          throw new IllegalStateException("Event Loop is already shut down, not pursuing connect attempt!");
        }

        IoConfig io = env.ioConfig();
        WriteBufferWaterMark writeBufferWaterMark = new WriteBufferWaterMark(
          io.lowWaterMark().bytesAsInt(),
          io.highWaterMark().bytesAsInt()
        );

        final Bootstrap channelBootstrap = eventLoopGroup.newBootstrap()
          .remoteAddress(remoteAddress())
          .option(ChannelOption.CONNECT_TIMEOUT_MILLIS, (int) connectTimeoutMs)
          .option(ChannelOption.WRITE_BUFFER_WATER_MARK, writeBufferWaterMark)
          .option(ChannelOption.ALLOCATOR, allocator)
          .handler(new ChannelInitializer<Channel>() {
            @Override
            protected void initChannel(final Channel ch) {
              ChannelPipeline pipeline = ch.pipeline();
              ch.attr(ChannelAttributes.CHANNEL_ID_KEY).set(getChannelId(ch, endpointContext));
              pipeline.addFirst(attempt.tcpConnectedRecorder());

              SecurityConfig config = env.securityConfig();
              if (config.tlsEnabled()) {
                try {
                  pipeline.addFirst(
                    SslHandlerFactory.get(ch.alloc(), config, endpointContext),
                    SslSessionLoggingHandler.INSTANCE
                  );
                } catch (Exception e) {
                  throw new SecurityException("Could not instantiate SSL Handler", e);
                }
              }
              if (env.ioConfig().servicesToCapture().contains(serviceType)) {
                pipeline.addLast(TrafficCaptureHandler.class.getName(), new TrafficCaptureHandler(endpointContext));
              }
              pipelineInitializer().init(BaseEndpoint.this, pipeline);
              pipeline.addLast(new PipelineErrorHandler(BaseEndpoint.this));
            }
          });

        Optional.ofNullable(io.sendBuffer()).ifPresent(it -> channelBootstrap.option(ChannelOption.SO_SNDBUF, it.bytesAsInt()));
        Optional.ofNullable(io.receiveBuffer()).ifPresent(it -> channelBootstrap.option(ChannelOption.SO_RCVBUF, it.bytesAsInt()));

        if (env.ioConfig().tcpKeepAlivesEnabled() && !eventLoopGroup.isLocal()) {
          channelBootstrap.option(ChannelOption.SO_KEEPALIVE, true);
          if (eventLoopGroup.isEpoll()) {
            // Nb at least on some platforms, some keepalive settings will raise `setsockopt() failed: Invalid argument` if 0 is provided.
            if (!env.ioConfig().tcpKeepAliveTime().isZero()) {
              int keepIdleSeconds = Math.toIntExact(CbDurations.getSecondsCeil(env.ioConfig().tcpKeepAliveTime()));
              channelBootstrap.option(EpollChannelOption.TCP_KEEPIDLE, keepIdleSeconds);
            }
            if (!env.ioConfig().tcpKeepAliveInterval().isZero()) {
              int keepIntervalSeconds = Math.toIntExact(CbDurations.getSecondsCeil(env.ioConfig().tcpKeepAliveInterval()));
              channelBootstrap.option(EpollChannelOption.TCP_KEEPINTVL, keepIntervalSeconds);
            }
            if (env.ioConfig().tcpKeepAliveCount() != 0) {
              channelBootstrap.option(EpollChannelOption.TCP_KEEPCNT, env.ioConfig().tcpKeepAliveCount());
            }
          }
        }

        if (!env.ioConfig().tcpUserTimeout().isZero() && eventLoopGroup.isEpoll()) {
          int userTimeoutMillis = Math.toIntExact(env.ioConfig().tcpUserTimeout().toMillis());
          channelBootstrap.option(EpollChannelOption.TCP_USER_TIMEOUT, userTimeoutMillis);
        }

        if (log.isDebugEnabled()) {
          log.debug("Attempting to connect to {} with socket options: {}", redactSystem(remoteAddress()), channelBootstrap.config().options());
        }

        state.transition(EndpointState.CONNECTING);
        attemptStarted.set(true);
        ChannelFuture connectFuture = channelBootstrap.connect();
        attempt.channel(connectFuture.channel());
        return channelFutureIntoMono(connectFuture)
          .flatMap(this::awaitTlsHandshakeIfHttp)
          // Netty completes this "connect" future immediately _prior_ to calling channelActive.
          // Publishing on a different scheduler ensures any writes triggered by "connect"
          // happen _after_ Netty calls channelActive. This is important because some requests
          // encode themselves differently depending on values initialized in channelActive.
          .publishOn(endpointContext.environment().scheduler())
          .timeout(endpointContext.environment().timeoutConfig().connectTimeout())
          // If the attempt times out, close its channel. This also fails the connect (or KV handshake) if it's still
          // in progress. Otherwise a connection that completes after the timeout would be left open, unused.
          .doOnError(TimeoutException.class, e -> connectFuture.channel().close());
      })
      .onErrorResume(throwable -> {
        boolean startedAttemptFailed = attemptStarted.getAndSet(false);
        state.transition(EndpointState.DISCONNECTED);
        if (disconnect.get()) {
          endpointContext.environment().eventBus().publish(
            new EndpointConnectionAbortedEvent(
              currentAttempt.get().elapsed(),
              endpointContext,
              ConnectTimings.toMap(currentAttempt.get().channel()))
          );
          return Mono.empty();
        } else {
          if (startedAttemptFailed) {
            // The raw failure: doOnRetry annotates it in a way that hides connect timeouts.
            periodicStats().recordConnectFailure(serviceType, throwable);
          }
          return Mono.error(throwable);
        }
      })
      .retryWhen(Retry
        .any()
        .exponentialBackoff(Duration.ofMillis(32), Duration.ofMillis(4096))
        .retryMax(Long.MAX_VALUE)
        .doOnRetry(retryContext -> publishConnectFailed(endpointContext, currentAttempt.get(), retryContext))
        .toReactorRetry()
      )
      // A connect attempt can fail just as the connect timeout fires (Netty's connect timeout, and the KV handshake
      // timeouts, have the same deadline). Reactor then drops the late failure; log it quietly, instead of letting
      // Reactor's global onErrorDropped hook log it as an error.
      .contextWrite(Context.of(REACTOR_LOCAL_ON_ERROR_DROPPED_HOOK, (Consumer<Throwable>) e ->
        log.debug("Ignoring a connect failure that arrived after the connect attempt ended; {}", endpointContext, e)
      ))
      .subscribe(
        // Called once the endpoint connects.
        channel -> {
          long now = System.nanoTime();
          if (disconnect.get()) {
            this.channel = null;
            endpointContext.environment().eventBus().publish(new EndpointConnectionIgnoredEvent(
              currentAttempt.get().elapsed(),
              endpointContext,
              ConnectTimings.toMap(channel)
            ));
            closeChannel(channel, false);
          } else {
            this.lastConnectAttemptFailure = null;
            this.channel = channel;

            ConnectAttempt attempt = currentAttempt.get();
            EndpointContext newContext = ConnectAttempt.withConnection(endpointContext, ConnectAttempt.localSocket(channel), channel);
            this.endpointContext.get().environment().eventBus().publish(new EndpointConnectedEvent(
              attempt.elapsed(),
              newContext,
              ConnectTimings.toMap(channel),
              attempt.number(),
              ConnectAttempt.describeTls(channel),
              ConnectAttempt.describeTimings(channel)
            ));
            this.endpointContext.set(newContext);
            this.circuitBreaker.reset();
            lastConnectedAt = now;
            periodicStats().recordConnectSuccess(serviceType);
            establishedNotYetCounted.set(true);
            state.transition(EndpointState.CONNECTED);
            // The channel may have closed before we got here (e.g. the server rejected the client
            // certificate just after the TLS handshake), when notifyChannelInactive would have ignored it.
            if (!channel.isActive()) {
              notifyChannelInactive(channel.attr(ChannelAttributes.CLOSE_REASON_KEY).get(), null);
            }
          }
        },
        error -> endpointContext.environment().eventBus().publish(
          new UnexpectedEndpointConnectionFailedEvent(
            currentAttempt.get().elapsed(),
            endpointContext,
            error)
        )
      );
  }

  private void publishConnectFailed(EndpointContext endpointContext, ConnectAttempt attempt, RetryContext<Object> retryContext) {
    Throwable ex = retryContext.exception();

    Duration duration = ex instanceof TimeoutException
      ? endpointContext.environment().timeoutConfig().connectTimeout()
      : attempt.elapsed();

    // Before annotateConnectException, which hides a ConnectTimeoutException.
    ConnectionFailure category = ConnectionFailure.categorize(ex);

    ex = trimNettyFromStackTrace(annotateConnectException(ex));
    lastConnectAttemptFailure = ex;

    Boolean targetInTopology = maybeDisconnectIfEndpointNoLongerInTopology(endpointContext, retryContext);

    // We drop the severity for the BucketNotFoundException because it shows up when
    // bootstrapping against MDS clusters and nodes with no kv service enabled on it
    // that is bucket aware. If a bucket really does not exist we'll get an auth
    // exception instead.
    // Once the node has left the topology, failing to reach it is expected.
    Event.Severity severity = category == ConnectionFailure.BUCKET_NOT_ON_NODE
      ? Event.Severity.DEBUG
      : Boolean.FALSE.equals(targetInTopology) ? Event.Severity.INFO : Event.Severity.WARN;

    endpointContext.environment().eventBus().publish(new EndpointConnectionFailedEvent(
      severity,
      duration,
      attempt.failedContext(endpointContext),
      retryContext.iteration(),
      ex,
      targetInTopology,
      attempt.failedStage(),
      category,
      endpointContext.environment().securityConfig().tlsEnabled()
    ));
  }

  // Why a connection ended, for the unexpected disconnect line.  Never throws.
  private static String describeDisconnectCause(@Nullable Throwable cause) {
    try {
      if (cause == null) {
        return "closed by server";
      }
      // Netty wraps TLS errors, among others.
      Throwable t = cause instanceof DecoderException && cause.getCause() != null ? cause.getCause() : cause;
      return t.getMessage() == null ? t.getClass().getSimpleName() : t.getMessage();
    } catch (Throwable t) {
      return "unknown";
    }
  }

  // Whether this endpoint's target is in the current cluster topology, or null if there is no config yet.
  private @Nullable Boolean isTargetInTopology(EndpointContext endpointContext) {
    ClusterConfig config = endpointContext.core().clusterConfig();
    return config != null && config.hasClusterOrBucketConfig()
      ? config.contains(serviceType, endpointContext.remoteSocket())
      : null;
  }

  // Never throws.
  private @Nullable Boolean isTargetInTopologyOrNull(EndpointContext endpointContext) {
    try {
      return isTargetInTopology(endpointContext);
    } catch (Throwable t) {
      return null;
    }
  }

  // Check whether this endpoint's target host is still in the current cluster topology. If it persistently isn't, the
  // SDK is reconnect-looping to a node that has been removed - i.e. a stuck reconfiguration upstream.
  private @Nullable Boolean maybeDisconnectIfEndpointNoLongerInTopology(EndpointContext endpointContext, RetryContext<Object> retryContext) {
    Boolean targetInTopology = null;
    try {
      if (!disconnect.get()) {
        targetInTopology = isTargetInTopology(endpointContext);
      }

      if (Boolean.FALSE.equals(targetInTopology)) {
        if (firstSawTargetAbsentNanos == 0) {
          firstSawTargetAbsentNanos = System.nanoTime();
        } else if (System.nanoTime() - firstSawTargetAbsentNanos >= TARGET_ABSENT_BEFORE_DISCONNECT.toNanos()) {
          log.warn("Endpoint's target has been absent from the cluster topology for over {}s ({}"
                          + " failed connect attempts); abandoning reconnection and disconnecting the endpoint."
                          + " This is a safety net for a stuck reconfiguration. Current nodes: {}",
                  TARGET_ABSENT_BEFORE_DISCONNECT.getSeconds(), retryContext.iteration(), endpointContext.core().nodes());
          disconnect();
          // The owning Service and Node should GC themselves once all owned Endpoints disconnect and disappear.
        }
      } else {
        // Target present, no usable config, or already disconnecting: reset the absence timer.
        firstSawTargetAbsentNanos = 0;
      }
    } catch (Throwable t) {
      log.warn("Topology membership check failed; ignoring", t);
      firstSawTargetAbsentNanos = 0;
    }
    return targetInTopology;
  }

  /**
   * Helper method to annotate a ConnectionException with more information in the message body.
   * <p>
   * Recent Couchbase Server versions allow forcing TLS connections, so they won't even listen on non-TLS
   * ports. To improve the user experience, a little more information should be printed with the message
   * of a ConnectException.
   *
   * @param ex the throwable to annotate, if a ConnectException
   * @return either the throwable unchanged, or the ConnectException annotated.
   */
  private static Throwable annotateConnectException(final Throwable ex) {
    if (!(ex instanceof ConnectException)) {
      return ex;
    }

    return new ConnectException(ex.getMessage() + " - Check server ports and cluster encryption setting.") {
      @Override
      public synchronized Throwable fillInStackTrace() {
        // We don't want a verbose stack trace in the output.
        return this;
      }
    };
  }

  /**
   * The exceptions originating from inside the event loop have a deep netty stack which is not useful
   * in debugging and make the logs very verbose.
   * <p>
   * This method tries to be smart and only emits the stack that is needed to figure out where it came from,
   * removing all the generic netty stack we do not need.
   *
   * @param input the input exception.
   * @return the same exception instance, now with filtered stack trace.
   */
  private static Throwable trimNettyFromStackTrace(final Throwable input) {
    filterStackTrace(input, frame -> !frame.getClassName().startsWith("com.couchbase.client.core.deps.io.netty"));
    return input;
  }

  @Override
  public void disconnect() {
    if (disconnect.compareAndSet(false, true)) {
      if (establishedNotYetCounted.getAndSet(false)) {
        periodicStats().recordConnectionClosed(serviceType, disconnectReason);
      }
      state.transition(EndpointState.DISCONNECTING);
      closeChannel(this.channel, true);
    }
  }

  @Override
  @Stability.Internal
  public void disconnect(DisconnectReason reason) {
    disconnectReason = reason;
    disconnect();
  }

  private PeriodicStatsCollector periodicStats() {
    try {
      CoreResources resources = endpointContext.get().core().coreResources();
      if (resources != null && resources.periodicStats() != null) {
        return resources.periodicStats();
      }
    } catch (RuntimeException e) {
      // For mocking tests
      log.debug("Could not get the periodic stats collector", e);
    }
    return PeriodicStatsCollector.disabled();
  }

  @Override
  public boolean receivedDisconnectSignal() {
    return disconnect.get();
  }

  @Override
  public String remoteHostname() {
    return hostname;
  }

  @Override
  public int remotePort() {
    return port;
  }

  /**
   * This method is called from inside the channel to tell the endpoint hat it got inactive.
   *
   * <p>The endpoint needs to perform certain steps when the channel is inactive so that it quickly tries
   * to reconnect, as long as it should (i.e. don't do it if already disconnected)</p>
   *
   * @param closeReason why the SDK closed the channel in response to an error, if it did.
   * @param firstError the first error seen on the channel, if any.
   */
  @Stability.Internal
  public void notifyChannelInactive(@Nullable String closeReason, @Nullable Throwable firstError) {
    int outstandingBeforeInactive = outstandingRequests.getAndSet(0);
    if (disconnect.get()) {
      // We don't need to do anything if we've been already instructed to disconnect.
      return;
    }

    long connectedSince = System.nanoTime() - lastConnectedAt;

    // Compare-and-transition, so a disconnect is only handled once (this can also be called after connecting).
    if (state.compareAndTransition(EndpointState.CONNECTED, EndpointState.DISCONNECTED)) {
      if (establishedNotYetCounted.getAndSet(false)) {
        // An HTTP connection lost while idle is routine (e.g. the server or a load balancer closing a keep-alive),
        // so counts as an idle close.  Only non-pipelined endpoints (HTTP) track outstanding requests.
        if (!pipelined && outstandingBeforeInactive == 0) {
          periodicStats().recordConnectionClosed(serviceType, DisconnectReason.IDLE);
        } else {
          periodicStats().recordUnexpectedDisconnect(serviceType);
        }
      }
      endpointContext.get().environment().eventBus().publish(
        new UnexpectedEndpointDisconnectedEvent(endpointContext.get(), outstandingBeforeInactive, connectedSince,
          isTargetInTopologyOrNull(endpointContext.get()),
          closeReason != null ? closeReason : describeDisconnectCause(firstError),
          !pipelined)
      );
      // Until it reconnects, this.channel is still the closed channel.
      reportedDisconnect = channel;

      connect();
    }
  }

  /**
   * Helper method to close a channel and emit events if needed.
   *
   * <p>If no channel has been active already, it directly goes into a disconnected
   * state. If one has been there before, it waits until the disconnect future
   * completes.</p>
   *
   * @param channel the channel to close.
   * @param wasInUse whether the channel was connected and used, rather than dropped as soon as it connected.
   */
  void closeChannel(final Channel channel, final boolean wasInUse) {
    if (channel != null && !channel.eventLoop().isShutdown()) {
      final EndpointContext endpointContext = this.endpointContext.get();
      final long start = System.nanoTime();
      final Duration uptime = Duration.ofNanos(start - lastConnectedAt);
      // Best-effort: the caller knows why, but doesn't say.
      final String reason = Boolean.FALSE.equals(isTargetInTopologyOrNull(endpointContext))
        ? "node is no longer in the topology"
        : "closed by the SDK";

      channel.disconnect().addListener(future -> {
        Duration latency = Duration.ofNanos(System.nanoTime() - start);
        state.transition(EndpointState.DISCONNECTED);
        state.close();
        if (future.isSuccess()) {
          if (channel == reportedDisconnect) {
            return;
          }
          endpointContext.environment().eventBus().publish(wasInUse
            ? new EndpointDisconnectedEvent(latency, endpointContext, uptime, reason)
            : new EndpointDisconnectedEvent(latency, endpointContext)
          );
        } else {
          endpointContext.environment().eventBus().publish(
            new EndpointDisconnectionFailedEvent(latency, endpointContext, future.cause())
          );
        }
      });
    } else {
      state.transition(EndpointState.DISCONNECTED);
      state.close();
    }
  }

  @Override
  public <R extends Request<? extends Response>> void send(final R request) {
    if (request.timeoutElapsed()) {
      request.cancel(CancellationReason.TIMEOUT);
    }
    if (request.completed()) {
      return;
    }

    final EndpointContext ctx = endpointContext.get();
    if (canWrite()) {
      request.context()
        .lastDispatchedFrom(ctx.localSocket().orElse(null))
        .lastDispatchedTo(ctx.remoteSocket())
        .lastChannelId(ctx.channelId().orElse(null));

      if (!pipelined) {
        outstandingRequests.incrementAndGet();
      }
      if (circuitBreakerEnabled) {
        circuitBreaker.track();
        request.response().whenComplete((response, throwable) -> {
          if (circuitBreakerCallback.apply(response, throwable)) {
            circuitBreaker.markSuccess();
          } else {
            circuitBreaker.markFailure();
          }
        });
      }

      request.context().enterPhase(RequestContext.Phase.IO_WAIT);
      channel
        .writeAndFlush(request)
        .addListener(f -> {
          if (f.isSuccess()) {
            request.context().enterPhase(RequestContext.Phase.NETWORK);
          } else {
            EndpointContext context = endpointContext.get();
            Event.Severity severity = disconnect.get() ? Event.Severity.DEBUG : Event.Severity.WARN;
            context.environment().eventBus().publish(new EndpointWriteFailedEvent(severity, context, f.cause()));
            RetryOrchestrator.maybeRetry(context, request, RetryReason.ENDPOINT_NOT_WRITABLE);
          }
        });
    } else {
      RetryReason retryReason = circuitBreaker.allowsRequest()
        ? RetryReason.ENDPOINT_NOT_WRITABLE
        : RetryReason.ENDPOINT_CIRCUIT_OPEN;
      RetryOrchestrator.maybeRetry(endpointContext.get(), request, retryReason);
    }
  }

  @Override
  public boolean freeToWrite() {
    return pipelined || outstandingRequests.get() == 0;
  }

  @Override
  public long outstandingRequests() {
    return outstandingRequests.get();
  }

  // outstandingRequests isn't maintained for pipelined endpoints, so for KV read the handler's map of written
  // requests instead (event-loop confined; a racy read of its size is fine for a once-a-second peak).
  @Override
  public long inflightForStats() {
    if (!pipelined) {
      return outstandingRequests.get();
    }
    Channel ch = channel;
    if (ch == null) {
      return 0;
    }
    KeyValueMessageHandler handler = ch.pipeline().get(KeyValueMessageHandler.class);
    return handler == null ? 0 : handler.inflightForStats();
  }

  // Bytes written to the channel but not yet flushed to the socket.  Read off the event loop: the total is volatile.
  @Override
  public long pendingWriteBytes() {
    Channel ch = channel;
    if (ch == null) {
      return 0;
    }
    ChannelOutboundBuffer buffer = ch.unsafe().outboundBuffer();
    return buffer == null ? 0 : buffer.totalPendingWriteBytes();
  }

  @Override
  public long lastResponseReceived() {
    return lastResponseTimestamp;
  }

  /**
   * Called from the event loop handlers to mark a request as being completed.
   *
   * <p>We need to make this call explicitly from the outside and cannot just listen on the request response
   * callback because with streaming responses the actual completion might happen much later.</p>
   */
  @Stability.Internal
  public void markRequestCompletion() {
    decrementOutstandingRequests();
    lastResponseTimestamp = System.nanoTime();
  }

  /**
   * Helper method to decrement outstanding requests, even if they haven't finished yet.
   */
  @Stability.Internal
  public void decrementOutstandingRequests() {
    if (!pipelined) {
      outstandingRequests.decrementAndGet();
    }
  }

  @Override
  @Stability.Internal
  public long lastConnectedAt() {
    return lastConnectedAt;
  }

  /**
   * Helper method to check if we can write into the channel at this point.
   *
   * @return true if we can, false otherwise.
   */
  private boolean canWrite() {
    return state.state() == EndpointState.CONNECTED
      && channel.isActive()
      && channel.isWritable()
      && circuitBreaker.allowsRequest()
      && freeToWrite();
  }

  @Override
  public EndpointState state() {
    return state.state();
  }

  @Override
  public Flux<EndpointState> states() {
    return state.states();
  }

  /**
   * Helper method to convert a netty {@link ChannelFuture} into an async {@link Mono}.
   *
   * <p>This method can be overridden in tests to fake certain responses from a
   * connect attempt.</p>
   *
   * @param channelFuture the future to convert/wrap.
   * @return the created mono.
   */
  protected Mono<Channel> channelFutureIntoMono(final ChannelFuture channelFuture) {
    CompletableFuture<Channel> completableFuture = new CompletableFuture<>();
    channelFuture.addListener((ChannelFutureListener) f -> {
      if (f.isSuccess()) {
        completableFuture.complete(f.channel());
      } else {
        if (!completableFuture.isCancelled()) {
          completableFuture.completeExceptionally(f.cause());
        }
      }
    });
    return Mono.fromFuture(completableFuture).doFinally(signalType -> {
      if (signalType == SignalType.CANCEL) {
        completableFuture.cancel(false);
      }
    });
  }

  // A connection is only ready for operations once TLS is up.
  private Mono<Channel> awaitTlsHandshakeIfHttp(final Channel channel) {
    SslHandler sslHandler = channel.pipeline().get(SslHandler.class);
    // KV's connect already waits for this (its HELLO can't complete before the handshake).
    if (serviceType == ServiceType.KV || sslHandler == null) {
      return Mono.just(channel);
    }
    return Mono.create(sink -> sslHandler.handshakeFuture().addListener(f -> {
      if (f.isSuccess()) {
        sink.success(channel);
      } else {
        sink.error(f.cause());
      }
    }));
  }

  /**
   * Returns true if this endpoint is pipelined, false otherwise.
   */
  public boolean pipelined() {
    return pipelined;
  }

  /**
   * Collects and assembles the endpoint diagnostics for this specific endpoint.
   */
  @Override
  public EndpointDiagnostics diagnostics() {
    String remote = null;
    String local = null;
    if (channel != null) {
      SocketAddress remoteAddr = channel.remoteAddress();
      SocketAddress localAddr = channel.localAddress();
      if (remoteAddr instanceof InetSocketAddress) {
        InetSocketAddress ra = (InetSocketAddress) remoteAddr;
        remote = redactMeta(ra.getHostString()) + ":" + ra.getPort();
      }
      if (localAddr instanceof InetSocketAddress) {
        InetSocketAddress la = (InetSocketAddress) localAddr;
        local = redactMeta(la.getHostString()) + ":" + la.getPort();
      }
    }

    final Optional<Long> lastActivity = lastResponseTimestamp == 0
      ? Optional.empty()
      : Optional.of(TimeUnit.NANOSECONDS.toMicros(System.nanoTime() - lastResponseTimestamp));


    final Optional<String> id = Optional.ofNullable(channel).map(c -> "0x" + c.id().asShortText());
    return new EndpointDiagnostics(context().serviceType(), state(), circuitBreaker.state(), local, remote, context().bucket(),
      lastActivity, id, Optional.ofNullable(lastConnectAttemptFailure()));
  }

  @Override
  public InternalEndpointDiagnostics internalDiagnostics() {
    EndpointContext ctx = context();
    return new InternalEndpointDiagnostics(diagnostics(), ctx.authenticationStatus(), ctx.tlsHandshakeFailure());
  }

  @Override
  public Throwable lastConnectAttemptFailure() {
    return lastConnectAttemptFailure;
  }

}

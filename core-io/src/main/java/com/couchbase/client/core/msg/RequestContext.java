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

package com.couchbase.client.core.msg;

import com.couchbase.client.core.Core;
import com.couchbase.client.core.CoreContext;
import com.couchbase.client.core.annotation.Stability;
import com.couchbase.client.core.cnc.CbTracing;
import com.couchbase.client.core.cnc.RequestSpan;
import com.couchbase.client.core.cnc.tracing.TracingAttribute;
import com.couchbase.client.core.env.Authenticator;
import com.couchbase.client.core.env.CoreEnvironment;
import com.couchbase.client.core.error.RequestCanceledException;
import com.couchbase.client.core.periodicstats.PeriodicStatsCollector;
import com.couchbase.client.core.retry.RetryReason;
import com.couchbase.client.core.topology.NodeIdentifier;
import com.couchbase.client.core.util.HostAndPort;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import reactor.util.annotation.Nullable;

import java.time.Duration;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

import static com.couchbase.client.core.logging.RedactableArgument.redactMeta;
import static com.couchbase.client.core.logging.RedactableArgument.redactSystem;
import static com.couchbase.client.core.util.Validators.notNull;
import static java.util.Objects.requireNonNull;

/**
 * Additional context which might be attached to an individual {@link Request}.
 *
 * @since 2.0.0
 */
public class RequestContext extends CoreContext {
  private static final Logger log = LoggerFactory.getLogger(RequestContext.class);

  /**
   * Holds the last dispatch latency if set already (or at all).
   */
  private volatile long dispatchLatency;

  /**
   * Stores the sum of all dispatch latencies.
   */
  private final AtomicLong totalDispatchLatency = new AtomicLong(0);

  /**
   * Holds the last server latency if reported.
   */
  private volatile long serverLatency;

  /**
   * Stores the sum of all server latencies.
   */
  private final AtomicLong totalServerLatency = new AtomicLong(0);

  /**
   * The time when the request got logically completed.
   */
  private volatile long logicallyCompletedAt;

  /**
   * The time it took to encode the payload (if any).
   */
  private volatile long encodeLatency;

  /**
   * The channel id where this request was last written to, if at all.
   */
  private volatile String lastChannelId;

  /**
   * The request ID associated.
   */
  private final Request<? extends Response> request;

  /**
   * User-attached domain specific diagnostic information.
   */
  private volatile Map<String, Object> clientContext;

  /**
   * The hostname/ip where this request got last dispatched to.
   */
  private volatile HostAndPort lastDispatchedTo;

  /**
   * The node where this request got last dispatched to.
   */
  private volatile NodeIdentifier lastDispatchedToNode;

  /**
   * The hostname/ip where this request got last dispatched from.
   */
  private volatile HostAndPort lastDispatchedFrom;

  /**
   * Holds a set of retry reasons.
   */
  private final AtomicReference<Set<RetryReason>> retryReasons = new AtomicReference<>(null);

  /**
   * The number of times the attached request has been retried.
   */
  private final AtomicInteger retryAttempts;

  /**
   * The last retry duration for this request.
   */
  private volatile Duration lastRetryDuration;

  // Periodic stats phase timings: where this request's time went, summed over all its attempts.
  // `phase` packs the current phase (top bits) with when it started, in nanos since request.createdAt() (low bits).
  // 0 = SDK since creation.  Each transition adds the elapsed time to the phase it left.
  // Transitions only happen from expected phases, so late events (e.g. an orphan response) are ignored once DONE.
  @Stability.Internal
  public enum Phase {
    // Until sent to the endpoint, and response handling (except KV and non-chunked HTTP: counted as callback time
    // instead, see takeResponseNanos).
    SDK,
    // Waiting for a new pooled (HTTP) connection to be created.
    CONN,
    // Sent to the endpoint until the handler's write starts: the IO-thread queue, plus the KV encode.
    // grahamp: The latter is for performance: it's technically inaccurate, but the encode should be very quick, and it saves a timestamp fetch.
    IO_WAIT,
    // Snappy compression of the request, or decompression of the response (KV).
    COMPRESS,
    // Handler's write until the write future completes (bytes handed to the OS).
    OUTBOUND,
    // Written until the response arrives (network, server, inbound IO).
    NETWORK,
    // Retry decided until sent into the Core again.
    RETRY_WAIT,
    // Streaming responses (query, analytics, search, views): first response until the rest of the stream is read.
    STREAM,
    DONE;

    private static final Phase[] VALUES = values();

    private int bit() {
      return 1 << ordinal();
    }

    // The phases this one can be entered from.  Anything else is a late or out-of-order event, and ignored.
    private int fromMask() {
      switch (this) {
        // The handler's write starting, or a retry sent into the Core again.
        // Response received is separate, see dispatchLatency.
        case SDK: return IO_WAIT.bit() | COMPRESS.bit() | RETRY_WAIT.bit();
        // RETRY_WAIT for resends that skip the Core (KV collection ID lookup).
        case CONN: return SDK.bit();
        case IO_WAIT: return SDK.bit() | CONN.bit() | RETRY_WAIT.bit();
        // IO_WAIT: the KV handler's write doesn't stamp SDK before encoding.
        case COMPRESS: return SDK.bit() | IO_WAIT.bit();
        // SDK as normal.  IO_WAIT/RETRY_WAIT in case a write skips the stamps before it.  COMPRESS if it threw.
        case OUTBOUND: return SDK.bit() | IO_WAIT.bit() | COMPRESS.bit() | RETRY_WAIT.bit();
        case NETWORK: return OUTBOUND.bit();
        case RETRY_WAIT: return SDK.bit() | CONN.bit() | IO_WAIT.bit() | COMPRESS.bit() | OUTBOUND.bit() | NETWORK.bit();
        // The response has arrived (dispatchLatency).
        case STREAM: return SDK.bit();
        // Idempotent.
        case DONE: return ~DONE.bit();
        default: throw new IllegalArgumentException("Unexpected phase " + this);
      }
    }
  }

  private static final int PHASE_SHIFT = 60;
  private static final long PHASE_OFFSET_MASK = (1L << PHASE_SHIFT) - 1;

  // Intentionally plain fields and non-thread-safe, for performance reasons.
  // After the request is sent into the Core, its phase transitions are causally ordered (through
  // the IO thread's task queue, and the response), so are effectively single-writer.  The exceptions (e.g. a timeout
  // racing a response) can at worst misattribute a little time, which periodic stats accept as a
  // trade-off for not drastically reducing performance.
  private long phase;
  private long phaseSdkNanos;
  private long phaseConnNanos;
  private long phaseIoWaitNanos;
  private long phaseCompressNanos;
  private long phaseOutboundNanos;
  private long phaseNetworkNanos;
  private long phaseRetryWaitNanos;
  private long phaseStreamNanos;

  // Periodic stats: the attempt (one send to the server) in flight, if any.  Opened when the handler writes the
  // request, stamped with its latency when the response arrives, and closed (counted) by a retry or by the request
  // completing.  Intentionally plain fields, for performance: a timeout completing the request while the IO thread
  // handles its response or retry can count an attempt twice, or not at all, which periodic stats accept as a
  // necessary performance trade-off.
  private boolean attemptOpen;
  private long attemptStartNanos;
  // 0 until the response arrives.
  private long attemptLatencyNanos;
  // Set by requestCompleted(), for PeriodicStatsCollector.recordCompletion: the final attempt's latency (< 0 if none),
  // and its server duration (0 if none).
  private long completedAttemptNanos = -1;
  private long completedAttemptServerMicros;

  // The collector, if enabled: looked up once per request rather than on each event.
  private final @Nullable PeriodicStatsCollector periodicStats;
  private final boolean sampled;
  // Attempts sent, if not sampled: counted rather than timed (see PeriodicStatsCollector.countUnsampled).  Plain, as
  // only an attempt starting writes it.
  private int unsampledAttempts;
  // request.createdAt(), cached: phase transitions need it, and `request` is an interface.  0 if not sampled.
  private final long createdAtNanos;
  // When the response arrived (KV and non-chunked HTTP), else 0.
  private long responseNanos;
  // Streaming responses: NONE, then READING from the first response (streamStarted), then DEFERRED once the request
  // has succeeded with its completion left for the end of the stream (deferCompletion), then ENDED (streamEnded).
  private static final int STREAM_NONE = 0;
  private static final int STREAM_READING = 1;
  private static final int STREAM_DEFERRED = 2;
  private static final int STREAM_ENDED = 3;
  private int streamState = STREAM_NONE;
  // The callback time measured when the request succeeded, recorded at the end of the stream.
  private long streamCallbackNanos;

  @Stability.Internal
  public RequestContext(CoreContext ctx, final Request<? extends Response> request) {
    this(ctx.core(), ctx.id(), ctx.hexId(), ctx.environment(), ctx.authenticator(), request);
  }

  @Stability.Internal
  public RequestContext(
    @Nullable Core core, // Protostellar doesn't have this kind of core :-/
    long contextId,
    String hexContextId,
    CoreEnvironment environment,
    Authenticator authenticator,
    Request<? extends Response> request
  ) {
    super(core, contextId, hexContextId, environment, authenticator);
    this.request = requireNonNull(request);
    this.retryAttempts = new AtomicInteger(0);
    PeriodicStatsCollector stats = null;
    try {
      if (core != null && core.coreResources() != null && core.coreResources().periodicStats().enabled()) {
        stats = core.coreResources().periodicStats();
      }
    } catch (RuntimeException e) {
      // Mocked cores in tests.
    }
    this.periodicStats = stats;
    // Sampling: only 1 request in sampleEvery is timed.  The others are only counted (see BaseRequest.succeed).
    int sampleEvery = stats == null ? 1 : stats.sampleEvery();
    this.sampled = stats != null && (sampleEvery == 1 || request.id() % sampleEvery == 0);
    // Set before this context is constructed (BaseRequest).
    this.createdAtNanos = sampled ? request.createdAt() : 0;
  }

  /**
   * Returns the duration of the dispatch phase if set.
   *
   * @return the duration of the dispatch phase.
   */
  @Stability.Volatile
  public long dispatchLatency() {
    return dispatchLatency;
  }

  /**
   * Allows to set the dispatch duration of the request.
   *
   * @param dispatchLatency the duration.
   */
  @Stability.Internal
  public RequestContext dispatchLatency(long dispatchLatency) {
    return dispatchLatency(dispatchLatency, 0);
  }

  // nowNanos: System.nanoTime() when the response arrived, if the caller has it, else 0.
  @Stability.Internal
  public RequestContext dispatchLatency(long dispatchLatency, long nowNanos) {
    this.dispatchLatency = dispatchLatency;
    this.totalDispatchLatency.addAndGet(dispatchLatency);
    // Not from RETRY_WAIT: a late response must not end a retry wait.
    enterPhase(Phase.SDK, Phase.OUTBOUND.bit() | Phase.NETWORK.bit(), nowNanos);
    responseNanos = nowNanos;
    if (attemptOpen) {
      attemptLatencyNanos = dispatchLatency;
    }

    requireNonNull(
      core(),
      "Expected core to be non-null, because only core sets dispatch latency."
    ).appTelemetryCollector().recordLatency(request);

    return this;
  }

  public long totalDispatchLatency() {
    return totalDispatchLatency.get();
  }

  public long totalServerLatency() {
    return totalServerLatency.get();
  }

  @Stability.Volatile
  public long encodeLatency() {
    return encodeLatency;
  }

  @Stability.Internal
  public RequestContext encodeLatency(long encodeLatency) {
    this.encodeLatency = encodeLatency;
    return this;
  }

  @Stability.Volatile
  public String lastChannelId() {
    return lastChannelId;
  }

  @Stability.Internal
  public RequestContext lastChannelId(final String lastChannelId) {
    this.lastChannelId = lastChannelId;
    return this;
  }

  @Stability.Volatile
  public long serverLatency() {
    return serverLatency;
  }

  @Stability.Internal
  public RequestContext serverLatency(long serverLatency) {
    this.serverLatency = serverLatency;
    this.totalServerLatency.addAndGet(serverLatency);
    return this;
  }

  /**
   * Signals that this request is completed fully, including streaming sections or logical sub-requests also being
   * completed (i.e. observe polling).
   * @param err if non-null, will be recorded onto the span (if present).
   */
  @Stability.Internal
  public RequestContext logicallyComplete(@Nullable Throwable err) {
    this.logicallyCompletedAt = System.nanoTime();
    // Not from STREAM: some APIs complete logically at the first response, while the stream is still being read.
    enterPhase(Phase.DONE, ~(Phase.DONE.bit() | Phase.STREAM.bit()), 0);

    endSpan(err);

    if (err != null && periodicStats != null) {
      periodicStats.recordError(request, err);
    }

    if (!(core().coreResources().meter().isNoopMeter())) {
      long latency = logicalRequestLatency();
      if (latency > 0) {
        try {
          core().responseMetric(request, err).recordValue(latency);
        } catch (Exception e) {
          log.warn("Failed to record request latency ({}). {}", Duration.ofNanos(latency), this, e);
        }
      }
    }

    return this;
  }

  @Stability.Internal
  public RequestContext logicallyComplete() {
    return logicallyComplete(null);
  }

  @Stability.Internal
  public void logicallyCompleteOnCancel(@org.jspecify.annotations.Nullable BaseRequest<?> request) {
    logicallyComplete(RequestCanceledException.reactiveCancellation(request == null ? null : request.context()));
  }

  /**
   * Ends the request span (if present) without recording the latency metric.
   * <p>
   * For requests that are never dispatched themselves, because the work is done by
   * sub-requests that record their own metrics (e.g. prepared statement execution).
   *
   * @param err if non-null, will be recorded onto the span.
   */
  @Stability.Internal
  public RequestContext endSpan(@Nullable Throwable err) {
    RequestSpan span = request.requestSpan();
    if (span != null) {
      if (!CbTracing.isInternalSpan(span)) {
        coreResources().tracingDecorator().provideAttr(TracingAttribute.RETRIES, span, retryAttempts());
        if (err != null) {
          span.recordException(err);
          span.status(RequestSpan.StatusCode.ERROR);
        }
      }
      span.end();
    }
    return this;
  }

  public int retryAttempts() {
    return retryAttempts.get();
  }

  public Set<RetryReason> retryReasons() {
    return retryReasons.get();
  }

  public Duration lastRetryDuration() {
    return lastRetryDuration;
  }

  /**
   * Returns the absolute nano time when the request got logically completed.
   */
  public long logicallyCompletedAt() {
    return logicallyCompletedAt;
  }

  /**
   * Returns the request latency once logically completed (includes potential "inner" operations like observe
   * calls).
   */
  public long logicalRequestLatency() {
    long createdAt = request.createdAt();
    if (logicallyCompletedAt == 0 || logicallyCompletedAt <= createdAt) {
      return 0;
    }
    return logicallyCompletedAt - createdAt;
  }

  // From the core-layer API method, once the request exists and after encodeLatency is set: adds the SDK time before
  // the request was created (validation, building it), less the encode time, to the SDK phase.
  // apiStartNanos: from PeriodicStatsCollector.apiStartNanos(); 0 means not timed.
  @Stability.Internal
  public RequestContext phaseBeforeCreated(long apiStartNanos) {
    if (apiStartNanos == 0 || !sampled) {
      return this;
    }
    long nanos = createdAtNanos - apiStartNanos - encodeLatency;
    if (nanos > 0) {
      phaseSdkNanos += nanos;
    }
    return this;
  }

  // Phase transitions, see `phase`.
  // SDK -> CONN: PooledService.connectReservedEndpoint.  CONN -> IO_WAIT/RETRY_WAIT once connected or failed.
  // SDK -> IO_WAIT: BaseEndpoint.send, before writeAndFlush.
  // IO_WAIT -> SDK: top of the handler's write(), on the event loop.
  // SDK -> COMPRESS -> SDK: around Snappy compression in encode, and decoding a Snappy response.
  // SDK -> OUTBOUND: the handler's write(), after encoding.
  // OUTBOUND -> NETWORK: the write future's listener, on success.
  // OUTBOUND/NETWORK -> SDK: response received (dispatchLatency).
  // -> RETRY_WAIT: incrementRetryAttempts.  RETRY_WAIT -> SDK: Core.send.
  // -> DONE: the request completes.
  @Stability.Internal
  public void enterPhase(Phase to) {
    enterPhase(to, to.fromMask(), 0);
  }

  // nowNanos: System.nanoTime(), if the caller already has it, else 0.
  @Stability.Internal
  public void enterPhase(Phase to, long nowNanos) {
    enterPhase(to, to.fromMask(), nowNanos);
  }

  private void enterPhase(Phase to, int fromMask, long nowNanos) {
    if (!sampled) {
      return;
    }
    long current = phase;
    if ((fromMask & (1 << (int) (current >>> PHASE_SHIFT))) == 0) {
      return;
    }
    long offset = Math.max(0, (nowNanos != 0 ? nowNanos : System.nanoTime()) - createdAtNanos);
    phase = ((long) to.ordinal() << PHASE_SHIFT) | (offset & PHASE_OFFSET_MASK);
    long elapsed = offset - (current & PHASE_OFFSET_MASK);
    if (elapsed > 0) {
      addPhaseNanos(Phase.VALUES[(int) (current >>> PHASE_SHIFT)], elapsed);
    }
  }

  private void addPhaseNanos(Phase phase, long nanos) {
    switch (phase) {
      case SDK: phaseSdkNanos += nanos; break;
      case CONN: phaseConnNanos += nanos; break;
      case IO_WAIT: phaseIoWaitNanos += nanos; break;
      case COMPRESS: phaseCompressNanos += nanos; break;
      case OUTBOUND: phaseOutboundNanos += nanos; break;
      case NETWORK: phaseNetworkNanos += nanos; break;
      case RETRY_WAIT: phaseRetryWaitNanos += nanos; break;
      case STREAM: phaseStreamNanos += nanos; break;
      default: break;
    }
  }

  // Whether periodic stats time this request (enabled, and picked by PeriodicStatsConfig.sampleEvery).  If not, it's
  // only counted.
  @Stability.Internal
  public boolean sampled() {
    return sampled;
  }

  // Phase totals.  Final once the request has completed.
  @Stability.Internal
  public long phaseNanos(Phase phase) {
    switch (phase) {
      case SDK: return phaseSdkNanos;
      case CONN: return phaseConnNanos;
      case IO_WAIT: return phaseIoWaitNanos;
      case COMPRESS: return phaseCompressNanos;
      case OUTBOUND: return phaseOutboundNanos;
      case NETWORK: return phaseNetworkNanos;
      case RETRY_WAIT: return phaseRetryWaitNanos;
      case STREAM: return phaseStreamNanos;
      default: throw new IllegalArgumentException("Unexpected phase " + phase);
    }
  }

  // The handler is about to write the request (after encoding).  startNanos: System.nanoTime().
  @Stability.Internal
  public void writeStarted(long startNanos) {
    enterPhase(Phase.OUTBOUND, startNanos);
    attemptStarted(startNanos);
  }

  // As writeStarted, for handlers that don't track phases.
  @Stability.Internal
  public void attemptStarted(long startNanos) {
    if (!sampled) {
      unsampledAttempts++;
      return;
    }
    // Normally closed already, by a retry.  Count it if not.
    closeAttempt();
    attemptStartNanos = startNanos;
    attemptLatencyNanos = 0;
    attemptOpen = true;
  }

  // The request has completed (BaseRequest succeed/fail/cancel), before completing its future.  Closes the final
  // attempt and the phases; PeriodicStatsCollector.recordCompletion records both, once the future is complete.
  // nowNanos: System.nanoTime(), or 0.
  @Stability.Internal
  public void requestCompleted(long nowNanos) {
    completedAttemptNanos = closeAttemptNanos(nowNanos);
    enterPhase(Phase.DONE, nowNanos);
  }

  // A streaming response's first response has arrived, and the request is about to succeed.  The rest of the stream
  // is counted as the STREAM phase, and in the final attempt's latency.  Event loop.
  @Stability.Internal
  public void streamStarted() {
    if (!sampled || streamState != STREAM_NONE) {
      return;
    }
    streamState = STREAM_READING;
    enterPhase(Phase.STREAM);
  }

  // Whether the stream started by streamStarted is still being read.  If so, BaseRequest.succeed leaves the request's
  // completion to the end of the stream, via deferCompletion.
  @Stability.Internal
  public boolean streamReading() {
    return streamState == STREAM_READING;
  }

  // From BaseRequest.succeed, after completing the future: keeps its callback time for streamEnded.
  @Stability.Internal
  public void deferCompletion(long callbackNanos) {
    streamState = STREAM_DEFERRED;
    streamCallbackNanos = callbackNanos;
  }

  // The stream has been read to the end, or failed (e.g. the connection closed).  Called whether or not the
  // application reads the rows, as the SDK reads the rest of the stream regardless; but if the application stops
  // requesting rows without cancelling, the stream stalls and the request is never counted.  Event loop.
  @Stability.Internal
  public void streamEnded() {
    if (streamState != STREAM_DEFERRED) {
      return;
    }
    streamState = STREAM_ENDED;
    long now = System.nanoTime();
    if (attemptOpen) {
      // The attempt ends with the stream, not at its first response.
      attemptLatencyNanos = now - attemptStartNanos;
    }
    requestCompleted(now);
    if (periodicStats != null) {
      periodicStats.recordCompletion(request, streamCallbackNanos);
    }
  }

  // The response arrival time (KV and non-chunked HTTP), else 0.  Used as the completion time, saving a clock read; so
  // the response handling after it counts as callback time.  Clears it, so a later completion can't reuse a stale time.
  @Stability.Internal
  public long takeResponseNanos() {
    long t = responseNanos;
    responseNanos = 0;
    return t;
  }

  // The collector, if periodic stats are enabled.
  @Stability.Internal
  public @Nullable PeriodicStatsCollector periodicStats() {
    return periodicStats;
  }

  @Stability.Internal
  public int unsampledAttempts() {
    return unsampledAttempts;
  }

  @Stability.Internal
  public long completedAttemptNanos() {
    return completedAttemptNanos;
  }

  @Stability.Internal
  public long completedAttemptServerMicros() {
    return completedAttemptServerMicros;
  }

  // Closes the attempt in flight: its latency, or < 0 if none (e.g. it failed before being sent).  Sets
  // completedAttemptServerMicros.
  private long closeAttemptNanos(long nowNanos) {
    if (!attemptOpen) {
      return -1;
    }
    attemptOpen = false;
    long latency = attemptLatencyNanos;
    if (latency == 0) {
      // No response: e.g. it timed out, or the write failed.
      completedAttemptServerMicros = 0;
      return (nowNanos != 0 ? nowNanos : System.nanoTime()) - attemptStartNanos;
    }
    completedAttemptServerMicros = serverLatency;
    return latency;
  }

  // A retry: counts the attempt now.
  private void closeAttempt() {
    long latency = closeAttemptNanos(0);
    if (latency >= 0 && periodicStats != null) {
      periodicStats.recordAttempt(request, latency, completedAttemptServerMicros);
    }
  }

  @Stability.Internal
  public RequestContext incrementRetryAttempts(final Duration lastRetryDuration, final RetryReason reason) {
    notNull(lastRetryDuration, "Retry Duration");
    notNull(reason, "Retry Reason");

    retryReasons.getAndUpdate(retryReasons -> {
      if (retryReasons == null) {
        retryReasons = EnumSet.of(reason);
      } else {
        retryReasons.add(reason);
      }
      return retryReasons;
    });
    retryAttempts.incrementAndGet();
    this.lastRetryDuration = lastRetryDuration;
    closeAttempt();
    enterPhase(Phase.RETRY_WAIT);
    if (periodicStats != null && !request.housekeeping()) {
      periodicStats.recordRetry(reason);
    }
    return this;
  }

  public HostAndPort lastDispatchedTo() {
    return lastDispatchedTo;
  }

  @Stability.Internal
  public NodeIdentifier lastDispatchedToNode() {
    return lastDispatchedToNode;
  }

  @Stability.Internal
  public RequestContext lastDispatchedTo(final HostAndPort lastDispatchedTo) {
    this.lastDispatchedTo = lastDispatchedTo;
    return this;
  }

  @Stability.Internal
  public RequestContext lastDispatchedToNode(final NodeIdentifier lastDispatchedToNode) {
    this.lastDispatchedToNode = lastDispatchedToNode;
    return this;
  }

  public HostAndPort lastDispatchedFrom() {
    return lastDispatchedFrom;
  }

  @Stability.Internal
  public RequestContext lastDispatchedFrom(final HostAndPort lastDispatchedFrom) {
    this.lastDispatchedFrom = lastDispatchedFrom;
    return this;
  }

  /**
   * Returns the custom user payload of this request.
   *
   * @return the payload if set.
   */
  public Map<String, Object> clientContext() {
    return clientContext;
  }

  /**
   * Allows to set a custom payload for this request.
   *
   * @param clientContext the payload to set.
   */
  @Stability.Internal
  public RequestContext clientContext(@Nullable final Map<String, Object> clientContext) {
    if (clientContext != null) {
      this.clientContext = clientContext;
    }
    return this;
  }

  public Request<? extends Response> request() {
    return request;
  }

  @Override
  public void injectExportableParams(final Map<String, Object> input) {
    super.injectExportableParams(input);

    final Request<? extends Response> request = this.request;
    input.put("requestId", request.id());
    input.put("idempotent", request.idempotent());
    input.put("requestType", request.getClass().getSimpleName());
    input.put("retried", retryAttempts());
    input.put("completed", request.completed());
    input.put("timeoutMs", request.timeout().toMillis());
    if (request.cancelled()) {
      input.put("cancelled", true);
      input.put("reason", request.cancellationReason());
    }
    if (clientContext != null) {
      input.put("clientContext", clientContext);
    }
    Map<String, Object> serviceContext = request.serviceContext();
    if (serviceContext != null) {
      input.put("service", serviceContext);
    }
    Set<RetryReason> retryReasons = retryReasons();
    if (retryReasons != null) {
      input.put("retryReasons", retryReasons);
    }
    long logicalLatency = logicalRequestLatency();
    if (dispatchLatency != 0 || logicalLatency != 0 || encodeLatency != 0 || serverLatency != 0) {
      HashMap<String, Long> timings = new HashMap<>();
      if (dispatchLatency != 0) {
        timings.put("dispatchMicros", TimeUnit.NANOSECONDS.toMicros(dispatchLatency));
      }

      if (totalDispatchLatency.get() != 0) {
        timings.put("totalDispatchMicros", TimeUnit.NANOSECONDS.toMicros(totalDispatchLatency.get()));
      }
      if (serverLatency != 0) {
        timings.put("serverMicros", serverLatency);
      }
      if (totalServerLatency.get() != 0) {
        timings.put("totalServerMicros", totalServerLatency.get());
      }
      if (logicalLatency != 0) {
        timings.put("totalMicros", TimeUnit.NANOSECONDS.toMicros(logicalLatency));
      }
      if (encodeLatency != 0) {
        timings.put("encodingMicros", TimeUnit.NANOSECONDS.toMicros(encodeLatency));
      }
      input.put("timings", timings);
    }
    if (lastDispatchedTo != null) {
      input.put("lastDispatchedTo", redactSystem(lastDispatchedTo));
    } else if (lastDispatchedToNode != null) {
      input.put("lastDispatchedTo", redactSystem(lastDispatchedToNode));
    }

    if (lastDispatchedFrom != null) {
      input.put("lastDispatchedFrom", redactSystem(lastDispatchedFrom));
    }
    if (lastChannelId != null) {
      input.put("lastChannelId", redactMeta(lastChannelId));
    }
  }

  /**
   * Allows to cancel the attached {@link Request} from anywhere in the code.
   *
   * <p>If the operation is already completed (either successfully or failed) this
   * is an operation without side-effect.</p>
   */
  @Stability.Uncommitted
  public RequestContext cancel() {
    request.cancel(CancellationReason.CANCELLED_VIA_CONTEXT);
    return this;
  }

}

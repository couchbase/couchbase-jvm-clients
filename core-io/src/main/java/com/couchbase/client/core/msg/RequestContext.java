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
import java.util.concurrent.atomic.AtomicIntegerFieldUpdater;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicLongFieldUpdater;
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
  // 0 = SDK since creation.  Transitions CAS it; only the winner adds the elapsed time to the phase it left.
  // Transitions only happen from expected phases, so late events (e.g. an orphan response) are ignored once DONE.
  // Do not rename these fields without updating their updaters.
  @Stability.Internal
  public enum Phase {
    // Until sent to the endpoint, the handler's encode, and response handling.
    SDK,
    // Waiting for a new pooled (HTTP) connection to be created.
    CONN,
    // Sent to the endpoint until the handler's write starts: the IO-thread queue.
    IO_WAIT,
    // Snappy compression of the request, or decompression of the response (KV).
    COMPRESS,
    // Handler's write until the write future completes (bytes handed to the OS).
    OUTBOUND,
    // Written until the response arrives (network, server, inbound IO).
    NETWORK,
    // Retry decided until sent into the Core again.
    RETRY_WAIT,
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
        case COMPRESS: return SDK.bit();
        // SDK as normal.  IO_WAIT/RETRY_WAIT in case a write skips the stamps before it.  COMPRESS if it threw.
        case OUTBOUND: return SDK.bit() | IO_WAIT.bit() | COMPRESS.bit() | RETRY_WAIT.bit();
        case NETWORK: return OUTBOUND.bit();
        case RETRY_WAIT: return SDK.bit() | CONN.bit() | IO_WAIT.bit() | COMPRESS.bit() | OUTBOUND.bit() | NETWORK.bit();
        // Idempotent.
        case DONE: return ~DONE.bit();
        default: throw new IllegalArgumentException("Unexpected phase " + this);
      }
    }
  }

  private static final int PHASE_SHIFT = 60;
  private static final long PHASE_OFFSET_MASK = (1L << PHASE_SHIFT) - 1;

  private static final AtomicLongFieldUpdater<RequestContext> PHASE_UPDATER =
    AtomicLongFieldUpdater.newUpdater(RequestContext.class, "phase");
  private static final AtomicLongFieldUpdater<RequestContext> PHASE_SDK_NANOS_UPDATER =
    AtomicLongFieldUpdater.newUpdater(RequestContext.class, "phaseSdkNanos");
  private static final AtomicLongFieldUpdater<RequestContext> PHASE_CONN_NANOS_UPDATER =
    AtomicLongFieldUpdater.newUpdater(RequestContext.class, "phaseConnNanos");
  private static final AtomicLongFieldUpdater<RequestContext> PHASE_IO_WAIT_NANOS_UPDATER =
    AtomicLongFieldUpdater.newUpdater(RequestContext.class, "phaseIoWaitNanos");
  private static final AtomicLongFieldUpdater<RequestContext> PHASE_COMPRESS_NANOS_UPDATER =
    AtomicLongFieldUpdater.newUpdater(RequestContext.class, "phaseCompressNanos");
  private static final AtomicLongFieldUpdater<RequestContext> PHASE_OUTBOUND_NANOS_UPDATER =
    AtomicLongFieldUpdater.newUpdater(RequestContext.class, "phaseOutboundNanos");
  private static final AtomicLongFieldUpdater<RequestContext> PHASE_NETWORK_NANOS_UPDATER =
    AtomicLongFieldUpdater.newUpdater(RequestContext.class, "phaseNetworkNanos");
  private static final AtomicLongFieldUpdater<RequestContext> PHASE_RETRY_WAIT_NANOS_UPDATER =
    AtomicLongFieldUpdater.newUpdater(RequestContext.class, "phaseRetryWaitNanos");

  // THROWAWAY: perf hunt variants, com.couchbase.perf.phaseVariant=full|noRecord|check|nano|lazyAdd|plain
  private static final String PHASE_VARIANT_NAME = System.getProperty("com.couchbase.perf.phaseVariant", "full");
  private static final int PV_FULL = 0, PV_CHECK = 2, PV_NANO = 3, PV_LAZY_ADD = 4, PV_PLAIN = 5;
  private static final int PHASE_VARIANT =
    PHASE_VARIANT_NAME.equals("check") ? PV_CHECK
      : PHASE_VARIANT_NAME.equals("nano") ? PV_NANO
      : PHASE_VARIANT_NAME.equals("lazyAdd") ? PV_LAZY_ADD
      : PHASE_VARIANT_NAME.equals("plain") ? PV_PLAIN
      : PV_FULL;
  @Stability.Internal
  public static final boolean PHASE_SKIP_RECORD = PHASE_VARIANT_NAME.equals("noRecord");
  private long phaseSink;
  // THROWAWAY: com.couchbase.perf.phaseSampleEvery=N times phases for 1 in N requests (by request id).
  private static final long PHASE_SAMPLE_EVERY = Long.getLong("com.couchbase.perf.phaseSampleEvery", 1L);
  private final boolean phaseSampled;
  static {
    System.err.println("PERF VARIANT phaseVariant=" + PHASE_VARIANT_NAME + " phaseSampleEvery=" + PHASE_SAMPLE_EVERY
      + " phaseMaxVariant=" + System.getProperty("com.couchbase.perf.phaseMaxVariant", "normal"));
  }

  private volatile long phase;
  private volatile long phaseSdkNanos;
  private volatile long phaseConnNanos;
  private volatile long phaseIoWaitNanos;
  private volatile long phaseCompressNanos;
  private volatile long phaseOutboundNanos;
  private volatile long phaseNetworkNanos;
  private volatile long phaseRetryWaitNanos;

  // Periodic stats: the attempt (one send to the server) in flight, if any.  Opened when the handler writes the
  // request, stamped with its latency when the response arrives, and closed (counted) by a retry or by the request
  // completing.  The CAS on `attemptOpen` makes sure each attempt is counted once.
  private static final AtomicIntegerFieldUpdater<RequestContext> ATTEMPT_OPEN_UPDATER =
    AtomicIntegerFieldUpdater.newUpdater(RequestContext.class, "attemptOpen");
  private volatile int attemptOpen;
  private volatile long attemptStartNanos;
  // 0 until the response arrives.
  private volatile long attemptLatencyNanos;

  @Stability.Internal
  public RequestContext(CoreContext ctx, final Request<? extends Response> request) {
    this(ctx.core(), ctx.id(), ctx.environment(), ctx.authenticator(), request);
  }

  @Stability.Internal
  public RequestContext(
    @Nullable Core core, // Protostellar doesn't have this kind of core :-/
    long contextId,
    CoreEnvironment environment,
    Authenticator authenticator,
    Request<? extends Response> request
  ) {
    super(core, contextId, environment, authenticator);
    this.request = requireNonNull(request);
    this.phaseSampled = PHASE_SAMPLE_EVERY <= 1 || request.id() % PHASE_SAMPLE_EVERY == 0;
    this.retryAttempts = new AtomicInteger(0);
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
    this.dispatchLatency = dispatchLatency;
    this.totalDispatchLatency.addAndGet(dispatchLatency);
    // Not from RETRY_WAIT: a late response must not end a retry wait.
    enterPhase(Phase.SDK, Phase.OUTBOUND.bit() | Phase.NETWORK.bit());
    if (attemptOpen != 0) {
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
    enterPhase(Phase.DONE);

    endSpan(err);

    if (err != null) {
      PeriodicStatsCollector periodicStats = core().coreResources().periodicStats();
      if (periodicStats.enabled()) {
        periodicStats.recordError(request, err);
      }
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
    enterPhase(to, to.fromMask());
  }

  private void enterPhase(Phase to, int fromMask) {
    if (!phaseSampled) {
      return;
    }
    long current = phase;
    if ((fromMask & (1 << (int) (current >>> PHASE_SHIFT))) == 0 || !phaseTimingsEnabled()) {
      return;
    }
    if (PHASE_VARIANT == PV_CHECK) {
      return;
    }
    long offset = Math.max(0, System.nanoTime() - request.createdAt());
    long next = ((long) to.ordinal() << PHASE_SHIFT) | (offset & PHASE_OFFSET_MASK);
    if (PHASE_VARIANT == PV_NANO) {
      phaseSink = next;
      return;
    }
    if (PHASE_VARIANT == PV_PLAIN) {
      PHASE_UPDATER.lazySet(this, next);
      long e = offset - (current & PHASE_OFFSET_MASK);
      if (e > 0) {
        AtomicLongFieldUpdater<RequestContext> u = phaseNanosUpdater(Phase.VALUES[(int) (current >>> PHASE_SHIFT)]);
        u.lazySet(this, u.get(this) + e);
      }
      return;
    }
    while (!PHASE_UPDATER.compareAndSet(this, current, next)) {
      current = phase;
      if ((fromMask & (1 << (int) (current >>> PHASE_SHIFT))) == 0) {
        return;
      }
    }
    long elapsed = offset - (current & PHASE_OFFSET_MASK);
    if (elapsed > 0) {
      AtomicLongFieldUpdater<RequestContext> u = phaseNanosUpdater(Phase.VALUES[(int) (current >>> PHASE_SHIFT)]);
      if (PHASE_VARIANT == PV_LAZY_ADD) {
        u.lazySet(this, u.get(this) + elapsed);
      } else {
        u.addAndGet(this, elapsed);
      }
    }
  }

  private boolean phaseTimingsEnabled() {
    Core core = core();
    if (core == null) {
      return false;
    }
    PeriodicStatsCollector periodicStats = core.coreResources().periodicStats();
    return periodicStats.enabled() && periodicStats.perf.phases;
  }

  private static AtomicLongFieldUpdater<RequestContext> phaseNanosUpdater(Phase phase) {
    switch (phase) {
      case SDK: return PHASE_SDK_NANOS_UPDATER;
      case CONN: return PHASE_CONN_NANOS_UPDATER;
      case IO_WAIT: return PHASE_IO_WAIT_NANOS_UPDATER;
      case COMPRESS: return PHASE_COMPRESS_NANOS_UPDATER;
      case OUTBOUND: return PHASE_OUTBOUND_NANOS_UPDATER;
      case NETWORK: return PHASE_NETWORK_NANOS_UPDATER;
      case RETRY_WAIT: return PHASE_RETRY_WAIT_NANOS_UPDATER;
      default: throw new IllegalArgumentException("Unexpected phase " + phase);
    }
  }

  @Stability.Internal
  public boolean phaseSampled() {
    return phaseSampled;
  }

  // Phase totals.  Final once the request has completed.
  @Stability.Internal
  public long phaseNanos(Phase phase) {
    return phaseNanosUpdater(phase).get(this);
  }

  // The handler is about to write the request (after encoding).  startNanos: System.nanoTime().
  @Stability.Internal
  public void writeStarted(long startNanos) {
    enterPhase(Phase.OUTBOUND);
    attemptStarted(startNanos);
  }

  // As writeStarted, for handlers that don't track phases.
  @Stability.Internal
  public void attemptStarted(long startNanos) {
    Core core = core();
    if (core == null) {
      return;
    }
    PeriodicStatsCollector periodicStats = core.coreResources().periodicStats();
    if (!periodicStats.enabled() || !periodicStats.perf.recordOperation) {
      return;
    }
    // Normally closed already, by a retry.  Count it if not.
    closeAttempt();
    attemptStartNanos = startNanos;
    attemptLatencyNanos = 0;
    attemptOpen = 1;
  }

  // The request has completed (BaseRequest succeed/fail/cancel): count the final attempt, and the phases (now final).
  @Stability.Internal
  public void requestCompleted() {
    closeAttempt();
    enterPhase(Phase.DONE);
    Core core = core();
    if (core != null) {
      core.coreResources().periodicStats().recordRequestPhases(request);
    }
  }

  // A retry, or the request completing.  No-op if no attempt is in flight (e.g. it failed before being sent).
  private void closeAttempt() {
    if (attemptOpen == 0 || !ATTEMPT_OPEN_UPDATER.compareAndSet(this, 1, 0)) {
      return;
    }
    long latency = attemptLatencyNanos;
    long serverMicros = 0;
    if (latency == 0) {
      // No response: e.g. it timed out, or the write failed.
      latency = System.nanoTime() - attemptStartNanos;
    } else {
      serverMicros = serverLatency;
    }
    core().coreResources().periodicStats().recordAttempt(request, latency, serverMicros);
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
    core().coreResources().periodicStats().recordRetry(reason);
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

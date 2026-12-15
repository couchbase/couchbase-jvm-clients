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

package com.couchbase.client.core.periodicstats;

import com.couchbase.client.core.CoreContext;
import com.couchbase.client.core.annotation.Stability;
import com.couchbase.client.core.cnc.EventBus;
import com.couchbase.client.core.cnc.events.metrics.PeriodicStatsEvent;
import com.couchbase.client.core.endpoint.DisconnectReason;
import com.couchbase.client.core.endpoint.Endpoint;
import com.couchbase.client.core.env.PeriodicStatsConfig;
import com.couchbase.client.core.msg.Request;
import com.couchbase.client.core.retry.RetryReason;
import com.couchbase.client.core.service.ServiceType;
import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import reactor.core.Disposable;
import reactor.core.scheduler.Scheduler;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.EnumMap;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLongArray;
import java.util.concurrent.atomic.AtomicReferenceArray;
import java.util.concurrent.atomic.LongAdder;
import java.util.function.Consumer;

import static java.util.Objects.requireNonNull;

// One per Core.
//
// A repeating task ("tick") runs at the end of each sub-window on the SDK's scheduler.  Each tick harvests the
// sub-window's data, and every Nth tick completes the interval: merges its sub-windows and publishes the result.
//
// The first tick is delayed until a round time (e.g. the next whole minute for a 5m interval with 5 sub-windows),
// so that windows line up with the clock and are easy to read in logs.  After that the task repeats at a fixed rate.
// The first interval is therefore usually partial, as is the last one, produced by stop().
//
// A second repeating task ("sampler") runs every second, not aligned to sub-windows, to catch peaks that a reading
// at the tick alone would miss.  Each sample goes into the current sub-window.  Each harvest also samples, so the
// end of a window is covered.
@Stability.Internal
public class PeriodicStatsCollector {
  private static final Logger logger = LoggerFactory.getLogger(PeriodicStatsCollector.class);
  private static final ServiceType[] SERVICE_TYPES = ServiceType.values();
  private static final RetryReason[] RETRY_REASONS = RetryReason.values();
  private static final PeriodicStatsCollector DISABLED = new PeriodicStatsCollector();
  private static final long SAMPLE_MILLIS = 1000;

  private final PeriodicStatsConfig config;
  private final @Nullable EventBus eventBus;
  private final @Nullable Scheduler scheduler;
  private final boolean enabled;
  // THROWAWAY: perf regression hunt.
  public final PerfToggles perf;
  private final int sampleEvery;

  // Indexed by ServiceType ordinal.  Created on a service's first operation, so unused services cost nothing.
  private final AtomicReferenceArray<@Nullable ServiceOperationRecorder> operations = new AtomicReferenceArray<>(SERVICE_TYPES.length);
  // Indexed by ServiceType ordinal.  Created on a service's first connection activity.
  private final AtomicReferenceArray<@Nullable ServiceConnectionRecorder> connections = new AtomicReferenceArray<>(SERVICE_TYPES.length);

  // Indexed by RetryReason ordinal.
  private final AtomicLongArray retries = new AtomicLongArray(RETRY_REASONS.length);

  // Requests sent into this Core and not yet completed, including retries waiting on a backoff.  Counts requests, not
  // user operations: SDK-internal requests (e.g. config fetches) and sub-requests (e.g. each replica read) are included.
  // Per thread: requests started by (`started`) and completed on (`ended`) each thread, each written only by its own
  // thread with ordered (unfenced) stores.  In flight = sum(started) - sum(ended).  Callers start requests and IO
  // threads usually end them, so a shared counter would bounce its cache line between them on every request.
  private final java.util.List<InflightShard> inflightShards = new java.util.concurrent.CopyOnWriteArrayList<>();
  // lean9: JDK ThreadLocal, not Netty's FastThreadLocal: caller threads aren't FastThreadLocalThreads, and their
  // slow-path lookups made Netty's own hot FastThreadLocal users (Recycler.get) compile too big to inline.
  private final ThreadLocal<InflightShard> inflightShard = ThreadLocal.withInitial(() -> {
    InflightShard s = new InflightShard();
    inflightShards.add(s);
    return s;
  });

  // THROWAWAY lean3: padded onto its own cache lines (see ServiceOperationRecorder.Pad0).
  abstract static class InflightPad0 {
    int p;
    long p00, p01, p02, p03, p04, p05, p06, p07, p08, p09, p10, p11, p12, p13, p14, p15;
  }

  abstract static class InflightFields extends InflightPad0 {
    volatile long started;
    volatile long ended;
  }

  private static final class InflightShard extends InflightFields {
    private static final java.util.concurrent.atomic.AtomicLongFieldUpdater<InflightFields> STARTED =
      java.util.concurrent.atomic.AtomicLongFieldUpdater.newUpdater(InflightFields.class, "started");
    private static final java.util.concurrent.atomic.AtomicLongFieldUpdater<InflightFields> ENDED =
      java.util.concurrent.atomic.AtomicLongFieldUpdater.newUpdater(InflightFields.class, "ended");
    long q00, q01, q02, q03, q04, q05, q06, q07, q08, q09, q10, q11, q12, q13, q14, q15;
  }

  // THROWAWAY samp2/samp3: com.couchbase.perf.lean.inflight=adder|hybrid|shards (default adder).
  //   adder:  one LongAdder, as upstream.  The chosen candidate: batches 14-16 found it no worse than shards on KV get.
  //   hybrid: the per-thread shard only on the core's own Netty event-loop threads (long-lived, bounded), the
  //           LongAdder on every other thread.  Bounded, but bought nothing measurable over adder.
  //   shards: a per-thread shard on every thread.  Leaks one shard per short-lived caller thread (txn: ~285k in 2 min).
  static final String INFLIGHT_MODE = System.getProperty("com.couchbase.perf.lean.inflight", "adder");
  static final boolean INFLIGHT_HYBRID = "hybrid".equals(INFLIGHT_MODE);
  static final boolean INFLIGHT_ADDER = !INFLIGHT_HYBRID && !"shards".equals(INFLIGHT_MODE);
  static {
    System.err.println("PERF VARIANT samp3 inflight=" + (INFLIGHT_ADDER ? "adder" : INFLIGHT_HYBRID ? "hybrid" : "shards"));
  }
  private final LongAdder inflightAdder = new LongAdder();

  // The core's event loops come from IoEnvironment's (shaded) DefaultThreadFactory.  The shaded class, so a user's own
  // unshaded Netty threads don't match.
  private static boolean onCoreEventLoop() {
    return Thread.currentThread() instanceof com.couchbase.client.core.deps.io.netty.util.concurrent.FastThreadLocalThread;
  }

  private long inflightNow() {
    if (INFLIGHT_ADDER) {
      return Math.max(0, inflightAdder.sum());
    }
    if (INFLIGHT_HYBRID) {
      // In flight = sum(shard started) + adder - sum(shard ended).  Ends before starts, as below; the adder holds both
      // (other threads' starts minus their ends), so it goes in between.  Not a snapshot, hence the clamp.
      long ended = 0;
      for (InflightShard s : inflightShards) {
        ended += s.ended;
      }
      long adder = inflightAdder.sum();
      long started = 0;
      for (InflightShard s : inflightShards) {
        started += s.started;
      }
      return Math.max(0, started + adder - ended);
    }
    // Ended first: anything counted as ended was started earlier, so is in a `started` read after it.  Never negative.
    long ended = 0;
    for (InflightShard s : inflightShards) {
      ended += s.ended;
    }
    long started = 0;
    for (InflightShard s : inflightShards) {
      started += s.started;
    }
    return Math.max(0, started - ended);
  }

  // Requests of this Core waiting on a retry backoff in the Timer.  Not Timer.outstandingForRetry, which is shared
  // across Cores and also counts other Timer tasks (e.g. the HTTP pools' idle checks, always scheduled).
  // Retries that back off without the Timer aren't counted.
  // A request that completes during its backoff stays counted until its retry task fires.
  private final LongAdder retryWait = new LongAdder();

  // All guarded by `this`.
  private boolean started;
  private boolean stopped;
  private @Nullable CoreContext coreContext;
  private @Nullable Disposable task;
  private @Nullable Disposable sampleTask;
  private final List<Window> subWindows = new ArrayList<>();
  private Instant windowStart = Instant.EPOCH;
  private int ticksUntilIntervalEnd;
  private long nextTickDueNanos;
  private long nextSampleDueNanos;
  // Largest scheduling lag seen by the tick or sampler in the current sub-window.
  private long schedLagMaxNanos;
  // Largest total of bytes waiting to be written, across all connections, seen by the sampler in the current sub-window.
  private long writeBufMaxBytes;
  // Largest values of `inflight` and `retryWait` seen by the sampler in the current sub-window.
  private long inflightMax;
  private long retryWaitMax;
  private long subWindowNanos;
  private @Nullable SysRecorder sys;

  public PeriodicStatsCollector(PeriodicStatsConfig config, EventBus eventBus, Scheduler scheduler) {
    this.config = requireNonNull(config);
    this.eventBus = requireNonNull(eventBus);
    this.scheduler = requireNonNull(scheduler);
    this.enabled = config.mode() != PeriodicStatsConfig.Mode.DISABLED;
    this.sampleEvery = config.sampleEvery();
    this.perf = PerfToggles.fromSystemProperties();
    if (enabled && sampleEvery > 1) {
      logger.info("Periodic stats: timing 1 request in {} (exact counts: {})", sampleEvery, SAMP_EXACT_COUNT);
    }
    if (enabled && !perf.allOn()) {
      logger.info("Periodic stats perf toggles: {}", perf);
    }
  }

  private PeriodicStatsCollector() {
    this.config = new PeriodicStatsConfig.Builder().mode(PeriodicStatsConfig.Mode.DISABLED).build();
    this.eventBus = null;
    this.scheduler = null;
    this.enabled = false;
    this.sampleEvery = 1;
    this.perf = PerfToggles.fromSystemProperties();
  }

  public static PeriodicStatsCollector disabled() {
    return DISABLED;
  }

  public boolean enabled() {
    return enabled;
  }

  // See PeriodicStatsConfig.sampleEvery.
  public int sampleEvery() {
    return sampleEvery;
  }

  // THROWAWAY: com.couchbase.perf.samp.exactCount=true|false (default true).  Whether requests that aren't sampled are
  // still counted (a per-thread counter, on the completing thread).  If false, n is the sampled count times sampleEvery.
  static final boolean SAMP_EXACT_COUNT = !"false".equals(System.getProperty("com.couchbase.perf.samp.exactCount", "true"));

  // Hot path: once per request that wasn't sampled (see RequestContext.sampled), when it completes.  Counts its attempts
  // (approximated as 1 + its retries), so n stays exact.
  public void countUnsampled(Request<?> request) {
    if (!SAMP_EXACT_COUNT || request.housekeeping()) {
      return;
    }
    ServiceType type = request.serviceTypeOrNull();
    if (type == null) {
      return;
    }
    operationRecorder(type).countUnsampled(1 + request.context().retryAttempts());
  }

  // Hot path: at the top of core-layer API methods, for RequestContext.phaseBeforeCreated.  0 if not timing.
  public long apiStartNanos() {
    return enabled ? System.nanoTime() : 0;
  }

  // Hot path: once per attempt (one send to the server), from any thread.  Must be cheap, and must not throw.
  // From RequestContext.closeAttempt: a retry, or the request completing.
  // latencyNanos: send to response (or to the close, if no response).  serverMicros: server-reported, or 0 if none.
  public void recordAttempt(Request<?> request, long latencyNanos, long serverMicros) {
    if (!enabled || !perf.recordOperation || request.housekeeping()) {
      return;
    }
    ServiceType type = request.serviceTypeOrNull();
    if (type == null) {
      return; // Virtual service (transactions): not shown.
    }
    try {
      operationRecorder(type).record(TimeUnit.NANOSECONDS.toMicros(latencyNanos), serverMicros);
    } catch (RuntimeException e) {
      logger.debug("Failed to record attempt for periodic stats", e);
    }
  }

  // An error the user sees: once per request, with no attempt or latency (those are counted per attempt).
  // From RequestContext.logicallyComplete, where the user-visible error is known: e.g. a KV error status only becomes
  // an exception after the request has succeeded.  Also from BaseChunkResponseParser, for a streaming response that
  // failed after the request had already succeeded at its first response (e.g. a server error in the rows, or the
  // connection closed mid-stream); the caller ensures at most one per request.
  public void recordError(Request<?> request, Throwable err) {
    if (!enabled || !perf.errorNames || request.housekeeping()) {
      return;
    }
    ServiceType type = request.serviceTypeOrNull();
    if (type == null) {
      return;
    }
    try {
      String errorName = errorName(type, err);
      if (errorName != null) {
        operationRecorder(type).recordError(errorName);
      }
    } catch (RuntimeException e) {
      logger.debug("Failed to record error for periodic stats", e);
    }
  }

  // Once per request, when it completes (BaseRequest succeed/fail/cancel), after completing its future: its final
  // attempt (see RequestContext.requestCompleted), its phases (now final), and how long completing the future took
  // (callbackNanos, < 0 if not timed).  Hot path, usually on an IO thread: one critical section.
  public void recordCompletion(Request<?> request, long callbackNanos) {
    if (!enabled || request.housekeeping()) {
      return;
    }
    if (DEFER && ring.get().offer(request, callbackNanos)) {
      return;
    }
    recordCompletionNow(request, callbackNanos);
  }

  // THROWAWAY lean6: com.couchbase.perf.lean.defer=true|false (default true).  Moves recordCompletion's work (final
  // attempt, phases, callback time: histograms and maxes) off the completing thread, usually a KV event loop: that
  // thread only pushes the request onto its own single-producer ring.  A drain thread records them every millisecond.
  // A full ring (the drainer stalled) falls back to recording inline.  A request completing just before a harvest may
  // land in the next window, as already accepted.
  static final boolean DEFER = !"false".equals(System.getProperty("com.couchbase.perf.lean.defer", "true"));
  static {
    System.err.println("PERF VARIANT lean6 defer=" + DEFER + "; lean9 JDK ThreadLocal");
  }
  private static final long DRAIN_NANOS = TimeUnit.MILLISECONDS.toNanos(1);

  private final java.util.List<CompletionRing> rings = new java.util.concurrent.CopyOnWriteArrayList<>();
  private final ThreadLocal<CompletionRing> ring = ThreadLocal.withInitial(() -> {
    CompletionRing r = new CompletionRing();
    rings.add(r);
    return r;
  });
  private volatile boolean draining;
  private @Nullable Thread drainer;

  // One consumer at a time: the drain thread, or stop() once it has exited.
  private void drainAll() {
    for (CompletionRing r : rings) {
      r.drain(this);
    }
  }

  private void drainLoop() {
    while (draining) {
      try {
        drainAll();
      } catch (Throwable t) {
        logger.debug("Periodic stats drain failed", t);
      }
      java.util.concurrent.locks.LockSupport.parkNanos(DRAIN_NANOS);
    }
  }

  abstract static class RingPad0 {
    int p;
    long p00, p01, p02, p03, p04, p05, p06, p07, p08, p09, p10, p11, p12, p13, p14, p15;
  }

  // Written by the producer only.
  abstract static class RingProducer extends RingPad0 {
    volatile long head;
    long tailCache;
  }

  abstract static class RingPad1 extends RingProducer {
    long q00, q01, q02, q03, q04, q05, q06, q07, q08, q09, q10, q11, q12, q13, q14, q15;
  }

  // Written by the consumer only.
  abstract static class RingConsumer extends RingPad1 {
    volatile long tail;
  }

  // Single producer (the thread owning it), single consumer (see drainAll).
  static final class CompletionRing extends RingConsumer {
    static final int SIZE = 8192;
    static final int MASK = SIZE - 1;
    private static final java.util.concurrent.atomic.AtomicLongFieldUpdater<RingProducer> HEAD =
      java.util.concurrent.atomic.AtomicLongFieldUpdater.newUpdater(RingProducer.class, "head");
    private static final java.util.concurrent.atomic.AtomicLongFieldUpdater<RingConsumer> TAIL =
      java.util.concurrent.atomic.AtomicLongFieldUpdater.newUpdater(RingConsumer.class, "tail");
    long r00, r01, r02, r03, r04, r05, r06, r07, r08, r09, r10, r11, r12, r13, r14, r15;
    final Request<?>[] requests = new Request<?>[SIZE];
    final long[] callbacks = new long[SIZE];

    boolean offer(Request<?> request, long callbackNanos) {
      long h = head;
      if (h - tailCache >= SIZE) {
        tailCache = tail;
        if (h - tailCache >= SIZE) {
          return false;
        }
      }
      int i = (int) h & MASK;
      requests[i] = request;
      callbacks[i] = callbackNanos;
      // Publishes the request, and everything written to it before, to the consumer.
      HEAD.lazySet(this, h + 1);
      return true;
    }

    void drain(PeriodicStatsCollector collector) {
      long t = tail;
      long h = head;
      for (; t < h; t++) {
        int i = (int) t & MASK;
        Request<?> r = requests[i];
        long cb = callbacks[i];
        requests[i] = null;
        collector.recordCompletionNow(r, cb);
      }
      TAIL.lazySet(this, t);
    }
  }

  private void recordCompletionNow(Request<?> request, long callbackNanos) {
    ServiceType type = request.serviceTypeOrNull();
    if (type == null) {
      return; // Virtual service (transactions): not shown.
    }
    try {
      com.couchbase.client.core.msg.RequestContext ctx = request.context();
      long attemptNanos = ctx.completedAttemptNanos();
      operationRecorder(type).recordCompletion(
        attemptNanos < 0 ? -1 : TimeUnit.NANOSECONDS.toMicros(attemptNanos),
        ctx.completedAttemptServerMicros(),
        perf.phases && ctx.phaseTimed() ? ctx : null,
        callbackNanos < 0 ? -1 : TimeUnit.NANOSECONDS.toMicros(callbackNanos));
    } catch (RuntimeException e) {
      logger.debug("Failed to record request completion for periodic stats", e);
    }
  }

  // Null if the error isn't counted.
  private static @Nullable String errorName(ServiceType type, Throwable err) {
    ErrorNames.Info info = ErrorNames.info(err);
    return type == ServiceType.KV && info.controlFlow ? null : info.name;
  }

  private ServiceOperationRecorder operationRecorder(ServiceType type) {
    int index = type.ordinal();
    ServiceOperationRecorder recorder = operations.get(index);
    if (recorder == null) {
      // Only KV reports server durations.
      operations.compareAndSet(index, null,
        new ServiceOperationRecorder(type == ServiceType.KV, perf, SAMP_EXACT_COUNT ? 1 : sampleEvery));
      recorder = operations.get(index);
    }
    return requireNonNull(recorder);
  }

  // Called each time a request is scheduled for retry.  Can be hot (e.g. a burst of not-my-vbucket during rebalance).
  public void recordRetry(RetryReason reason) {
    if (!enabled) {
      return;
    }
    retries.incrementAndGet(reason.ordinal());
  }

  // From BaseRequest.  Paired: each request that starts ends exactly once.  Hot path.
  public void inflightStarted() {
    if (INFLIGHT_ADDER || (INFLIGHT_HYBRID && !onCoreEventLoop())) {
      inflightAdder.increment();
      return;
    }
    InflightShard s = inflightShard.get();
    InflightShard.STARTED.lazySet(s, s.started + 1);
  }

  public void inflightEnded() {
    if (INFLIGHT_ADDER || (INFLIGHT_HYBRID && !onCoreEventLoop())) {
      inflightAdder.decrement();
      return;
    }
    InflightShard s = inflightShard.get();
    InflightShard.ENDED.lazySet(s, s.ended + 1);
  }

  // From Timer.  Paired: each retry scheduled ends exactly once, when its task fires or if scheduling fails.
  public void retryWaitStarted() {
    if (enabled) {
      retryWait.increment();
    }
  }

  public void retryWaitEnded() {
    if (enabled) {
      retryWait.decrement();
    }
  }

  // Connection lifecycle, from BaseEndpoint.

  // Each connect attempt (including each retry after a backoff) ends as a success or a failure.  Attempts abandoned
  // because the SDK is disconnecting are neither, and aren't counted.

  public void recordConnectSuccess(ServiceType type) {
    recordConnection(type, ServiceConnectionRecorder::ok);
  }

  // err: the raw failure, before BaseEndpoint annotates it.
  public void recordConnectFailure(ServiceType type, Throwable err) {
    recordConnection(type, r -> r.failure(ConnectionFailure.categorize(err)));
  }

  // An established connection ended in a way the SDK didn't plan, whoever initiated it.
  public void recordUnexpectedDisconnect(ServiceType type) {
    recordConnection(type, ServiceConnectionRecorder::unexpected);
  }

  // An established connection the SDK closed.
  public void recordConnectionClosed(ServiceType type, DisconnectReason reason) {
    recordConnection(type, r -> r.closed(reason));
  }

  private void recordConnection(ServiceType type, Consumer<ServiceConnectionRecorder> action) {
    if (!enabled) {
      return;
    }
    try {
      int index = type.ordinal();
      ServiceConnectionRecorder recorder = connections.get(index);
      if (recorder == null) {
        connections.compareAndSet(index, null, new ServiceConnectionRecorder());
        recorder = connections.get(index);
      }
      action.accept(requireNonNull(recorder));
    } catch (RuntimeException e) {
      logger.debug("Failed to record connection activity for periodic stats", e);
    }
  }

  public synchronized void start(CoreContext coreContext) {
    if (!enabled() || started) {
      return;
    }
    started = true;
    this.coreContext = requireNonNull(coreContext);

    int numSubWindows = Math.max(1, config.subWindows());
    long subWindowMillis = Math.max(1, config.interval().toMillis() / numSubWindows);
    long intervalMillis = subWindowMillis * numSubWindows;

    // Work out which sub-window of a clock-aligned interval we're in, and when it ends.
    long nowMillis = System.currentTimeMillis();
    long intervalStartMillis = nowMillis - Math.floorMod(nowMillis, intervalMillis);
    int subWindowIndex = (int) ((nowMillis - intervalStartMillis) / subWindowMillis);
    long firstTickMillis = intervalStartMillis + (subWindowIndex + 1) * subWindowMillis;
    long initialDelayMillis = firstTickMillis - nowMillis;

    windowStart = Instant.ofEpochMilli(nowMillis);
    ticksUntilIntervalEnd = numSubWindows - subWindowIndex;
    subWindowNanos = TimeUnit.MILLISECONDS.toNanos(subWindowMillis);
    nextTickDueNanos = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(initialDelayMillis);
    nextSampleDueNanos = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(SAMPLE_MILLIS);

    try {
      sys = new SysRecorder();
    } catch (Throwable t) {
      // E.g. com.sun.management missing on this JVM.
      logger.debug("Process and JVM stats not available for periodic stats", t);
    }

    try {
      task = requireNonNull(scheduler).schedulePeriodically(this::tick, initialDelayMillis, subWindowMillis, TimeUnit.MILLISECONDS);
    } catch (RuntimeException e) {
      logger.warn("Failed to start periodic stats collection; periodic stats will not be available", e);
    }

    if (DEFER) {
      draining = true;
      Thread t = new Thread(this::drainLoop, "cb-periodic-stats-drain");
      t.setDaemon(true);
      drainer = t;
      t.start();
    }

    if (perf.sampler) {
      try {
        sampleTask = requireNonNull(scheduler).schedulePeriodically(this::sample, SAMPLE_MILLIS, SAMPLE_MILLIS, TimeUnit.MILLISECONDS);
      } catch (RuntimeException e) {
        logger.warn("Failed to start periodic stats sampling; peak values will not be available", e);
      }
    }
  }

  // Cancels the repeating task, then completes the final partial interval, so stats up to shutdown are not lost.
  public synchronized void stop() {
    if (!started || stopped) {
      return;
    }
    stopped = true;
    if (task != null) {
      task.dispose();
    }
    if (sampleTask != null) {
      sampleTask.dispose();
    }
    Thread d = drainer;
    if (d != null) {
      draining = false;
      try {
        d.join(1000);
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
      }
      if (!d.isAlive()) {
        drainAll();
      }
    }
    try {
      Instant now = Instant.now();
      if (now.isAfter(windowStart)) {
        subWindows.add(harvest(windowStart, now));
      }
      completeInterval();
    } catch (Throwable t) {
      logger.warn("Failed to complete final periodic stats interval", t);
    }
    if (sys != null) {
      sys.close();
    }
  }

  // Must not throw: an exception escaping a periodic task would silently cancel all future runs.
  private void tick() {
    try {
      tickInternal();
    } catch (Throwable t) {
      logger.warn("Periodic stats collection failed for this sub-window; will try again next sub-window", t);
    }
  }

  // Must not throw, as tick().
  private void sample() {
    try {
      sampleInternal();
    } catch (Throwable t) {
      logger.debug("Periodic stats sample failed; will try again next second", t);
    }
  }

  private synchronized void sampleInternal() {
    if (stopped) {
      return;
    }
    recordSchedLag(System.nanoTime() - nextSampleDueNanos);
    nextSampleDueNanos += TimeUnit.MILLISECONDS.toNanos(SAMPLE_MILLIS);
    if (sys != null) {
      sys.sample();
    }
    sampleWriteBuf();
    inflightMax = Math.max(inflightMax, inflightNow());
    retryWaitMax = Math.max(retryWaitMax, retryWait.sum());
  }

  // Called with `this` held.
  private void sampleWriteBuf() {
    CoreContext ctx = coreContext;
    if (ctx == null) {
      return;
    }
    try {
      long total = ctx.core().endpoints().mapToLong(Endpoint::pendingWriteBytes).sum();
      writeBufMaxBytes = Math.max(writeBufMaxBytes, total);
    } catch (RuntimeException e) {
      // E.g. the Core is still being constructed.
      logger.debug("Failed to sample pending write bytes for periodic stats", e);
    }
  }

  private synchronized void tickInternal() {
    if (stopped) {
      return;
    }

    recordSchedLag(System.nanoTime() - nextTickDueNanos);
    nextTickDueNanos += subWindowNanos;

    Instant now = Instant.now();
    subWindows.add(harvest(windowStart, now));
    windowStart = now;

    ticksUntilIntervalEnd--;
    if (ticksUntilIntervalEnd <= 0) {
      completeInterval();
      ticksUntilIntervalEnd = Math.max(1, config.subWindows());
    }
  }

  // How late a scheduled task ran compared to when it was due.  A large value suggests GC pauses or blocked SDK threads.
  // Called with `this` held.
  private void recordSchedLag(long lagNanos) {
    schedLagMaxNanos = Math.max(schedLagMaxNanos, lagNanos);
  }

  // Called with `this` held.
  private Window harvest(Instant start, Instant end) {
    Duration schedLag = Duration.ofNanos(schedLagMaxNanos);
    schedLagMaxNanos = 0;
    long writeBuf = writeBufMaxBytes;
    writeBufMaxBytes = 0;
    long inflightPeak = inflightMax;
    inflightMax = 0;
    long retryWaitPeak = retryWaitMax;
    retryWaitMax = 0;
    Map<ServiceType, Window.ServiceOps> ops = new EnumMap<>(ServiceType.class);
    for (int i = 0; i < SERVICE_TYPES.length; i++) {
      ServiceOperationRecorder recorder = operations.get(i);
      Window.ServiceOps harvested = recorder == null ? null : recorder.harvest();
      if (harvested != null) {
        ops.put(SERVICE_TYPES[i], harvested);
      }
    }
    Map<ServiceType, Window.ServiceConns> conns = new EnumMap<>(ServiceType.class);
    for (int i = 0; i < SERVICE_TYPES.length; i++) {
      ServiceConnectionRecorder recorder = connections.get(i);
      Window.ServiceConns harvested = recorder == null ? null : recorder.harvest();
      if (harvested != null) {
        conns.put(SERVICE_TYPES[i], harvested);
      }
    }
    Map<String, Long> retriesByReason = new HashMap<>();
    for (int i = 0; i < RETRY_REASONS.length; i++) {
      long n = retries.getAndSet(i, 0);
      if (n > 0) {
        retriesByReason.put(RETRY_REASONS[i].name(), n);
      }
    }
    return new Window(start, end, schedLag, writeBuf, inflightPeak, retryWaitPeak, ops, conns, retriesByReason, sys == null ? Window.SysData.NONE : sys.harvest());
  }

  // Called with `this` held.
  private void completeInterval() {
    if (subWindows.isEmpty()) {
      return;
    }
    // THROWAWAY samp2 diagnostic: per-thread structures never shrink, so count them.
    int opShards = 0;
    for (int i = 0; i < operations.length(); i++) {
      ServiceOperationRecorder r = operations.get(i);
      if (r != null) {
        opShards += r.shardCount();
      }
    }
    logger.info("PERF DIAG inflight={} inflightShards={} rings={} opShards={} threads={}", INFLIGHT_MODE,
      inflightShards.size(), rings.size(), opShards, Thread.activeCount());
    try {
      List<PeriodicStatsSnapshot> subSnapshots = new ArrayList<>();
      if (config.breakdownEnabled() && subWindows.size() > 1) {
        for (Window w : subWindows) {
          subSnapshots.add(w.toSnapshot(Collections.emptyList(), Collections.emptyList(), sampleEvery));
        }
      }
      Window merged = Window.merge(subWindows);
      PeriodicStatsSnapshot snapshot = merged.toSnapshot(Collections.emptyList(), subSnapshots, sampleEvery);
      List<String> breakdownReasons = BreakdownTriggers.evaluate(config, snapshot);
      if (!breakdownReasons.isEmpty()) {
        snapshot = merged.toSnapshot(breakdownReasons, subSnapshots, sampleEvery);
      }
      PeriodicStatsResult result = new PeriodicStatsResult(snapshot);

      boolean logged = config.mode() == PeriodicStatsConfig.Mode.LOG;
      requireNonNull(eventBus).publish(new PeriodicStatsEvent(requireNonNull(coreContext), result, logged));
    } finally {
      subWindows.clear();
    }
  }
}

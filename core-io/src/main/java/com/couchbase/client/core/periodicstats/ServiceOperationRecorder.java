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

import com.couchbase.client.core.annotation.Stability;
import com.couchbase.client.core.deps.org.HdrHistogram.Histogram;
import com.couchbase.client.core.deps.org.HdrHistogram.WriterReaderPhaser;
import com.couchbase.client.core.msg.RequestContext;
import com.couchbase.client.core.msg.RequestContext.Phase;
import com.couchbase.client.core.periodicstats.Window.LatencyData;
import com.couchbase.client.core.periodicstats.Window.ReqPhase;
import com.couchbase.client.core.periodicstats.Window.ReqPhases;
import com.couchbase.client.core.periodicstats.Window.ServiceOps;
import org.jspecify.annotations.Nullable;

import java.time.Instant;
import java.util.HashMap;
import java.util.Iterator;
import java.util.Map;
import java.util.Queue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLongFieldUpdater;
import java.util.concurrent.atomic.LongAdder;

// Records operations for one service.
//
// Recording is on the hot path, often on a KV event loop, which on a busy single-connection client is the throughput
// ceiling.  So each recording thread writes to its own PerThreadRecorder with plain (non-atomic) fields, inside one
// WriterReaderPhaser critical section per request: two uncontended atomic increments, on a line no other thread writes.
// harvest() is called by the collector, one thread at a time: it flips each PerThreadRecorder's SubWindowTally and
// merges them.
//
// Nothing is lost or double counted, but an operation recorded while a harvest is running may land in either window.
// One consequence: a window can have an error but no ops, so such windows must still be shown.
//
// Perf note: the PeriodicStats in general and particularly this class have been very thoroughly perf tested.
// Please perf test to same level if making any changes here.
@Stability.Internal
final class ServiceOperationRecorder {
  // Performance: tracking errors is intentionally outside PerThreadRecorders, as it keeps the logic simpler and is
  // already about as cheap as possible.
  private final ConcurrentHashMap<String, LongAdder> errors = new ConcurrentHashMap<>();
  private final boolean srvReported;

  // Every live PerThreadRecorder.  One outlives its thread until the next harvest, which collects what it recorded
  // and then removes it, so this is bounded by the threads alive that have recorded.  A queue rather than a
  // CopyOnWriteArrayList, as short-lived threads may add many.
  private final Queue<PerThreadRecorder> perThread = new ConcurrentLinkedQueue<>();
  // Each thread gets their own PerThreadRecorder.
  private final ThreadLocal<PerThreadRecorder> thisThread = new ThreadLocal<PerThreadRecorder>() {
    @Override
    protected PerThreadRecorder initialValue() {
      PerThreadRecorder s = new PerThreadRecorder(Thread.currentThread(), srvReported);
      perThread.add(s);
      return s;
    }
  };

  // Only touched by harvest().
  private final Map<String, Long> errorsHarvested = new HashMap<>();

  ServiceOperationRecorder(boolean recordServerLatency) {
    this.srvReported = recordServerLatency;
  }

  // One attempt, on its own (a retry).  serverMicros: 0 if not reported.
  void record(long latencyMicros, long serverMicros) {
    PerThreadRecorder s = thisThread.get();
    // This is much cheaper than it looks as the PerThreadRecorder is owned by the calling thread and
    // there can be no other writers.  It exists solely to briefly block the harvest
    // read thread (which is infrequent).
    long e = s.phaser.writerCriticalSectionEnter();
    try {
      recordAttempt(s.active, latencyMicros, serverMicros);
    } finally {
      s.phaser.writerCriticalSectionExit(e);
    }
  }

  // A request completing: its final attempt (latencyMicros < 0 if none), its phases, and its callback time.  All in
  // one critical section.
  void recordCompletion(long latencyMicros, long serverMicros, RequestContext ctx, long callbackMicros) {
    PerThreadRecorder s = thisThread.get();
    long e = s.phaser.writerCriticalSectionEnter();
    try {
      SubWindowTally b = s.active;
      if (latencyMicros >= 0) {
        recordAttempt(b, latencyMicros, serverMicros);
      }
      recordPhases(b, ctx);
      b.callback.recordValue(Math.max(0, callbackMicros));
      if (callbackMicros > b.callbackMax) {
        b.callbackMax = callbackMicros;
        b.callbackMaxMillis = System.currentTimeMillis();
      }
    } finally {
      s.phaser.writerCriticalSectionExit(e);
    }
  }

  private void recordAttempt(SubWindowTally b, long latencyMicros, long serverMicros) {
    long value = Math.max(0, latencyMicros);
    b.ops++;
    b.client.recordValue(value);
    // Only reads the wall clock on a new max.  Strictly greater, so the first time is kept.
    if (value > b.clientMax) {
      b.clientMax = value;
      b.clientMaxMillis = System.currentTimeMillis();
    }
    if (b.server != null && serverMicros > 0) {
      b.server.recordValue(serverMicros);
      if (serverMicros > b.serverMax) {
        b.serverMax = serverMicros;
      }
    }
  }

  // Phases are final by now: the request has completed (RequestContext.Phase.DONE).
  private void recordPhases(SubWindowTally b, RequestContext ctx) {
    long net = ctx.phaseNanos(Phase.NETWORK);
    long[] max = b.phaseMax;
    if (srvReported) {
      // Per request, before the max.  Server duration is in micros, and can slightly exceed what we measured.
      long srv = Math.min(net, TimeUnit.MICROSECONDS.toNanos(ctx.totalServerLatency()));
      net -= srv;
      max(max, ReqPhase.SRV, srv);
    }
    max(max, ReqPhase.ENCODE, ctx.encodeLatency());
    max(max, ReqPhase.SDK, ctx.phaseNanos(Phase.SDK));
    max(max, ReqPhase.CONN, ctx.phaseNanos(Phase.CONN));
    max(max, ReqPhase.IO_WAIT, ctx.phaseNanos(Phase.IO_WAIT));
    max(max, ReqPhase.COMPRESS, ctx.phaseNanos(Phase.COMPRESS));
    max(max, ReqPhase.OUT, ctx.phaseNanos(Phase.OUTBOUND));
    max(max, ReqPhase.NET, net);
    max(max, ReqPhase.RETRY, ctx.phaseNanos(Phase.RETRY_WAIT));
    max(max, ReqPhase.STREAM, ctx.phaseNanos(Phase.STREAM));
  }

  private static void max(long[] max, ReqPhase phase, long nanos) {
    int i = phase.ordinal();
    if (nanos > max[i]) {
      max[i] = nanos;
    }
  }

  // Requests that weren't sampled: counted only.  A cumulative per-thread counter, single writer, so no locked ops.
  void countUnsampled(long attempts) {
    PerThreadRecorder s = thisThread.get();
    PerThreadRecorder.UNSAMPLED.lazySet(s, s.unsampled + attempts);
  }

  // An error the user sees: see PeriodicStatsCollector.recordError.  Not hot: errors only.
  void recordError(String errorName) {
    errors.computeIfAbsent(errorName, k -> new LongAdder()).increment();
  }

  // Havesting is done at the end of each subwindow.  Capture the metrics during this subwindow and reset
  // for the next.
  // Null if nothing happened since the last harvest.
  @Nullable ServiceOps harvest() {
    Map<String, Long> errorsDelta = new HashMap<>();
    errors.forEach((name, adder) -> {
      long total = adder.sum();
      Long previous = errorsHarvested.put(name, total);
      long delta = total - (previous == null ? 0 : previous);
      if (delta != 0) {
        errorsDelta.put(name, delta);
      }
    });

    Merged client = new Merged();
    Merged server = new Merged();
    Merged callback = new Merged();
    long opsDelta = 0;
    long[] phaseMax = new long[ReqPhase.VALUES.length];
    for (Iterator<PerThreadRecorder> it = perThread.iterator(); it.hasNext(); ) {
      PerThreadRecorder s = it.next();
      // Before the flip: once its thread has terminated, all it wrote is visible here (JLS 17.4.4), and it can't
      // write again, so this flip collects the last of it.
      boolean dead = !s.thread.isAlive();
      SubWindowTally b = s.flip();
      if (dead) {
        it.remove();
      }
      opsDelta += b.ops;
      long unsampled = s.unsampled;
      opsDelta += unsampled - s.unsampledHarvested;
      s.unsampledHarvested = unsampled;
      client.add(b.client, b.clientMax, b.clientMaxMillis);
      if (b.server != null) {
        server.add(b.server, b.serverMax, 0);
      }
      callback.add(b.callback, b.callbackMax, b.callbackMaxMillis);
      for (int i = 0; i < phaseMax.length; i++) {
        phaseMax[i] = Math.max(phaseMax[i], b.phaseMax[i]);
      }
      // Reused as the next active SubWindowTally.
      b.reset();
    }

    LatencyData clientData = client.data(true);
    LatencyData serverData = srvReported ? server.data(false) : null;
    LatencyData callbackData = callback.data(true);
    boolean anyPhase = false;
    for (long m : phaseMax) {
      anyPhase |= m != 0;
    }
    ReqPhases reqPhases = anyPhase ? new ReqPhases(phaseMax, srvReported) : null;

    if (opsDelta == 0 && errorsDelta.isEmpty() && clientData == null && serverData == null && callbackData == null
      && reqPhases == null) {
      return null;
    }
    return new ServiceOps(opsDelta, errorsDelta, clientData, serverData, callbackData, reqPhases);
  }

  // One latency, merged over PerThreadRecorders at harvest.
  private static final class Merged {
    // 2 significant digits (1% resolution) is plenty for p50/p99.  Auto-resizing, so memory follows the range seen.
    final Histogram histogram = new Histogram(SubWindowTally.SIGNIFICANT_DIGITS);
    long max = -1;
    long maxMillis;

    void add(Histogram h, long threadMax, long threadMaxMillis) {
      if (h.getTotalCount() > 0) {
        histogram.add(h);
      }
      // Ties keep the earliest time.
      if (threadMax > max || (threadMax == max && threadMax >= 0 && threadMaxMillis < maxMillis)) {
        max = threadMax;
        maxMillis = threadMaxMillis;
      }
    }

    @Nullable LatencyData data(boolean trackMaxTime) {
      if (histogram.getTotalCount() == 0 && max < 0) {
        return null;
      }
      long maxMicros = max >= 0 ? max : histogram.getMaxValue();
      Instant maxAt = max >= 0 && trackMaxTime ? Instant.ofEpochMilli(maxMillis) : null;
      return new LatencyData(histogram, maxMicros, maxAt);
    }
  }

  // What one thread recorded in one window.  Plain fields: only the owning thread writes the active SubWindowTally, and
  // only harvest() reads it, after flipping it out.
  // grahamp: this was a result of performance testing sweep: to avoid allocating a lot of objects,
  // just two SubWindowTallys are maintained and the logic flips between them.
  private static final class SubWindowTally {
    static final int SIGNIFICANT_DIGITS = 2;

    long ops;
    final Histogram client = new Histogram(SIGNIFICANT_DIGITS);
    final @Nullable Histogram server;
    final Histogram callback = new Histogram(SIGNIFICANT_DIGITS);
    long clientMax = -1;
    long clientMaxMillis;
    long serverMax = -1;
    long callbackMax = -1;
    long callbackMaxMillis;
    final long[] phaseMax = new long[ReqPhase.VALUES.length];

    SubWindowTally(boolean srvReported) {
      server = srvReported ? new Histogram(SIGNIFICANT_DIGITS) : null;
    }

    void reset() {
      ops = 0;
      client.reset();
      if (server != null) {
        server.reset();
      }
      callback.reset();
      clientMax = -1;
      serverMax = -1;
      callbackMax = -1;
      java.util.Arrays.fill(phaseMax, 0);
    }
  }

  private static final class PerThreadRecorder {
    static final AtomicLongFieldUpdater<PerThreadRecorder> UNSAMPLED =
      AtomicLongFieldUpdater.newUpdater(PerThreadRecorder.class, "unsampled");

    // The owning thread: once it has terminated, harvest() removes this.
    final Thread thread;
    final WriterReaderPhaser phaser = new WriterReaderPhaser();
    volatile SubWindowTally active;
    // Requests not sampled, cumulative: see countUnsampled.
    volatile long unsampled;
    // Only touched by harvest().
    SubWindowTally spare;
    long unsampledHarvested;

    PerThreadRecorder(Thread thread, boolean srvReported) {
      this.thread = thread;
      active = new SubWindowTally(srvReported);
      spare = new SubWindowTally(srvReported);
    }

    // Swaps in the (reset) spare SubWindowTally, waits for writers still in the old one, and returns the old one.
    SubWindowTally flip() {
      phaser.readerLock();
      try {
        SubWindowTally old = active;
        active = spare;
        phaser.flipPhase();
        spare = old;
        return old;
      } finally {
        phaser.readerUnlock();
      }
    }
  }
}

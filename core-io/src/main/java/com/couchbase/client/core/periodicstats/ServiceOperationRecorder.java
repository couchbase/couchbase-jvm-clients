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
import com.couchbase.client.core.deps.io.netty.util.concurrent.FastThreadLocal;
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
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.LongAdder;

// Records operations for one service.
//
// Recording is on the hot path, often on a KV event loop, which on a busy single-connection client is the throughput
// ceiling.  So each recording thread writes to its own shard with plain (non-atomic) fields, inside one
// WriterReaderPhaser critical section per request: two uncontended atomic increments, on a line no other thread writes.
// harvest() is called by the collector, one thread at a time: it flips each shard's buckets and merges them.
//
// Nothing is lost or double counted, but an operation recorded while a harvest is running may land in either window.
// One consequence: a window can have an error but no ops, so such windows must still be shown.
@Stability.Internal
final class ServiceOperationRecorder {
  private final ConcurrentHashMap<String, LongAdder> errors = new ConcurrentHashMap<>();
  private final boolean srvReported;
  private final boolean histograms;
  private final boolean exactMax;

  // Every shard ever created.  A shard outlives its thread, so what it recorded is still harvested.
  private final List<Shard> shards = new CopyOnWriteArrayList<>();
  private final FastThreadLocal<Shard> shard = new FastThreadLocal<Shard>() {
    @Override
    protected Shard initialValue() {
      Shard s = new Shard(srvReported);
      shards.add(s);
      return s;
    }
  };

  // Only touched by harvest().
  private final Map<String, Long> errorsHarvested = new HashMap<>();

  ServiceOperationRecorder(boolean recordServerLatency, PerfToggles perf) {
    this.srvReported = recordServerLatency;
    this.histograms = perf.histograms;
    this.exactMax = perf.exactMax;
  }

  // One attempt, on its own (a retry).  serverMicros: 0 if not reported.
  void record(long latencyMicros, long serverMicros) {
    Shard s = shard.get();
    long e = s.enter();
    try {
      recordAttempt(s.active, latencyMicros, serverMicros);
    } finally {
      s.exit(e);
    }
  }

  // A request completing: its final attempt (latencyMicros < 0 if none), its phases (ctx null to skip), and its
  // callback time (callbackMicros < 0 to skip).  All in one critical section.
  void recordCompletion(long latencyMicros, long serverMicros, @Nullable RequestContext ctx, long callbackMicros) {
    Shard s = shard.get();
    long e = s.enter();
    try {
      Bucket b = s.active;
      if (latencyMicros >= 0) {
        recordAttempt(b, latencyMicros, serverMicros);
      }
      if (ctx != null) {
        recordPhases(b, ctx);
      }
      if (callbackMicros >= 0) {
        if (histograms) {
          b.callback.recordValue(Math.max(0, callbackMicros));
        }
        if (exactMax && callbackMicros > b.callbackMax) {
          b.callbackMax = callbackMicros;
          b.callbackMaxMillis = System.currentTimeMillis();
        }
      }
    } finally {
      s.exit(e);
    }
  }

  private void recordAttempt(Bucket b, long latencyMicros, long serverMicros) {
    long value = Math.max(0, latencyMicros);
    b.ops++;
    if (histograms) {
      b.client.recordValue(value);
    }
    // Only reads the wall clock on a new max.  Strictly greater, so the first time is kept.
    if (exactMax && value > b.clientMax) {
      b.clientMax = value;
      b.clientMaxMillis = System.currentTimeMillis();
    }
    if (b.server != null && serverMicros > 0) {
      if (histograms) {
        b.server.recordValue(serverMicros);
      }
      if (exactMax && serverMicros > b.serverMax) {
        b.serverMax = serverMicros;
      }
    }
  }

  // Phases are final by now: the request has completed (RequestContext.Phase.DONE).
  private void recordPhases(Bucket b, RequestContext ctx) {
    long net = ctx.phaseNanos(Phase.NETWORK);
    long[] max = b.phaseMax;
    if (srvReported) {
      // Per request, before the max.  Server duration is in micros, and can slightly exceed what we measured.
      long srv = Math.min(net, TimeUnit.MICROSECONDS.toNanos(ctx.totalServerLatency()));
      net -= srv;
      max(max, ReqPhase.SRV, srv);
    }
    max(max, ReqPhase.SDK, ctx.phaseNanos(Phase.SDK));
    max(max, ReqPhase.CONN, ctx.phaseNanos(Phase.CONN));
    max(max, ReqPhase.IO_WAIT, ctx.phaseNanos(Phase.IO_WAIT));
    max(max, ReqPhase.COMPRESS, ctx.phaseNanos(Phase.COMPRESS));
    max(max, ReqPhase.OUT, ctx.phaseNanos(Phase.OUTBOUND));
    max(max, ReqPhase.NET, net);
    max(max, ReqPhase.RETRY, ctx.phaseNanos(Phase.RETRY_WAIT));
  }

  private static void max(long[] max, ReqPhase phase, long nanos) {
    int i = phase.ordinal();
    if (nanos > max[i]) {
      max[i] = nanos;
    }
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
    List<Shard> current = new java.util.ArrayList<>(shards);
    Bucket[] flipped = new Bucket[current.size()];
    for (int i = 0; i < flipped.length; i++) {
      flipped[i] = current.get(i).flip();
    }
    if (!Shard.PHASER) {
      Shard.settle(current);
    }
    for (int si = 0; si < flipped.length; si++) {
      Shard s = current.get(si);
      Bucket b = flipped[si];
      opsDelta += b.ops;
      client.add(b.client, b.clientMax, b.clientMaxMillis);
      if (b.server != null) {
        server.add(b.server, b.serverMax, 0);
      }
      callback.add(b.callback, b.callbackMax, b.callbackMaxMillis);
      for (int i = 0; i < phaseMax.length; i++) {
        phaseMax[i] = Math.max(phaseMax[i], b.phaseMax[i]);
      }
      // Reused as the next active bucket.
      b.reset();
      s.inactive = b;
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

  // One latency, merged over shards at harvest.
  private static final class Merged {
    // 2 significant digits (1% resolution) is plenty for p50/p99.  Auto-resizing, so memory follows the range seen.
    final Histogram histogram = new Histogram(Bucket.SIGNIFICANT_DIGITS);
    long max = -1;
    long maxMillis;

    void add(Histogram h, long shardMax, long shardMaxMillis) {
      if (h.getTotalCount() > 0) {
        histogram.add(h);
      }
      // Ties keep the earliest time.
      if (shardMax > max || (shardMax == max && shardMax >= 0 && shardMaxMillis < maxMillis)) {
        max = shardMax;
        maxMillis = shardMaxMillis;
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

  // What one thread recorded in one window.  Plain fields: only the owning thread writes the active bucket, and only
  // harvest() reads it, after flipping it out.
  private static final class Bucket {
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

    Bucket(boolean srvReported) {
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

  private static final class Shard {
    // THROWAWAY: com.couchbase.perf.lean.writerSync=phaser|seq.
    // phaser: a WriterReaderPhaser, two locked increments per record.
    // seq: the owner thread bumps `seq` (odd while recording) with ordered stores only: no locked instruction, which
    // on the IO thread, just after completing a future, stalls until the stores to the waiting caller's lines drain.
    // The reader flips `active`, waits ~1ms (far beyond store visibility), then waits out any writer still odd.
    static final boolean PHASER = "phaser".equals(System.getProperty("com.couchbase.perf.lean.writerSync", "seq"));
    static {
      System.err.println("PERF VARIANT writerSync=" + (PHASER ? "phaser" : "seq"));
    }
    private static final java.util.concurrent.atomic.AtomicLongFieldUpdater<Shard> SEQ =
      java.util.concurrent.atomic.AtomicLongFieldUpdater.newUpdater(Shard.class, "seq");

    final WriterReaderPhaser phaser = new WriterReaderPhaser();
    volatile long seq;
    volatile Bucket active;
    // Only touched by harvest().
    Bucket inactive;

    Shard(boolean srvReported) {
      active = new Bucket(srvReported);
      inactive = new Bucket(srvReported);
    }

    long enter() {
      if (PHASER) {
        return phaser.writerCriticalSectionEnter();
      }
      long s = seq + 1;
      SEQ.lazySet(this, s);
      return s;
    }

    void exit(long e) {
      if (PHASER) {
        phaser.writerCriticalSectionExit(e);
      } else {
        SEQ.lazySet(this, e + 1);
      }
    }

    // Swaps in the (reset) inactive bucket and returns the old one.  With the phaser, also waits for writers still in
    // the old one; with seq, the caller must settle() before reading it.
    Bucket flip() {
      if (!PHASER) {
        Bucket old = active;
        active = inactive;
        return old;
      }
      phaser.readerLock();
      try {
        Bucket old = active;
        active = inactive;
        phaser.flipPhase();
        return old;
      } finally {
        phaser.readerUnlock();
      }
    }

    // After flipping every shard: waits until no writer can still be in an old bucket.
    static void settle(List<Shard> shards) {
      java.util.concurrent.locks.LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(1));
      for (Shard s : shards) {
        long v = s.seq;
        if ((v & 1) == 0) {
          continue;
        }
        long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(100);
        while (s.seq == v && System.nanoTime() < deadline) {
          java.util.concurrent.locks.LockSupport.parkNanos(10_000);
        }
      }
    }
  }

}

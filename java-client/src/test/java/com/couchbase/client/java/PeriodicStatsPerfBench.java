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

package com.couchbase.client.java;

import com.couchbase.client.core.env.PeriodicStatsConfig;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.LongAdder;

/**
 * THROWAWAY: local A/B benchmark for the periodic stats perf regression.  Drop before merge.
 * <p>
 * Mirrors FIT/PERF's KV get workload: N threads doing blocking gets over a pool of docs, randomly chosen.
 * Needs a cluster on localhost with a "default" bucket.  Skipped unless -Dbench=true.
 * <p>
 * ./mvnw -q -pl java-client -am test -Dtest=PeriodicStatsPerfBench -Dsurefire.failIfNoSpecifiedTests=false \
 *   -Djacoco.skip=true -Dbench=true -Dbench.stats=LOG -Dbench.seconds=30
 * <p>
 * Settings: bench.stats (LOG / DISABLED), bench.seconds, bench.warmupSeconds, bench.threads, bench.pool, bench.op
 * (get / replace), bench.jfr + bench.jfc (JFR recording of just the measured window), plus any
 * com.couchbase.perf.periodicStats.* toggle.
 */
class PeriodicStatsPerfBench {

  @Test
  void run() throws Exception {
    if (!Boolean.getBoolean("bench")) {
      return;
    }
    String mode = System.getProperty("bench.stats", "LOG");
    int seconds = Integer.getInteger("bench.seconds", 30);
    int warmup = Integer.getInteger("bench.warmupSeconds", 10);
    int threads = Integer.getInteger("bench.threads", 20);
    int pool = Integer.getInteger("bench.pool", 10000);
    String op = System.getProperty("bench.op", "get");

    try (Cluster cluster = Cluster.connect("couchbase://localhost", ClusterOptions.clusterOptions("Administrator", "password")
      .environment(env -> env.periodicStatsConfig(c -> { c.mode(PeriodicStatsConfig.Mode.valueOf(mode)); if (Boolean.getBoolean("bench.breakdown")) { c.breakdownOnAvgProcessCpuPercent(1); } })))) {
      Bucket bucket = cluster.bucket("default");
      Collection collection = bucket.defaultCollection();
      bucket.waitUntilReady(Duration.ofSeconds(30));

      for (int i = 0; i < pool; i++) {
        collection.upsert("doc-" + i, "{\"field\":\"value\"}");
      }

      // bench.loopCpu: pin the KV event-loop threads to this CPU alone (run the JVM with taskset excluding it), to
      // reproduce the EC2 rig's ceiling, where one saturated event loop caps throughput.
      String loopCpu = System.getProperty("bench.loopCpu");
      if (loopCpu != null) {
        String myPid = java.lang.management.ManagementFactory.getRuntimeMXBean().getName().split("@")[0];
        for (java.io.File task : new java.io.File("/proc/" + myPid + "/task").listFiles()) {
          String comm = new String(java.nio.file.Files.readAllBytes(new java.io.File(task, "comm").toPath())).trim();
          if (comm.startsWith("cb-io-kv")) {
            new ProcessBuilder("taskset", "-pc", loopCpu, task.getName()).inheritIO().start().waitFor();
          }
        }
      }

      LongAdder ops = new LongAdder();
      AtomicBoolean stop = new AtomicBoolean();
      List<Thread> workers = new ArrayList<>();
      for (int t = 0; t < threads; t++) {
        Thread thread = new Thread(() -> {
          ThreadLocalRandom random = ThreadLocalRandom.current();
          while (!stop.get()) {
            String id = "doc-" + random.nextInt(pool);
            if (op.equals("replace")) {
              collection.upsert(id, "{\"field\":\"value\"}");
            } else {
              collection.get(id);
            }
            ops.increment();
          }
        }, "bench-" + t);
        workers.add(thread);
        thread.start();
      }

      Thread.sleep(warmup * 1000L);
      String jfrFile = System.getProperty("bench.jfr");
      // Via reflection, as this module compiles against Java 8, which has no jdk.jfr.
      Object recording = null;
      if (jfrFile != null) {
        Class<?> configClass = Class.forName("jdk.jfr.Configuration");
        Object config = configClass.getMethod("create", java.nio.file.Path.class).invoke(null, java.nio.file.Paths.get(System.getProperty("bench.jfc")));
        Class<?> recordingClass = Class.forName("jdk.jfr.Recording");
        recording = recordingClass.getConstructor(configClass).newInstance(config);
        recordingClass.getMethod("setDestination", java.nio.file.Path.class).invoke(recording, java.nio.file.Paths.get(jfrFile));
        recordingClass.getMethod("start").invoke(recording);
      }
      com.sun.management.OperatingSystemMXBean os = (com.sun.management.OperatingSystemMXBean) java.lang.management.ManagementFactory.getOperatingSystemMXBean();
      // Hardware counters for just the measured window: far less noisy than CPU time on a busy machine.
      String pid = java.lang.management.ManagementFactory.getRuntimeMXBean().getName().split("@")[0];
      java.io.File perfOut = java.io.File.createTempFile("bench-perf", ".csv");
      Process perf = new ProcessBuilder("perf", "stat", "-x", ",", "-o", perfOut.getPath(),
        "-e", "instructions:u,cycles:u,cache-misses:u,instructions:k,cycles:k", "-p", pid, "--", "sleep", String.valueOf(seconds))
        .redirectErrorStream(true).start();
      // The FIT/PERF EC2 rig is capped by the one busy KV event-loop thread, so measure what lands on it.
      java.lang.management.ThreadMXBean tmx = java.lang.management.ManagementFactory.getThreadMXBean();
      List<Long> loopIds = new ArrayList<>();
      for (Thread t : Thread.getAllStackTraces().keySet()) {
        if (t.getName().startsWith("cb-io-kv")) {
          loopIds.add(t.getId());
        }
      }
      long[] loopCpuBefore = new long[loopIds.size()];
      long[] loopUserBefore = new long[loopIds.size()];
      for (int i = 0; i < loopIds.size(); i++) {
        loopCpuBefore[i] = tmx.getThreadCpuTime(loopIds.get(i));
        loopUserBefore[i] = tmx.getThreadUserTime(loopIds.get(i));
      }
      // Native tids of the event-loop threads, for perf stat -t.
      List<String> loopTids = new ArrayList<>();
      for (java.io.File task : new java.io.File("/proc/" + pid + "/task").listFiles()) {
        String comm = new String(java.nio.file.Files.readAllBytes(new java.io.File(task, "comm").toPath())).trim();
        if (comm.startsWith("cb-io-kv")) {
          loopTids.add(task.getName());
        }
      }
      java.io.File loopPerfOut = java.io.File.createTempFile("bench-perf-loop", ".csv");
      Process loopPerf = new ProcessBuilder("perf", "stat", "-x", ",", "-o", loopPerfOut.getPath(), "--per-thread",
        "-e", "instructions:u,cycles:u,instructions:k,cycles:k", "-t", String.join(",", loopTids), "--", "sleep", String.valueOf(seconds))
        .redirectErrorStream(true).start();
      long cpuBefore = os.getProcessCpuTime();
      long before = ops.sum();
      long start = System.nanoTime();
      Thread.sleep(seconds * 1000L);
      long done = ops.sum() - before;
      double elapsed = (System.nanoTime() - start) / 1e9;
      double cpuMicrosPerOp = (os.getProcessCpuTime() - cpuBefore) / 1000.0 / done;
      // Busiest event-loop thread (only one carries traffic with numKvConnections=1 against one node).
      long busiestCpu = 0;
      long busiestUser = 0;
      long allLoopCpu = 0;
      for (int i = 0; i < loopIds.size(); i++) {
        long c = tmx.getThreadCpuTime(loopIds.get(i)) - loopCpuBefore[i];
        long u = tmx.getThreadUserTime(loopIds.get(i)) - loopUserBefore[i];
        allLoopCpu += c;
        if (c > busiestCpu) {
          busiestCpu = c;
          busiestUser = u;
        }
      }
      String loopStats = String.format(" loopThreads=%d loopBusy%%=%.1f loopCpuNs/op=%.0f loopUserNs/op=%.0f allLoopCpuNs/op=%.0f",
        loopIds.size(), 100.0 * busiestCpu / (elapsed * 1e9), (double) busiestCpu / done, (double) busiestUser / done, (double) allLoopCpu / done);
      if (recording != null) {
        recording.getClass().getMethod("stop").invoke(recording);
        recording.getClass().getMethod("close").invoke(recording);
      }
      perf.waitFor();
      // Hybrid CPUs report per core type (cpu_core/..., cpu_atom/...): sum them.
      java.util.Map<String, Double> sums = new java.util.LinkedHashMap<>();
      for (String line : java.nio.file.Files.readAllLines(perfOut.toPath())) {
        String[] f = line.split(",");
        if (f.length > 2 && !f[0].isEmpty() && Character.isDigit(f[0].charAt(0))) {
          String event = f[2].replaceAll("^cpu_[a-z]+/", "").replace("/", ":");
          sums.merge(event, Double.parseDouble(f[0]), Double::sum);
        }
      }
      StringBuilder counters = new StringBuilder();
      sums.forEach((event, total) -> counters.append(String.format(" %s/op=%.0f", event, total / done)));
      loopPerf.waitFor();
      // --per-thread lines: "<comm>-<tid>,<count>,,<event>,..."; keep the busiest thread's numbers per event.
      java.util.Map<String, Double> loopMax = new java.util.LinkedHashMap<>();
      for (String line : java.nio.file.Files.readAllLines(loopPerfOut.toPath())) {
        String[] f = line.split(",");
        if (f.length > 3 && !f[1].isEmpty() && Character.isDigit(f[1].charAt(0))) {
          String event = f[3].replaceAll("^cpu_[a-z]+/", "").replace("/", ":");
          loopMax.merge(event, Double.parseDouble(f[1]), Math::max);
        }
      }
      loopMax.forEach((event, total) -> counters.append(String.format(" loop.%s/op=%.0f", event, total / done)));
      counters.append(loopStats);
      stop.set(true);
      for (Thread thread : workers) {
        thread.join();
      }

      System.out.printf("BENCH RESULT op=%s stats=%s threads=%d seconds=%d ops/s=%.0f cpuMicrosPerOp=%.2f%s toggles=%s%n",
        op, mode, threads, seconds, done / elapsed, cpuMicrosPerOp, counters, togglesSet());
    }
  }

  private static String togglesSet() {
    StringBuilder sb = new StringBuilder();
    System.getProperties().forEach((k, v) -> {
      if (k.toString().startsWith("com.couchbase.perf.")) {
        sb.append(k.toString().substring("com.couchbase.perf.".length())).append('=').append(v).append(' ');
      }
    });
    return sb.length() == 0 ? "none" : sb.toString().trim();
  }
}

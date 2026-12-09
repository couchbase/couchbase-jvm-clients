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

import java.util.LinkedHashMap;
import java.util.Map;

// THROWAWAY: remove before merge.  Toggles for hunting the periodic stats perf regression.
//
// Each toggle defaults to true (normal behaviour).  Set the system property to "false" to skip that work, e.g.
// -Dcom.couchbase.perf.periodicStats.histograms=false.  Works as a FIT tunable, since the performer sets tunables as
// system properties before creating the cluster.  Not under com.couchbase.env.*: the environment would reject them as
// unknown properties.
//
// Read once per Core, when its collector is created.  Only matter while periodic stats is enabled.
@Stability.Internal
public final class PerfToggles {
  static final String PREFIX = "com.couchbase.perf.periodicStats.";

  // The whole of recordAttempt, from RequestContext.closeAttempt: attempt count and latencies.
  public final boolean recordOperation;
  // HdrHistogram Recorder.recordValue for each latency (app, KV server, callback).
  public final boolean histograms;
  // Exact max + timestamp for each latency.
  public final boolean exactMax;
  // ErrorNames classification of failed operations.
  public final boolean errorNames;
  // Per-request phase timings: RequestContext.enterPhase (nanoTime + CAS) and the per-service phase maxes.
  public final boolean phases;
  // nanoTime around completing the response future in BaseRequest, and recording it.
  public final boolean callbackTiming;
  // Inflight counter in BaseRequest (CAS + LongAdder per request).
  public final boolean inflight;
  // The 1s sampler task.
  public final boolean sampler;

  static PerfToggles fromSystemProperties() {
    return new PerfToggles();
  }

  private PerfToggles() {
    recordOperation = read("recordOperation");
    histograms = read("histograms");
    exactMax = read("exactMax");
    errorNames = read("errorNames");
    phases = read("phases");
    callbackTiming = read("callbackTiming");
    inflight = read("inflight");
    sampler = read("sampler");
  }

  private static boolean read(String name) {
    return !"false".equalsIgnoreCase(System.getProperty(PREFIX + name));
  }

  boolean allOn() {
    return recordOperation && histograms && exactMax && errorNames && phases && callbackTiming && inflight && sampler;
  }

  @Override
  public String toString() {
    Map<String, Boolean> m = new LinkedHashMap<>();
    m.put("recordOperation", recordOperation);
    m.put("histograms", histograms);
    m.put("exactMax", exactMax);
    m.put("errorNames", errorNames);
    m.put("phases", phases);
    m.put("callbackTiming", callbackTiming);
    m.put("inflight", inflight);
    m.put("sampler", sampler);
    return m.toString();
  }
}

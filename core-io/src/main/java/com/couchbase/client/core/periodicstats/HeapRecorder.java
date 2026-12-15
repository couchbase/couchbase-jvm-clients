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
import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.lang.management.ManagementFactory;
import java.lang.management.MemoryMXBean;
import java.lang.management.MemoryPoolMXBean;
import java.lang.management.MemoryType;
import java.lang.management.MemoryUsage;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

// Heap used (avg, max), limit, and after GC.  Part of SysRecorder.
@Stability.Internal
final class HeapRecorder {
  private static final Logger logger = LoggerFactory.getLogger(HeapRecorder.class);

  private final @Nullable MemoryMXBean memory;
  private final List<MemoryPoolMXBean> heapPools;

  // Over the samples since the last harvest.
  private long usedSum;
  private long samples;
  private long maxUsed = -1;

  // Set by harvest().  See Window.SysData.
  long heapUsedSumBytes;
  long heapSamples;
  long heapMaxUsedBytes;
  long heapLimitBytes;
  @Nullable Long heapAfterGcBytes;

  HeapRecorder() {
    this.memory = memoryBean();
    this.heapPools = heapPoolBeans();
  }

  void sample() {
    long used = heapUsedBytes();
    if (used >= 0) {
      usedSum += used;
      samples++;
      maxUsed = Math.max(maxUsed, used);
    }
  }

  void harvest() {
    heapUsedSumBytes = usedSum;
    heapSamples = samples;
    heapMaxUsedBytes = maxUsed;
    heapLimitBytes = heapLimitBytes();
    heapAfterGcBytes = heapAfterGcBytes();

    usedSum = 0;
    samples = 0;
    maxUsed = -1;
  }

  // Includes garbage not yet collected.  -1 if not available.
  private long heapUsedBytes() {
    if (memory == null) {
      return -1;
    }
    try {
      return memory.getHeapMemoryUsage().getUsed();
    } catch (RuntimeException e) {
      return -1;
    }
  }

  // 0 if not defined.
  private long heapLimitBytes() {
    if (memory == null) {
      return 0;
    }
    try {
      return Math.max(0, memory.getHeapMemoryUsage().getMax());
    } catch (RuntimeException e) {
      return 0;
    }
  }

  // Heap in use just after the most recent GC, summed over the heap pools.  Null if no pool reports it.
  private @Nullable Long heapAfterGcBytes() {
    long total = 0;
    boolean any = false;
    for (MemoryPoolMXBean pool : heapPools) {
      try {
        MemoryUsage usage = pool.getCollectionUsage();
        if (usage != null) {
          total += usage.getUsed();
          any = true;
        }
      } catch (RuntimeException e) {
        // Pool no longer valid: skip it.
      }
    }
    return any ? total : null;
  }

  private static @Nullable MemoryMXBean memoryBean() {
    try {
      return ManagementFactory.getMemoryMXBean();
    } catch (Throwable t) {
      logger.debug("Heap stats not available for periodic stats", t);
      return null;
    }
  }

  private static List<MemoryPoolMXBean> heapPoolBeans() {
    try {
      List<MemoryPoolMXBean> result = new ArrayList<>();
      for (MemoryPoolMXBean pool : ManagementFactory.getMemoryPoolMXBeans()) {
        if (pool.getType() == MemoryType.HEAP) {
          result.add(pool);
        }
      }
      return result;
    } catch (Throwable t) {
      logger.debug("Heap pool stats not available for periodic stats", t);
      return Collections.emptyList();
    }
  }
}

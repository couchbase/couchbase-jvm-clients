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
import com.sun.management.GarbageCollectionNotificationInfo;
import com.sun.management.GcInfo;
import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.lang.management.GarbageCollectorMXBean;
import java.lang.management.ManagementFactory;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

import javax.management.ListenerNotFoundException;
import javax.management.Notification;
import javax.management.NotificationEmitter;
import javax.management.NotificationListener;
import javax.management.openmbean.CompositeData;

// GC count, total time, and longest GC.  Part of SysRecorder.
//
// The longest GC comes from a listener on the GC beans, which runs on a JDK thread: its state is guarded by lock.
// GCs are JVM-wide, so every Core's listener sees every GC.
@Stability.Internal
final class GcRecorder {
  private static final Logger logger = LoggerFactory.getLogger(GcRecorder.class);

  private final List<GarbageCollectorMXBean> gcs;
  // GC beans the listener was added to.  Empty if none, and then gc max is not available.
  private final List<NotificationEmitter> emitters = new ArrayList<>();
  private final NotificationListener listener = this::onNotification;
  // Epoch millis of JVM start, as GcInfo start times are relative to it.
  private final long jvmStartMillis;

  private long lastCount;
  private long lastMillis;

  private final Object lock = new Object();
  // Longest GC since the last harvest, and when it began (epoch millis).  Both -1 if none.
  private long maxMillis = -1;
  private long maxAtMillis = -1;

  // Set by harvest().  See Window.SysData.
  long gcCount;
  long gcMillis;
  long gcMaxMillis;
  long gcMaxAtMillis;

  GcRecorder() {
    this.gcs = pauseGcBeans();
    this.jvmStartMillis = jvmStartMillis();
    // Baseline, so the first window covers only time since the collector started.
    lastCount = count();
    lastMillis = millis();
    addListener();
  }

  void harvest() {
    long count = count();
    long millis = millis();
    gcCount = Math.max(0, count - lastCount);
    gcMillis = Math.max(0, millis - lastMillis);
    lastCount = count;
    lastMillis = millis;

    synchronized (lock) {
      gcMaxMillis = maxMillis;
      gcMaxAtMillis = maxAtMillis;
      maxMillis = -1;
      maxAtMillis = -1;
    }
    if (gcMaxMillis < 0 && !emitters.isEmpty()) {
      gcMaxMillis = 0; // Listening, and no GCs.
    }
  }

  // Removes the listener.  Called once, when the collector stops.
  void close() {
    for (NotificationEmitter emitter : emitters) {
      try {
        emitter.removeNotificationListener(listener);
      } catch (ListenerNotFoundException | RuntimeException e) {
        logger.debug("Failed to remove GC listener for periodic stats", e);
      }
    }
    emitters.clear();
  }

  private void onNotification(Notification notification, @Nullable Object handback) {
    try {
      if (!notification.getType().equals(GarbageCollectionNotificationInfo.GARBAGE_COLLECTION_NOTIFICATION)) {
        return;
      }
      GarbageCollectionNotificationInfo gcNotification = GarbageCollectionNotificationInfo.from((CompositeData) notification.getUserData());
      if (isConcurrentCycle(gcNotification)) {
        return;
      }
      GcInfo info = gcNotification.getGcInfo();
      long duration = info.getDuration();
      synchronized (lock) {
        if (duration > maxMillis) {
          maxMillis = duration;
          maxAtMillis = jvmStartMillis < 0 ? -1 : jvmStartMillis + info.getStartTime();
        }
      }
    } catch (RuntimeException e) {
      logger.debug("Failed to read GC notification for periodic stats", e);
    }
  }

  // Some collectors report each whole concurrent cycle as a notification, although most of it runs alongside the
  // application, so it isn't a pause.  Their bean count and time are pauses only, so those are kept.
  // - CMS (Java 8 to 13): the cycle has cause "No GC".  This drops its short initial mark and remark pauses from the max.
  // - ZGC (Java 11 to 16): a single "ZGC" bean.  Later versions have separate "Cycles" and "Pauses" beans.
  private static boolean isConcurrentCycle(GarbageCollectionNotificationInfo gcNotification) {
    String name = gcNotification.getGcName();
    return ("ConcurrentMarkSweep".equals(name) && "No GC".equals(gcNotification.getGcCause()))
      || "ZGC".equals(name);
  }

  // Same beans as count/total (no "Cycles" beans).
  private void addListener() {
    for (GarbageCollectorMXBean gc : gcs) {
      if (gc instanceof NotificationEmitter) {
        try {
          NotificationEmitter emitter = (NotificationEmitter) gc;
          emitter.addNotificationListener(listener, null, null);
          emitters.add(emitter);
        } catch (RuntimeException e) {
          logger.debug("Failed to add GC listener for periodic stats", e);
        }
      }
    }
  }

  private long count() {
    long total = 0;
    for (GarbageCollectorMXBean gc : gcs) {
      total += Math.max(0, gc.getCollectionCount()); // -1 if undefined
    }
    return total;
  }

  private long millis() {
    long total = 0;
    for (GarbageCollectorMXBean gc : gcs) {
      total += Math.max(0, gc.getCollectionTime()); // -1 if undefined
    }
    return total;
  }

  // -1 if not available.
  private static long jvmStartMillis() {
    try {
      return ManagementFactory.getRuntimeMXBean().getStartTime();
    } catch (Throwable t) {
      return -1;
    }
  }

  // ZGC and Shenandoah have separate "Cycles" (concurrent cycle) and "Pauses" beans.  Only pauses are wanted, and
  // counting both would double count.
  private static List<GarbageCollectorMXBean> pauseGcBeans() {
    try {
      List<GarbageCollectorMXBean> result = new ArrayList<>();
      for (GarbageCollectorMXBean gc : ManagementFactory.getGarbageCollectorMXBeans()) {
        if (!gc.getName().contains("Cycles")) {
          result.add(gc);
        }
      }
      return result;
    } catch (Throwable t) {
      logger.debug("GC stats not available for periodic stats", t);
      return Collections.emptyList();
    }
  }
}

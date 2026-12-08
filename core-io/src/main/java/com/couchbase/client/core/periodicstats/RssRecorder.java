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

import java.io.BufferedReader;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.List;

// Resident set size (max) and container memory limit.  Linux only.  Part of SysRecorder.
@Stability.Internal
final class RssRecorder {
  private static final Logger logger = LoggerFactory.getLogger(RssRecorder.class);
  private static final Path PROC_SELF_STATUS = Paths.get("/proc/self/status");
  // Only the cgroup root is checked, which is what a container sees.  A limit on a parent cgroup on a bare host (e.g.
  // a systemd slice) is missed.
  private static final Path CGROUP_V2_MEMORY_MAX = Paths.get("/sys/fs/cgroup/memory.max");
  private static final Path CGROUP_V1_MEMORY_LIMIT = Paths.get("/sys/fs/cgroup/memory/memory.limit_in_bytes");
  // At or above this, a cgroup v1 limit means none (it reports ~Long.MAX_VALUE rounded down to a page).
  private static final long NO_MEMORY_LIMIT = 1L << 60;

  // Null if neither exists (e.g. not Linux, or not in a container).
  private final @Nullable Path memoryLimitFile;
  // Cleared on the first failed read, so non-Linux platforms don't retry every sample.
  private boolean rssAvailable = true;
  // Since the last harvest, or -1 if none.
  private long max = -1;

  // Set by harvest().  See Window.SysData.
  long rssMaxBytes;
  long rssLimitBytes;

  RssRecorder() {
    this.memoryLimitFile = memoryLimitFile();
  }

  void sample() {
    max = Math.max(max, rssBytes());
  }

  void harvest() {
    rssMaxBytes = max;
    rssLimitBytes = memoryLimitBytes();
    max = -1;
  }

  // Resident set size from the "VmRSS:   123456 kB" line of /proc/self/status (Linux).  -1 if not available.
  private long rssBytes() {
    if (!rssAvailable) {
      return -1;
    }
    try (BufferedReader reader = Files.newBufferedReader(PROC_SELF_STATUS, StandardCharsets.US_ASCII)) {
      String line;
      while ((line = reader.readLine()) != null) {
        if (line.startsWith("VmRSS:")) {
          String[] parts = line.trim().split("\\s+");
          if (parts.length != 3 || !parts[2].equals("kB")) {
            throw new IOException("Unexpected VmRSS line in " + PROC_SELF_STATUS + ": " + line);
          }
          return Long.parseLong(parts[1]) * 1024;
        }
      }
      throw new IOException("No VmRSS line in " + PROC_SELF_STATUS);
    } catch (IOException | RuntimeException e) {
      rssAvailable = false;
      logger.debug("RSS not available for periodic stats", e);
      return -1;
    }
  }

  // Container memory limit from cgroup.  -1 if none or not available.
  private long memoryLimitBytes() {
    if (memoryLimitFile == null) {
      return -1;
    }
    try {
      List<String> lines = Files.readAllLines(memoryLimitFile, StandardCharsets.US_ASCII);
      String value = lines.isEmpty() ? "" : lines.get(0).trim();
      if (value.equals("max")) { // cgroup v2: no limit
        return -1;
      }
      long limit = Long.parseLong(value);
      return limit >= NO_MEMORY_LIMIT ? -1 : limit;
    } catch (IOException | RuntimeException e) {
      return -1;
    }
  }

  private static @Nullable Path memoryLimitFile() {
    try {
      for (Path p : new Path[]{CGROUP_V2_MEMORY_MAX, CGROUP_V1_MEMORY_LIMIT}) {
        if (Files.isReadable(p)) {
          return p;
        }
      }
    } catch (RuntimeException e) {
      logger.debug("Memory limit not available for periodic stats", e);
    }
    return null;
  }
}

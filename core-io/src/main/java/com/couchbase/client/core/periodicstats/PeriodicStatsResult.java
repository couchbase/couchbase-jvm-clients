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
import com.couchbase.client.core.json.Mapper;

import static java.util.Objects.requireNonNull;

/**
 * The SDK's periodic stats for one completed interval: a summary of operations, connections, internal pressure and
 * process resources, intended to help diagnose problems.
 * <p>
 * This is intended to be logged, or stored somewhere of your choosing, as an opaque blob for later debugging, with
 * Couchbase support or otherwise.  It is not intended to be parsed or inspected programmatically:
 * both the text from {@link #toString()} and the JSON from {@link #exportToJson()} are undefined formats, and
 * their contents and structure may change in any release, including patch releases.
 */
@Stability.Volatile
public final class PeriodicStatsResult {
  private final PeriodicStatsSnapshot snapshot;

  @Stability.Internal
  public PeriodicStatsResult(PeriodicStatsSnapshot snapshot) {
    this.snapshot = requireNonNull(snapshot);
  }

  @Stability.Internal
  public PeriodicStatsSnapshot snapshot() {
    return snapshot;
  }

  /**
   * Returns the stats as JSON, for storing as an opaque blob.
   * <p>
   * The structure is undefined and may change in any release.  Please do not parse it or depend on it.
   */
  public String exportToJson() {
    return Mapper.encodeAsString(snapshot.exportAsMap());
  }

  /**
   * Returns the stats as human-readable lines, in the same form the SDK logs them.
   * <p>
   * The format is undefined and may change in any release.  Please do not parse it or depend on it.
   */
  @Override
  public String toString() {
    return snapshot.toString();
  }
}

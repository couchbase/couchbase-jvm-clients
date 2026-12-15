/*
 * Copyright 2026 Couchbase, Inc.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 * https://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package com.couchbase.client.core.topology;

import com.couchbase.client.core.annotation.Stability;
import com.couchbase.client.core.config.BucketConfig;
import com.couchbase.client.core.config.CouchbaseBucketConfig;
import com.couchbase.client.core.config.GlobalConfig;
import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.EnumSet;
import java.util.Objects;
import java.util.Set;

import static com.couchbase.client.core.logging.RedactableArgument.redactSystem;
import static com.couchbase.client.core.logging.RedactableArgument.redactMeta;
import static com.couchbase.client.core.util.CbCollections.setOf;
/**
 * Logs cluster and bucket configuration changes at INFO when they're meaningful
 * to a user, otherwise at DEBUG.
 * <p>
 * This intentionally uses the deprecated {@link GlobalConfig} and {@link BucketConfig} classes, as they map more directly
 * to the raw server configs than the *Topology classes.
 */
@Stability.Internal
public class TopologyChangeLogger {
  private static final Logger log = LoggerFactory.getLogger(TopologyChangeLogger.class);

  private enum GlobalChange {
    NODES,
    CLUSTER_CAPABILITIES,
    CLUSTER_IDENTITY,
  }

  private enum BucketChange {
    NODES,
    BUCKET_CAPABILITIES,
    CLUSTER_CAPABILITIES,
    LOCATOR,
    BUCKET_TYPE,
    BUCKET_UUID,
    FAST_FORWARD_MAP,
    NUM_REPLICAS,
    NUM_PARTITIONS,
    PARTITION_MAP,
  }

  private TopologyChangeLogger() {
  }

  // fromBucket is set if the global config was derived from a bucket config.  The raw JSON is not logged then,
  // as the bucket config's log line will include it.
  public static void logChange(@Nullable GlobalConfig previous, GlobalConfig applied, String rawJson, String origin, @Nullable String fromBucket) {
    try {
      String label = "global cluster topology";
      String detailFormat = fromBucket == null ? ": {}" : ", from config for bucket [{}]";
      Object detail = fromBucket == null ? redactSystem(rawJson) : redactMeta(fromBucket);

      if (previous == null) {
        log.info("Saw {} for the first time, at revision {}, from {}" + detailFormat,
                label, applied.version(), redactSystem(origin), detail);
        return;
      }

      Set<GlobalChange> changes = diff(previous, applied);
      boolean meaningful = !changes.isEmpty();
      String msg = "Change to {} (revision {} -> {}) {} from {}" + detailFormat;
      if (meaningful) {
        log.info(msg, label, previous.version(), applied.version(), changes, redactSystem(origin), detail);
      } else {
        log.debug(msg, label, previous.version(), applied.version(), changes, redactSystem(origin), detail);
      }
    } catch (Throwable ignored) {
      // Silently discard.  Logging is non-essential.
    }
  }

  public static void logChange(@Nullable BucketConfig previous, BucketConfig applied, String rawJson, String origin) {
    try {
      String label = "topology for bucket [" + redactMeta(applied.name()) + "]";

      if (previous == null) {
        log.info("Saw {} for the first time, at revision {}, from {}: {}",
                label, applied.version(), redactSystem(origin), redactSystem(rawJson));
        return;
      }

      Set<BucketChange> changes = diff(previous, applied);
      // Config changes caused by partition map shuffling is very common during rebalances, and too expensive to
      // log at INFO.  Skip no-op changes too.
      boolean meaningful = !changes.isEmpty() && !changes.equals(setOf(BucketChange.PARTITION_MAP));
      String msg = "Change to {} (revision {} -> {}) {} from {}: {}";
      if (meaningful) {
        log.info(msg, label, previous.version(), applied.version(), changes, redactSystem(origin), redactSystem(rawJson));
      } else {
        log.debug(msg, label, previous.version(), applied.version(), changes, redactSystem(origin), redactSystem(rawJson));
      }
    } catch (Throwable ignored) {
      // Silently discard.  Logging is non-essential.
    }
  }

  private static Set<GlobalChange> diff(GlobalConfig previous, GlobalConfig applied) {
    EnumSet<GlobalChange> changes = EnumSet.noneOf(GlobalChange.class);
    if (!Objects.equals(previous.portInfos(), applied.portInfos())) changes.add(GlobalChange.NODES);
    if (!Objects.equals(previous.clusterCapabilities(), applied.clusterCapabilities()))
      changes.add(GlobalChange.CLUSTER_CAPABILITIES);
    if (!Objects.equals(previous.clusterIdent(), applied.clusterIdent())) changes.add(GlobalChange.CLUSTER_IDENTITY);
    return changes;
  }

  private static Set<BucketChange> diff(BucketConfig previous, BucketConfig applied) {
    EnumSet<BucketChange> changes = EnumSet.noneOf(BucketChange.class);
    // NodeInfo has no server group, so compare the topology nodes too.
    if (!Objects.equals(previous.nodes(), applied.nodes())
      || !Objects.equals(previous.asClusterTopology().nodes(), applied.asClusterTopology().nodes())) {
      changes.add(BucketChange.NODES);
    }
    if (!Objects.equals(previous.bucketCapabilities(), applied.bucketCapabilities()))
      changes.add(BucketChange.BUCKET_CAPABILITIES);
    if (!Objects.equals(previous.clusterCapabilities(), applied.clusterCapabilities()))
      changes.add(BucketChange.CLUSTER_CAPABILITIES);
    if (!Objects.equals(previous.locator(), applied.locator())) changes.add(BucketChange.LOCATOR);
    if (!Objects.equals(previous.type(), applied.type())) changes.add(BucketChange.BUCKET_TYPE);
    if (!Objects.equals(previous.uuid(), applied.uuid())) changes.add(BucketChange.BUCKET_UUID);
    if (previous.hasFastForwardMap() != applied.hasFastForwardMap()) changes.add(BucketChange.FAST_FORWARD_MAP);

    if (previous instanceof CouchbaseBucketConfig && applied instanceof CouchbaseBucketConfig) {
      CouchbaseBucketConfig p = (CouchbaseBucketConfig) previous;
      CouchbaseBucketConfig a = (CouchbaseBucketConfig) applied;
      if (p.numberOfReplicas() != a.numberOfReplicas()) changes.add(BucketChange.NUM_REPLICAS);
      if (p.numberOfPartitions() != a.numberOfPartitions()) changes.add(BucketChange.NUM_PARTITIONS);
      if (!partitionsToString(p).equals(partitionsToString(a))) changes.add(BucketChange.PARTITION_MAP);
    }

    return changes;
  }

  private static String partitionsToString(CouchbaseBucketConfig config) {
    StringBuilder sb = new StringBuilder();
    int n = config.numberOfPartitions();
    for (int i = 0; i < n; i++) {
      sb.append(i).append(':').append(config.nodeIndexForActive(i, false));
      for (int r = 0; r < config.numberOfReplicas(); r++) {
        sb.append(',').append(config.nodeIndexForReplica(i, r, false));
      }
      sb.append(';');
    }
    return sb.toString();
  }
}

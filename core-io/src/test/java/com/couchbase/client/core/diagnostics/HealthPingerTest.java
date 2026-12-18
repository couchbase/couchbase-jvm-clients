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

package com.couchbase.client.core.diagnostics;

import com.couchbase.client.core.config.ClusterConfig;
import com.couchbase.client.core.msg.RequestTarget;
import com.couchbase.client.core.service.ServiceType;
import com.couchbase.client.core.topology.ClusterTopologyWithBucket;
import com.couchbase.client.core.topology.NodeIdentifier;
import org.junit.jupiter.api.Test;

import java.util.HashSet;
import java.util.Optional;
import java.util.Set;

import static com.couchbase.client.core.diagnostics.HealthPinger.extractPingTargets;
import static com.couchbase.client.core.service.ServiceType.KV;
import static com.couchbase.client.core.service.ServiceType.QUERY;
import static com.couchbase.client.core.service.ServiceType.VIEWS;
import static com.couchbase.client.core.topology.TopologyTestUtils.nodeId;
import static com.couchbase.client.core.topology.TopologyTestUtils.topologyParser;
import static com.couchbase.client.core.util.CbCollections.listOf;
import static com.couchbase.client.core.util.CbCollections.setOf;
import static java.util.Collections.emptySet;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class HealthPingerTest {

  private static final String BUCKET = "travel-sample";
  private static final NodeIdentifier hasActives = new NodeIdentifier("1.2.3.4", 8091, "1.2.3.4");
  private static final NodeIdentifier noActives = new NodeIdentifier("2.3.4.5", 8091, "2.3.4.5");

  /**
   * Both nodes host the bucket, but only one hosts active partitions.
   * This happens during a rebalance.
   */
  private static ClusterConfig configWithNodeHostingNoActivePartitions() {
    return configFromResource("config_7.6.0_2kv_but_only_1_has_active_partitions.json");
  }

  private static ClusterConfig configFromResource(String resourceName) {
    ClusterConfig config = new ClusterConfig();
    config.setBucketConfig(
      (ClusterTopologyWithBucket) topologyParser()
        .withResourcesFrom(ClusterConfig.class)
        .parseResource(resourceName)
    );
    return config;
  }

  private static Set<RequestTarget> extract(Set<ServiceType> serviceTypes) {
    return extract(configWithNodeHostingNoActivePartitions(), BUCKET, serviceTypes);
  }

  private static Set<RequestTarget> extract(
    ClusterConfig config,
    String bucket,
    Set<ServiceType> serviceTypes
  ) {
    return extractPingTargets(
      config,
      serviceTypes,
      Optional.of(bucket),
      WaitUntilReadyHelper.WaitUntilReadyLogger.dummy
    );
  }

  @Test
  void viewsTargetsOnlyIncludeNodesWithActivePartitions() {
    assertEquals(
      setOf(new RequestTarget(VIEWS, hasActives, BUCKET)),
      extract(setOf(VIEWS))
    );
  }

  @Test
  void kvTargetsIncludeNodesWithoutActivePartitions() {
    assertEquals(
      setOf(
        new RequestTarget(KV, hasActives, BUCKET),
        new RequestTarget(KV, noActives, BUCKET)
      ),
      extract(setOf(KV))
    );
  }

  @Test
  void defaultServicesSkipOnlyViewsOnNodeWithoutActivePartitions() {
    Set<RequestTarget> targets = extract(emptySet());

    assertTrue(targets.contains(new RequestTarget(VIEWS, hasActives, BUCKET)));
    assertTrue(targets.stream().noneMatch(it -> it.serviceType() == VIEWS && it.nodeIdentifier().equals(noActives)));
    assertTrue(targets.contains(new RequestTarget(KV, noActives, BUCKET)));
  }

  @Test
  void bucketPingIncludesQueryOnNodesNotHostingBucket() {
    // One KV node hosting the bucket, and two query-only nodes.
    ClusterConfig config = configFromResource("config_7.2.2_1kv_2query.json");

    assertEquals(
      setOf(
        new RequestTarget(KV, nodeId("192.168.106.130"), BUCKET),
        new RequestTarget(QUERY, nodeId("192.168.106.128"), null),
        new RequestTarget(QUERY, nodeId("192.168.106.129"), null)
      ),
      extract(config, BUCKET, setOf(KV, QUERY))
    );
  }

  @Test
  void bucketPingSkipsKvButNotQueryOnNodeNotHostingBucket() {
    // Five KV+query nodes, but node 003 isn't hosting the bucket yet.
    ClusterConfig config = configFromResource("config_7.6_external_manager_ports_not_unique_with_bucket.json");
    String bucket = "default";
    String hostFormat = "svc-dqisea-node-%s.nyarjaj-crhge67o.sandbox.nonprod-project-avengers.com";

    Set<RequestTarget> expected = new HashSet<>();
    for (String node : listOf("001", "002", "004", "005")) {
      expected.add(new RequestTarget(KV, nodeId(String.format(hostFormat, node)), bucket));
    }
    for (String node : listOf("001", "002", "003", "004", "005")) {
      expected.add(new RequestTarget(QUERY, nodeId(String.format(hostFormat, node)), null));
    }

    assertEquals(expected, extract(config, bucket, setOf(KV, QUERY)));
  }
}

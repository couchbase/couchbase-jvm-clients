/*
 * Copyright (c) 2018 Couchbase, Inc.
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

package com.couchbase.client.core;

import com.couchbase.client.core.cnc.Event;
import com.couchbase.client.core.cnc.SimpleEventBus;
import com.couchbase.client.core.cnc.events.core.InitGlobalConfigFailedEvent;
import com.couchbase.client.core.config.ClusterConfig;
import com.couchbase.client.core.config.ConfigurationProvider;
import com.couchbase.client.core.env.Authenticator;
import com.couchbase.client.core.env.CoreEnvironment;
import com.couchbase.client.core.env.OwnedOrExternal;
import com.couchbase.client.core.env.PasswordAuthenticator;
import com.couchbase.client.core.env.TimeoutConfig;
import com.couchbase.client.core.error.GlobalConfigNotFoundException;
import com.couchbase.client.core.error.UnsupportedConfigMechanismException;
import com.couchbase.client.core.node.Node;
import com.couchbase.client.core.service.ServiceType;
import com.couchbase.client.core.topology.ClusterTopologyWithBucket;
import com.couchbase.client.core.topology.NodeIdentifier;
import com.couchbase.client.core.transaction.cleanup.CoreTransactionsCleanup;
import com.couchbase.client.core.util.ConnectionString;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.mockito.stubbing.Answer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.publisher.Sinks;
import reactor.core.scheduler.Schedulers;

import java.time.Duration;
import java.util.Arrays;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;

import static com.couchbase.client.core.env.OwnedOrExternal.external;
import static com.couchbase.client.core.env.OwnedOrExternal.owned;
import static com.couchbase.client.core.topology.TopologyTestUtils.nodeId;
import static com.couchbase.client.core.topology.TopologyTestUtils.topologyParser;
import static com.couchbase.client.core.util.CbCollections.mapOf;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.anyBoolean;
import static org.mockito.Mockito.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.timeout;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * Verifies the various functionality of the {@link Core}.
 */
@SuppressWarnings("UnassignedFluxMonoInstance")
class CoreTest {
  private static final Logger logger = LoggerFactory.getLogger(CoreTest.class);

  private static CoreEnvironment ENV;

  private static final String LOCALHOST = "127.0.0.1";
  private static final ConnectionString CONNECTION_STRING = ConnectionString.create("127.0.0.1");

  private static SimpleEventBus EVENT_BUS;

  private static final Authenticator AUTHENTICATOR = PasswordAuthenticator.create("foo", "bar");

  private static final int TIMEOUT = 1000;

  @BeforeAll
  static void beforeAll() {
    EVENT_BUS = new SimpleEventBus(true);
    ENV = CoreEnvironment.builder().eventBus(EVENT_BUS).build();
  }

  @AfterAll
  static void afterAll() {
    ENV.shutdown();
  }

  private static class MockConfigProvider {
    private final ConfigurationProvider configProvider = mock(ConfigurationProvider.class);
    private final Sinks.Many<ClusterConfig> configs = Sinks.many().replay().all();
    private final ClusterConfig clusterConfig = new ClusterConfig();

    MockConfigProvider() {
      when(configProvider.configs()).thenReturn(configs.asFlux());
      when(configProvider.config()).thenReturn(clusterConfig);
      when(configProvider.closeBucket(anyString(), anyBoolean())).thenReturn(Mono.empty());
      when(configProvider.shutdown()).thenAnswer((Answer<Mono<Void>>) invocationOnMock -> {
        configs.tryEmitComplete().orThrow();
        return Mono.empty();
      });
    }

    public void accept(ClusterTopologyWithBucket bucketConfig) {
      clusterConfig.setBucketConfig(bucketConfig);
      logger.info("Emitting config {}", clusterConfig);
      configs.tryEmitNext(clusterConfig).orThrow();
    }
  }

  private static ClusterTopologyWithBucket readTopology(String resourceName) {
    return topologyParser()
      .withResourcesFrom(CoreTest.class)
      .parseResource(resourceName)
      .requireBucket();
  }

  /**
   * This test initializes with a first config and then pushes a second one, making sure that
   * the difference in services and nodes is enabled.
   */
  @Test
  void addNodesAndServicesOnNewConfig() throws Exception {
    MockConfigProvider mockConfigProvider = new MockConfigProvider();

    Node mock101 = mock(Node.class);
    Node mock102 = mock(Node.class);
    configureMock(mock101, "mock101", "10.143.190.101", 8091);
    configureMock(mock102, "mock102", "10.143.190.102", 8091);

    final Map<NodeIdentifier, Node> mocks = mapOf(
      mock101.identifier(), mock101,
      mock102.identifier(), mock102
    );
    try (Core core = new Core(ENV, AUTHENTICATOR, CONNECTION_STRING) {
      @Override
      public ConfigurationProvider createConfigurationProvider() {
        return mockConfigProvider.configProvider;
      }

      @Override
      protected Node createNode(final NodeIdentifier target) {
        return mocks.get(target);
      }
    }) {
      logger.info("Validating");
      verify(mock101, timeout(TIMEOUT).times(0)).addService(any(), anyInt(), any());
      verify(mock102, timeout(TIMEOUT).times(0)).addService(any(), anyInt(), any());

      ClusterTopologyWithBucket oneNodeConfig = readTopology("one_node_config.json");
      mockConfigProvider.accept(oneNodeConfig);

      logger.info("Validating 1");
      logger.info("Validating 2");
      verify(mock101, timeout(TIMEOUT).times(1))
        .addService(ServiceType.VIEWS, 8092, Optional.empty());
      logger.info("Validating 3");
      verify(mock101, timeout(TIMEOUT).times(1))
        .addService(ServiceType.MANAGER, 8091, Optional.empty());
      verify(mock101, timeout(TIMEOUT).times(1))
        .addService(ServiceType.QUERY, 8093, Optional.empty());
      verify(mock101, timeout(TIMEOUT).times(1))
        .addService(ServiceType.KV, 11210, Optional.of("travel-sample"));
      logger.info("Done validating");

      verify(mock102, never()).addService(ServiceType.VIEWS, 8092, Optional.empty());
      verify(mock102, never()).addService(ServiceType.MANAGER, 8091, Optional.empty());
      verify(mock102, never()).addService(ServiceType.QUERY, 8093, Optional.empty());
      verify(mock102, never()).addService(ServiceType.KV, 11210, Optional.of("travel-sample"));

      ClusterTopologyWithBucket twoNodeConfig = readTopology("two_nodes_config.json");
      mockConfigProvider.accept(twoNodeConfig);

      logger.info("Validating");
      verify(mock101, timeout(TIMEOUT).times(2))
        .addService(ServiceType.VIEWS, 8092, Optional.empty());
      verify(mock101, timeout(TIMEOUT).times(2))
        .addService(ServiceType.MANAGER, 8091, Optional.empty());
      verify(mock101, timeout(TIMEOUT).times(2))
        .addService(ServiceType.QUERY, 8093, Optional.empty());
      verify(mock101, timeout(TIMEOUT).times(2))
        .addService(ServiceType.KV, 11210, Optional.of("travel-sample"));

      verify(mock102, timeout(TIMEOUT).times(1))
        .addService(ServiceType.VIEWS, 8092, Optional.empty());
      verify(mock102, timeout(TIMEOUT).times(1))
        .addService(ServiceType.MANAGER, 8091, Optional.empty());
      verify(mock102, timeout(TIMEOUT).times(1))
        .addService(ServiceType.QUERY, 8093, Optional.empty());
      verify(mock102, timeout(TIMEOUT).times(1))
        .addService(ServiceType.KV, 11210, Optional.of("travel-sample"));
    }
  }

  void configureMock(Node mock, String id, String ip, int port) {
    when(mock.identifier()).thenReturn(nodeId(ip, port));
    when(mock.addService(any(ServiceType.class), anyInt(), any(Optional.class)))
      .thenAnswer((Answer<Mono<Void>>) invocation -> {
        logger.info("{}.addService called with arguments: {}", id, Arrays.toString(invocation.getArguments()));
        return Mono.empty();
      });
    when(mock.removeService(any(ServiceType.class), any(Optional.class)))
      .thenAnswer((Answer<Mono<Void>>) invocation -> {
        logger.info("{}.removeService called with arguments: {}", id, Arrays.toString(invocation.getArguments()));
        return Mono.empty();
      });
    when(mock.serviceEnabled(any(ServiceType.class))).thenReturn(true);
    when(mock.disconnect()).thenReturn(Mono.empty());

    logger.info("Configured mock {} {} {}", id, ip, port);
  }

  @Test
  void addServicesOnNewConfig() throws Exception {
    MockConfigProvider mockConfigProvider = new MockConfigProvider();

    Node mock101 = mock(Node.class);
    Node mock102 = mock(Node.class);
    configureMock(mock101, "mock101", "10.143.190.101", 8091);
    configureMock(mock102, "mock102", "10.143.190.102", 8091);

    final Map<NodeIdentifier, Node> mocks = mapOf(
      mock101.identifier(), mock101,
      mock102.identifier(), mock102
    );
    try (Core core = new Core(ENV, AUTHENTICATOR, CONNECTION_STRING) {
      @Override
      public ConfigurationProvider createConfigurationProvider() {
        return mockConfigProvider.configProvider;
      }

      @Override
      protected Node createNode(final NodeIdentifier target) {
        return mocks.get(target);
      }
    }) {
      logger.info("Validating");
      verify(mock101, timeout(TIMEOUT).times(0)).addService(any(), anyInt(), any());
      verify(mock102, timeout(TIMEOUT).times(0)).addService(any(), anyInt(), any());

      ClusterTopologyWithBucket twoNodesConfig = readTopology("two_nodes_config.json");
      mockConfigProvider.accept(twoNodesConfig);

      logger.info("Validating");
      verify(mock101, timeout(TIMEOUT).times(1))
        .addService(ServiceType.VIEWS, 8092, Optional.empty());
      verify(mock101, timeout(TIMEOUT).times(1))
        .addService(ServiceType.MANAGER, 8091, Optional.empty());
      verify(mock101, timeout(TIMEOUT).times(1))
        .addService(ServiceType.QUERY, 8093, Optional.empty());
      verify(mock101, timeout(TIMEOUT).times(1))
        .addService(ServiceType.KV, 11210, Optional.of("travel-sample"));

      verify(mock102, timeout(TIMEOUT).times(1))
        .addService(ServiceType.VIEWS, 8092, Optional.empty());
      verify(mock102, timeout(TIMEOUT).times(1))
        .addService(ServiceType.MANAGER, 8091, Optional.empty());
      verify(mock102, timeout(TIMEOUT).times(1))
        .addService(ServiceType.QUERY, 8093, Optional.empty());
      verify(mock102, timeout(TIMEOUT).times(1))
        .addService(ServiceType.KV, 11210, Optional.of("travel-sample"));

      ClusterTopologyWithBucket twoNodesConfigMore = readTopology("two_nodes_config_more_services.json");
      mockConfigProvider.accept(twoNodesConfigMore);

      logger.info("Validating");
      verify(mock101, timeout(TIMEOUT).times(2))
        .addService(ServiceType.VIEWS, 8092, Optional.empty());
      verify(mock101, timeout(TIMEOUT).times(2))
        .addService(ServiceType.MANAGER, 8091, Optional.empty());
      verify(mock101, timeout(TIMEOUT).times(2))
        .addService(ServiceType.QUERY, 8093, Optional.empty());
      verify(mock101, timeout(TIMEOUT).times(2))
        .addService(ServiceType.KV, 11210, Optional.of("travel-sample"));

      verify(mock102, timeout(TIMEOUT).times(2))
        .addService(ServiceType.VIEWS, 8092, Optional.empty());
      verify(mock102, timeout(TIMEOUT).times(2))
        .addService(ServiceType.MANAGER, 8091, Optional.empty());
      verify(mock102, timeout(TIMEOUT).times(2))
        .addService(ServiceType.QUERY, 8093, Optional.empty());
      verify(mock102, timeout(TIMEOUT).times(2))
        .addService(ServiceType.KV, 11210, Optional.of("travel-sample"));

      verify(mock102, timeout(TIMEOUT).times(1))
        .addService(ServiceType.SEARCH, 8094, Optional.empty());
    }
  }

  @Test
  void removeNodesAndServicesOnNewConfig() throws Exception {
    MockConfigProvider mockConfigProvider = new MockConfigProvider();

    Node mock101 = mock(Node.class);
    Node mock102 = mock(Node.class);
    configureMock(mock101, "mock101", "10.143.190.101", 8091);
    configureMock(mock102, "mock102", "10.143.190.102", 8091);

    final Map<NodeIdentifier, Node> mocks = mapOf(
      mock101.identifier(), mock101,
      mock102.identifier(), mock102
    );
    try (Core core = new Core(ENV, AUTHENTICATOR, CONNECTION_STRING) {
      @Override
      public ConfigurationProvider createConfigurationProvider() {
        return mockConfigProvider.configProvider;
      }

      @Override
      protected Node createNode(final NodeIdentifier target) {
        logger.info("createNode {}", target);
        return mocks.get(target);
      }
    }) {
      logger.info("Validating");
      verify(mock101, timeout(TIMEOUT).times(0)).addService(any(), anyInt(), any());
      verify(mock102, timeout(TIMEOUT).times(0)).addService(any(), anyInt(), any());

      ClusterTopologyWithBucket twoNodesConfig = readTopology("two_nodes_config_more_services.json");
      mockConfigProvider.accept(twoNodesConfig);

      logger.info("Validating");
      verify(mock101, timeout(TIMEOUT).times(1))
        .addService(ServiceType.VIEWS, 8092, Optional.empty());
      verify(mock101, timeout(TIMEOUT).times(1))
        .addService(ServiceType.MANAGER, 8091, Optional.empty());
      verify(mock101, timeout(TIMEOUT).times(1))
        .addService(ServiceType.QUERY, 8093, Optional.empty());
      verify(mock101, timeout(TIMEOUT).times(1))
        .addService(ServiceType.KV, 11210, Optional.of(twoNodesConfig.bucket().name()));

      verify(mock102, timeout(TIMEOUT).times(1))
        .addService(ServiceType.VIEWS, 8092, Optional.empty());
      verify(mock102, timeout(TIMEOUT).times(1))
        .addService(ServiceType.MANAGER, 8091, Optional.empty());
      verify(mock102, timeout(TIMEOUT).times(1))
        .addService(ServiceType.QUERY, 8093, Optional.empty());
      verify(mock102, timeout(TIMEOUT).times(1))
        .addService(ServiceType.KV, 11210, Optional.of(twoNodesConfig.bucket().name()));
      verify(mock102, timeout(TIMEOUT).times(1))
        .addService(ServiceType.SEARCH, 8094, Optional.empty());

      ClusterTopologyWithBucket twoNodesLessServices = readTopology("two_nodes_config.json");
      mockConfigProvider.accept(twoNodesLessServices);

      logger.info("Validating");
      verify(mock102, timeout(TIMEOUT).times(1))
        .removeService(ServiceType.SEARCH, Optional.empty());
    }
  }

  @Test
  void removesNodeIfNotPresentInConfigAnymore() throws Exception {
    MockConfigProvider mockConfigProvider = new MockConfigProvider();

    Node mock101 = mock(Node.class);
    Node mock102 = mock(Node.class);
    configureMock(mock101, "mock101", "10.143.190.101", 8091);
    configureMock(mock102, "mock102", "10.143.190.102", 8091);

    final Map<NodeIdentifier, Node> mocks = mapOf(
      mock101.identifier(), mock101,
      mock102.identifier(), mock102
    );
    try (Core core = new Core(ENV, AUTHENTICATOR, CONNECTION_STRING) {
      @Override
      public ConfigurationProvider createConfigurationProvider() {
        return mockConfigProvider.configProvider;
      }

      @Override
      protected Node createNode(final NodeIdentifier target) {
        return mocks.get(target);
      }
    }) {
      logger.info("Validating");
      verify(mock101, timeout(TIMEOUT).times(0)).addService(any(), anyInt(), any());
      verify(mock102, timeout(TIMEOUT).times(0)).addService(any(), anyInt(), any());

      ClusterTopologyWithBucket twoNodesConfig = readTopology("two_nodes_config_more_services.json");
      mockConfigProvider.accept(twoNodesConfig);

      logger.info("Validating");
      verify(mock101, timeout(TIMEOUT).times(1))
        .addService(ServiceType.VIEWS, 8092, Optional.empty());
      verify(mock101, timeout(TIMEOUT).times(1))
        .addService(ServiceType.MANAGER, 8091, Optional.empty());
      verify(mock101, timeout(TIMEOUT).times(1))
        .addService(ServiceType.QUERY, 8093, Optional.empty());
      verify(mock101, timeout(TIMEOUT).times(1))
        .addService(ServiceType.KV, 11210, Optional.of(twoNodesConfig.bucket().name()));

      verify(mock102, timeout(TIMEOUT).times(1))
        .addService(ServiceType.VIEWS, 8092, Optional.empty());
      verify(mock102, timeout(TIMEOUT).times(1))
        .addService(ServiceType.MANAGER, 8091, Optional.empty());
      verify(mock102, timeout(TIMEOUT).times(1))
        .addService(ServiceType.QUERY, 8093, Optional.empty());
      verify(mock102, timeout(TIMEOUT).times(1))
        .addService(ServiceType.KV, 11210, Optional.of(twoNodesConfig.bucket().name()));
      verify(mock102, timeout(TIMEOUT).times(1))
        .addService(ServiceType.SEARCH, 8094, Optional.empty());

      ClusterTopologyWithBucket twoNodesLessServices = readTopology("one_node_config.json");
      mockConfigProvider.accept(twoNodesLessServices);

      logger.info("Validating");

      verify(mock102, timeout(TIMEOUT).times(1)).disconnect();
    }
  }

  /**
   * With cluster_run it is possible to run more than one node on the same hostname. So we need to make sure that
   * the node is identified by a tuple of hostname and manager port, and this should work.
   */
  @Test
  void addsSecondNodeIfBothSameHostname() throws Exception {
    MockConfigProvider mockConfigProvider = new MockConfigProvider();

    Node mock101 = mock(Node.class);
    Node mock102 = mock(Node.class);
    configureMock(mock101, "mock101", "192.168.1.194", 9000);
    configureMock(mock102, "mock102", "192.168.1.194", 9001);

    final Map<NodeIdentifier, Node> mocks = mapOf(
      mock101.identifier(), mock101,
      mock102.identifier(), mock102
    );
    try (Core core = new Core(ENV, AUTHENTICATOR, CONNECTION_STRING) {
      @Override
      public ConfigurationProvider createConfigurationProvider() {
        return mockConfigProvider.configProvider;
      }

      @Override
      protected Node createNode(final NodeIdentifier target) {
        return mocks.get(target);
      }
    }) {
      logger.info("Validating");
      verify(mock101, timeout(TIMEOUT).times(0)).addService(any(), anyInt(), any());
      verify(mock102, timeout(TIMEOUT).times(0)).addService(any(), anyInt(), any());

      ClusterTopologyWithBucket oneNodeConfig = readTopology("config/cluster_run_two_nodes_same_host.json");
      mockConfigProvider.accept(oneNodeConfig);

      logger.info("Validating");
      verify(mock101, timeout(TIMEOUT).times(1))
        .addService(ServiceType.VIEWS, 9500, Optional.empty());
      verify(mock101, timeout(TIMEOUT).times(1))
        .addService(ServiceType.MANAGER, 9000, Optional.empty());
      verify(mock101, timeout(TIMEOUT).times(1))
        .addService(ServiceType.KV, 12000, Optional.of(oneNodeConfig.bucket().name()));

      verify(mock102, timeout(TIMEOUT).times(1))
        .addService(ServiceType.VIEWS, 9501, Optional.empty());
      verify(mock102, timeout(TIMEOUT).times(1))
        .addService(ServiceType.MANAGER, 9001, Optional.empty());
      verify(mock102, timeout(TIMEOUT).times(1))
        .addService(ServiceType.KV, 12002, Optional.of(oneNodeConfig.bucket().name()));
    }
  }

  /**
   * If the disconnect timeout expires, the configuration provider must still be shut down.
   * Otherwise, its config loaders keep retrying forever.
   */
  @Test
  void shutdownContinuesAfterTimeout() {
    CountDownLatch finishCleanup = new CountDownLatch(1);
    ConfigurationProvider configProvider = mockConfigProvider();
    int initialInstances = CoreLimiter.numInstances();

    Core core = coreWithCleanup(ENV, configProvider, timeout -> await(finishCleanup));

    try {
      // Twice, because the second call must wait too, instead of claiming the shutdown is done.
      for (int i = 0; i < 2; i++) {
        Throwable t = assertThrows(Exception.class, () -> core.shutdown(Duration.ofMillis(100)).block()).getCause();
        assertInstanceOf(TimeoutException.class, t);
        assertTrue(t.getMessage().contains("did not disconnect within PT0.1S"), t.getMessage());
      }
    } finally {
      finishCleanup.countDown();
    }

    core.shutdown(ONE_MINUTE).block();
    verify(configProvider, times(1)).shutdown();
    assertEquals(initialInstances, CoreLimiter.numInstances());
  }

  @Test
  void shutdownContinuesAfterFailedStep() {
    ConfigurationProvider configProvider = mockConfigProvider();
    RuntimeException failure = new RuntimeException("oops");
    Core core = coreWithCleanup(ENV, configProvider, timeout -> {
      throw failure;
    });

    RuntimeException t = assertThrows(RuntimeException.class, () -> core.shutdown(ONE_MINUTE).block());
    assertEquals(failure.getMessage(), t.getMessage());
    assertTrue(configProvider.configs().then(Mono.just(true)).block(ONE_MINUTE), "config provider still running");
  }

  @Test
  void transactionsCleanupLeavesTimeForOtherShutdownSteps() {
    AtomicReference<Duration> cleanupTimeout = new AtomicReference<>();
    Core core = coreWithCleanup(ENV, mockConfigProvider(), cleanupTimeout::set);

    core.shutdown(ONE_MINUTE).block();
    assertEquals(ENV.timeoutConfig().disconnectTimeout().dividedBy(2), cleanupTimeout.get());
  }

  /**
   * Otherwise, the core can't use the environment's scheduler to disconnect the nodes.
   */
  @Test
  void ownedEnvironmentWaitsForCoreEvenAfterTimeout() {
    CountDownLatch finishCleanup = new CountDownLatch(1);
    CoreEnvironment env = spy(CoreEnvironment.create());
    Core core = coreWithCleanup(owned(env), mockConfigProvider(), timeout -> await(finishCleanup), ONE_MINUTE);

    try {
      // Twice, because shutting down again must not shut down the environment early either.
      for (int i = 0; i < 2; i++) {
        Throwable t = assertThrows(Exception.class, () -> core.shutdown(Duration.ofMillis(100)).block()).getCause();
        assertInstanceOf(TimeoutException.class, t);
        assertTrue(t.getMessage().contains("Still waiting for the transactions cleanup"), t.getMessage());
      }
      verify(env, never()).shutdownReactive(any());
    } finally {
      finishCleanup.countDown();
    }

    core.shutdown(ONE_MINUTE).block();
    core.shutdown(ONE_MINUTE).block();
    verify(env, times(1)).shutdownReactive(any());
    assertTrue(env.scheduler().isDisposed());
  }

  @Test
  void ownedEnvironmentShutsDownEvenIfCoreIsStuck() {
    CountDownLatch finishCleanup = new CountDownLatch(1);
    CoreEnvironment env = CoreEnvironment.create();
    Core core = coreWithCleanup(owned(env), mockConfigProvider(), timeout -> await(finishCleanup), Duration.ofMillis(100));

    try {
      Throwable t = assertThrows(Exception.class, () -> core.shutdown(ONE_MINUTE).block()).getCause();
      assertInstanceOf(TimeoutException.class, t);
      assertTrue(env.scheduler().isDisposed());
    } finally {
      finishCleanup.countDown();
    }
  }

  /**
   * The result is cached, so the environment's timeout must not be part of it.
   */
  @Test
  void onlyCallerTimeoutAppliesToOwnedEnvironment() {
    CoreEnvironment env = CoreEnvironment.builder()
      .timeoutConfig(TimeoutConfig.disconnectTimeout(Duration.ofMillis(100)))
      .build();
    Core core = coreWithCleanup(owned(env), mockConfigProvider(), timeout -> {
    }, ONE_MINUTE);

    CountDownLatch unblock = new CountDownLatch(1);
    env.ioEnvironment().queryEventLoopGroup().get().execute(() -> await(unblock));

    try {
      // Longer than the environment's disconnect timeout
      Throwable t = assertThrows(Exception.class, () -> core.shutdown(Duration.ofSeconds(1)).block()).getCause();
      assertInstanceOf(TimeoutException.class, t);
      assertTrue(t.getMessage().contains("did not disconnect within PT1S. Still waiting for the environment"), t.getMessage());
    } finally {
      unblock.countDown();
    }

    core.shutdown(ONE_MINUTE).block();
    assertTrue(env.scheduler().isDisposed());
  }

  @Test
  void closeShutsDownOwnedEnvironment() {
    CoreEnvironment env = CoreEnvironment.create();
    Core.create(owned(env), AUTHENTICATOR, CONNECTION_STRING).close();
    assertTrue(env.scheduler().isDisposed());
  }

  @Test
  void closeDoesNotShutDownExternalEnvironment() {
    Core.create(ENV, AUTHENTICATOR, CONNECTION_STRING).close();
    assertFalse(ENV.scheduler().isDisposed());
  }

  /**
   * Happens if the user shuts down an external environment after the disconnect times out.
   */
  @Test
  void shutdownCompletesEvenIfEnvironmentShutsDownFirst() {
    CountDownLatch finishCleanup = new CountDownLatch(1);
    CoreEnvironment env = CoreEnvironment.create();
    ConfigurationProvider configProvider = mockConfigProvider();
    int initialInstances = CoreLimiter.numInstances();
    Core core = coreWithCleanup(env, configProvider, timeout -> await(finishCleanup));

    try {
      assertThrows(Exception.class, () -> core.shutdown(Duration.ofMillis(100)).block());
      env.shutdown(ONE_MINUTE);
    } finally {
      finishCleanup.countDown();
    }

    try {
      core.shutdown(Duration.ofSeconds(10)).block();
    } finally {
      verify(configProvider, times(1)).shutdown();
      assertEquals(initialInstances, CoreLimiter.numInstances());
    }
  }

  private static final Duration ONE_MINUTE = Duration.ofMinutes(1);

  private static ConfigurationProvider mockConfigProvider() {
    Sinks.Many<ClusterConfig> configs = Sinks.many().replay().all();
    ConfigurationProvider configProvider = mock(ConfigurationProvider.class);
    when(configProvider.configs()).thenReturn(configs.asFlux());
    when(configProvider.config()).thenReturn(new ClusterConfig());
    // Lazy, like the real provider: does nothing unless the returned Mono is subscribed.
    when(configProvider.shutdown()).thenReturn(Mono.fromRunnable(configs::tryEmitComplete));
    return configProvider;
  }

  private static Core coreWithCleanup(
    CoreEnvironment env,
    ConfigurationProvider configProvider,
    Consumer<Duration> onCleanupShutdown
  ) {
    return coreWithCleanup(external(env), configProvider, onCleanupShutdown, ONE_MINUTE);
  }

  private static Core coreWithCleanup(
    OwnedOrExternal<CoreEnvironment> env,
    ConfigurationProvider configProvider,
    Consumer<Duration> onCleanupShutdown,
    Duration maxWaitForCoreShutdown
  ) {
    return new Core(env, AUTHENTICATOR, CONNECTION_STRING) {
      @Override
      ConfigurationProvider createConfigurationProvider() {
        return configProvider;
      }

      @Override
      CoreTransactionsCleanup createTransactionsCleanup() {
        return new CoreTransactionsCleanup(this, env.get().transactionsConfig()) {
          @Override
          public void shutdown(Duration timeout) {
            super.shutdown(timeout);
            onCleanupShutdown.accept(timeout);
          }
        };
      }

      @Override
      Duration maxWaitForCoreShutdown() {
        return maxWaitForCoreShutdown;
      }
    };
  }

  private static void await(CountDownLatch latch) {
    try {
      latch.await();
    } catch (InterruptedException e) {
      throw new RuntimeException(e);
    }
  }

  @Test
  void ignoresFailedGlobalConfigInitAttempt() throws Exception {
    final ConfigurationProvider configProvider = mock(ConfigurationProvider.class);
    when(configProvider.configs()).thenReturn(Flux.empty());
    ClusterConfig clusterConfig = new ClusterConfig();
    when(configProvider.config()).thenReturn(clusterConfig);
    when(configProvider.shutdown()).thenReturn(Mono.empty());
    when(configProvider.closeBucket(eq("travel-sample"), anyBoolean())).thenReturn(Mono.empty());

    try (Core core = new Core(ENV, AUTHENTICATOR, CONNECTION_STRING) {
      @Override
      public ConfigurationProvider createConfigurationProvider() {
        return configProvider;
      }
    }) {

      when(configProvider.loadAndRefreshGlobalConfig()).thenReturn(Mono.error(new GlobalConfigNotFoundException()));
      core.initGlobalConfig();

      when(configProvider.loadAndRefreshGlobalConfig()).thenReturn(Mono.error(new UnsupportedConfigMechanismException()));
      core.initGlobalConfig();

      int numRaised = 0;
      for (Event event : EVENT_BUS.publishedEvents()) {
        if (event instanceof InitGlobalConfigFailedEvent) {
          numRaised++;
        }
      }
      assertEquals(2, numRaised);
    }
  }


  @Test
  void concurrentEnsureServiceAtCreatesOnlyOneNode() throws Exception {
    MockConfigProvider mockConfigProvider = new MockConfigProvider();
    AtomicInteger nodesCreated = new AtomicInteger();

    try (Core core = new Core(ENV, AUTHENTICATOR, CONNECTION_STRING) {
      @Override
      public ConfigurationProvider createConfigurationProvider() {
        return mockConfigProvider.configProvider;
      }

      @Override
      protected Node createNode(final NodeIdentifier target) {
        nodesCreated.incrementAndGet();
        try {
          // Widen the window between "node not found" and "node added".
          Thread.sleep(50);
        } catch (InterruptedException e) {
          throw new RuntimeException(e);
        }
        Node node = mock(Node.class);
        configureMock(node, "mock", target.canonical().host(), target.canonical().port());
        return node;
      }
    }) {
      NodeIdentifier id = nodeId("10.143.190.101", 8091);

      Flux.range(0, 8)
        .flatMap(i -> core.ensureServiceAt(id, ServiceType.KV, 11210, Optional.of("bucket-" + i))
          .subscribeOn(Schedulers.parallel()))
        .then()
        .block(Duration.ofSeconds(10));

      assertEquals(1, nodesCreated.get());
      assertEquals(1, core.nodes().size());
      verify(core.nodes().get(0), times(8)).addService(eq(ServiceType.KV), eq(11210), any());
    }
  }

}

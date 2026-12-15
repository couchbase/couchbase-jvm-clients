/*
 * Copyright (c) 2022 Couchbase, Inc.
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

package com.couchbase.client.core.kv;

import com.couchbase.client.core.api.shared.CoreMutationState;
import com.couchbase.client.core.cnc.RequestSpan;
import com.couchbase.client.core.cnc.TracingIdentifiers;
import com.couchbase.client.core.endpoint.http.CoreCommonOptions;
import com.couchbase.client.core.env.CoreEnvironment;
import com.couchbase.client.core.error.FeatureNotAvailableException;
import com.couchbase.client.core.error.InternalServerFailureException;
import com.couchbase.client.core.error.InvalidArgumentException;
import com.couchbase.client.core.msg.ResponseStatus;
import com.couchbase.client.core.msg.kv.RangeScanCreateRequest;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.reactivestreams.Subscription;
import reactor.core.publisher.Flux;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.atomic.AtomicReference;

import static com.couchbase.client.core.util.CbCollections.listOf;
import static com.couchbase.client.core.util.CbCollections.mapOf;
import static com.couchbase.client.core.util.CbStrings.MAX_CODE_POINT_AS_STRING;
import static com.couchbase.client.core.util.CbStrings.MIN_CODE_POINT_AS_STRING;
import static com.couchbase.client.test.Util.waitUntilCondition;
import static java.util.Collections.emptyMap;
import static java.nio.charset.StandardCharsets.UTF_8;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static java.util.stream.Collectors.toList;
import static java.util.stream.Collectors.toSet;

/**
 * Unit tests for the range scan orchestrator to simulate errors and correct behavior from downstream components.
 */
class RangeScanOrchestratorTest {

  private static final CoreEnvironment ENVIRONMENT = CoreEnvironment.create();

  @AfterAll
  static void afterAll() {
    ENVIRONMENT.shutdown();
  }

  /**
   * Service, operation, and keyspace attributes of the range_scan span, named as in the default semantic convention.
   */
  private static final Map<String, Object> EXPECTED_SCAN_SPAN_KEYSPACE_ATTRIBUTES = mapOf(
    "db.couchbase.service", "kv",
    "db.operation", "range_scan",
    "db.name", "test-bucket",
    "db.couchbase.scope", "_default",
    "db.couchbase.collection", "_default"
  );

  private static OrchestratorProxy newProxy(Map<Short, List<CoreRangeScanItem>> data) {
    return new OrchestratorProxy(ENVIRONMENT, true, data);
  }

  /**
   * Most basic test which makes sure that items are streamed as-is from the underlying partitions.
   */
  @Test
  void streamsUnsortedRangeScan() {
    OrchestratorProxy orchestrator = newProxy(mapOf(
      (short) 0, randomItemsSorted(5),
      (short) 1, randomItemsSorted(3)
    ));

    List<CoreRangeScanItem> result = orchestrator.runRangeScan(new TestRangeScan(), new TestScanOptions());
    assertEquals(8, result.size());
  }

  /**
   * Most basic test which makes sure that items are streamed as-is from the underlying partitions.
   */
  @Test
  void streamsUnsortedSamplingScan() {
    OrchestratorProxy orchestrator = newProxy(mapOf(
      (short) 0, randomItemsSorted(3),
      (short) 1, randomItemsSorted(4)
    ));

    List<CoreRangeScanItem> result = orchestrator.runSamplingScan(new TestSamplingScan(10), new TestScanOptions());
    assertEquals(7, result.size());
  }

  /**
   * Verify that even if more data is streamed back sampling is cut short at the configured limit.
   */
  @Test
  void samplingStopsAtLimit() {
    OrchestratorProxy orchestrator = newProxy(mapOf(
      (short) 0, randomItemsSorted(12),
      (short) 1, randomItemsSorted(10)
    ));

    List<CoreRangeScanItem> result = orchestrator.runSamplingScan( new TestSamplingScan(10), new TestScanOptions());
    assertEquals(10, result.size());
  }

  @Test
  void scansOnePartitionAtATimeByDefault() {
    OrchestratorProxy orchestrator = new OrchestratorProxy(ENVIRONMENT, true, partitionsWithItems(8, 3), Duration.ofMillis(20));

    List<CoreRangeScanItem> result = orchestrator.runRangeScan(new TestRangeScan(), new TestScanOptions());
    assertEquals(24, result.size());
    assertEquals(1, orchestrator.maxOpenScans());
  }

  @Test
  void scansPartitionsConcurrently() {
    Map<Short, List<CoreRangeScanItem>> data = partitionsWithItems(8, 3);
    OrchestratorProxy orchestrator = new OrchestratorProxy(ENVIRONMENT, true, data, Duration.ofMillis(20));

    TestScanOptions options = new TestScanOptions();
    options.concurrency = 4;
    List<CoreRangeScanItem> result = orchestrator.runRangeScan(new TestRangeScan(), options);

    assertEquals(4, orchestrator.maxOpenScans());
    assertEquals(
      data.values().stream().flatMap(List::stream).map(CoreRangeScanItem::key).collect(toSet()),
      result.stream().map(CoreRangeScanItem::key).collect(toSet())
    );

    // Items from the same partition are still in order.
    for (List<CoreRangeScanItem> partitionItems : data.values()) {
      List<CoreRangeScanItem> partitionItemsInResult = result.stream()
        .filter(partitionItems::contains)
        .collect(toList());
      assertEquals(partitionItems, partitionItemsInResult);
    }
  }

  @Test
  void samplingScanStopsAtLimitWhenConcurrent() {
    OrchestratorProxy orchestrator = new OrchestratorProxy(ENVIRONMENT, true, partitionsWithItems(8, 5), Duration.ofMillis(20));

    TestScanOptions options = new TestScanOptions();
    options.concurrency = 4;
    List<CoreRangeScanItem> result = orchestrator.runSamplingScan(new TestSamplingScan(10), options);
    assertEquals(10, result.size());
  }

  @Test
  void rangeScanSpansFollowRfc() {
    RecordingRequestTracer tracer = new RecordingRequestTracer();
    OrchestratorProxy orchestrator = new OrchestratorProxy(ENVIRONMENT, true, partitionsWithItems(4, 3), Duration.ZERO, tracer);
    RequestSpan userSpan = tracer.requestSpan("user", null);

    TestScanOptions options = new TestScanOptions();
    options.commons = CoreCommonOptions.of(null, null, userSpan);
    orchestrator.runRangeScan(new TestRangeScan(), options);

    assertScanSpanTree(tracer, userSpan, 4);

    Base64.Encoder base64 = Base64.getEncoder();
    Map<String, Object> expected = new HashMap<>(EXPECTED_SCAN_SPAN_KEYSPACE_ATTRIBUTES);
    expected.putAll(mapOf(
      "scan_type", "range",
      "from_term", base64.encodeToString(MIN_CODE_POINT_AS_STRING.getBytes(StandardCharsets.UTF_8)),
      "to_term", base64.encodeToString(MAX_CODE_POINT_AS_STRING.getBytes(StandardCharsets.UTF_8)),
      "without_content", false,
      "num_partitions", 4L
    ));
    assertEquals(expected, onlySpanNamed(tracer, TracingIdentifiers.SPAN_RANGE_SCAN).attributes);

    for (RecordingRequestTracer.RecordedSpan createSpan : tracer.spansNamed(TracingIdentifiers.SPAN_REQUEST_KV_RANGE_SCAN_CREATE)) {
      Map<String, Object> attributes = createSpan.attributes;
      assertEquals("range", attributes.get("scan_type"));
      assertEquals(base64.encodeToString(MIN_CODE_POINT_AS_STRING.getBytes(StandardCharsets.UTF_8)), attributes.get("from_term"));
      assertEquals(base64.encodeToString(MAX_CODE_POINT_AS_STRING.getBytes(StandardCharsets.UTF_8)), attributes.get("to_term"));
      assertEquals(false, attributes.get("from_exclusive"));
      assertEquals(false, attributes.get("to_exclusive"));
      assertEquals(false, attributes.get("without_content"));
    }
  }

  @Test
  void samplingScanSpansFollowRfc() {
    RecordingRequestTracer tracer = new RecordingRequestTracer();
    OrchestratorProxy orchestrator = new OrchestratorProxy(ENVIRONMENT, true, partitionsWithItems(4, 3), Duration.ZERO, tracer);
    RequestSpan userSpan = tracer.requestSpan("user", null);

    TestScanOptions options = new TestScanOptions();
    options.commons = CoreCommonOptions.of(null, null, userSpan);
    TestSamplingScan samplingScan = new TestSamplingScan(100);
    samplingScan.seed = Optional.of(42L);
    orchestrator.runSamplingScan(samplingScan, options);

    assertScanSpanTree(tracer, userSpan, 4);

    Map<String, Object> expected = new HashMap<>(EXPECTED_SCAN_SPAN_KEYSPACE_ATTRIBUTES);
    expected.putAll(mapOf(
      "scan_type", "sampling",
      "limit", 100L,
      "seed", 42L,
      "without_content", false,
      "num_partitions", 4L
    ));
    assertEquals(expected, onlySpanNamed(tracer, TracingIdentifiers.SPAN_RANGE_SCAN).attributes);

    List<RecordingRequestTracer.RecordedSpan> createSpans = tracer.spansNamed(TracingIdentifiers.SPAN_REQUEST_KV_RANGE_SCAN_CREATE);
    for (short partition = 0; partition < 4; partition++) {
      RecordingRequestTracer.RecordedSpan createSpan = createSpans.get(partition);
      assertEquals(
        mapOf(
          "scan_type", "sampling",
          "limit", 100L,
          "seed", RangeScanOrchestrator.seedForPartition(42L, partition),
          "without_content", false
        ),
        withoutCommonKvAttributes(createSpan.attributes)
      );
    }
  }

  /**
   * If partitions shared a seed, the server would select items at the same positions in each,
   * and sometimes select nothing from any of them. The server uses only the low 32 bits of the seed.
   */
  @Test
  void partitionSeedsAreNonNegativeAndDifferInLow32Bits() {
    for (long scanSeed : new long[]{0, 1, 42, 1L << 32, Long.MAX_VALUE}) {
      Set<Integer> low32Bits = new HashSet<>();
      for (short partition = 0; partition < 1024; partition++) {
        long seed = RangeScanOrchestrator.seedForPartition(scanSeed, partition);
        assertTrue(seed >= 0, "seed should not be negative: " + seed);
        low32Bits.add((int) seed);
      }
      assertEquals(1024, low32Bits.size());
    }
  }

  @Test
  void samplingScanCreatesNoSpansForPartitionsItNeverScans() {
    RecordingRequestTracer tracer = new RecordingRequestTracer();
    OrchestratorProxy orchestrator = new OrchestratorProxy(ENVIRONMENT, true, partitionsWithItems(4, 3), Duration.ZERO, tracer);

    // Limit is reached while scanning the first partition.
    orchestrator.runSamplingScan(new TestSamplingScan(2), new TestScanOptions());

    // Reaching the limit cancels the scan, but the spans stay open until the partition's requests finish.
    waitUntilCondition(() -> tracer.spans().stream().allMatch(span -> span.ended));
    assertScanSpanTree(tracer, null, 1);
  }

  /**
   * When a sampling scan reaches its limit, the partition's requests keep running
   * (they're shielded from cancellation). Their spans must still end before their ancestors.
   */
  @Test
  void samplingScanSpansEndAfterTheirDescendantsWhenLimitIsReached() {
    RecordingRequestTracer tracer = new RecordingRequestTracer();
    OrchestratorProxy orchestrator = new OrchestratorProxy(ENVIRONMENT, true, partitionsWithItems(4, 50), Duration.ZERO, tracer);

    // Limit is reached while the first partition's continue request is still streaming.
    orchestrator.runSamplingScan(new TestSamplingScan(2), new TestScanOptions());

    assertSpansEndOnceAfterTheirDescendants(tracer);
  }

  @Test
  void concurrentSamplingScanSpansEndOnceAfterTheirDescendantsWhenLimitIsReached() {
    RecordingRequestTracer tracer = new RecordingRequestTracer();
    // The delay keeps other partitions' create requests in flight when the limit is reached.
    OrchestratorProxy orchestrator = new OrchestratorProxy(ENVIRONMENT, true, partitionsWithItems(8, 50), Duration.ofMillis(10), tracer);

    TestScanOptions options = new TestScanOptions();
    options.concurrency = 4;
    orchestrator.runSamplingScan(new TestSamplingScan(2), options);

    assertSpansEndOnceAfterTheirDescendants(tracer);
  }

  /**
   * The shielded attempt that sends a partition's later requests is subscribed on another thread,
   * after the create request is sent. A cancellation in between must not end the partition span
   * while the create request is in flight.
   */
  @Test
  void spansEndOnceAfterTheirDescendantsWhenCancelledWhileCreating() {
    RecordingRequestTracer tracer = new RecordingRequestTracer();
    OrchestratorProxy orchestrator = new OrchestratorProxy(ENVIRONMENT, true, partitionsWithItems(4, 3), Duration.ZERO, tracer);

    AtomicReference<Subscription> subscription = new AtomicReference<>();
    orchestrator.onCreateRequest(request -> {
      if (request.partition() == 1) {
        subscription.get().cancel();
      }
    });
    orchestrator.rangeScan(new TestRangeScan(), new TestScanOptions())
      .doOnSubscribe(subscription::set)
      .subscribe();

    // Partition 1 was cancelled while creating, so the scan got that far and no further.
    waitUntilCondition(() -> tracer.spansNamed(TracingIdentifiers.SPAN_REQUEST_KV_RANGE_SCAN_CANCEL).size() == 1);
    assertEquals(2, tracer.spansNamed(TracingIdentifiers.SPAN_RANGE_SCAN_PARTITION).size());
    assertSpansEndOnceAfterTheirDescendants(tracer);
  }

  /**
   * A caller that ends its own span as soon as the scan's stream completes
   * must still see the scan's spans end first. Repeated, since the spans used to end
   * on another thread just after the stream completed, and usually won the race.
   */
  @Test
  void scanSpansEndBeforeStreamCompletes() {
    for (int i = 0; i < 50; i++) {
      for (int concurrency : new int[]{1, 4}) {
        RecordingRequestTracer tracer = new RecordingRequestTracer();
        OrchestratorProxy orchestrator = new OrchestratorProxy(ENVIRONMENT, true, partitionsWithItems(4, 3), Duration.ZERO, tracer);
        RequestSpan userSpan = tracer.requestSpan("user", null);

        TestScanOptions options = new TestScanOptions();
        options.commons = CoreCommonOptions.of(null, null, userSpan);
        options.concurrency = concurrency;
        orchestrator.runRangeScan(new TestRangeScan(), options);
        userSpan.end();

        assertSpansEndOnceAfterTheirDescendants(tracer);
      }
    }
  }

  /**
   * Waits for every span to end, then verifies each ended once, after all its descendants.
   */
  private static void assertSpansEndOnceAfterTheirDescendants(RecordingRequestTracer tracer) {
    waitUntilCondition(() -> tracer.spans().stream().allMatch(span -> span.ended));
    for (RecordingRequestTracer.RecordedSpan span : tracer.spans()) {
      assertEquals(1, span.endCount.get(), span + " should end exactly once");
      if (span.parent instanceof RecordingRequestTracer.RecordedSpan) {
        RecordingRequestTracer.RecordedSpan parent = (RecordingRequestTracer.RecordedSpan) span.parent;
        assertTrue(
          span.endOrder < parent.endOrder,
          span + " ended after its parent " + parent
        );
      }
    }
  }

  @Test
  void failedScanMarksScanAndFailedPartitionSpansAsFailed() {
    RecordingRequestTracer tracer = new RecordingRequestTracer();
    OrchestratorProxy orchestrator = new OrchestratorProxy(ENVIRONMENT, true, partitionsWithItems(4, 3), Duration.ZERO, tracer);
    orchestrator.failCreate((short) 2);

    InternalServerFailureException thrown = assertThrows(
      InternalServerFailureException.class,
      () -> orchestrator.runRangeScan(new TestRangeScan(), new TestScanOptions())
    );

    RecordingRequestTracer.RecordedSpan scanSpan = tracer.spansNamed(TracingIdentifiers.SPAN_RANGE_SCAN).get(0);
    assertTrue(scanSpan.ended);
    assertEquals(RequestSpan.StatusCode.ERROR, scanSpan.status);
    assertEquals(listOf(thrown), scanSpan.exceptions);

    // Partitions are scanned one at a time in numeric order, so partition 3 is never scanned.
    List<RecordingRequestTracer.RecordedSpan> partitionSpans = tracer.spansNamed(TracingIdentifiers.SPAN_RANGE_SCAN_PARTITION);
    assertEquals(3, partitionSpans.size());
    for (int i = 0; i < 2; i++) {
      assertEquals(RequestSpan.StatusCode.UNSET, partitionSpans.get(i).status);
      assertTrue(partitionSpans.get(i).exceptions.isEmpty());
    }
    RecordingRequestTracer.RecordedSpan failedPartitionSpan = partitionSpans.get(2);
    assertTrue(failedPartitionSpan.ended);
    assertEquals(RequestSpan.StatusCode.ERROR, failedPartitionSpan.status);
    assertEquals(listOf(thrown), failedPartitionSpan.exceptions);
  }

  /**
   * Verifies the span tree that RFC 73 specifies: the caller's span, then one range_scan span,
   * then one range_scan_partition span per scanned partition, with each partition's request spans under it.
   */
  private static void assertScanSpanTree(
    RecordingRequestTracer tracer,
    @Nullable RequestSpan userSpan,
    int expectedPartitionSpans
  ) {
    List<RecordingRequestTracer.RecordedSpan> scanSpans = tracer.spansNamed(TracingIdentifiers.SPAN_RANGE_SCAN);
    assertEquals(1, scanSpans.size());
    RecordingRequestTracer.RecordedSpan scanSpan = scanSpans.get(0);
    assertSame(userSpan, scanSpan.parent);
    assertTrue(scanSpan.ended, "range_scan span should be ended");
    assertEquals(RequestSpan.StatusCode.UNSET, scanSpan.status);

    List<RecordingRequestTracer.RecordedSpan> partitionSpans = tracer.spansNamed(TracingIdentifiers.SPAN_RANGE_SCAN_PARTITION);
    assertEquals(expectedPartitionSpans, partitionSpans.size());
    for (RecordingRequestTracer.RecordedSpan partitionSpan : partitionSpans) {
      assertSame(scanSpan, partitionSpan.parent);
      assertTrue(partitionSpan.ended, "range_scan_partition span should be ended");
      assertEquals(RequestSpan.StatusCode.UNSET, partitionSpan.status);
    }

    List<RecordingRequestTracer.RecordedSpan> createSpans = tracer.spansNamed(TracingIdentifiers.SPAN_REQUEST_KV_RANGE_SCAN_CREATE);
    List<RecordingRequestTracer.RecordedSpan> continueSpans = tracer.spansNamed(TracingIdentifiers.SPAN_REQUEST_KV_RANGE_SCAN_CONTINUE);
    assertEquals(expectedPartitionSpans, createSpans.size());
    assertFalse(continueSpans.isEmpty());

    List<RecordingRequestTracer.RecordedSpan> requestSpans = new ArrayList<>(createSpans);
    requestSpans.addAll(continueSpans);
    requestSpans.addAll(tracer.spansNamed(TracingIdentifiers.SPAN_REQUEST_KV_RANGE_SCAN_CANCEL));
    for (RecordingRequestTracer.RecordedSpan requestSpan : requestSpans) {
      assertTrue(partitionSpans.contains(requestSpan.parent), requestSpan + " span should be a child of a partition span");
    }

    assertEquals(
      partitionIds(expectedPartitionSpans),
      partitionSpans.stream().map(it -> it.attributes.get("partition_id")).collect(toSet())
    );

    for (RecordingRequestTracer.RecordedSpan continueSpan : continueSpans) {
      Map<String, Object> attributes = continueSpan.attributes;
      assertTrue(((String) attributes.get("range_scan_id")).startsWith("0x"));
      assertEquals(0L, attributes.get("item_limit"));
      assertEquals(0L, attributes.get("byte_limit"));
      assertEquals(ENVIRONMENT.timeoutConfig().kvScanTimeout().toMillis(), attributes.get("time_limit"));
    }

    // Each partition's create span is under that partition's own span.
    assertEquals(
      partitionSpans.stream().map(it -> (RequestSpan) it).collect(toSet()),
      createSpans.stream().map(it -> it.parent).collect(toSet())
    );
  }

  private static RecordingRequestTracer.RecordedSpan onlySpanNamed(
    RecordingRequestTracer tracer,
    String name
  ) {
    List<RecordingRequestTracer.RecordedSpan> spans = tracer.spansNamed(name);
    assertEquals(1, spans.size());
    return spans.get(0);
  }

  /**
   * Returns the given span attributes, minus the ones every KV request span has.
   */
  private static Map<String, Object> withoutCommonKvAttributes(Map<String, Object> attributes) {
    Map<String, Object> result = new HashMap<>(attributes);
    result.keySet().removeIf(key -> key.startsWith("db."));
    return result;
  }

  /**
   * Returns the IDs of the first {@code count} partitions, as recorded in span attributes.
   */
  private static Set<Object> partitionIds(int count) {
    Set<Object> result = new HashSet<>();
    for (long i = 0; i < count; i++) {
      result.add(i);
    }
    return result;
  }

  @Test
  void rejectsConcurrencyLessThanOne() {
    OrchestratorProxy orchestrator = newProxy(partitionsWithItems(2, 1));

    TestScanOptions options = new TestScanOptions();
    options.concurrency = 0;
    assertThrows(InvalidArgumentException.class, () -> orchestrator.runRangeScan(new TestRangeScan(), options));
  }

  @Test
  void interleavesPartitionsByNode() {
    // Like a typical vbucket map: each node owns a contiguous block of partitions.
    int[] nodeIndexes = {0, 0, 0, 1, 1, 1, 2, 2};
    assertEquals(
      listOf((short) 0, (short) 3, (short) 6, (short) 1, (short) 4, (short) 7, (short) 2, (short) 5),
      RangeScanOrchestrator.interleavedByNode(nodeIndexes.length, partition -> nodeIndexes[partition])
    );
  }

  @Test
  void interleavingIncludesPartitionsWithNoActiveNode() {
    int[] nodeIndexes = {1, -1, 1, 0, -1};
    assertEquals(
      listOf((short) 1, (short) 3, (short) 0, (short) 4, (short) 2),
      RangeScanOrchestrator.interleavedByNode(nodeIndexes.length, partition -> nodeIndexes[partition])
    );
  }

  @Test
  void interleavingWithOneNodeKeepsNumericOrder() {
    assertEquals(
      listOf((short) 0, (short) 1, (short) 2, (short) 3),
      RangeScanOrchestrator.interleavedByNode(4, partition -> 0)
    );
  }

  @Test
  void rangeScanRestartedAfterNotMyVbucketResumesAfterLastStreamedKey() {
    OrchestratorProxy orchestrator = newProxy(mapOf(
      (short) 0, itemsWithKeys("a", "b", "c", "d", "e"),
      (short) 1, itemsWithKeys("f", "g")
    ));
    orchestrator.failContinue((short) 0, 2, ResponseStatus.NOT_MY_VBUCKET);

    TestRangeScan rangeScan = new TestRangeScan(
      new CoreScanTerm("a", false), // inclusive
      new CoreScanTerm("z", true) // exclusive
    );
    List<CoreRangeScanItem> result = orchestrator.runRangeScan(rangeScan, new TestScanOptions());

    assertEquals(
      listOf("a", "b", "c", "d", "e", "f", "g"),
      result.stream().map(CoreRangeScanItem::key).collect(toList())
    );

    List<RangeScanCreateRequest> partition0Creates = orchestrator.createRequests().stream()
      .filter(req -> req.partition() == 0)
      .collect(toList());
    assertEquals(2, partition0Creates.size());

    RangeScanCreateRequest original = partition0Creates.get(0);
    assertArrayEquals(bytes("a"), original.startTerm());
    assertFalse(original.startExclusive());

    RangeScanCreateRequest restarted = partition0Creates.get(1);
    assertArrayEquals(bytes("b"), restarted.startTerm());
    assertTrue(restarted.startExclusive());
    assertArrayEquals(bytes("z"), restarted.endTerm());
    assertTrue(restarted.endExclusive());
  }

  /**
   * If the last streamed key is the inclusive "to" term, resuming would send an empty range
   * (exclusive start, inclusive end, same key). The partition is done, so don't restart it.
   */
  @Test
  void rangeScanRestartedAfterStreamingInclusiveEndTermIsNotResumed() {
    OrchestratorProxy orchestrator = newProxy(mapOf(
      (short) 0, itemsWithKeys("a", "b", "c", "d"),
      (short) 1, itemsWithKeys("e")
    ));
    orchestrator.failContinue((short) 0, 3, ResponseStatus.NOT_MY_VBUCKET);

    TestRangeScan rangeScan = new TestRangeScan(
      new CoreScanTerm("a", false), // inclusive
      new CoreScanTerm("c", false) // inclusive
    );
    List<CoreRangeScanItem> result = orchestrator.runRangeScan(rangeScan, new TestScanOptions());

    assertEquals(
      listOf("a", "b", "c"),
      result.stream().map(CoreRangeScanItem::key).collect(toList())
    );
    assertEquals(
      1,
      orchestrator.createRequests().stream().filter(req -> req.partition() == 0).count()
    );
  }

  /**
   * RFC 73: In a sampling scan, these continue failures end the partition's substream
   * without a retry, and without failing the overall scan.
   */
  @ParameterizedTest
  @EnumSource(value = ResponseStatus.class, names = {"NOT_MY_VBUCKET", "NOT_FOUND", "NO_ACCESS", "UNKNOWN_COLLECTION", "CANCELED"})
  void samplingScanDoesNotRetryFailedPartition(ResponseStatus status) {
    OrchestratorProxy orchestrator = newProxy(mapOf(
      (short) 0, itemsWithKeys("a", "b", "c", "d", "e"),
      (short) 1, itemsWithKeys("f", "g")
    ));
    orchestrator.failContinue((short) 0, 2, status);

    List<CoreRangeScanItem> result = orchestrator.runSamplingScan(new TestSamplingScan(100), new TestScanOptions());

    assertEquals(
      listOf("a", "b", "f", "g"),
      result.stream().map(CoreRangeScanItem::key).collect(toList())
    );
    assertEquals(
      listOf((short) 0, (short) 1),
      orchestrator.createRequests().stream().map(RangeScanCreateRequest::partition).collect(toList())
    );
    assertNull(orchestrator.createRequests().get(0).startTerm());
  }

  @Test
  void samplingScanFailsOnFatalContinueStatus() {
    OrchestratorProxy orchestrator = newProxy(mapOf(
      (short) 0, itemsWithKeys("a", "b", "c"),
      (short) 1, itemsWithKeys("d")
    ));
    orchestrator.failContinue((short) 0, 1, ResponseStatus.INVALID_REQUEST);

    assertThrows(InvalidArgumentException.class, () -> orchestrator.runSamplingScan(new TestSamplingScan(100), new TestScanOptions()));
  }

  private static List<CoreRangeScanItem> itemsWithKeys(String... keys) {
    return Arrays.stream(keys)
      .map(key -> CoreRangeScanItem.keyOnly(bytes(key)))
      .collect(toList());
  }

  private static byte[] bytes(String s) {
    return s.getBytes(UTF_8);
  }

  private static Map<Short, List<CoreRangeScanItem>> partitionsWithItems(int numPartitions, int itemsPerPartition) {
    Map<Short, List<CoreRangeScanItem>> result = new HashMap<>();
    for (short i = 0; i < numPartitions; i++) {
      result.put(i, randomItemsSorted(itemsPerPartition));
    }
    return result;
  }

  /**
   * Makes sure the operation fails if the bucket capability is not enabled
   */
  @Test
  void failIfBucketCapabilityNotAvailable() {
    OrchestratorProxy orchestrator = new OrchestratorProxy(ENVIRONMENT, false, emptyMap());
    assertThrows(FeatureNotAvailableException.class, () -> orchestrator.runRangeScan(new TestRangeScan(), new TestScanOptions()));
  }

  /**
   * Simulates items from an individual partition which are sorted by itself but not absolute.
   *
   * @param numItems the number of items to emit.
   * @return a sorted list of random scan items.
   */
  private static List<CoreRangeScanItem> randomItemsSorted(final int numItems) {
    return Flux
      .range(0, numItems)
      .map(i -> randomItem())
      .sort(Comparator.comparing(CoreRangeScanItem::key))
      .collectList()
      .block();
  }

  /**
   * Helper method to generate a random core range scan item.
   *
   * @return a random range scan item.
   */
  private static CoreRangeScanItem randomItem() {
    Random random = new Random();
    return new CoreRangeScanItem(random.nextInt(), Instant.now(), random.nextLong(), random.nextLong(),
      randomString().getBytes(StandardCharsets.UTF_8), randomString().getBytes(StandardCharsets.UTF_8)
    );
  }

  /**
   * Helper method to generate a random string, thanks stack overflow!
   *
   * @return a random string. amazing.
   */
  private static String randomString() {
    int leftLimit = 48; // numeral '0'
    int rightLimit = 122; // letter 'z'
    int targetStringLength = 10;
    Random random = new Random();

    return random.ints(leftLimit, rightLimit + 1)
      .filter(i -> (i <= 57 || i >= 65) && (i <= 90 || i >= 97))
      .limit(targetStringLength)
      .collect(StringBuilder::new, StringBuilder::appendCodePoint, StringBuilder::append)
      .toString();
  }

  class TestRangeScan implements CoreRangeScan {
    private final CoreScanTerm from;
    private final CoreScanTerm to;

    TestRangeScan() {
      this(
        new CoreScanTerm(MIN_CODE_POINT_AS_STRING, false),
        new CoreScanTerm(MAX_CODE_POINT_AS_STRING, false)
      );
    }

    TestRangeScan(
      CoreScanTerm from,
      CoreScanTerm to
    ) {
      this.from = from;
      this.to = to;
    }

    @Override
    public CoreScanTerm from() {
      return from;
    }

    @Override
    public CoreScanTerm to() {
      return to;
    }
  }

  class TestSamplingScan implements CoreSamplingScan {
    int limit;
    Optional<Long> seed = Optional.empty();

    public TestSamplingScan(int limit){
      this.limit = limit;
    }

    @Override
    public long limit() {
      return limit;
    }

    @Override
    public Optional<Long> seed() {
      return seed;
    }
  }

  class TestScanOptions implements CoreScanOptions{
    CoreCommonOptions commons = CoreCommonOptions.DEFAULT;
    int concurrency = 1;

    public TestScanOptions(){
    }

    @Override
    public CoreCommonOptions commonOptions() {
      return commons;
    }

    @Override
    public boolean idsOnly() {
      return false;
    }

    @Override
    public CoreMutationState consistentWith() {
      return null;
    }

    @Override
    public int batchItemLimit() {
      return 0;
    }

    @Override
    public int batchByteLimit() {
      return 0;
    }

    @Override
    public int concurrency() {
      return concurrency;
    }

  }
}

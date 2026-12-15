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

import com.couchbase.client.core.Core;
import com.couchbase.client.core.Reactor;
import com.couchbase.client.core.annotation.Stability;
import com.couchbase.client.core.api.kv.CoreKvParamValidators;
import com.couchbase.client.core.cnc.CbTracing;
import com.couchbase.client.core.cnc.RequestSpan;
import com.couchbase.client.core.cnc.TracingIdentifiers;
import com.couchbase.client.core.cnc.tracing.TracingAttribute;
import com.couchbase.client.core.cnc.tracing.TracingDecorator;
import com.couchbase.client.core.error.AuthenticationFailureException;
import com.couchbase.client.core.error.CollectionNotFoundException;
import com.couchbase.client.core.error.CouchbaseException;
import com.couchbase.client.core.error.FeatureNotAvailableException;
import com.couchbase.client.core.error.InternalServerFailureException;
import com.couchbase.client.core.error.InvalidArgumentException;
import com.couchbase.client.core.error.MutationTokenOutdatedException;
import com.couchbase.client.core.error.RangeScanPartitionFailedException;
import com.couchbase.client.core.error.RequestCanceledException;
import com.couchbase.client.core.error.UnambiguousTimeoutException;
import com.couchbase.client.core.error.context.CancellationErrorContext;
import com.couchbase.client.core.error.context.KeyValueErrorContext;
import com.couchbase.client.core.io.CollectionIdentifier;
import com.couchbase.client.core.msg.CancellationReason;
import com.couchbase.client.core.msg.Request;
import com.couchbase.client.core.msg.ResponseStatus;
import com.couchbase.client.core.msg.kv.RangeScanCancelRequest;
import com.couchbase.client.core.msg.kv.RangeScanContinueRequest;
import com.couchbase.client.core.msg.kv.RangeScanCreateRequest;
import com.couchbase.client.core.topology.BucketCapability;
import com.couchbase.client.core.topology.ClusterTopologyWithBucket;
import com.couchbase.client.core.topology.CouchbaseBucketTopology;
import org.jspecify.annotations.Nullable;
import reactor.core.Exceptions;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.publisher.Sinks;
import reactor.util.retry.Retry;

import java.time.Duration;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.Deque;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.IntUnaryOperator;

import static com.couchbase.client.core.util.BucketConfigUtil.waitForBucketTopology;
import static com.couchbase.client.core.util.Validators.notNull;
import static java.nio.charset.StandardCharsets.UTF_8;

/**
 * Main entry point from higher level languages to perform KV range scans.
 * <p>
 * This class is meant as a low-level abstraction which is to be consumed from the higher level language bindings
 * and not directly by the user. See the respective documentation for each language binding (java, scala, kotlin)
 * for example usage.
 */
@Stability.Internal
public class RangeScanOrchestrator {
  public static final int RANGE_SCAN_DEFAULT_BATCH_BYTE_LIMIT = 15000;
  public static final int RANGE_SCAN_DEFAULT_BATCH_ITEM_LIMIT = 50;
  public static final int RANGE_SCAN_DEFAULT_CONCURRENCY = 1;

  private final Core core;
  private final CollectionIdentifier collectionIdentifier;

  /**
   * Creates a new {@link RangeScanOrchestrator} which can be shared across calls.
   *
   * @param core the core to perform ops against.
   * @param collectionIdentifier the pointer to the right collection to use.
   */
  public RangeScanOrchestrator(final Core core, final CollectionIdentifier collectionIdentifier) {
    this.core = notNull(core, "Core");
    this.collectionIdentifier = notNull(collectionIdentifier, "CollectionIdentifier");
  }

  private Mono<CouchbaseBucketTopology> currentBucketTopology(CoreScanOptions options) {
    Duration scanTimeout = options.commonOptions().timeout().orElse(core.environment().timeoutConfig().kvScanTimeout());
    Duration timeout = min(scanTimeout, core.environment().timeoutConfig().connectTimeout()); // default scan timeout is 75 seconds; don't want to wait that long!

    return waitForBucketTopology(core, collectionIdentifier.bucket(), timeout)
      .map(ClusterTopologyWithBucket::bucket)
      .cast(CouchbaseBucketTopology.class)
      .onErrorMap(ClassCastException.class, t -> new FeatureNotAvailableException("Only Couchbase buckets are supported with KV Range Scan", t))

      .filter(bucket -> bucket.hasCapability(BucketCapability.RANGE_SCAN))
      .switchIfEmpty(Mono.error(FeatureNotAvailableException::rangeScan));
  }

  private static <T extends Comparable<T>> T min(T a, T b) {
    return a.compareTo(b) < 0 ? a : b;
  }
  
  private static <T> Flux<T> completeWithError(Request<?> request, RuntimeException err) {
    request.context().logicallyComplete(err);
    return Flux.error(err);
  }

  public Flux<CoreRangeScanItem> rangeScan(CoreRangeScan rangeScan, CoreScanOptions options) {
    return Flux.defer(() -> {
      CoreKvParamValidators.validateScanParams(rangeScan, options);

      RequestSpan scanSpan = newScanSpan(options);
      if (!CbTracing.isInternalSpan(scanSpan)) {
        TracingDecorator tip = tracingDecorator();
        tip.provideLowCardinalityAttr(TracingAttribute.RANGE_SCAN_TYPE, scanSpan, "range");
        tip.provideAttr(TracingAttribute.RANGE_SCAN_FROM_TERM, scanSpan, base64Utf8(rangeScan.from().id()));
        tip.provideAttr(TracingAttribute.RANGE_SCAN_TO_TERM, scanSpan, base64Utf8(rangeScan.to().id()));
      }
      SharedSpan scan = new SharedSpan(scanSpan, null);
      return currentBucketTopology(options)
        .flatMapMany(topology -> streamForPartitions(
          topology,
          options,
          scan,
          false,
          (partition, start, partitionSpan) -> {
            // RFC 73: A scan resumed after the last streamed key excludes that key,
            // even if the user's "from" term is inclusive.
            boolean resuming = start != null;
            if (resuming && !rangeScan.to().exclusive() && Arrays.equals(start, rangeScan.to().id().getBytes(UTF_8))) {
              // The last streamed key was the inclusive "to" term, so the partition has nothing left to scan.
              // Resuming would send a range whose exclusive start comes after its end.
              return null;
            }
            return RangeScanCreateRequest.forRangeScan(
              resuming ? start : rangeScan.from().id().getBytes(UTF_8),
              resuming || rangeScan.from().exclusive(),
              rangeScan,
              options,
              partition,
              core.context(),
              collectionIdentifier,
              options.consistencyMap(),
              partitionSpan
            );
          }))
        .doOnError(scan::recordError)
        .transform(scan::releaseWhenDone);
    });
  }

  public Flux<CoreRangeScanItem> samplingScan(CoreSamplingScan samplingScan, CoreScanOptions options) {
    return Flux.defer(() -> {
      CoreKvParamValidators.validateScanParams(samplingScan, options);

      // Pick the scan's seed once, so the span can record it. Each partition's seed is derived from it.
      long seed = samplingScan.seed().orElseGet(() -> ThreadLocalRandom.current().nextLong()) & Long.MAX_VALUE;

      RequestSpan scanSpan = newScanSpan(options);
      if (!CbTracing.isInternalSpan(scanSpan)) {
        TracingDecorator tip = tracingDecorator();
        tip.provideLowCardinalityAttr(TracingAttribute.RANGE_SCAN_TYPE, scanSpan, "sampling");
        tip.provideAttr(TracingAttribute.RANGE_SCAN_LIMIT, scanSpan, samplingScan.limit());
        tip.provideAttr(TracingAttribute.RANGE_SCAN_SEED, scanSpan, seed);
      }
      SharedSpan scan = new SharedSpan(scanSpan, null);
      return currentBucketTopology(options)
        .flatMapMany(topology -> streamForPartitions(
          topology,
          options,
          scan,
          true,
          (partition, ignored, partitionSpan) -> RangeScanCreateRequest.forSamplingScan(
            samplingScan,
            seedForPartition(seed, partition),
            options,
            partition,
            core.context(),
            collectionIdentifier,
            options.consistencyMap(),
            partitionSpan
          )
        ))
        .take(samplingScan.limit())
        .doOnError(scan::recordError)
        .transform(scan::releaseWhenDone);
    });
  }

  /**
   * Returns the seed to send to the server when sampling the given partition.
   * <p>
   * The server selects each of a partition's items with probability (limit / item count),
   * using a random number generator initialized with the seed. If every partition had the same seed,
   * they would all select items at the same positions. If one partition selected nothing, so would
   * almost all the others, and the scan would return fewer items than the limit.
   * <p>
   * The seeds must differ in their low 32 bits, since the server ignores the rest.
   *
   * @param scanSeed The seed for the whole scan. Must not be negative.
   * @return A non-negative seed, since the server drops the connection if the seed is negative.
   */
  static long seedForPartition(
    long scanSeed,
    short partition
  ) {
    // A partition ID is at most 10 bits, so this puts it in the highest of the 32 bits the server uses.
    // Don't shift further, or the server ignores part of the ID. Without the shift, scans with
    // similar seeds (like 1 and 2) would use the same set of partition seeds, just in a different order.
    return scanSeed ^ ((long) partition << 22);
  }

  /**
   * Creates the span for the whole scan, with the attributes common to range and sampling scans,
   * including the service, operation, and keyspace attributes that KV request spans have.
   * The caller must end it when the scan stream terminates.
   */
  private RequestSpan newScanSpan(CoreScanOptions options) {
    RequestSpan span = core.context().coreResources().requestTracer().requestSpan(
      TracingIdentifiers.SPAN_RANGE_SCAN,
      options.commonOptions().parentSpan().orElse(null)
    );
    if (!CbTracing.isInternalSpan(span)) {
      TracingDecorator tip = tracingDecorator();
      tip.provideLowCardinalityAttr(TracingAttribute.SERVICE, span, TracingIdentifiers.SERVICE_KV);
      tip.provideLowCardinalityAttr(TracingAttribute.OPERATION, span, TracingIdentifiers.SPAN_RANGE_SCAN);
      tip.provideLowCardinalityAttr(TracingAttribute.BUCKET_NAME, span, collectionIdentifier.bucket());
      tip.provideAttr(TracingAttribute.SCOPE_NAME, span, collectionIdentifier.scope().orElse(CollectionIdentifier.DEFAULT_SCOPE));
      tip.provideAttr(TracingAttribute.COLLECTION_NAME, span, collectionIdentifier.collection().orElse(CollectionIdentifier.DEFAULT_COLLECTION));
      tip.provideAttr(TracingAttribute.RANGE_SCAN_WITHOUT_CONTENT, span, options.idsOnly());
    }
    return span;
  }

  private TracingDecorator tracingDecorator() {
    return core.context().coreResources().tracingDecorator();
  }

  /**
   * RFC 73 specifies that the range_scan span's terms are Base64-encoded UTF-8 bytes.
   */
  private static String base64Utf8(String term) {
    return Base64.getEncoder().encodeToString(term.getBytes(UTF_8));
  }

  @FunctionalInterface
  private interface CreateRequestFactory {
    /**
     * @param start The term to resume from after a partition scan restarts, or null to start from the beginning.
     * @param parentSpan The partition's span.
     * @return The create request, or null if the partition has nothing left to scan.
     */
    @Nullable RangeScanCreateRequest create(
      short partition,
      byte @Nullable [] start,
      RequestSpan parentSpan
    );
  }

  private Flux<CoreRangeScanItem> streamForPartitions(
    CouchbaseBucketTopology topology,
    CoreScanOptions options,
    SharedSpan scan,
    boolean sampling,
    CreateRequestFactory createSupplier
  ) {
    final AtomicLong itemsStreamed = new AtomicLong();

    int numPartitions = topology.numberOfPartitions();
    int concurrency = options.concurrency();

    if (!CbTracing.isInternalSpan(scan.span())) {
      tracingDecorator().provideAttr(TracingAttribute.RANGE_SCAN_NUM_PARTITIONS, scan.span(), numPartitions);
    }

    // When scanning partitions concurrently, interleave them by node.
    // Otherwise, since a node's partitions are often numbered consecutively,
    // all the concurrent scans could land on the same node.
    List<Short> partitions = concurrency == 1
      ? inNumericOrder(numPartitions)
      : interleavedByNode(numPartitions, partition -> topology.partitions().get(partition).nodeIndexForActive().orElse(-1));

    List<Flux<CoreRangeScanItem>> partitionStreams = new ArrayList<>(numPartitions);
    for (short partition : partitions) {
      partitionStreams.add(streamForPartitionWithSpan(partition, createSupplier, options, scan, sampling));
    }

    Flux<CoreRangeScanItem> stream = concurrency == 1
      ? Flux.concat(partitionStreams)
      : Flux.merge(Flux.fromIterable(partitionStreams), concurrency);

    return stream
      .doOnNext(item -> itemsStreamed.incrementAndGet())
      .timeout(options.commonOptions().timeout().orElse(core.context().environment().timeoutConfig().kvScanTimeout()), Mono.defer(() -> Mono.error(
        new UnambiguousTimeoutException("RangeScan timed out", new CancellationErrorContext(new RangeScanContext(itemsStreamed.get())))
      )));
  }

  private static List<Short> inNumericOrder(int numPartitions) {
    List<Short> result = new ArrayList<>(numPartitions);
    for (short i = 0; i < numPartitions; i++) {
      result.add(i);
    }
    return result;
  }

  /**
   * Returns all partition IDs, ordered so consecutive partitions are on different nodes
   * (as far as possible). Takes one partition from each node in turn, until no partitions remain.
   * Partitions are in numeric order within each node.
   *
   * @param nodeIndexForPartition Returns the index of the node hosting the given partition's active copy,
   * or -1 if no node is hosting it.
   */
  static List<Short> interleavedByNode(
    int numPartitions,
    IntUnaryOperator nodeIndexForPartition
  ) {
    Map<Integer, Deque<Short>> nodeIndexToPartitions = new TreeMap<>();
    for (short i = 0; i < numPartitions; i++) {
      nodeIndexToPartitions.computeIfAbsent(nodeIndexForPartition.applyAsInt(i), k -> new ArrayDeque<>()).add(i);
    }

    List<Short> result = new ArrayList<>(numPartitions);
    while (result.size() < numPartitions) {
      for (Deque<Short> partitions : nodeIndexToPartitions.values()) {
        Short partition = partitions.poll();
        if (partition != null) {
          result.add(partition);
        }
      }
    }
    return result;
  }

  /**
   * Wraps the partition's stream in a span that lasts until the stream terminates,
   * including any restarts, and until the partition's requests finish.
   * The span is not created until the stream is subscribed,
   * so a sampling scan that reaches its limit early creates no spans for partitions it never scans.
   */
  private Flux<CoreRangeScanItem> streamForPartitionWithSpan(
    short partition,
    CreateRequestFactory createSupplier,
    CoreScanOptions options,
    SharedSpan scan,
    boolean sampling
  ) {
    return Flux.defer(() -> {
      if (!scan.tryRetain()) {
        // The scan already finished (it was cancelled while this partition was being subscribed).
        return Flux.empty();
      }
      RequestSpan partitionSpan = core.context().coreResources().requestTracer()
        .requestSpan(TracingIdentifiers.SPAN_RANGE_SCAN_PARTITION, scan.span());
      if (!CbTracing.isInternalSpan(partitionSpan)) {
        tracingDecorator().provideAttr(TracingAttribute.RANGE_SCAN_PARTITION_ID, partitionSpan, partition);
      }
      SharedSpan partitionShared = new SharedSpan(partitionSpan, scan);
      // After the retries, so a partition that restarts and then succeeds is not marked failed.
      return streamForPartition(partition, createSupplier, options, partitionShared, sampling)
        .doOnError(partitionShared::recordError)
        .transform(partitionShared::releaseWhenDone);
    });
  }

  private Flux<CoreRangeScanItem> streamForPartition(final short partition,
                                                     final CreateRequestFactory createSupplier,
                                                     final CoreScanOptions options,
                                                     final SharedSpan partitionShared,
                                                     final boolean sampling) {
    final RequestSpan partitionSpan = partitionShared.span();
    final AtomicReference<byte[]> lastStreamed = new AtomicReference<>();
    final AtomicBoolean needToCancel = new AtomicBoolean(false);

    return Flux.defer(() -> {
        // Hold the partition span for this attempt before sending the create request (a child of the span).
        // The shielded flux below is subscribed later on another thread, too late to hold it:
        // a cancellation in between would end the partition span while the request is in flight.
        if (!partitionShared.tryRetain()) {
          // The partition stream already finished (it was cancelled before this restart).
          return Flux.empty();
        }
        RangeScanCreateRequest request;
        try {
          request = createSupplier.create(partition, lastStreamed.get(), partitionSpan);
          if (request == null) {
            partitionShared.release();
            return Flux.empty();
          }
          core.send(request);
        } catch (RuntimeException e) {
          partitionShared.release();
          throw e;
        }
        Flux<CoreRangeScanItem> inner = Reactor
          .wrap(request, request.response(), true)
          .doOnError(err -> request.context().logicallyComplete(err))
          .flatMapMany(res -> {
            if (res.status().success()) {
              request.context().logicallyComplete();
              if (needToCancel.get()) {
                return cancel(res.rangeScanId(), partition, options, partitionSpan)
                  .thenMany(Flux.empty());
              }
              return continueScan(partition, res.rangeScanId(), options, needToCancel, partitionSpan, sampling);
            }

            final KeyValueErrorContext errorContext = KeyValueErrorContext.completedRequest(request, res);
            switch (res.status()) {
              case NOT_FOUND:
                request.context().logicallyComplete();
                return Flux.empty();
              case INTERNAL_SERVER_ERROR:
                return completeWithError(request, new InternalServerFailureException(errorContext));
              case VBUUID_NOT_EQUAL:
                return completeWithError(request, new MutationTokenOutdatedException(errorContext));
              default:
                return completeWithError(request, new CouchbaseException(res.toString(), errorContext));
            }
          });
        // The shield keeps the partition's requests running after the caller cancels,
        // so the partition span must outlive them too.
        return Reactor.shieldFromCancellation(partitionShared.releaseWhenDone(inner));
      })
      .doOnNext(item -> lastStreamed.set(item.keyBytes()))
      .retryWhen(Retry.from(companion -> companion.map(rs -> {
        if (rs.failure() instanceof RangeScanPartitionFailedException) {
          if (((RangeScanPartitionFailedException) rs.failure()).status() == ResponseStatus.NOT_MY_VBUCKET) {
            return true;
          }
        }
        throw Exceptions.propagate(rs.failure());
      })))
      .doOnCancel(() -> {
        needToCancel.set(true);
      });
  }

  private Flux<CoreRangeScanItem> continueScan(final short partition,
                                               final CoreRangeScanId id,
                                               final CoreScanOptions options,
                                               final AtomicBoolean needToCancel,
                                               final RequestSpan partitionSpan,
                                               final boolean sampling) {

    final AtomicBoolean complete = new AtomicBoolean(false);

    return Flux
      .defer(() -> {
          RangeScanContinueRequest request = new RangeScanContinueRequest(id,
              Sinks.many().unicast().onBackpressureBuffer(), null, options, partition, core.context(), collectionIdentifier, partitionSpan);
        core.send(request);
        return Reactor
          .wrap(request, request.response(), true)
          .doOnError(err -> request.context().logicallyComplete(err))
          .flatMapMany(res -> {
            if (res.status() == ResponseStatus.SUCCESS || res.status() == ResponseStatus.COMPLETE || res.status() == ResponseStatus.CONTINUE) {
              if (needToCancel.get()) {
                complete.set(true);
                request.context().logicallyComplete();
                return cancel(id, partition, options, partitionSpan)
                  .thenMany(Flux.empty());
              }
              return res.items()
                .doOnComplete(() -> request.context().logicallyComplete())
                .doOnError(err -> request.context().logicallyComplete(err))
                .doOnCancel(() -> request.context().logicallyComplete());
            }

            final KeyValueErrorContext errorContext = KeyValueErrorContext.completedRequest(request, res);
            if (sampling && endsSamplingSubstream(res.status())) {
              // RFC 73: In a sampling scan, these failures are not retried and don't fail the overall scan.
              // Instead, the partition's substream completes as if no more items are available.
              complete.set(true);
              request.context().logicallyComplete(new CouchbaseException("Sampling scan of partition " + partition + " ended early: " + res.status(), errorContext));
              return Flux.empty();
            }
            switch (res.status()) {
              case NOT_FOUND:
                return completeWithError(request, new CouchbaseException("The range scan internal partition UUID could not be found on the server", errorContext));
              case INVALID_REQUEST:
                return completeWithError(request, new InvalidArgumentException("The request failed the server-side input validation check.", null, errorContext));
              case NO_ACCESS:
                return completeWithError(request, new AuthenticationFailureException("The user is no longer authorized to perform this operation", errorContext, null));
              case CANCELED:
                return completeWithError(request, new RequestCanceledException("The range scan was cancelled.", CancellationReason.OTHER, new CancellationErrorContext(errorContext)));
              case NOT_MY_VBUCKET:
                // The NMVB will not bubble up tho the user, it will be caught at a higher level to perform retry logic.
                return completeWithError(request, new RangeScanPartitionFailedException("Received \"Not My VBucket\" for the continue response", res.status()));
              case UNKNOWN_COLLECTION:
                return completeWithError(request, new CollectionNotFoundException(
                  request.collectionIdentifier().collection().orElse(CollectionIdentifier.DEFAULT_COLLECTION),
                  errorContext)
                );
              case SERVER_BUSY:
                return completeWithError(request, new CouchbaseException("The range scan for this partition is already streaming " +
                  "on another connection - this is a SDK bug please report.", errorContext));
              default:
                return completeWithError(request, new CouchbaseException(res.toString(), errorContext));
            }
          });
      })
      .map(item -> {
        if (item instanceof LastCoreRangeScanItem) {
          complete.set(true);
        }
        return item;
      })
      .repeat(() -> !complete.get())
      .filter(item -> !(item instanceof LastCoreRangeScanItem));
  }

  /**
   * Returns true if a range scan continue response with this status should end
   * a sampling scan's partition substream instead of failing (or restarting) it.
   * Per RFC 73, this covers the "retryable with special handling" and
   * "fatal (unless sampling scan)" statuses.
   */
  private static boolean endsSamplingSubstream(ResponseStatus status) {
    switch (status) {
      case NOT_MY_VBUCKET:
      case NOT_FOUND:
      case NO_ACCESS:
      case UNKNOWN_COLLECTION:
      case CANCELED:
        return true;
      default:
        return false;
    }
  }

  /**
   * Cancel the rangescan request.
   */
  private Mono<Void> cancel(
    CoreRangeScanId scanId,
    short partition,
    CoreScanOptions options,
    RequestSpan partitionSpan
  ) {
    return Mono.defer(() -> {
        RangeScanCancelRequest cancelRequest = new RangeScanCancelRequest(
          scanId,
          options,
          partition,
          core.context(),
          collectionIdentifier,
          partitionSpan
        );
        core.send(cancelRequest);
        cancelRequest.response().whenComplete((r, t) -> cancelRequest.context().logicallyComplete(t));
        return Reactor.wrap(cancelRequest, cancelRequest.response(), true);
      })
      .onErrorResume(ignore -> Mono.empty()) // cancellation is best-effort
      .then();
  }

  /**
   * A span with several holders, ended when the last holder releases it.
   * <p>
   * A partition's requests keep running after the caller cancels the scan,
   * because they are shielded from cancellation.
   * Their spans end when they finish, and RFC 73 requires a parent span to outlive its children.
   * So the partition span is held by the partition's stream and by each shielded attempt,
   * and the scan span is held by the scan's stream and by each partition span.
   */
  private static final class SharedSpan {
    private final RequestSpan span;
    private final @Nullable SharedSpan parent;
    private final AtomicInteger holders = new AtomicInteger(1);

    /**
     * Creates a span with one holder, the caller.
     * The caller must already hold the parent (if any); the new span releases it when it ends.
     */
    SharedSpan(
      RequestSpan span,
      @Nullable SharedSpan parent
    ) {
      this.span = span;
      this.parent = parent;
    }

    RequestSpan span() {
      return span;
    }

    /**
     * Adds a holder, unless the span has already ended.
     *
     * @return true if the caller now holds the span and must release it,
     * or false if the span has already ended.
     */
    boolean tryRetain() {
      while (true) {
        int current = holders.get();
        if (current == 0) {
          return false;
        }
        if (holders.compareAndSet(current, current + 1)) {
          return true;
        }
      }
    }

    /**
     * Removes a holder, and ends the span (then releases the parent) if it was the last one.
     * Does nothing if the span has already ended, so the span is never ended twice.
     */
    void release() {
      while (true) {
        int current = holders.get();
        if (current == 0) {
          return;
        }
        if (holders.compareAndSet(current, current - 1)) {
          if (current == 1) {
            span.end();
            if (parent != null) {
              parent.release();
            }
          }
          return;
        }
      }
    }

    /**
     * Returns a flux that releases one of the caller's holds on this span when the given flux
     * completes, fails, or is cancelled. Releases at most once.
     * <p>
     * On completion or failure, the hold is released before the signal goes downstream
     * (unlike {@code doFinally}, which runs after). So when the scan's stream completes,
     * its spans have already ended, and they end before a caller's span that ends as soon as the scan does.
     */
    <T> Flux<T> releaseWhenDone(Flux<T> flux) {
      AtomicBoolean released = new AtomicBoolean();
      Runnable releaseOnce = () -> {
        if (released.compareAndSet(false, true)) {
          release();
        }
      };
      return flux
        .doOnTerminate(releaseOnce)
        .doOnCancel(releaseOnce);
    }

    /**
     * Marks the span as failed, like {@link com.couchbase.client.core.msg.RequestContext#endSpan}
     * does for request spans. Does not end the span.
     */
    void recordError(Throwable err) {
      if (!CbTracing.isInternalSpan(span)) {
        span.recordException(err);
        span.status(RequestSpan.StatusCode.ERROR);
      }
    }
  }
}

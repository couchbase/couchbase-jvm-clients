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

package com.couchbase.client.core.msg.kv;

import com.couchbase.client.core.CoreContext;
import com.couchbase.client.core.cnc.CbTracing;
import com.couchbase.client.core.cnc.RequestSpan;
import com.couchbase.client.core.cnc.TracingIdentifiers;
import com.couchbase.client.core.cnc.tracing.TracingAttribute;
import com.couchbase.client.core.cnc.tracing.TracingDecorator;
import com.couchbase.client.core.deps.io.netty.buffer.ByteBuf;
import com.couchbase.client.core.deps.io.netty.buffer.ByteBufAllocator;
import com.couchbase.client.core.deps.io.netty.buffer.Unpooled;
import com.couchbase.client.core.endpoint.http.CoreCommonOptions;
import com.couchbase.client.core.error.CollectionNotFoundException;
import com.couchbase.client.core.io.CollectionIdentifier;
import com.couchbase.client.core.io.netty.kv.KeyValueChannelContext;
import com.couchbase.client.core.io.netty.kv.MemcacheProtocol;
import com.couchbase.client.core.json.Mapper;
import com.couchbase.client.core.kv.CoreRangeScan;
import com.couchbase.client.core.kv.CoreRangeScanId;
import com.couchbase.client.core.kv.CoreSamplingScan;
import com.couchbase.client.core.kv.CoreScanOptions;
import com.couchbase.client.core.msg.ResponseStatus;
import com.couchbase.client.core.msg.ThresholdLoggingExemptRequest;
import com.couchbase.client.core.retry.RetryStrategy;
import com.couchbase.client.core.util.UnsignedLEB128;
import org.jspecify.annotations.Nullable;

import java.time.Duration;
import java.util.Arrays;
import java.util.Base64;
import java.util.HashMap;
import java.util.Map;
import java.util.Optional;

import static com.couchbase.client.core.io.netty.kv.MemcacheProtocol.Datatype.JSON;
import static com.couchbase.client.core.io.netty.kv.MemcacheProtocol.Opcode.RANGE_SCAN_CREATE;
import static com.couchbase.client.core.io.netty.kv.MemcacheProtocol.decodeStatus;
import static com.couchbase.client.core.io.netty.kv.MemcacheProtocol.noCas;
import static com.couchbase.client.core.io.netty.kv.MemcacheProtocol.noExtras;
import static com.couchbase.client.core.io.netty.kv.MemcacheProtocol.noKey;
import static com.couchbase.client.core.logging.RedactableArgument.redactMeta;
import static com.couchbase.client.core.logging.RedactableArgument.redactUser;
import static com.couchbase.client.core.util.CbCollections.mapOf;
import static java.nio.charset.StandardCharsets.UTF_8;

public class RangeScanCreateRequest extends PredeterminedPartitionRequest<RangeScanCreateResponse>
  implements ThresholdLoggingExemptRequest {

  private final byte[] startTerm;
  private final boolean startExclusive;
  private final byte[] endTerm;
  private final boolean endExclusive;
  private final long limit;
  private final long seed;
  private final boolean keyOnly;

  private final Optional<MutationToken> mutationToken;

  /**
   * @param startTerm the key to start scanning from.
   * @param startExclusive whether the scan excludes the start term.
   * Not always the same as {@code rangeScan.from().exclusive()}, since a scan
   * resumed from the last streamed key always excludes that key.
   */
  public static RangeScanCreateRequest forRangeScan(byte[] startTerm,
                                                    boolean startExclusive,
                                                    CoreRangeScan rangeScan,
                                                    CoreScanOptions options,
                                                    short partition,
                                                    CoreContext ctx,
                                                    CollectionIdentifier collectionIdentifier,
                                                    Map<Short, MutationToken> consistencyMap,
                                                    @Nullable RequestSpan parentSpan) {
    return new RangeScanCreateRequest(
      startTerm,
      startExclusive,
      rangeScan.to().id().getBytes(UTF_8),
      rangeScan.to().exclusive(),
      0,
      0,
      options.idsOnly(),
      options.commonOptions().timeout().orElse(ctx.environment().timeoutConfig().kvScanTimeout()),
      ctx,
      options.commonOptions().retryStrategy().orElse(ctx.environment().retryStrategy()),
      collectionIdentifier,
      ctx.coreResources().requestTracer().requestSpan(TracingIdentifiers.SPAN_REQUEST_KV_RANGE_SCAN_CREATE, parentSpan),
      partition,
      Optional.ofNullable(consistencyMap.get(partition)));
  }

  /**
   * @param seed The seed for the whole scan. Must not be negative; the server drops the connection if it is.
   */
  public static RangeScanCreateRequest forSamplingScan(CoreSamplingScan samplingScan,
                                                       long seed,
                                                       CoreScanOptions options,
                                                       short partition,
                                                       CoreContext ctx,
                                                       CollectionIdentifier collectionIdentifier,
                                                       Map<Short, MutationToken> consistencyMap,
                                                       @Nullable RequestSpan parentSpan) {
    return new RangeScanCreateRequest(
      null,
      false,
      null,
      false,
      samplingScan.limit(),
      seed,
      options.idsOnly(),
      options.commonOptions().timeout().orElse(ctx.environment().timeoutConfig().kvScanTimeout()),
      ctx,
      options.commonOptions().retryStrategy().orElse(ctx.environment().retryStrategy()),
      collectionIdentifier,
      ctx.coreResources().requestTracer().requestSpan(TracingIdentifiers.SPAN_REQUEST_KV_RANGE_SCAN_CREATE, parentSpan),
      partition,
      Optional.ofNullable(consistencyMap.get(partition)));
  }

  private RangeScanCreateRequest(byte[] startTerm, boolean startExclusive, byte[] endTerm,
                                 boolean endExclusive, long limit, long seed, boolean keyOnly,
                                 Duration timeout, CoreContext ctx, RetryStrategy retryStrategy,
                                 CollectionIdentifier collectionIdentifier, RequestSpan span, short partition,
                                 Optional<MutationToken> mutationToken) {
    super(partition, timeout, ctx, retryStrategy, null, collectionIdentifier, span);
    this.startTerm = startTerm;
    this.startExclusive = startExclusive;
    this.endTerm = endTerm;
    this.endExclusive = endExclusive;
    this.limit = limit;
    this.keyOnly = keyOnly;
    this.mutationToken = mutationToken;
    this.seed = seed;

    if (span != null && !CbTracing.isInternalSpan(span)) {
      TracingDecorator tip = ctx.coreResources().tracingDecorator();
      tip.provideAttr(TracingAttribute.RANGE_SCAN_WITHOUT_CONTENT, span, keyOnly);
      if (isRangeScanFlavour()) {
        tip.provideLowCardinalityAttr(TracingAttribute.RANGE_SCAN_TYPE, span, "range");
        // RFC 73 lists this span's terms as plain strings, but the range_scan span's as Base64.
        // Base64 here too, for consistency (as the C++ SDK does), and because the default terms
        // are U+0000 and U+10FFFF, which don't belong in an attribute value.
        tip.provideAttr(TracingAttribute.RANGE_SCAN_FROM_TERM, span, Base64.getEncoder().encodeToString(startTerm));
        tip.provideAttr(TracingAttribute.RANGE_SCAN_TO_TERM, span, Base64.getEncoder().encodeToString(endTerm));
        tip.provideAttr(TracingAttribute.RANGE_SCAN_FROM_EXCLUSIVE, span, startExclusive);
        tip.provideAttr(TracingAttribute.RANGE_SCAN_TO_EXCLUSIVE, span, endExclusive);
      } else {
        tip.provideLowCardinalityAttr(TracingAttribute.RANGE_SCAN_TYPE, span, "sampling");
        tip.provideAttr(TracingAttribute.RANGE_SCAN_LIMIT, span, limit);
        tip.provideAttr(TracingAttribute.RANGE_SCAN_SEED, span, seed);
      }
    }
  }

  /**
   * Returns the start term, or null if this is a sampling scan.
   */
  public byte[] startTerm() {
    return startTerm;
  }

  public boolean startExclusive() {
    return startExclusive;
  }

  /**
   * Returns the end term, or null if this is a sampling scan.
   */
  public byte[] endTerm() {
    return endTerm;
  }

  public boolean endExclusive() {
    return endExclusive;
  }

  private boolean isRangeScanFlavour() {
    return startTerm != null && endTerm != null;
  }

  @Override
  public ByteBuf encode(final ByteBufAllocator alloc, final int opaque, final KeyValueChannelContext ctx) {
    byte[] encodedCollectionId = ctx.collectionMap().get(collectionIdentifier());
    if (encodedCollectionId == null) {
      throw CollectionNotFoundException.forCollection(collectionIdentifier().collection().orElse(""));
    }

    long collectionId = UnsignedLEB128.decode(encodedCollectionId);
    Map<String, Object> payload = new HashMap<>();
    if (collectionId != 0) {
      payload.put("collection", Long.toHexString(collectionId));
    }
    if (keyOnly) {
      payload.put("key_only", true);
    }

    mutationToken.ifPresent(token -> payload.put("snapshot_requirements", mapOf(
      "vb_uuid", Long.toString(token.partitionUUID()),
      "seqno", token.sequenceNumber(),
      "timeout_ms", Math.toIntExact(timeout().toMillis())
    )));

    if (isRangeScanFlavour()) {
      payload.put("range", mapOf(
        startExclusive ? "excl_start" : "start", Base64.getEncoder().encodeToString(startTerm),
        endExclusive ? "excl_end" : "end", Base64.getEncoder().encodeToString(endTerm)
      ));
    } else {
      payload.put("sampling", mapOf(
        "samples", limit,
        "seed", seed
      ));
    }

    ByteBuf body = Unpooled.wrappedBuffer(Mapper.encodeAsBytes(payload));
    try {
      return MemcacheProtocol.request(alloc, RANGE_SCAN_CREATE, JSON.datatype(), partition(), opaque,
        noCas(), noExtras(), noKey(), body);
    } finally {
      body.release();
    }
  }

  @Override
  public RangeScanCreateResponse decode(final ByteBuf response, final KeyValueChannelContext ctx) {
    ResponseStatus status = decodeStatus(response);
    ByteBuf body = MemcacheProtocol.body(response).orElse(Unpooled.EMPTY_BUFFER);
    CoreRangeScanId scanId = status.success() ? new CoreRangeScanId(body) : null;
    return new RangeScanCreateResponse(status, scanId);
  }

  @Override
  public boolean idempotent() {
    return true;
  }

  @Override
  public String toString() {
    return "RangeScanCreateRequest{" +
      "startTerm=" + redactUser(Arrays.toString(startTerm)) +
      ", startExclusive=" + startExclusive +
      ", endTerm=" + redactUser(Arrays.toString(endTerm)) +
      ", endExclusive=" + endExclusive +
      ", limit=" + limit +
      ", seed=" + seed +
      ", keyOnly=" + keyOnly +
      ", mutationToken=" + redactMeta(mutationToken) +
      '}';
  }
}

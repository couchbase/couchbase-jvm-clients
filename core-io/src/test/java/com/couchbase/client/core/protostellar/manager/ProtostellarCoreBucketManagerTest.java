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

package com.couchbase.client.core.protostellar.manager;

import com.couchbase.client.core.CoreProtostellar;
import com.couchbase.client.core.deps.io.netty.handler.ssl.util.InsecureTrustManagerFactory;
import com.couchbase.client.core.endpoint.http.CoreCommonOptions;
import com.couchbase.client.core.env.CoreEnvironment;
import com.couchbase.client.core.env.PasswordAuthenticator;
import com.couchbase.client.core.config.BucketType;
import com.couchbase.client.core.manager.bucket.CoreBucketSettings;
import com.couchbase.client.core.manager.bucket.CoreCompressionMode;
import com.couchbase.client.core.manager.bucket.CoreConflictResolutionType;
import com.couchbase.client.core.manager.bucket.CoreEvictionPolicyType;
import com.couchbase.client.core.manager.bucket.CoreStorageBackend;
import com.couchbase.client.core.msg.kv.DurabilityLevel;
import com.couchbase.client.core.util.ConnectionString;
import com.couchbase.client.protostellar.admin.bucket.v1.CreateBucketRequest;
import com.couchbase.client.protostellar.admin.bucket.v1.ListBucketsResponse;
import com.couchbase.client.protostellar.admin.bucket.v1.StorageBackend;
import com.couchbase.client.protostellar.admin.bucket.v1.UpdateBucketRequest;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import java.time.Duration;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;

class ProtostellarCoreBucketManagerTest {
  private static final long HISTORY_BYTES = 4L * 1024 * 1024 * 1024;
  private static final Duration HISTORY_DURATION = Duration.ofDays(1);

  private static CoreEnvironment env;
  private static CoreProtostellar core;

  @BeforeAll
  static void beforeAll() {
    // gRPC connects lazily, so nothing needs to be listening here.
    env = CoreEnvironment.builder().securityConfig(it -> it.trustManagerFactory(InsecureTrustManagerFactory.INSTANCE)).build();
    core = new CoreProtostellar(env, PasswordAuthenticator.create("user", "pass"), ConnectionString.create("couchbase2://127.0.0.1"));
  }

  @AfterAll
  static void afterAll() {
    core.shutdown(Duration.ofSeconds(5));
    env.shutdown();
  }

  /**
   * All settings null (unset) unless overridden.
   */
  private static class TestBucketSettings implements CoreBucketSettings {
    @Override public String name() { return "test"; }
    @Override public Boolean flushEnabled() { return null; }
    @Override public Long ramQuotaMB() { return null; }
    @Override public Integer numReplicas() { return null; }
    @Override public Boolean replicaIndexes() { return null; }
    @Override public BucketType bucketType() { return null; }
    @Override public CoreConflictResolutionType conflictResolutionType() { return null; }
    @Override public CoreEvictionPolicyType evictionPolicy() { return null; }
    @Override public Duration maxExpiry() { return null; }
    @Override public CoreCompressionMode compressionMode() { return null; }
    @Override public DurabilityLevel minimumDurabilityLevel() { return null; }
    @Override public CoreStorageBackend storageBackend() { return null; }
    @Override public Integer numVBuckets() { return null; }
    @Override public Boolean historyRetentionCollectionDefault() { return null; }
    @Override public Long historyRetentionBytes() { return null; }
    @Override public Duration historyRetentionDuration() { return null; }
  }

  private static CoreBucketSettings settingsWithHistory() {
    return new TestBucketSettings() {
      @Override public CoreStorageBackend storageBackend() { return CoreStorageBackend.MAGMA; }
      @Override public Boolean historyRetentionCollectionDefault() { return true; }
      @Override public Long historyRetentionBytes() { return HISTORY_BYTES; }
      @Override public Duration historyRetentionDuration() { return HISTORY_DURATION; }
    };
  }

  @Test
  void createBucketSendsHistoryRetention() {
    CreateBucketRequest request = ProtostellarCoreBucketManagerRequests
      .createBucketRequest(core, settingsWithHistory(), CoreCommonOptions.DEFAULT)
      .request();

    assertEquals(StorageBackend.STORAGE_BACKEND_MAGMA, request.getStorageBackend());
    assertEquals(true, request.getHistoryRetentionCollectionDefault());
    assertEquals(HISTORY_BYTES, request.getHistoryRetentionBytes());
    assertEquals(HISTORY_DURATION.getSeconds(), request.getHistoryRetentionDurationSecs());
  }

  @Test
  void updateBucketSendsHistoryRetention() {
    UpdateBucketRequest request = ProtostellarCoreBucketManagerRequests
      .updateBucketRequest(core, settingsWithHistory(), CoreCommonOptions.DEFAULT)
      .request();

    assertEquals(true, request.getHistoryRetentionCollectionDefault());
    assertEquals(HISTORY_BYTES, request.getHistoryRetentionBytes());
    assertEquals(HISTORY_DURATION.getSeconds(), request.getHistoryRetentionDurationSecs());
  }

  @Test
  void createBucketOmitsUnsetHistoryRetention() {
    CreateBucketRequest request = ProtostellarCoreBucketManagerRequests
      .createBucketRequest(core, new TestBucketSettings(), CoreCommonOptions.DEFAULT)
      .request();

    assertFalse(request.hasHistoryRetentionCollectionDefault());
    assertFalse(request.hasHistoryRetentionBytes());
    assertFalse(request.hasHistoryRetentionDurationSecs());
  }

  @Test
  void zeroHistoryRetentionBytesIsNotSent() {
    // 0 is the magma default as read back by getBucket(), but CNG rejects it.
    CoreBucketSettings settings = new TestBucketSettings() {
      @Override public CoreStorageBackend storageBackend() { return CoreStorageBackend.MAGMA; }
      @Override public Long historyRetentionBytes() { return 0L; }
      @Override public Duration historyRetentionDuration() { return Duration.ZERO; }
    };

    CreateBucketRequest create = ProtostellarCoreBucketManagerRequests
      .createBucketRequest(core, settings, CoreCommonOptions.DEFAULT)
      .request();
    UpdateBucketRequest update = ProtostellarCoreBucketManagerRequests
      .updateBucketRequest(core, settings, CoreCommonOptions.DEFAULT)
      .request();

    assertFalse(create.hasHistoryRetentionBytes());
    assertFalse(update.hasHistoryRetentionBytes());
    assertEquals(0, update.getHistoryRetentionDurationSecs());
  }

  @Test
  void listBucketsReadsHistoryRetentionForMagma() {
    CoreBucketSettings settings = ProtostellarCoreBucketManager.extracted(ListBucketsResponse.Bucket.newBuilder()
      .setBucketName("test")
      .setStorageBackend(StorageBackend.STORAGE_BACKEND_MAGMA)
      .setHistoryRetentionCollectionDefault(true)
      .setHistoryRetentionBytes(HISTORY_BYTES)
      .setHistoryRetentionDurationSecs((int) HISTORY_DURATION.getSeconds())
      .build());

    assertEquals(true, settings.historyRetentionCollectionDefault());
    assertEquals(HISTORY_BYTES, settings.historyRetentionBytes());
    assertEquals(HISTORY_DURATION, settings.historyRetentionDuration());
  }

  @Test
  void listBucketsIgnoresHistoryRetentionForCouchstore() {
    // The gateway always sends bytes and duration, as 0 for non-magma buckets.
    CoreBucketSettings settings = ProtostellarCoreBucketManager.extracted(ListBucketsResponse.Bucket.newBuilder()
      .setBucketName("test")
      .setStorageBackend(StorageBackend.STORAGE_BACKEND_COUCHSTORE)
      .setHistoryRetentionBytes(0)
      .setHistoryRetentionDurationSecs(0)
      .build());

    assertNull(settings.historyRetentionCollectionDefault());
    assertNull(settings.historyRetentionBytes());
    assertNull(settings.historyRetentionDuration());
  }
}

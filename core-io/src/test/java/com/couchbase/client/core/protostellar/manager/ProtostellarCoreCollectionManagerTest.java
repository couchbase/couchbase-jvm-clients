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
import com.couchbase.client.core.config.CollectionsManifest;
import com.couchbase.client.core.config.CollectionsManifestCollection;
import com.couchbase.client.core.deps.io.netty.handler.ssl.util.InsecureTrustManagerFactory;
import com.couchbase.client.core.endpoint.http.CoreCommonOptions;
import com.couchbase.client.core.env.CoreEnvironment;
import com.couchbase.client.core.env.PasswordAuthenticator;
import com.couchbase.client.core.manager.collection.CoreCreateOrUpdateCollectionSettings;
import com.couchbase.client.core.util.ConnectionString;
import com.couchbase.client.protostellar.admin.collection.v1.CreateCollectionRequest;
import com.couchbase.client.protostellar.admin.collection.v1.ListCollectionsResponse;
import com.couchbase.client.protostellar.admin.collection.v1.UpdateCollectionRequest;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.Map;
import java.util.function.Function;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ProtostellarCoreCollectionManagerTest {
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

  private static CoreCreateOrUpdateCollectionSettings settings(Duration maxExpiry, Boolean history) {
    return new CoreCreateOrUpdateCollectionSettings() {
      @Override public Duration maxExpiry() { return maxExpiry; }
      @Override public Boolean history() { return history; }
    };
  }

  @Test
  void createCollectionSendsHistory() {
    CreateCollectionRequest request = CoreProtostellarCollectionManagerRequests
      .createCollectionRequest(core, "bucket", "scope", "coll", settings(null, true), CoreCommonOptions.DEFAULT)
      .request();

    assertTrue(request.hasHistoryRetentionEnabled());
    assertTrue(request.getHistoryRetentionEnabled());
    assertFalse(request.hasMaxExpirySecs());
  }

  @Test
  void updateCollectionSendsSettings() {
    UpdateCollectionRequest request = CoreProtostellarCollectionManagerRequests
      .updateCollectionRequest(core, "bucket", "scope", "coll", settings(Duration.ofSeconds(30), false), CoreCommonOptions.DEFAULT)
      .request();

    assertEquals("bucket", request.getBucketName());
    assertEquals("scope", request.getScopeName());
    assertEquals("coll", request.getCollectionName());
    assertEquals(30, request.getMaxExpirySecs());
    assertTrue(request.hasHistoryRetentionEnabled());
    assertFalse(request.getHistoryRetentionEnabled());
  }

  @Test
  void updateCollectionOmitsUnsetSettings() {
    UpdateCollectionRequest request = CoreProtostellarCollectionManagerRequests
      .updateCollectionRequest(core, "bucket", "scope", "coll", settings(null, null), CoreCommonOptions.DEFAULT)
      .request();

    assertFalse(request.hasMaxExpirySecs());
    assertFalse(request.hasHistoryRetentionEnabled());
  }

  @Test
  void listCollectionsReadsHistory() {
    // The gateway only sends history_retention_enabled when it's true.
    ListCollectionsResponse response = ListCollectionsResponse.newBuilder()
      .addScopes(ListCollectionsResponse.Scope.newBuilder()
        .setName("scope")
        .addCollections(ListCollectionsResponse.Collection.newBuilder().setName("withHistory").setHistoryRetentionEnabled(true))
        .addCollections(ListCollectionsResponse.Collection.newBuilder().setName("withoutHistory")))
      .build();

    CollectionsManifest manifest = CoreProtostellarCollectionManagerResponses.convertResponse(response);
    Map<String, CollectionsManifestCollection> collections = manifest.scopes().get(0).collections().stream()
      .collect(Collectors.toMap(CollectionsManifestCollection::name, Function.identity()));

    assertEquals(true, collections.get("withHistory").history());
    assertEquals(false, collections.get("withoutHistory").history());
  }
}

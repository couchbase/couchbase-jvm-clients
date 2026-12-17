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

package com.couchbase.client.java;

import com.couchbase.client.core.api.CoreCouchbaseOps;
import com.couchbase.client.core.env.OwnedOrExternal;
import com.couchbase.client.core.env.PasswordAuthenticator;
import com.couchbase.client.core.util.ConnectionString;
import com.couchbase.client.java.env.ClusterEnvironment;
import org.junit.jupiter.api.Test;
import reactor.core.publisher.Mono;

import java.time.Duration;
import java.util.concurrent.atomic.AtomicBoolean;

import static com.couchbase.client.core.env.OwnedOrExternal.external;
import static com.couchbase.client.core.env.OwnedOrExternal.owned;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class AsyncClusterDisconnectTest {
  private static final Duration TIMEOUT = Duration.ofMinutes(1);

  /**
   * Otherwise, the cleaner would warn that the cluster was never disconnected.
   */
  @Test
  void remembersDisconnectEvenIfCancelled() {
    AtomicBoolean disconnected = new AtomicBoolean();
    CoreCouchbaseOps ops = mock(CoreCouchbaseOps.class);
    when(ops.shutdown(TIMEOUT)).thenReturn(Mono.never());

    Mono<Void> disconnect = AsyncCluster.disconnectInternal(disconnected, TIMEOUT, ops);
    assertFalse(disconnected.get()); // because the cleaner creates the Mono when the cluster connects

    disconnect.subscribe().dispose();
    assertTrue(disconnected.get());
  }

  @Test
  void shutsDownOwnedEnvironment() {
    ClusterEnvironment env = ClusterEnvironment.create();
    newAsyncCluster(owned(env)).disconnect(TIMEOUT).join();
    assertTrue(env.scheduler().isDisposed());
  }

  @Test
  void doesNotShutDownExternalEnvironment() {
    ClusterEnvironment env = ClusterEnvironment.create();
    try {
      newAsyncCluster(external(env)).disconnect(TIMEOUT).join();
      assertFalse(env.scheduler().isDisposed());
    } finally {
      env.shutdown();
    }
  }

  private static AsyncCluster newAsyncCluster(OwnedOrExternal<ClusterEnvironment> env) {
    return new AsyncCluster(
      env,
      PasswordAuthenticator.create("user", "password"),
      ConnectionString.create("couchbase://127.0.0.1")
    );
  }
}

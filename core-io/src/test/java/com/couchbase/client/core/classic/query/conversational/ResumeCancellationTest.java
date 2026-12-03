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

package com.couchbase.client.core.classic.query.conversational;

import com.couchbase.client.core.Core;
import com.couchbase.client.core.api.kv.CoreAsyncResponse;
import com.couchbase.client.core.api.query.CoreChatState;
import com.couchbase.client.core.api.query.CoreConversationalQueryMetaData;
import com.couchbase.client.core.endpoint.http.CoreCommonOptions;
import com.couchbase.client.core.env.CoreEnvironment;
import com.couchbase.client.core.env.TimeoutConfig;
import com.couchbase.client.core.msg.Request;
import com.couchbase.client.core.retry.BestEffortRetryStrategy;
import com.couchbase.client.core.service.ServiceType;
import com.couchbase.client.core.topology.ClusterCapability;
import com.couchbase.client.core.topology.ClusterTopology;
import com.couchbase.client.core.topology.HostAndServicePorts;
import org.junit.jupiter.api.Test;
import reactor.core.publisher.Mono;

import java.util.concurrent.atomic.AtomicReference;

import static com.couchbase.client.core.topology.TopologyTestUtils.nodeId;
import static com.couchbase.client.core.util.CbCollections.listOf;
import static com.couchbase.client.core.util.CbCollections.mapOf;
import static com.couchbase.client.core.util.MockUtil.mockCore;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * The RFC's routing rule for a RESUME whose outcome is unknown, when the caller cancels it.
 */
class ResumeCancellationTest {
  private static final String NODE_UUID = "node-uuid";

  private final AtomicReference<Request<?>> sent = new AtomicReference<>();
  private final ClassicCoreConversationalQueryOps ops = new ClassicCoreConversationalQueryOps(coreWithOneChatNode());

  private Core coreWithOneChatNode() {
    CoreEnvironment env = mock(CoreEnvironment.class);
    when(env.timeoutConfig()).thenReturn(TimeoutConfig.create());
    when(env.retryStrategy()).thenReturn(BestEffortRetryStrategy.INSTANCE);
    Core core = mockCore(env);

    HostAndServicePorts node = new HostAndServicePorts("127.0.0.1", mapOf(ServiceType.QUERY, 8093),
      nodeId("127.0.0.1"), null, null, null, NODE_UUID);
    ClusterTopology topology = mock(ClusterTopology.class);
    when(topology.hasCapability(ClusterCapability.N1QL_CONVERSATIONAL_QUERY)).thenReturn(true);
    when(topology.nodes()).thenReturn(listOf(node));
    when(core.waitForClusterTopology(any())).thenReturn(Mono.just(topology));

    // Accepts the request, and never completes it, as if it were in flight.
    doAnswer(invocation -> {
      sent.set(invocation.getArgument(0));
      return null;
    }).when(core).send(any(Request.class));
    return core;
  }

  @Test
  void cancelAfterSendMovesOwner() {
    CoreChatState chat = new CoreChatState("chat-1", null);
    CoreAsyncResponse<CoreConversationalQueryMetaData> response = ops.resumeAsync(chat, CoreCommonOptions.DEFAULT);
    assertNotNull(sent.get(), "RESUME was not sent");

    // As when a Kotlin coroutine awaiting the response is cancelled.
    response.toFuture().cancel(true);

    assertEquals(NODE_UUID, chat.owner());
    assertTrue(sent.get().completed(), "Cancelling the response did not cancel the request");
  }

  @Test
  void cancelBeforeSendLeavesOwnerUnchanged() {
    Core core = coreWithOneChatNode();
    // The topology never arrives, so the request is never created.
    when(core.waitForClusterTopology(any())).thenReturn(Mono.never());
    ClassicCoreConversationalQueryOps neverReady = new ClassicCoreConversationalQueryOps(core);

    CoreChatState chat = new CoreChatState("chat-1", null);
    neverReady.resumeAsync(chat, CoreCommonOptions.DEFAULT).toFuture().cancel(true);

    assertNull(sent.get());
    assertNull(chat.owner());
  }
}

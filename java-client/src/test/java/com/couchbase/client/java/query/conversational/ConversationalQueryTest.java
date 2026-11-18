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

package com.couchbase.client.java.query.conversational;

import com.couchbase.client.core.CoreKeyspace;
import com.couchbase.client.core.api.kv.CoreAsyncResponse;
import com.couchbase.client.core.api.query.CoreAskOptions;
import com.couchbase.client.core.api.query.CoreBeginChatOptions;
import com.couchbase.client.core.api.query.CoreBeginChatResult;
import com.couchbase.client.core.api.query.CoreChatState;
import com.couchbase.client.core.api.query.CoreConversationalQueryMetaData;
import com.couchbase.client.core.api.query.CoreConversationalQueryOps;
import com.couchbase.client.core.api.query.CoreConversationalQueryOptions;
import com.couchbase.client.core.api.query.CoreConversationalQueryOutput;
import com.couchbase.client.core.api.query.CoreConversationalQueryResult;
import com.couchbase.client.core.api.query.CoreModelCredential;
import com.couchbase.client.core.api.query.CorePauseOptions;
import com.couchbase.client.core.api.query.CoreQueryMetaData;
import com.couchbase.client.core.api.query.CoreQueryMetrics;
import com.couchbase.client.core.api.query.CoreQueryProfile;
import com.couchbase.client.core.api.query.CoreQueryScanConsistency;
import com.couchbase.client.core.api.query.CoreQueryStatus;
import com.couchbase.client.core.api.query.CoreQueryWarning;
import com.couchbase.client.core.endpoint.http.CoreCommonOptions;
import com.couchbase.client.core.error.InvalidArgumentException;
import com.couchbase.client.java.codec.DefaultJsonSerializer;
import com.couchbase.client.java.query.QueryProfile;
import com.couchbase.client.java.query.QueryScanConsistency;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;

import java.time.Duration;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;

import static com.couchbase.client.core.util.CbCollections.listOf;
import static com.couchbase.client.java.query.conversational.ConversationalAskOptions.askOptions;
import static com.couchbase.client.java.query.conversational.ConversationalAttachChatOptions.attachChatOptions;
import static com.couchbase.client.java.query.conversational.ConversationalBeginChatOptions.beginChatOptions;
import static com.couchbase.client.java.query.conversational.ConversationalQueryOptions.conversationalQueryOptions;
import static com.couchbase.client.java.query.conversational.ConversationalModelOptions.modelOptions;
import static com.couchbase.client.java.query.conversational.ConversationalPauseOptions.pauseOptions;
import static java.util.Collections.emptyList;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ConversationalQueryTest {

  private static final List<ConversationalKeyspace> KEYSPACES = listOf(ConversationalKeyspace.create("b", "s", "c"));

  /**
   * Thrown by the recording ops for every request except BEGIN, after recording it.
   */
  private static class Recorded extends RuntimeException {
  }

  /**
   * Records the options the wrapper passes to core.
   */
  private static class RecordingOps implements CoreConversationalQueryOps {
    @Nullable List<CoreKeyspace> keyspaces;
    @Nullable CoreConversationalQueryOptions queryOptions;
    @Nullable CoreBeginChatOptions beginChatOptions;
    @Nullable CoreAskOptions askOptions;
    @Nullable CorePauseOptions pauseOptions;
    @Nullable CoreChatState chatState;
    boolean endSucceeds;

    @Override
    public CoreAsyncResponse<CoreConversationalQueryResult> queryAsync(
      String prompt,
      List<CoreKeyspace> keyspaces,
      CoreConversationalQueryOptions options
    ) {
      this.keyspaces = keyspaces;
      queryOptions = options;
      return recorded();
    }

    @Override
    public CoreAsyncResponse<CoreBeginChatResult> beginChatAsync(
      List<CoreKeyspace> keyspaces,
      CoreBeginChatOptions options
    ) {
      this.keyspaces = keyspaces;
      beginChatOptions = options;
      return new CoreAsyncResponse<>(CompletableFuture.completedFuture(new CoreBeginChatResult("chat-1", "node-1")), () -> {});
    }

    @Override
    public CoreAsyncResponse<CoreConversationalQueryResult> askAsync(
      CoreChatState chat,
      String prompt,
      CoreAskOptions options
    ) {
      chatState = chat;
      askOptions = options;
      return recorded();
    }

    @Override
    public CoreAsyncResponse<CoreConversationalQueryMetaData> pauseAsync(
      CoreChatState chat,
      CorePauseOptions options
    ) {
      chatState = chat;
      pauseOptions = options;
      return recorded();
    }

    @Override
    public CoreAsyncResponse<CoreConversationalQueryMetaData> resumeAsync(
      CoreChatState chat,
      CoreCommonOptions options
    ) {
      chatState = chat;
      return recorded();
    }

    @Override
    public CoreAsyncResponse<CoreConversationalQueryMetaData> endAsync(
      CoreChatState chat,
      CoreCommonOptions options
    ) {
      chatState = chat;
      if (endSucceeds) {
        // Like the real core, closes the chat state when END succeeds.
        chat.close();
        return new CoreAsyncResponse<>(CompletableFuture.completedFuture(metaData()), () -> {});
      }
      return recorded();
    }

    private static CoreConversationalQueryMetaData metaData() {
      CoreQueryMetaData base = new CoreQueryMetaData() {
        @Override
        public String requestId() {
          return "request-id";
        }

        @Override
        public String clientContextId() {
          return "";
        }

        @Override
        public CoreQueryStatus status() {
          return CoreQueryStatus.SUCCESS;
        }

        @Override
        public Optional<byte[]> signature() {
          return Optional.empty();
        }

        @Override
        public Optional<byte[]> profile() {
          return Optional.empty();
        }

        @Override
        public Optional<CoreQueryMetrics> metrics() {
          return Optional.empty();
        }

        @Override
        public List<CoreQueryWarning> warnings() {
          return emptyList();
        }
      };
      return new CoreConversationalQueryMetaData(base, null, null, null, null);
    }

    private static <T> CoreAsyncResponse<T> recorded() {
      CompletableFuture<T> future = new CompletableFuture<>();
      future.completeExceptionally(new Recorded());
      return new CoreAsyncResponse<>(future, () -> {});
    }
  }

  private final RecordingOps ops = new RecordingOps();
  private final ConversationalQuery cq = new ConversationalQuery(ops, DefaultJsonSerializer.create());

  private static void assertRecorded(Executable request) {
    assertThrows(Recorded.class, request);
  }

  @Test
  void handleRoundTrips() {
    ConversationalQueryChatHandle handle = cq.attachChat(ConversationalQueryChatHandle.fromJson("{\"chatId\":\"abc\",\"owner\":\"node\"}")).handle();
    assertEquals(handle, ConversationalQueryChatHandle.fromJson(handle.toJson()));
    assertEquals("{\"chatId\":\"abc\",\"owner\":\"node\"}", handle.toJson());
  }

  @Test
  void handleWithNullOwnerRoundTrips() {
    ConversationalQueryChatHandle handle = ConversationalQueryChatHandle.fromJson("{\"chatId\":\"abc\",\"owner\":null}");
    assertEquals("{\"chatId\":\"abc\",\"owner\":null}", handle.toJson());
    assertNull(handle.toCoreChatState().owner());
  }

  @Test
  void handleIgnoresUnrecognizedFields() {
    ConversationalQueryChatHandle handle = ConversationalQueryChatHandle.fromJson("{\"chatId\":\"abc\",\"owner\":\"node\",\"future\":[1,2]}");
    assertEquals("abc", handle.toCoreChatState().chatId());
    assertEquals("node", handle.toCoreChatState().owner());
  }

  @Test
  void malformedHandlesAreRejected() {
    for (String json : listOf(
      "",
      "not json",
      "[]",
      "null",
      "\"abc\"",
      "{}",
      "{\"chatId\":\"abc\"}",
      "{\"owner\":\"node\"}",
      "{\"chatId\":null,\"owner\":\"node\"}",
      "{\"chatId\":1,\"owner\":\"node\"}",
      "{\"chatId\":\"abc\",\"owner\":1}",
      "{\"chatId\":\"abc\",\"owner\":{}}",
      "{\"chatId\":\"\",\"owner\":\"node\"}",
      "{\"chatId\":\"abc\",\"owner\":null}garbage",
      "{\"chatId\":\"abc\",\"owner\":null}{}",
      "{\"chatId\":\"abc\",\"owner\":null} 1"
    )) {
      assertThrows(InvalidArgumentException.class, () -> ConversationalQueryChatHandle.fromJson(json), json);
    }
  }

  @Test
  void chatSendsModelAndCredentialItWasCreatedWith() {
    ConversationalModelOptions model = modelOptions().provider("openai").name("gpt").raw("temperature", 0.5);
    ConversationalModelCredential credential = ConversationalModelCredential.apiKey("secret");
    ConversationalQueryChat chat = cq.beginChat(KEYSPACES, beginChatOptions().model(model).credential(credential));

    // Later changes to the options must not affect the chat.
    model.name("changed").raw("temperature", 1.0);

    assertRecorded(() -> chat.ask("prompt"));
    assertEquals("gpt", ops.askOptions.model().name());
    assertEquals(0.5, ops.askOptions.model().raw().get("temperature").doubleValue());
    assertSame(credential.toCore(), ops.askOptions.credential());
    assertEquals("chat-1", ops.chatState.chatId());
    assertEquals("node-1", ops.chatState.owner());

    assertRecorded(() -> chat.pause(pauseOptions().summarize(false)));
    assertEquals("gpt", ops.pauseOptions.model().name());
    assertSame(credential.toCore(), ops.pauseOptions.credential());
    assertFalse(ops.pauseOptions.summarize());
  }

  @Test
  void laterChangesToBeginChatOptionsDoNotAffectChat() {
    ConversationalModelCredential credential = ConversationalModelCredential.apiKey("original");
    ConversationalBeginChatOptions options = beginChatOptions().model(modelOptions().name("original")).credential(credential);
    ConversationalQueryChat chat = cq.beginChat(KEYSPACES, options);

    options.model(modelOptions().name("changed")).credential(ConversationalModelCredential.apiKey("changed"));

    assertRecorded(() -> chat.ask("prompt"));
    assertEquals("original", ops.askOptions.model().name());
    assertSame(credential.toCore(), ops.askOptions.credential());
  }

  @Test
  void laterChangesToAttachChatOptionsDoNotAffectChat() {
    ConversationalModelCredential credential = ConversationalModelCredential.apiKey("original");
    ConversationalAttachChatOptions options = attachChatOptions().model(modelOptions().name("original")).credential(credential);
    ConversationalQueryChat chat = cq.attachChat(ConversationalQueryChatHandle.fromJson("{\"chatId\":\"abc\",\"owner\":null}"), options);

    options.model(modelOptions().name("changed")).credential(ConversationalModelCredential.apiKey("changed"));

    assertRecorded(() -> chat.ask("prompt"));
    assertEquals("original", ops.askOptions.model().name());
    assertSame(credential.toCore(), ops.askOptions.credential());
  }

  @Test
  void attachedChatUsesOnlyItsOwnModelAndCredential() {
    ConversationalQueryChat original = cq.beginChat(KEYSPACES, beginChatOptions()
      .model(modelOptions().name("original"))
      .credential(ConversationalModelCredential.apiKey("original")));

    ConversationalQueryChat attached = cq.attachChat(original.handle());
    assertRecorded(() -> attached.ask("prompt"));
    assertNull(ops.askOptions.model());
    assertNull(ops.askOptions.credential());

    // Separate routing state.
    CoreChatState attachedState = ops.chatState;
    assertRecorded(() -> original.ask("prompt"));
    assertNotSame(attachedState, ops.chatState);
  }

  @Test
  void attachChatRejectsModelOptionsUnsupportedByCapella() {
    ConversationalQueryChatHandle handle = ConversationalQueryChatHandle.fromJson("{\"chatId\":\"abc\",\"owner\":null}");
    for (ConversationalModelOptions model : listOf(
      modelOptions().endpoint("https://example.com"),
      modelOptions().outputTokenLimit(100),
      modelOptions().moderation(true),
      modelOptions().raw("temperature", 0.5)
    )) {
      assertThrows(InvalidArgumentException.class, () -> cq.attachChat(handle, attachChatOptions()
        .credential(ConversationalModelCredential.capella("a@b.com", "pw", "org"))
        .model(model)), model.toString());
    }
  }

  @Test
  void attachChatRejectsCredentialsInRawModelOptions() {
    ConversationalQueryChatHandle handle = ConversationalQueryChatHandle.fromJson("{\"chatId\":\"abc\",\"owner\":null}");
    for (String name : listOf("api_key", "cred_id")) {
      assertThrows(InvalidArgumentException.class, () -> cq.attachChat(handle, attachChatOptions()
        .model(modelOptions().raw(name, "secret"))), name);
    }
  }

  @Test
  void inactivityTimeoutMustBePositive() {
    assertThrows(InvalidArgumentException.class, () -> beginChatOptions().inactivityTimeout(Duration.ZERO));
    assertThrows(InvalidArgumentException.class, () -> beginChatOptions().inactivityTimeout(Duration.ofMillis(-500)));
    assertDoesNotThrow(() -> beginChatOptions().inactivityTimeout(Duration.ofMillis(1)));
  }

  @Test
  void queryOptionsAreConverted() {
    assertRecorded(() -> cq.query("prompt", KEYSPACES, conversationalQueryOptions()
      .hint("hint")
      .execute(false)
      .output(ConversationalOutput.JS_UDF)
      .useKnowledge(true)
      .scanConsistency(QueryScanConsistency.REQUEST_PLUS)
      .scanWait(Duration.ofSeconds(3))
      .useReplica(true)
      .clientContextId("ctx")
      .metrics(true)
      .profile(QueryProfile.TIMINGS)
      .raw("foo", "bar")
      .timeout(Duration.ofSeconds(7))));

    CoreConversationalQueryOptions opts = ops.queryOptions;
    assertEquals("hint", opts.hint());
    assertFalse(opts.execute());
    assertEquals(CoreConversationalQueryOutput.JS_UDF, opts.output());
    assertTrue(opts.useKnowledge());
    assertEquals(CoreQueryScanConsistency.REQUEST_PLUS, opts.scanConsistency());
    assertEquals(Duration.ofSeconds(3), opts.scanWait());
    assertTrue(opts.useReplica());
    assertEquals("ctx", opts.clientContextId());
    assertTrue(opts.metrics());
    assertEquals(CoreQueryProfile.TIMINGS, opts.profile());
    assertEquals("bar", opts.raw().get("foo").textValue());
    assertEquals(Duration.ofSeconds(7), opts.commonOptions().timeout().get());
    assertNull(opts.model());
    assertNull(opts.credential());
  }

  @Test
  void keyspacesAreConverted() {
    assertRecorded(() -> cq.query("prompt", listOf(ConversationalKeyspace.create("b", "s", "c"), ConversationalKeyspace.create("b2", "s2", "c2"))));
    assertEquals(listOf(new CoreKeyspace("b", "s", "c"), new CoreKeyspace("b2", "s2", "c2")), ops.keyspaces);
  }

  @Test
  void useKnowledgeIsUnsetByDefault() {
    assertRecorded(() -> cq.query("prompt", KEYSPACES));
    assertNull(ops.queryOptions.useKnowledge());

    cq.beginChat(KEYSPACES);
    assertNull(ops.beginChatOptions.useKnowledge());

    cq.beginChat(KEYSPACES, beginChatOptions().useKnowledge(false));
    assertFalse(ops.beginChatOptions.useKnowledge());
  }

  @Test
  void askOptionsAreConverted() {
    ConversationalQueryChat chat = cq.attachChat(ConversationalQueryChatHandle.fromJson("{\"chatId\":\"abc\",\"owner\":\"node\"}"));
    assertRecorded(() -> chat.ask("prompt", askOptions()
      .hint("hint")
      .execute(true)
      .output(ConversationalOutput.FTS_SQLPP)
      .metrics(true)
      .raw("foo", 1)
      .timeout(Duration.ofSeconds(7))));

    CoreAskOptions opts = ops.askOptions;
    assertEquals("hint", opts.hint());
    assertTrue(opts.execute());
    assertEquals(CoreConversationalQueryOutput.FTS_SQLPP, opts.output());
    assertTrue(opts.metrics());
    assertEquals(1, opts.raw().get("foo").intValue());
    assertEquals(Duration.ofSeconds(7), opts.commonOptions().timeout().get());
  }

  @Test
  void endedChatHasNoHandle() {
    ops.endSucceeds = true;
    ConversationalQueryChat chat = cq.attachChat(ConversationalQueryChatHandle.fromJson("{\"chatId\":\"abc\",\"owner\":\"node\"}"));
    assertEquals("request-id", chat.end().requestId());
    assertThrows(InvalidArgumentException.class, chat::handle);
  }

  @Test
  void failedEndKeepsHandle() {
    ConversationalQueryChat chat = cq.attachChat(ConversationalQueryChatHandle.fromJson("{\"chatId\":\"abc\",\"owner\":\"node\"}"));
    assertRecorded(chat::end);
    assertEquals("abc", chat.handle().toCoreChatState().chatId());
  }

  private static void assertRedacted(Object o) {
    String s = o.toString();
    assertFalse(s.contains("secret"), s);
    assertTrue(s.contains("<redacted>"), s);
  }

  @Test
  void secretsAreRedacted() {
    assertRedacted(ConversationalModelCredential.apiKey("secret"));
    assertRedacted(ConversationalModelCredential.capella("a@b.com", "secret", "org"));
    assertRedacted(ConversationalModelCredential.credentialStore("secret"));
    assertRedacted(modelOptions().raw("token", "secret"));
    assertRedacted(modelOptions().endpoint("https://example.com/?key=secret"));
    assertRedacted(cq.attachChat(
      ConversationalQueryChatHandle.fromJson("{\"chatId\":\"abc\",\"owner\":null}"),
      attachChatOptions()
        .model(modelOptions().endpoint("https://example.com/?key=secret").raw("token", "secret"))
        .credential(ConversationalModelCredential.apiKey("secret"))
    ));
    assertInstanceOf(CoreModelCredential.ApiKey.class, ConversationalModelCredential.apiKey("secret").toCore());
  }
}

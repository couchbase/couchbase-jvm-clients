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

import com.couchbase.client.core.annotation.Stability;
import com.couchbase.client.core.api.query.CoreBeginChatResult;
import com.couchbase.client.core.api.query.CoreChatState;
import com.couchbase.client.core.api.query.CoreConversationalQueryOps;
import com.couchbase.client.core.classic.query.conversational.ClassicCoreConversationalQueryOps;
import com.couchbase.client.core.error.FeatureNotAvailableException;
import com.couchbase.client.core.error.InvalidArgumentException;
import com.couchbase.client.java.Cluster;
import com.couchbase.client.java.Collection;
import com.couchbase.client.java.codec.JsonSerializer;

import java.util.List;

import static com.couchbase.client.core.util.Validators.notNull;
import static com.couchbase.client.java.query.conversational.ConversationalAttachChatOptions.attachChatOptions;
import static com.couchbase.client.java.query.conversational.ConversationalBeginChatOptions.beginChatOptions;
import static com.couchbase.client.java.query.conversational.ConversationalOptionsUtil.toCoreKeyspaces;
import static com.couchbase.client.java.query.conversational.ConversationalQueryOptions.conversationalQueryOptions;
import static java.util.Objects.requireNonNull;

/**
 * Conversational query: natural-language prompts that the query service turns into statements, and can execute.
 * <p>
 * Obtained from {@link Cluster#conversationalQuery()}.
 * <p>
 * Use {@link #query} for a single, independent prompt, or {@link #beginChat} for a multi-turn {@link ConversationalQueryChat}.
 * <p>
 * Any generated statement runs with the permissions of the cluster's Couchbase credentials.
 * The query service authenticates with the model provider separately, using a {@link ConversationalModelCredential}.
 * Prompts, and information from the chat and from Knowledge entries, may be sent to the model provider.
 * <p>
 * Conversational query is not supported with {@code couchbase2://} connections; {@link Cluster#conversationalQuery()}
 * fails with {@link FeatureNotAvailableException}. Chats are also not supported with Capella Private Link.
 */
@Stability.Volatile
public final class ConversationalQuery {
  private final CoreConversationalQueryOps ops;
  private final JsonSerializer defaultSerializer;

  @Stability.Internal
  public ConversationalQuery(
    CoreConversationalQueryOps ops,
    JsonSerializer defaultSerializer
  ) {
    this.ops = requireNonNull(ops);
    this.defaultSerializer = requireNonNull(defaultSerializer);
  }

  /**
   * Performs a one-shot conversational query, with default options.
   *
   * @see #query(String, List, ConversationalQueryOptions)
   */
  public ConversationalResult query(
    String prompt,
    List<ConversationalKeyspace> keyspaces
  ) {
    return query(prompt, keyspaces, conversationalQueryOptions());
  }

  /**
   * Performs a one-shot conversational query.
   * <p>
   * The query service generates a statement from the prompt, and executes it unless that is disabled with
   * {@link ConversationalQueryOptions#execute(boolean)}.
   *
   * @param prompt the natural-language prompt.
   * @param keyspaces the collections the query service may use. Must not be empty.
   * Use {@link ConversationalKeyspace#fromCollection(Collection)} to get the keyspace of a {@link Collection}.
   * @param options options for this request, including the model configuration and credential.
   * @return the generated statement, if any, and any rows from executing it.
   * @throws InvalidArgumentException if the arguments are invalid, including if {@code keyspaces} is empty.
   */
  public ConversationalResult query(
    String prompt,
    List<ConversationalKeyspace> keyspaces,
    ConversationalQueryOptions options
  ) {
    notNull(options, "ConversationalQueryOptions");
    ConversationalQueryOptions.Built opts = options.build();
    JsonSerializer serializer = opts.serializer() == null ? defaultSerializer : opts.serializer();
    return new ConversationalResult(ops.queryBlocking(prompt, toCoreKeyspaces(keyspaces), opts), serializer);
  }

  /**
   * Begins a new chat, with default options.
   *
   * @see #beginChat(List, ConversationalBeginChatOptions)
   */
  public ConversationalQueryChat beginChat(List<ConversationalKeyspace> keyspaces) {
    return beginChat(keyspaces, beginChatOptions());
  }

  /**
   * Begins a new chat, on a query node selected by the SDK.
   * <p>
   * This does not check the model configuration or credential with the model provider. Problems with them are
   * reported by later chat operations.
   *
   * @param keyspaces the collections the query service may use for the chat. Must not be empty.
   * @param options options for this request, and the model configuration and credential for the returned chat.
   * @return the new chat.
   * @throws InvalidArgumentException if the arguments are invalid, including if {@code keyspaces} is empty.
   * @throws FeatureNotAvailableException if the cluster does not support chats.
   */
  public ConversationalQueryChat beginChat(
    List<ConversationalKeyspace> keyspaces,
    ConversationalBeginChatOptions options
  ) {
    notNull(options, "ConversationalBeginChatOptions");
    // Captures the model options and credential, so later changes to the options do not affect the chat.
    ConversationalBeginChatOptions.Built opts = options.build();
    CoreBeginChatResult result = ops.beginChatBlocking(toCoreKeyspaces(keyspaces), opts);
    return new ConversationalQueryChat(
      ops,
      new CoreChatState(result.chatId(), result.ownerNodeUuid()),
      opts.model(),
      opts.credential(),
      defaultSerializer
    );
  }

  /**
   * Creates a chat from a saved handle, with no model configuration or credential.
   *
   * @see #attachChat(ConversationalQueryChatHandle, ConversationalAttachChatOptions)
   */
  public ConversationalQueryChat attachChat(ConversationalQueryChatHandle handle) {
    return attachChat(handle, attachChatOptions());
  }

  /**
   * Creates a chat from a saved handle, to continue the chat it represents.
   * <p>
   * This is a local operation, and performs no server I/O. In particular, it does not resume a paused chat;
   * use {@link ConversationalQueryChat#resume()} for that.
   * <p>
   * This does not check the model configuration or credential with the model provider. Problems with them are
   * reported by later chat operations.
   * <p>
   * The returned chat uses only the model configuration and credential in {@code options}.
   * The handle does not contain them, so supply any that the chat's later operations need.
   * <p>
   * This can also be used to change the model configuration or credential of a chat:
   * {@code attachChat(chat.handle(), options)}. The new {@link ConversationalQueryChat} and the original one keep their routing
   * information separately.
   *
   * @param handle the handle of the chat to continue.
   * @param options the model configuration and credential for the returned chat.
   * @return the chat.
   * @throws InvalidArgumentException if the model options are not supported with the credential.
   */
  public ConversationalQueryChat attachChat(
    ConversationalQueryChatHandle handle,
    ConversationalAttachChatOptions options
  ) {
    notNull(handle, "ConversationalQueryChatHandle");
    notNull(options, "ConversationalAttachChatOptions");
    // Captures the model options and credential, so later changes to the options do not affect the chat.
    ConversationalAttachChatOptions.Built opts = options.build();
    ClassicCoreConversationalQueryOps.validateModelInputs(opts.model(), opts.credential());
    return new ConversationalQueryChat(ops, handle.toCoreChatState(), opts.model(), opts.credential(), defaultSerializer);
  }
}

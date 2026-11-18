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
import com.couchbase.client.core.api.query.CoreChatState;
import com.couchbase.client.core.api.query.CoreConversationalQueryOps;
import com.couchbase.client.core.api.query.CoreModelCredential;
import com.couchbase.client.core.api.query.CoreModelOptions;
import com.couchbase.client.core.error.ConversationalChatCurrentlyUnavailableException;
import com.couchbase.client.core.error.FeatureNotAvailableException;
import com.couchbase.client.core.error.InvalidArgumentException;
import com.couchbase.client.java.codec.JsonSerializer;
import org.jspecify.annotations.Nullable;

import static com.couchbase.client.core.util.Validators.notNull;
import static com.couchbase.client.java.query.conversational.ConversationalAskOptions.askOptions;
import static com.couchbase.client.java.query.conversational.ConversationalEndOptions.endOptions;
import static com.couchbase.client.java.query.conversational.ConversationalPauseOptions.pauseOptions;
import static com.couchbase.client.java.query.conversational.ConversationalResumeOptions.resumeOptions;
import static java.util.Objects.requireNonNull;

/**
 * A multi-turn conversational query chat.
 * <p>
 * Created by {@link ConversationalQuery#beginChat} or {@link ConversationalQuery#attachChat}.
 * <p>
 * A live chat exists only on one query node, so the SDK routes the chat's operations to that node.
 * If the SDK has no node for the chat (for example, after {@link #pause()}), the node is no longer in the cluster,
 * or the node no longer has the chat, operations fail with
 * {@link ConversationalChatCurrentlyUnavailableException}. That does not mean the chat has ended: a paused chat can be continued
 * with {@link #resume()}. However, do not blindly repeat an operation whose outcome is unknown, such as one that
 * timed out.
 * <p>
 * To continue a chat elsewhere, for example in a later application request, save its {@link #handle()} and use
 * {@link ConversationalQuery#attachChat}.
 * <p>
 * The chat's model configuration and credential are fixed when this object is created. To use different ones with
 * the same chat, create a new object with {@code attachChat(chat.handle(), options)}.
 * With a {@link ConversationalModelCredential#capella} credential, if a chat operation that uses the model sends neither
 * a model provider nor a model name, the query service may reuse the chat's previous provider and model.
 * <p>
 * This object is thread-safe, but concurrent operations may run in any order. Applications must make sure that
 * {@code pause}, {@code resume} and {@code end} do not overlap for the same chat, including across {@code ConversationalQueryChat}
 * objects for the same chat, and any other operations whose order matters.
 */
@Stability.Volatile
public final class ConversationalQueryChat {
  private final CoreConversationalQueryOps ops;
  private final CoreChatState state;
  private final @Nullable CoreModelOptions model;
  private final @Nullable CoreModelCredential credential;
  private final JsonSerializer defaultSerializer;

  ConversationalQueryChat(
    CoreConversationalQueryOps ops,
    CoreChatState state,
    @Nullable CoreModelOptions model,
    @Nullable CoreModelCredential credential,
    JsonSerializer defaultSerializer
  ) {
    this.ops = requireNonNull(ops);
    this.state = requireNonNull(state);
    this.model = model;
    this.credential = credential;
    this.defaultSerializer = requireNonNull(defaultSerializer);
  }

  /**
   * Sends a prompt as the next turn of this chat, with default options.
   *
   * @see #ask(String, ConversationalAskOptions)
   */
  public ConversationalResult ask(String prompt) {
    return ask(prompt, askOptions());
  }

  /**
   * Sends a prompt as the next turn of this chat.
   * <p>
   * The query service generates a statement from the prompt, and executes it unless that is disabled with
   * {@link ConversationalAskOptions#execute(boolean)}.
   *
   * @param prompt the natural-language prompt.
   * @param options options for this request.
   * @return the generated statement, if any, and any rows from executing it.
   * @throws ConversationalChatCurrentlyUnavailableException if the chat is not live on a query node the SDK can route it to.
   * @throws InvalidArgumentException if this chat has been ended.
   * @throws FeatureNotAvailableException if the cluster does not support chats.
   */
  public ConversationalResult ask(
    String prompt,
    ConversationalAskOptions options
  ) {
    notNull(options, "ConversationalAskOptions");
    ConversationalAskOptions.Built opts = options.build();
    JsonSerializer serializer = opts.serializer() == null ? defaultSerializer : opts.serializer();
    return new ConversationalResult(ops.askBlocking(state, prompt, opts.toCore(model, credential)), serializer);
  }

  /**
   * Pauses this chat, with default options.
   *
   * @see #pause(ConversationalPauseOptions)
   */
  public ConversationalMetaData pause() {
    return pause(pauseOptions());
  }

  /**
   * Pauses this chat. The query service saves it until it is resumed, or expires.
   * <p>
   * The query service may use the model to summarize the conversation first; see {@link ConversationalPauseOptions#summarize}.
   * <p>
   * Pausing and resuming have server prerequisites, including the server edition and metadata storage;
   * see the Couchbase Server documentation.
   *
   * @throws ConversationalChatCurrentlyUnavailableException if the chat is not live on a query node the SDK can route it to.
   * @throws InvalidArgumentException if this chat has been ended.
   * @throws FeatureNotAvailableException if the cluster does not support chats.
   */
  public ConversationalMetaData pause(ConversationalPauseOptions options) {
    notNull(options, "ConversationalPauseOptions");
    return new ConversationalMetaData(ops.pauseBlocking(state, options.build().toCore(model, credential)));
  }

  /**
   * Resumes this chat, with default options.
   *
   * @see #resume(ConversationalResumeOptions)
   */
  public ConversationalMetaData resume() {
    return resume(resumeOptions());
  }

  /**
   * Resumes a paused chat, making it live on a query node.
   * <p>
   * This may be called even if the chat is thought to be live, since the SDK's routing information may be out of date.
   * <p>
   * Pausing and resuming have server prerequisites, including the server edition and metadata storage;
   * see the Couchbase Server documentation.
   *
   * @throws InvalidArgumentException if this chat has been ended.
   * @throws FeatureNotAvailableException if the cluster does not support chats.
   */
  public ConversationalMetaData resume(ConversationalResumeOptions options) {
    notNull(options, "ConversationalResumeOptions");
    return new ConversationalMetaData(ops.resumeBlocking(state, options.build().commonOptions()));
  }

  /**
   * Ends this chat, with default options.
   *
   * @see #end(ConversationalEndOptions)
   */
  public ConversationalMetaData end() {
    return end(endOptions());
  }

  /**
   * Ends this live chat.
   * <p>
   * This does not delete a paused chat; resume it first.
   * <p>
   * After this succeeds, further operations on this object, including {@link #handle()}, fail with
   * {@link InvalidArgumentException}. A previously saved handle can still be attached, but cannot continue the chat.
   *
   * @throws ConversationalChatCurrentlyUnavailableException if the chat is not live on a query node the SDK can route it to.
   * @throws InvalidArgumentException if this chat has already been ended.
   * @throws FeatureNotAvailableException if the cluster does not support chats.
   */
  public ConversationalMetaData end(ConversationalEndOptions options) {
    notNull(options, "ConversationalEndOptions");
    return new ConversationalMetaData(ops.endBlocking(state, options.build().commonOptions()));
  }

  /**
   * Returns a snapshot of this chat's handle, which can be saved and later used to continue the chat.
   * <p>
   * Since the handle is a snapshot, save an updated one after {@link #pause()} or {@link #resume()}.
   *
   * @throws InvalidArgumentException if this chat has been ended.
   */
  public ConversationalQueryChatHandle handle() {
    return ConversationalQueryChatHandle.snapshot(state);
  }

  @Override
  public String toString() {
    return "ConversationalQueryChat{" +
      "state=" + state +
      ", model=" + model +
      ", credential=" + credential +
      '}';
  }
}

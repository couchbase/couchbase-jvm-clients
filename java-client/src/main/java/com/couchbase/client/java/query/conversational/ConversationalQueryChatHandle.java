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
import com.couchbase.client.core.deps.com.fasterxml.jackson.databind.DeserializationFeature;
import com.couchbase.client.core.deps.com.fasterxml.jackson.databind.JsonNode;
import com.couchbase.client.core.deps.com.fasterxml.jackson.databind.node.ObjectNode;
import com.couchbase.client.core.error.InvalidArgumentException;
import com.couchbase.client.core.json.Mapper;
import org.jspecify.annotations.Nullable;

import java.util.Objects;

import static com.couchbase.client.core.util.Validators.notNull;
import static java.util.Objects.requireNonNull;

/**
 * An immutable, serializable snapshot of the client-side state needed to continue a chat:
 * the chat ID, and the query node the chat's operations are routed to.
 * <p>
 * Save a handle with {@link #toJson()}, restore it with {@link #fromJson(String)}, and continue the chat with
 * {@link ConversationalQuery#attachChat}. Since a handle is a snapshot, save an updated one after
 * {@link ConversationalQuery#beginChat beginChat}, {@link ConversationalQueryChat#pause pause}, or {@link ConversationalQueryChat#resume resume}.
 * <p>
 * A handle does not include the chat's model configuration or credential. Supply them again when attaching the chat.
 * <p>
 * A handle must be used with the same Couchbase cluster where the chat was created. The SDK does not check this.
 */
@Stability.Volatile
public final class ConversationalQueryChatHandle {
  private static final String CHAT_ID = "chatId";
  private static final String OWNER = "owner";

  private final String chatId;
  private final @Nullable String owner;

  private ConversationalQueryChatHandle(
    String chatId,
    @Nullable String owner
  ) {
    this.chatId = requireNonNull(chatId);
    this.owner = owner;
  }

  static ConversationalQueryChatHandle snapshot(CoreChatState state) {
    if (state.closed()) {
      throw InvalidArgumentException.fromMessage("This chat has been ended, so it has no handle.");
    }
    return new ConversationalQueryChatHandle(state.chatId(), state.owner());
  }

  CoreChatState toCoreChatState() {
    return new CoreChatState(chatId, owner);
  }

  /**
   * Returns the JSON form of this handle, which can be restored with {@link #fromJson(String)}.
   */
  public String toJson() {
    ObjectNode node = Mapper.createObjectNode();
    node.put(CHAT_ID, chatId);
    node.put(OWNER, owner);
    return node.toString();
  }

  /**
   * Restores a handle from the JSON returned by {@link #toJson()}.
   * <p>
   * This is a local operation, and performs no server I/O.
   *
   * @throws InvalidArgumentException if the JSON is not a valid chat handle.
   */
  public static ConversationalQueryChatHandle fromJson(String json) {
    notNull(json, "JSON");

    JsonNode node;
    try {
      node = Mapper.reader().with(DeserializationFeature.FAIL_ON_TRAILING_TOKENS).readTree(json);
    } catch (Exception e) {
      throw new InvalidArgumentException("Chat handle is not valid JSON.", e, null);
    }

    // Unrecognized fields are ignored.
    JsonNode chatId = node.get(CHAT_ID);
    JsonNode owner = node.get(OWNER);
    if (!node.isObject()
      || chatId == null || !chatId.isTextual() || chatId.textValue().isEmpty()
      || owner == null || !(owner.isTextual() || owner.isNull())) {
      throw InvalidArgumentException.fromMessage("Malformed chat handle; expected a JSON object with a non-empty string '" + CHAT_ID + "' and a string or null '" + OWNER + "'.");
    }

    return new ConversationalQueryChatHandle(chatId.textValue(), owner.isNull() ? null : owner.textValue());
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    ConversationalQueryChatHandle that = (ConversationalQueryChatHandle) o;
    return chatId.equals(that.chatId) && Objects.equals(owner, that.owner);
  }

  @Override
  public int hashCode() {
    return Objects.hash(chatId, owner);
  }

  @Override
  public String toString() {
    return "ConversationalQueryChatHandle" + toJson();
  }
}

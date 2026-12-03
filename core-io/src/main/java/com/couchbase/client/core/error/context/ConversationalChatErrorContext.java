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

package com.couchbase.client.core.error.context;

import com.couchbase.client.core.annotation.Stability;
import org.jspecify.annotations.Nullable;

import java.util.Map;
import java.util.Optional;

import static java.util.Objects.requireNonNull;

/**
 * Error context for a conversational query chat operation.
 */
@Stability.Uncommitted
public class ConversationalChatErrorContext extends ErrorContext {
  private final String chatId;
  private final @Nullable String owner;
  private final String operation;
  private final @Nullable QueryErrorContext queryErrorContext;

  @Stability.Internal
  public ConversationalChatErrorContext(
    String chatId,
    @Nullable String owner,
    String operation,
    @Nullable QueryErrorContext queryErrorContext
  ) {
    super(queryErrorContext == null ? null : queryErrorContext.responseStatus());
    this.chatId = requireNonNull(chatId);
    this.owner = owner;
    this.operation = requireNonNull(operation);
    this.queryErrorContext = queryErrorContext;
  }

  /**
   * The id of the chat.
   */
  public String chatId() {
    return chatId;
  }

  /**
   * The node UUID of the query node the chat was routed to, if the SDK retained one.
   */
  public Optional<String> owner() {
    return Optional.ofNullable(owner);
  }

  /**
   * The chat operation that failed; for example, "ask".
   */
  public String operation() {
    return operation;
  }

  /**
   * The error context of the query response, if the query service returned an error.
   */
  public Optional<QueryErrorContext> queryErrorContext() {
    return Optional.ofNullable(queryErrorContext);
  }

  @Override
  public void injectExportableParams(Map<String, Object> input) {
    if (queryErrorContext != null) {
      queryErrorContext.injectExportableParams(input);
    } else {
      super.injectExportableParams(input);
    }
    input.put("chatId", chatId);
    if (owner != null) {
      input.put("owner", owner);
    }
    input.put("operation", operation);
  }
}

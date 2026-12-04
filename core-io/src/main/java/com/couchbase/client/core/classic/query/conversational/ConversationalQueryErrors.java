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

package com.couchbase.client.core.classic.query.conversational;

import com.couchbase.client.core.annotation.Stability;
import com.couchbase.client.core.cnc.Context;
import com.couchbase.client.core.error.AmbiguousTimeoutException;
import com.couchbase.client.core.error.AuthenticationFailureException;
import com.couchbase.client.core.error.ConversationalChatCurrentlyUnavailableException;
import com.couchbase.client.core.error.CouchbaseException;
import com.couchbase.client.core.error.ErrorCodeAndMessage;
import com.couchbase.client.core.error.FeatureNotAvailableException;
import com.couchbase.client.core.error.InvalidArgumentException;
import com.couchbase.client.core.error.RateLimitedException;
import com.couchbase.client.core.error.UnambiguousTimeoutException;
import com.couchbase.client.core.error.context.CancellationErrorContext;
import com.couchbase.client.core.error.context.ConversationalChatErrorContext;
import com.couchbase.client.core.error.context.QueryErrorContext;
import org.jspecify.annotations.Nullable;

@Stability.Internal
public class ConversationalQueryErrors {
  // Query error codes that SDK-RFC 0086 gives specific handling.
  public static final int REQUEST_TIMEOUT = 1080;
  public static final int NATURAL_LANGUAGE_QUEUE_FULL = 19220;
  public static final int NATURAL_LANGUAGE_ADMISSION_TIMEOUT = 19221;
  public static final int NATURAL_LANGUAGE_DISABLED = 19222;
  public static final int MODEL_NAME_WITHOUT_PROVIDER = 19226;
  public static final int MODEL_PROVIDER_NOT_SUPPORTED = 19228;
  public static final int CHAT_NOT_LIVE = 19236;
  public static final int CHAT_NO_LIVE_SLOTS = 19240;
  public static final int CHAT_OWNERSHIP_CHECK_FAILED = 19241;
  public static final int CHAT_RESUME_FAILED = 19243;
  public static final int CHAT_INVALID_INACTIVITY_TIMEOUT = 19246;
  public static final int CHAT_ALREADY_LIVE = 19255;
  public static final int MODEL_PROVIDER_OR_NAME_MISSING = 19257;

  private ConversationalQueryErrors() {
  }

  /**
   * Remaps errors returned by the query service, per the SDK-RFC.  Any other error is returned unchanged.
   *
   * @param chat The chat and operation, if this is ASK, PAUSE or END.  Otherwise null.
   * @param idempotent Whether the operation is idempotent; only the one-shot query is.
   */
  static Throwable remap(
    Throwable err,
    @Nullable ChatOperation chat,
    boolean idempotent
  ) {
    QueryErrorContext errorContext = serverErrorContext(err);
    if (errorContext != null) {
      // The first top-level error determines the handling.
      ErrorCodeAndMessage first = errorContext.errors().get(0);

      // Per the RFC, a timeout reported by the query service is handled like an SDK timeout after dispatch,
      // which is ambiguous for a non-idempotent operation.
      if (first.code() == REQUEST_TIMEOUT && !idempotent && err instanceof UnambiguousTimeoutException) {
        return new AmbiguousTimeoutException(err.getMessage(), ((UnambiguousTimeoutException) err).context());
      }

      CouchbaseException mapped = toThrowable(first, errorContext, chat);
      if (mapped != null) {
        return mapped;
      }
    }
    return err;
  }

  /**
   * Returns the error context if the error is from a query service response containing errors, else null.
   * <p>
   * This includes a timeout reported by the query service, which counts as a returned response for routing.
   */
  static @Nullable QueryErrorContext serverErrorContext(Throwable err) {
    if (err instanceof CouchbaseException) {
      Context ctx = ((CouchbaseException) err).context();
      if (ctx instanceof CancellationErrorContext) {
        // A timeout reported by the query service wraps the response's error context.
        ctx = ((CancellationErrorContext) ctx).context();
      }
      if (ctx instanceof QueryErrorContext && !((QueryErrorContext) ctx).errors().isEmpty()) {
        return (QueryErrorContext) ctx;
      }
    }
    return null;
  }

  private static @Nullable CouchbaseException toThrowable(
    ErrorCodeAndMessage error,
    QueryErrorContext errorContext,
    @Nullable ChatOperation chat
  ) {
    int code = error.code();

    // We need the reason code for this potential error:
    // {"code":19243,"msg":"Resume failed: %s","reason":{"_level":"exception","caller":"nlquery:527","code":19240,"key":"natural.service_natural_request_chat","message":"The cache for active chat sessions is full, cannot start a new chat session at the moment"}}
    int reasonCode = error.reason() != null && error.reason().get("code") instanceof Number
      ? ((Number) error.reason().get("code")).intValue()
      : 0;

    if (code == NATURAL_LANGUAGE_QUEUE_FULL
        || code == NATURAL_LANGUAGE_ADMISSION_TIMEOUT
        || code == CHAT_NO_LIVE_SLOTS
        || (code == CHAT_RESUME_FAILED && reasonCode == CHAT_NO_LIVE_SLOTS)) {
      return new RateLimitedException(errorContext);
    } else if (code == NATURAL_LANGUAGE_DISABLED) {
      return new FeatureNotAvailableException("Natural-language processing is disabled on the query node", errorContext);
    } else if (code == MODEL_NAME_WITHOUT_PROVIDER) {
      return new InvalidArgumentException("A model name was supplied without a model provider", null, errorContext);
    } else if (code == MODEL_PROVIDER_NOT_SUPPORTED) {
      return new InvalidArgumentException("The model provider is not supported", null, errorContext);
    } else if (code == CHAT_INVALID_INACTIVITY_TIMEOUT) {
      return new InvalidArgumentException("The chat inactivity timeout is invalid", null, errorContext);
    } else if (code == MODEL_PROVIDER_OR_NAME_MISSING) {
      return new InvalidArgumentException("The model provider or model name is missing", null, errorContext);
    } else if (code == CHAT_NOT_LIVE && chat != null) {
      return new ConversationalChatCurrentlyUnavailableException("The query node has no live chat with this id",
          chat.errorContext(errorContext));
    } else if (code == CHAT_OWNERSHIP_CHECK_FAILED) {
      return new AuthenticationFailureException("Failed the chat ownership check (this can indicate that the chat was created by one Couchbase user, and another user is trying to interact with it)", errorContext, null);
    }
    // Per RFC, CHAT_RESUME_FAILED and CHAT_ALREADY_LIVE are explicitly not handled specially here.
    return null;
  }

  /**
   * Identifies an ASK, PAUSE or END operation, for error reporting.
   */
  static class ChatOperation {
    private final String chatId;
    private final @Nullable String owner;
    private final String operation;

    ChatOperation(String chatId, @Nullable String owner, String operation) {
      this.chatId = chatId;
      this.owner = owner;
      this.operation = operation;
    }

    ConversationalChatErrorContext errorContext(@Nullable QueryErrorContext queryErrorContext) {
      return new ConversationalChatErrorContext(chatId, owner, operation, queryErrorContext);
    }
  }
}

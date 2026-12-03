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

import com.couchbase.client.core.classic.query.conversational.ConversationalQueryErrors.ChatOperation;
import com.couchbase.client.core.error.AmbiguousTimeoutException;
import com.couchbase.client.core.error.ConversationalChatCurrentlyUnavailableException;
import com.couchbase.client.core.error.CouchbaseException;
import com.couchbase.client.core.error.ErrorCodeAndMessage;
import com.couchbase.client.core.error.InvalidArgumentException;
import com.couchbase.client.core.error.RateLimitedException;
import com.couchbase.client.core.error.UnambiguousTimeoutException;
import com.couchbase.client.core.error.context.CancellationErrorContext;
import com.couchbase.client.core.error.context.QueryErrorContext;
import org.junit.jupiter.api.Test;

import static com.couchbase.client.core.util.CbCollections.listOf;
import static com.couchbase.client.core.util.CbCollections.mapOf;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;

class ConversationalQueryErrorsTest {
  private static final ChatOperation ASK = new ChatOperation("chat-1", "node-1", "ask");

  private static CouchbaseException serverError(int code) {
    return serverError(new ErrorCodeAndMessage(code, "msg", false, null));
  }

  private static CouchbaseException serverError(ErrorCodeAndMessage error) {
    return new CouchbaseException("server error", new QueryErrorContext(null, listOf(error), 200));
  }

  // How the query response parser reports a timeout from the query service.
  static UnambiguousTimeoutException queryServiceTimeout() {
    QueryErrorContext errorContext = new QueryErrorContext(null,
      listOf(new ErrorCodeAndMessage(ConversationalQueryErrors.REQUEST_TIMEOUT, "Timeout 1m0s exceeded", false, null)), 200);
    return new UnambiguousTimeoutException("Query timed out while streaming/receiving rows",
      new CancellationErrorContext(errorContext));
  }

  @Test
  void invalidArgumentCodes() {
    for (int code : new int[]{19226, 19228, 19246, 19257}) {
      Throwable mapped = ConversationalQueryErrors.remap(serverError(code), null, false);
      assertInstanceOf(InvalidArgumentException.class, mapped, Integer.toString(code));
      assertInstanceOf(QueryErrorContext.class, ((CouchbaseException) mapped).context());
    }
  }

  @Test
  void chatNotLiveMapsOnlyForChatOperations() {
    CouchbaseException err = serverError(ConversationalQueryErrors.CHAT_NOT_LIVE);
    assertSame(err, ConversationalQueryErrors.remap(err, null, false));

    ConversationalChatCurrentlyUnavailableException mapped = assertInstanceOf(
      ConversationalChatCurrentlyUnavailableException.class,
      ConversationalQueryErrors.remap(err, ASK, false)
    );
    assertEquals("chat-1", mapped.context().chatId());
    assertEquals("node-1", mapped.context().owner().get());
    assertEquals("ask", mapped.context().operation());
    assertEquals(ConversationalQueryErrors.CHAT_NOT_LIVE, mapped.context().queryErrorContext().get().errors().get(0).code());
  }

  @Test
  void resumeFailedWithNestedNoSlotsIsRateLimited() {
    ErrorCodeAndMessage error = new ErrorCodeAndMessage(ConversationalQueryErrors.CHAT_RESUME_FAILED, "msg", false,
      mapOf("code", ConversationalQueryErrors.CHAT_NO_LIVE_SLOTS));
    assertInstanceOf(RateLimitedException.class, ConversationalQueryErrors.remap(serverError(error), null, false));
  }

  @Test
  void unmappedCodesAreUnchanged() {
    CouchbaseException err = serverError(ConversationalQueryErrors.CHAT_ALREADY_LIVE);
    assertSame(err, ConversationalQueryErrors.remap(err, null, false));
  }

  @Test
  void queryServiceTimeoutIsAServerResponse() {
    QueryErrorContext ctx = ConversationalQueryErrors.serverErrorContext(queryServiceTimeout());
    assertNotNull(ctx);
    assertEquals(ConversationalQueryErrors.REQUEST_TIMEOUT, ctx.errors().get(0).code());
  }

  @Test
  void queryServiceTimeoutIsAmbiguousForNonIdempotentOperations() {
    UnambiguousTimeoutException err = queryServiceTimeout();

    AmbiguousTimeoutException forBegin = assertInstanceOf(AmbiguousTimeoutException.class,
      ConversationalQueryErrors.remap(err, null, false));
    assertSame(err.context(), forBegin.context());

    assertInstanceOf(AmbiguousTimeoutException.class, ConversationalQueryErrors.remap(err, ASK, false));
  }

  @Test
  void queryServiceTimeoutIsUnchangedForIdempotentOperations() {
    UnambiguousTimeoutException err = queryServiceTimeout();
    assertSame(err, ConversationalQueryErrors.remap(err, null, true));
  }

  @Test
  void sdkTimeoutWithoutServerResponseIsUnchanged() {
    UnambiguousTimeoutException err = new UnambiguousTimeoutException("Timed out while selecting a query node", null);
    assertNull(ConversationalQueryErrors.serverErrorContext(err));
    assertSame(err, ConversationalQueryErrors.remap(err, ASK, false));
  }
}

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

import com.couchbase.client.core.api.query.CoreChatState;
import com.couchbase.client.core.error.CouchbaseException;
import com.couchbase.client.core.error.ErrorCodeAndMessage;
import com.couchbase.client.core.error.RequestCanceledException;
import com.couchbase.client.core.error.context.QueryErrorContext;
import com.couchbase.client.core.msg.CancellationReason;
import org.junit.jupiter.api.Test;

import static com.couchbase.client.core.classic.query.conversational.ClassicCoreConversationalQueryOps.updateOwnerAfterFailedResume;
import static com.couchbase.client.core.classic.query.conversational.ConversationalQueryErrorsTest.queryServiceTimeout;
import static com.couchbase.client.core.util.CbCollections.listOf;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

/**
 * The RFC's routing rules for a RESUME that did not succeed.
 */
class ResumeRoutingTest {
  private static final String RETAINED = "retained-node";
  private static final String SELECTED = "selected-node";

  private static CouchbaseException serverError(int code) {
    return new CouchbaseException("server error",
      new QueryErrorContext(null, listOf(new ErrorCodeAndMessage(code, "msg", false, null)), 200));
  }

  @Test
  void queryServiceTimeoutLeavesOwnerUnchanged() {
    CoreChatState chat = new CoreChatState("chat-1", null);
    updateOwnerAfterFailedResume(chat, queryServiceTimeout(), true, SELECTED, false);
    assertNull(chat.owner());
  }

  @Test
  void unknownOutcomeAfterDispatchMovesOwner() {
    CoreChatState chat = new CoreChatState("chat-1", null);
    updateOwnerAfterFailedResume(chat, new RequestCanceledException("canceled", CancellationReason.STOPPED_LISTENING, null),
      true, SELECTED, false);
    assertEquals(SELECTED, chat.owner());
  }

  @Test
  void failureBeforeDispatchLeavesOwnerUnchanged() {
    CoreChatState chat = new CoreChatState("chat-1", RETAINED);
    updateOwnerAfterFailedResume(chat, new RequestCanceledException("canceled", CancellationReason.STOPPED_LISTENING, null),
      false, SELECTED, false);
    assertEquals(RETAINED, chat.owner());
  }

  @Test
  void chatAlreadyLiveMovesOwner() {
    CoreChatState chat = new CoreChatState("chat-1", RETAINED);
    updateOwnerAfterFailedResume(chat, serverError(ConversationalQueryErrors.CHAT_ALREADY_LIVE), true, SELECTED, false);
    assertEquals(SELECTED, chat.owner());
  }

  @Test
  void resumeFailedOnRetainedOwnerClearsOwner() {
    CoreChatState chat = new CoreChatState("chat-1", RETAINED);
    updateOwnerAfterFailedResume(chat, serverError(ConversationalQueryErrors.CHAT_RESUME_FAILED), true, RETAINED, true);
    assertNull(chat.owner());
  }

  @Test
  void resumeFailedOnOtherNodeLeavesOwnerUnchanged() {
    CoreChatState chat = new CoreChatState("chat-1", null);
    updateOwnerAfterFailedResume(chat, serverError(ConversationalQueryErrors.CHAT_RESUME_FAILED), true, SELECTED, false);
    assertNull(chat.owner());
  }
}

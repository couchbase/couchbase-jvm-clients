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

package com.couchbase.client.core.error;

import com.couchbase.client.core.error.context.ConversationalChatErrorContext;

/**
 * Raised when an operation on a conversational query chat cannot reach a query node where the chat is live.
 * <p>
 * This happens if the SDK has no routing information for the chat (for example, after the chat was paused),
 * the query node that owns the chat is no longer in the cluster configuration,
 * or the query service reports that it has no live chat with that id.
 * <p>
 * This does not mean the chat has ended or expired.
 * A paused chat can be continued by resuming it.
 */
public class ConversationalChatCurrentlyUnavailableException extends CouchbaseException {

  public ConversationalChatCurrentlyUnavailableException(String message, ConversationalChatErrorContext ctx) {
    super(message, ctx);
  }

  @Override
  public ConversationalChatErrorContext context() {
    return (ConversationalChatErrorContext) super.context();
  }
}

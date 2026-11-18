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

package com.couchbase.client.performer.core.conversational;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.BiConsumer;
import java.util.function.Supplier;

/**
 * Conversational Query chats, keyed by the driver's chat_ref.
 * <p>
 * The protocol lets the performer assume that a missing or reused chat_ref is a driver bug.
 * <p>
 * This doesn't depend on any SDK, so each performer can use it with its own chat type.
 *
 * @param <C> The SDK's chat type.
 */
public class ChatRegistry<C> {
  private static final Logger logger = LoggerFactory.getLogger(ChatRegistry.class);

  /**
   * How long {@link #endAll} waits for each chat to end.
   */
  public static final Duration END_ON_CLOSE_TIMEOUT = Duration.ofSeconds(5);

  private final ConcurrentHashMap<String, C> chats = new ConcurrentHashMap<>();

  /**
   * Every chat_ref in {@link #chats}, plus any whose chat is being created.
   */
  private final Set<String> reservedChatRefs = ConcurrentHashMap.newKeySet();

  /**
   * Creates a chat and stores it under chatRef.
   * <p>
   * The chat_ref is reserved before calling {@code create}, so a driver bug (including concurrent use of the same
   * chat_ref) doesn't leave an untracked chat on the server.
   *
   * @param create Begins or attaches the chat.
   * @return The new chat.
   * @throws IllegalArgumentException if a chat is already stored under chatRef.
   */
  public C add(
    String chatRef,
    Supplier<C> create
  ) {
    if (!reservedChatRefs.add(chatRef)) {
      throw new IllegalArgumentException("Driver bug: a chat is already stored for chat_ref " + chatRef);
    }
    try {
      C chat = create.get();
      chats.put(chatRef, chat);
      return chat;
    } catch (Throwable t) {
      reservedChatRefs.remove(chatRef);
      throw t;
    }
  }

  /**
   * @throws IllegalArgumentException if no chat is stored under chatRef.
   */
  public C get(String chatRef) {
    C chat = chats.get(chatRef);
    if (chat == null) {
      throw new IllegalArgumentException("Driver bug: no chat stored for chat_ref " + chatRef);
    }
    return chat;
  }

  /**
   * Tries to end each stored chat, then forgets them all.
   * <p>
   * This stops tests leaving live chats on the query nodes until their inactivity timeout.
   * Failures are expected and ignored: the test may have ended the chat already, and a paused chat can't be ended
   * without resuming it first.
   *
   * @param end Ends one chat, with the given timeout.
   */
  public void endAll(BiConsumer<C, Duration> end) {
    // Removes each chat before ending it, so a chat added meanwhile is either ended or left stored, never forgotten.
    while (!chats.isEmpty()) {
      for (String chatRef : chats.keySet()) {
        C chat = chats.remove(chatRef);
        if (chat == null) {
          continue;
        }
        reservedChatRefs.remove(chatRef);
        try {
          end.accept(chat, END_ON_CLOSE_TIMEOUT);
          logger.info("Ended conversational query chat {} on close", chatRef);
        } catch (RuntimeException e) {
          logger.debug("Did not end conversational query chat {} on close: {}", chatRef, e.toString());
        }
      }
    }
  }
}

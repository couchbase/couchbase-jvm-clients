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

package com.couchbase.client.kotlin.query.conversational

import com.couchbase.client.core.api.query.CoreChatState
import com.couchbase.client.core.deps.com.fasterxml.jackson.databind.DeserializationFeature
import com.couchbase.client.core.deps.com.fasterxml.jackson.databind.JsonNode
import com.couchbase.client.core.error.InvalidArgumentException
import com.couchbase.client.core.json.Mapper
import com.couchbase.client.kotlin.annotations.VolatileCouchbaseApi

/**
 * An immutable, serializable snapshot of the client-side state needed to continue a chat:
 * the chat ID, and the query node the chat's operations are routed to.
 *
 * Save a handle with [toJson], restore it with [fromJson], and continue the chat with
 * [ConversationalQuery.attachChat]. Since a handle is a snapshot, save an updated one after
 * [ConversationalQuery.beginChat], [ConversationalQueryChat.pause], or [ConversationalQueryChat.resume].
 *
 * A handle does not include the chat's model configuration or credential. Supply them again when attaching the chat.
 *
 * A handle must be used with the same Couchbase cluster where the chat was created. The SDK does not check this.
 */
@VolatileCouchbaseApi
public class ConversationalQueryChatHandle private constructor(
    private val chatId: String,
    private val owner: String?,
) {
    /**
     * Returns the JSON form of this handle, which can be restored with [fromJson].
     */
    public fun toJson(): String {
        val node = Mapper.createObjectNode()
        node.put(CHAT_ID, chatId)
        node.put(OWNER, owner)
        return node.toString()
    }

    internal fun toCoreChatState(): CoreChatState = CoreChatState(chatId, owner)

    override fun equals(other: Any?): Boolean {
        if (this === other) return true
        if (other !is ConversationalQueryChatHandle) return false
        return chatId == other.chatId && owner == other.owner
    }

    override fun hashCode(): Int = 31 * chatId.hashCode() + (owner?.hashCode() ?: 0)

    override fun toString(): String = "ConversationalQueryChatHandle${toJson()}"

    public companion object {
        private const val CHAT_ID = "chatId"
        private const val OWNER = "owner"

        /**
         * Restores a handle from the JSON returned by [toJson].
         *
         * This is a local operation, and performs no server I/O.
         *
         * @throws InvalidArgumentException if the JSON is not a valid chat handle.
         */
        public fun fromJson(json: String): ConversationalQueryChatHandle {
            val node: JsonNode = try {
                Mapper.reader().with(DeserializationFeature.FAIL_ON_TRAILING_TOKENS).readTree(json)
            } catch (e: Exception) {
                throw InvalidArgumentException("Chat handle is not valid JSON.", e, null)
            }

            // Unrecognized fields are ignored.
            val chatId = node.get(CHAT_ID)
            val owner = node.get(OWNER)
            if (!node.isObject
                || chatId == null || !chatId.isTextual || chatId.textValue().isEmpty()
                || owner == null || !(owner.isTextual || owner.isNull)
            ) {
                throw InvalidArgumentException.fromMessage(
                    "Malformed chat handle; expected a JSON object with a non-empty string '$CHAT_ID' and a string or null '$OWNER'."
                )
            }
            return ConversationalQueryChatHandle(chatId.textValue(), if (owner.isNull) null else owner.textValue())
        }

        internal fun snapshot(state: CoreChatState): ConversationalQueryChatHandle {
            if (state.closed()) {
                throw InvalidArgumentException.fromMessage("This chat has been ended, so it has no handle.")
            }
            return ConversationalQueryChatHandle(state.chatId(), state.owner())
        }
    }
}

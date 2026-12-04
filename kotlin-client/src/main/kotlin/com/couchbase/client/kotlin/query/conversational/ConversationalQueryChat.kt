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
import com.couchbase.client.core.api.query.CoreConversationalQueryOps
import com.couchbase.client.core.api.query.CoreModelCredential
import com.couchbase.client.core.api.query.CoreModelOptions
import com.couchbase.client.core.error.ConversationalChatCurrentlyUnavailableException
import com.couchbase.client.core.error.FeatureNotAvailableException
import com.couchbase.client.core.error.InvalidArgumentException
import com.couchbase.client.kotlin.CommonOptions
import com.couchbase.client.kotlin.annotations.VolatileCouchbaseApi
import com.couchbase.client.kotlin.await
import com.couchbase.client.kotlin.codec.JsonSerializer
import com.couchbase.client.kotlin.query.QueryProfile
import com.couchbase.client.kotlin.query.QueryScanConsistency
import com.couchbase.client.kotlin.query.conversational.internal.CoreConversationalQueryOptions
import com.couchbase.client.kotlin.query.conversational.internal.CorePauseOptions

/**
 * A multi-turn conversational query chat.
 *
 * Created by [ConversationalQuery.beginChat] or [ConversationalQuery.attachChat].
 *
 * A live chat exists only on one query node, so the SDK routes the chat's operations to that node.
 * If the SDK has no node for the chat (for example, after [pause]), the node is no longer in the cluster,
 * or the node no longer has the chat, operations fail with [ConversationalChatCurrentlyUnavailableException].
 * That does not mean the chat has ended: a paused chat can be continued with [resume].
 * However, do not blindly repeat an operation whose outcome is unknown, such as one that timed out.
 * If chats are not supported (for example, with Capella Private Link, or if the cluster lacks the capability),
 * operations fail with [FeatureNotAvailableException] instead.
 *
 * To continue a chat elsewhere, for example in a later application request, save its [handle]
 * and use [ConversationalQuery.attachChat].
 *
 * The chat's model configuration and credential are fixed when this object is created.
 * To use different ones with the same chat, create a new object with `attachChat(chat.handle(), ...)`.
 * With a [ConversationalModelCredential.capella] credential, if a chat operation that uses the model sends neither
 * a model provider nor a model name, the query service may reuse the chat's previous provider and model.
 *
 * This object is thread-safe, but concurrent operations may run in any order. Applications must make sure that
 * [pause], [resume] and [end] do not overlap for the same chat, including across `ConversationalQueryChat`
 * objects for the same chat, and any other operations whose order matters.
 */
@VolatileCouchbaseApi
public class ConversationalQueryChat internal constructor(
    private val ops: CoreConversationalQueryOps,
    private val state: CoreChatState,
    private val model: CoreModelOptions?,
    private val credential: CoreModelCredential?,
    private val defaultSerializer: JsonSerializer,
) {
    /**
     * Sends a prompt as the next turn of this chat.
     *
     * The query service generates a statement from the prompt, and executes it unless that is disabled
     * with the [execute] parameter.
     *
     * A null optional parameter is not sent, so the query service uses its default.
     *
     * @param prompt The natural-language prompt.
     * @param hint Additional guidance for the model.
     * @param execute Whether the query service should execute the generated statement.
     * The query service's default is true. True does not guarantee execution; to find out whether the statement
     * was executed, set [metrics] to true and check [ConversationalMetadata.generatedStatementExecuted].
     * @param output The kind of statement to generate.
     * @param consistency Scan consistency for executing the generated statement.
     * @param raw Additional request parameters, sent as-is.
     * @param serializer For converting the [raw] values to JSON, and the default for reading rows.
     * Defaults to the cluster's JSON serializer.
     * @return the generated statement, if any, and any rows from executing it.
     * @throws ConversationalChatCurrentlyUnavailableException if the chat is not live on a query node
     * the SDK can route it to.
     * @throws InvalidArgumentException if this chat has been ended.
     * @throws FeatureNotAvailableException if chats are not supported, for example with Capella Private Link.
     */
    public suspend fun ask(
        prompt: String,
        common: CommonOptions = CommonOptions.Default,
        hint: String? = null,
        execute: Boolean? = null,
        output: ConversationalOutput? = null,
        consistency: QueryScanConsistency? = null,
        useReplica: Boolean? = null,
        clientContextId: String? = null,
        metrics: Boolean = false,
        profile: QueryProfile? = null,
        raw: Map<String, Any?> = emptyMap(),
        serializer: JsonSerializer? = null,
    ): ConversationalResult {
        val actualSerializer = serializer ?: defaultSerializer
        val options = CoreConversationalQueryOptions(
            common = common,
            model = model,
            credential = credential,
            hint = hint,
            execute = execute,
            output = output,
            useKnowledge = null, // not supported on ASK
            consistency = consistency,
            useReplica = useReplica,
            clientContextId = clientContextId,
            metrics = metrics,
            profile = profile,
            raw = raw,
            serializer = actualSerializer,
        )
        return ConversationalResult(ops.askAsync(state, prompt, options).await(), actualSerializer)
    }

    /**
     * Pauses this chat. The query service saves it until it is resumed, or expires.
     *
     * Pausing and resuming have server prerequisites, including the server edition and metadata storage;
     * see the Couchbase Server documentation.
     *
     * @param summarize Whether the query service may use the model to summarize the conversation first.
     * If null, it is not sent, and the query service uses its default.
     * @throws ConversationalChatCurrentlyUnavailableException if the chat is not live on a query node
     * the SDK can route it to.
     * @throws InvalidArgumentException if this chat has been ended.
     * @throws FeatureNotAvailableException if chats are not supported, for example with Capella Private Link.
     */
    public suspend fun pause(
        common: CommonOptions = CommonOptions.Default,
        summarize: Boolean? = null,
    ): ConversationalMetadata {
        val options = CorePauseOptions(common, model, credential, summarize)
        return ConversationalMetadata(ops.pauseAsync(state, options).await())
    }

    /**
     * Resumes a paused chat, making it live on a query node.
     *
     * This may be called even if the chat is thought to be live, since the SDK's routing information
     * may be out of date.
     *
     * Pausing and resuming have server prerequisites, including the server edition and metadata storage;
     * see the Couchbase Server documentation.
     *
     * @throws InvalidArgumentException if this chat has been ended.
     * @throws FeatureNotAvailableException if chats are not supported, for example with Capella Private Link.
     */
    public suspend fun resume(
        common: CommonOptions = CommonOptions.Default,
    ): ConversationalMetadata {
        return ConversationalMetadata(ops.resumeAsync(state, common.toCore()).await())
    }

    /**
     * Ends this live chat.
     *
     * This does not delete a paused chat; resume it first.
     *
     * After this succeeds, further operations on this object, including [handle], fail with
     * [InvalidArgumentException]. A previously saved handle can still be attached, but cannot continue the chat.
     *
     * @throws ConversationalChatCurrentlyUnavailableException if the chat is not live on a query node
     * the SDK can route it to.
     * @throws InvalidArgumentException if this chat has already been ended.
     * @throws FeatureNotAvailableException if chats are not supported, for example with Capella Private Link.
     */
    public suspend fun end(
        common: CommonOptions = CommonOptions.Default,
    ): ConversationalMetadata {
        return ConversationalMetadata(ops.endAsync(state, common.toCore()).await())
    }

    /**
     * Returns a snapshot of this chat's handle, which can be saved and later used to continue the chat.
     *
     * Since the handle is a snapshot, save an updated one after [pause] or [resume].
     *
     * @throws InvalidArgumentException if this chat has been ended.
     */
    public fun handle(): ConversationalQueryChatHandle = ConversationalQueryChatHandle.snapshot(state)

    override fun toString(): String {
        return "ConversationalQueryChat(state=$state, model=$model, credential=$credential)"
    }
}

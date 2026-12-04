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

import com.couchbase.client.core.annotation.SinceCouchbase
import com.couchbase.client.core.api.query.CoreChatState
import com.couchbase.client.core.api.query.CoreConversationalQueryOps
import com.couchbase.client.core.classic.query.conversational.ClassicCoreConversationalQueryOps
import com.couchbase.client.core.error.FeatureNotAvailableException
import com.couchbase.client.core.error.InvalidArgumentException
import com.couchbase.client.kotlin.Cluster
import com.couchbase.client.kotlin.Collection
import com.couchbase.client.kotlin.CommonOptions
import com.couchbase.client.kotlin.Keyspace
import com.couchbase.client.kotlin.annotations.VolatileCouchbaseApi
import com.couchbase.client.kotlin.await
import com.couchbase.client.kotlin.codec.JsonSerializer
import com.couchbase.client.kotlin.query.QueryProfile
import com.couchbase.client.kotlin.query.QueryScanConsistency
import com.couchbase.client.kotlin.query.conversational.internal.CoreBeginChatOptions
import com.couchbase.client.kotlin.query.conversational.internal.CoreConversationalQueryOptions
import com.couchbase.client.kotlin.query.conversational.internal.toCore
import kotlin.time.Duration

/**
 * Conversational query: natural-language prompts that the query service turns into statements, and can execute.
 *
 * Obtained from [Cluster.conversationalQuery].
 *
 * Use [query] for a single, independent prompt, or [beginChat] for a multi-turn [ConversationalQueryChat].
 *
 * Any generated statement runs with the permissions of the cluster's Couchbase credentials.
 * The query service authenticates with the model provider separately, using a [ConversationalModelCredential].
 * Prompts, and information from the chat and from Knowledge entries, may be sent to the model provider.
 *
 * Conversational query is not supported with `couchbase2://` connections; [Cluster.conversationalQuery]
 * fails with [FeatureNotAvailableException]. Chats are also not supported with Capella Private Link.
 *
 * In all methods, a null optional parameter is not sent, so the query service uses its default.
 */
@VolatileCouchbaseApi
@SinceCouchbase("8.5")
public class ConversationalQuery internal constructor(
    private val ops: CoreConversationalQueryOps,
    private val defaultSerializer: JsonSerializer,
) {
    /**
     * Performs a one-shot conversational query.
     *
     * The query service generates a statement from the prompt, and executes it unless that is disabled
     * with the [execute] parameter.
     *
     * @param prompt The natural-language prompt.
     * @param keyspaces The collections the query service may use. Must not be empty.
     * Use [Collection.keyspace] to get the keyspace of a [Collection].
     * @param model The model configuration.
     * @param credential The credential the query service uses to authenticate with the model provider.
     * @param hint Additional guidance for the model.
     * @param execute Whether the query service should execute the generated statement.
     * The query service's default is true. True does not guarantee execution; to find out whether the statement
     * was executed, set [metrics] to true and check [ConversationalMetadata.generatedStatementExecuted].
     * @param output The kind of statement to generate.
     * @param useKnowledge Whether the query service may use the Knowledge entries configured in it.
     * The query service's default is currently false.
     * Knowledge entries are managed with ordinary query statements.
     * Their content may be sent to the model provider, so do not store secrets in them.
     * @param consistency Scan consistency for executing the generated statement.
     * @param raw Additional request parameters, sent as-is.
     * @param serializer For converting the [raw] values and the [model]'s raw values to JSON,
     * and the default for reading rows. Defaults to the cluster's JSON serializer.
     * @return the generated statement, if any, and any rows from executing it.
     * @throws InvalidArgumentException if the arguments are invalid, including if [keyspaces] is empty.
     */
    public suspend fun query(
        prompt: String,
        keyspaces: List<Keyspace>,
        common: CommonOptions = CommonOptions.Default,
        model: ConversationalModelOptions? = null,
        credential: ConversationalModelCredential? = null,
        hint: String? = null,
        execute: Boolean? = null,
        output: ConversationalOutput? = null,
        useKnowledge: Boolean? = null,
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
            model = model?.toCore(actualSerializer),
            credential = credential?.core,
            hint = hint,
            execute = execute,
            output = output,
            useKnowledge = useKnowledge,
            consistency = consistency,
            useReplica = useReplica,
            clientContextId = clientContextId,
            metrics = metrics,
            profile = profile,
            raw = raw,
            serializer = actualSerializer,
        )
        return ConversationalResult(ops.queryAsync(prompt, keyspaces.toCore(), options).await(), actualSerializer)
    }

    /**
     * Begins a new chat, on a query node selected by the SDK.
     *
     * This does not check the model configuration or credential with the model provider.
     * Problems with them are reported by later chat operations.
     *
     * If this is cancelled or times out after the request reaches the query service, the chat may have been created
     * without its ID being returned. The SDK cannot end such a chat; the query service ends it after its
     * inactivity timeout.
     *
     * @param keyspaces The collections the query service may use for the chat. Must not be empty.
     * @param model The model configuration for the returned chat. Not sent by this request.
     * @param credential The model credential for the returned chat. Not sent by this request.
     * @param inactivityTimeout How long the chat may be idle before the query service ends it.
     * Must be positive. Sent as whole seconds, rounded up.
     * The query service's default and minimum are currently one hour.
     * The SDK does not check the minimum; the query service rejects a smaller value,
     * and the SDK then throws [InvalidArgumentException].
     * @param useKnowledge Whether the query service may use the Knowledge entries configured in it,
     * for the whole chat. The query service's default is currently false.
     * Knowledge entries are managed with ordinary query statements.
     * Their content may be sent to the model provider, so do not store secrets in them.
     * @return the new chat.
     * @throws InvalidArgumentException if the arguments are invalid, including if [keyspaces] is empty,
     * if [inactivityTimeout] is not positive, or if the query service rejects the [inactivityTimeout].
     * @throws FeatureNotAvailableException if chats are not supported, for example with Capella Private Link.
     */
    public suspend fun beginChat(
        keyspaces: List<Keyspace>,
        common: CommonOptions = CommonOptions.Default,
        model: ConversationalModelOptions? = null,
        credential: ConversationalModelCredential? = null,
        inactivityTimeout: Duration? = null,
        useKnowledge: Boolean? = null,
    ): ConversationalQueryChat {
        if (inactivityTimeout != null && !inactivityTimeout.isPositive()) {
            throw InvalidArgumentException.fromMessage("Inactivity timeout must be positive, but got $inactivityTimeout")
        }
        // Converted now, so later changes to the model's raw map do not affect the chat.
        val coreModel = model?.toCore(defaultSerializer)
        val options = CoreBeginChatOptions(common, coreModel, credential?.core, inactivityTimeout, useKnowledge)
        val result = ops.beginChatAsync(keyspaces.toCore(), options).await()
        return ConversationalQueryChat(
            ops,
            CoreChatState(result.chatId(), result.ownerNodeUuid()),
            coreModel,
            credential?.core,
            defaultSerializer,
        )
    }

    /**
     * Creates a chat from a saved handle, to continue the chat it represents.
     *
     * This is a local operation, and performs no server I/O. In particular, it does not resume a paused chat;
     * use [ConversationalQueryChat.resume] for that.
     *
     * The returned chat uses only the [model] and [credential] passed here.
     * The handle does not contain them, so supply any that the chat's later operations need;
     * otherwise a later [ConversationalQueryChat.ask] or summarizing [ConversationalQueryChat.pause] may fail.
     * Like [beginChat], this does not check the model configuration or credential with the model provider.
     *
     * This can also be used to change the model configuration or credential of a chat:
     * `attachChat(chat.handle(), model = ...)`. The new [ConversationalQueryChat] and the original one
     * keep their routing information separately.
     *
     * @param handle The handle of the chat to continue.
     * @param model The model configuration for the returned chat.
     * @param credential The model credential for the returned chat.
     * @return the chat.
     * @throws InvalidArgumentException if the model options are not supported with the credential.
     */
    public fun attachChat(
        handle: ConversationalQueryChatHandle,
        model: ConversationalModelOptions? = null,
        credential: ConversationalModelCredential? = null,
    ): ConversationalQueryChat {
        // Converted now, so later changes to the model's raw map do not affect the chat.
        val coreModel = model?.toCore(defaultSerializer)
        ClassicCoreConversationalQueryOps.validateModelInputs(coreModel, credential?.core)
        return ConversationalQueryChat(ops, handle.toCoreChatState(), coreModel, credential?.core, defaultSerializer)
    }
}

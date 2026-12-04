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

package com.couchbase.client.kotlin.query.conversational.internal

import com.couchbase.client.core.CoreKeyspace
import com.couchbase.client.core.api.query.CoreBeginChatOptions
import com.couchbase.client.core.api.query.CoreConversationalQueryOptions
import com.couchbase.client.core.api.query.CoreConversationalQueryOutput
import com.couchbase.client.core.api.query.CoreModelCredential
import com.couchbase.client.core.api.query.CoreModelOptions
import com.couchbase.client.core.api.query.CorePauseOptions
import com.couchbase.client.core.api.query.CoreQueryProfile
import com.couchbase.client.core.api.query.CoreQueryScanConsistency
import com.couchbase.client.core.api.shared.CoreMutationState
import com.couchbase.client.core.deps.com.fasterxml.jackson.databind.JsonNode
import com.couchbase.client.core.deps.com.fasterxml.jackson.databind.node.ObjectNode
import com.couchbase.client.core.endpoint.http.CoreCommonOptions
import com.couchbase.client.core.json.Mapper
import com.couchbase.client.core.util.Validators.notNullOrEmpty
import com.couchbase.client.kotlin.CommonOptions
import com.couchbase.client.kotlin.Keyspace
import com.couchbase.client.kotlin.codec.JsonSerializer
import com.couchbase.client.kotlin.codec.typeRef
import com.couchbase.client.kotlin.query.QueryProfile
import com.couchbase.client.kotlin.query.QueryScanConsistency
import com.couchbase.client.kotlin.query.conversational.ConversationalModelOptions
import com.couchbase.client.kotlin.query.conversational.ConversationalOutput
import kotlin.time.Duration
import kotlin.time.toJavaDuration

internal fun List<Keyspace>.toCore(): List<CoreKeyspace> =
    map {
        // Keyspace allows empty names, but a conversational query keyspace must not have any.
        CoreKeyspace(
            notNullOrEmpty(it.bucket, "Bucket name"),
            notNullOrEmpty(it.scope, "Scope name"),
            notNullOrEmpty(it.collection, "Collection name"),
        )
    }

internal fun ConversationalModelOptions.toCore(serializer: JsonSerializer): CoreModelOptions =
    CoreModelOptions(
        provider,
        name,
        endpoint,
        outputTokenLimit,
        moderation,
        if (raw.isEmpty()) null else serializer.toTree(raw) as ObjectNode,
    )

private fun JsonSerializer.toTree(value: Map<String, Any?>): JsonNode =
    Mapper.decodeIntoTree(serialize(value, typeRef()))

/**
 * Options for a one-shot query, or for ASK (which ignores [useKnowledge]).
 * A null value is not sent.
 */
internal fun CoreConversationalQueryOptions(
    common: CommonOptions,
    model: CoreModelOptions?,
    credential: CoreModelCredential?,
    hint: String?,
    execute: Boolean?,
    output: ConversationalOutput?,
    useKnowledge: Boolean?,
    consistency: QueryScanConsistency?,
    useReplica: Boolean?,
    clientContextId: String?,
    metrics: Boolean,
    profile: QueryProfile?,
    raw: Map<String, Any?>,
    serializer: JsonSerializer,
): CoreConversationalQueryOptions {
    // Converted now, so later changes to the caller's map do not affect the request.
    val coreRaw = if (raw.isEmpty()) null else serializer.toTree(raw)
    val coreCommon = common.toCore()

    return object : CoreConversationalQueryOptions {
        override fun model(): CoreModelOptions? = model
        override fun credential(): CoreModelCredential? = credential
        override fun hint(): String? = hint
        override fun execute(): Boolean? = execute
        override fun output(): CoreConversationalQueryOutput? = output?.core
        override fun useKnowledge(): Boolean? = useKnowledge

        override fun scanConsistency(): CoreQueryScanConsistency? = when (consistency) {
            is QueryScanConsistency.NotBounded -> CoreQueryScanConsistency.NOT_BOUNDED
            is QueryScanConsistency.RequestPlus -> CoreQueryScanConsistency.REQUEST_PLUS
            else -> null // ConsistentWith is handled by the separate consistentWith() accessor
        }

        override fun consistentWith(): CoreMutationState? =
            (consistency as? QueryScanConsistency.ConsistentWith)?.toCore()

        override fun scanWait(): java.time.Duration? = consistency?.scanWait?.toJavaDuration()
        override fun useReplica(): Boolean? = useReplica
        override fun clientContextId(): String? = clientContextId
        override fun metrics(): Boolean = metrics
        override fun profile(): CoreQueryProfile? = profile?.core
        override fun raw(): JsonNode? = coreRaw
        override fun commonOptions(): CoreCommonOptions = coreCommon
    }
}

internal fun CoreBeginChatOptions(
    common: CommonOptions,
    model: CoreModelOptions?,
    credential: CoreModelCredential?,
    inactivityTimeout: Duration?,
    useKnowledge: Boolean?,
): CoreBeginChatOptions {
    val coreCommon = common.toCore()

    return object : CoreBeginChatOptions {
        override fun model(): CoreModelOptions? = model
        override fun credential(): CoreModelCredential? = credential
        override fun inactivityTimeout(): java.time.Duration? = inactivityTimeout?.toJavaDuration()
        override fun useKnowledge(): Boolean? = useKnowledge
        override fun commonOptions(): CoreCommonOptions = coreCommon
    }
}

internal fun CorePauseOptions(
    common: CommonOptions,
    model: CoreModelOptions?,
    credential: CoreModelCredential?,
    summarize: Boolean?,
): CorePauseOptions {
    val coreCommon = common.toCore()

    return object : CorePauseOptions {
        override fun model(): CoreModelOptions? = model
        override fun credential(): CoreModelCredential? = credential
        override fun summarize(): Boolean? = summarize
        override fun commonOptions(): CoreCommonOptions = coreCommon
    }
}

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

import com.couchbase.client.core.api.query.CoreConversationalQueryMetaData
import com.couchbase.client.core.api.query.CoreConversationalQueryResult
import com.couchbase.client.core.api.query.CoreTokenUsage
import com.couchbase.client.core.deps.com.fasterxml.jackson.core.type.TypeReference
import com.couchbase.client.core.json.Mapper
import com.couchbase.client.kotlin.annotations.VolatileCouchbaseApi
import com.couchbase.client.kotlin.codec.JsonSerializer
import com.couchbase.client.kotlin.internal.toStringUtf8
import com.couchbase.client.kotlin.query.QueryMetrics
import com.couchbase.client.kotlin.query.QueryRow
import com.couchbase.client.kotlin.query.QueryStatus
import com.couchbase.client.kotlin.query.QueryWarning
import kotlin.time.Duration
import kotlin.time.toKotlinDuration

/**
 * The result of [ConversationalQuery.query] or [ConversationalQueryChat.ask].
 *
 * It holds the statement the query service generated, if any, and the rows returned by executing it.
 */
@VolatileCouchbaseApi
public class ConversationalResult internal constructor(
    core: CoreConversationalQueryResult,
    serializer: JsonSerializer,
) {
    /**
     * The statement the query service generated from the prompt, or null if it did not return one.
     */
    public val generatedStatement: String? = core.generatedStatement()

    /**
     * The rows returned by executing the generated statement.
     *
     * Empty if the query service did not execute it.
     */
    public val rows: List<QueryRow> = core.rows().map { QueryRow(it.data(), serializer) }

    /**
     * Information returned by the query service, aside from the rows.
     */
    public val metadata: ConversationalMetadata = ConversationalMetadata(core.metaData())

    override fun toString(): String {
        return "ConversationalResult(generatedStatement=$generatedStatement, rows=$rows, metadata=$metadata)"
    }
}

/**
 * Information returned by the query service for a conversational query request, aside from any rows.
 */
@VolatileCouchbaseApi
public class ConversationalMetadata internal constructor(
    private val core: CoreConversationalQueryMetaData,
) {
    /**
     * The request identifier assigned by the query service.
     */
    public val requestId: String
        get() = core.requestId()

    /**
     * The client context ID sent with the request.
     */
    public val clientContextId: String
        get() = core.clientContextId()

    public val status: QueryStatus
        get() = QueryStatus.from(core.status().name)

    public val warnings: List<QueryWarning>
        get() = core.warnings().map { QueryWarning(it) }

    /**
     * Metrics for the request, or null if they were not enabled with the `metrics` parameter.
     */
    public val metrics: QueryMetrics?
        get() = core.metrics().map { QueryMetrics(it) }.orElse(null)

    /**
     * The profile of any executed statement, or null if one was not requested with the `profile` parameter.
     */
    public val profile: Map<String, Any?>?
        get() = core.profile().map { Mapper.decodeInto(it, MAP_TYPE_REF) }.orElse(null)

    /**
     * The raw JSON of [profile].
     */
    public val profileBytes: ByteArray?
        get() = core.profile().orElse(null)

    /**
     * Model token usage for this request, or null if not reported.
     */
    public val requestTokens: ConversationalTokenUsage?
        get() = core.requestTokens()?.let { ConversationalTokenUsage(it) }

    /**
     * Cumulative model token usage for the chat, or null if not reported.
     */
    public val chatTokens: ConversationalTokenUsage?
        get() = core.chatTokens()?.let { ConversationalTokenUsage(it) }

    /**
     * Time spent on natural-language processing, or null if not reported.
     *
     * This is reported only if metrics were enabled with the `metrics` parameter.
     */
    public val naturalLanguageProcessingTime: Duration?
        get() = core.naturalLanguageProcessingTime()?.toKotlinDuration()

    /**
     * Whether the query service executed the generated statement, or null if not reported.
     *
     * This is reported only if metrics were enabled with the `metrics` parameter.
     * Asking for execution does not guarantee it; use this to find out whether it happened.
     */
    public val generatedStatementExecuted: Boolean?
        get() = core.generatedStatementExecuted()

    override fun toString(): String {
        return "ConversationalMetadata(" +
                "requestId='$requestId'" +
                ", clientContextId='$clientContextId'" +
                ", status=$status" +
                ", profile=${profileBytes?.toStringUtf8()}" +
                ", metrics=$metrics" +
                ", warnings=$warnings" +
                ", requestTokens=$requestTokens" +
                ", chatTokens=$chatTokens" +
                ", naturalLanguageProcessingTime=$naturalLanguageProcessingTime" +
                ", generatedStatementExecuted=$generatedStatementExecuted" +
                ")"
    }
}

/**
 * Model token usage reported by the query service.
 *
 * @property promptTokens The number of tokens in the input sent to the model, or null if not reported.
 * @property completionTokens The number of tokens the model generated, or null if not reported.
 * @property totalTokens The total number of tokens, or null if not reported.
 */
@VolatileCouchbaseApi
public class ConversationalTokenUsage internal constructor(
    public val promptTokens: Int?,
    public val completionTokens: Int?,
    public val totalTokens: Int?,
) {
    internal constructor(core: CoreTokenUsage) : this(core.promptTokens(), core.completionTokens(), core.totalTokens())

    override fun toString(): String {
        return "ConversationalTokenUsage(promptTokens=$promptTokens, completionTokens=$completionTokens, totalTokens=$totalTokens)"
    }
}

private val MAP_TYPE_REF = object : TypeReference<Map<String, Any?>>() {}

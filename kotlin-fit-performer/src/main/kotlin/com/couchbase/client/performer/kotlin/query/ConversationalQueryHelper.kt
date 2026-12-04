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

package com.couchbase.client.performer.kotlin.query

import com.couchbase.client.core.json.Mapper
import com.couchbase.client.kotlin.CommonOptions
import com.couchbase.client.kotlin.Keyspace
import com.couchbase.client.kotlin.query.QueryProfile
import com.couchbase.client.kotlin.query.QueryScanConsistency
import com.couchbase.client.kotlin.query.conversational.ConversationalMetadata
import com.couchbase.client.kotlin.query.conversational.ConversationalModelCredential
import com.couchbase.client.kotlin.query.conversational.ConversationalModelOptions
import com.couchbase.client.kotlin.query.conversational.ConversationalOutput
import com.couchbase.client.kotlin.query.conversational.ConversationalQuery
import com.couchbase.client.kotlin.query.conversational.ConversationalQueryChatHandle
import com.couchbase.client.kotlin.query.conversational.ConversationalResult
import com.couchbase.client.kotlin.query.conversational.ConversationalTokenUsage
import com.couchbase.client.performer.core.util.TimeUtil
import com.couchbase.client.performer.kotlin.util.ClusterConnection
import com.couchbase.client.performer.kotlin.util.convert
import com.couchbase.client.performer.kotlin.util.setSuccess
import com.couchbase.client.performer.kotlin.util.toKotlin
import com.couchbase.client.performer.kotlin.util.toProtobufDuration
import com.couchbase.client.protocol.run.Result
import com.couchbase.client.protocol.sdk.cluster.conversationalquery.AskOptions
import com.couchbase.client.protocol.sdk.cluster.conversationalquery.ChatCommand
import com.couchbase.client.protocol.sdk.cluster.conversationalquery.Command
import com.couchbase.client.protocol.sdk.cluster.conversationalquery.ConversationalQueryMetaData
import com.couchbase.client.protocol.sdk.cluster.conversationalquery.ConversationalQueryResult
import com.couchbase.client.protocol.sdk.cluster.conversationalquery.ModelCredential
import com.couchbase.client.protocol.sdk.cluster.conversationalquery.ModelOptions
import com.couchbase.client.protocol.sdk.cluster.conversationalquery.TokenUsage
import com.couchbase.client.protocol.shared.ContentAs
import com.couchbase.client.protocol.shared.MutationState
import com.couchbase.client.protocol.shared.ScanConsistency
import com.google.protobuf.ByteString
import kotlinx.coroutines.runBlocking
import kotlin.time.Duration
import kotlin.time.Duration.Companion.milliseconds
import com.couchbase.client.protocol.sdk.cluster.conversationalquery.ConversationalQueryOptions as FitConversationalQueryOptions
import com.couchbase.client.protocol.sdk.cluster.conversationalquery.ConversationalQueryOutput as FitOutput
import com.couchbase.client.protocol.sdk.cluster.conversationalquery.Result as FitCqResult
import com.couchbase.client.protocol.shared.Collection as FitCollection

/**
 * Handles cluster.conversationalQuery commands (SDK-RFC 86).
 *
 * Chats are stored on the [ClusterConnection], keyed by the driver's chat_ref.
 * The Kotlin SDK has no tracing support in this performer, so parent span IDs are ignored.
 */
object ConversationalQueryHelper {

    fun handle(
        connection: ClusterConnection,
        op: com.couchbase.client.protocol.sdk.Command,
    ): Result.Builder {
        val result = Result.newBuilder()
        val command = op.clusterCommand.conversationalQuery
        val out = handle(connection, connection.cluster.conversationalQuery, command, result, op.returnResult)

        if (op.returnResult) {
            result.setSdk(com.couchbase.client.protocol.sdk.Result.newBuilder().setConversationalQueryResult(out))
        } else {
            result.setSuccess()
        }
        return result
    }

    /**
     * Runs one SDK call, and records its start time and duration in the result.
     *
     * Converting the SDK's result to the protocol's happens after this, so it isn't included in the duration.
     */
    private fun <T> timed(result: Result.Builder, sdkCall: suspend () -> T): T {
        result.initiated = TimeUtil.getTimeNow()
        val start = System.nanoTime()
        val value = runBlocking { sdkCall() }
        result.elapsedNanos = System.nanoTime() - start
        return value
    }

    private fun handle(
        connection: ClusterConnection,
        cq: ConversationalQuery,
        command: Command,
        result: Result.Builder,
        returnResult: Boolean,
    ): FitCqResult.Builder {
        val out = FitCqResult.newBuilder()

        return when (command.commandCase) {
            Command.CommandCase.QUERY -> {
                val req = command.query
                val o = if (req.hasOptions()) req.options else FitConversationalQueryOptions.getDefaultInstance()
                val keyspaces = req.keyspacesList.toKeyspaces()
                val r = timed(result) {
                    cq.query(
                        req.prompt,
                        keyspaces,
                        common = common(o.hasTimeoutMillis(), o.timeoutMillis),
                        model = if (o.hasModel()) o.model.toSdk() else null,
                        credential = if (o.hasCredential()) o.credential.toSdk() else null,
                        hint = if (o.hasHint()) o.hint else null,
                        execute = if (o.hasExecute()) o.execute else null,
                        output = if (o.hasOutput()) o.output.toSdk() else null,
                        useKnowledge = if (o.hasUseKnowledge()) o.useKnowledge else null,
                        consistency = consistency(
                            if (o.hasScanConsistency()) o.scanConsistency else null,
                            if (o.hasConsistentWith()) o.consistentWith else null,
                            if (o.hasScanWaitMillis()) o.scanWaitMillis.milliseconds else null,
                        ),
                        useReplica = if (o.hasUseReplica()) o.useReplica else null,
                        clientContextId = if (o.hasClientContextId()) o.clientContextId else null,
                        metrics = o.hasMetrics() && o.metrics,
                        profile = if (o.hasProfile()) o.profile.toSdkProfile() else null,
                        raw = o.rawParametersMap.toRaw(),
                    )
                }
                // The driver may leave content_as unset when it doesn't want the result.
                if (returnResult) out.setQueryResult(r.toFit(req.contentAs)) else out
            }

            Command.CommandCase.BEGIN_CHAT -> {
                val req = command.beginChat
                val o = req.options
                val keyspaces = req.keyspacesList.toKeyspaces()
                val chat = connection.conversationalQueryChats.add(req.chatRef) {
                    timed(result) {
                        cq.beginChat(
                            keyspaces,
                            common = common(o.hasTimeoutMillis(), o.timeoutMillis),
                            model = if (o.hasModel()) o.model.toSdk() else null,
                            credential = if (o.hasCredential()) o.credential.toSdk() else null,
                            inactivityTimeout = if (o.hasInactivityTimeoutMillis()) o.inactivityTimeoutMillis.milliseconds else null,
                            useKnowledge = if (o.hasUseKnowledge()) o.useKnowledge else null,
                        )
                    }
                }
                out.setHandleJson(chat.handle().toJson())
            }

            Command.CommandCase.ATTACH_CHAT -> {
                val req = command.attachChat
                val o = req.options
                val handle = ConversationalQueryChatHandle.fromJson(req.handleJson)
                val chat = connection.conversationalQueryChats.add(req.chatRef) {
                    timed(result) {
                        cq.attachChat(
                            handle,
                            model = if (o.hasModel()) o.model.toSdk() else null,
                            credential = if (o.hasCredential()) o.credential.toSdk() else null,
                        )
                    }
                }
                out.setHandleJson(chat.handle().toJson())
            }

            Command.CommandCase.CHAT -> handleChat(connection, command.chat, result, returnResult, out)

            else -> throw UnsupportedOperationException("Unknown conversational query command $command")
        }
    }

    private fun handleChat(
        connection: ClusterConnection,
        command: ChatCommand,
        result: Result.Builder,
        returnResult: Boolean,
        out: FitCqResult.Builder,
    ): FitCqResult.Builder {
        val chat = connection.conversationalQueryChats.get(command.chatRef)

        return when (command.commandCase) {
            ChatCommand.CommandCase.ASK -> {
                val req = command.ask
                val o = if (req.hasOptions()) req.options else AskOptions.getDefaultInstance()
                val r = timed(result) {
                    chat.ask(
                        req.prompt,
                        common = common(o.hasTimeoutMillis(), o.timeoutMillis),
                        hint = if (o.hasHint()) o.hint else null,
                        execute = if (o.hasExecute()) o.execute else null,
                        output = if (o.hasOutput()) o.output.toSdk() else null,
                        consistency = consistency(
                            if (o.hasScanConsistency()) o.scanConsistency else null,
                            if (o.hasConsistentWith()) o.consistentWith else null,
                            if (o.hasScanWaitMillis()) o.scanWaitMillis.milliseconds else null,
                        ),
                        useReplica = if (o.hasUseReplica()) o.useReplica else null,
                        clientContextId = if (o.hasClientContextId()) o.clientContextId else null,
                        metrics = o.hasMetrics() && o.metrics,
                        profile = if (o.hasProfile()) o.profile.toSdkProfile() else null,
                        raw = o.rawParametersMap.toRaw(),
                    )
                }
                // The driver may leave content_as unset when it doesn't want the result.
                if (returnResult) out.setQueryResult(r.toFit(req.contentAs)) else out
            }

            ChatCommand.CommandCase.PAUSE -> {
                val o = command.pause.options
                val md = timed(result) {
                    chat.pause(
                        common = common(o.hasTimeoutMillis(), o.timeoutMillis),
                        summarize = if (o.hasSummarize()) o.summarize else null,
                    )
                }
                out.setMetaData(md.toFit())
            }

            ChatCommand.CommandCase.RESUME -> {
                val o = command.resume.options
                out.setMetaData(timed(result) { chat.resume(common(o.hasTimeoutMillis(), o.timeoutMillis)) }.toFit())
            }

            ChatCommand.CommandCase.END -> {
                val o = command.end.options
                out.setMetaData(timed(result) { chat.end(common(o.hasTimeoutMillis(), o.timeoutMillis)) }.toFit())
            }

            ChatCommand.CommandCase.HANDLE -> out.setHandleJson(timed(result) { chat.handle().toJson() })

            else -> throw UnsupportedOperationException("Unknown conversational query chat command $command")
        }
    }

    private fun common(hasTimeout: Boolean, timeoutMillis: Number): CommonOptions =
        if (hasTimeout) CommonOptions(timeout = timeoutMillis.toLong().milliseconds) else CommonOptions.Default

    private fun List<FitCollection>.toKeyspaces(): List<Keyspace> =
        map { Keyspace(it.bucketName, it.scopeName, it.collectionName) }

    private fun consistency(
        scanConsistency: ScanConsistency?,
        consistentWith: MutationState?,
        scanWait: Duration?,
    ): QueryScanConsistency? = when {
        consistentWith != null -> QueryScanConsistency.consistentWith(consistentWith.toKotlin(), scanWait)
        scanConsistency == ScanConsistency.NOT_BOUNDED -> QueryScanConsistency.notBounded()
        scanConsistency == ScanConsistency.REQUEST_PLUS -> QueryScanConsistency.requestPlus(scanWait)
        scanConsistency != null -> throw UnsupportedOperationException("Unexpected scan consistency value: $scanConsistency")
        // The Kotlin SDK has scan wait only as part of REQUEST_PLUS or consistentWith.
        scanWait != null -> throw UnsupportedOperationException("Scan wait without REQUEST_PLUS or consistentWith is not supported")
        else -> null
    }

    private fun ModelOptions.toSdk(): ConversationalModelOptions = ConversationalModelOptions(
        provider = if (hasProvider()) provider else null,
        name = if (hasName()) name else null,
        endpoint = if (hasEndpoint()) endpoint else null,
        outputTokenLimit = if (hasOutputTokenLimit()) Math.toIntExact(outputTokenLimit) else null,
        moderation = if (hasModeration()) moderation else null,
        raw = rawMap.toRaw(),
    )

    private fun ModelCredential.toSdk(): ConversationalModelCredential = when (credentialCase) {
        ModelCredential.CredentialCase.CAPELLA ->
            ConversationalModelCredential.capella(capella.email, capella.password, capella.organizationId)

        ModelCredential.CredentialCase.CREDENTIAL_STORE -> ConversationalModelCredential.credentialStore(credentialStore)
        ModelCredential.CredentialCase.API_KEY -> ConversationalModelCredential.apiKey(apiKey)
        else -> throw UnsupportedOperationException("Unknown model credential $this")
    }

    private fun FitOutput.toSdk(): ConversationalOutput = when (this) {
        FitOutput.SQLPP -> ConversationalOutput.SQLPP
        FitOutput.FTS_SQLPP -> ConversationalOutput.FTS_SQLPP
        FitOutput.JS_UDF -> ConversationalOutput.JS_UDF
        else -> throw UnsupportedOperationException("Unknown output $this")
    }

    private fun String.toSdkProfile(): QueryProfile = when (this) {
        "off" -> QueryProfile.OFF
        "phases" -> QueryProfile.PHASES
        "timings" -> QueryProfile.TIMINGS
        else -> throw UnsupportedOperationException("Query profile $this not supported")
    }

    /**
     * The protocol sends each raw value as JSON.
     */
    private fun Map<String, String>.toRaw(): Map<String, Any?> =
        mapValues { (_, json) -> Mapper.decodeInto(json, Any::class.java) }

    private fun ConversationalResult.toFit(contentAs: ContentAs): ConversationalQueryResult.Builder {
        val out = ConversationalQueryResult.newBuilder()
        generatedStatement?.let { out.setGeneratedStatement(it) }
        rows.forEach { out.addContent(contentAs.convert(it)) }
        return out.setMetaData(metadata.toFit())
    }

    private fun ConversationalMetadata.toFit(): ConversationalQueryMetaData.Builder {
        val out = ConversationalQueryMetaData.newBuilder()
            .setRequestId(requestId)
            .setClientContextId(clientContextId)
            .setStatus(com.couchbase.client.protocol.sdk.query.QueryStatus.valueOf(status.name))

        warnings.forEach {
            out.addWarnings(
                com.couchbase.client.protocol.sdk.query.QueryWarning.newBuilder()
                    .setCode(it.code)
                    .setMessage(it.message)
            )
        }
        metrics?.let { m ->
            out.setMetrics(
                com.couchbase.client.protocol.sdk.query.QueryMetrics.newBuilder()
                    .setSortCount(m.sortCount)
                    .setResultCount(m.resultCount)
                    .setResultSize(m.resultSize)
                    .setMutationCount(m.mutationCount)
                    .setErrorCount(m.errorCount)
                    .setWarningCount(m.warningCount)
                    .setElapsedTime(m.elapsedTime.toProtobufDuration())
                    .setExecutionTime(m.executionTime.toProtobufDuration())
            )
        }
        profileBytes?.let { out.setProfile(ByteString.copyFrom(it)) }
        requestTokens?.let { out.setRequestTokens(it.toFit()) }
        chatTokens?.let { out.setChatTokens(it.toFit()) }
        naturalLanguageProcessingTime?.let { out.setNaturalLanguageProcessingTime(it.toProtobufDuration()) }
        generatedStatementExecuted?.let { out.setGeneratedStatementExecuted(it) }
        return out
    }

    private fun ConversationalTokenUsage.toFit(): TokenUsage.Builder {
        val out = TokenUsage.newBuilder()
        promptTokens?.let { out.setPromptTokens(it.toLong()) }
        completionTokens?.let { out.setCompletionTokens(it.toLong()) }
        totalTokens?.let { out.setTotalTokens(it.toLong()) }
        return out
    }
}

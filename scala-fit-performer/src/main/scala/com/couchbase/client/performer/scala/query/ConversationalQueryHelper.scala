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

package com.couchbase.client.performer.scala.query

import com.couchbase.client.core.json.Mapper
import com.couchbase.client.performer.core.util.TimeUtil.getTimeNow
import com.couchbase.client.performer.scala.ScalaSdkCommandExecutor.{
  convertDuration,
  convertMutationState,
  setSuccess
}
import com.couchbase.client.performer.scala.util.{ClusterConnection, ContentAsUtil}
import com.couchbase.client.protocol.run.Result
import com.couchbase.client.protocol.sdk.cluster.conversationalquery.{
  ChatCommand,
  Command,
  ConversationalQueryMetaData,
  ConversationalQueryResult,
  ModelCredential => FitModelCredential,
  ModelOptions => FitModelOptions,
  TokenUsage => FitTokenUsage,
  ConversationalQueryOutput => FitOutput,
  Result => FitCqResult
}
import com.couchbase.client.protocol.shared.{ContentAs, MutationState, ScanConsistency}
import com.couchbase.client.scala.json.{JsonArray, JsonObject}
import com.couchbase.client.scala.query.conversational.ConversationalQuery
import com.couchbase.client.scala.query.conversational.ConversationalQuery.{
  AttachChatOptions,
  BeginChatOptions,
  Chat,
  Keyspace,
  MetaData,
  ModelCredential,
  ModelOptions,
  Output,
  QueryOptions,
  TokenUsage
}
import com.couchbase.client.scala.query.{QueryProfile, QueryScanConsistency}
import com.google.protobuf.ByteString

import scala.concurrent.duration._
import scala.jdk.CollectionConverters._
import scala.util.Try

/** Handles cluster.conversationalQuery commands (SDK-RFC 86).
  *
  * Chats are stored on the [[ClusterConnection]], keyed by the driver's chat_ref.
  * This performer does not support tracing yet, so a parent span ID is reported as unsupported.
  */
object ConversationalQueryHelper {

  def handle(
      connection: ClusterConnection,
      op: com.couchbase.client.protocol.sdk.Command
  ): Result.Builder = {
    val result  = Result.newBuilder
    val command = op.getClusterCommand.getConversationalQuery
    val out     =
      handle(
        connection,
        connection.cluster.conversationalQuery(),
        command,
        result,
        op.getReturnResult
      )

    if (op.getReturnResult) {
      result.setSdk(
        com.couchbase.client.protocol.sdk.Result.newBuilder.setConversationalQueryResult(out)
      )
    } else {
      setSuccess(result)
    }
    result
  }

  /** Runs one SDK call, and records its start time and duration in the result.
    *
    * Converting the SDK's result to the protocol's happens after this, so it isn't included in the duration.
    */
  private def timed[T](result: Result.Builder)(sdkCall: => Try[T]): T = {
    result.setInitiated(getTimeNow)
    val start = System.nanoTime
    val value = sdkCall
    result.setElapsedNanos(System.nanoTime - start)
    value.get
  }

  private def handle(
      connection: ClusterConnection,
      cq: ConversationalQuery,
      command: Command,
      result: Result.Builder,
      returnResult: Boolean
  ): FitCqResult.Builder = {
    val out = FitCqResult.newBuilder

    command.getCommandCase match {
      case Command.CommandCase.QUERY =>
        val req       = command.getQuery
        val o         = req.getOptions
        val keyspaces = toKeyspaces(req.getKeyspacesList.asScala.toSeq)
        if (o.hasParentSpanId) throw unsupportedTracing()

        var options = QueryOptions()
        if (o.hasModel) options = options.model(toSdk(o.getModel))
        if (o.hasCredential) options = options.credential(toSdk(o.getCredential))
        if (o.hasHint) options = options.hint(o.getHint)
        if (o.hasExecute) options = options.execute(o.getExecute)
        if (o.hasOutput) options = options.output(toSdk(o.getOutput))
        if (o.hasUseKnowledge) options = options.useKnowledge(o.getUseKnowledge)
        consistency(
          if (o.hasScanConsistency) Some(o.getScanConsistency) else None,
          if (o.hasConsistentWith) Some(o.getConsistentWith) else None,
          if (o.hasScanWaitMillis) Some(o.getScanWaitMillis.toLong.milliseconds) else None
        ).foreach(v => options = options.scanConsistency(v))
        if (o.hasUseReplica) options = options.useReplica(o.getUseReplica)
        if (o.hasClientContextId) options = options.clientContextId(o.getClientContextId)
        if (o.hasMetrics) options = options.metrics(o.getMetrics)
        if (o.hasProfile) options = options.profile(toSdkProfile(o.getProfile))
        if (o.hasTimeoutMillis) options = options.timeout(o.getTimeoutMillis.milliseconds)
        if (o.getRawParametersCount > 0) {
          options = options.rawParameters(toRaw(o.getRawParametersMap.asScala.toMap))
        }

        val r = timed(result)(cq.query(req.getPrompt, keyspaces, options))
        // The driver may leave content_as unset when it doesn't want the result.
        if (returnResult) out.setQueryResult(toFit(r, req.getContentAs)) else out

      case Command.CommandCase.BEGIN_CHAT =>
        val req       = command.getBeginChat
        val o         = req.getOptions
        val keyspaces = toKeyspaces(req.getKeyspacesList.asScala.toSeq)
        if (o.hasParentSpanId) throw unsupportedTracing()

        var options = BeginChatOptions()
        if (o.hasModel) options = options.model(toSdk(o.getModel))
        if (o.hasCredential) options = options.credential(toSdk(o.getCredential))
        if (o.hasInactivityTimeoutMillis) {
          options = options.inactivityTimeout(o.getInactivityTimeoutMillis.milliseconds)
        }
        if (o.hasUseKnowledge) options = options.useKnowledge(o.getUseKnowledge)
        if (o.hasTimeoutMillis) options = options.timeout(o.getTimeoutMillis.milliseconds)

        val chat = connection.conversationalQueryChats.add(
          req.getChatRef,
          () => timed(result)(cq.beginChat(keyspaces, options))
        )
        out.setHandleJson(chat.handle().get.toJson())

      case Command.CommandCase.ATTACH_CHAT =>
        val req    = command.getAttachChat
        val o      = req.getOptions
        val handle = Chat.Handle.fromJson(req.getHandleJson).get

        var options = AttachChatOptions()
        if (o.hasModel) options = options.model(toSdk(o.getModel))
        if (o.hasCredential) options = options.credential(toSdk(o.getCredential))

        val chat = connection.conversationalQueryChats.add(
          req.getChatRef,
          () => timed(result)(cq.attachChat(handle, options))
        )
        out.setHandleJson(chat.handle().get.toJson())

      case Command.CommandCase.CHAT =>
        handleChat(connection, command.getChat, result, returnResult, out)

      case _ =>
        throw new UnsupportedOperationException(s"Unknown conversational query command $command")
    }
  }

  private def handleChat(
      connection: ClusterConnection,
      command: ChatCommand,
      result: Result.Builder,
      returnResult: Boolean,
      out: FitCqResult.Builder
  ): FitCqResult.Builder = {
    val chat = connection.conversationalQueryChats.get(command.getChatRef)

    command.getCommandCase match {
      case ChatCommand.CommandCase.ASK =>
        val req = command.getAsk
        val o   = req.getOptions
        if (o.hasParentSpanId) throw unsupportedTracing()

        var options = Chat.AskOptions()
        if (o.hasHint) options = options.hint(o.getHint)
        if (o.hasExecute) options = options.execute(o.getExecute)
        if (o.hasOutput) options = options.output(toSdk(o.getOutput))
        consistency(
          if (o.hasScanConsistency) Some(o.getScanConsistency) else None,
          if (o.hasConsistentWith) Some(o.getConsistentWith) else None,
          if (o.hasScanWaitMillis) Some(o.getScanWaitMillis.toLong.milliseconds) else None
        ).foreach(v => options = options.scanConsistency(v))
        if (o.hasUseReplica) options = options.useReplica(o.getUseReplica)
        if (o.hasClientContextId) options = options.clientContextId(o.getClientContextId)
        if (o.hasMetrics) options = options.metrics(o.getMetrics)
        if (o.hasProfile) options = options.profile(toSdkProfile(o.getProfile))
        if (o.hasTimeoutMillis) options = options.timeout(o.getTimeoutMillis.milliseconds)
        if (o.getRawParametersCount > 0) {
          options = options.rawParameters(toRaw(o.getRawParametersMap.asScala.toMap))
        }

        val r = timed(result)(chat.ask(req.getPrompt, options))
        // The driver may leave content_as unset when it doesn't want the result.
        if (returnResult) out.setQueryResult(toFit(r, req.getContentAs)) else out

      case ChatCommand.CommandCase.PAUSE =>
        val o = command.getPause.getOptions
        if (o.hasParentSpanId) throw unsupportedTracing()

        var options = Chat.PauseOptions()
        if (o.hasSummarize) options = options.summarize(o.getSummarize)
        if (o.hasTimeoutMillis) options = options.timeout(o.getTimeoutMillis.milliseconds)
        out.setMetaData(toFit(timed(result)(chat.pause(options))))

      case ChatCommand.CommandCase.RESUME =>
        val o = command.getResume.getOptions
        if (o.hasParentSpanId) throw unsupportedTracing()

        var options = Chat.ResumeOptions()
        if (o.hasTimeoutMillis) options = options.timeout(o.getTimeoutMillis.milliseconds)
        out.setMetaData(toFit(timed(result)(chat.resume(options))))

      case ChatCommand.CommandCase.END =>
        val o = command.getEnd.getOptions
        if (o.hasParentSpanId) throw unsupportedTracing()

        var options = Chat.EndOptions()
        if (o.hasTimeoutMillis) options = options.timeout(o.getTimeoutMillis.milliseconds)
        out.setMetaData(toFit(timed(result)(chat.end(options))))

      case ChatCommand.CommandCase.HANDLE =>
        out.setHandleJson(timed(result)(chat.handle()).toJson())

      case _ =>
        throw new UnsupportedOperationException(
          s"Unknown conversational query chat command $command"
        )
    }
  }

  private def unsupportedTracing() =
    new UnsupportedOperationException("Performer does not yet support OBSERVABILITY_1")

  private def toKeyspaces(
      collections: Seq[com.couchbase.client.protocol.shared.Collection]
  ): Seq[Keyspace] =
    collections.map(c => Keyspace(c.getBucketName, c.getScopeName, c.getCollectionName))

  private def consistency(
      scanConsistency: Option[ScanConsistency],
      consistentWith: Option[MutationState],
      scanWait: Option[Duration]
  ): Option[QueryScanConsistency] = {
    (scanConsistency, consistentWith) match {
      case (_, Some(cw)) =>
        // The Scala SDK has scan wait only as part of RequestPlus.
        if (scanWait.isDefined) {
          throw new UnsupportedOperationException("Scan wait with consistentWith is not supported")
        }
        Some(QueryScanConsistency.ConsistentWith(convertMutationState(cw)))
      case (Some(ScanConsistency.NOT_BOUNDED), _)  => Some(QueryScanConsistency.NotBounded)
      case (Some(ScanConsistency.REQUEST_PLUS), _) =>
        Some(QueryScanConsistency.RequestPlus(scanWait))
      case (Some(other), _) =>
        throw new UnsupportedOperationException(s"Unexpected scan consistency value: $other")
      case (None, None) if scanWait.isDefined =>
        throw new UnsupportedOperationException(
          "Scan wait without REQUEST_PLUS is not supported"
        )
      case _ => None
    }
  }

  private def toSdk(o: FitModelOptions): ModelOptions = {
    var out = ModelOptions()
    if (o.hasProvider) out = out.provider(o.getProvider)
    if (o.hasName) out = out.name(o.getName)
    if (o.hasEndpoint) out = out.endpoint(o.getEndpoint)
    if (o.hasOutputTokenLimit) out = out.outputTokenLimit(Math.toIntExact(o.getOutputTokenLimit))
    if (o.hasModeration) out = out.moderation(o.getModeration)
    if (o.getRawCount > 0) out = out.raw(toRaw(o.getRawMap.asScala.toMap))
    out
  }

  private def toSdk(c: FitModelCredential): ModelCredential = c.getCredentialCase match {
    case FitModelCredential.CredentialCase.CAPELLA =>
      val capella = c.getCapella
      ModelCredential.Capella(capella.getEmail, capella.getPassword, capella.getOrganizationId)
    case FitModelCredential.CredentialCase.CREDENTIAL_STORE =>
      ModelCredential.CredentialStore(c.getCredentialStore)
    case FitModelCredential.CredentialCase.API_KEY => ModelCredential.ApiKey(c.getApiKey)
    case _ => throw new UnsupportedOperationException(s"Unknown model credential $c")
  }

  private def toSdk(output: FitOutput): Output = output match {
    case FitOutput.SQLPP     => Output.Sqlpp
    case FitOutput.FTS_SQLPP => Output.FtsSqlpp
    case FitOutput.JS_UDF    => Output.JsUdf
    case _                   => throw new UnsupportedOperationException(s"Unknown output $output")
  }

  private def toSdkProfile(profile: String): QueryProfile = profile match {
    case "off"     => QueryProfile.Off
    case "phases"  => QueryProfile.Phases
    case "timings" => QueryProfile.Timings
    case _ => throw new UnsupportedOperationException(s"Query profile $profile not supported")
  }

  /** The protocol sends each raw value as JSON. */
  private def toRaw(raw: Map[String, String]): Map[String, Any] =
    raw.map { case (name, json) => name -> Mapper.decodeInto(json, classOf[Any]) }

  private def toFit(
      result: ConversationalQuery.Result,
      contentAs: ContentAs
  ): ConversationalQueryResult.Builder = {
    val content = ContentAsUtil
      .contentTypeSeq(
        contentAs,
        () => result.rowsAs[Array[Byte]].map(_.toSeq),
        () => result.rowsAs[String].map(_.toSeq),
        () => result.rowsAs[JsonObject].map(_.toSeq),
        () => result.rowsAs[JsonArray].map(_.toSeq),
        () => result.rowsAs[Boolean].map(_.toSeq),
        () => result.rowsAs[Int].map(_.toSeq),
        () => result.rowsAs[Double].map(_.toSeq)
      )
      .get

    val out = ConversationalQueryResult.newBuilder
      .addAllContent(content.asJava)
      .setMetaData(toFit(result.metaData))
    result.generatedStatement.foreach(out.setGeneratedStatement)
    out
  }

  private def toFit(md: MetaData): ConversationalQueryMetaData.Builder = {
    val out = ConversationalQueryMetaData.newBuilder
      .setRequestId(md.requestId)
      .setClientContextId(md.clientContextId)
      .setStatus(
        com.couchbase.client.protocol.sdk.query.QueryStatus.valueOf(md.status.toString.toUpperCase)
      )

    md.warnings.foreach(warning =>
      out.addWarnings(
        com.couchbase.client.protocol.sdk.query.QueryWarning.newBuilder
          .setCode(warning.code)
          .setMessage(warning.message)
      )
    )
    md.metrics.foreach(m =>
      out.setMetrics(
        com.couchbase.client.protocol.sdk.query.QueryMetrics.newBuilder
          .setSortCount(m.sortCount)
          .setResultCount(m.resultCount)
          .setResultSize(m.resultSize)
          .setMutationCount(m.mutationCount)
          .setErrorCount(m.errorCount)
          .setWarningCount(m.warningCount)
          .setElapsedTime(convertDuration(m.elapsedTime))
          .setExecutionTime(convertDuration(m.executionTime))
      )
    )
    md.profileAs[Array[Byte]].foreach(profile => out.setProfile(ByteString.copyFrom(profile)))
    md.requestTokens.foreach(t => out.setRequestTokens(toFit(t)))
    md.chatTokens.foreach(t => out.setChatTokens(toFit(t)))
    md.naturalLanguageProcessingTime.foreach(d =>
      out.setNaturalLanguageProcessingTime(convertDuration(d))
    )
    md.generatedStatementExecuted.foreach(out.setGeneratedStatementExecuted)
    out
  }

  private def toFit(usage: TokenUsage): FitTokenUsage.Builder = {
    val out = FitTokenUsage.newBuilder
    usage.promptTokens.foreach(v => out.setPromptTokens(v.toLong))
    usage.completionTokens.foreach(v => out.setCompletionTokens(v.toLong))
    usage.totalTokens.foreach(v => out.setTotalTokens(v.toLong))
    out
  }
}

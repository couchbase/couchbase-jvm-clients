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

package com.couchbase.query;

import com.couchbase.client.core.cnc.RequestSpan;
import com.couchbase.client.core.json.Mapper;
import com.couchbase.client.java.query.QueryProfile;
import com.couchbase.client.java.query.QueryScanConsistency;
import com.couchbase.client.java.query.QueryWarning;
import com.couchbase.client.java.query.conversational.ConversationalAskOptions;
import com.couchbase.client.java.query.conversational.ConversationalAttachChatOptions;
import com.couchbase.client.java.query.conversational.ConversationalBeginChatOptions;
import com.couchbase.client.java.query.conversational.ConversationalKeyspace;
import com.couchbase.client.java.query.conversational.ConversationalMetaData;
import com.couchbase.client.java.query.conversational.ConversationalModelCredential;
import com.couchbase.client.java.query.conversational.ConversationalModelOptions;
import com.couchbase.client.java.query.conversational.ConversationalOutput;
import com.couchbase.client.java.query.conversational.ConversationalQuery;
import com.couchbase.client.java.query.conversational.ConversationalQueryChat;
import com.couchbase.client.java.query.conversational.ConversationalQueryChatHandle;
import com.couchbase.client.java.query.conversational.ConversationalQueryOptions;
import com.couchbase.client.java.query.conversational.ConversationalResult;
import com.couchbase.client.java.query.conversational.ConversationalTokenUsage;
import com.couchbase.client.protocol.run.Result;
import com.couchbase.client.protocol.sdk.cluster.conversationalquery.AskOptions;
import com.couchbase.client.protocol.sdk.cluster.conversationalquery.AttachChatOptions;
import com.couchbase.client.protocol.sdk.cluster.conversationalquery.BeginChatOptions;
import com.couchbase.client.protocol.sdk.cluster.conversationalquery.ChatCommand;
import com.couchbase.client.protocol.sdk.cluster.conversationalquery.Command;
import com.couchbase.client.protocol.sdk.cluster.conversationalquery.ConversationalQueryMetaData;
import com.couchbase.client.protocol.sdk.cluster.conversationalquery.ConversationalQueryResult;
import com.couchbase.client.protocol.sdk.cluster.conversationalquery.ModelCredential;
import com.couchbase.client.protocol.sdk.cluster.conversationalquery.ModelOptions;
import com.couchbase.client.protocol.sdk.cluster.conversationalquery.TokenUsage;
import com.couchbase.client.protocol.shared.ContentAs;
import com.couchbase.client.protocol.shared.ScanConsistency;
import com.couchbase.utils.ClusterConnection;
import com.couchbase.utils.ContentAsUtil;
import com.google.protobuf.ByteString;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.BiConsumer;
import java.util.function.Supplier;

import static com.couchbase.JavaSdkCommandExecutor.convertDuration;
import static com.couchbase.JavaSdkCommandExecutor.convertMetrics;
import static com.couchbase.JavaSdkCommandExecutor.convertMutationState;
import static com.couchbase.JavaSdkCommandExecutor.setSuccess;
import static com.couchbase.client.java.query.conversational.ConversationalAskOptions.askOptions;
import static com.couchbase.client.java.query.conversational.ConversationalAttachChatOptions.attachChatOptions;
import static com.couchbase.client.java.query.conversational.ConversationalBeginChatOptions.beginChatOptions;
import static com.couchbase.client.java.query.conversational.ConversationalEndOptions.endOptions;
import static com.couchbase.client.java.query.conversational.ConversationalModelOptions.modelOptions;
import static com.couchbase.client.java.query.conversational.ConversationalPauseOptions.pauseOptions;
import static com.couchbase.client.java.query.conversational.ConversationalQueryOptions.conversationalQueryOptions;
import static com.couchbase.client.java.query.conversational.ConversationalResumeOptions.resumeOptions;
import static com.couchbase.client.performer.core.util.TimeUtil.getTimeNow;

/**
 * Handles cluster.conversationalQuery() commands (SDK-RFC 86).
 * <p>
 * The Java SDK has only a blocking Conversational Query API, so the reactive executor uses this too.
 * <p>
 * Chats are stored on the {@link ClusterConnection}, keyed by the driver's chat_ref.
 */
public class ConversationalQueryHelper {
  private ConversationalQueryHelper() {
  }

  public static void handleConversationalQuery(
    ClusterConnection connection,
    ConcurrentHashMap<String, RequestSpan> spans,
    com.couchbase.client.protocol.sdk.Command op,
    Result.Builder result
  ) {
    Command command = op.getClusterCommand().getConversationalQuery();
    ConversationalQuery cq = connection.cluster().conversationalQuery();

    boolean returnResult = op.getReturnResult();
    com.couchbase.client.protocol.sdk.cluster.conversationalquery.Result.Builder out = handle(connection, cq, command, spans, result, returnResult);

    if (returnResult) {
      result.setSdk(com.couchbase.client.protocol.sdk.Result.newBuilder().setConversationalQueryResult(out));
    } else {
      setSuccess(result);
    }
  }

  /**
   * Runs one SDK call, and records its start time and duration in the result.
   * <p>
   * Converting the SDK's result to the protocol's happens after this, so it isn't included in the duration.
   */
  private static <T> T timed(
    Result.Builder result,
    Supplier<T> sdkCall
  ) {
    result.setInitiated(getTimeNow());
    long start = System.nanoTime();
    T value = sdkCall.get();
    result.setElapsedNanos(System.nanoTime() - start);
    return value;
  }

  private static com.couchbase.client.protocol.sdk.cluster.conversationalquery.Result.Builder handle(
    ClusterConnection connection,
    ConversationalQuery cq,
    Command command,
    ConcurrentHashMap<String, RequestSpan> spans,
    Result.Builder result,
    boolean returnResult
  ) {
    var out = com.couchbase.client.protocol.sdk.cluster.conversationalquery.Result.newBuilder();

    switch (command.getCommandCase()) {
      case QUERY -> {
        var req = command.getQuery();
        var options = req.hasOptions() ? toSdk(req.getOptions(), spans) : conversationalQueryOptions();
        var keyspaces = toSdkKeyspaces(req.getKeyspacesList());
        var r = timed(result, () -> cq.query(req.getPrompt(), keyspaces, options));
        // The driver may leave content_as unset when it doesn't want the result.
        return returnResult ? out.setQueryResult(toFit(r, req.getContentAs())) : out;
      }
      case BEGIN_CHAT -> {
        var req = command.getBeginChat();
        var options = req.hasOptions() ? toSdk(req.getOptions(), spans) : beginChatOptions();
        var keyspaces = toSdkKeyspaces(req.getKeyspacesList());
        var chat = connection.conversationalQueryChats().add(req.getChatRef(), () -> timed(result, () -> cq.beginChat(keyspaces, options)));
        return out.setHandleJson(chat.handle().toJson());
      }
      case ATTACH_CHAT -> {
        var req = command.getAttachChat();
        var handle = ConversationalQueryChatHandle.fromJson(req.getHandleJson());
        var options = req.hasOptions() ? toSdk(req.getOptions()) : attachChatOptions();
        var chat = connection.conversationalQueryChats().add(req.getChatRef(), () -> timed(result, () -> cq.attachChat(handle, options)));
        return out.setHandleJson(chat.handle().toJson());
      }
      case CHAT -> {
        return handleChat(connection, command.getChat(), spans, result, returnResult, out);
      }
      default -> throw new UnsupportedOperationException("Unknown conversational query command " + command);
    }
  }

  private static com.couchbase.client.protocol.sdk.cluster.conversationalquery.Result.Builder handleChat(
    ClusterConnection connection,
    ChatCommand command,
    ConcurrentHashMap<String, RequestSpan> spans,
    Result.Builder result,
    boolean returnResult,
    com.couchbase.client.protocol.sdk.cluster.conversationalquery.Result.Builder out
  ) {
    ConversationalQueryChat chat = connection.conversationalQueryChats().get(command.getChatRef());

    switch (command.getCommandCase()) {
      case ASK -> {
        var req = command.getAsk();
        var options = req.hasOptions() ? toSdk(req.getOptions(), spans) : askOptions();
        var r = timed(result, () -> chat.ask(req.getPrompt(), options));
        // The driver may leave content_as unset when it doesn't want the result.
        return returnResult ? out.setQueryResult(toFit(r, req.getContentAs())) : out;
      }
      case PAUSE -> {
        var options = pauseOptions();
        if (command.getPause().hasOptions()) {
          var o = command.getPause().getOptions();
          if (o.hasSummarize()) options.summarize(o.getSummarize());
          if (o.hasTimeoutMillis()) options.timeout(Duration.ofMillis(o.getTimeoutMillis()));
          if (o.hasParentSpanId()) options.parentSpan(spans.get(o.getParentSpanId()));
        }
        return out.setMetaData(toFit(timed(result, () -> chat.pause(options))));
      }
      case RESUME -> {
        var options = resumeOptions();
        if (command.getResume().hasOptions()) {
          var o = command.getResume().getOptions();
          if (o.hasTimeoutMillis()) options.timeout(Duration.ofMillis(o.getTimeoutMillis()));
          if (o.hasParentSpanId()) options.parentSpan(spans.get(o.getParentSpanId()));
        }
        return out.setMetaData(toFit(timed(result, () -> chat.resume(options))));
      }
      case END -> {
        var options = endOptions();
        if (command.getEnd().hasOptions()) {
          var o = command.getEnd().getOptions();
          if (o.hasTimeoutMillis()) options.timeout(Duration.ofMillis(o.getTimeoutMillis()));
          if (o.hasParentSpanId()) options.parentSpan(spans.get(o.getParentSpanId()));
        }
        return out.setMetaData(toFit(timed(result, () -> chat.end(options))));
      }
      case HANDLE -> {
        return out.setHandleJson(timed(result, () -> chat.handle().toJson()));
      }
      default -> throw new UnsupportedOperationException("Unknown conversational query chat command " + command);
    }
  }

  private static List<ConversationalKeyspace> toSdkKeyspaces(List<com.couchbase.client.protocol.shared.Collection> keyspaces) {
    return keyspaces.stream()
      .map(c -> ConversationalKeyspace.create(c.getBucketName(), c.getScopeName(), c.getCollectionName()))
      .toList();
  }

  private static ConversationalQueryOptions toSdk(
    com.couchbase.client.protocol.sdk.cluster.conversationalquery.ConversationalQueryOptions o,
    ConcurrentHashMap<String, RequestSpan> spans
  ) {
    var out = conversationalQueryOptions();
    if (o.hasModel()) out.model(toSdk(o.getModel()));
    if (o.hasCredential()) out.credential(toSdk(o.getCredential()));
    if (o.hasHint()) out.hint(o.getHint());
    if (o.hasExecute()) out.execute(o.getExecute());
    if (o.hasOutput()) out.output(toSdk(o.getOutput()));
    if (o.hasUseKnowledge()) out.useKnowledge(o.getUseKnowledge());
    if (o.hasScanConsistency()) out.scanConsistency(toSdk(o.getScanConsistency()));
    if (o.hasConsistentWith()) out.consistentWith(convertMutationState(o.getConsistentWith()));
    if (o.hasScanWaitMillis()) out.scanWait(Duration.ofMillis(o.getScanWaitMillis()));
    if (o.hasUseReplica()) out.useReplica(o.getUseReplica());
    if (o.hasClientContextId()) out.clientContextId(o.getClientContextId());
    if (o.hasMetrics()) out.metrics(o.getMetrics());
    if (o.hasProfile()) out.profile(toSdkProfile(o.getProfile()));
    if (o.hasTimeoutMillis()) out.timeout(Duration.ofMillis(o.getTimeoutMillis()));
    putRaw(o.getRawParametersMap(), out::raw);
    if (o.hasParentSpanId()) out.parentSpan(spans.get(o.getParentSpanId()));
    return out;
  }

  private static ConversationalAskOptions toSdk(
    AskOptions o,
    ConcurrentHashMap<String, RequestSpan> spans
  ) {
    var out = askOptions();
    if (o.hasHint()) out.hint(o.getHint());
    if (o.hasExecute()) out.execute(o.getExecute());
    if (o.hasOutput()) out.output(toSdk(o.getOutput()));
    if (o.hasScanConsistency()) out.scanConsistency(toSdk(o.getScanConsistency()));
    if (o.hasConsistentWith()) out.consistentWith(convertMutationState(o.getConsistentWith()));
    if (o.hasScanWaitMillis()) out.scanWait(Duration.ofMillis(o.getScanWaitMillis()));
    if (o.hasUseReplica()) out.useReplica(o.getUseReplica());
    if (o.hasClientContextId()) out.clientContextId(o.getClientContextId());
    if (o.hasMetrics()) out.metrics(o.getMetrics());
    if (o.hasProfile()) out.profile(toSdkProfile(o.getProfile()));
    if (o.hasTimeoutMillis()) out.timeout(Duration.ofMillis(o.getTimeoutMillis()));
    putRaw(o.getRawParametersMap(), out::raw);
    if (o.hasParentSpanId()) out.parentSpan(spans.get(o.getParentSpanId()));
    return out;
  }

  private static ConversationalBeginChatOptions toSdk(
    BeginChatOptions o,
    ConcurrentHashMap<String, RequestSpan> spans
  ) {
    var out = beginChatOptions();
    if (o.hasModel()) out.model(toSdk(o.getModel()));
    if (o.hasCredential()) out.credential(toSdk(o.getCredential()));
    if (o.hasInactivityTimeoutMillis()) out.inactivityTimeout(Duration.ofMillis(o.getInactivityTimeoutMillis()));
    if (o.hasUseKnowledge()) out.useKnowledge(o.getUseKnowledge());
    if (o.hasTimeoutMillis()) out.timeout(Duration.ofMillis(o.getTimeoutMillis()));
    if (o.hasParentSpanId()) out.parentSpan(spans.get(o.getParentSpanId()));
    return out;
  }

  private static ConversationalAttachChatOptions toSdk(AttachChatOptions o) {
    var out = attachChatOptions();
    if (o.hasModel()) out.model(toSdk(o.getModel()));
    if (o.hasCredential()) out.credential(toSdk(o.getCredential()));
    return out;
  }

  private static ConversationalModelOptions toSdk(ModelOptions o) {
    var out = modelOptions();
    if (o.hasProvider()) out.provider(o.getProvider());
    if (o.hasName()) out.name(o.getName());
    if (o.hasEndpoint()) out.endpoint(o.getEndpoint());
    if (o.hasOutputTokenLimit()) out.outputTokenLimit(Math.toIntExact(o.getOutputTokenLimit()));
    if (o.hasModeration()) out.moderation(o.getModeration());
    putRaw(o.getRawMap(), out::raw);
    return out;
  }

  private static ConversationalModelCredential toSdk(ModelCredential c) {
    return switch (c.getCredentialCase()) {
      case CAPELLA -> ConversationalModelCredential.capella(
        c.getCapella().getEmail(),
        c.getCapella().getPassword(),
        c.getCapella().getOrganizationId()
      );
      case CREDENTIAL_STORE -> ConversationalModelCredential.credentialStore(c.getCredentialStore());
      case API_KEY -> ConversationalModelCredential.apiKey(c.getApiKey());
      default -> throw new UnsupportedOperationException("Unknown model credential " + c);
    };
  }

  private static ConversationalOutput toSdk(com.couchbase.client.protocol.sdk.cluster.conversationalquery.ConversationalQueryOutput output) {
    return switch (output) {
      case SQLPP -> ConversationalOutput.SQLPP;
      case FTS_SQLPP -> ConversationalOutput.FTS_SQLPP;
      case JS_UDF -> ConversationalOutput.JS_UDF;
      default -> throw new UnsupportedOperationException("Unknown output " + output);
    };
  }

  private static QueryScanConsistency toSdk(ScanConsistency scanConsistency) {
    return switch (scanConsistency) {
      case NOT_BOUNDED -> QueryScanConsistency.NOT_BOUNDED;
      case REQUEST_PLUS -> QueryScanConsistency.REQUEST_PLUS;
      default -> throw new UnsupportedOperationException("Unexpected scan consistency value: " + scanConsistency);
    };
  }

  private static QueryProfile toSdkProfile(String profile) {
    return switch (profile) {
      case "off" -> QueryProfile.OFF;
      case "phases" -> QueryProfile.PHASES;
      case "timings" -> QueryProfile.TIMINGS;
      default -> throw new UnsupportedOperationException("Query profile " + profile + " not supported");
    };
  }

  /**
   * The protocol sends each raw value as JSON.
   */
  private static void putRaw(
    Map<String, String> raw,
    BiConsumer<String, Object> setter
  ) {
    raw.forEach((key, json) -> setter.accept(key, Mapper.decodeInto(json, Object.class)));
  }

  private static ConversationalQueryResult.Builder toFit(
    ConversationalResult r,
    ContentAs contentAs
  ) {
    var out = ConversationalQueryResult.newBuilder();
    // The protocol asks for the generated statement before the rows are read.
    r.generatedStatement().ifPresent(out::setGeneratedStatement);
    r.rowsAs(ContentAsUtil.toJavaClass(contentAs)).forEach(row ->
      out.addContent(ContentAsUtil.toFitContent(row, contentAs)));
    return out.setMetaData(toFit(r.metaData()));
  }

  private static ConversationalQueryMetaData.Builder toFit(ConversationalMetaData metaData) {
    var out = ConversationalQueryMetaData.newBuilder()
      .setRequestId(metaData.requestId())
      .setClientContextId(metaData.clientContextId())
      .setStatus(com.couchbase.client.protocol.sdk.query.QueryStatus.valueOf(metaData.status().toString().toUpperCase()));

    for (QueryWarning warning : metaData.warnings()) {
      out.addWarnings(com.couchbase.client.protocol.sdk.query.QueryWarning.newBuilder()
        .setCode(warning.code())
        .setMessage(warning.message()));
    }
    metaData.metrics().ifPresent(m -> out.setMetrics(convertMetrics(m)));
    metaData.profile().ifPresent(p -> out.setProfile(ByteString.copyFrom(p.toBytes())));
    metaData.requestTokens().ifPresent(t -> out.setRequestTokens(toFit(t)));
    metaData.chatTokens().ifPresent(t -> out.setChatTokens(toFit(t)));
    metaData.naturalLanguageProcessingTime().ifPresent(d -> out.setNaturalLanguageProcessingTime(convertDuration(d)));
    metaData.generatedStatementExecuted().ifPresent(out::setGeneratedStatementExecuted);
    return out;
  }

  private static TokenUsage.Builder toFit(ConversationalTokenUsage usage) {
    var out = TokenUsage.newBuilder();
    usage.promptTokens().ifPresent(out::setPromptTokens);
    usage.completionTokens().ifPresent(out::setCompletionTokens);
    usage.totalTokens().ifPresent(out::setTotalTokens);
    return out;
  }
}

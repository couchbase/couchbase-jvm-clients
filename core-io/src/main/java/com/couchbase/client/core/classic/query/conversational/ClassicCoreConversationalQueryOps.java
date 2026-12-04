/*
 * Copyright (c) 2026 Couchbase, Inc.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package com.couchbase.client.core.classic.query.conversational;

import com.couchbase.client.core.Core;
import com.couchbase.client.core.CoreKeyspace;
import com.couchbase.client.core.Reactor;
import com.couchbase.client.core.annotation.Stability;
import com.couchbase.client.core.api.kv.CoreAsyncResponse;
import com.couchbase.client.core.api.query.CoreAskOptions;
import com.couchbase.client.core.api.query.CoreBeginChatOptions;
import com.couchbase.client.core.api.query.CoreBeginChatResult;
import com.couchbase.client.core.api.query.CoreChatState;
import com.couchbase.client.core.api.query.CoreConversationalQueryMetaData;
import com.couchbase.client.core.api.query.CoreConversationalQueryOps;
import com.couchbase.client.core.api.query.CoreConversationalQueryOptions;
import com.couchbase.client.core.api.query.CoreConversationalQueryResult;
import com.couchbase.client.core.api.query.CoreModelCredential;
import com.couchbase.client.core.api.query.CoreModelOptions;
import com.couchbase.client.core.api.query.CorePauseOptions;
import com.couchbase.client.core.api.query.CoreTokenUsage;
import com.couchbase.client.core.classic.query.ClassicCoreQueryMetaData;
import com.couchbase.client.core.classic.query.conversational.ConversationalQueryErrors.ChatOperation;
import com.couchbase.client.core.cnc.TracingIdentifiers;
import com.couchbase.client.core.config.ClusterConfig;
import com.couchbase.client.core.deps.com.fasterxml.jackson.databind.JsonNode;
import com.couchbase.client.core.deps.com.fasterxml.jackson.databind.node.ObjectNode;
import com.couchbase.client.core.endpoint.http.CoreCommonOptions;
import com.couchbase.client.core.error.CouchbaseException;
import com.couchbase.client.core.error.InvalidArgumentException;
import com.couchbase.client.core.error.RequestCanceledException;
import com.couchbase.client.core.error.UnambiguousTimeoutException;
import com.couchbase.client.core.error.context.QueryErrorContext;
import com.couchbase.client.core.json.Mapper;
import com.couchbase.client.core.msg.CancellationReason;
import com.couchbase.client.core.msg.query.ConversationalQueryRequest;
import com.couchbase.client.core.msg.query.ConversationalQueryTrailer;
import com.couchbase.client.core.msg.query.QueryChunkHeader;
import com.couchbase.client.core.msg.query.QueryChunkRow;
import com.couchbase.client.core.msg.query.QueryChunkTrailer;
import com.couchbase.client.core.msg.query.QueryResponse;
import com.couchbase.client.core.retry.RetryOrchestrator;
import com.couchbase.client.core.topology.ClusterTopology;
import com.couchbase.client.core.topology.ClusterTopologyWithBucket;
import com.couchbase.client.core.topology.HostAndServicePorts;
import com.couchbase.client.core.util.Deadline;
import com.couchbase.client.core.util.Golang;
import org.jspecify.annotations.Nullable;
import reactor.core.publisher.Mono;
import reactor.core.publisher.SignalType;

import java.time.Duration;
import java.util.List;
import java.util.function.Function;

import static com.couchbase.client.core.classic.query.conversational.ConversationalQueryRequests.request;
import static com.couchbase.client.core.classic.query.conversational.ConversationalQueryRequests.timeout;
import static com.couchbase.client.core.util.Validators.notNull;
import static com.couchbase.client.core.util.Validators.notNullOrEmpty;
import static java.util.Objects.requireNonNull;

/*
 * Nb this does duplicate some logic from ClassicCoreQueryOps, as the types are very different
 * and much simpler support is needed here; no transactions or error conversion, for example.
 * Though the types could be handled with templates, I'm aiming to de-risk this feature by avoiding
 * major changes to the core query path.
 */
@Stability.Internal
public class ClassicCoreConversationalQueryOps implements CoreConversationalQueryOps {
  private static final String OPERATION_ASK = "ask";
  private static final String OPERATION_PAUSE = "pause";
  private static final String OPERATION_END = "end";

  private final Core core;

  public ClassicCoreConversationalQueryOps(Core core) {
    this.core = requireNonNull(core);
  }

  @Override
  public CoreAsyncResponse<CoreConversationalQueryResult> queryAsync(String prompt,
                                                                    List<CoreKeyspace> keyspaces,
                                                                    CoreConversationalQueryOptions options) {
    return toResponse(Mono.defer(() -> {
      notNullOrEmpty(prompt, "Prompt");
      notNull(keyspaces, "Keyspaces");
      notNull(options, "Options");
      if (keyspaces.isEmpty()) {
        throw InvalidArgumentException.fromMessage("At least one keyspace (collection) must be provided");
      }

      ObjectNode body = ConversationalQueryEncoding.queryBody(prompt, keyspaces, options);
      return execute(request(core, body, timeout(core, options.commonOptions()), options.commonOptions(),
          TracingIdentifiers.SPAN_REQUEST_CONVERSATIONAL_QUERY, true, null, null, null));
    }).flatMap(ClassicCoreConversationalQueryOps::conversationalQueryResult)
        .onErrorMap(err -> ConversationalQueryErrors.remap(err, null, true)));
  }

  @Override
  public CoreAsyncResponse<CoreBeginChatResult> beginChatAsync(List<CoreKeyspace> keyspaces, CoreBeginChatOptions options) {
    return toResponse(Mono.defer(() -> {
      notNull(keyspaces, "Keyspaces");
      notNull(options, "Options");
      if (keyspaces.isEmpty()) {
        throw InvalidArgumentException.fromMessage("At least one keyspace (collection) must be provided");
      }
      // The model inputs are not sent with BEGIN, but the RFC requires validating them before it.
      ConversationalQueryEncoding.validateModelInputs(options.model(), options.credential());

      Duration timeout = timeout(core, options.commonOptions());
      Deadline deadline = Deadline.of(timeout);
      String statement = ConversationalQueryEncoding.beginChatStatement(keyspaces, options.useKnowledge(), options.inactivityTimeout());

      return core.waitForClusterTopology(timeout)
          .flatMap(initialTopology -> routed(initialTopology, deadline, topology -> {
            HostAndServicePorts node = ConversationalQueryRouting.selectChatNode(topology);
            String nodeUuid = requireNonNull(node.uuid());

            return execute(request(core, ConversationalQueryEncoding.statementBody(statement), remaining(deadline),
                options.commonOptions(), TracingIdentifiers.SPAN_REQUEST_CONVERSATIONAL_QUERY_BEGIN_CHAT, false, null,
                node.id(), () -> checkTarget(nodeUuid)))
                .flatMap(response -> response.rows().then(response.trailer()))
                .map(trailer -> {
                  ConversationalQueryTrailer conversational = trailer.conversational();
                  String chatId = conversational == null ? null : conversational.chatId();
                  if (chatId == null) {
                    throw new CouchbaseException("The query service did not return a chat id from BEGIN CHAT");
                  }
                  return new CoreBeginChatResult(chatId, nodeUuid);
                });
          }));
    }).onErrorMap(err -> ConversationalQueryErrors.remap(err, null, false)));
  }

  @Override
  public CoreAsyncResponse<CoreConversationalQueryResult> askAsync(CoreChatState chat, String prompt, CoreAskOptions options) {
    return toResponse(Mono.defer(() -> {
      notNullOrEmpty(prompt, "Prompt");
      notNull(options, "Options");

      return sendToOwner(chat, OPERATION_ASK, ConversationalQueryEncoding.askBody(prompt, options), options.commonOptions(),
          TracingIdentifiers.SPAN_REQUEST_CONVERSATIONAL_QUERY_ASK,
          ClassicCoreConversationalQueryOps::conversationalQueryResult);
    }));
  }

  @Override
  public CoreAsyncResponse<CoreConversationalQueryMetaData> pauseAsync(CoreChatState chat, CorePauseOptions options) {
    return toResponse(Mono.defer(() -> {
      notNull(options, "Options");

      return sendToOwner(chat, OPERATION_PAUSE, ConversationalQueryEncoding.pauseBody(options), options.commonOptions(),
          TracingIdentifiers.SPAN_REQUEST_CONVERSATIONAL_QUERY_PAUSE,
          ClassicCoreConversationalQueryOps::conversationalMetaData);
    }).doOnNext(ignored -> chat.owner(null)));
  }

  @Override
  public CoreAsyncResponse<CoreConversationalQueryMetaData> resumeAsync(CoreChatState chat, CoreCommonOptions options) {
    return toResponse(Mono.defer(() -> {
      checkChat(chat);
      notNull(options, "Options");
      Duration timeout = timeout(core, options);
      Deadline deadline = Deadline.of(timeout);

      return core.waitForClusterTopology(timeout)
          .flatMap(initialTopology -> routed(initialTopology, deadline, topology -> {
            // Per the RFC: the retained owner if it is resolvable, else a newly selected node.
            String retained = chat.owner();
            HostAndServicePorts node = ConversationalQueryRouting.resolveOwnerOrSelectChatNode(topology, retained);
            String nodeUuid = requireNonNull(node.uuid());
            boolean toRetainedOwner = nodeUuid.equals(retained);

            ConversationalQueryRequest request = request(core,
                ConversationalQueryEncoding.statementBody(ConversationalQueryEncoding.RESUME_CHAT_STATEMENT),
                remaining(deadline), options, TracingIdentifiers.SPAN_REQUEST_CONVERSATIONAL_QUERY_RESUME, false,
                chat.chatId(), node.id(), () -> checkTarget(nodeUuid));

            return execute(request)
                .flatMap(ClassicCoreConversationalQueryOps::conversationalMetaData)
                // The owner must be recorded before the RESUME completes.
                .doOnNext(ignored -> chat.owner(nodeUuid))
                .doOnError(err -> {
                  if (!isTargetGone(err)) {
                    updateOwnerAfterFailedResume(chat, err, request.context().lastDispatchedTo() != null, nodeUuid, toRetainedOwner);
                  }
                })
                // Neither of the above runs if the caller cancels, for example when a Kotlin coroutine is cancelled.
                // This runs at most once, and only if no result or error came first.
                .doFinally(signal -> {
                  if (signal == SignalType.CANCEL) {
                    updateOwnerAfterCancelledResume(chat, nodeUuid);
                  }
                });
          }));
    }).onErrorMap(err -> ConversationalQueryErrors.remap(err, null, false)));
  }

  @Override
  public CoreAsyncResponse<CoreConversationalQueryMetaData> endAsync(CoreChatState chat, CoreCommonOptions options) {
    return toResponse(Mono.defer(() -> sendToOwner(chat, OPERATION_END,
            ConversationalQueryEncoding.statementBody(ConversationalQueryEncoding.END_CHAT_STATEMENT), options,
            TracingIdentifiers.SPAN_REQUEST_CONVERSATIONAL_QUERY_END,
            ClassicCoreConversationalQueryOps::conversationalMetaData))
        .doOnNext(ignored -> chat.close()));
  }

  // ASK, PAUSE and END must go to the retained owner.
  // This throws on invalid arguments, so should be called inside Mono.defer.
  private <T> Mono<T> sendToOwner(CoreChatState chat,
                                  String operation,
                                  ObjectNode body,
                                  CoreCommonOptions common,
                                  String spanName,
                                  Function<QueryResponse, Mono<T>> handler) {
    checkChat(chat);
    notNull(common, "Options");
    Duration timeout = timeout(core, common);
    Deadline deadline = Deadline.of(timeout);
    // The owner only changes on PAUSE and RESUME, which the application must not run concurrently with this.
    String owner = chat.owner();
    ChatOperation chatOperation = new ChatOperation(chat.chatId(), owner, operation);

    return core.waitForClusterTopology(timeout)
        .flatMap(initialTopology -> routed(initialTopology, deadline, topology -> {
          // Fails with ConversationalChatCurrentlyUnavailableException if the owner is not resolvable.
          HostAndServicePorts node = ConversationalQueryRouting.resolveOwner(topology, owner, chatOperation);
          return execute(request(core, body, remaining(deadline), common, spanName, false, chat.chatId(), node.id(),
              () -> checkTarget(requireNonNull(node.uuid()))))
              .flatMap(handler);
        }))
        .onErrorMap(err -> ConversationalQueryErrors.remap(err, chatOperation, false));
  }

  /**
   * Checks model inputs the same way BEGIN does.
   * The RFC requires this before attachChat returns a chat, which is a local operation.
   *
   * @throws InvalidArgumentException if the inputs are invalid.
   */
  public static void validateModelInputs(
    @Nullable CoreModelOptions model,
    @Nullable CoreModelCredential credential
  ) {
    ConversationalQueryEncoding.validateModelInputs(model, credential);
  }

  /**
   * Requests for chat operations are sent to a specific node, and cannot be rerouted once created.
   * The RFC requires resolving the node again before each dispatch attempt, so if the node can no longer be used,
   * this makes a new attempt that resolves the node again from the current cluster topology.
   * That is safe, as the request was either not sent, or the retry strategy had decided it could be sent again.
   *
   * @param attempt resolves the node from the topology, and sends the request to it.
   * Its request must check its target with {@link #checkTarget}.
   */
  private <T> Mono<T> routed(ClusterTopology topology,
                             Deadline deadline,
                             Function<ClusterTopology, Mono<T>> attempt) {
    return routed(topology, deadline, attempt, 0);
  }

  private <T> Mono<T> routed(ClusterTopology topology,
                             Deadline deadline,
                             Function<ClusterTopology, Mono<T>> attempt,
                             int retries) {
    return Mono.defer(() -> attempt.apply(topology))
        .onErrorResume(ClassicCoreConversationalQueryOps::isTargetGone, err -> {
          // Backs off, as the topology and the nodes the SDK can dispatch to may briefly disagree.
          Duration backoff = RetryOrchestrator.controlledBackoff(retries);
          Duration remaining = deadline.remaining().orElse(Duration.ZERO);
          if (remaining.compareTo(backoff) <= 0) {
            return Mono.error(new UnambiguousTimeoutException("Timed out while selecting a query node for the conversational query chat", null));
          }
          return Mono.delay(backoff, core.context().environment().scheduler())
              .then(Mono.defer(() -> {
                ClusterTopology current = currentTopology();
                return routed(current == null ? topology : current, deadline, attempt, retries + 1);
              }));
        });
  }

  /**
   * Checked before each retry of a request sent to a specific node.
   * Returns null if the node can still be used, else the exception to fail the request with.
   */
  private @Nullable RuntimeException checkTarget(String nodeUuid) {
    ClusterTopology topology = currentTopology();
    if (topology == null) {
      return null;
    }
    try {
      return ConversationalQueryRouting.isChatNode(topology, nodeUuid) ? null : new TargetGoneException();
    } catch (RuntimeException e) {
      // For example, the cluster no longer supports chats.
      return e;
    }
  }

  /**
   * Whether the request's target node can no longer be used, and the request was not sent or can safely be sent again.
   */
  private static boolean isTargetGone(Throwable err) {
    return err instanceof TargetGoneException
        || (err instanceof RequestCanceledException
        && ((RequestCanceledException) err).reason() == CancellationReason.TARGET_NODE_REMOVED);
  }

  /**
   * Internal signal that a request's target node can no longer be used. Never seen by the user.
   */
  private static class TargetGoneException extends RuntimeException {
    TargetGoneException() {
      super("The query node this request was sent to can no longer be used", null, false, false);
    }
  }

  private static Duration remaining(Deadline deadline) {
    return deadline.remaining()
        .orElseThrow(() -> new UnambiguousTimeoutException("Timed out while selecting a query node for the conversational query chat", null));
  }

  private @Nullable ClusterTopology currentTopology() {
    ClusterConfig config = core.clusterConfig();
    ClusterTopology global = config.globalTopology();
    if (global != null) {
      return global;
    }
    for (ClusterTopologyWithBucket topology : config.bucketTopologies()) {
      return topology;
    }
    return null;
  }

  /**
   * Applies the RFC's routing rules for a RESUME the caller cancelled after it was given to the core.
   * <p>
   * The request may have been dispatched, and its outcome is unknown, so the owner becomes the node it was sent to.
   * This does not check whether the request was actually dispatched, as that would race with the cancellation.
   * Moving the owner when the request was not sent is harmless: the node was either already the owner, or was
   * selected because there was no resolvable owner, and then later chat operations fail with
   * {@link com.couchbase.client.core.error.ConversationalChatCurrentlyUnavailableException} either way.
   */
  static void updateOwnerAfterCancelledResume(
    CoreChatState chat,
    String nodeUuid
  ) {
    chat.owner(nodeUuid);
  }

  /**
   * Applies the RFC's routing rules for a RESUME that did not succeed.
   *
   * @param mayHaveBeenDispatched whether the request may have been sent to the node.
   */
  static void updateOwnerAfterFailedResume(
    CoreChatState chat,
    Throwable err,
    boolean mayHaveBeenDispatched,
    String nodeUuid,
    boolean toRetainedOwner
  ) {
    QueryErrorContext serverError = ConversationalQueryErrors.serverErrorContext(err);
    if (serverError != null) {
      // The query service returned a complete response.  The first top-level error determines the handling.
      int code = serverError.errors().get(0).code();
      if (code == ConversationalQueryErrors.CHAT_ALREADY_LIVE) {
        chat.owner(nodeUuid);
      } else if (code == ConversationalQueryErrors.CHAT_RESUME_FAILED && toRetainedOwner) {
        chat.owner(null);
      }
    } else if (mayHaveBeenDispatched) {
      // The request may have been dispatched, and its outcome is unknown.
      chat.owner(nodeUuid);
    }
  }

  private static void checkChat(CoreChatState chat) {
    notNull(chat, "Chat");
    if (chat.closed()) {
      throw InvalidArgumentException.fromMessage("This chat has been ended, so cannot be used further");
    }
  }

  private static <T> CoreAsyncResponse<T> toResponse(Mono<T> mono) {
    return new CoreAsyncResponse<>(mono.toFuture(), () -> {});
  }

  private Mono<QueryResponse> execute(ConversationalQueryRequest request) {
    return Mono.defer(() -> {
      core.send(request);
      return Reactor
          .wrap(request, request.response(), true)
          .doOnNext(ignored -> request.context().logicallyComplete())
          .doOnError(err -> request.context().logicallyComplete(err))
          .doOnCancel(() -> request.context().logicallyCompleteOnCancel(request));
    });
  }

  private static Mono<CoreConversationalQueryResult> conversationalQueryResult(QueryResponse response) {
    return response
        .rows()
        // This buffers in-memory, same as the non-conversational async query API.
        .collectList()
        .flatMap(rows -> response
            .trailer()
            .map(trailer -> conversationalQueryResult(response.header(), rows, trailer)));
  }

  private static CoreConversationalQueryResult conversationalQueryResult(QueryChunkHeader header,
                                                                         List<QueryChunkRow> rows,
                                                                         QueryChunkTrailer trailer) {
    ConversationalQueryTrailer conversational = trailer.conversational();
    return new CoreConversationalQueryResult(rows, conversationalMetaData(header, trailer),
        conversational == null ? null : conversational.generatedStatement());
  }

  // For the chat lifecycle operations, which return only metadata.
  private static Mono<CoreConversationalQueryMetaData> conversationalMetaData(QueryResponse response) {
    return response
        .rows()
        .then(response.trailer())
        .map(trailer -> conversationalMetaData(response.header(), trailer));
  }

  private static CoreConversationalQueryMetaData conversationalMetaData(QueryChunkHeader header,
                                                                        QueryChunkTrailer trailer) {
    Duration naturalLanguageProcessingTime = null;
    Boolean generatedStatementExecuted = null;
    if (trailer.metrics().isPresent()) {
      JsonNode metrics = Mapper.decodeIntoTree(trailer.metrics().get());
      JsonNode nlpTime = metrics.path("naturalLanguageProcessingTime");
      if (nlpTime.isTextual()) {
        try {
          naturalLanguageProcessingTime = Golang.parseDuration(nlpTime.asText());
        } catch (InvalidArgumentException e) {
          // Skipped rather than failing an operation whose statement may already have executed.
        }
      }
      JsonNode executed = metrics.path("generatedStatementExecuted");
      if (executed.isBoolean()) {
        generatedStatementExecuted = executed.booleanValue();
      }
    }

    ConversationalQueryTrailer conversational = trailer.conversational();
    byte[] requestTokens = conversational == null ? null : conversational.requestTokens();
    byte[] chatTokens = conversational == null ? null : conversational.chatTokens();

    return new CoreConversationalQueryMetaData(
        ClassicCoreQueryMetaData.from(header, trailer),
        requestTokens == null ? null : CoreTokenUsage.fromJson(requestTokens),
        chatTokens == null ? null : CoreTokenUsage.fromJson(chatTokens),
        naturalLanguageProcessingTime,
        generatedStatementExecuted
    );
  }
}

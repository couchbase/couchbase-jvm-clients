/*
 * Copyright 2022 Couchbase, Inc.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package com.couchbase;

import com.couchbase.client.core.cnc.RequestSpan;
import com.couchbase.client.java.ReactiveCollection;
import com.couchbase.client.java.kv.CounterResult;
import com.couchbase.client.java.kv.GetReplicaResult;
import com.couchbase.client.java.kv.GetResult;
import com.couchbase.client.java.kv.MutateInResult;
import com.couchbase.client.java.kv.MutationResult;
import com.couchbase.client.java.kv.ScanResult;
import com.couchbase.client.java.query.ReactiveQueryResult;
import com.couchbase.client.performer.core.commands.SdkCommandExecutor;
import com.couchbase.client.performer.core.perf.Counters;
import com.couchbase.client.performer.core.perf.PerRun;
import com.couchbase.client.protocol.run.Result;
import com.couchbase.client.protocol.sdk.Command;
import com.couchbase.client.protocol.shared.Exception;
import com.couchbase.eventing.EventingHelper;
import com.couchbase.manager.BucketManagerHelper;
import com.couchbase.manager.UserManagerHelper;
import com.couchbase.manager.CollectionManagerHelper;
import com.couchbase.query.ConversationalQueryHelper;
import com.couchbase.query.QueryIndexManagerHelper;
import com.couchbase.search.SearchHelper;
import com.couchbase.stream.FluxStreamer;
import com.couchbase.utils.ClusterConnection;
import com.couchbase.utils.ContentAsUtil;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.time.Duration;
import java.time.Instant;
import java.util.concurrent.ConcurrentHashMap;

import static com.couchbase.JavaPerformer.toSdkAuthenticator;
import static com.couchbase.JavaSdkCommandExecutor.content;
import static com.couchbase.JavaSdkCommandExecutor.convertExceptionShared;
import static com.couchbase.JavaSdkCommandExecutor.convertMutateInSpec;
import static com.couchbase.JavaSdkCommandExecutor.convertScanType;
import static com.couchbase.JavaSdkCommandExecutor.createOptions;
import static com.couchbase.JavaSdkCommandExecutor.populateResult;
import static com.couchbase.JavaSdkCommandExecutor.processGetAllReplicasResult;
import static com.couchbase.JavaSdkCommandExecutor.processScanResult;
import static com.couchbase.JavaSdkCommandExecutor.setSuccess;
import static com.couchbase.JavaSdkCommandExecutor.waitUntilReadyOptions;
import static com.couchbase.client.performer.core.util.TimeUtil.getTimeNow;
import static com.couchbase.client.protocol.streams.Type.STREAM_KV_GET_ALL_REPLICAS;
import static com.couchbase.client.protocol.streams.Type.STREAM_KV_RANGE_SCAN;
import static com.couchbase.search.SearchHelper.handleSearchQueryReactive;
import static com.couchbase.search.SearchHelper.handleSearchReactive;
import static com.couchbase.utils.UserSchedulerUtil.withSchedulerCheck;


/**
 * SdkOperation performs each requested SDK operation
 */
public class ReactiveJavaSdkCommandExecutor extends SdkCommandExecutor {
    private final ClusterConnection connection;
    private final ConcurrentHashMap<String, RequestSpan> spans;

    public ReactiveJavaSdkCommandExecutor(ClusterConnection connection, Counters counters, ConcurrentHashMap<String, RequestSpan> spans) {
        super(counters);
        this.connection = connection;
        this.spans = spans;
    }

    @Override
    protected void performOperation(com.couchbase.client.protocol.sdk.Command op, PerRun perRun) {
        performOperationReactive(op, perRun)
                // A few operations (such as streaming) will intentionally not return a result, so they guarantee
                // the stream.Created is sent first.
                .doOnNext(result -> perRun.resultsStream().enqueue(result))
                .block();
    }

    private Mono<Result> performOperationReactive(com.couchbase.client.protocol.sdk.Command op, PerRun perRun) {
        return Mono.defer(() -> {
            var result = com.couchbase.client.protocol.run.Result.newBuilder();

            if (op.hasInsert()) {
                var request = op.getInsert();
                var collection = connection.collection(request.getLocation()).reactive();
                var content = content(request.getContent());
                var docId = getDocId(request.getLocation());
                var options = createOptions(request, spans);
                result.setInitiated(getTimeNow());
                long start = System.nanoTime();
                Mono<MutationResult> mr;
                if (options == null) mr = collection.insert(docId, content);
                else mr = collection.insert(docId, content, options);
                return withSchedulerCheck(mr).map(r -> {
                    result.setElapsedNanos(System.nanoTime() - start);
                    if (op.getReturnResult()) populateResult(result, r);
                    else setSuccess(result);
                    return result.build();
                });
            } else if (op.hasGet()) {
                var request = op.getGet();
                var collection = connection.collection(request.getLocation()).reactive();
                var docId = getDocId(request.getLocation());
                var options = createOptions(request, spans);
                result.setInitiated(getTimeNow());
                long start = System.nanoTime();
                Mono<GetResult> gr;
                if (options == null) gr = collection.get(docId);
                else gr = collection.get(docId, options);
                return withSchedulerCheck(gr).map(r -> {
                    result.setElapsedNanos(System.nanoTime() - start);
                    if (op.getReturnResult()) populateResult(request.getContentAs(), result, r);
                    else setSuccess(result);
                    return result.build();
                });
            } else if (op.hasGetOrNull()) {
                var request = op.getGetOrNull();
                var collection = connection.collection(request.getLocation()).reactive();
                var docId = getDocId(request.getLocation());
                var options = createOptions(request, spans);
                result.setInitiated(getTimeNow());
                long start = System.nanoTime();
                Mono<GetResult> gr;
                if (options == null) gr = collection.getOrNull(docId);
                else gr = collection.getOrNull(docId, options);
                return withSchedulerCheck(gr)
                        .flatMap(r -> {
                            result.setElapsedNanos(System.nanoTime() - start);
                            if (op.getReturnResult()) populateResult(request.getContentAs(), result, r);
                            else setSuccess(result);
                            return Mono.just(result.build());
                        })
                        // Called if no document was found
                        .switchIfEmpty(Mono.fromSupplier(() -> {
                            result.setElapsedNanos(System.nanoTime() - start);
                            if (op.getReturnResult()) populateResult(request.getContentAs(), result, null);
                            else setSuccess(result);
                            return result.build();
                        }));
            } else if (op.hasRemove()) {
                var request = op.getRemove();
                var collection = connection.collection(request.getLocation()).reactive();
                var docId = getDocId(request.getLocation());
                var options = createOptions(request, spans);
                result.setInitiated(getTimeNow());
                long start = System.nanoTime();
                Mono<MutationResult> mr;
                if (options == null) mr = collection.remove(docId);
                else mr = collection.remove(docId, options);
                result.setElapsedNanos(System.nanoTime() - start);
                return withSchedulerCheck(mr).map(r -> {
                    if (op.getReturnResult()) populateResult(result, r);
                    else setSuccess(result);
                    return result.build();
                });
            } else if (op.hasReplace()) {
                var request = op.getReplace();
                var collection = connection.collection(request.getLocation()).reactive();
                var docId = getDocId(request.getLocation());
                var options = createOptions(request, spans);
                var content = content(request.getContent());
                result.setInitiated(getTimeNow());
                long start = System.nanoTime();
                Mono<MutationResult> mr;
                if (options == null) mr = collection.replace(docId, content);
                else mr = collection.replace(docId, content, options);
                return withSchedulerCheck(mr).map(r -> {
                    result.setElapsedNanos(System.nanoTime() - start);
                    if (op.getReturnResult()) populateResult(result, r);
                    else setSuccess(result);
                    return result.build();
                });
            } else if (op.hasUpsert()) {
                var request = op.getUpsert();
                var collection = connection.collection(request.getLocation()).reactive();
                var docId = getDocId(request.getLocation());
                var options = createOptions(request, spans);
                var content = content(request.getContent());
                result.setInitiated(getTimeNow());
                long start = System.nanoTime();
                Mono<MutationResult> mr;
                if (options == null) mr = collection.upsert(docId, content);
                else mr = collection.upsert(docId, content, options);
                result.setElapsedNanos(System.nanoTime() - start);
                return withSchedulerCheck(mr).map(r -> {
                    if (op.getReturnResult()) populateResult(result, r);
                    else setSuccess(result);
                    return result.build();
                });
            } else if (op.hasRangeScan()) {
                var request = op.getRangeScan();
                var collection = connection.collection(request.getCollection()).reactive();
                var options = createOptions(request, spans);
                var scanType = convertScanType(request);
                result.setInitiated(getTimeNow());
                long start = System.nanoTime();
                Flux<ScanResult> results;
                if (options != null) results = collection.scan(scanType, options);
                else results = collection.scan(scanType);
                result.setElapsedNanos(System.nanoTime() - start);
                var streamer = new FluxStreamer<ScanResult>(withSchedulerCheck(results), perRun, request.getStreamConfig().getStreamId(), request.getStreamConfig(),
                        (ScanResult r) -> processScanResult(request, r),
                        (Throwable err) -> convertException(err));
                perRun.streamerOwner().addAndStart(streamer);
                result.setStream(com.couchbase.client.protocol.streams.Signal.newBuilder()
                        .setCreated(com.couchbase.client.protocol.streams.Created.newBuilder()
                                .setType(STREAM_KV_RANGE_SCAN)
                                .setStreamId(streamer.streamId())));
                return Mono.just(result.build());
            } else if (op.hasClusterCommand()) {
              return handleClusterLevelCommand(op, perRun, result);
            } else if (op.hasBucketCommand()) {
              return handleBucketLevelCommand(op, perRun, result);
            } else if (op.hasScopeCommand()) {
              return handleScopeLevelCommand(op, perRun, result);
            } else if (op.hasCollectionCommand()) {
              return handleCollectionLevelCommand(op, perRun, result);
            } else {
              return Mono.error(new UnsupportedOperationException(new IllegalArgumentException("Unknown operation")));
            }
        });
    }

  private Mono<Result> handleCollectionLevelCommand(Command op, PerRun perRun, Result.Builder result) {
    var clc = op.getCollectionCommand();

    ReactiveCollection collection = null;
    if (clc.hasCollection()) {
      collection = connection.cluster()
              .bucket(clc.getCollection().getBucketName())
              .scope(clc.getCollection().getScopeName())
              .collection(clc.getCollection().getCollectionName())
              .reactive();
    }

    if (clc.hasQueryIndexManager()) {
      return QueryIndexManagerHelper.handleCollectionQueryIndexManagerReactive(collection, spans, op, result);
    }

    if (clc.hasGetReplica()) {
      var request = clc.getGetReplica();
      var docId = getDocId(request.getLocation());
      var strategy = FitReplicaHelper.toSdk(request.getStrategy());
      var options = createOptions(request, spans);

      long start = System.nanoTime();
      var sdkResult = options == null
              ? collection.getReplica(docId, strategy)
              : collection.getReplica(docId, strategy, options);

      return withSchedulerCheck(sdkResult).map(r -> {
        result.setElapsedNanos(System.nanoTime() - start);
        if (op.getReturnResult()) {
          populateResult(result, r, request.getContentAs());
        } else {
          setSuccess(result);
        }
        return result.build();
      });
    }

    if (clc.hasGetAndLock()) {
      var request = clc.getGetAndLock();
      var docId = getDocId(request.getLocation());
      var duration = request.getDuration();
      var options = createOptions(request, spans);
      result.setInitiated(getTimeNow());
      long start = System.nanoTime();
      Mono<GetResult> gr;
      if (options == null) {
        gr = collection.getAndLock(docId, Duration.ofSeconds(duration.getSeconds()));
      } else {
        gr = collection.getAndLock(docId, Duration.ofSeconds(duration.getSeconds()), options);
      }
      return withSchedulerCheck(gr).map(r -> {
        result.setElapsedNanos(System.nanoTime() - start);
        if (op.getReturnResult()) {
          populateResult(request.getContentAs(), result, r);
        } else {
          setSuccess(result);
        }
        return result.build();
      });
    }

    if (clc.hasUnlock()) {
      var request = clc.getUnlock();
      var docId = getDocId(request.getLocation());
      var cas = request.getCas();
      var options = createOptions(request, spans);
      result.setInitiated(getTimeNow());
      long start = System.nanoTime();
      Mono<Void> gr;
      if (options == null) {
        gr = collection.unlock(docId, cas);
      } else {
        gr = collection.unlock(docId, cas, options);
      }
      return withSchedulerCheck(gr).then(Mono.fromCallable(() -> {
        result.setElapsedNanos(System.nanoTime() - start);
        setSuccess(result);
        return result.build();
      }));
    }

    if (clc.hasGetAndTouch()) {
      var request = clc.getGetAndTouch();
      var docId = getDocId(request.getLocation());
      var expiry = request.getExpiry();
      var options = createOptions(request, spans);
      result.setInitiated(getTimeNow());
      long start = System.nanoTime();
      Mono<GetResult> gr;
      if (expiry.hasAbsoluteEpochSecs()) {
        var absolute = Instant.ofEpochSecond(expiry.getAbsoluteEpochSecs());
        if (options == null) {
          gr = collection.getAndTouch(docId, absolute);
        } else {
          gr = collection.getAndTouch(docId, absolute, options);
        }
      } else {
        var relative = Duration.ofSeconds(expiry.getRelativeSecs());
        if (options == null) {
          gr = collection.getAndTouch(docId, relative);
        } else {
          gr = collection.getAndTouch(docId, relative, options);
        }
      }
      return withSchedulerCheck(gr).map(r -> {
        result.setElapsedNanos(System.nanoTime() - start);
        if (op.getReturnResult()) {
          populateResult(request.getContentAs(), result, r);
        } else {
          setSuccess(result);
        }
        return result.build();
      });
    }

    if (clc.hasTouch()) {
      var request = clc.getTouch();
      var docId = getDocId(request.getLocation());
      var options = createOptions(request, spans);
      var expiry = request.getExpiry();
      result.setInitiated(getTimeNow());
      long start = System.nanoTime();
      Mono<MutationResult> mr;
      if (expiry.hasAbsoluteEpochSecs()) {
        var absolute = Instant.ofEpochSecond(expiry.getAbsoluteEpochSecs());
        if (options == null) {
          mr = collection.touch(docId, absolute);
        } else {
          mr = collection.touch(docId, absolute, options);
        }
      } else {
        var relative = Duration.ofSeconds(expiry.getRelativeSecs());
        if (options == null) {
          mr = collection.touch(docId, relative);
        } else {
          mr = collection.touch(docId, relative, options);
        }
      }
      return withSchedulerCheck(mr).map(r -> {
        result.setElapsedNanos(System.nanoTime() - start);
        if (op.getReturnResult()) {
          populateResult(result, r);
        } else {
          setSuccess(result);
        }
        return result.build();
      });
    }

    if (clc.hasExists()) {
      var request = clc.getExists();
      var docId = getDocId(request.getLocation());
      var exists = collection.exists(docId);
      return withSchedulerCheck(exists).map(r -> {
        if (op.getReturnResult()) {
          populateResult(result, r);
        } else {
          setSuccess(result);
        }
        return result.build();
      });
    }

    if (clc.hasMutateIn()) {
      var request = clc.getMutateIn();
      var docId = getDocId(request.getLocation());
      var options = createOptions(request, spans);
      Mono<MutateInResult> mr;
      if (options == null) {
        mr = collection.mutateIn(docId, request.getSpecList().stream().map(v -> convertMutateInSpec(v)).toList());
      } else {
        mr = collection.mutateIn(docId, request.getSpecList().stream().map(v -> convertMutateInSpec(v)).toList(), options);
      }
      return withSchedulerCheck(mr).map(r -> {
        if (op.getReturnResult()) {
          populateResult(result, r, request);
        } else {
          setSuccess(result);
        }
        return result.build();
      });
    }

    if (clc.hasGetAllReplicas()) {
      var request = clc.getGetAllReplicas();
      var docId = getDocId(request.getLocation());
      var options = createOptions(request, spans);
      result.setInitiated(getTimeNow());
      long start = System.nanoTime();
      Flux<GetReplicaResult> results;
      if (options == null) {
        results = collection.getAllReplicas(docId);
      } else {
        results = collection.getAllReplicas(docId, options);
      }
      result.setElapsedNanos(System.nanoTime() - start);
      var streamer = new FluxStreamer<>(withSchedulerCheck(results), perRun, request.getStreamConfig().getStreamId(), request.getStreamConfig(),
              (GetReplicaResult r) -> processGetAllReplicasResult(request, r),
              this::convertException);
      perRun.streamerOwner().addAndStart(streamer);
      result.setStream(com.couchbase.client.protocol.streams.Signal.newBuilder()
              .setCreated(com.couchbase.client.protocol.streams.Created.newBuilder()
                      .setType(STREAM_KV_GET_ALL_REPLICAS)
                      .setStreamId(streamer.streamId())));
      return Mono.just(result.build());
    }

    if (clc.hasGetAnyReplica()) {
      var request = clc.getGetAnyReplica();
      var docId = getDocId(request.getLocation());
      var options = createOptions(request, spans);
      result.setInitiated(getTimeNow());
      long start = System.nanoTime();
      Mono<GetReplicaResult> gr;
      if (options == null) {
        gr = collection.getAnyReplica(docId);
      } else {
        gr = collection.getAnyReplica(docId, options);
      }
      return withSchedulerCheck(gr).map(r -> {
        result.setElapsedNanos(System.nanoTime() - start);
        if (op.getReturnResult()) {
          populateResult(result, r, request.getContentAs());
        } else {
          setSuccess(result);
        }
        return result.build();
      });
    }

    if (clc.hasBinary()) {

      var blc = clc.getBinary();

      if (blc.hasIncrement()) {
        var request = blc.getIncrement();
        var docId = getDocId(request.getLocation());
        var options = createOptions(request, spans);
        result.setInitiated(getTimeNow());
        long start = System.nanoTime();
        Mono<CounterResult> cr;
        if (options == null) {
          cr = collection.binary().increment(docId);
        } else {
          cr = collection.binary().increment(docId, options);
        }
        result.setElapsedNanos(System.nanoTime() - start);
        return withSchedulerCheck(cr).map(r -> {
          if (op.getReturnResult()) {
            populateResult(result, r);
          } else {
            setSuccess(result);
          }
          return result.build();
        });
      }

      if (blc.hasDecrement()) {
        var request = blc.getDecrement();
        var docId = getDocId(request.getLocation());
        var options = createOptions(request, spans);
        result.setInitiated(getTimeNow());
        long start = System.nanoTime();
        Mono<CounterResult> cr;
        if (options == null) {
          cr = collection.binary().decrement(docId);
        } else {
          cr = collection.binary().decrement(docId, options);
        }
        result.setElapsedNanos(System.nanoTime() - start);
        return withSchedulerCheck(cr).map(r -> {
          if (op.getReturnResult()) {
            populateResult(result, r);
          } else {
            setSuccess(result);
          }
          return result.build();
        });
      }

      if (blc.hasAppend()) {
        var request = blc.getAppend();
        var docId = getDocId(request.getLocation());
        var options = createOptions(request, spans);
        result.setInitiated(getTimeNow());
        long start = System.nanoTime();
        Mono<MutationResult> mr;
        if (options == null) {
          mr = collection.binary().append(docId, request.getContent().toByteArray());
        } else {
          mr = collection.binary().append(docId, request.getContent().toByteArray(), options);
        }
        result.setElapsedNanos(System.nanoTime() - start);
        return withSchedulerCheck(mr).map(r -> {
          if (op.getReturnResult()) {
            populateResult(result, r);
          } else {
            setSuccess(result);
          }
          return result.build();
        });
      }

      if (blc.hasPrepend()) {
        var request = blc.getPrepend();
        var docId = getDocId(request.getLocation());
        var options = createOptions(request, spans);
        result.setInitiated(getTimeNow());
        long start = System.nanoTime();
        Mono<MutationResult> mr;
        if (options == null) {
          mr = collection.binary().prepend(docId, request.getContent().toByteArray());
        } else {
          mr = collection.binary().prepend(docId, request.getContent().toByteArray(), options);
        }
        result.setElapsedNanos(System.nanoTime() - start);
        return withSchedulerCheck(mr).map(r -> {
          if (op.getReturnResult()) {
            populateResult(result, r);
          } else {
            setSuccess(result);
          }
          return result.build();
        });
      }
    }

    if (clc.hasLookupIn() || clc.hasLookupInAllReplicas() || clc.hasLookupInAnyReplica()) {
      return LookupInHelper.handleLookupInReactive(perRun, connection, op, this::getDocId, spans);
    }

    return Mono.error(new UnsupportedOperationException("Unknown command " + op));
  }

  private Mono<Result> handleScopeLevelCommand(Command op, PerRun perRun, Result.Builder result) {
    var slc = op.getScopeCommand();
    var scope = connection.cluster().bucket(slc.getScope().getBucketName()).scope(slc.getScope().getScopeName());

    if (slc.hasQuery()) {
      var request = slc.getQuery();
      String query = request.getStatement();

      result.setInitiated(getTimeNow());
      long start = System.nanoTime();

      Mono<ReactiveQueryResult> queryResult;
      if (request.hasOptions()) {
        queryResult = scope.reactive().query(query, createOptions(request, spans));
      } else {
        queryResult = scope.reactive().query(query);
      }

      return returnQueryResult(request, withSchedulerCheck(queryResult), result, start);
    }

    if (slc.hasSearch()) {
      return handleSearchQueryReactive(connection.cluster(), scope, spans, slc.getSearch(), perRun)
              .ofType(Result.class);
    } else if (slc.hasSearchIndexManager()) {
      return Mono.fromSupplier(() -> SearchHelper.handleScopeSearchIndexManager(scope, spans, op));
    }

    if (slc.hasSearchV2()) {
      // Streaming, so intentionally does not return a result.
      return handleSearchReactive(connection.cluster(), scope, spans, slc.getSearchV2(), perRun)
              .ofType(Result.class);
    }

    if (slc.hasEventingFunctionManager()) {
      return EventingHelper.handleScopeEventingFunctionManagerReactive(scope.reactive(), spans, op, result);
    }

    return Mono.error(new UnsupportedOperationException("Unknown command " + op));
  }

  private Mono<Result> handleBucketLevelCommand(Command op, PerRun perRun, Result.Builder result) {
    var blc = op.getBucketCommand();
    var bucket = connection.cluster().reactive().bucket(blc.getBucketName());

    if (blc.hasWaitUntilReady()) {
      var request = blc.getWaitUntilReady();

      logger.info("Calling waitUntilReady on bucket " + bucket + " with timeout " + request.getTimeoutMillis() + " milliseconds.");

      var timeout = Duration.ofMillis(request.getTimeoutMillis());

      Mono<Void> response;

      if (request.hasOptions()) {
        var options = waitUntilReadyOptions(request);
        response = bucket.waitUntilReady(timeout, options);
      } else {
        response = bucket.waitUntilReady(timeout);
      }

      return withSchedulerCheck(response).then(Mono.fromCallable(() -> {
        setSuccess(result);
        return result.build();
      }));
    }
    else if (blc.hasCollectionManager()) {
      return CollectionManagerHelper.handleCollectionManagerReactive(connection.cluster().reactive(), spans, op, result);
    }

    return Mono.error(new UnsupportedOperationException("Unknown command " + op));
  }

  private Mono<Result> handleClusterLevelCommand(Command op, PerRun perRun, Result.Builder result) {
    var clc = op.getClusterCommand();
    var cluster = connection.cluster().reactive();

    if (clc.hasWaitUntilReady()) {
      var request = clc.getWaitUntilReady();
      logger.info("Calling waitUntilReady with timeout " + request.getTimeoutMillis() + " milliseconds.");
      var timeout = Duration.ofMillis(request.getTimeoutMillis());

      Mono<Void> response;

      if (request.hasOptions()) {
        var options = waitUntilReadyOptions(request);
        response = cluster.waitUntilReady(timeout, options);

      } else {
        response = cluster.waitUntilReady(timeout);
      }

      return withSchedulerCheck(response).then(Mono.fromCallable(() -> {
        setSuccess(result);
        return result.build();
      }));

    }
    else if (clc.hasBucketManager()) {
      return BucketManagerHelper.handleBucketManagerReactive(cluster, spans, op, result);
    }
    else if (clc.hasEventingFunctionManager()) {
      return EventingHelper.handleEventingFunctionManagerReactive(cluster, spans, op, result);
    }
    else if (clc.hasUserManager()) {
      return UserManagerHelper.handleUserManagerReactive(cluster, spans, op, result);
    }
    else if (clc.hasConversationalQuery()) {
      // The Java SDK has no reactive Conversational Query API, so this uses the blocking one.
      return Mono.fromSupplier(() -> {
        ConversationalQueryHelper.handleConversationalQuery(connection, spans, op, result);
        return result.build();
      });
    }

    if (clc.hasQueryIndexManager()) {
      return QueryIndexManagerHelper.handleClusterQueryIndexManagerReactive(cluster, spans, op, result);
    }

    if (clc.hasSearch()) {
      // Streaming, so intentionally does not return a result.
      return handleSearchQueryReactive(connection.cluster(), null, spans, clc.getSearch(), perRun)
              .ofType(Result.class);
    }

    if (clc.hasSearchIndexManager()) {
      // Skipping testing the reactive API as this is tertiary functionality, and the reactive API wraps the
      // same underlying logic as the blocking API.
      return Mono.fromSupplier(() -> SearchHelper.handleClusterSearchIndexManager(connection.cluster(), spans, op));
    }

    if (clc.hasSearchV2()) {
      // Streaming, so intentionally does not return a result.
      return handleSearchReactive(connection.cluster(), null, spans, clc.getSearchV2(), perRun)
              .ofType(Result.class);
    }

    if (clc.hasQuery()) {
      var request = clc.getQuery();
      String query = request.getStatement();

      result.setInitiated(getTimeNow());
      long start = System.nanoTime();

      Mono<ReactiveQueryResult> queryResult;
      if (request.hasOptions()) {
        queryResult = connection.cluster().reactive().query(query, createOptions(request, spans));
      } else {
        queryResult = connection.cluster().reactive().query(query);
      }

      return returnQueryResult(request, withSchedulerCheck(queryResult), result, start);
    }

    if (clc.hasAuthenticator()) {
      return Mono.fromCallable(() -> {
        var newAuthenticator = toSdkAuthenticator(clc.getAuthenticator());
        connection.cluster().authenticator(newAuthenticator);
        setSuccess(result);
        return result.build();
      });
    }

    return Mono.error(new UnsupportedOperationException("Unknown command " + op));
  }

  @Override
    protected Exception convertException(Throwable raw) {
        return convertExceptionShared(raw);
    }

  private Mono<Result> returnQueryResult(com.couchbase.client.protocol.sdk.query.Command request, Mono<ReactiveQueryResult> queryResult, Result.Builder result, Long start) {
    return queryResult.flatMap(r -> {
      result.setElapsedNanos(System.nanoTime() - start);

      var contentAs = request.getContentAs();
      var rowType = ContentAsUtil.toJavaClass(contentAs);
      return r.rowsAs(rowType)
              .map(it -> ContentAsUtil.toFitContent(it, contentAs))
              .collectList()
              .zipWith(r.metaData().map(JavaSdkCommandExecutor::convertMetaData))
              .map(fitRowsAndMetadata -> {
                var fitQueryResult = com.couchbase.client.protocol.sdk.query.QueryResult.newBuilder()
                        .addAllContent(fitRowsAndMetadata.getT1())
                        .setMetaData(fitRowsAndMetadata.getT2());

                result.setSdk(com.couchbase.client.protocol.sdk.Result.newBuilder()
                        .setQueryResult(fitQueryResult));
                return result.build();
              });
    });
  }
}

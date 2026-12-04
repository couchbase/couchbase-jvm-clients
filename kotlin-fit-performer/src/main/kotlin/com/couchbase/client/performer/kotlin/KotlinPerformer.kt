/*
 * Copyright (c) 2022 Couchbase, Inc.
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

package com.couchbase.client.performer.kotlin

import com.couchbase.client.core.env.VersionAndGitHash
import com.couchbase.client.kotlin.Cluster
import com.couchbase.client.performer.core.CorePerformer
import com.couchbase.client.performer.core.commands.SdkCommandExecutor
import com.couchbase.client.performer.core.commands.TransactionCommandExecutor
import com.couchbase.client.performer.core.perf.Counters
import com.couchbase.client.performer.kotlin.util.ClusterConnection
import com.couchbase.client.protocol.performer.PerformerCapsFetchResponse
import com.couchbase.client.protocol.run.Workloads
import com.couchbase.client.protocol.sdk.Caps
import com.couchbase.client.protocol.shared.API
import com.couchbase.client.protocol.shared.ClusterConnectionCloseRequest
import com.couchbase.client.protocol.shared.ClusterConnectionCloseResponse
import com.couchbase.client.protocol.shared.ClusterConnectionCreateRequest
import com.couchbase.client.protocol.shared.ClusterConnectionCreateResponse
import com.couchbase.client.protocol.shared.DisconnectConnectionsRequest
import com.couchbase.client.protocol.shared.DisconnectConnectionsResponse
import io.grpc.ServerBuilder
import io.grpc.Status
import io.grpc.stub.StreamObserver
import kotlinx.coroutines.runBlocking
import org.slf4j.LoggerFactory
import com.couchbase.client.protocol.performer.Caps as PerformerCaps

class KotlinPerformer : CorePerformer() {
    private val clusterConnections: MutableMap<String, ClusterConnection> = mutableMapOf()
    private val logger = LoggerFactory.getLogger(KotlinPerformer::class.java)

    override fun customisePerformerCaps(response: PerformerCapsFetchResponse.Builder) {
        response.setLibraryVersion(VersionAndGitHash.from(Cluster::class.java).version())
        response.setPerformerUserAgent("kotlin")
            .addSdkImplementationCaps(Caps.SDK_PRESERVE_EXPIRY)
            .addSdkImplementationCaps(Caps.SDK_KV_RANGE_SCAN)
            .addSdkImplementationCaps(Caps.SDK_QUERY)
            .addSdkImplementationCaps(Caps.SDK_BUCKET_MANAGEMENT)
            .addSdkImplementationCaps(Caps.SDK_COLLECTION_MANAGEMENT)
            .addSdkImplementationCaps(Caps.SDK_MANAGEMENT_HISTORY_RETENTION)
            .addSdkImplementationCaps(Caps.SDK_SEARCH)
            .addSdkImplementationCaps(Caps.SDK_SCOPE_SEARCH)
            .addSdkImplementationCaps(Caps.SDK_VECTOR_SEARCH)
            .addSdkImplementationCaps(Caps.SDK_VECTOR_SEARCH_BASE64)
            .addSdkImplementationCaps(Caps.SDK_PREFILTER_VECTOR_SEARCH)
            .addSdkImplementationCaps(Caps.SDK_SEARCH_SCORE_FUSION)
            .addSdkImplementationCaps(Caps.SDK_SEARCH_CUSTOM_SCRIPT_QUERIES)
            .addSdkImplementationCaps(Caps.SDK_SEARCH_INDEX_MANAGEMENT)
            .addSdkImplementationCaps(Caps.SDK_SCOPE_SEARCH_INDEX_MANAGEMENT)
            .addSdkImplementationCaps(Caps.SDK_BUCKET_SETTINGS_NUM_VBUCKETS)
            .addSdkImplementationCaps(Caps.SDK_QUERY_2120)
            .addSdkImplementationCaps(Caps.SDK_HTTP_400_INVALID_ARGUMENT)
            .addSdkImplementationCaps(Caps.SDK_USER_MANAGER)
            .addSdkImplementationCaps(Caps.SDK_USER_MANAGER_GET_ALL_USERS_RETURNS_ALL_DOMAINS)
            .addSdkImplementationCaps(Caps.SDK_USER_MANAGER_NON_STANDARD_ERROR_HANDLING)
            .addSdkImplementationCaps(Caps.SDK_USER_MANAGER_ROLE_WILDCARDS_NOT_RESET)
            .addSdkImplementationCaps(Caps.SDK_TRACKS_BUCKET_INCARNATION)
            .addSdkImplementationCaps(Caps.SDK_SUBDOC_INCREASED_MAX_PATHS)
            .addSdkImplementationCaps(Caps.SDK_CONVERSATIONAL_QUERY)
            .addPerformerCaps(PerformerCaps.CLUSTER_CONFIG_CERT)
            .addPerformerCaps(PerformerCaps.CLUSTER_CONFIG_INSECURE)
    }

    override fun clusterConnectionCreate(
        request: ClusterConnectionCreateRequest,
        responseObserver: StreamObserver<ClusterConnectionCreateResponse>,
    ) {
        try {
            val connection = ClusterConnection(request)
            clusterConnections[request.clusterConnectionId] = connection
            logger.info("Established connection to cluster at IP: {} with user {} and id {}", request.clusterHostname, request.clusterUsername, request.clusterConnectionId)
            responseObserver.onNext(
                ClusterConnectionCreateResponse.newBuilder()
                    .setClusterConnectionCount(clusterConnections.size)
                    .build()
            )
            responseObserver.onCompleted()
        } catch (err: Exception) {
            logger.error("Operation failed during clusterConnectionCreate due to {}", err.message)
            responseObserver.onError(Status.ABORTED.withDescription(err.toString()).asException())
        }
    }

    override fun clusterConnectionClose(
        request: ClusterConnectionCloseRequest,
        responseObserver: StreamObserver<ClusterConnectionCloseResponse>,
    ) {
        try {
            clusterConnections.remove(request.clusterConnectionId)!!.close()
            responseObserver.onNext(
                ClusterConnectionCloseResponse.newBuilder()
                    .setClusterConnectionCount(clusterConnections.size)
                    .build()
            )
            responseObserver.onCompleted()
        } catch (err: Exception) {
            responseObserver.onError(Status.ABORTED.withDescription(err.toString()).asException())
        }
    }

    override fun disconnectConnections(
        request: DisconnectConnectionsRequest,
        responseObserver: StreamObserver<DisconnectConnectionsResponse>,
    ) {
        // Closes every connection, even if closing one fails.
        clusterConnections.keys.toList().forEach { id ->
            val connection = clusterConnections.remove(id) ?: return@forEach
            try {
                connection.close()
            } catch (err: Exception) {
                logger.warn("Failed to close cluster connection {}", id, err)
            }
        }
        responseObserver.onNext(DisconnectConnectionsResponse.newBuilder().build())
        responseObserver.onCompleted()
    }

    override fun executor(workloads: Workloads, counters: Counters, api: API): SdkCommandExecutor? {
        return if (api != API.DEFAULT) null
        else KotlinSdkCommandExecutor(clusterConnections[workloads.clusterConnectionId]!!, counters)
    }

    override fun transactionsExecutor(workloads: Workloads, counters: Counters): TransactionCommandExecutor? {
        return null
    }
}


fun main() {
    val logger = LoggerFactory.getLogger(KotlinPerformer::class.java)
    val port = 8060

    // ResourceLeakDetector.setLevel(ResourceLeakDetector.Level.PARANOID);
    val server = ServerBuilder.forPort(port)
        .addService(KotlinPerformer())
        .build()
    server.start()
    logger.info("Server Started at {}", server.port)
    server.awaitTermination()
}

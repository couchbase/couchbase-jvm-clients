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
package com.couchbase.client.performer.scala.util

import com.couchbase.client.performer.core.conversational.ChatRegistry
import com.couchbase.client.protocol.shared.{ClusterConnectionCreateRequest, DocLocation}
import com.couchbase.client.protocol.transactions.DocId
import com.couchbase.client.scala.query.conversational.ConversationalQuery.Chat
import com.couchbase.client.scala.{Cluster, ClusterOptions, Collection}
import org.slf4j.LoggerFactory

import scala.concurrent.duration._

class ClusterConnection(req: ClusterConnectionCreateRequest, getCluster: () => ClusterConnection) {
  private val logger   = LoggerFactory.getLogger(classOf[ClusterConnection])
  private val hostname = req.getClusterHostname
  logger.info("Attempting connection to cluster " + hostname)

  val (cluster, env) = OptionsUtil.convertClusterConfig(req, getCluster) match {
    case Some(env) =>
      val built = env.build.get
      val opts  =
        ClusterOptions.create(req.getClusterUsername, req.getClusterPassword).environment(built)
      (Cluster.connect(hostname, opts).get, Some(built))
    case _ => (Cluster.connect(hostname, req.getClusterUsername, req.getClusterPassword).get, None)
  }

  def collection(loc: DocLocation): Collection = {
    val coll = {
      if (loc.hasPool) loc.getPool.getCollection
      else if (loc.hasSpecific) loc.getSpecific.getCollection
      else if (loc.hasUuid) loc.getUuid.getCollection
      else throw new UnsupportedOperationException("Unknown DocLocation type")
    }

    collection(coll)
  }

  def collection(docId: DocId): Collection = {
    collection(
      com.couchbase.client.protocol.shared.Collection.newBuilder
        .setBucketName(docId.getBucketName)
        .setScopeName(docId.getScopeName)
        .setCollectionName(docId.getCollectionName)
        .build
    )
  }

  def collection(coll: com.couchbase.client.protocol.shared.Collection): Collection = {
    cluster.bucket(coll.getBucketName).scope(coll.getScopeName).collection(coll.getCollectionName)
  }

  // Conversational Query chats, keyed by the driver's chat_ref.
  val conversationalQueryChats = new ChatRegistry[Chat]()

  /** Ends any stored chats, then disconnects. */
  def close(): Unit = {
    try {
      conversationalQueryChats.endAll((chat, timeout) =>
        chat.end(Chat.EndOptions().timeout(timeout.toNanos.nanos)).get
      )
    } finally {
      cluster.disconnect()
      env.foreach(e => e.shutdown())
    }
  }
}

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
package com.couchbase.utils;


import com.couchbase.client.core.Core;
import com.couchbase.client.core.env.Authenticator;
import com.couchbase.client.core.io.CollectionIdentifier;
import com.couchbase.client.java.Cluster;
import com.couchbase.client.java.ClusterOptions;
import com.couchbase.client.java.Collection;
import com.couchbase.client.java.env.ClusterEnvironment;
import com.couchbase.client.java.query.conversational.ConversationalQueryChat;
import com.couchbase.client.performer.core.conversational.ChatRegistry;
import com.couchbase.client.protocol.shared.DocLocation;
import com.couchbase.client.protocol.transactions.DocId;

import javax.annotation.Nullable;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.function.Consumer;

import static com.couchbase.client.java.query.conversational.ConversationalEndOptions.endOptions;


public class ClusterConnection {
    private final Cluster cluster;
    @Nullable private final ClusterEnvironment environmentOwnedByCaller;
    public final Authenticator authenticator;
    // Commands to run when this ClusterConnection is being closed.  Allows closing other related resources that have
    // the same lifetime.
    private final List<Runnable> onClusterConnectionClose;
    // Conversational Query chats, keyed by the driver's chat_ref.
    private final ChatRegistry<ConversationalQueryChat> conversationalQueryChats = new ChatRegistry<>();

    public ClusterConnection(String hostname,
                             Authenticator authenticator,
                             @Nullable ClusterEnvironment.Builder config,
                             ArrayList<Runnable> onClusterConnectionClose)  {
      this.authenticator = authenticator;
      this.onClusterConnectionClose = onClusterConnectionClose;

        var co = ClusterOptions.clusterOptions(authenticator);
        if (config != null) {
            this.environmentOwnedByCaller = config.build();
            co.environment(this.environmentOwnedByCaller);
        }
        else {
            this.environmentOwnedByCaller = null;
        }

        this.cluster = Cluster.connect(hostname, co);
    }

    public ClusterConnection(String hostname,
                             Authenticator authenticator,
                             @Nullable Consumer<ClusterEnvironment.Builder> config,
                             ArrayList<Runnable> onClusterConnectionClose)  {
        this.authenticator = authenticator;
        this.onClusterConnectionClose = onClusterConnectionClose;

        var co = ClusterOptions.clusterOptions(authenticator)
                .environment(env -> {
                    if (config != null) {
                        config.accept(env);
                    }
                });
        // The SDK will manage things instead in this mode
        this.environmentOwnedByCaller = null;

        this.cluster = Cluster.connect(hostname, co);
    }

    public Cluster cluster(){
        return cluster;
    }

    public Core core() {
        return cluster.core();
    }

    public ChatRegistry<ConversationalQueryChat> conversationalQueryChats() {
        return conversationalQueryChats;
    }

    public Collection collection(DocId docId) {
        return cluster.bucket(docId.getBucketName())
                .scope(docId.getScopeName())
                .collection(docId.getCollectionName());
    }

    public Collection collection(DocLocation loc) {
        com.couchbase.client.protocol.shared.Collection coll = null;

        if (loc.hasPool()) {
            coll = loc.getPool().getCollection();
        }
        else if (loc.hasSpecific()) {
            coll = loc.getSpecific().getCollection();
        }
        else if (loc.hasUuid()) {
            coll = loc.getUuid().getCollection();
        }
        else {
            throw new UnsupportedOperationException("Unknown DocLocation type");
        }

        var bucket = cluster.bucket(coll.getBucketName());
        return bucket
                .scope(coll.getScopeName())
                .collection(coll.getCollectionName());
    }

    public Collection collection(com.couchbase.client.protocol.shared.Collection coll) {
        var bucket = cluster.bucket(coll.getBucketName());
        return bucket
                .scope(coll.getScopeName())
                .collection(coll.getCollectionName());
    }

    public void close() {
        try {
            conversationalQueryChats.endAll((chat, timeout) -> chat.end(endOptions().timeout(timeout)));
        } finally {
            cluster.disconnect();
            if (environmentOwnedByCaller != null) {
                environmentOwnedByCaller.shutdown();
            }
            onClusterConnectionClose.forEach(Runnable::run);
        }
    }

    public void waitUntilReady(CollectionIdentifier collection) {
        var bucket = cluster.bucket(collection.bucket());
        bucket.waitUntilReady(Duration.ofSeconds(10));
    }
}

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

package com.couchbase.client.java.query.conversational;

import com.couchbase.client.core.CoreKeyspace;
import com.couchbase.client.core.annotation.Stability;
import com.couchbase.client.java.Collection;

import java.util.Objects;

import static com.couchbase.client.core.util.Validators.notNull;
import static com.couchbase.client.core.util.Validators.notNullOrEmpty;

/**
 * A collection that a {@link ConversationalQuery} may use, identified by its bucket, scope, and collection names.
 * <p>
 * Unlike a {@link Collection}, creating a keyspace does not require opening the bucket.
 */
@Stability.Volatile
public final class ConversationalKeyspace {
  private final String bucket;
  private final String scope;
  private final String collection;

  private ConversationalKeyspace(
    String bucket,
    String scope,
    String collection
  ) {
    this.bucket = notNullOrEmpty(bucket, "Bucket name");
    this.scope = notNullOrEmpty(scope, "Scope name");
    this.collection = notNullOrEmpty(collection, "Collection name");
  }

  /**
   * Returns a keyspace with the given bucket, scope, and collection names.
   */
  public static ConversationalKeyspace create(
    String bucket,
    String scope,
    String collection
  ) {
    return new ConversationalKeyspace(bucket, scope, collection);
  }

  /**
   * Returns the keyspace of the given collection.
   */
  public static ConversationalKeyspace fromCollection(Collection collection) {
    notNull(collection, "Collection");
    return new ConversationalKeyspace(collection.bucketName(), collection.scopeName(), collection.name());
  }

  public String bucket() {
    return bucket;
  }

  public String scope() {
    return scope;
  }

  public String collection() {
    return collection;
  }

  CoreKeyspace toCore() {
    return new CoreKeyspace(bucket, scope, collection);
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    ConversationalKeyspace that = (ConversationalKeyspace) o;
    return bucket.equals(that.bucket)
      && scope.equals(that.scope)
      && collection.equals(that.collection);
  }

  @Override
  public int hashCode() {
    return Objects.hash(bucket, scope, collection);
  }

  @Override
  public String toString() {
    return "ConversationalKeyspace{" +
      "bucket='" + bucket + '\'' +
      ", scope='" + scope + '\'' +
      ", collection='" + collection + '\'' +
      '}';
  }
}

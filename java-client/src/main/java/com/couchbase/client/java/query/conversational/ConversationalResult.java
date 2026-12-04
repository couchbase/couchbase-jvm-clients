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

import com.couchbase.client.core.annotation.Stability;
import com.couchbase.client.core.api.query.CoreConversationalQueryResult;
import com.couchbase.client.core.error.DecodingFailureException;
import com.couchbase.client.java.codec.JsonSerializer;
import com.couchbase.client.java.codec.TypeRef;
import com.couchbase.client.java.json.JsonObject;

import java.util.List;
import java.util.Optional;

import static java.util.Objects.requireNonNull;
import static java.util.stream.Collectors.toList;

/**
 * The result of a conversational query, or of {@link ConversationalQueryChat#ask}.
 * <p>
 * It holds the statement the query service generated, if any, and the rows returned by executing it.
 */
@Stability.Volatile
public final class ConversationalResult {
  private final CoreConversationalQueryResult internal;
  private final JsonSerializer serializer;

  @Stability.Internal
  public ConversationalResult(
    CoreConversationalQueryResult internal,
    JsonSerializer serializer
  ) {
    this.internal = requireNonNull(internal);
    this.serializer = requireNonNull(serializer);
  }

  /**
   * The statement the query service generated from the prompt, if it returned one.
   */
  public Optional<String> generatedStatement() {
    return Optional.ofNullable(internal.generatedStatement());
  }

  /**
   * Returns all rows, converted into {@link JsonObject}s.
   * <p>
   * There are no rows if the query service did not execute the generated statement.
   *
   * @throws DecodingFailureException if any row could not be successfully deserialized.
   */
  public List<JsonObject> rowsAsObject() {
    return rowsAs(JsonObject.class);
  }

  /**
   * Returns all rows, converted into instances of the target class.
   * <p>
   * There are no rows if the query service did not execute the generated statement.
   *
   * @param target the target class to deserialize into.
   * @throws DecodingFailureException if any row could not be successfully deserialized.
   */
  public <T> List<T> rowsAs(Class<T> target) {
    return internal.rows().stream()
      .map(row -> serializer.deserialize(target, row.data()))
      .collect(toList());
  }

  /**
   * Returns all rows, converted into instances of the target type.
   * <p>
   * There are no rows if the query service did not execute the generated statement.
   *
   * @param target the target type to deserialize into.
   * @throws DecodingFailureException if any row could not be successfully deserialized.
   */
  public <T> List<T> rowsAs(TypeRef<T> target) {
    return internal.rows().stream()
      .map(row -> serializer.deserialize(target, row.data()))
      .collect(toList());
  }

  /**
   * Returns the metadata associated with this request.
   */
  public ConversationalMetaData metaData() {
    return new ConversationalMetaData(internal.metaData());
  }
}

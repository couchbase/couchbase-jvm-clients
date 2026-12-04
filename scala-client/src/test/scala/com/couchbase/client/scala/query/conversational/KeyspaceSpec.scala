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

package com.couchbase.client.scala.query.conversational

import com.couchbase.client.core.CoreKeyspace
import com.couchbase.client.core.error.InvalidArgumentException
import com.couchbase.client.scala.query.conversational.ConversationalQuery.Keyspace
import org.junit.jupiter.api.Assertions.{assertEquals, assertThrows}
import org.junit.jupiter.api.Test

import scala.jdk.CollectionConverters._

class KeyspaceSpec {

  @Test
  def convertsToCore(): Unit = {
    assertEquals(
      List(new CoreKeyspace("tenant.eu", "s", "c")).asJava,
      ConversationalQuery.toCore(Seq(Keyspace("tenant.eu", "s", "c")))
    )
  }

  @Test
  def rejectsEmptyOrNullNames(): Unit = {
    assertThrows(
      classOf[InvalidArgumentException],
      () => ConversationalQuery.toCore(Seq(Keyspace("", "s", "c")))
    )
    assertThrows(
      classOf[InvalidArgumentException],
      () => ConversationalQuery.toCore(Seq(Keyspace("b", null, "c")))
    )
  }

  @Test
  def rejectsNullKeyspace(): Unit = {
    assertThrows(classOf[InvalidArgumentException], () => ConversationalQuery.toCore(Seq(null)))
    assertThrows(classOf[InvalidArgumentException], () => ConversationalQuery.toCore(null))
  }
}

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

package com.couchbase.client.scala

import com.couchbase.client.core.util.ConnectionString
import com.couchbase.client.scala.env.{ClusterEnvironment, PasswordAuthenticator}
import org.junit.jupiter.api.Assertions.{assertFalse, assertTrue}
import org.junit.jupiter.api.Test

import scala.concurrent.Await
import scala.concurrent.duration._

class ClusterDisconnectSpec {

  @Test
  def shutsDownOwnedEnvironment(): Unit = {
    val env = ClusterEnvironment.Builder(owned = true).build.get
    connectAndDisconnect(env)
    assertTrue(env.coreEnv.scheduler.isDisposed)
  }

  @Test
  def doesNotShutDownExternalEnvironment(): Unit = {
    val env = ClusterEnvironment.Builder(owned = false).build.get
    try {
      connectAndDisconnect(env)
      assertFalse(env.coreEnv.scheduler.isDisposed)
    } finally {
      env.shutdown()
    }
  }

  private def connectAndDisconnect(env: ClusterEnvironment): Unit = {
    val cluster = new AsyncCluster(
      env,
      PasswordAuthenticator("user", "password"),
      ConnectionString.create("couchbase://127.0.0.1")
    )
    Await.result(cluster.disconnect(), 1.minute)
  }
}

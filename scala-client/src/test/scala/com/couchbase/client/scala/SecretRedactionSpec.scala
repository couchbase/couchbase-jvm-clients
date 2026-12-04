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

package com.couchbase.client.scala

import com.couchbase.client.scala.env.{PasswordAuthenticator, TrustStoreFile}
import org.junit.jupiter.api.Test

import java.nio.file.Paths

class SecretRedactionSpec {
  private val Secret = "dummy-secret-marker"

  private def assertRedacted(value: Any, expected: String): Unit = {
    val s = value.toString
    assert(!s.contains(Secret), s)
    assert(s == expected, s)
  }

  @Test
  def passwordAuthenticator(): Unit = {
    assertRedacted(PasswordAuthenticator("user", Secret), "PasswordAuthenticator(user, <redacted>)")
  }

  @Test
  def clusterOptions(): Unit = {
    assertRedacted(
      ClusterOptions.create("user", Secret),
      "ClusterOptions(PasswordAuthenticator(user, <redacted>),None)"
    )
  }

  @Test
  def trustStoreFile(): Unit = {
    assertRedacted(
      TrustStoreFile(Paths.get("store.jks"), Secret, Some("JKS")),
      "TrustStoreFile(store.jks, <redacted>, Some(JKS))"
    )
  }
}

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

package com.couchbase.client.scala.manager

import com.couchbase.client.scala.manager.analytics.AnalyticsLink.S3ExternalAnalyticsLink
import com.couchbase.client.scala.manager.analytics.{
  AnalyticsClientCertificate,
  AnalyticsEncryptionLevel,
  UsernameAndPassword
}
import com.couchbase.client.scala.manager.eventing.EventingFunctionUrlAuth
import com.couchbase.client.scala.manager.user.User
import org.junit.jupiter.api.Test

class SecretRedactionManagerSpec {
  private val Secret = "dummy-secret-marker"

  private def assertRedacted(value: Any, expected: String): Unit = {
    val s = value.toString
    assert(!s.contains(Secret), s)
    assert(s == expected, s)
  }

  @Test
  def s3ExternalAnalyticsLink(): Unit = {
    assertRedacted(
      S3ExternalAnalyticsLink("dv", "link", "keyId", Secret, Secret, "region", "endpoint"),
      "S3ExternalAnalyticsLink(dv, link, keyId, <redacted>, <redacted>, region, endpoint)"
    )
  }

  @Test
  def usernameAndPassword(): Unit = {
    assertRedacted(
      AnalyticsEncryptionLevel.Half(UsernameAndPassword("user", Secret)),
      "Half(UsernameAndPassword(user, <redacted>))"
    )
  }

  @Test
  def analyticsClientCertificate(): Unit = {
    assertRedacted(
      AnalyticsEncryptionLevel.Full("ca", Right(AnalyticsClientCertificate("cert", Secret))),
      "Full(ca,Right(AnalyticsClientCertificate(cert, <redacted>)))"
    )
  }

  @Test
  def eventingUrlAuth(): Unit = {
    assertRedacted(
      EventingFunctionUrlAuth.Basic("user", Some(Secret)),
      "Basic(user, Some(<redacted>))"
    )
    assertRedacted(EventingFunctionUrlAuth.Basic("user", None), "Basic(user, None)")
    assertRedacted(
      EventingFunctionUrlAuth.Digest("user", Some(Secret)),
      "Digest(user, Some(<redacted>))"
    )
    assertRedacted(EventingFunctionUrlAuth.Bearer(Secret), "Bearer(<redacted>)")
  }

  @Test
  def user(): Unit = {
    assertRedacted(
      User("user").password(Secret),
      "User(user, , List(), List(), Some(<redacted>))"
    )
    assertRedacted(User("user"), "User(user, , List(), List(), None)")
  }
}

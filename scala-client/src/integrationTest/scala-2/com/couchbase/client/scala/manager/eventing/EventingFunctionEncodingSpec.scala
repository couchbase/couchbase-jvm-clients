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
package com.couchbase.client.scala.manager.eventing

import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Test

import java.nio.charset.StandardCharsets.UTF_8

/** Not an integration test: the eventing classes are only built for Scala 2, so this lives with the Scala 2 tests. */
class EventingFunctionEncodingSpec {
  private val keyspace = EventingFunctionKeyspace("bucket", Some("scope"), Some("collection"))

  private val function = EventingFunction(
    "fn",
    "function OnUpdate(doc, meta) {}",
    keyspace,
    keyspace.copy(collection = Some("meta")),
    urlBindings = Some(
      Seq(
        EventingFunctionUrlBinding(
          "https://none.example.com",
          "noAuth",
          EventingFunctionUrlAuth.None,
          allowCookies = false,
          validateSslCertificate = true
        ),
        EventingFunctionUrlBinding(
          "https://basic.example.com",
          "basicAuth",
          EventingFunctionUrlAuth.Basic("basicUser", Some("basicPassword")),
          allowCookies = true,
          validateSslCertificate = false
        ),
        EventingFunctionUrlBinding(
          "https://digest.example.com",
          "digestAuth",
          EventingFunctionUrlAuth.Digest("digestUser", Some("digestPassword")),
          allowCookies = true,
          validateSslCertificate = true
        ),
        EventingFunctionUrlBinding(
          "https://bearer.example.com",
          "bearerAuth",
          EventingFunctionUrlAuth.Bearer("bearerKey"),
          allowCookies = true,
          validateSslCertificate = true
        )
      )
    ),
    constantBindings = Some(Seq(EventingFunctionConstantBinding("myConstant", "42")))
  )

  private def depcfg(): ujson.Value =
    ujson.read(new String(AsyncEventingFunctionManagerShared.encodeFunction(function), UTF_8))(
      "depcfg"
    )

  @Test
  def encodesUrlBindingsWithServerFieldNames(): Unit = {
    val curl = depcfg()("curl").arr

    assertEquals(
      ujson.Obj(
        "value"                    -> "noAuth",
        "hostname"                 -> "https://none.example.com",
        "allow_cookies"            -> false,
        "validate_ssl_certificate" -> true,
        "auth_type"                -> "no-auth"
      ),
      curl(0)
    )
    assertEquals(
      ujson.Obj(
        "value"                    -> "basicAuth",
        "hostname"                 -> "https://basic.example.com",
        "allow_cookies"            -> true,
        "validate_ssl_certificate" -> false,
        "auth_type"                -> "basic",
        "username"                 -> "basicUser",
        "password"                 -> "basicPassword"
      ),
      curl(1)
    )
    assertEquals(
      ujson.Obj(
        "value"                    -> "digestAuth",
        "hostname"                 -> "https://digest.example.com",
        "allow_cookies"            -> true,
        "validate_ssl_certificate" -> true,
        "auth_type"                -> "digest",
        "username"                 -> "digestUser",
        "password"                 -> "digestPassword"
      ),
      curl(2)
    )
    assertEquals(
      ujson.Obj(
        "value"                    -> "bearerAuth",
        "hostname"                 -> "https://bearer.example.com",
        "allow_cookies"            -> true,
        "validate_ssl_certificate" -> true,
        "auth_type"                -> "bearer",
        "bearer_key"               -> "bearerKey"
      ),
      curl(3)
    )
  }

  @Test
  def encodesConstantBindingsWithServerFieldNames(): Unit = {
    assertEquals(
      ujson.Arr(ujson.Obj("value" -> "myConstant", "literal" -> "42")),
      depcfg()("constants")
    )
  }

  @Test
  def decodesBindingsReturnedByServer(): Unit = {
    // As returned by Couchbase Server 8.0.3, which redacts secrets.
    val json =
      """{
        |  "appname": "fn",
        |  "appcode": "function OnUpdate(doc, meta) {}",
        |  "depcfg": {
        |    "source_bucket": "bucket", "source_scope": "scope", "source_collection": "collection",
        |    "metadata_bucket": "bucket", "metadata_scope": "scope", "metadata_collection": "meta",
        |    "curl": [
        |      {"hostname": "https://basic.example.com", "value": "basicAuth", "auth_type": "basic",
        |       "allow_cookies": true, "validate_ssl_certificate": true,
        |       "username": "basicUser", "password": "*****", "bearer_key": "*****"},
        |      {"hostname": "https://bearer.example.com", "value": "bearerAuth", "auth_type": "bearer",
        |       "allow_cookies": false, "validate_ssl_certificate": false,
        |       "username": "", "password": "*****", "bearer_key": "*****"}
        |    ],
        |    "constants": [{"value": "myConstant", "literal": "42"}]
        |  },
        |  "settings": {}
        |}""".stripMargin

    val decoded = AsyncEventingFunctionManagerShared.decodeFunction(json.getBytes(UTF_8)).get

    assertEquals(
      Some(
        Seq(
          EventingFunctionUrlBinding(
            "https://basic.example.com",
            "basicAuth",
            EventingFunctionUrlAuth.Basic("basicUser", None),
            allowCookies = true,
            validateSslCertificate = true
          ),
          EventingFunctionUrlBinding(
            "https://bearer.example.com",
            "bearerAuth",
            EventingFunctionUrlAuth.Bearer("*****"),
            allowCookies = false,
            validateSslCertificate = false
          )
        )
      ),
      decoded.urlBindings
    )
    assertEquals(Some(Seq(EventingFunctionConstantBinding("myConstant", "42"))), decoded.constantBindings)
  }
}

/*
 * Copyright 2026 Couchbase, Inc.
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

package com.couchbase.client.kotlin.manager.user

import com.couchbase.client.core.deps.com.fasterxml.jackson.databind.node.ObjectNode
import com.couchbase.client.core.json.Mapper
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertNull
import org.junit.jupiter.api.Test
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.ValueSource
import java.time.Instant

internal class UserAndMetadataTest {

    @ParameterizedTest
    @ValueSource(
        strings = [
            "2026-12-15T08:31:40.000Z",
            "2026-12-15T08:31:40Z",
            "2026-12-15T09:31:40+01:00",
        ]
    )
    fun `parses password change date`(passwordChangeDate: String) {
        val user = parse(""","password_change_date":"$passwordChangeDate"""")
        assertEquals(Instant.parse("2026-12-15T08:31:40Z"), user.passwordChanged)
    }

    @Test
    fun `password change date is optional`() {
        assertNull(parse("").passwordChanged)
    }

    private fun parse(extraFields: String): UserAndMetadata {
        val json = """{"id":"alice","domain":"local","roles":[],"groups":[],"external_groups":[],"name":""$extraFields}"""
        return UserAndMetadata.parse(Mapper.decodeIntoTree(json.toByteArray()) as ObjectNode)
    }
}

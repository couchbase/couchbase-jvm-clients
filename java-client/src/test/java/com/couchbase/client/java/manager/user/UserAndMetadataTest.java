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

package com.couchbase.client.java.manager.user;

import com.couchbase.client.core.json.Mapper;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.time.Instant;
import java.util.Optional;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.junit.jupiter.api.Assertions.assertEquals;

class UserAndMetadataTest {

  @ParameterizedTest
  @ValueSource(strings = {
    "2026-12-15T08:31:40.000Z",
    "2026-12-15T08:31:40Z",
    "2026-12-15T09:31:40+01:00",
  })
  void parsesPasswordChangeDate(String passwordChangeDate) {
    UserAndMetadata user = decode(",\"password_change_date\":\"" + passwordChangeDate + "\"");
    assertEquals(Optional.of(Instant.parse("2026-12-15T08:31:40Z")), user.passwordChanged());
  }

  @Test
  void passwordChangeDateIsOptional() {
    assertEquals(Optional.empty(), decode("").passwordChanged());
  }

  private static UserAndMetadata decode(String extraFields) {
    String json = "{\"id\":\"alice\",\"domain\":\"local\",\"roles\":[],\"groups\":[],\"external_groups\":[],\"name\":\"\"" + extraFields + "}";
    return Mapper.decodeInto(json.getBytes(UTF_8), UserAndMetadata.class);
  }
}

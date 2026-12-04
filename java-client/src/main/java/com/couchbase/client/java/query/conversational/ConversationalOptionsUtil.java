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
import com.couchbase.client.core.api.query.CoreQueryProfile;
import com.couchbase.client.core.api.query.CoreQueryScanConsistency;
import com.couchbase.client.core.error.InvalidArgumentException;
import com.couchbase.client.java.query.QueryProfile;
import com.couchbase.client.java.query.QueryScanConsistency;

import java.util.List;

import static com.couchbase.client.core.util.Validators.notNull;
import static java.util.stream.Collectors.toList;

class ConversationalOptionsUtil {
  private ConversationalOptionsUtil() {
  }

  static CoreQueryScanConsistency toCore(QueryScanConsistency scanConsistency) {
    notNull(scanConsistency, "QueryScanConsistency");
    switch (scanConsistency) {
      case NOT_BOUNDED:
        return CoreQueryScanConsistency.NOT_BOUNDED;
      case REQUEST_PLUS:
        return CoreQueryScanConsistency.REQUEST_PLUS;
      default:
        throw InvalidArgumentException.fromMessage("Unknown scan consistency type " + scanConsistency);
    }
  }

  static CoreQueryProfile toCore(QueryProfile profile) {
    notNull(profile, "QueryProfile");
    switch (profile) {
      case OFF:
        return CoreQueryProfile.OFF;
      case PHASES:
        return CoreQueryProfile.PHASES;
      case TIMINGS:
        return CoreQueryProfile.TIMINGS;
      default:
        throw InvalidArgumentException.fromMessage("Unknown profile type " + profile);
    }
  }

  /**
   * The core rejects an empty list.
   */
  static List<CoreKeyspace> toCoreKeyspaces(List<ConversationalKeyspace> keyspaces) {
    notNull(keyspaces, "Keyspaces");
    return keyspaces.stream()
      .map(k -> notNull(k, "ConversationalKeyspace").toCore())
      .collect(toList());
  }
}

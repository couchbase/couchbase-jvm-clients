/*
 * Copyright (c) 2020 Couchbase, Inc.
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

package com.couchbase.client.core.cnc.events.core;

import com.couchbase.client.core.annotation.Stability;
import com.couchbase.client.core.cnc.AbstractEvent;
import com.couchbase.client.core.util.HostAndPort;
import org.jspecify.annotations.Nullable;

import java.time.Duration;
import java.util.List;

import static com.couchbase.client.core.logging.RedactableArgument.redactSystem;
import static com.couchbase.client.core.util.CbCollections.transform;
import static java.util.Collections.emptyList;
import static java.util.Objects.requireNonNull;
import static java.util.stream.Collectors.joining;

/**
 * Raised when the SDK could properly load hostnames from a DNS SRV record.
 */
public class DnsSrvRecordsLoadedEvent extends AbstractEvent {

  private final List<String> seeds;
  private final @Nullable String hostname;
  private final @Nullable String recordName;
  private final List<HostAndPort> records;

  public DnsSrvRecordsLoadedEvent(final Duration duration, final List<String> seeds) {
    super(Severity.INFO, Category.CORE, duration, null);
    this.seeds = seeds;
    this.hostname = null;
    this.recordName = null;
    this.records = emptyList();
  }

  @Stability.Internal
  public DnsSrvRecordsLoadedEvent(
    final Duration duration,
    final String hostname,
    final String recordName,
    final List<HostAndPort> records
  ) {
    super(Severity.INFO, Category.CORE, duration, null);
    this.seeds = transform(records, HostAndPort::host);
    this.hostname = requireNonNull(hostname);
    this.recordName = requireNonNull(recordName);
    this.records = requireNonNull(records);
  }

  public List<String> seeds() {
    return seeds;
  }

  @Override
  public String description() {
    if (hostname != null) {
      return "DNS SRV lookup for " + redactSystem(hostname) + " (" + redactSystem(recordName) + ") found "
        + records.size() + (records.size() == 1 ? " record: " : " records: ")
        + redactSystem(records.stream().map(HostAndPort::format).collect(joining(", ")));
    }
    return "Loaded seed hosts from DNS SRV: " + redactSystem(seeds.toString());
  }

}

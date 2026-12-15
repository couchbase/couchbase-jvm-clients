/*
 * Copyright (c) 2019 Couchbase, Inc.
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

import com.couchbase.client.core.Core;
import com.couchbase.client.core.CoreContext;
import com.couchbase.client.core.cnc.AbstractEvent;
import com.couchbase.client.core.cnc.Context;
import com.couchbase.client.core.env.Authenticator;
import com.couchbase.client.core.env.CoreEnvironment;
import com.couchbase.client.core.env.DelegatingAuthenticator;
import com.couchbase.client.core.env.SeedNode;
import com.couchbase.client.core.util.ConnectionString;
import reactor.util.annotation.Nullable;

import java.lang.management.GarbageCollectorMXBean;
import java.lang.management.ManagementFactory;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;
import java.util.Set;

import static com.couchbase.client.core.logging.RedactableArgument.redactSystem;

/**
 * This event is emitted when a {@link Core} is created.
 */
public class CoreCreatedEvent extends AbstractEvent {

  private final CoreEnvironment environment;

  public CoreCreatedEvent(final CoreContext context, final CoreEnvironment environment, final Set<SeedNode> seedNodes,
                          final int numCoreInstances, @Nullable final ConnectionString connectionString) {
    super(Severity.INFO, Category.CORE, Duration.ZERO, enrichContext(context, numCoreInstances, connectionString));
    this.environment = environment;
  }

  private static Context enrichContext(final CoreContext context,
                                       final int numCoreInstances, @Nullable final ConnectionString connectionString) {
    return new CoreContext(context) {
      @Override
      public void injectExportableParams(final Map<String, Object> input) {
        super.injectExportableParams(input);

        input.put("numCoreInstances", numCoreInstances);
        // Best-effort: never let these stop the startup line being logged.  GC last, as it is the most likely to fail.
        try {
          input.put("numCpus", Runtime.getRuntime().availableProcessors());
          input.put("maxHeapMb", Runtime.getRuntime().maxMemory() / (1024 * 1024));

          Authenticator auth = context.authenticator();
          if (auth instanceof DelegatingAuthenticator) {
            auth = ((DelegatingAuthenticator) auth).wrapped();
          }
          input.put("authenticator", auth.getClass().getSimpleName());

          List<String> gc = ManagementFactory.getGarbageCollectorMXBeans().stream()
            .map(GarbageCollectorMXBean::getName)
            .collect(Collectors.toList());
          input.put("gc", gc);
        } catch (Throwable t) {
          // Ignored.
        }
        if (connectionString != null) {
          input.put("connectionString", redactSystem(connectionString.original()));
        }
      }
    };
  }

  @Override
  public String description() {
    return environment.exportAsString(Context.ExportFormat.JSON);
  }

}

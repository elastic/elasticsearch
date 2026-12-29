/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.action.search;

import org.elasticsearch.index.shard.IndexShard;
import org.elasticsearch.test.ESTestCase;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.equalTo;

public class OnlinePrewarmingServiceTests extends ESTestCase {

    public void testNoopPrewarmAndDefaultPrewarmResource() {
        OnlinePrewarmingService.NOOP.prewarm(null);

        AtomicInteger runs = new AtomicInteger();
        OnlinePrewarmingService.NOOP.prewarmResource("esql_dataset", "events", runs::incrementAndGet);
        assertThat(runs.get(), equalTo(1));

        IllegalStateException boom = new IllegalStateException("trigger boom");
        IllegalStateException thrown = expectThrows(
            IllegalStateException.class,
            () -> OnlinePrewarmingService.NOOP.prewarmResource("esql_dataset", "events", () -> {
                throw boom;
            })
        );
        assertSame(boom, thrown);
    }

    public void testDefaultPrewarmResourceRejectsNullArguments() {
        AtomicInteger runs = new AtomicInteger();
        expectThrows(NullPointerException.class, () -> OnlinePrewarmingService.NOOP.prewarmResource(null, "events", runs::incrementAndGet));
        expectThrows(
            NullPointerException.class,
            () -> OnlinePrewarmingService.NOOP.prewarmResource("esql_dataset", null, runs::incrementAndGet)
        );
        expectThrows(NullPointerException.class, () -> OnlinePrewarmingService.NOOP.prewarmResource("esql_dataset", "events", null));
        assertThat(runs.get(), equalTo(0));
    }

    public void testCustomOverridePrewarmResourceAndPrewarm() {
        List<String> events = new ArrayList<>();
        OnlinePrewarmingService service = new OnlinePrewarmingService() {
            @Override
            public void prewarm(IndexShard indexShard) {
                events.add("shard:" + indexShard);
            }

            @Override
            public void prewarmResource(String resourceType, String resourceId, Runnable trigger) {
                events.add("resource:" + resourceType + ":" + resourceId);
                trigger.run();
            }
        };

        service.prewarm(null);
        service.prewarmResource("esql_dataset", "ds-1", () -> events.add("triggered"));
        assertThat(events, contains("shard:null", "resource:esql_dataset:ds-1", "triggered"));
    }
}

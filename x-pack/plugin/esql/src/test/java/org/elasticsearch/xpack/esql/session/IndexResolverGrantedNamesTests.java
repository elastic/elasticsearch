/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.session;

import org.elasticsearch.TransportVersion;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.ActionRequest;
import org.elasticsearch.action.ActionResponse;
import org.elasticsearch.action.ActionType;
import org.elasticsearch.action.fieldcaps.FieldCapabilitiesRequest;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.test.client.NoOpClient;
import org.elasticsearch.threadpool.TestThreadPool;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.xpack.esql.action.EsqlResolveFieldsRequest;
import org.elasticsearch.xpack.esql.view.IndexViewOrigins;
import org.junit.After;
import org.junit.Before;

import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Which resolutions ask field caps for the names that security granted, which a query's snapshot opens on.
 */
public class IndexResolverGrantedNamesTests extends ESTestCase {
    private ThreadPool threadPool;
    private final AtomicReference<FieldCapabilitiesRequest> sent = new AtomicReference<>();
    private IndexResolver resolver;

    @Before
    public void createResolver() {
        threadPool = new TestThreadPool(getTestName());
        // keeps the request, which is all these tests look at
        resolver = new IndexResolver(new NoOpClient(threadPool) {
            @Override
            protected <Request extends ActionRequest, Response extends ActionResponse> void doExecute(
                ActionType<Response> action,
                Request request,
                ActionListener<Response> listener
            ) {
                sent.set(((EsqlResolveFieldsRequest) request).fieldCapsRequest());
                listener.onFailure(new IllegalStateException("not sent"));
            }
        }, () -> true);
    }

    @After
    public void stopThreadPool() {
        terminate(threadPool);
    }

    public void testAsksForTheNamesOnlyIfTheQueryNeedsThem() {
        for (boolean needsGrantedNames : new boolean[] { true, false }) {
            resolver.resolveMainIndicesVersioned(
                "idx",
                Set.of("a"),
                null,
                false,
                false,
                TransportVersion.current(),
                false,
                false,
                false,
                false,
                false,
                needsGrantedNames,
                false,
                null,
                (options, expressions, returnLocalAll) -> Map.of(),
                null,
                ActionListener.noop()
            );
            assertEquals(needsGrantedNames, sent.get().includeResolvedTo());
        }
    }

    /**
     * Across projects every query asks for them, because its original indices come from the same report.
     */
    public void testAlwaysAsksForTheNamesAcrossProjects() {
        resolver.resolveFlatIndicesVersioned(
            randomBoolean(),
            "idx",
            null,
            Set.of("a"),
            null,
            false,
            false,
            TransportVersion.current(),
            false,
            false,
            false,
            false,
            false,
            false,
            null,
            null,
            IndexViewOrigins.EMPTY,
            ActionListener.noop()
        );
        assertTrue(sent.get().includeResolvedTo());
    }
}

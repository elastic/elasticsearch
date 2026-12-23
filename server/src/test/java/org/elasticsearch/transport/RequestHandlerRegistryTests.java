/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.transport;

import org.elasticsearch.ElasticsearchException;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.ActionResponse;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.concurrent.EsExecutors;
import org.elasticsearch.http.HttpTransportSettings;
import org.elasticsearch.tasks.TaskManager;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.threadpool.TestThreadPool;
import org.elasticsearch.threadpool.ThreadPool;
import org.junit.After;
import org.junit.Before;

import java.util.Set;
import java.util.concurrent.atomic.AtomicReference;

import static org.hamcrest.Matchers.arrayContaining;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.instanceOf;

public class RequestHandlerRegistryTests extends ESTestCase {

    private ThreadPool threadPool;
    private TaskManager taskManager;

    @Before
    public void createTaskManager() {
        threadPool = new TestThreadPool(getTestName());
        taskManager = new TaskManager(Settings.EMPTY, threadPool, Set.of());
    }

    @After
    public void terminateThreadPool() {
        terminate(threadPool);
    }

    public void testHoldsRequestUntilHandlerResponds() throws Exception {
        final var request = new RefCountedTestRequest();
        final var heldChannel = new AtomicReference<TransportChannel>();

        process(taskManager, request, (r, channel, task) -> heldChannel.set(channel));
        // the sender's reference goes, the handler has not responded yet
        request.decRef();
        assertTrue(request.hasReferences());

        respond(heldChannel.get());
        assertFalse(request.hasReferences());
        assertThat(taskManager.getTasks().values(), empty());
    }

    public void testReleasesWhenHandlerThrows() {
        final var request = new RefCountedTestRequest();

        expectThrows(ElasticsearchException.class, () -> process(taskManager, request, (r, channel, task) -> {
            assertThat(request.refCount(), equalTo(2)); // the sender's and the transport's
            throw new ElasticsearchException("simulated");
        }));
        assertTrue(request.hasReferences());
        request.decRef();
        assertFalse(request.hasReferences());
        assertThat(taskManager.getTasks().values(), empty());
    }

    public void testHandlerThatRespondsAndThrowsTripsAssertion() {
        final var request = new RefCountedTestRequest();

        final var e = expectThrows(ElasticsearchException.class, () -> process(taskManager, request, (r, channel, task) -> {
            respond(channel);
            throw new ElasticsearchException("simulated");
        }));
        // the handler's failure stays the primary one
        assertThat(e.getSuppressed(), arrayContaining(instanceOf(AssertionError.class)));
        // the assertion fires before the second release, so the sender's reference survives
        assertTrue(request.hasReferences());
        request.decRef();
        assertFalse(request.hasReferences());
    }

    public void testTakesNoReferenceWhenTaskRegistrationFails() {
        // registration rejects task headers above the limit, before the handler runs
        final var headerName = "test-header";
        final var maxHeaderSize = between(1, 100);
        final var limitedTaskManager = new TaskManager(
            Settings.builder().put(HttpTransportSettings.SETTING_HTTP_MAX_HEADER_SIZE.getKey(), maxHeaderSize + "b").build(),
            threadPool,
            Set.of(headerName)
        );
        final var request = new RefCountedTestRequest();

        try (var ignored = threadPool.getThreadContext().stashContext()) {
            threadPool.getThreadContext().putHeader(headerName, randomAlphaOfLength(maxHeaderSize));
            expectThrows(
                IllegalArgumentException.class,
                () -> process(limitedTaskManager, request, (r, channel, task) -> fail("handler must not run"))
            );
        }
        request.decRef();
        assertFalse(request.hasReferences());
    }

    private static void process(
        TaskManager taskManager,
        RefCountedTestRequest request,
        TransportRequestHandler<RefCountedTestRequest> handler
    ) throws Exception {
        new RequestHandlerRegistry<RefCountedTestRequest>(
            "internal:test",
            in -> { throw new AssertionError("not deserialized"); },
            taskManager,
            handler,
            EsExecutors.DIRECT_EXECUTOR_SERVICE,
            false,
            false
        ).processMessageReceived(request, new TestTransportChannel(ActionListener.noop()));
    }

    private static void respond(TransportChannel channel) {
        if (randomBoolean()) {
            channel.sendResponse(ActionResponse.Empty.INSTANCE);
        } else {
            channel.sendResponse(new ElasticsearchException("simulated"));
        }
    }
}

/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.inference.action.task;

import org.apache.lucene.util.SetOnce;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.inference.InferenceServiceResults;
import org.elasticsearch.rest.RestRequest;
import org.elasticsearch.tasks.CancellableTask;
import org.elasticsearch.tasks.TaskManager;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.test.rest.FakeRestChannel;
import org.elasticsearch.test.rest.FakeRestRequest;
import org.elasticsearch.threadpool.TestThreadPool;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.xcontent.XContentParserConfiguration;
import org.elasticsearch.xpack.core.inference.action.InferenceAction;
import org.elasticsearch.xpack.inference.rest.ServerSentEventsRestActionListener;
import org.junit.After;
import org.junit.Before;

import java.util.Set;
import java.util.concurrent.Flow;
import java.util.concurrent.atomic.AtomicInteger;

import static org.hamcrest.Matchers.aMapWithSize;
import static org.hamcrest.Matchers.anEmptyMap;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.is;
import static org.mockito.Mockito.mock;

/**
 * Runs a streaming task through a real {@link TaskManager} and {@link ServerSentEventsRestActionListener}, wired the way
 * {@code BaseTransportInferenceAction} wires them, to check that the task is removed from the task manager rather than only
 * that {@code unregister} was called on a mock.
 */
public class StreamingTaskLifecycleTests extends ESTestCase {
    private ThreadPool threadPool;
    private TaskManager taskManager;
    private StreamingTaskManager streamingTaskManager;

    @Before
    public void createTaskManager() {
        threadPool = new TestThreadPool(getTestName());
        taskManager = new TaskManager(Settings.EMPTY, threadPool, Set.of());
        streamingTaskManager = new StreamingTaskManager(taskManager, threadPool);
    }

    @After
    public void stopThreadPool() {
        terminate(threadPool);
    }

    /**
     * The client disconnected before the provider responded, so the REST listener cannot send the stream. Before the fix the task
     * stayed registered in {@code Connecting} forever.
     */
    public void testTaskIsRemovedWhenClientDisconnectedBeforeResponse() {
        var upstream = new RecordingSubscription();
        var processor = startStream(upstream);
        assertThat(onlyTask().getStatus(), is(FlowTask.FlowStatus.CONNECTING));

        var channel = new FakeRestChannel(requestWithClosedHttpChannel(), randomBoolean());
        new ServerSentEventsRestActionListener(channel, new SetOnce<>(threadPool)).onResponse(streamingResponse(processor));

        assertThat(taskManager.getCancellableTasks(), anEmptyMap());
        assertThat(upstream.cancelCount.get(), equalTo(1));
        assertThat(upstream.requestCount.get(), equalTo(0));
        assertThat(channel.errors().get(), equalTo(1));
    }

    /**
     * With the client still connected, the listener subscribes and the stream carries on, so the task must stay registered.
     */
    public void testTaskStaysRegisteredWhileStreaming() {
        var upstream = new RecordingSubscription();
        var processor = startStream(upstream);

        var channel = new FakeRestChannel(new FakeRestRequest(), randomBoolean());
        new ServerSentEventsRestActionListener(channel, new SetOnce<>(threadPool)).onResponse(streamingResponse(processor));

        assertThat(onlyTask().getStatus(), is(FlowTask.FlowStatus.CONNECTED));
        assertThat(upstream.cancelCount.get(), equalTo(0));
        assertThat(upstream.requestCount.get(), equalTo(1));
    }

    /**
     * Mirrors {@code BaseTransportInferenceAction}: the provider's stream subscribes to the processor before the response is handed
     * to the REST listener, which registers the task.
     */
    private Flow.Processor<InferenceServiceResults.Result, InferenceServiceResults.Result> startStream(Flow.Subscription upstream) {
        var processor = streamingTaskManager.<InferenceServiceResults.Result>create("streaming_inference", "xpack/inference/streaming");
        processor.onSubscribe(upstream);
        return processor;
    }

    private static InferenceAction.Response streamingResponse(Flow.Publisher<InferenceServiceResults.Result> publisher) {
        // the listener only reads the publisher on these paths, never the results
        InferenceServiceResults results = mock();
        return new InferenceAction.Response(results, publisher);
    }

    private CancellableTask onlyTask() {
        var tasks = taskManager.getCancellableTasks();
        assertThat(tasks, aMapWithSize(1));
        return tasks.values().iterator().next();
    }

    private RestRequest requestWithClosedHttpChannel() {
        var closedChannel = new FakeRestRequest.FakeHttpChannel(null) {
            @Override
            public boolean isOpen() {
                return false;
            }
        };
        var httpRequest = new FakeRestRequest.Builder(xContentRegistry()).build().getHttpRequest();
        return RestRequest.request(XContentParserConfiguration.EMPTY, httpRequest, closedChannel);
    }

    /**
     * Stands in for the provider's HTTP stream, recording what the processor asks of it.
     */
    private static class RecordingSubscription implements Flow.Subscription {
        private final AtomicInteger requestCount = new AtomicInteger();
        private final AtomicInteger cancelCount = new AtomicInteger();

        @Override
        public void request(long n) {
            requestCount.incrementAndGet();
        }

        @Override
        public void cancel() {
            cancelCount.incrementAndGet();
        }
    }
}

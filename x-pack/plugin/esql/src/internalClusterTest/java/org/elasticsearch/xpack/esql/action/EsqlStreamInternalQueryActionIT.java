/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.action;

import org.elasticsearch.Build;
import org.elasticsearch.ElasticsearchException;
import org.elasticsearch.action.ActionFuture;
import org.elasticsearch.action.ActionResponse;
import org.elasticsearch.action.index.IndexRequestBuilder;
import org.elasticsearch.client.internal.Client;
import org.elasticsearch.tasks.TaskCancelledException;
import org.elasticsearch.xpack.core.esql.action.EsqlClusterInfo;
import org.elasticsearch.xpack.core.esql.action.EsqlQueryRequestBuilder.ExecutionMetadata;
import org.elasticsearch.xpack.core.esql.action.EsqlStreamInternalQueryAction;
import org.elasticsearch.xpack.core.esql.action.EsqlStreamInternalQueryRequest;
import org.elasticsearch.xpack.core.esql.action.EsqlStreamResponseListener;
import org.junit.BeforeClass;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.function.BiConsumer;
import java.util.function.Consumer;
import java.util.stream.IntStream;

import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertAcked;
import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.containsInAnyOrder;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.nullValue;
import static org.hamcrest.Matchers.sameInstance;

public class EsqlStreamInternalQueryActionIT extends AbstractEsqlIntegTestCase {

    private static final String SOURCE_INDEX = "internal_stream_source";

    @BeforeClass
    public static void disableForReleaseBuilds() {
        assumeTrue("ES|QL streaming is not available in release builds yet", Build.current().isSnapshot());
    }

    public void testReadsEveryRowWithoutAnImplicitLimit() {
        int docCount = indexDocs(between(1001, 1500));
        RecordingListener listener = RecordingListener.readingEveryPage();

        execute(client(), "FROM " + SOURCE_INDEX + " | KEEP value", ExecutionMetadata.NEVER, listener).actionGet(TEST_REQUEST_TIMEOUT);

        safeAwait(listener.ended);
        assertThat(listener.values, containsInAnyOrder(IntStream.range(0, docCount).boxed().toArray()));
        assertFalse(listener.completed.isPartial());
        assertThat(listener.completed.clusters(), empty());
    }

    public void testExecutionMetadataReportsTheClusters() {
        indexDocs(between(1, 10));
        RecordingListener listener = RecordingListener.readingEveryPage();

        execute(client(), "FROM " + SOURCE_INDEX, ExecutionMetadata.ALWAYS, listener).actionGet(TEST_REQUEST_TIMEOUT);

        safeAwait(listener.ended);
        assertThat(
            listener.completed.clusters(),
            contains(new EsqlClusterInfo(EsqlClusterInfo.LOCAL_CLUSTER_ALIAS, SOURCE_INDEX, EsqlClusterInfo.Status.SUCCESSFUL))
        );
    }

    public void testCancelEndsTheAction() {
        indexDocs(between(1, 10));
        RecordingListener listener = new RecordingListener((header, stream) -> stream.cancel());

        ActionFuture<ActionResponse.Empty> future = execute(client(), "FROM " + SOURCE_INDEX, ExecutionMetadata.NEVER, listener);

        expectThrows(TaskCancelledException.class, () -> future.actionGet(TEST_REQUEST_TIMEOUT));
        assertThat(listener.values, empty());
        assertThat(listener.completed, nullValue());
        assertThat(listener.failure, nullValue());
    }

    public void testConsumerFailureFailsTheAction() {
        indexDocs(between(1, 10));
        ElasticsearchException failure = new ElasticsearchException("the consumer failed");
        boolean throwFromOnPage = randomBoolean();
        RecordingListener listener = new RecordingListener((header, stream) -> stream.requestNext());
        listener.onPage = stream -> {
            if (throwFromOnPage) {
                throw failure;
            }
            stream.fail(failure);
        };

        ActionFuture<ActionResponse.Empty> future = execute(client(), "FROM " + SOURCE_INDEX, ExecutionMetadata.NEVER, listener);

        expectThrows(ElasticsearchException.class, containsString("the consumer failed"), () -> future.actionGet(TEST_REQUEST_TIMEOUT));
        safeAwait(listener.ended);
        assertThat(listener.failure, sameInstance(failure));
        assertThat(listener.completed, nullValue());
    }

    static ActionFuture<ActionResponse.Empty> execute(
        Client client,
        String query,
        ExecutionMetadata executionMetadata,
        EsqlStreamResponseListener listener
    ) {
        return client.execute(
            EsqlStreamInternalQueryAction.INSTANCE,
            new EsqlStreamInternalQueryRequest(query, null, List.of(), null, false, executionMetadata, null, listener)
        );
    }

    private int indexDocs(int docCount) {
        assertAcked(prepareCreate(SOURCE_INDEX).setMapping("value", "type=integer"));
        List<IndexRequestBuilder> docs = new ArrayList<>(docCount);
        for (int i = 0; i < docCount; i++) {
            docs.add(client().prepareIndex(SOURCE_INDEX).setSource(Map.of("value", i)));
        }
        indexRandom(true, docs);
        return docCount;
    }

    static final class RecordingListener implements EsqlStreamResponseListener {
        private final BiConsumer<Header, Stream> onStarted;
        final List<Object> values = new ArrayList<>();
        final CountDownLatch ended = new CountDownLatch(1);
        Consumer<Stream> onPage = stream -> {};
        private Stream stream;
        Footer completed;
        Exception failure;

        RecordingListener(BiConsumer<Header, Stream> onStarted) {
            this.onStarted = onStarted;
        }

        static RecordingListener readingEveryPage() {
            RecordingListener listener = new RecordingListener((header, stream) -> stream.requestNext());
            listener.onPage = Stream::requestNext;
            return listener;
        }

        @Override
        public void onStarted(Header header, Stream stream) {
            this.stream = stream;
            onStarted.accept(header, stream);
        }

        @Override
        public void onPage(boolean isPartialSoFar, PageReader page) {
            for (List<Object> row : page.rows()) {
                values.add(row.getFirst());
            }
            onPage.accept(stream);
        }

        @Override
        public void onComplete(Footer footer) {
            completed = footer;
            ended.countDown();
        }

        @Override
        public void onFailure(Footer footer, Exception e) {
            failure = e;
            ended.countDown();
        }
    }
}

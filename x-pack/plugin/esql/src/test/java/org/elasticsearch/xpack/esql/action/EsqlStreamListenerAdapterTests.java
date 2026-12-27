/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.action;

import org.apache.lucene.util.BytesRef;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.common.util.MockBigArrays;
import org.elasticsearch.common.util.PageCacheRecycler;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.BytesRefBlock;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.core.Predicates;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.core.esql.action.EsqlClusterInfo;
import org.elasticsearch.xpack.core.esql.action.EsqlStreamResponseListener;
import org.elasticsearch.xpack.core.esql.action.EsqlStreamResponseListener.Footer;
import org.junit.After;
import org.junit.Before;

import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.function.Consumer;

import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.nullValue;
import static org.hamcrest.Matchers.sameInstance;

public class EsqlStreamListenerAdapterTests extends ESTestCase {

    private static final StreamedQueryStats NO_STATS = new StreamedQueryStats(false, 0L, List.of());

    private BlockFactory blockFactory;

    @Before
    public void newBlockFactory() {
        blockFactory = BlockFactory.builder(
            new MockBigArrays(PageCacheRecycler.NON_RECYCLING_INSTANCE, ByteSizeValue.ofGb(1)).withCircuitBreaking()
        ).build();
    }

    @After
    public void allPagesReleased() {
        assertThat(blockFactory.breaker().getUsed(), equalTo(0L));
    }

    public void testReadsRowsAndColumns() {
        RecordingListener listener = new RecordingListener();
        listener.onPage = page -> {
            for (List<Object> row : page.rows()) {
                listener.rows.add(row);
            }
            List<Object> names = new ArrayList<>();
            for (Object name : page.column(1)) {
                names.add(name);
            }
            listener.names.add(names);
        };
        EsqlStreamListenerAdapter adapter = new EsqlStreamListenerAdapter(listener);

        adapter.onStart(header(), new RecordingSubscription());
        adapter.onNext(NO_STATS, page(new int[] { 1, 2 }, "a", "b"));

        assertThat(listener.header.columns(), equalTo(columns()));
        assertThat(listener.rows, equalTo(List.of(List.of(1, "a"), List.of(2, "b"))));
        assertThat(listener.names, equalTo(List.of(List.of("a", "b"))));
    }

    public void testPageReportsWhetherTheQueryIsPartialSoFar() {
        RecordingListener listener = new RecordingListener();
        EsqlStreamListenerAdapter adapter = new EsqlStreamListenerAdapter(listener);

        adapter.onStart(header(), new RecordingSubscription());
        adapter.onNext(NO_STATS, page(new int[] { 1 }, "a"));
        adapter.onNext(new StreamedQueryStats(true, 0L, List.of()), page(new int[] { 2 }, "b"));

        assertThat(listener.isPartialSoFar, equalTo(List.of(false, true)));
    }

    public void testPageCanOnlyBeReadInsideOnPage() {
        RecordingListener listener = new RecordingListener();
        List<EsqlStreamResponseListener.PageReader> readers = new ArrayList<>();
        listener.onPage = readers::add;
        EsqlStreamListenerAdapter adapter = new EsqlStreamListenerAdapter(listener);

        adapter.onStart(header(), new RecordingSubscription());
        adapter.onNext(NO_STATS, page(new int[] { 1 }, "a"));

        EsqlStreamResponseListener.PageReader reader = readers.getFirst();
        expectThrows(IllegalStateException.class, containsString("it can only be read inside onPage"), () -> reader.rows().iterator());
        expectThrows(IllegalStateException.class, containsString("it can only be read inside onPage"), () -> reader.column(0).iterator());
    }

    public void testOnPageFailureFailsTheStream() {
        RecordingListener listener = new RecordingListener();
        IllegalStateException failure = new IllegalStateException("the consumer failed");
        listener.onPage = page -> { throw failure; };
        RecordingSubscription subscription = new RecordingSubscription();
        EsqlStreamListenerAdapter adapter = new EsqlStreamListenerAdapter(listener);

        adapter.onStart(header(), subscription);
        adapter.onNext(NO_STATS, page(new int[] { 1 }, "a"));

        assertThat(subscription.failure, sameInstance(failure));
    }

    public void testStreamControlsTheSubscription() {
        RecordingListener listener = new RecordingListener();
        RecordingSubscription subscription = new RecordingSubscription();
        EsqlStreamListenerAdapter adapter = new EsqlStreamListenerAdapter(listener);
        adapter.onStart(header(), subscription);

        listener.stream.request(3);
        listener.stream.request(4);
        IllegalStateException failure = new IllegalStateException("the consumer failed");
        listener.stream.fail(failure);
        listener.stream.cancel();

        assertThat(subscription.requested, equalTo(7L));
        assertThat(subscription.failure, sameInstance(failure));
        assertTrue(subscription.cancelled);
    }

    public void testCompleteReportsTheClusters() {
        EsqlExecutionInfo info = new EsqlExecutionInfo(Predicates.always(), EsqlExecutionInfo.IncludeExecutionMetadata.ALWAYS);
        info.swapCluster(
            EsqlClusterInfo.LOCAL_CLUSTER_ALIAS,
            (k, v) -> EsqlExecutionInfoTests.createEsqlExecutionInfoCluster(k, "logs-*", EsqlExecutionInfo.Cluster.Status.SUCCESSFUL)
        );
        RecordingListener listener = new RecordingListener();
        EsqlStreamListenerAdapter adapter = new EsqlStreamListenerAdapter(listener);

        adapter.onStart(header(), new RecordingSubscription());
        adapter.onComplete(footer(42L, info));

        assertThat(
            listener.completed,
            equalTo(
                new Footer(
                    42L,
                    false,
                    List.of(new EsqlClusterInfo(EsqlClusterInfo.LOCAL_CLUSTER_ALIAS, "logs-*", EsqlClusterInfo.Status.SUCCESSFUL))
                )
            )
        );
    }

    public void testFailureWithFooterWithoutExecutionInfoHasNoClusters() {
        RecordingListener listener = new RecordingListener();
        EsqlStreamListenerAdapter adapter = new EsqlStreamListenerAdapter(listener);
        IllegalStateException failure = new IllegalStateException("the query failed");

        adapter.onStart(header(), new RecordingSubscription());
        adapter.onError(footer(42L, null), failure);

        assertThat(listener.failureFooter, equalTo(new Footer(42L, false, List.of())));
        assertThat(listener.failure, sameInstance(failure));
    }

    public void testFailureWithoutFooter() {
        RecordingListener listener = new RecordingListener();
        EsqlStreamListenerAdapter adapter = new EsqlStreamListenerAdapter(listener);
        IllegalStateException failure = new IllegalStateException("the query failed");

        adapter.onStart(header(), new RecordingSubscription());
        adapter.onError(null, failure);

        assertThat(listener.failureFooter, nullValue());
        assertThat(listener.failure, sameInstance(failure));
    }

    public void testFailureBeforeStartIsNotDelivered() {
        RecordingListener listener = new RecordingListener();
        EsqlStreamListenerAdapter adapter = new EsqlStreamListenerAdapter(listener);

        adapter.onError(footer(42L, null), new IllegalStateException("the query failed"));

        assertThat(listener.header, nullValue());
        assertThat(listener.failure, nullValue());
        assertThat(listener.rows, empty());
    }

    private static List<ColumnInfoImpl> columns() {
        return List.of(new ColumnInfoImpl("id", "integer", null), new ColumnInfoImpl("name", "keyword", null));
    }

    private static StreamHeader header() {
        return new StreamHeader(columns(), null, ZoneOffset.UTC, null, NO_STATS, Map.of(), writerCompletion -> {});
    }

    private static StreamFooter footer(long tookMillis, EsqlExecutionInfo info) {
        return new StreamFooter(200, tookMillis, false, List.of(), null, info, null, null, true, 0L);
    }

    private Page page(int[] ids, String... names) {
        Block idBlock = blockFactory.newIntArrayVector(ids, ids.length).asBlock();
        BytesRefBlock.Builder nameBuilder = blockFactory.newBytesRefBlockBuilder(names.length);
        for (String name : names) {
            nameBuilder.appendBytesRef(new BytesRef(name));
        }
        return new Page(idBlock, nameBuilder.build());
    }

    private static final class RecordingListener implements EsqlStreamResponseListener {
        private Consumer<PageReader> onPage = page -> {};
        private Header header;
        private Stream stream;
        private final List<List<Object>> rows = new ArrayList<>();
        private final List<List<Object>> names = new ArrayList<>();
        private final List<Boolean> isPartialSoFar = new ArrayList<>();
        private Footer completed;
        private Footer failureFooter;
        private Exception failure;

        @Override
        public void onStarted(Header header, Stream stream) {
            this.header = header;
            this.stream = stream;
        }

        @Override
        public void onPage(boolean isPartialSoFar, PageReader page) {
            this.isPartialSoFar.add(isPartialSoFar);
            onPage.accept(page);
        }

        @Override
        public void onComplete(Footer footer) {
            completed = footer;
        }

        @Override
        public void onFailure(Footer footer, Exception e) {
            failureFooter = footer;
            failure = e;
        }
    }

    private static final class RecordingSubscription implements EsqlStreamSubscription {
        private long requested;
        private boolean cancelled;
        private Exception failure;

        @Override
        public void request(long n) {
            requested += n;
        }

        @Override
        public void cancel() {
            cancelled = true;
        }

        @Override
        public void fail(Exception e) {
            failure = e;
        }
    }
}

/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.action;

import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.apache.logging.log4j.core.LogEvent;
import org.apache.logging.log4j.core.config.Configurator;
import org.apache.lucene.util.BytesRef;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.search.ShardSearchFailure;
import org.elasticsearch.common.bytes.ReleasableBytesReference;
import org.elasticsearch.common.logging.AccumulatingMockAppender;
import org.elasticsearch.common.logging.Loggers;
import org.elasticsearch.common.recycler.Recycler;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.rest.ChunkedRestResponseBodyPart;
import org.elasticsearch.search.SearchShardTarget;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.transport.BytesRefRecycler;
import org.elasticsearch.transport.RemoteClusterAware;
import org.junit.After;
import org.junit.AfterClass;
import org.junit.BeforeClass;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.elasticsearch.xpack.esql.action.EsqlExecutionInfoTests.createEsqlExecutionInfo;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.sameInstance;

public class EsqlResponseListenerTests extends ESTestCase {
    private final String LOCAL_CLUSTER_ALIAS = RemoteClusterAware.LOCAL_CLUSTER_GROUP_KEY;

    private static AccumulatingMockAppender appender;
    static Logger logger = LogManager.getLogger(EsqlResponseListener.class);

    @BeforeClass
    public static void init() throws IllegalAccessException {
        appender = new AccumulatingMockAppender("testAppender");
        appender.start();
        Configurator.setLevel(logger, Level.DEBUG);
        Loggers.addAppender(logger, appender);
    }

    @After
    public void clear() {
        appender.events.clear();
    }

    @AfterClass
    public static void cleanup() {
        appender.stop();
        Loggers.removeAppender(logger, appender);
    }

    public void testLogPartialFailures() {
        EsqlExecutionInfo executionInfo = createEsqlExecutionInfo(false);
        executionInfo.swapCluster(
            LOCAL_CLUSTER_ALIAS,
            (k, v) -> new EsqlExecutionInfo.Cluster(
                LOCAL_CLUSTER_ALIAS,
                LOCAL_CLUSTER_ALIAS,
                "idx",
                EsqlExecutionInfo.Cluster.Status.SUCCESSFUL,
                10,
                10,
                3,
                0,
                List.of(
                    new ShardSearchFailure(new Exception("dummy"), target(LOCAL_CLUSTER_ALIAS, 0)),
                    new ShardSearchFailure(new Exception("error"), target(LOCAL_CLUSTER_ALIAS, 1))
                ),
                new TimeValue(4444L)
            )
        );
        EsqlResponseListener.logPartialFailures("/_query", Map.of(), executionInfo);

        assertThat(appender.events, hasSize(2));
        LogEvent logEvent = appender.events.get(0);
        assertThat(logEvent.getLevel(), equalTo(Level.WARN));
        assertThat(logEvent.getMessage().getFormattedMessage(), equalTo("partial failure at path: /_query, params: {}"));
        assertThat(logEvent.getThrown().getCause().getMessage(), equalTo("dummy"));
        logEvent = appender.events.get(1);
        assertThat(logEvent.getLevel(), equalTo(Level.WARN));
        assertThat(logEvent.getMessage().getFormattedMessage(), equalTo("partial failure at path: /_query, params: {}"));
        assertThat(logEvent.getThrown().getCause().getMessage(), equalTo("error"));
    }

    public void testLogPartialFailuresRemote() {
        EsqlExecutionInfo executionInfo = createEsqlExecutionInfo(false);
        executionInfo.swapCluster(
            "remote_cluster",
            (k, v) -> new EsqlExecutionInfo.Cluster(
                "remote_cluster",
                "remote_cluster",
                "idx",
                EsqlExecutionInfo.Cluster.Status.SUCCESSFUL,
                10,
                10,
                3,
                0,
                List.of(new ShardSearchFailure(new Exception("dummy"), target("remote_cluster", 0))),
                new TimeValue(4444L)
            )
        );
        EsqlResponseListener.logPartialFailures("/_query", Map.of(), executionInfo);

        assertThat(appender.events, hasSize(1));
        LogEvent logEvent = appender.events.get(0);
        assertThat(logEvent.getLevel(), equalTo(Level.WARN));
        assertThat(
            logEvent.getMessage().getFormattedMessage(),
            equalTo("partial failure at path: /_query, params: {}, cluster: remote_cluster")
        );
        assertThat(logEvent.getThrown().getCause().getMessage(), equalTo("dummy"));
    }

    private SearchShardTarget target(String clusterAlias, int shardId) {
        return new SearchShardTarget("node", new ShardId("idx", "uuid", shardId), clusterAlias);
    }

    /**
     * A body part that records the size hint of every chunk asked of it. A real part is not needed to see what hint reaches it, and this
     * one can be followed by another part, as a response with several parts is.
     */
    private static final class RecordingPart implements ChunkedRestResponseBodyPart {
        final List<Integer> hints = new ArrayList<>();
        final ChunkedRestResponseBodyPart next;

        RecordingPart(ChunkedRestResponseBodyPart next) {
            this.next = next;
        }

        @Override
        public boolean isPartComplete() {
            return hints.size() >= 2;
        }

        @Override
        public boolean isLastPart() {
            return next == null;
        }

        @Override
        public void getNextPart(ActionListener<ChunkedRestResponseBodyPart> listener) {
            listener.onResponse(next);
        }

        @Override
        public ReleasableBytesReference encodeChunk(int sizeHint, Recycler<BytesRef> recycler) throws IOException {
            hints.add(sizeHint);
            return ReleasableBytesReference.empty();
        }

        @Override
        public String getResponseContentTypeString() {
            return "application/json";
        }
    }

    /** A chunk is asked for the cap when the transport's hint is larger, and for the hint when it is smaller. */
    public void testCapChunksLimitsTheSizeHint() throws IOException {
        RecordingPart part = new RecordingPart(null);
        ChunkedRestResponseBodyPart capped = EsqlResponseListener.capChunks(part, 1000);
        capped.encodeChunk(250_000, BytesRefRecycler.NON_RECYCLING_INSTANCE).close();
        capped.encodeChunk(400, BytesRefRecycler.NON_RECYCLING_INSTANCE).close();
        capped.encodeChunk(1000, BytesRefRecycler.NON_RECYCLING_INSTANCE).close();
        assertThat(part.hints, equalTo(List.of(1000, 400, 1000)));
    }

    /** What the part says about itself is not changed by the cap. */
    public void testCapChunksKeepsTheStateOfThePart() throws IOException {
        RecordingPart part = new RecordingPart(null);
        ChunkedRestResponseBodyPart capped = EsqlResponseListener.capChunks(part, 1000);
        assertThat(capped.isPartComplete(), equalTo(false));
        assertThat(capped.isLastPart(), equalTo(true));
        assertThat(capped.getResponseContentTypeString(), equalTo("application/json"));
        capped.encodeChunk(10, BytesRefRecycler.NON_RECYCLING_INSTANCE).close();
        capped.encodeChunk(10, BytesRefRecycler.NON_RECYCLING_INSTANCE).close();
        assertThat(capped.isPartComplete(), equalTo(true));
    }

    /** The parts that follow the first are capped as well, or only the start of a long response would be. */
    public void testCapChunksAlsoCapsTheNextPart() throws IOException {
        RecordingPart second = new RecordingPart(null);
        RecordingPart first = new RecordingPart(second);
        ChunkedRestResponseBodyPart capped = EsqlResponseListener.capChunks(first, 1000);
        assertThat(capped.isLastPart(), equalTo(false));
        ChunkedRestResponseBodyPart[] next = new ChunkedRestResponseBodyPart[1];
        capped.getNextPart(ActionListener.wrap(p -> next[0] = p, e -> fail(e)));
        next[0].encodeChunk(250_000, BytesRefRecycler.NON_RECYCLING_INSTANCE).close();
        assertThat(second.hints, equalTo(List.of(1000)));
        assertThat(next[0], not(sameInstance(second)));
    }
}

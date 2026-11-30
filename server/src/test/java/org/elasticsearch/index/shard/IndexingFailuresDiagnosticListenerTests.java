/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.shard;

import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.apache.logging.log4j.core.LogEvent;
import org.apache.lucene.store.AlreadyClosedException;
import org.elasticsearch.action.bulk.BulkItemRequest;
import org.elasticsearch.action.index.IndexRequest;
import org.elasticsearch.cluster.routing.ShardRouting;
import org.elasticsearch.cluster.routing.ShardRoutingState;
import org.elasticsearch.cluster.routing.TestShardRouting;
import org.elasticsearch.common.bytes.BytesArray;
import org.elasticsearch.common.logging.Loggers;
import org.elasticsearch.common.logging.MockAppender;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.index.IndexMode;
import org.elasticsearch.index.IndexSettings;
import org.elasticsearch.index.engine.DocumentMissingException;
import org.elasticsearch.index.engine.Engine;
import org.elasticsearch.index.engine.EngineTestCase;
import org.elasticsearch.index.engine.IndexOperationBatch;
import org.elasticsearch.index.engine.VersionConflictEngineException;
import org.elasticsearch.index.mapper.ParsedDocument;
import org.elasticsearch.index.mapper.Uid;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.test.IndexSettingsModule;
import org.elasticsearch.xcontent.XContentType;
import org.junit.AfterClass;
import org.junit.BeforeClass;

import java.util.List;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Consumer;

import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.nullValue;
import static org.hamcrest.Matchers.startsWith;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

public class IndexingFailuresDiagnosticListenerTests extends ESTestCase {

    static MockAppender appender;
    static Logger testLogger1 = LogManager.getLogger(IndexingFailuresDiagnosticListener.class);
    static Level origLogLevel = testLogger1.getLevel();
    private static final IndexSettings INDEX_SETTINGS = IndexSettingsModule.newIndexSettings(
        "index",
        Settings.builder().put(IndexSettings.MODE.getKey(), IndexMode.LOGSDB.getName()).build()
    );

    @BeforeClass
    public static void init() throws IllegalAccessException {
        appender = new MockAppender("mock_appender");
        appender.start();
        Loggers.addAppender(testLogger1, appender);
        Loggers.setLevel(testLogger1, randomBoolean() ? Level.DEBUG : Level.TRACE);
    }

    @AfterClass
    public static void cleanup() {
        Loggers.removeAppender(testLogger1, appender);
        appender.stop();

        Loggers.setLevel(testLogger1, origLogLevel);
    }

    public void testPostIndexException() {
        var shardId = ShardId.fromString("[index][123]");
        var mockShard = mockShard(shardId);
        var listener = newListener(mockShard);

        ParsedDocument doc = EngineTestCase.createParsedDoc("1", null);
        Engine.Index index = new Engine.Index(Uid.encodeId("doc_id"), 1, doc);
        listener.postIndex(shardId, index, new RuntimeException("test exception"));
        String message = appender.getLastEventAndReset().getMessage().getFormattedMessage();
        assertThat(
            message,
            equalTo(
                "index-fail [1] seq# [-2] allocation-id ["
                    + mockShard.routingEntry().allocationId()
                    + "] primaryTerm [1] operationPrimaryTerm [1] origin [PRIMARY] index [index] index-mode [logsdb]"
            )
        );
    }

    public void testPostIndexExceptionWarnDisabled() {
        var previousLevel = testLogger1.getLevel();
        try {
            Loggers.setLevel(testLogger1, Level.ERROR);
            var shardId = ShardId.fromString("[index][123]");
            var listener = newListener(mockShard(shardId));

            ParsedDocument doc = EngineTestCase.createParsedDoc("1", null);
            Engine.Index index = new Engine.Index(Uid.encodeId("doc_id"), 1, doc);
            listener.postIndex(shardId, index, new RuntimeException("test exception"));
            assertThat(appender.getLastEventAndReset(), nullValue());
        } finally {
            Loggers.setLevel(testLogger1, previousLevel);
        }
    }

    public void testPostIndexFailure() {
        var shardId = ShardId.fromString("[index][123]");
        var mockShard = mockShard(shardId);
        var listener = newListener(mockShard);

        ParsedDocument doc = EngineTestCase.createParsedDoc("1", null);
        Engine.Index index = new Engine.Index(Uid.encodeId("doc_id"), 1, doc);
        listener.postIndex(shardId, index, failedResult(new RuntimeException("test exception")));
        String message = appender.getLastEventAndReset().getMessage().getFormattedMessage();
        assertThat(
            message,
            equalTo(
                "index-fail [1] seq# [-2] allocation-id ["
                    + mockShard.routingEntry().allocationId()
                    + "] primaryTerm [1] operationPrimaryTerm [1] origin [PRIMARY] index [index] index-mode [logsdb]"
            )
        );
    }

    public void testPostIndex() {
        var shardId = ShardId.fromString("[index][123]");
        var listener = newListener(mockShard(shardId));

        ParsedDocument doc = EngineTestCase.createParsedDoc("1", null);
        Engine.Index index = new Engine.Index(Uid.encodeId("doc_id"), 1, doc);
        listener.postIndex(shardId, index, successfulResult());
        assertThat(appender.getLastEventAndReset(), nullValue());
    }

    public void testPostIndexBatchFailure() {
        var shardId = ShardId.fromString("[index][123]");
        var mockShard = mockShard(shardId);
        var listener = newListener(mockShard);

        IndexOperationBatch batch = primaryBatch(1);
        listener.postIndexBatch(shardId, batch, List.of(failedResult(new RuntimeException("test exception"))));
        String message = appender.getLastEventAndReset().getMessage().getFormattedMessage();
        assertThat(
            message,
            equalTo(
                "real-index-fail [doc-0] seq# [-2] allocation-id ["
                    + mockShard.routingEntry().allocationId()
                    + "] primaryTerm [1] operationPrimaryTerm [1] origin [PRIMARY] index [index] index-mode [logsdb]"
            )
        );
    }

    public void testPostIndexBatchEngineException() {
        var shardId = ShardId.fromString("[index][123]");
        var mockShard = mockShard(shardId);
        var listener = newListener(mockShard);

        final int docCount = randomIntBetween(1, 8);
        IndexOperationBatch batch = primaryBatch(docCount);
        listener.postIndexBatch(shardId, batch, new RuntimeException("test exception"));
        // engine-level failure: one line summarises the whole batch, not one line per doc
        String message = appender.getLastEventAndReset().getMessage().getFormattedMessage();
        assertThat(
            message,
            equalTo(
                "index-fail batch docCount ["
                    + docCount
                    + "] startingSeqNo [-2] allocation-id ["
                    + mockShard.routingEntry().allocationId()
                    + "] primaryTerm [1] operationPrimaryTerm [1] origin [PRIMARY] index [index] index-mode [logsdb]"
            )
        );
    }

    public void testPostIndexBatchSuccessNotLogged() {
        var shardId = ShardId.fromString("[index][123]");
        var listener = newListener(mockShard(shardId));

        listener.postIndexBatch(shardId, primaryBatch(1), List.of(successfulResult()));
        assertThat(appender.getLastEventAndReset(), nullValue());
    }

    public void testPostIndexBatchUserErrorLoggedAtTrace() {
        LogEvent event = postIndexBatchFailure(Level.TRACE, randomUserError());
        assertThat(event.getLevel(), equalTo(Level.TRACE));
        assertThat(event.getMessage().getFormattedMessage(), startsWith("index-fail [doc-0]"));
    }

    public void testPostIndexBatchUserErrorNotLoggedAtDebug() {
        assertThat(postIndexBatchFailure(Level.DEBUG, randomUserError()), nullValue());
    }

    /**
     * User errors on the single document path log at trace only, and never at debug or warn.
     */
    public void testPostIndexUserErrorLoggedAtTraceOnly() {
        Level level = randomFrom(Level.TRACE, Level.DEBUG, Level.INFO, Level.WARN);
        LogEvent event = postIndexFailure(level, randomUserError());
        if (level == Level.TRACE) {
            assertThat(event.getLevel(), equalTo(Level.TRACE));
            assertThat(event.getMessage().getFormattedMessage(), startsWith("index-fail [1]"));
        } else {
            assertThat(event, nullValue());
        }
    }

    public void testPostIndexBatchRealErrorFirstLoggedAtWarn() {
        Exception realError = randomFrom(
            new RuntimeException("test exception"),
            new IllegalArgumentException("other message"),
            new IllegalArgumentException()
        );
        LogEvent event = postIndexBatchFailure(randomFrom(Level.TRACE, Level.DEBUG, Level.INFO, Level.WARN), realError);
        assertThat(event.getLevel(), equalTo(Level.WARN));
        assertThat(event.getMessage().getFormattedMessage(), startsWith("real-index-fail [doc-0]"));
    }

    /**
     * A closed shard or engine is expected during relocation and shard close. It logs at debug on every path, never at warn,
     * and does not use up the warn window.
     */
    public void testShardClosedLoggedAtDebugOnly() {
        var previousLevel = testLogger1.getLevel();
        try {
            boolean debugEnabled = randomBoolean();
            Loggers.setLevel(testLogger1, debugEnabled ? Level.DEBUG : Level.WARN);
            var shardId = ShardId.fromString("[index][123]");
            var listener = newListener(mockShard(shardId));
            Exception closed = randomFrom(new AlreadyClosedException("engine is closed"), new IndexShardClosedException(shardId));
            appender.getLastEventAndReset();

            randomFailurePath(listener, shardId).accept(closed);
            LogEvent closedEvent = appender.getLastEventAndReset();
            if (debugEnabled) {
                assertThat(closedEvent.getLevel(), equalTo(Level.DEBUG));
            } else {
                assertThat(closedEvent, nullValue());
            }

            randomFailurePath(listener, shardId).accept(new RuntimeException("test exception"));
            assertThat(appender.getLastEventAndReset().getLevel(), equalTo(Level.WARN));
        } finally {
            Loggers.setLevel(testLogger1, previousLevel);
        }
    }

    /**
     * The first real failure of each window logs at warn. Other failures in the same window, on any shard of the node, log at
     * debug, or not at all when debug is disabled.
     */
    public void testRealFailureWarnsOncePerWindowPerNode() {
        var previousLevel = testLogger1.getLevel();
        try {
            boolean debugEnabled = randomBoolean();
            Loggers.setLevel(testLogger1, debugEnabled ? Level.DEBUG : Level.WARN);
            var now = new AtomicLong(randomLongBetween(0, Long.MAX_VALUE / 2));
            var nodeWindow = new AtomicLong();
            var shardId = ShardId.fromString("[index][123]");
            var otherShardId = ShardId.fromString("[other-index][0]");
            var listener = new IndexingFailuresDiagnosticListener(mockShard(shardId), now::get, nodeWindow);
            var otherShardListener = new IndexingFailuresDiagnosticListener(mockShard(otherShardId), now::get, nodeWindow);
            Consumer<Exception> logFailure = randomFailurePath(listener, shardId);
            Consumer<Exception> logOtherShardFailure = randomFailurePath(otherShardListener, otherShardId);
            appender.getLastEventAndReset();

            for (int window = 0; window < 2; window++) {
                logFailure.accept(new RuntimeException("test exception"));
                assertThat(appender.getLastEventAndReset().getLevel(), equalTo(Level.WARN));

                now.addAndGet(randomLongBetween(0, IndexingFailuresDiagnosticListener.WARN_WINDOW_MILLIS - 1));
                randomFrom(logFailure, logOtherShardFailure).accept(new RuntimeException("test exception"));
                LogEvent inWindowEvent = appender.getLastEventAndReset();
                if (debugEnabled) {
                    assertThat(inWindowEvent.getLevel(), equalTo(Level.DEBUG));
                } else {
                    assertThat(inWindowEvent, nullValue());
                }

                now.addAndGet(IndexingFailuresDiagnosticListener.WARN_WINDOW_MILLIS);
            }
        } finally {
            Loggers.setLevel(testLogger1, previousLevel);
        }
    }

    /**
     * Returns a randomly chosen way for the listener to receive a failure: single document or batch, as a thrown exception or as
     * a failed result.
     */
    private static Consumer<Exception> randomFailurePath(IndexingFailuresDiagnosticListener listener, ShardId shardId) {
        Engine.Index index = new Engine.Index(Uid.encodeId("doc_id"), 1, EngineTestCase.createParsedDoc("1", null));
        return randomFrom(
            e -> listener.postIndex(shardId, index, e),
            e -> listener.postIndex(shardId, index, failedResult(e)),
            e -> listener.postIndexBatch(shardId, primaryBatch(1), List.of(failedResult(e))),
            e -> listener.postIndexBatch(shardId, primaryBatch(1), e)
        );
    }

    private static Exception randomUserError() {
        var shardId = ShardId.fromString("[index][123]");
        return randomFrom(
            new DocumentMissingException(shardId, "doc-0"),
            new VersionConflictEngineException(shardId, "[doc-0]", "explanation"),
            new IllegalArgumentException("Number of documents in the shard cannot exceed [1]; for more information, see [url]")
        );
    }

    /**
     * Reports the failure through a randomly chosen single document overload: as a thrown exception or as a failed result.
     */
    private static LogEvent postIndexFailure(Level level, Exception failure) {
        var previousLevel = testLogger1.getLevel();
        try {
            Loggers.setLevel(testLogger1, level);
            var shardId = ShardId.fromString("[index][123]");
            var listener = newListener(mockShard(shardId));
            Engine.Index index = new Engine.Index(Uid.encodeId("doc_id"), 1, EngineTestCase.createParsedDoc("1", null));
            appender.getLastEventAndReset();
            if (randomBoolean()) {
                listener.postIndex(shardId, index, failure);
            } else {
                listener.postIndex(shardId, index, failedResult(failure));
            }
            return appender.getLastEventAndReset();
        } finally {
            Loggers.setLevel(testLogger1, previousLevel);
        }
    }

    private static LogEvent postIndexBatchFailure(Level level, Exception failure) {
        var previousLevel = testLogger1.getLevel();
        try {
            Loggers.setLevel(testLogger1, level);
            var shardId = ShardId.fromString("[index][123]");
            var listener = newListener(mockShard(shardId));
            appender.getLastEventAndReset();
            listener.postIndexBatch(shardId, primaryBatch(1), List.of(failedResult(failure)));
            return appender.getLastEventAndReset();
        } finally {
            Loggers.setLevel(testLogger1, previousLevel);
        }
    }

    /**
     * Each test gets its own warn window, so that the node-wide window does not leak state between tests.
     */
    private static IndexingFailuresDiagnosticListener newListener(IndexShard indexShard) {
        return new IndexingFailuresDiagnosticListener(indexShard, System::currentTimeMillis, new AtomicLong());
    }

    /**
     * A real {@link IndexShard} needs a store, engine, mapper service and thread pool. The listener only reads the routing entry,
     * the operation primary term and the index settings to build its log messages, so a mock that stubs those three is enough.
     */
    private static IndexShard mockShard(ShardId shardId) {
        ShardRouting shardRouting = TestShardRouting.newShardRouting(shardId, "node-id", true, ShardRoutingState.STARTED);
        IndexShard mockShard = mock(IndexShard.class);
        when(mockShard.routingEntry()).thenReturn(shardRouting);
        when(mockShard.getOperationPrimaryTerm()).thenReturn(1L);
        when(mockShard.indexSettings()).thenReturn(INDEX_SETTINGS);
        return mockShard;
    }

    private static Engine.IndexResult failedResult(Exception failure) {
        return new Engine.IndexResult(failure, 1L, "doc_id");
    }

    private static Engine.IndexResult successfulResult() {
        return new Engine.IndexResult(1L, 1L, 0L, true, "doc_id");
    }

    private static IndexOperationBatch primaryBatch(int docCount) {
        final BulkItemRequest[] items = new BulkItemRequest[docCount];
        for (int d = 0; d < docCount; d++) {
            items[d] = new BulkItemRequest(
                d,
                new IndexRequest("index").id("doc-" + d).source(new BytesArray("{\"n\":" + d + "}"), XContentType.JSON)
            );
        }
        return IndexOperationBatch.initFromBulk(
            items,
            0,
            docCount,
            null,
            IndexMode.STANDARD,
            Engine.Operation.Origin.PRIMARY,
            1L,
            0L,
            null
        );
    }
}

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
import org.elasticsearch.action.bulk.BulkItemRequest;
import org.elasticsearch.action.index.IndexRequest;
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
        var mockShard = mock(IndexShard.class);
        var shardRouting = TestShardRouting.newShardRouting(shardId, "node-id", true, ShardRoutingState.STARTED);
        when(mockShard.routingEntry()).thenReturn(shardRouting);
        when(mockShard.getOperationPrimaryTerm()).thenReturn(1L);
        when(mockShard.indexSettings()).thenReturn(INDEX_SETTINGS);
        IndexingFailuresDiagnosticListener indexingFailuresDiagnosticListener = new IndexingFailuresDiagnosticListener(mockShard);

        ParsedDocument doc = EngineTestCase.createParsedDoc("1", null);
        Engine.Index index = new Engine.Index(Uid.encodeId("doc_id"), 1, doc);
        indexingFailuresDiagnosticListener.postIndex(shardId, index, new RuntimeException("test exception"));
        String message = appender.getLastEventAndReset().getMessage().getFormattedMessage();
        assertThat(
            message,
            equalTo(
                "index-fail [1] seq# [-2] allocation-id ["
                    + shardRouting.allocationId()
                    + "] primaryTerm [1] operationPrimaryTerm [1] origin [PRIMARY] index [index] index-mode [logsdb]"
            )
        );
    }

    public void testPostIndexExceptionWarnDisabled() {
        var previousLevel = testLogger1.getLevel();
        try {
            Loggers.setLevel(testLogger1, Level.ERROR);
            var shardId = ShardId.fromString("[index][123]");
            var mockShard = mock(IndexShard.class);
            var shardRouting = TestShardRouting.newShardRouting(shardId, "node-id", true, ShardRoutingState.STARTED);
            when(mockShard.routingEntry()).thenReturn(shardRouting);
            when(mockShard.getOperationPrimaryTerm()).thenReturn(1L);
            when(mockShard.indexSettings()).thenReturn(INDEX_SETTINGS);
            IndexingFailuresDiagnosticListener indexingFailuresDiagnosticListener = new IndexingFailuresDiagnosticListener(mockShard);

            ParsedDocument doc = EngineTestCase.createParsedDoc("1", null);
            Engine.Index index = new Engine.Index(Uid.encodeId("doc_id"), 1, doc);
            indexingFailuresDiagnosticListener.postIndex(shardId, index, new RuntimeException("test exception"));
            assertThat(appender.getLastEventAndReset(), nullValue());
        } finally {
            Loggers.setLevel(testLogger1, previousLevel);
        }
    }

    public void testPostIndexFailure() {
        var shardId = ShardId.fromString("[index][123]");
        var mockShard = mock(IndexShard.class);
        var shardRouting = TestShardRouting.newShardRouting(shardId, "node-id", true, ShardRoutingState.STARTED);
        when(mockShard.routingEntry()).thenReturn(shardRouting);
        when(mockShard.getOperationPrimaryTerm()).thenReturn(1L);
        when(mockShard.indexSettings()).thenReturn(INDEX_SETTINGS);
        IndexingFailuresDiagnosticListener indexingFailuresDiagnosticListener = new IndexingFailuresDiagnosticListener(mockShard);

        ParsedDocument doc = EngineTestCase.createParsedDoc("1", null);
        Engine.Index index = new Engine.Index(Uid.encodeId("doc_id"), 1, doc);
        Engine.IndexResult indexResult = mock(Engine.IndexResult.class);
        when(indexResult.getResultType()).thenReturn(Engine.Result.Type.FAILURE);
        when(indexResult.getFailure()).thenReturn(new RuntimeException("test exception"));
        indexingFailuresDiagnosticListener.postIndex(shardId, index, indexResult);
        String message = appender.getLastEventAndReset().getMessage().getFormattedMessage();
        assertThat(
            message,
            equalTo(
                "index-fail [1] seq# [-2] allocation-id ["
                    + shardRouting.allocationId()
                    + "] primaryTerm [1] operationPrimaryTerm [1] origin [PRIMARY] index [index] index-mode [logsdb]"
            )
        );
    }

    public void testPostIndex() {
        var shardId = ShardId.fromString("[index][123]");
        var mockShard = mock(IndexShard.class);
        var shardRouting = TestShardRouting.newShardRouting(shardId, "node-id", true, ShardRoutingState.STARTED);
        when(mockShard.routingEntry()).thenReturn(shardRouting);
        when(mockShard.getOperationPrimaryTerm()).thenReturn(1L);
        when(mockShard.indexSettings()).thenReturn(INDEX_SETTINGS);
        IndexingFailuresDiagnosticListener indexingFailuresDiagnosticListener = new IndexingFailuresDiagnosticListener(mockShard);

        ParsedDocument doc = EngineTestCase.createParsedDoc("1", null);
        Engine.Index index = new Engine.Index(Uid.encodeId("doc_id"), 1, doc);
        Engine.IndexResult indexResult = mock(Engine.IndexResult.class);
        when(indexResult.getResultType()).thenReturn(Engine.Result.Type.SUCCESS);
        when(indexResult.getFailure()).thenReturn(new RuntimeException("test exception"));
        indexingFailuresDiagnosticListener.postIndex(shardId, index, indexResult);
        assertThat(appender.getLastEventAndReset(), nullValue());
    }

    public void testPostIndexBatchFailure() {
        var shardId = ShardId.fromString("[index][123]");
        var mockShard = mock(IndexShard.class);
        var shardRouting = TestShardRouting.newShardRouting(shardId, "node-id", true, ShardRoutingState.STARTED);
        when(mockShard.routingEntry()).thenReturn(shardRouting);
        when(mockShard.getOperationPrimaryTerm()).thenReturn(1L);
        when(mockShard.indexSettings()).thenReturn(INDEX_SETTINGS);
        IndexingFailuresDiagnosticListener listener = new IndexingFailuresDiagnosticListener(mockShard);

        IndexOperationBatch batch = primaryBatch(1);
        Engine.IndexResult indexResult = mock(Engine.IndexResult.class);
        when(indexResult.getResultType()).thenReturn(Engine.Result.Type.FAILURE);
        when(indexResult.getFailure()).thenReturn(new RuntimeException("test exception"));
        listener.postIndexBatch(shardId, batch, List.of(indexResult));
        String message = appender.getLastEventAndReset().getMessage().getFormattedMessage();
        assertThat(
            message,
            equalTo(
                "real-index-fail [doc-0] seq# [-2] allocation-id ["
                    + shardRouting.allocationId()
                    + "] primaryTerm [1] operationPrimaryTerm [1] origin [PRIMARY] index [index] index-mode [logsdb]"
            )
        );
    }

    public void testPostIndexBatchEngineException() {
        var shardId = ShardId.fromString("[index][123]");
        var mockShard = mock(IndexShard.class);
        var shardRouting = TestShardRouting.newShardRouting(shardId, "node-id", true, ShardRoutingState.STARTED);
        when(mockShard.routingEntry()).thenReturn(shardRouting);
        when(mockShard.getOperationPrimaryTerm()).thenReturn(1L);
        when(mockShard.indexSettings()).thenReturn(INDEX_SETTINGS);
        IndexingFailuresDiagnosticListener listener = new IndexingFailuresDiagnosticListener(mockShard);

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
                    + shardRouting.allocationId()
                    + "] primaryTerm [1] operationPrimaryTerm [1] origin [PRIMARY] index [index] index-mode [logsdb]"
            )
        );
    }

    public void testPostIndexBatchSuccessNotLogged() {
        var shardId = ShardId.fromString("[index][123]");
        var mockShard = mock(IndexShard.class);
        var shardRouting = TestShardRouting.newShardRouting(shardId, "node-id", true, ShardRoutingState.STARTED);
        when(mockShard.routingEntry()).thenReturn(shardRouting);
        when(mockShard.getOperationPrimaryTerm()).thenReturn(1L);
        when(mockShard.indexSettings()).thenReturn(INDEX_SETTINGS);
        IndexingFailuresDiagnosticListener listener = new IndexingFailuresDiagnosticListener(mockShard);

        IndexOperationBatch batch = primaryBatch(1);
        Engine.IndexResult indexResult = mock(Engine.IndexResult.class);
        when(indexResult.getResultType()).thenReturn(Engine.Result.Type.SUCCESS);
        listener.postIndexBatch(shardId, batch, List.of(indexResult));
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
     * The first real failure of each window logs at warn. Other failures in the same window log at debug, or not at all
     * when debug is disabled.
     */
    public void testRealFailureWarnsOncePerWindow() {
        var previousLevel = testLogger1.getLevel();
        try {
            boolean debugEnabled = randomBoolean();
            Loggers.setLevel(testLogger1, debugEnabled ? Level.DEBUG : Level.WARN);
            var shardId = ShardId.fromString("[index][123]");
            var mockShard = mock(IndexShard.class);
            when(mockShard.routingEntry()).thenReturn(
                TestShardRouting.newShardRouting(shardId, "node-id", true, ShardRoutingState.STARTED)
            );
            when(mockShard.getOperationPrimaryTerm()).thenReturn(1L);
            when(mockShard.indexSettings()).thenReturn(INDEX_SETTINGS);
            var now = new AtomicLong(randomLongBetween(0, Long.MAX_VALUE / 2));
            var listener = new IndexingFailuresDiagnosticListener(mockShard, now::get);

            Engine.IndexResult failedResult = mock(Engine.IndexResult.class);
            when(failedResult.getResultType()).thenReturn(Engine.Result.Type.FAILURE);
            when(failedResult.getFailure()).thenReturn(new RuntimeException("test exception"));
            Engine.Index index = new Engine.Index(Uid.encodeId("doc_id"), 1, EngineTestCase.createParsedDoc("1", null));
            Runnable logFailure = randomFrom(
                () -> listener.postIndex(shardId, index, new RuntimeException("test exception")),
                () -> listener.postIndex(shardId, index, failedResult),
                () -> listener.postIndexBatch(shardId, primaryBatch(1), List.of(failedResult)),
                () -> listener.postIndexBatch(shardId, primaryBatch(1), new RuntimeException("test exception"))
            );
            appender.getLastEventAndReset();

            for (int window = 0; window < 2; window++) {
                logFailure.run();
                assertThat(appender.getLastEventAndReset().getLevel(), equalTo(Level.WARN));

                now.addAndGet(randomLongBetween(0, IndexingFailuresDiagnosticListener.WARN_WINDOW_MILLIS - 1));
                logFailure.run();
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
            var mockShard = mock(IndexShard.class);
            var shardRouting = TestShardRouting.newShardRouting(shardId, "node-id", true, ShardRoutingState.STARTED);
            when(mockShard.routingEntry()).thenReturn(shardRouting);
            when(mockShard.getOperationPrimaryTerm()).thenReturn(1L);
            when(mockShard.indexSettings()).thenReturn(INDEX_SETTINGS);
            var listener = new IndexingFailuresDiagnosticListener(mockShard);
            Engine.Index index = new Engine.Index(Uid.encodeId("doc_id"), 1, EngineTestCase.createParsedDoc("1", null));
            appender.getLastEventAndReset();
            if (randomBoolean()) {
                listener.postIndex(shardId, index, failure);
            } else {
                Engine.IndexResult indexResult = mock(Engine.IndexResult.class);
                when(indexResult.getResultType()).thenReturn(Engine.Result.Type.FAILURE);
                when(indexResult.getFailure()).thenReturn(failure);
                listener.postIndex(shardId, index, indexResult);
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
            var mockShard = mock(IndexShard.class);
            var shardRouting = TestShardRouting.newShardRouting(shardId, "node-id", true, ShardRoutingState.STARTED);
            when(mockShard.routingEntry()).thenReturn(shardRouting);
            when(mockShard.getOperationPrimaryTerm()).thenReturn(1L);
            when(mockShard.indexSettings()).thenReturn(INDEX_SETTINGS);
            Engine.IndexResult indexResult = mock(Engine.IndexResult.class);
            when(indexResult.getResultType()).thenReturn(Engine.Result.Type.FAILURE);
            when(indexResult.getFailure()).thenReturn(failure);
            appender.getLastEventAndReset();
            new IndexingFailuresDiagnosticListener(mockShard).postIndexBatch(shardId, primaryBatch(1), List.of(indexResult));
            return appender.getLastEventAndReset();
        } finally {
            Loggers.setLevel(testLogger1, previousLevel);
        }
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

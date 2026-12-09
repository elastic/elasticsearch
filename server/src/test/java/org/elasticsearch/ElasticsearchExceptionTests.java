/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch;

import org.apache.lucene.util.Constants;
import org.elasticsearch.action.NoShardAvailableActionException;
import org.elasticsearch.action.RoutingMissingException;
import org.elasticsearch.action.SliceMissingException;
import org.elasticsearch.action.search.ReduceSearchPhaseException;
import org.elasticsearch.action.search.SearchPhaseExecutionException;
import org.elasticsearch.action.search.ShardSearchFailure;
import org.elasticsearch.action.support.broadcast.BroadcastShardOperationFailedException;
import org.elasticsearch.client.internal.transport.NoNodeAvailableException;
import org.elasticsearch.cluster.block.ClusterBlockException;
import org.elasticsearch.cluster.coordination.NoMasterBlockService;
import org.elasticsearch.cluster.node.DiscoveryNode;
import org.elasticsearch.cluster.node.DiscoveryNodeUtils;
import org.elasticsearch.common.ParsingException;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.UUIDs;
import org.elasticsearch.common.bytes.BytesArray;
import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.common.io.stream.BytesStreamOutput;
import org.elasticsearch.common.util.Maps;
import org.elasticsearch.common.xcontent.XContentHelper;
import org.elasticsearch.core.RestApiVersion;
import org.elasticsearch.core.Tuple;
import org.elasticsearch.index.Index;
import org.elasticsearch.index.IndexNotFoundException;
import org.elasticsearch.index.query.QueryShardException;
import org.elasticsearch.index.shard.IndexShardRecoveringException;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.node.NodeClosedException;
import org.elasticsearch.repositories.RepositoryException;
import org.elasticsearch.rest.RestStatus;
import org.elasticsearch.script.ScriptException;
import org.elasticsearch.search.SearchContextMissingException;
import org.elasticsearch.search.SearchShardTarget;
import org.elasticsearch.search.internal.ShardSearchContextId;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.transport.RemoteTransportException;
import org.elasticsearch.xcontent.ObjectPath;
import org.elasticsearch.xcontent.ToXContent;
import org.elasticsearch.xcontent.XContent;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.XContentFactory;
import org.elasticsearch.xcontent.XContentParseException;
import org.elasticsearch.xcontent.XContentParser;
import org.elasticsearch.xcontent.XContentType;

import java.io.EOFException;
import java.io.FileNotFoundException;
import java.io.IOException;
import java.nio.file.FileAlreadyExistsException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;

import static java.util.Collections.emptyList;
import static java.util.Collections.singleton;
import static java.util.Collections.singletonList;
import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertToXContentEquivalent;
import static org.hamcrest.CoreMatchers.hasItem;
import static org.hamcrest.CoreMatchers.hasItems;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.hasEntry;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.lessThan;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.nullValue;
import static org.hamcrest.Matchers.startsWith;

public class ElasticsearchExceptionTests extends ESTestCase {

    public void testStatus() {
        ElasticsearchException exception = new ElasticsearchException("test");
        assertThat(exception.status(), equalTo(RestStatus.INTERNAL_SERVER_ERROR));

        exception = new ElasticsearchException("test", new RuntimeException());
        assertThat(exception.status(), equalTo(RestStatus.INTERNAL_SERVER_ERROR));

        exception = new ElasticsearchException("test", new ResourceNotFoundException("test"));
        assertThat(exception.status(), equalTo(RestStatus.INTERNAL_SERVER_ERROR));

        exception = new RemoteTransportException("test", new ResourceNotFoundException("test"));
        assertThat(exception.status(), equalTo(RestStatus.NOT_FOUND));

        exception = new RemoteTransportException("test", new ResourceAlreadyExistsException("test"));
        assertThat(exception.status(), equalTo(RestStatus.BAD_REQUEST));

        exception = new RemoteTransportException("test", new IllegalArgumentException("foobar"));
        assertThat(exception.status(), equalTo(RestStatus.BAD_REQUEST));

        exception = new RemoteTransportException("test", new IllegalStateException("foobar"));
        assertThat(exception.status(), equalTo(RestStatus.INTERNAL_SERVER_ERROR));
    }

    public void testGuessRootCause() {
        {
            ElasticsearchException exception = new ElasticsearchException(
                "foo",
                new ElasticsearchException("bar", new IndexNotFoundException("foo", new RuntimeException("foobar")))
            );
            ElasticsearchException[] rootCauses = exception.guessRootCauses();
            assertEquals(rootCauses.length, 1);
            assertEquals(ElasticsearchException.getExceptionName(rootCauses[0]), "index_not_found_exception");
            assertEquals("no such index [foo]", rootCauses[0].getMessage());
            ShardSearchFailure failure = new ShardSearchFailure(
                new ParsingException(1, 2, "foobar", null),
                new SearchShardTarget("node_1", new ShardId("foo", "_na_", 1), null)
            );
            ShardSearchFailure failure1 = new ShardSearchFailure(
                new ParsingException(1, 2, "foobar", null),
                new SearchShardTarget("node_1", new ShardId("foo", "_na_", 2), null)
            );
            SearchPhaseExecutionException ex = new SearchPhaseExecutionException("search", "all shards failed", List.of(failure, failure1));
            if (randomBoolean()) {
                rootCauses = (randomBoolean() ? new RemoteTransportException("remoteboom", ex) : ex).guessRootCauses();
            } else {
                rootCauses = ElasticsearchException.guessRootCauses(randomBoolean() ? new RemoteTransportException("remoteboom", ex) : ex);
            }
            assertEquals("parsing_exception", ElasticsearchException.getExceptionName(rootCauses[0]));
            assertEquals("foobar", rootCauses[0].getMessage());

            ElasticsearchException oneLevel = new ElasticsearchException("foo", new RuntimeException("foobar"));
            rootCauses = oneLevel.guessRootCauses();
            assertEquals("exception", ElasticsearchException.getExceptionName(rootCauses[0]));
            assertEquals("foo", rootCauses[0].getMessage());
        }
        {
            ShardSearchFailure failure = new ShardSearchFailure(
                new ParsingException(1, 2, "foobar", null),
                new SearchShardTarget("node_1", new ShardId("foo", "_na_", 1), null)
            );
            ShardSearchFailure failure1 = new ShardSearchFailure(
                new QueryShardException(new Index("foo1", "_na_"), "foobar", null),
                new SearchShardTarget("node_1", new ShardId("foo1", "_na_", 1), null)
            );
            ShardSearchFailure failure2 = new ShardSearchFailure(
                new QueryShardException(new Index("foo1", "_na_"), "foobar", null),
                new SearchShardTarget("node_1", new ShardId("foo1", "_na_", 2), null)
            );
            SearchPhaseExecutionException ex = new SearchPhaseExecutionException(
                "search",
                "all shards failed",
                List.of(failure, failure1, failure2)
            );
            final ElasticsearchException[] rootCauses = ex.guessRootCauses();
            assertEquals(rootCauses.length, 2);
            assertEquals(ElasticsearchException.getExceptionName(rootCauses[0]), "parsing_exception");
            assertEquals(rootCauses[0].getMessage(), "foobar");
            assertEquals(1, ((ParsingException) rootCauses[0]).getLineNumber());
            assertEquals(2, ((ParsingException) rootCauses[0]).getColumnNumber());
            assertEquals("query_shard_exception", ElasticsearchException.getExceptionName(rootCauses[1]));
            assertEquals("foo1", rootCauses[1].getIndex().getName());
            assertEquals("foobar", rootCauses[1].getMessage());
        }

        {
            final ElasticsearchException[] foobars = ElasticsearchException.guessRootCauses(new IllegalArgumentException("foobar"));
            assertEquals(foobars.length, 1);
            assertThat(foobars[0], instanceOf(ElasticsearchException.class));
            assertEquals("foobar", foobars[0].getMessage());
            assertEquals(IllegalArgumentException.class, foobars[0].getCause().getClass());
            assertEquals("illegal_argument_exception", foobars[0].getExceptionName());
        }

        {
            final ElasticsearchException[] foobars = ElasticsearchException.guessRootCauses(
                new RemoteTransportException("abc", new IllegalArgumentException("foobar"))
            );
            assertEquals(foobars.length, 1);
            assertThat(foobars[0], instanceOf(ElasticsearchException.class));
            assertEquals("foobar", foobars[0].getMessage());
            assertEquals(IllegalArgumentException.class, foobars[0].getCause().getClass());
            assertEquals("illegal_argument_exception", foobars[0].getExceptionName());
        }

        {
            XContentParseException inner = new XContentParseException(null, "inner");
            XContentParseException outer = new XContentParseException(null, "outer", inner);
            final ElasticsearchException[] causes = ElasticsearchException.guessRootCauses(outer);
            assertEquals(causes.length, 1);
            assertThat(causes[0], instanceOf(ElasticsearchException.class));
            assertEquals("inner", causes[0].getMessage());
            assertEquals("x_content_parse_exception", causes[0].getExceptionName());
        }

        {
            ElasticsearchException inner = new ElasticsearchException("inner");
            XContentParseException outer = new XContentParseException(null, "outer", inner);
            final ElasticsearchException[] causes = ElasticsearchException.guessRootCauses(outer);
            assertEquals(causes.length, 1);
            assertThat(causes[0], instanceOf(ElasticsearchException.class));
            assertEquals("inner", causes[0].getMessage());
            assertEquals("exception", causes[0].getExceptionName());
        }
    }

    public void testReduceSearchPhaseExceptionWithNoShardFailuresAndNoCause() throws IOException {
        final ReduceSearchPhaseException ex = new ReduceSearchPhaseException("search", "no shard failure", null, List.of());

        XContentBuilder builder = XContentFactory.jsonBuilder();
        builder.startObject();
        ex.toXContent(builder, ToXContent.EMPTY_PARAMS);
        builder.endObject();
        String expected = """
            {
              "type": "reduce_search_phase_exception",
              "reason": "[reduce] no shard failure",
              "phase": "search",
              "grouped": true,
              "failed_shards": []
            }""";
        assertEquals(XContentHelper.stripWhitespace(expected), Strings.toString(builder));
        assertEquals(RestStatus.INTERNAL_SERVER_ERROR.getStatus(), ex.status().getStatus());
    }

    public void testReduceSearchPhaseExceptionWithNoShardFailuresAndCause() throws IOException {
        final ReduceSearchPhaseException ex = new ReduceSearchPhaseException(
            "search",
            "no shard failure",
            new IllegalArgumentException("illegal argument"),
            List.of()
        );

        XContentBuilder builder = XContentFactory.jsonBuilder();
        builder.startObject();
        ex.toXContent(builder, ToXContent.EMPTY_PARAMS);
        builder.endObject();
        String expected = """
            {
              "type": "reduce_search_phase_exception",
              "reason": "[reduce] no shard failure",
              "phase": "search",
              "grouped": true,
              "failed_shards": [],
              "caused_by":{"type":"illegal_argument_exception","reason":"illegal argument"}
            }""";
        assertEquals(XContentHelper.stripWhitespace(expected), Strings.toString(builder));
        assertEquals(RestStatus.BAD_REQUEST.getStatus(), ex.status().getStatus());
    }

    public void testSearchPhaseExecutionExceptionWithNoShardFailuresAndNoCause() throws IOException {
        final SearchPhaseExecutionException ex = new SearchPhaseExecutionException("search", "no shard failure", null, List.of());

        XContentBuilder builder = XContentFactory.jsonBuilder();
        builder.startObject();
        ex.toXContent(builder, ToXContent.EMPTY_PARAMS);
        builder.endObject();
        String expected = """
            {
              "type": "search_phase_execution_exception",
              "reason": "no shard failure",
              "phase": "search",
              "grouped": true,
              "failed_shards": []
            }""";
        assertEquals(XContentHelper.stripWhitespace(expected), Strings.toString(builder));
        assertEquals(RestStatus.SERVICE_UNAVAILABLE.getStatus(), ex.status().getStatus());
    }

    public void testReduceSearchPhaseExecutionExceptionWithNoShardFailuresAndCause() throws IOException {
        final SearchPhaseExecutionException ex = new SearchPhaseExecutionException(
            "search",
            "no shard failure",
            new IllegalArgumentException("illegal argument"),
            List.of()
        );

        XContentBuilder builder = XContentFactory.jsonBuilder();
        builder.startObject();
        ex.toXContent(builder, ToXContent.EMPTY_PARAMS);
        builder.endObject();
        String expected = """
            {
              "type": "search_phase_execution_exception",
              "reason": "no shard failure",
              "phase": "search",
              "grouped": true,
              "failed_shards": [],
              "caused_by":{"type":"illegal_argument_exception","reason":"illegal argument"}
            }""";
        assertEquals(XContentHelper.stripWhitespace(expected), Strings.toString(builder));
        assertEquals(RestStatus.BAD_REQUEST.getStatus(), ex.status().getStatus());
    }

    public void testDeduplicate() throws IOException {
        {
            ShardSearchFailure failure = new ShardSearchFailure(
                new ParsingException(1, 2, "foobar", null),
                new SearchShardTarget("node_1", new ShardId("foo", "_na_", 1), null)
            );
            ShardSearchFailure failure1 = new ShardSearchFailure(
                new ParsingException(1, 2, "foobar", null),
                new SearchShardTarget("node_1", new ShardId("foo", "_na_", 2), null)
            );
            SearchPhaseExecutionException ex = new SearchPhaseExecutionException(
                "search",
                "all shards failed",
                randomBoolean() ? failure1.getCause() : failure.getCause(),
                List.of(failure, failure1)
            );
            XContentBuilder builder = XContentFactory.jsonBuilder();
            builder.startObject();
            ex.toXContent(builder, ToXContent.EMPTY_PARAMS);
            builder.endObject();
            String expected = """
                {
                  "type": "search_phase_execution_exception",
                  "reason": "all shards failed",
                  "phase": "search",
                  "grouped": true,
                  "failed_shards": [
                    {
                      "shard": 1,
                      "index": "foo",
                      "node": "node_1",
                      "reason": {
                        "type": "parsing_exception",
                        "reason": "foobar",
                        "line": 1,
                        "col": 2
                      }
                    }
                  ]
                }""";
            assertEquals(XContentHelper.stripWhitespace(expected), Strings.toString(builder));
        }
        {
            ShardSearchFailure failure = new ShardSearchFailure(
                new ParsingException(1, 2, "foobar", null),
                new SearchShardTarget("node_1", new ShardId("foo", "_na_", 1), null)
            );
            ShardSearchFailure failure1 = new ShardSearchFailure(
                new QueryShardException(new Index("foo1", "_na_"), "foobar", null),
                new SearchShardTarget("node_1", new ShardId("foo1", "_na_", 1), null)
            );
            ShardSearchFailure failure2 = new ShardSearchFailure(
                new QueryShardException(new Index("foo1", "_na_"), "foobar", null),
                new SearchShardTarget("node_1", new ShardId("foo1", "_na_", 2), null)
            );
            SearchPhaseExecutionException ex = new SearchPhaseExecutionException(
                "search",
                "all shards failed",
                List.of(failure, failure1, failure2)
            );
            XContentBuilder builder = XContentFactory.jsonBuilder();
            builder.startObject();
            ex.toXContent(builder, ToXContent.EMPTY_PARAMS);
            builder.endObject();

            String expected = """
                {
                  "type": "search_phase_execution_exception",
                  "reason": "all shards failed",
                  "phase": "search",
                  "grouped": true,
                  "failed_shards": [
                    {
                      "shard": 1,
                      "index": "foo",
                      "node": "node_1",
                      "reason": {
                        "type": "parsing_exception",
                        "reason": "foobar",
                        "line": 1,
                        "col": 2
                      }
                    },
                    {
                      "shard": 1,
                      "index": "foo1",
                      "node": "node_1",
                      "reason": {
                        "type": "query_shard_exception",
                        "reason": "foobar",
                        "index_uuid": "_na_",
                        "index": "foo1"
                      }
                    }
                  ]
                }""";
            assertEquals(XContentHelper.stripWhitespace(expected), Strings.toString(builder));
        }
        {
            ShardSearchFailure failure = new ShardSearchFailure(
                new ParsingException(1, 2, "foobar", null),
                new SearchShardTarget("node_1", new ShardId("foo", "_na_", 1), null)
            );
            ShardSearchFailure failure1 = new ShardSearchFailure(
                new ParsingException(1, 2, "foobar", null),
                new SearchShardTarget("node_1", new ShardId("foo", "_na_", 2), null)
            );
            NullPointerException nullPointerException = new NullPointerException();
            SearchPhaseExecutionException ex = new SearchPhaseExecutionException(
                "search",
                "all shards failed",
                nullPointerException,
                List.of(failure, failure1)
            );
            assertEquals(nullPointerException, ex.getCause());
            XContentBuilder builder = XContentFactory.jsonBuilder();
            builder.startObject();
            ex.toXContent(builder, ToXContent.EMPTY_PARAMS);
            builder.endObject();

            String expected = """
                {
                  "type": "search_phase_execution_exception",
                  "reason": "all shards failed",
                  "phase": "search",
                  "grouped": true,
                  "failed_shards": [
                    {
                      "shard": 1,
                      "index": "foo",
                      "node": "node_1",
                      "reason": {
                        "type": "parsing_exception",
                        "reason": "foobar",
                        "line": 1,
                        "col": 2
                      }
                    }
                  ],
                  "caused_by": {
                    "type": "null_pointer_exception",
                    "reason": null
                  }
                }""";
            assertEquals(XContentHelper.stripWhitespace(expected), Strings.toString(builder));
        }
    }

    /**
     * Check whether this exception contains an exception of the given type:
     * either it is of the given class itself or it contains a nested cause
     * of the given type.
     *
     * @param exType the exception type to look for
     * @return whether there is a nested exception of the specified type
     */
    private static boolean contains(Throwable t, Class<? extends Throwable> exType) {
        if (exType == null) {
            return false;
        }
        for (Throwable cause = t; t != null; t = t.getCause()) {
            if (exType.isInstance(cause)) {
                return true;
            }
        }
        return false;
    }

    public void testGetRootCause() {
        Exception root = new RuntimeException("foobar");
        ElasticsearchException exception = new ElasticsearchException(
            "foo",
            new ElasticsearchException("bar", new IllegalArgumentException("index is closed", root))
        );
        assertEquals(root, exception.getRootCause());
        assertTrue(contains(exception, RuntimeException.class));
        assertFalse(contains(exception, EOFException.class));
    }

    public void testToString() {
        ElasticsearchException exception = new ElasticsearchException(
            "foo",
            new ElasticsearchException("bar", new IllegalArgumentException("index is closed", new RuntimeException("foobar")))
        );
        assertThat(exception.toString(), equalTo("org.elasticsearch.ElasticsearchException: foo"));
    }

    public void testGetDetailedMessage() {
        ElasticsearchException exception = new ElasticsearchException(
            "foo",
            new ElasticsearchException("bar", new IllegalArgumentException("index is closed", new RuntimeException("foobar")))
        );
        assertThat(
            exception.getDetailedMessage(),
            equalTo(
                "org.elasticsearch.ElasticsearchException: foo; org.elasticsearch.ElasticsearchException: bar; "
                    + "java.lang.IllegalArgumentException: index is closed"
            )
        );
    }

    public void testToXContent() throws IOException {
        {
            ElasticsearchException e = new ElasticsearchException("test");
            assertThrowableAsJson(e, """
                {"type":"exception","reason":"test"}""");
        }
        {
            ElasticsearchException e = new IndexShardRecoveringException(new ShardId("_test", "_0", 5));
            assertThrowableAsJson(e, """
                {
                  "type": "index_shard_recovering_exception",
                  "reason": "CurrentState[RECOVERING] Already recovering",
                  "index_uuid": "_0",
                  "shard": "5",
                  "index": "_test"
                }""");
        }
        {
            ElasticsearchException e = new BroadcastShardOperationFailedException(
                new ShardId("_index", "_uuid", 12),
                "foo",
                new IllegalStateException("bar")
            );
            assertThrowableAsJson(e, """
                {
                  "type": "illegal_state_exception",
                  "reason": "bar"
                }""");
        }
        {
            ElasticsearchException e = new ElasticsearchException(new IllegalArgumentException("foo"));
            assertThrowableAsJson(e, """
                {
                  "type": "exception",
                  "reason": "java.lang.IllegalArgumentException: foo",
                  "caused_by": {
                    "type": "illegal_argument_exception",
                    "reason": "foo"
                  }
                }""");
        }
        {
            ElasticsearchException ex = new ElasticsearchException(
                "foo",
                new ElasticsearchException("bar", new IllegalArgumentException("index is closed", new RuntimeException("foobar")))
            );
            assertThrowableAsJson(ex, """
                {
                  "type": "exception",
                  "reason": "foo",
                  "caused_by": {
                    "type": "exception",
                    "reason": "bar",
                    "caused_by": {
                      "type": "illegal_argument_exception",
                      "reason": "index is closed",
                      "caused_by": {
                        "type": "runtime_exception",
                        "reason": "foobar"
                      }
                    }
                  }
                }""");
        }
        {
            ElasticsearchException e = new ElasticsearchException("foo", new IllegalStateException("bar"));

            assertThrowableAsJson(e, """
                {
                  "type": "exception",
                  "reason": "foo",
                  "caused_by": {
                    "type": "illegal_state_exception",
                    "reason": "bar"
                  }
                }""");

            // Test the same exception but with the "rest.exception.stacktrace.skip" parameter disabled: the stack_trace must be present
            // in the JSON. Since the stack can be large, it only checks the beginning of the JSON.
            ToXContent.Params params = new ToXContent.MapParams(
                Collections.singletonMap(ElasticsearchException.REST_EXCEPTION_SKIP_STACK_TRACE, "false")
            );
            String actual;
            try (XContentBuilder builder = XContentBuilder.builder(XContentType.JSON.xContent())) {
                builder.startObject();
                e.toXContent(builder, params);
                builder.endObject();
                actual = Strings.toString(builder);
            }
            Object[] args = new Object[] { Constants.WINDOWS ? "\\r\\n" : "\\n" };
            assertThat(actual, startsWith(Strings.format("""
                {"type":"exception","reason":"foo","caused_by":{"type":"illegal_state_exception","reason":"bar",\
                "stack_trace":"java.lang.IllegalStateException: bar%s\\tat org.elasticsearch.""", args)));
        }
    }

    public void testGenerateFailureToXContentWithNoDetails() throws IOException {
        {
            Exception ex = new FileNotFoundException("foo not found");
            for (int i = 0; i < randomInt(10); i++) {
                ex = new RemoteTransportException("foobar", ex);
            }
            assertFailureAsJson(ex, """
                {"error":{"type":"file_not_found_exception","reason":"foo not found"}}""", false);
        }
        {
            ParsingException ex = new ParsingException(1, 2, "foobar", null);
            assertFailureAsJson(ex, """
                {"error":{"type":"parsing_exception","reason":"foobar"}}""", false);
        }

        { // header and metadata shouldn't be rendered
            ParsingException ex = new ParsingException(1, 2, "foobar", null);
            ex.addMetadata("es.test1", "value1");
            ex.addMetadata("es.test2", "value2");
            ex.addBodyHeader("test", "some value");
            ex.addBodyHeader("test_multi", "some value", "another value");

            String expected = """
                {"error":{"type": "parsing_exception","reason": "foobar"}}""";
            assertFailureAsJson(ex, expected, false);
        }
    }

    public void testGenerateFailureToXContentWithDetails() throws IOException {
        {
            Exception ex = new FileNotFoundException("foo not found");
            for (int i = 0; i < randomInt(10); i++) {
                ex = new RemoteTransportException("foobar", ex);
            }
            assertFailureAsJson(ex, """
                {"error":{"type":"file_not_found_exception","reason":"foo not found",
                "root_cause":[{"type":"file_not_found_exception","reason":"foo not found"}]}}""", true);
        }
        {
            ParsingException ex = new ParsingException(1, 2, "foobar", null);
            assertFailureAsJson(ex, """
                {"error":{"type":"parsing_exception","reason":"foobar","line":1,"col":2,
                "root_cause":[{"type":"parsing_exception","reason":"foobar","line":1,"col":2}]}}""", true);
        }

        { // render header and metadata
            ParsingException ex = new ParsingException(1, 2, "foobar", null);
            ex.addMetadata("es.test1", "value1");
            ex.addMetadata("es.test2", "value2");
            ex.addBodyHeader("test", "some value");
            ex.addBodyHeader("test_multi", "some value", "another value");

            String expectedFragment = """
                {
                  "type": "parsing_exception",
                  "reason": "foobar",
                  "line": 1,
                  "col": 2,
                  "test1": "value1",
                  "test2": "value2",
                  "header": {
                    "test_multi": [
                      "some value",
                      "another value"
                    ],
                    "test": "some value"
                  }
                """;
            String expected = "{\"error\":" + expectedFragment + ",\"root_cause\":[" + expectedFragment + "}]}}";
            assertFailureAsJson(ex, expected, true);
        }
    }

    public void testGenerateThrowableToXContent() throws IOException {
        {
            Exception ex = new FileNotFoundException("foo not found");
            for (int i = 0; i < randomInt(10); i++) {
                ex = new RemoteTransportException("foobar", ex);
            }
            assertThrowableAsJson(ex, """
                {"type":"file_not_found_exception","reason":"foo not found"}""");
        }
        {
            ParsingException ex = new ParsingException(1, 2, "foobar", null);
            assertThrowableAsJson(ex, """
                {"type":"parsing_exception","reason":"foobar","line":1,"col":2}""");
        }

        { // test equivalence
            ElasticsearchException ex = new RemoteTransportException("foobar", new FileNotFoundException("foo not found"));
            String toXContentString = Strings.toString(ex);
            String throwableString = Strings.toString((builder, params) -> {
                ElasticsearchException.generateThrowableXContent(builder, params, ex);
                return builder;
            });

            assertEquals(throwableString, toXContentString);
            assertEquals("""
                {"type":"file_not_found_exception","reason":"foo not found"}""", toXContentString);
        }

        { // render header and metadata
            ParsingException ex = new ParsingException(1, 2, "foobar", null);
            ex.addMetadata("es.test1", "value1");
            ex.addMetadata("es.test2", "value2");
            ex.addBodyHeader("test", "some value");
            ex.addBodyHeader("test_multi", "some value", "another value");

            String expected = """
                {
                  "type": "parsing_exception",
                  "reason": "foobar",
                  "line": 1,
                  "col": 2,
                  "test1": "value1",
                  "test2": "value2",
                  "header": {
                    "test_multi": [
                      "some value",
                      "another value"
                    ],
                    "test": "some value"
                  }
                }""";
            assertThrowableAsJson(ex, expected);
        }
    }

    public void testToXContentWithHeadersAndMetadata() throws IOException {
        ElasticsearchException e = new ElasticsearchException(
            "foo",
            new ElasticsearchException(
                "bar",
                new ElasticsearchException("baz", new ClusterBlockException(singleton(NoMasterBlockService.NO_MASTER_BLOCK_WRITES)))
            )
        );
        e.addBodyHeader("foo_0", "0");
        e.addBodyHeader("foo_1", "1");
        e.addMetadata("es.metadata_foo_0", "foo_0");
        e.addMetadata("es.metadata_foo_1", "foo_1");

        final String expectedJson = """
            {
              "type": "exception",
              "reason": "foo",
              "metadata_foo_0": "foo_0",
              "metadata_foo_1": "foo_1",
              "caused_by": {
                "type": "exception",
                "reason": "bar",
                "caused_by": {
                  "type": "exception",
                  "reason": "baz",
                  "caused_by": {
                    "type": "cluster_block_exception",
                    "reason": "blocked by: [SERVICE_UNAVAILABLE/2/no master];"
                  }
                }
              },
              "header": {
                "foo_0": "0",
                "foo_1": "1"
              }
            }""";

        assertThrowableAsJson(e, expectedJson);

        ElasticsearchException parsed;
        try (XContentParser parser = createParser(XContentType.JSON.xContent(), expectedJson)) {
            assertEquals(XContentParser.Token.START_OBJECT, parser.nextToken());
            parsed = ElasticsearchException.fromXContent(parser);
            assertEquals(XContentParser.Token.END_OBJECT, parser.currentToken());
            assertNull(parser.nextToken());
        }

        assertNotNull(parsed);
        assertEquals(parsed.getMessage(), "Elasticsearch exception [type=exception, reason=foo]");
        assertThat(parsed.getBodyHeaderKeys(), hasSize(2));
        assertEquals(parsed.getBodyHeader("foo_0").get(0), "0");
        assertEquals(parsed.getBodyHeader("foo_1").get(0), "1");
        assertThat(parsed.getMetadataKeys(), hasSize(2));
        assertEquals(parsed.getMetadata("es.metadata_foo_0").get(0), "foo_0");
        assertEquals(parsed.getMetadata("es.metadata_foo_1").get(0), "foo_1");

        ElasticsearchException cause = (ElasticsearchException) parsed.getCause();
        assertEquals(cause.getMessage(), "Elasticsearch exception [type=exception, reason=bar]");

        cause = (ElasticsearchException) cause.getCause();
        assertEquals(cause.getMessage(), "Elasticsearch exception [type=exception, reason=baz]");

        cause = (ElasticsearchException) cause.getCause();
        assertEquals(
            cause.getMessage(),
            "Elasticsearch exception [type=cluster_block_exception, reason=blocked by: [SERVICE_UNAVAILABLE/2/no master];]"
        );
    }

    @SuppressWarnings("unchecked")
    public void testToXContentWithObjectCycles() throws Exception {
        ElasticsearchException root = new ElasticsearchException("root exception");

        ElasticsearchException suppressed1 = new ElasticsearchException("suppressed#1", root);

        ElasticsearchException suppressed2 = new ElasticsearchException("suppressed#2");
        ElasticsearchException suppressed3 = new ElasticsearchException("suppressed#3");
        suppressed3.addSuppressed(suppressed2);
        suppressed2.addSuppressed(suppressed3);

        root.addSuppressed(suppressed1);
        root.addSuppressed(suppressed2);
        root.addSuppressed(suppressed3);

        // Because we support up to 100 nested exceptions, this JSON ends up very long.
        // Rather than assert the full content, we check that
        // (a) it generated successfully (no StackOverflowErrors)
        BytesReference xContent = XContentHelper.toXContent(root, XContentType.JSON, randomBoolean());
        // (b) it's valid JSON
        final Map<String, Object> map = XContentHelper.convertToMap(xContent, false, XContentType.JSON).v2();
        // (c) it contains the right content
        assertThat(ObjectPath.eval("type", map), equalTo("exception"));
        assertThat(ObjectPath.eval("reason", map), equalTo("root exception"));
        assertThat(ObjectPath.eval("suppressed.0.reason", map), equalTo("suppressed#1"));
        assertThat(ObjectPath.eval("suppressed.0.caused_by.reason", map), equalTo("root exception"));
        assertThat(ObjectPath.eval("suppressed.0.caused_by.suppressed.0.reason", map), equalTo("suppressed#1"));
        assertThat(ObjectPath.eval("suppressed.1.reason", map), equalTo("suppressed#2"));
        assertThat(ObjectPath.eval("suppressed.1.suppressed.0.reason", map), equalTo("suppressed#3"));
        assertThat(ObjectPath.eval("suppressed.1.suppressed.0.suppressed.0.reason", map), equalTo("suppressed#2"));
        assertThat(ObjectPath.eval("suppressed.2.reason", map), equalTo("suppressed#3"));
        assertThat(ObjectPath.eval("suppressed.2.suppressed.0.reason", map), equalTo("suppressed#2"));
        assertThat(ObjectPath.eval("suppressed.2.suppressed.0.suppressed.0.reason", map), equalTo("suppressed#3"));

        String tailExceptionPath = ".suppressed.0.caused_by".repeat(50).substring(1) + ".suppressed.0";
        final Object tailException = ObjectPath.eval(tailExceptionPath, map);
        assertThat(tailException, not(nullValue()));
        assertThat(tailException, instanceOf(Map.class));
        assertThat((Map<String, Object>) tailException, hasEntry("reason", "too many nested exceptions"));
        assertThat((Map<String, Object>) tailException, hasEntry("type", "illegal_state_exception"));
    }

    public void testFromXContent() throws IOException {
        final XContent xContent = randomFrom(XContentType.values()).xContent();
        XContentBuilder builder = XContentBuilder.builder(xContent)
            .startObject()
            .field("type", "foo")
            .field("reason", "something went wrong")
            .field("stack_trace", "...")
            .endObject();

        builder = shuffleXContent(builder);
        ElasticsearchException parsed;
        try (XContentParser parser = createParser(xContent, BytesReference.bytes(builder))) {
            assertEquals(XContentParser.Token.START_OBJECT, parser.nextToken());
            parsed = ElasticsearchException.fromXContent(parser);
            assertEquals(XContentParser.Token.END_OBJECT, parser.currentToken());
            assertNull(parser.nextToken());
        }

        assertNotNull(parsed);
        assertEquals(parsed.getMessage(), "Elasticsearch exception [type=foo, reason=something went wrong, stack_trace=...]");
    }

    public void testFromXContentWithCause() throws IOException {
        ElasticsearchException e = new ElasticsearchException(
            "foo",
            new ElasticsearchException("bar", new ElasticsearchException("baz", new RoutingMissingException("_test", "_id")))
        );

        final XContent xContent = randomFrom(XContentType.values()).xContent();
        XContentBuilder builder = XContentBuilder.builder(xContent).startObject().value(e).endObject();
        builder = shuffleXContent(builder);

        ElasticsearchException parsed;
        try (XContentParser parser = createParser(builder)) {
            assertEquals(XContentParser.Token.START_OBJECT, parser.nextToken());
            parsed = ElasticsearchException.fromXContent(parser);
            assertEquals(XContentParser.Token.END_OBJECT, parser.currentToken());
            assertNull(parser.nextToken());
        }

        assertNotNull(parsed);
        assertEquals(parsed.getMessage(), "Elasticsearch exception [type=exception, reason=foo]");

        ElasticsearchException cause = (ElasticsearchException) parsed.getCause();
        assertEquals(cause.getMessage(), "Elasticsearch exception [type=exception, reason=bar]");

        cause = (ElasticsearchException) cause.getCause();
        assertEquals(cause.getMessage(), "Elasticsearch exception [type=exception, reason=baz]");

        cause = (ElasticsearchException) cause.getCause();
        assertEquals(
            cause.getMessage(),
            "Elasticsearch exception [type=routing_missing_exception, reason=routing is required for [_test]/[_id]]"
        );
        assertThat(cause.getBodyHeaderKeys(), hasSize(0));
        assertThat(cause.getMetadataKeys(), hasSize(2));
        assertThat(cause.getMetadata("es.index"), hasItem("_test"));
        assertThat(cause.getMetadata("es.index_uuid"), hasItem("_na_"));
    }

    public void testFromXContentWithSliceMissingCause() throws IOException {
        ElasticsearchException e = new ElasticsearchException("foo", new SliceMissingException("_test", "_id"));

        final XContent xContent = randomFrom(XContentType.values()).xContent();
        XContentBuilder builder = XContentBuilder.builder(xContent).startObject().value(e).endObject();
        builder = shuffleXContent(builder);

        ElasticsearchException parsed;
        try (XContentParser parser = createParser(builder)) {
            assertEquals(XContentParser.Token.START_OBJECT, parser.nextToken());
            parsed = ElasticsearchException.fromXContent(parser);
            assertEquals(XContentParser.Token.END_OBJECT, parser.currentToken());
            assertNull(parser.nextToken());
        }

        assertNotNull(parsed);
        assertEquals(parsed.getMessage(), "Elasticsearch exception [type=exception, reason=foo]");
        ElasticsearchException cause = (ElasticsearchException) parsed.getCause();
        assertEquals(
            cause.getMessage(),
            "Elasticsearch exception [type=slice_missing_exception, reason=slice is required for [_test]/[_id]]"
        );
        assertThat(cause.getMetadata("es.index"), hasItem("_test"));
        assertThat(cause.getMetadata("es.index_uuid"), hasItem("_na_"));
    }

    public void testFromXContentWithHeadersAndMetadata() throws IOException {
        RoutingMissingException routing = new RoutingMissingException("_test", "_id");
        ElasticsearchException baz = new ElasticsearchException("baz", routing);
        baz.addBodyHeader("baz_0", "baz0");
        baz.addMetadata("es.baz_1", "baz1");
        baz.addBodyHeader("baz_2", "baz2");
        baz.addMetadata("es.baz_3", "baz3");
        ElasticsearchException bar = new ElasticsearchException("bar", baz);
        bar.addMetadata("es.bar_0", "bar0");
        bar.addBodyHeader("bar_1", "bar1");
        bar.addMetadata("es.bar_2", "bar2");
        ElasticsearchException foo = new ElasticsearchException("foo", bar);
        foo.addMetadata("es.foo_0", "foo0");
        foo.addBodyHeader("foo_1", "foo1");

        final XContent xContent = randomFrom(XContentType.values()).xContent();
        XContentBuilder builder = XContentBuilder.builder(xContent).startObject().value(foo).endObject();
        builder = shuffleXContent(builder);

        ElasticsearchException parsed;
        try (XContentParser parser = createParser(builder)) {
            assertEquals(XContentParser.Token.START_OBJECT, parser.nextToken());
            parsed = ElasticsearchException.fromXContent(parser);
            assertEquals(XContentParser.Token.END_OBJECT, parser.currentToken());
            assertNull(parser.nextToken());
        }

        assertNotNull(parsed);
        assertEquals("Elasticsearch exception [type=exception, reason=foo]", parsed.getMessage());
        assertThat(parsed.getBodyHeaderKeys(), hasSize(1));
        assertThat(parsed.getBodyHeader("foo_1"), hasItem("foo1"));
        assertThat(parsed.getMetadataKeys(), hasSize(1));
        assertThat(parsed.getMetadata("es.foo_0"), hasItem("foo0"));

        ElasticsearchException cause = (ElasticsearchException) parsed.getCause();
        assertEquals(cause.getMessage(), "Elasticsearch exception [type=exception, reason=bar]");
        assertThat(cause.getBodyHeaderKeys(), hasSize(1));
        assertThat(cause.getBodyHeader("bar_1"), hasItem("bar1"));
        assertThat(cause.getMetadataKeys(), hasSize(2));
        assertThat(cause.getMetadata("es.bar_0"), hasItem("bar0"));
        assertThat(cause.getMetadata("es.bar_2"), hasItem("bar2"));

        cause = (ElasticsearchException) cause.getCause();
        assertEquals(cause.getMessage(), "Elasticsearch exception [type=exception, reason=baz]");
        assertThat(cause.getBodyHeaderKeys(), hasSize(2));
        assertThat(cause.getBodyHeader("baz_0"), hasItem("baz0"));
        assertThat(cause.getBodyHeader("baz_2"), hasItem("baz2"));
        assertThat(cause.getMetadataKeys(), hasSize(2));
        assertThat(cause.getMetadata("es.baz_1"), hasItem("baz1"));
        assertThat(cause.getMetadata("es.baz_3"), hasItem("baz3"));

        cause = (ElasticsearchException) cause.getCause();
        assertEquals(
            cause.getMessage(),
            "Elasticsearch exception [type=routing_missing_exception, reason=routing is required for [_test]/[_id]]"
        );
        assertThat(cause.getBodyHeaderKeys(), hasSize(0));
        assertThat(cause.getMetadataKeys(), hasSize(2));
        assertThat(cause.getMetadata("es.index"), hasItem("_test"));
        assertThat(cause.getMetadata("es.index_uuid"), hasItem("_na_"));
    }

    /**
     * Test that some values like arrays of numbers are ignored when parsing back
     * an exception.
     */
    public void testFromXContentWithIgnoredMetadataAndHeaders() throws IOException {
        final XContent xContent = randomFrom(XContentType.values()).xContent();

        // The exception content to parse is built using a XContentBuilder
        // because the current Java API does not allow to add metadata/headers
        // of other types than list of strings.
        BytesReference originalBytes;
        try (XContentBuilder builder = XContentBuilder.builder(xContent)) {
            builder.startObject()
                .field("metadata_int", 1)
                .array("metadata_array_of_ints", new int[] { 8, 13, 21 })
                .field("reason", "Custom reason")
                .array("metadata_array_of_boolean", new boolean[] { false, false })
                .startArray("metadata_array_of_objects")
                .startObject()
                .field("object_array_one", "value_one")
                .endObject()
                .startObject()
                .field("object_array_two", "value_two")
                .endObject()
                .endArray()
                .field("type", "custom_exception")
                .field("metadata_long", 1L)
                .array("metadata_array_of_longs", new long[] { 2L, 3L, 5L })
                .field("metadata_other", "some metadata")
                .startObject("header")
                .field("header_string", "some header")
                .array("header_array_of_strings", new String[] { "foo", "bar", "baz" })
                .endObject()
                .startObject("metadata_object")
                .field("object_field", "value")
                .endObject()
                .endObject();
            try (XContentBuilder shuffledBuilder = shuffleXContent(builder)) {
                originalBytes = BytesReference.bytes(shuffledBuilder);
            }
        }

        ElasticsearchException parsedException;
        try (XContentParser parser = createParser(xContent, originalBytes)) {
            assertEquals(XContentParser.Token.START_OBJECT, parser.nextToken());
            parsedException = ElasticsearchException.fromXContent(parser);
            assertEquals(XContentParser.Token.END_OBJECT, parser.currentToken());
            assertNull(parser.nextToken());
        }

        assertNotNull(parsedException);
        assertEquals("Elasticsearch exception [type=custom_exception, reason=Custom reason]", parsedException.getMessage());
        assertEquals(2, parsedException.getBodyHeaderKeys().size());
        assertThat(parsedException.getBodyHeader("header_string"), hasItem("some header"));
        assertThat(parsedException.getBodyHeader("header_array_of_strings"), hasItems("foo", "bar", "baz"));
        assertEquals(1, parsedException.getMetadataKeys().size());
        assertThat(parsedException.getMetadata("es.metadata_other"), hasItem("some metadata"));
    }

    public void testThrowableToAndFromXContent() throws IOException {
        final XContent xContent = randomFrom(XContentType.values()).xContent();

        final Tuple<Throwable, ElasticsearchException> exceptions = randomExceptions();
        final Throwable throwable = exceptions.v1();
        final ElasticsearchException expected = exceptions.v2();
        int suppressedCount = randomBoolean() ? 0 : between(1, 5);
        for (int i = 0; i < suppressedCount; i++) {
            final Tuple<Throwable, ElasticsearchException> suppressed = randomExceptions();
            throwable.addSuppressed(suppressed.v1());
            expected.addSuppressed(suppressed.v2());
        }

        BytesReference throwableBytes = toShuffledXContent((builder, params) -> {
            ElasticsearchException.generateThrowableXContent(builder, params, throwable);
            return builder;
        }, xContent.type(), ToXContent.EMPTY_PARAMS, randomBoolean());

        ElasticsearchException parsedException;
        try (XContentParser parser = createParser(xContent, throwableBytes)) {
            assertEquals(XContentParser.Token.START_OBJECT, parser.nextToken());
            parsedException = ElasticsearchException.fromXContent(parser);
            assertEquals(XContentParser.Token.END_OBJECT, parser.currentToken());
            assertNull(parser.nextToken());
        }
        assertDeepEquals(expected, parsedException);

        if (suppressedCount > 0) {
            XContentBuilder builder = XContentBuilder.builder(xContent);
            builder.startObject();
            ElasticsearchException.generateThrowableXContent(builder, ToXContent.EMPTY_PARAMS, throwable);
            builder.endObject();
            throwableBytes = BytesReference.bytes(builder);
            try (XContentParser parser = createParser(xContent, throwableBytes)) {
                assertEquals(XContentParser.Token.START_OBJECT, parser.nextToken());
                List<String> keys = new ArrayList<>(parser.mapOrdered().keySet());
                assertEquals("last index should be [suppressed]", "suppressed", keys.get(keys.size() - 1));
            }
        }
    }

    public void testUnknownFailureToAndFromXContent() throws IOException {
        final XContent xContent = randomFrom(XContentType.values()).xContent();

        // Prints a null failure using generateFailureXContent()
        BytesReference failureBytes = toShuffledXContent(
            (builder, params) -> ElasticsearchException.generateFailureXContent(builder, params, null, randomBoolean()),
            xContent.type(),
            ToXContent.EMPTY_PARAMS,
            randomBoolean()
        );

        ElasticsearchException parsedFailure;
        try (XContentParser parser = createParser(xContent, failureBytes)) {
            assertEquals(XContentParser.Token.START_OBJECT, parser.nextToken());
            assertEquals(XContentParser.Token.FIELD_NAME, parser.nextToken());
            parsedFailure = ElasticsearchException.failureFromXContent(parser);
            assertEquals(XContentParser.Token.END_OBJECT, parser.nextToken());
            assertNull(parser.nextToken());
        }

        // Failure was null, expecting a "unknown" reason
        assertEquals("Elasticsearch exception [type=unknown, reason=unknown]", parsedFailure.getMessage());
        assertEquals(0, parsedFailure.getBodyHeaders().size());
        assertEquals(0, parsedFailure.getMetadata().size());
    }

    public void testUnknownFailureToAndFromXContentV8() throws IOException {
        final XContent xContent = randomFrom(XContentType.values()).xContent();

        // Prints a null failure using generateFailureXContent()
        BytesReference failureBytes = toShuffledXContent(
            (builder, params) -> ElasticsearchException.generateFailureXContent(builder, params, null, randomBoolean()),
            xContent.type(),
            RestApiVersion.V_8,
            ToXContent.EMPTY_PARAMS,
            randomBoolean()
        );

        ElasticsearchException parsedFailure;
        try (XContentParser parser = createParser(xContent, failureBytes)) {
            assertEquals(XContentParser.Token.START_OBJECT, parser.nextToken());
            assertEquals(XContentParser.Token.FIELD_NAME, parser.nextToken());
            parsedFailure = ElasticsearchException.failureFromXContent(parser);
            assertEquals(XContentParser.Token.END_OBJECT, parser.nextToken());
            assertNull(parser.nextToken());
        }

        // Failure was null, expecting a "unknown" reason
        assertEquals("Elasticsearch exception [type=exception, reason=unknown]", parsedFailure.getMessage());
        assertEquals(0, parsedFailure.getBodyHeaders().size());
        assertEquals(0, parsedFailure.getMetadata().size());
    }

    public void testFailureToAndFromXContentWithNoDetails() throws IOException {
        final XContent xContent = randomFrom(XContentType.values()).xContent();

        final Exception failure = (Exception) randomExceptions().v1();
        BytesReference failureBytes = toShuffledXContent(
            (builder, params) -> ElasticsearchException.generateFailureXContent(builder, params, failure, false),
            xContent.type(),
            ToXContent.EMPTY_PARAMS,
            randomBoolean()
        );

        try (XContentParser parser = createParser(xContent, failureBytes)) {
            failureBytes = BytesReference.bytes(shuffleXContent(parser, randomBoolean()));
        }

        ElasticsearchException parsedFailure;
        try (XContentParser parser = createParser(xContent, failureBytes)) {
            assertEquals(XContentParser.Token.START_OBJECT, parser.nextToken());
            assertEquals(XContentParser.Token.FIELD_NAME, parser.nextToken());
            parsedFailure = ElasticsearchException.failureFromXContent(parser);
            assertEquals(XContentParser.Token.END_OBJECT, parser.nextToken());
            assertNull(parser.nextToken());
        }
        assertNotNull(parsedFailure);

        String type = ElasticsearchException.getExceptionName(failure);
        String reason = failure.getMessage();
        assertEquals(ElasticsearchException.buildMessage(type, reason, null), parsedFailure.getMessage());
        assertEquals(0, parsedFailure.getBodyHeaders().size());
        assertEquals(0, parsedFailure.getMetadata().size());
        assertNull(parsedFailure.getCause());
    }

    public void testFailureToAndFromXContentWithNoDetailsV8() throws IOException {
        final XContent xContent = randomFrom(XContentType.values()).xContent();

        final Exception failure = (Exception) randomExceptions().v1();
        BytesReference failureBytes = toShuffledXContent(
            (builder, params) -> ElasticsearchException.generateFailureXContent(builder, params, failure, false),
            xContent.type(),
            RestApiVersion.V_8,
            ToXContent.EMPTY_PARAMS,
            randomBoolean()
        );

        try (XContentParser parser = createParser(xContent, failureBytes)) {
            failureBytes = BytesReference.bytes(shuffleXContent(parser, randomBoolean()));
        }

        ElasticsearchException parsedFailure;
        try (XContentParser parser = createParser(xContent, failureBytes)) {
            assertEquals(XContentParser.Token.START_OBJECT, parser.nextToken());
            assertEquals(XContentParser.Token.FIELD_NAME, parser.nextToken());
            parsedFailure = ElasticsearchException.failureFromXContent(parser);
            assertEquals(XContentParser.Token.END_OBJECT, parser.nextToken());
            assertNull(parser.nextToken());
        }
        assertNotNull(parsedFailure);

        String reason;
        if (failure instanceof ElasticsearchException) {
            reason = failure.getClass().getSimpleName() + "[" + failure.getMessage() + "]";
        } else {
            reason = "No ElasticsearchException found";
        }
        assertEquals(ElasticsearchException.buildMessage("exception", reason, null), parsedFailure.getMessage());
        assertEquals(0, parsedFailure.getBodyHeaders().size());
        assertEquals(0, parsedFailure.getMetadata().size());
        assertNull(parsedFailure.getCause());
    }

    public void testFailureToAndFromXContentWithDetails() throws IOException {
        final XContent xContent = randomFrom(XContentType.values()).xContent();

        Exception failure;
        Throwable failureCause;
        ElasticsearchException expected;
        ElasticsearchException expectedCause;
        ElasticsearchException suppressed;

        switch (randomIntBetween(0, 6)) {
            case 0 -> { // Simple elasticsearch exception without cause
                failure = new NoNodeAvailableException("A");
                expected = new ElasticsearchException("Elasticsearch exception [type=no_node_available_exception, reason=A]");
                expected.addSuppressed(new ElasticsearchException("Elasticsearch exception [type=no_node_available_exception, reason=A]"));
            }
            case 1 -> { // Simple elasticsearch exception with headers (other metadata of type number are not parsed)
                failure = new ParsingException(3, 2, "B", null);
                ((ElasticsearchException) failure).addBodyHeader("header_name", "0", "1");
                expected = new ElasticsearchException("Elasticsearch exception [type=parsing_exception, reason=B]");
                expected.addBodyHeader("header_name", "0", "1");
                suppressed = new ElasticsearchException("Elasticsearch exception [type=parsing_exception, reason=B]");
                suppressed.addBodyHeader("header_name", "0", "1");
                expected.addSuppressed(suppressed);
            }
            case 2 -> { // Elasticsearch exception with a cause, headers and parsable metadata
                failureCause = new NullPointerException("var is null");
                failure = new ScriptException("C", failureCause, singletonList("stack"), "test", "painless");
                ((ElasticsearchException) failure).addBodyHeader("script_name", "my_script");
                expectedCause = new ElasticsearchException("Elasticsearch exception [type=null_pointer_exception, reason=var is null]");
                expected = new ElasticsearchException("Elasticsearch exception [type=script_exception, reason=C]", expectedCause);
                expected.addBodyHeader("script_name", "my_script");
                expected.addMetadata("es.lang", "painless");
                expected.addMetadata("es.script", "test");
                expected.addMetadata("es.script_stack", "stack");
                suppressed = new ElasticsearchException("Elasticsearch exception [type=script_exception, reason=C]");
                suppressed.addBodyHeader("script_name", "my_script");
                suppressed.addMetadata("es.lang", "painless");
                suppressed.addMetadata("es.script", "test");
                suppressed.addMetadata("es.script_stack", "stack");
                expected.addSuppressed(suppressed);
            }
            case 3 -> { // JDK exception without cause
                failure = new IllegalStateException("D");
                expected = new ElasticsearchException("Elasticsearch exception [type=illegal_state_exception, reason=D]");
                suppressed = new ElasticsearchException("Elasticsearch exception [type=illegal_state_exception, reason=D]");
                expected.addSuppressed(suppressed);
            }
            case 4 -> { // JDK exception with cause
                failureCause = new RoutingMissingException("idx", "id");
                failure = new RuntimeException("E", failureCause);
                expectedCause = new ElasticsearchException(
                    "Elasticsearch exception [type=routing_missing_exception, " + "reason=routing is required for [idx]/[id]]"
                );
                expectedCause.addMetadata("es.index", "idx");
                expectedCause.addMetadata("es.index_uuid", "_na_");
                expected = new ElasticsearchException("Elasticsearch exception [type=runtime_exception, reason=E]", expectedCause);
                suppressed = new ElasticsearchException("Elasticsearch exception [type=runtime_exception, reason=E]");
                expected.addSuppressed(suppressed);
            }
            case 5 -> { // Wrapped exception with cause
                failureCause = new FileAlreadyExistsException("File exists");
                failure = new BroadcastShardOperationFailedException(new ShardId("_index", "_uuid", 5), "F", failureCause);
                expected = new ElasticsearchException("Elasticsearch exception [type=file_already_exists_exception, reason=File exists]");
                suppressed = new ElasticsearchException("Elasticsearch exception [type=file_already_exists_exception, reason=File exists]");
                expected.addSuppressed(suppressed);
            }
            case 6 -> { // SearchPhaseExecutionException with cause and multiple failures
                DiscoveryNode node = DiscoveryNodeUtils.create("node_g");
                failureCause = new NodeClosedException(node);
                failureCause = new NoShardAvailableActionException(new ShardId("_index_g", "_uuid_g", 6), "node_g", failureCause);
                ShardSearchContextId shardSearchContextId = new ShardSearchContextId(UUIDs.randomBase64UUID(), 0, null);
                List<ShardSearchFailure> shardFailures = List.of(
                    new ShardSearchFailure(
                        new ParsingException(0, 0, "Parsing g", null),
                        new SearchShardTarget("node_g", new ShardId(new Index("_index_g", "_uuid_g"), 61), null)
                    ),
                    new ShardSearchFailure(
                        new RepositoryException("repository_g", "Repo"),
                        new SearchShardTarget("node_g", new ShardId(new Index("_index_g", "_uuid_g"), 62), null)
                    ),
                    new ShardSearchFailure(new SearchContextMissingException(shardSearchContextId), null)
                );
                failure = new SearchPhaseExecutionException("phase_g", "G", failureCause, shardFailures);
                expectedCause = new ElasticsearchException(
                    "Elasticsearch exception [type=node_closed_exception, " + "reason=node closed " + node + "]"
                );
                expectedCause = new ElasticsearchException(
                    "Elasticsearch exception [type=no_shard_available_action_exception, " + "reason=node_g]",
                    expectedCause
                );
                expectedCause.addMetadata("es.index", "_index_g");
                expectedCause.addMetadata("es.index_uuid", "_uuid_g");
                expectedCause.addMetadata("es.shard", "6");
                expected = new ElasticsearchException(
                    "Elasticsearch exception [type=search_phase_execution_exception, " + "reason=G]",
                    expectedCause
                );
                expected.addMetadata("es.phase", "phase_g");
                expected.addSuppressed(new ElasticsearchException("Elasticsearch exception [type=parsing_exception, reason=Parsing g]"));
                expected.addSuppressed(
                    new ElasticsearchException("Elasticsearch exception [type=repository_exception, " + "reason=[repository_g] Repo]")
                );
                expected.addSuppressed(
                    new ElasticsearchException(
                        "Elasticsearch exception [type=search_context_missing_exception, "
                            + "reason=No search context found for id ["
                            + shardSearchContextId
                            + "]]"
                    )
                );
            }
            default -> throw new UnsupportedOperationException("Failed to generate randomized failure");
        }

        Exception finalFailure = failure;
        BytesReference failureBytes = toShuffledXContent(
            (builder, params) -> ElasticsearchException.generateFailureXContent(builder, params, finalFailure, true),
            xContent.type(),
            ToXContent.EMPTY_PARAMS,
            randomBoolean()
        );

        try (XContentParser parser = createParser(xContent, failureBytes)) {
            failureBytes = BytesReference.bytes(shuffleXContent(parser, randomBoolean()));
        }

        ElasticsearchException parsedFailure;
        try (XContentParser parser = createParser(xContent, failureBytes)) {
            assertEquals(XContentParser.Token.START_OBJECT, parser.nextToken());
            assertEquals(XContentParser.Token.FIELD_NAME, parser.nextToken());
            parsedFailure = ElasticsearchException.failureFromXContent(parser);
            assertEquals(XContentParser.Token.END_OBJECT, parser.nextToken());
            assertNull(parser.nextToken());
        }

        assertDeepEquals(expected, parsedFailure);
    }

    /**
     * Builds a {@link ToXContent} using a JSON XContentBuilder and compares the result to the given json in string format.
     *
     * By default, the stack trace of the exception is not rendered. The parameter `errorTrace` forces the stack trace to
     * be rendered like the REST API does when the "error_trace" parameter is set to true.
     */
    private static void assertToXContentAsJson(ToXContent e, String expectedJson) throws IOException {
        BytesReference actual = XContentHelper.toXContent(e, XContentType.JSON, randomBoolean());
        assertToXContentEquivalent(new BytesArray(expectedJson), actual, XContentType.JSON);
    }

    private static void assertThrowableAsJson(Throwable e, String expectedJson) throws IOException {
        assertToXContentAsJson((builder, params) -> {
            ElasticsearchException.generateThrowableXContent(builder, params, e);
            return builder;
        }, expectedJson);
    }

    private static void assertFailureAsJson(Exception e, String expectedJson, boolean detailed) throws IOException {
        assertToXContentAsJson(
            (builder, params) -> ElasticsearchException.generateFailureXContent(builder, params, e, detailed),
            expectedJson
        );
    }

    public static void assertDeepEquals(ElasticsearchException expected, ElasticsearchException actual) {
        do {
            if (expected == null) {
                assertNull(actual);
            } else {
                assertNotNull(actual);
            }

            assertEquals(expected.getMessage(), actual.getMessage());
            assertEquals(expected.getBodyHeaders(), actual.getBodyHeaders());
            assertEquals(expected.getMetadata(), actual.getMetadata());
            assertEquals(expected.getResourceType(), actual.getResourceType());
            assertEquals(expected.getResourceId(), actual.getResourceId());

            Throwable[] expectedSuppressed = expected.getSuppressed();
            Throwable[] actualSuppressed = actual.getSuppressed();

            if (expectedSuppressed == null) {
                assertNull(actualSuppressed);
            } else {
                assertNotNull(actualSuppressed);
                assertEquals(expectedSuppressed.length, actualSuppressed.length);
                for (int i = 0; i < expectedSuppressed.length; i++) {
                    assertDeepEquals((ElasticsearchException) expectedSuppressed[i], (ElasticsearchException) actualSuppressed[i]);
                }
            }

            expected = (ElasticsearchException) expected.getCause();
            actual = (ElasticsearchException) actual.getCause();
            if (expected == null) {
                assertNull(actual);
            }
        } while (expected != null);
    }

    public static Tuple<Throwable, ElasticsearchException> randomExceptions() {
        Throwable actual;
        ElasticsearchException expected;

        int type = randomIntBetween(0, 4);
        switch (type) {
            case 0 -> {
                actual = new ClusterBlockException(singleton(NoMasterBlockService.NO_MASTER_BLOCK_WRITES));
                expected = new ElasticsearchException(
                    "Elasticsearch exception [type=cluster_block_exception, " + "reason=blocked by: [SERVICE_UNAVAILABLE/2/no master];]"
                );
            }
            case 1 -> { // Simple elasticsearch exception with headers (other metadata of type number are not parsed)
                actual = new ParsingException(3, 2, "Unknown identifier", null);
                expected = new ElasticsearchException("Elasticsearch exception [type=parsing_exception, reason=Unknown identifier]");
            }
            case 2 -> {
                actual = new IllegalArgumentException("Closed resource", new RuntimeException("Resource"));
                expected = new ElasticsearchException(
                    "Elasticsearch exception [type=illegal_argument_exception, reason=Closed resource]",
                    new ElasticsearchException("Elasticsearch exception [type=runtime_exception, reason=Resource]")
                );
            }
            case 3 -> {
                actual = new SearchPhaseExecutionException(
                    "search",
                    "all shards failed",
                    List.of(
                        new ShardSearchFailure(
                            new ParsingException(1, 2, "foobar", null),
                            new SearchShardTarget("node_1", new ShardId("foo", "_na_", 1), null)
                        )
                    )
                );
                expected = new ElasticsearchException(
                    "Elasticsearch exception [type=search_phase_execution_exception, " + "reason=all shards failed]"
                );
                expected.addMetadata("es.phase", "search");
            }
            case 4 -> {
                actual = new ElasticsearchException(
                    "Parsing failed",
                    new ParsingException(9, 42, "Wrong state", new NullPointerException("Unexpected null value"))
                );
                ElasticsearchException expectedCause = new ElasticsearchException(
                    "Elasticsearch exception [type=parsing_exception, " + "reason=Wrong state]",
                    new ElasticsearchException("Elasticsearch exception [type=null_pointer_exception, " + "reason=Unexpected null value]")
                );
                expected = new ElasticsearchException("Elasticsearch exception [type=exception, reason=Parsing failed]", expectedCause);
            }
            default -> throw new UnsupportedOperationException("No randomized exceptions generated for type [" + type + "]");
        }

        if (actual instanceof ElasticsearchException actualException) {
            if (randomBoolean()) {
                int nbHeaders = randomIntBetween(1, 5);
                Map<String, List<String>> randomHeaders = Maps.newMapWithExpectedSize(nbHeaders);

                for (int i = 0; i < nbHeaders; i++) {
                    List<String> values = new ArrayList<>();

                    int nbValues = randomIntBetween(1, 3);
                    for (int j = 0; j < nbValues; j++) {
                        values.add(frequently() ? randomAlphaOfLength(5) : "");
                    }
                    randomHeaders.put("header_" + i, values);
                }

                for (Map.Entry<String, List<String>> entry : randomHeaders.entrySet()) {
                    actualException.addBodyHeader(entry.getKey(), entry.getValue());
                    expected.addBodyHeader(entry.getKey(), entry.getValue());
                }

                if (rarely()) {
                    // Empty or null headers are not printed out by the toXContent method
                    actualException.addBodyHeader("ignored", randomBoolean() ? emptyList() : null);
                }
            }

            if (randomBoolean()) {
                int nbMetadata = randomIntBetween(1, 5);
                Map<String, List<String>> randomMetadata = Maps.newMapWithExpectedSize(nbMetadata);

                for (int i = 0; i < nbMetadata; i++) {
                    List<String> values = new ArrayList<>();

                    int nbValues = randomIntBetween(1, 3);
                    for (int j = 0; j < nbValues; j++) {
                        values.add(frequently() ? randomAlphaOfLength(5) : "");
                    }
                    randomMetadata.put("es.metadata_" + i, values);
                }

                for (Map.Entry<String, List<String>> entry : randomMetadata.entrySet()) {
                    actualException.addMetadata(entry.getKey(), entry.getValue());
                    expected.addMetadata(entry.getKey(), entry.getValue());
                }

                if (rarely()) {
                    // Empty or null metadata are not printed out by the toXContent method
                    actualException.addMetadata("es.ignored", randomBoolean() ? emptyList() : null);
                }
            }

            if (randomBoolean()) {
                int nbResources = randomIntBetween(1, 5);
                for (int i = 0; i < nbResources; i++) {
                    String resourceType = "type_" + i;
                    String[] resourceIds = new String[randomIntBetween(1, 3)];
                    for (int j = 0; j < resourceIds.length; j++) {
                        resourceIds[j] = frequently() ? randomAlphaOfLength(5) : "";
                    }
                    actualException.setResources(resourceType, resourceIds);
                    expected.setResources(resourceType, resourceIds);
                }
            }
        }
        return new Tuple<>(actual, expected);
    }

    public void testExceptionCauseSerialisationLoop() throws IOException {
        IOException ex1 = new IOException("ex1");
        IllegalArgumentException ex2 = new IllegalArgumentException("ex2", ex1);
        ex1.addSuppressed(ex2);

        testExceptionLoop(ex1);
    }

    public void testElasticsearchExceptionCauseSerialisationLoop() throws IOException {
        ElasticsearchException ex1 = new ElasticsearchException("ex1");
        ElasticsearchException ex2 = new ElasticsearchException("ex2", ex1);
        ex1.addSuppressed(ex2);

        testExceptionLoop(ex1);
    }

    public void testExceptionSuppressedSerialisationLoop() throws IOException {
        IOException ex1 = new IOException("ex1");
        IllegalArgumentException ex2 = new IllegalArgumentException("ex2");
        ex1.addSuppressed(ex2);
        ex2.addSuppressed(ex1);

        testExceptionLoop(ex1);
    }

    public void testElasticsearchExceptionSuppressedSSerialisationLoop() throws IOException {
        ElasticsearchException ex1 = new ElasticsearchException("ex1");
        ElasticsearchException ex2 = new ElasticsearchException("ex2");
        ex1.addSuppressed(ex2);
        ex2.addSuppressed(ex1);

        testExceptionLoop(ex1);
    }

    private void testExceptionLoop(Exception rootException) throws IOException {
        BytesStreamOutput out = new BytesStreamOutput();
        AssertionError error = expectThrows(
            AssertionError.class,
            () -> ElasticsearchException.writeException(rootException, out, () -> fail("nested limit reached"))
        );
        assertThat(error.getMessage(), equalTo("nested limit reached"));

        BytesStreamOutput readOut = new BytesStreamOutput();
        ElasticsearchException.writeException(rootException, readOut);
        Exception ser = readOut.bytes().streamInput().readException();
        assertThat(ser, instanceOf(rootException.getClass()));
        assertThat(ser.getMessage(), equalTo(rootException.getMessage()));
        assertArrayEquals(ser.getStackTrace(), rootException.getStackTrace());
    }

    public void testWriteExceptionWithAdditionalSuppressed() throws IOException {
        IllegalStateException cause = new IllegalStateException("cause");
        Exception exception = randomBoolean()
            ? new ElasticsearchException("exception", cause)
            : new IllegalArgumentException("exception", cause);
        exception.addSuppressed(new ElasticsearchException("own suppressed"));
        IOException additional = new IOException("additional suppressed");

        BytesStreamOutput out = new BytesStreamOutput();
        ElasticsearchException.writeException(exception, out, new Throwable[] { additional });
        Exception read = out.bytes().streamInput().readException();

        assertThat(read, instanceOf(exception.getClass()));
        Throwable[] readSuppressed = read.getSuppressed();
        assertEquals(2, readSuppressed.length);
        assertThat(readSuppressed[0].getMessage(), equalTo("own suppressed"));
        assertThat(readSuppressed[1], instanceOf(IOException.class));
        assertThat(readSuppressed[1].getMessage(), equalTo("additional suppressed"));
        assertEquals(0, read.getCause().getSuppressed().length);
        assertEquals(1, exception.getSuppressed().length);

        BytesStreamOutput withoutAdditional = new BytesStreamOutput();
        ElasticsearchException.writeException(exception, withoutAdditional, ElasticsearchException.NO_ADDITIONAL_SUPPRESSED);
        BytesStreamOutput plain = new BytesStreamOutput();
        ElasticsearchException.writeException(exception, plain);
        assertEquals(plain.bytes(), withoutAdditional.bytes());
    }

    static class TimeoutSubclass extends ElasticsearchException {
        TimeoutSubclass(String message) {
            super(message);
        }

        @Override
        public boolean isTimeout() {
            return true;
        }

        @Override
        public RestStatus status() {
            return RestStatus.BAD_REQUEST;
        }
    }

    public void testTimeoutHeader() throws IOException {
        var e = new TimeoutSubclass("some timeout");
        assertThat(e.getBodyHeaderKeys(), hasItem(ElasticsearchException.TIMED_OUT_HEADER));

        XContentBuilder builder = XContentFactory.jsonBuilder();
        builder.startObject();
        e.toXContent(builder, ToXContent.EMPTY_PARAMS);
        builder.endObject();
        String expected = """
            {
              "type": "timeout_subclass",
              "reason": "some timeout",
              "timed_out": true,
              "header": {
                "X-Timed-Out": "?1"
              }
            }""";
        assertEquals(XContentHelper.stripWhitespace(expected), Strings.toString(builder));
    }

    static class Exception5xx extends ElasticsearchException {
        Exception5xx(String message) {
            super(message);
        }

        @Override
        public RestStatus status() {
            return RestStatus.INTERNAL_SERVER_ERROR;
        }
    }

    static class Exception4xx extends ElasticsearchException {
        Exception4xx(String message) {
            super(message);
        }

        @Override
        public RestStatus status() {
            return RestStatus.BAD_REQUEST;
        }
    }

    public void testExceptionTypeHeader() throws IOException {
        var e = new Exception5xx("some exception");
        assertThat(e.getHttpHeaderKeys(), hasItem(ElasticsearchException.EXCEPTION_TYPE_HEADER));

        XContentBuilder builder = XContentFactory.jsonBuilder();
        builder.startObject();
        e.toXContent(builder, ToXContent.EMPTY_PARAMS);
        builder.endObject();
        String expected = """
            {
              "type": "exception5xx",
              "reason": "some exception"
            }""";
        assertEquals(XContentHelper.stripWhitespace(expected), Strings.toString(builder));
    }

    public void testHttpHeaders() throws IOException {
        var e = new ElasticsearchException("some exception");
        e.addHttpHeader("My-Header", "value");
        assertThat(e.getHttpHeaderKeys(), hasItem("My-Header"));
        assertThat(e.getHttpHeader("My-Header"), equalTo(List.of("value")));
        assertThat(e.getHttpHeaders(), hasEntry("My-Header", List.of("value")));

        // ensure http headers are not written to response body
    }

    public void testNoExceptionTypeHeaderOn4xx() throws IOException {
        var e = new Exception4xx("some exception");
        assertThat(e.getHttpHeaderKeys(), not(hasItem(ElasticsearchException.EXCEPTION_TYPE_HEADER)));

        XContentBuilder builder = XContentFactory.jsonBuilder();
        builder.startObject();
        e.toXContent(builder, ToXContent.EMPTY_PARAMS);
        builder.endObject();
        String expected = """
            {
              "type": "exception4xx",
              "reason": "some exception"
            }""";
        assertEquals(XContentHelper.stripWhitespace(expected), Strings.toString(builder));
    }

    /**
     * Writing an exception without its stack trace drops the stack traces of the exception, of its causes and of its suppressed
     * exceptions, and nothing else: it renders the same as the original, as long as stack traces are not rendered.
     */
    public void testWriteExceptionWithoutStackTrace() throws IOException {
        final Exception rootCause = randomBoolean()
            ? new IllegalArgumentException("root cause")
            : new ElasticsearchException("root cause", RestStatus.BAD_GATEWAY);
        final ElasticsearchException exception = new ElasticsearchException("message", rootCause);
        exception.addMetadata("es.custom", "value");
        exception.addSuppressed(new IllegalStateException("suppressed", new IllegalArgumentException("suppressed cause")));

        final BytesStreamOutput withStackTrace = new BytesStreamOutput();
        withStackTrace.writeException(exception);
        final BytesStreamOutput withoutStackTrace = new BytesStreamOutput();
        ElasticsearchException.writeExceptionWithoutStackTrace(exception, withoutStackTrace);
        assertThat(withoutStackTrace.size(), lessThan(withStackTrace.size() / 2));

        final ElasticsearchException read = withoutStackTrace.bytes().streamInput().readException();
        assertThat(read.getStackTrace().length, equalTo(0));
        assertThat(read.getCause().getStackTrace().length, equalTo(0));
        assertThat(read.getSuppressed().length, equalTo(1));
        assertThat(read.getSuppressed()[0].getStackTrace().length, equalTo(0));
        assertThat(read.getSuppressed()[0].getCause().getStackTrace().length, equalTo(0));
        assertThat(read.getMetadata("es.custom"), equalTo(List.of("value")));
        assertThat(read.status(), equalTo(exception.status()));
        assertThat(Strings.toString(read), equalTo(Strings.toString(exception)));

        // the original is left as it is
        assertThat(exception.getStackTrace().length, greaterThan(0));
        assertThat(rootCause.getStackTrace().length, greaterThan(0));
    }
}

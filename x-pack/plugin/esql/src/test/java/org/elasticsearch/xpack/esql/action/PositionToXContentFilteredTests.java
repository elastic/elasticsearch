/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.action;

import org.apache.lucene.util.BytesRef;
import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.test.TestBlockFactory;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xcontent.ToXContent;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.XContentType;
import org.elasticsearch.xpack.esql.core.type.DataType;

import java.io.IOException;
import java.time.ZoneId;
import java.util.Set;

import static org.hamcrest.Matchers.equalTo;

/**
 * A response that is filtered with {@code filter_path} must not render the values that the filter drops: a {@code _source},
 * {@code _unmapped_fields} or flattened value is otherwise parsed token by token on the network thread, only to be dropped.
 * <p>
 * The value in these tests cannot be rendered at all, so a value that is rendered fails the test instead of only being slow.
 */
public class PositionToXContentFilteredTests extends ESTestCase {

    /** Bytes that are not a document, in any format. Rendering a flattened or _source value from them fails in the parser. */
    private static final BytesRef NOT_A_DOCUMENT = new BytesRef(new byte[] { 0x7f, 0x7f, 0x7f, 0x7f });

    private static final ZoneId ZONE = ZoneId.of("UTC");

    /**
     * Bytes that are detected as JSON but are not a document, so that a {@code _source} value from them is parsed, and fails. Bytes of
     * no detectable format are a null instead (see {@link #testASourceOfNoDetectableFormatIsNull}).
     */
    private static final BytesRef BROKEN_JSON = new BytesRef("{{{{");

    private static PositionToXContent unrenderable(DataType type) {
        BytesRef bytes = type == DataType.SOURCE ? BROKEN_JSON : NOT_A_DOCUMENT;
        Block block = TestBlockFactory.getNonBreakingInstance().newConstantBytesRefBlockWith(bytes, 1);
        return PositionToXContent.positionToXContent(new ColumnInfoImpl("c", type, null), block, ZONE, new BytesRef());
    }

    private static String valuesOf(PositionToXContent value, Set<String> includes, Set<String> excludes) throws IOException {
        try (XContentBuilder builder = XContentBuilder.builder(XContentType.JSON, includes, excludes)) {
            builder.startObject().startArray("columns").value("c").endArray().startArray("values");
            builder.startArray();
            value.positionToXContent(builder, ToXContent.EMPTY_PARAMS, 0);
            builder.endArray();
            builder.endArray().endObject();
            builder.flush();
            return BytesReference.bytes(builder).utf8ToString();
        }
    }

    public void testAFlattenedValueThatTheFilterDropsIsNotRendered() throws IOException {
        assertThat(valuesOf(unrenderable(DataType.FLATTENED), Set.of("columns"), Set.of()), equalTo("{\"columns\":[\"c\"]}"));
        assertThat(valuesOf(unrenderable(DataType.FLATTENED), Set.of(), Set.of("values")), equalTo("{\"columns\":[\"c\"]}"));
    }

    /**
     * A {@code _source} of genuinely no detectable format is a null. If it threw, it would do so while the response is written,
     * after it has started, and the client would get neither a result nor an error.
     */
    public void testASourceOfNoDetectableFormatIsNull() throws IOException {
        Block block = TestBlockFactory.getNonBreakingInstance().newConstantBytesRefBlockWith(NOT_A_DOCUMENT, 1);
        PositionToXContent value = PositionToXContent.positionToXContent(
            new ColumnInfoImpl("c", DataType.SOURCE, null),
            block,
            ZONE,
            new BytesRef()
        );
        assertThat(valuesOf(value, Set.of(), Set.of()), equalTo("{\"columns\":[\"c\"],\"values\":[[null]]}"));
    }

    /**
     * A {@code _source} stored as YAML without its leading {@code ---} marker is still detected as YAML and rendered, via
     * {@link org.elasticsearch.common.xcontent.XContentHelper#xContentTypeOfSource}.
     */
    public void testASourceOfMarkerlessYamlIsRendered() throws IOException {
        BytesRef yamlWithoutMarker = new BytesRef("a: 1\nb:\n  - x\n");
        Block block = TestBlockFactory.getNonBreakingInstance().newConstantBytesRefBlockWith(yamlWithoutMarker, 1);
        PositionToXContent value = PositionToXContent.positionToXContent(
            new ColumnInfoImpl("c", DataType.SOURCE, null),
            block,
            ZONE,
            new BytesRef()
        );
        assertThat(valuesOf(value, Set.of(), Set.of()), equalTo("{\"columns\":[\"c\"],\"values\":[[{\"a\":1,\"b\":[\"x\"]}]]}"));
    }

    /**
     * JSON that starts with a comment is written as tokens, not copied as bytes: copied, the comment would end up in the response
     * and make the whole body invalid JSON.
     */
    public void testASourceOfJsonThatStartsWithACommentIsRenderedWithoutIt() throws IOException {
        Block block = TestBlockFactory.getNonBreakingInstance().newConstantBytesRefBlockWith(new BytesRef("/* note */ {\"a\":1}"), 1);
        PositionToXContent value = PositionToXContent.positionToXContent(
            new ColumnInfoImpl("c", DataType.SOURCE, null),
            block,
            ZONE,
            new BytesRef()
        );
        assertThat(valuesOf(value, Set.of(), Set.of()), equalTo("{\"columns\":[\"c\"],\"values\":[[{\"a\":1}]]}"));
    }

    public void testASourceValueThatTheFilterDropsIsNotRendered() throws IOException {
        assertThat(valuesOf(unrenderable(DataType.SOURCE), Set.of("columns"), Set.of()), equalTo("{\"columns\":[\"c\"]}"));
        assertThat(valuesOf(unrenderable(DataType.SOURCE), Set.of(), Set.of("values")), equalTo("{\"columns\":[\"c\"]}"));
    }

    /** The control: the same value, with no filter that drops it, is rendered, and so fails, except for SOURCE (see below). */
    public void testTheSameValueIsRenderedWhenTheFilterKeepsIt() throws IOException {
        for (DataType type : new DataType[] { DataType.FLATTENED, DataType.SOURCE }) {
            PositionToXContent value = unrenderable(type);
            if (type == DataType.SOURCE) {
                // Unfiltered, BROKEN_JSON is sniffed as JSON and copied raw via rawValue, without being parsed or validated, so it
                // renders instead of failing. Asserting its exact output here makes a later change that returns null or throws
                // instead visible.
                assertThat(valuesOf(value, Set.of(), Set.of()), equalTo("{\"columns\":[\"c\"],\"values\":[[{{{{]]}"));
            } else {
                expectThrows(Exception.class, () -> valuesOf(value, Set.of(), Set.of()));
            }
            expectThrows(Exception.class, () -> valuesOf(value, Set.of("values"), Set.of()));
            expectThrows(Exception.class, () -> valuesOf(value, Set.of("columns", "values"), Set.of()));
        }
    }
}

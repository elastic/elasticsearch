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
import org.elasticsearch.xcontent.XContentParser;
import org.elasticsearch.xcontent.XContentParserConfiguration;
import org.elasticsearch.xcontent.XContentType;
import org.elasticsearch.xpack.esql.core.type.DataType;

import java.io.IOException;
import java.time.ZoneId;
import java.util.List;
import java.util.Map;

import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;

/**
 * A {@code _source} or {@code _unmapped_fields} value is copied into the response as it is, also when the response is pretty
 * printed: parsing it again, to indent it, runs on the network thread. So under {@code pretty} the value is not indented, and what
 * is around it is.
 */
public class PositionToXContentPrettyTests extends ESTestCase {

    private static final String VALUE = "{\"a\":1,\"b\":[1,2,{\"c\":\"x\"}],\"d\":{\"e\":null}}";

    private static String values(boolean pretty) throws IOException {
        Block block = TestBlockFactory.getNonBreakingInstance().newConstantBytesRefBlockWith(new BytesRef(VALUE), 2);
        PositionToXContent source = PositionToXContent.positionToXContent(
            new ColumnInfoImpl("_unmapped_fields", DataType.SOURCE, null),
            block,
            ZoneId.of("UTC"),
            new BytesRef()
        );
        try (XContentBuilder builder = XContentBuilder.builder(XContentType.JSON.xContent())) {
            if (pretty) {
                builder.prettyPrint();
            }
            builder.startObject().startArray("columns").value("_unmapped_fields").endArray().startArray("values");
            for (int position = 0; position < 2; position++) {
                builder.startArray();
                source.positionToXContent(builder, ToXContent.EMPTY_PARAMS, position);
                builder.endArray();
            }
            builder.endArray().endObject();
            builder.flush();
            return BytesReference.bytes(builder).utf8ToString();
        }
    }

    private static Map<String, Object> parse(String json) throws IOException {
        try (XContentParser parser = XContentType.JSON.xContent().createParser(XContentParserConfiguration.EMPTY, json)) {
            return parser.map();
        }
    }

    public void testPrettyPrintedSourceIsCopiedAsItIs() throws IOException {
        String pretty = values(true);
        // the rows are laid out by the pretty printer, and the value in each one is as it was written
        assertThat(pretty, containsString("\n"));
        assertThat(pretty.split(java.util.regex.Pattern.quote(VALUE), -1).length - 1, equalTo(2));
        assertThat(pretty, containsString("\"values\" : ["));
    }

    public void testPrettyPrintedAndCompactResponsesAreTheSameDocument() throws IOException {
        Object value = parse(VALUE);
        assertThat(parse(values(true)).get("values"), equalTo(List.of(List.of(value), List.of(value))));
        assertThat(parse(values(true)), equalTo(parse(values(false))));
    }

    public void testCompactResponseIsUnchanged() throws IOException {
        assertThat(values(false), equalTo("{\"columns\":[\"_unmapped_fields\"],\"values\":[[" + VALUE + "],[" + VALUE + "]]}"));
    }
}

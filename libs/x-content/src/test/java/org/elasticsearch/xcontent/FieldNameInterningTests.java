/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.xcontent;

import org.elasticsearch.test.ESTestCase;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.util.List;

import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.sameInstance;

/**
 * Parsers do not intern the names of fields. Interning puts each distinct name in the string table of the JVM, which every thread
 * shares, so a document with many distinct names makes the threads that parse such documents wait for each other, see
 * <a href="https://github.com/elastic/elasticsearch/issues/168351">#168351</a>.
 */
public class FieldNameInterningTests extends ESTestCase {

    public void testFieldNamesAreNotInterned() throws IOException {
        for (XContentType type : List.of(XContentType.JSON, XContentType.SMILE, XContentType.CBOR, XContentType.YAML)) {
            // Made at run time, so that neither it nor an equal string is in the string table before the parser reads it.
            String name = "field-" + randomAlphaOfLength(24) + "-" + type;
            ByteArrayOutputStream bytes = new ByteArrayOutputStream();
            try (XContentBuilder builder = new XContentBuilder(type.xContent(), bytes)) {
                builder.startObject().field(name, 1).endObject();
            }
            try (XContentParser parser = type.xContent().createParser(XContentParserConfiguration.EMPTY, bytes.toByteArray())) {
                assertThat(parser.nextToken(), equalTo(XContentParser.Token.START_OBJECT));
                assertThat(parser.nextToken(), equalTo(XContentParser.Token.FIELD_NAME));
                String parsed = parser.currentName();
                assertThat(parsed, equalTo(name));
                // intern() returns the string that is in the table already if the parser put its name there, and puts name there
                // and returns it if not, so the two are the same instance only if the parser interned.
                assertThat(type.toString(), parsed, not(sameInstance(name.intern())));
            }
        }
    }
}

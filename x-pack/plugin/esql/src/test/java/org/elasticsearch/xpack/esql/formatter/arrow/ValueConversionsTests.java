/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.formatter.arrow;

import org.apache.lucene.util.BytesRef;
import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.XContentFactory;
import org.elasticsearch.xpack.versionfield.Version;

public class ValueConversionsTests extends ESTestCase {

    public void testVersionConversion() {
        String version = "1.2.3-alpha";

        BytesRef bytes = new Version("1.2.3-alpha").toBytesRef();

        BytesRef scratch = new BytesRef();
        BytesRef bytes2 = ValueConversions.versionToString(bytes, scratch);

        // Some conversion happened
        assertNotEquals(bytes.length, bytes2.length);
        assertEquals(version, bytes2.utf8ToString());
    }

    public void testSourceToJson() throws Exception {
        BytesRef bytes = new BytesRef("{\"foo\": 42}");

        BytesRef scratch = new BytesRef();
        BytesRef bytes2 = ValueConversions.sourceToJson(bytes, scratch);
        // No change, even indentation
        assertEquals("{\"foo\": 42}", bytes2.utf8ToString());
    }

    public void testCborSourceToJson() throws Exception {
        XContentBuilder builder = XContentFactory.cborBuilder();
        builder.startObject();
        builder.field("foo", 42);
        builder.endObject();
        builder.close();
        BytesRef bytesRef = BytesReference.bytes(builder).toBytesRef();

        BytesRef scratch = new BytesRef();
        BytesRef bytes2 = ValueConversions.sourceToJson(bytesRef, scratch);
        // Converted to JSON
        assertEquals("{\"foo\":42}", bytes2.utf8ToString());
    }

    public void testMarkerlessYamlSourceToJson() {
        // YAML stored without its leading "---" is still detected, via XContentHelper#xContentTypeOfSource.
        BytesRef bytes = new BytesRef("foo: 42\n");

        BytesRef scratch = new BytesRef();
        BytesRef bytes2 = ValueConversions.sourceToJson(bytes, scratch);
        assertEquals("{\"foo\":42}", bytes2.utf8ToString());
    }

    public void testSourceOfNoDetectableFormatIsNull() {
        BytesRef bytes = new BytesRef(new byte[] { 0x7f, 0x7f, 0x7f, 0x7f });

        BytesRef scratch = new BytesRef();
        assertNull(ValueConversions.sourceToJson(bytes, scratch));
    }
}

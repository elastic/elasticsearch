/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.action;

import org.apache.lucene.util.BytesRef;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.test.TestBlockFactory;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.core.type.DataType;

import java.time.ZoneOffset;
import java.util.Map;

public class ResponseValueUtilsTests extends ESTestCase {

    private static Object extractSource(BytesRef bytes) {
        Block block = TestBlockFactory.getNonBreakingInstance().newConstantBytesRefBlockWith(bytes, 1);
        return ResponseValueUtils.valueExtractorFor(DataType.SOURCE, ZoneOffset.UTC).extract(block, 0, new BytesRef());
    }

    public void testSourceOfJsonIsParsed() {
        assertEquals(Map.of("a", 1), extractSource(new BytesRef("{\"a\":1}")));
    }

    public void testSourceOfMarkedYamlIsParsed() {
        assertEquals(Map.of("a", 1), extractSource(new BytesRef("---\na: 1\n")));
    }

    public void testSourceOfMarkerlessYamlIsParsed() {
        // YAML stored without its leading "---" is still detected, via XContentHelper#xContentTypeOfSource.
        assertEquals(Map.of("a", 1), extractSource(new BytesRef("a: 1\n")));
    }

    public void testSourceOfNoDetectableFormatIsNull() {
        assertNull(extractSource(new BytesRef(new byte[] { 0x7f, 0x7f, 0x7f, 0x7f })));
    }
}

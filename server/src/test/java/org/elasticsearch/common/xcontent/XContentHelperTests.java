/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.common.xcontent;

import org.elasticsearch.common.bytes.BytesArray;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xcontent.XContentType;

public class XContentHelperTests extends ESTestCase {

    public void testXContentTypeOfSourceDetectsJsonAsUsual() {
        assertEquals(XContentType.JSON, XContentHelper.xContentTypeOfSource(new BytesArray("{\"a\":1}")));
    }

    public void testXContentTypeOfSourceDetectsMarkedYamlAsUsual() {
        assertEquals(XContentType.YAML, XContentHelper.xContentTypeOfSource(new BytesArray("---\na: 1\n")));
    }

    public void testXContentTypeOfSourceFallsBackToYamlWithoutMarker() {
        assertEquals(XContentType.YAML, XContentHelper.xContentTypeOfSource(new BytesArray("a: 1\nb:\n  - x\n")));
    }

    public void testXContentTypeOfSourceRejectsAPlainScalar() {
        // "a plain sentence" is a valid YAML scalar, not an object: must not be mistaken for a document.
        assertNull(XContentHelper.xContentTypeOfSource(new BytesArray("a plain sentence")));
    }

    public void testXContentTypeOfSourceRejectsASequence() {
        // A YAML sequence at the root is not an object either: _source is always an object.
        assertNull(XContentHelper.xContentTypeOfSource(new BytesArray("- a\n- b\n")));
    }

    public void testXContentTypeOfSourceRejectsGarbageBytes() {
        assertNull(XContentHelper.xContentTypeOfSource(new BytesArray(new byte[] { (byte) 0xff, (byte) 0xfe, 0x00, 0x01, 0x02 })));
    }

    public void testXContentTypeOfSourceRejectsEmptyBytes() {
        assertNull(XContentHelper.xContentTypeOfSource(new BytesArray(new byte[0])));
    }
}

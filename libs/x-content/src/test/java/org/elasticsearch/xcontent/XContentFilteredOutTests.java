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
import java.util.Set;

import static org.hamcrest.Matchers.is;

/**
 * {@link XContentBuilder#isFilteredOut()} tells a caller that what it writes next is dropped by the {@code filter_path} filter, so that
 * it can skip the work of producing it.
 */
public class XContentFilteredOutTests extends ESTestCase {

    private static final List<XContentType> TYPES = List.of(XContentType.JSON, XContentType.SMILE, XContentType.CBOR, XContentType.YAML);

    public void testNothingIsFilteredOutWithoutAFilter() throws IOException {
        for (XContentType type : TYPES) {
            try (XContentBuilder builder = XContentBuilder.builder(type.xContent())) {
                builder.startObject();
                assertThat(type.toString(), builder.isFilteredOut(), is(false));
                builder.startArray("values");
                assertThat(type.toString(), builder.isFilteredOut(), is(false));
                builder.startArray();
                assertThat(type.toString(), builder.isFilteredOut(), is(false));
                builder.value(1);
                builder.endArray();
                builder.endArray();
                builder.endObject();
            }
        }
    }

    public void testAPartThatTheFilterDoesNotIncludeIsFilteredOut() throws IOException {
        for (XContentType type : TYPES) {
            try (XContentBuilder builder = XContentBuilder.builder(type, Set.of("columns"), Set.of())) {
                builder.startObject();
                assertThat(type + " the root", builder.isFilteredOut(), is(false));

                builder.startArray("columns");
                assertThat(type + " included", builder.isFilteredOut(), is(false));
                builder.value("a");
                builder.endArray();
                assertThat(type + " after the included part", builder.isFilteredOut(), is(false));

                builder.startArray("values");
                assertThat(type + " not included", builder.isFilteredOut(), is(true));
                builder.startArray();
                assertThat(type + " nested in a part that is not included", builder.isFilteredOut(), is(true));
                builder.value(1);
                builder.endArray();
                builder.endArray();
                assertThat(type + " after the part that is not included", builder.isFilteredOut(), is(false));

                builder.endObject();
            }
        }
    }

    public void testAPartThatTheFilterExcludesIsFilteredOut() throws IOException {
        for (XContentType type : TYPES) {
            try (XContentBuilder builder = XContentBuilder.builder(type, Set.of(), Set.of("values"))) {
                builder.startObject();
                builder.startArray("columns");
                assertThat(type + " kept", builder.isFilteredOut(), is(false));
                builder.endArray();
                builder.startArray("values");
                assertThat(type + " excluded", builder.isFilteredOut(), is(true));
                builder.endArray();
                builder.endObject();
            }
        }
    }

    public void testAnIncludedPartIsNotFilteredOutWhenOthersAre() throws IOException {
        for (XContentType type : TYPES) {
            try (XContentBuilder builder = XContentBuilder.builder(type, Set.of("values"), Set.of())) {
                builder.startObject();
                builder.startArray("columns");
                assertThat(type.toString(), builder.isFilteredOut(), is(true));
                builder.endArray();
                builder.startArray("values");
                assertThat(type.toString(), builder.isFilteredOut(), is(false));
                builder.startArray();
                assertThat(type.toString(), builder.isFilteredOut(), is(false));
                builder.endArray();
                builder.endArray();
                builder.endObject();
            }
        }
    }

    /** Asking has no effect on what is written. */
    public void testTheDocumentIsTheSameWhetherOrNotTheCallerAsks() throws IOException {
        for (XContentType type : TYPES) {
            byte[] asked;
            byte[] notAsked;
            try (XContentBuilder builder = XContentBuilder.builder(type, Set.of("columns"), Set.of())) {
                builder.startObject().startArray("columns").value("a").endArray().startArray("values");
                if (builder.isFilteredOut() == false) {
                    builder.value(1);
                }
                builder.endArray().endObject();
                asked = bytes(builder);
            }
            try (XContentBuilder builder = XContentBuilder.builder(type, Set.of("columns"), Set.of())) {
                builder.startObject().startArray("columns").value("a").endArray().startArray("values").value(1).endArray().endObject();
                notAsked = bytes(builder);
            }
            assertArrayEquals(type.toString(), asked, notAsked);
        }
    }

    private static byte[] bytes(XContentBuilder builder) throws IOException {
        builder.flush();
        return ((ByteArrayOutputStream) builder.getOutputStream()).toByteArray();
    }
}

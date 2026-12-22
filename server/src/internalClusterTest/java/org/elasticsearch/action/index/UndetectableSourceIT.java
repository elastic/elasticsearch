/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.action.index;

import org.elasticsearch.ExceptionsHelper;
import org.elasticsearch.action.bulk.BulkItemResponse;
import org.elasticsearch.action.bulk.BulkResponse;
import org.elasticsearch.common.xcontent.XContentHelper;
import org.elasticsearch.index.mapper.DocumentParsingException;
import org.elasticsearch.rest.RestStatus;
import org.elasticsearch.test.ESIntegTestCase;
import org.elasticsearch.xcontent.XContentType;

import java.nio.charset.StandardCharsets;
import java.util.Map;

import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertAcked;
import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertHitCount;
import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertNoFailuresAndResponse;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.instanceOf;

/**
 * The content type is stored neither with {@code _source} nor in the translog, so readers detect it from the first bytes of the
 * source. These tests check that a document whose source parses as its declared type, but whose first bytes do not show any
 * type, is rejected, since it could not be read back.
 */
public class UndetectableSourceIT extends ESIntegTestCase {

    public void testRejectsYamlWithoutMarker() {
        assertAcked(prepareCreate("test"));
        ensureGreen("test");

        Exception e = expectThrows(
            Exception.class,
            () -> prepareIndex("test").setId("1").setSource("id: \"1\"\nnote: \"no leading marker\"\n", XContentType.YAML).get()
        );
        Throwable cause = ExceptionsHelper.unwrapCause(e);
        assertThat(cause, instanceOf(DocumentParsingException.class));
        assertThat(ExceptionsHelper.status(cause), equalTo(RestStatus.BAD_REQUEST));
        assertThat(cause.getMessage(), containsString("[application/yaml] cannot be detected"));

        refresh("test");
        assertHitCount(prepareSearch("test"), 0);
    }

    public void testRejectsBulkJsonStartingWithComment() throws Exception {
        assertAcked(prepareCreate("test"));
        ensureGreen("test");

        // bulk accepts JSON, which allows comments
        byte[] bulk = ("{\"index\":{\"_index\":\"test\",\"_id\":\"1\"}}\n/* comment */ {\"id\": \"1\"}\n"
            + "{\"index\":{\"_index\":\"test\",\"_id\":\"2\"}}\n{\"id\": \"2\"}\n").getBytes(StandardCharsets.UTF_8);
        BulkResponse response = client().prepareBulk().add(bulk, 0, bulk.length, XContentType.JSON).get();

        BulkItemResponse rejected = response.getItems()[0];
        assertTrue(rejected.isFailed());
        assertThat(rejected.status(), equalTo(RestStatus.BAD_REQUEST));
        assertThat(rejected.getFailureMessage(), containsString("[application/json] cannot be detected"));
        assertFalse(response.getItems()[1].isFailed());

        refresh("test");
        assertHitCount(prepareSearch("test"), 1);
    }

    public void testAcceptsYamlWithMarker() {
        assertAcked(prepareCreate("test"));
        ensureGreen("test");

        String yaml = "---\nid: \"1\"\nnote: \"leading marker\"\n";
        prepareIndex("test").setId("1").setSource(yaml, XContentType.YAML).get();
        refresh("test");

        Map<String, Object> expected = XContentHelper.convertToMap(XContentType.YAML.xContent(), yaml, true);
        assertThat(client().prepareGet("test", "1").get().getSourceAsMap(), equalTo(expected));
        assertNoFailuresAndResponse(
            prepareSearch("test"),
            response -> assertThat(response.getHits().getAt(0).getSourceAsMap(), equalTo(expected))
        );
    }

    public void testAcceptsYamlDetectedAsJson() {
        assertAcked(prepareCreate("test"));
        ensureGreen("test");

        // valid YAML and valid JSON, so it is detected as JSON and read back as JSON
        String yaml = "{\"id\": \"1\", \"note\": \"flow mapping\"}";
        prepareIndex("test").setId("1").setSource(yaml, XContentType.YAML).get();
        refresh("test");

        Map<String, Object> expected = XContentHelper.convertToMap(XContentType.YAML.xContent(), yaml, true);
        assertThat(client().prepareGet("test", "1").get().getSourceAsMap(), equalTo(expected));
        assertNoFailuresAndResponse(
            prepareSearch("test"),
            response -> assertThat(response.getHits().getAt(0).getSourceAsMap(), equalTo(expected))
        );
    }
}

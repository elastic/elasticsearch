/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.action;

import org.elasticsearch.common.util.BigArrays;
import org.elasticsearch.rest.RestRequest;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.test.rest.FakeRestRequest;
import org.elasticsearch.xcontent.XContentType;
import org.elasticsearch.xpack.esql.formatter.TextFormat;

import java.util.Map;

import static org.hamcrest.Matchers.is;

/**
 * Checks which responses are rendered off the network thread. The rule decides whether a {@code SOURCE} value has to be parsed and
 * written again, so a response that can be copied raw must not be sent to the pool, and one that cannot be copied must be.
 */
public class EsqlResponseRendererTests extends ESTestCase {

    private RestRequest request(Map<String, String> params) {
        return new FakeRestRequest.Builder(xContentRegistry()).withParams(params).build();
    }

    private static EsqlResponseRenderer renderer() {
        EsqlResponseRenderer renderer = new EsqlResponseRenderer();
        renderer.setBigArrays(BigArrays.NON_RECYCLING_INSTANCE);
        return renderer;
    }

    public void testCompactJsonIsCopiedRaw() {
        assertThat(EsqlResponseRenderer.takesSlowPath(request(Map.of()), XContentType.JSON), is(false));
        assertThat(renderer().applies(request(Map.of()), XContentType.JSON), is(false));
    }

    public void testPrettyJsonTakesTheSlowPath() {
        RestRequest request = request(Map.of("pretty", "true"));
        assertThat(EsqlResponseRenderer.takesSlowPath(request, XContentType.JSON), is(true));
        assertThat(renderer().applies(request, XContentType.JSON), is(true));
    }

    public void testPrettyFalseIsCopiedRaw() {
        assertThat(renderer().applies(request(Map.of("pretty", "false")), XContentType.JSON), is(false));
    }

    public void testAnyFilterPathTakesTheSlowPath() {
        // The rule does not look at what the filter keeps. A filter that drops the value is cheap anyway, and one that keeps it is not.
        assertThat(renderer().applies(request(Map.of("filter_path", "columns")), XContentType.JSON), is(true));
        assertThat(renderer().applies(request(Map.of("filter_path", "values")), XContentType.JSON), is(true));
    }

    public void testNonJsonXContentFormatsTakeTheSlowPath() {
        for (XContentType type : new XContentType[] { XContentType.YAML, XContentType.CBOR, XContentType.SMILE }) {
            assertThat(type.toString(), renderer().applies(request(Map.of()), type), is(true));
        }
    }

    public void testTextFormatsNeverApply() {
        // CSV, TSV and plain text do not parse a SOURCE value again, so there is nothing to move.
        for (TextFormat format : TextFormat.values()) {
            assertThat(format.toString(), renderer().applies(request(Map.of("pretty", "true")), format), is(false));
        }
    }

    public void testNothingAppliesBeforeItHasMemory() {
        // A handler that was created without the plugin's services must keep writing on the network thread.
        assertThat(new EsqlResponseRenderer().applies(request(Map.of("pretty", "true")), XContentType.JSON), is(false));
        assertThat(EsqlResponseRenderer.DISABLED.applies(request(Map.of("pretty", "true")), XContentType.JSON), is(false));
    }
}

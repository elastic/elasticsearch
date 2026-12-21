/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.script.mustache;

import org.apache.lucene.util.SetOnce;
import org.elasticsearch.common.bytes.BytesArray;
import org.elasticsearch.rest.RestRequest;
import org.elasticsearch.script.ScriptType;
import org.elasticsearch.test.rest.FakeRestRequest;
import org.elasticsearch.test.rest.RestActionTestCase;
import org.elasticsearch.xcontent.XContentParseException;
import org.elasticsearch.xcontent.XContentType;
import org.junit.Before;

import java.util.Map;

import static org.hamcrest.Matchers.arrayContaining;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;

public class RestStoredSearchTemplateActionTests extends RestActionTestCase {

    private RestStoredSearchTemplateAction action;

    @Before
    public void setUpAction() {
        action = new RestStoredSearchTemplateAction();
        controller().registerHandler(action);
    }

    public void testStoredTemplate() {
        RestRequest request = new FakeRestRequest.Builder(xContentRegistry()).withMethod(RestRequest.Method.POST)
            .withPath("/index1,index2/_search/template/my-template")
            .withContent(new BytesArray("{\"params\": {\"query_string\": \"foo\"}}"), XContentType.JSON)
            .build();

        SetOnce<SearchTemplateRequest> captured = new SetOnce<>();
        verifyingClient.setExecuteVerifier((actionType, actionRequest) -> {
            captured.set((SearchTemplateRequest) actionRequest);
            return null;
        });
        dispatchRequest(request);

        SearchTemplateRequest searchTemplateRequest = captured.get();
        assertThat(searchTemplateRequest.getScriptType(), equalTo(ScriptType.STORED));
        assertThat(searchTemplateRequest.getScript(), equalTo("my-template"));
        assertThat(searchTemplateRequest.getScriptParams(), equalTo(Map.of("query_string", "foo")));
        assertThat(searchTemplateRequest.getRequest().indices(), arrayContaining("index1", "index2"));
    }

    public void testRejectsInlineSource() {
        RestRequest request = new FakeRestRequest.Builder(xContentRegistry()).withMethod(RestRequest.Method.POST)
            .withPath("/_search/template/my-template")
            .withParams(Map.of("id", "my-template"))
            .withContent(new BytesArray("{\"source\": {\"query\": {\"match_all\": {}}}}"), XContentType.JSON)
            .build();

        XContentParseException e = expectThrows(XContentParseException.class, () -> action.prepareRequest(request, verifyingClient));
        assertThat(e.getMessage(), containsString("unknown field [source]"));
    }
}

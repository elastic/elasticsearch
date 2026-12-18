/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.inference;

import org.elasticsearch.client.Request;
import org.elasticsearch.client.RequestOptions;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.settings.SecureString;
import org.elasticsearch.common.xcontent.XContentHelper;
import org.elasticsearch.inference.TaskType;
import org.elasticsearch.test.http.MockResponse;
import org.elasticsearch.test.http.MockWebServer;
import org.elasticsearch.xcontent.json.JsonXContent;
import org.junit.After;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.BeforeClass;

import java.io.IOException;

import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.is;

/**
 * Checks which user the {@code openai} service sends for a request from an authenticated user. This needs a cluster with security enabled,
 * because the user is lost if it isn't carried across the switch to the internal inference user.
 */
public class OpenAiUserSourceIT extends InferenceBaseRestTest {

    private static final String PASSWORD = "secret-test-password";

    private static MockWebServer webServer;

    @BeforeClass
    public static void startWebServer() throws Exception {
        webServer = new MockWebServer();
        webServer.start();
    }

    @AfterClass
    public static void stopWebServer() {
        webServer.close();
    }

    @Before
    public void createUsers() throws IOException {
        createUser("alice", "\"alice@example.com\"");
        createUser("bob", "null");
    }

    @After
    public void clearMockRequests() {
        webServer.clearRequests();
    }

    public void testUsername() throws Exception {
        createEndpoint("openai-username", "username");
        assertUserSent("openai-username", "alice", "alice");
        assertUserSent("openai-username", "bob", "bob");
    }

    public void testEmail_SendsConfiguredUser_WhenUserHasNoEmail() throws Exception {
        createEndpoint("openai-email", "email");
        assertUserSent("openai-email", "alice", "alice@example.com");
        assertUserSent("openai-email", "bob", "configured-user");
    }

    public void testProfileId() throws Exception {
        createEndpoint("openai-profile-id", "profile_id");
        assertUserSent("openai-profile-id", "alice", "header-profile");
    }

    private static void createUser(String name, String email) throws IOException {
        var request = new Request("PUT", "/_security/user/" + name);
        request.setJsonEntity(Strings.format("""
            {"password": "%s", "roles": ["inference_user"], "email": %s}""", PASSWORD, email));
        assertOK(adminClient().performRequest(request));
    }

    private void createEndpoint(String inferenceId, String userSource) throws IOException {
        // creating the endpoint sends a validation request
        webServer.enqueue(new MockResponse().setResponseCode(200).setBody("data: [DONE]\n\n"));
        putModel(inferenceId, Strings.format("""
            {
              "service": "openai",
              "service_settings": {
                "api_key": "test-key",
                "model_id": "test-model",
                "url": "http://localhost:%d/v1/chat/completions"
              },
              "task_settings": { "user": "configured-user", "user_source": "%s" }
            }
            """, webServer.getPort(), userSource), TaskType.CHAT_COMPLETION);
        webServer.clearRequests();
    }

    private void assertUserSent(String inferenceId, String username, String expectedUser) throws IOException {
        webServer.enqueue(new MockResponse().setResponseCode(200).setBody("data: [DONE]\n\n"));

        var request = new Request("POST", Strings.format("/_inference/chat_completion/%s/_stream", inferenceId));
        request.setJsonEntity("""
            {"messages": [{"role": "user", "content": "hello"}]}""");
        request.setOptions(
            RequestOptions.DEFAULT.toBuilder()
                .addHeader("Authorization", basicAuthHeaderValue(username, new SecureString(PASSWORD.toCharArray())))
                .addHeader("X-Elastic-User-Id", "header-profile")
        );
        assertOK(client().performRequest(request));

        assertThat(webServer.requests(), hasSize(1));
        var body = XContentHelper.convertToMap(JsonXContent.jsonXContent, webServer.requests().getFirst().getBody(), false);
        assertThat(body.get("user"), is(expectedUser));
        webServer.clearRequests();
    }
}

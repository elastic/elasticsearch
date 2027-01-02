/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.security.authz;

import org.elasticsearch.client.Request;
import org.elasticsearch.client.RequestOptions;
import org.elasticsearch.client.ResponseException;
import org.elasticsearch.common.settings.SecureString;
import org.elasticsearch.test.rest.ObjectPath;
import org.elasticsearch.xpack.security.SecurityOnTrialLicenseRestTestCase;
import org.junit.After;

import java.io.IOException;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import static org.hamcrest.Matchers.containsString;

/**
 * Index lifecycle management runs a shrink as the user who last put or updated the policy, and it creates the shrunken index under a
 * generated name that starts with {@code shrink-}. Because a resize requires {@code indices:admin/create} on the index it creates, the
 * role of that user has to grant it on the generated name. These tests run a real shrink for policy authors with different roles.
 */
public class IlmShrinkSecurityRestIT extends SecurityOnTrialLicenseRestTestCase {

    private static final SecureString PASSWORD = new SecureString("ilm-test-password".toCharArray());
    private static final String POLICY = "ilm-shrink-policy";
    private static final String SOURCE = "ilm-src-000001";
    private static final String DATA_STREAM = "ilm-ds";

    public void testShrinkSucceedsWhenThePolicyAuthorHasManageOnTheShrunkenIndex() throws Exception {
        runShrinkAs("""
            {"cluster":["manage_ilm","monitor"],"indices":[{"names":["ilm-src-*","shrink-*"],"privileges":["manage"]}]}""");

        assertOutcome(awaitOutcome(SOURCE), "shrunken index created [true] step [complete]");
    }

    public void testDataStreamShrinkSucceedsWhenThePolicyAuthorHasManageOnTheShrunkenIndex() throws Exception {
        runDataStreamShrinkAs("""
            {"cluster":["manage_ilm","monitor"],"indices":[
              {"names":["ilm-ds*",".ds-ilm-ds-*","shrink-*"],"privileges":["manage"]}
            ]}""");

        assertOutcome(awaitOutcome(firstBackingIndex()), "source [deleted]", "shrunken index created [true]");
    }

    /**
     * A role that grants only raw action names on the shrunken index, which can complete a data stream shrink without
     * {@code indices:admin/create}, because the named privileges that grant those actions ({@code manage} and {@code all}) include it.
     * Before a resize required {@code indices:admin/create} on its target index this shrink completed, now ILM stops at the shrink step.
     */
    public void testDataStreamShrinkIsDeniedWhenThePolicyAuthorCannotCreateTheShrunkenIndex() throws Exception {
        runDataStreamShrinkAs("""
            {"cluster":["manage_ilm","monitor"],"indices":[
              {"names":["ilm-ds*",".ds-ilm-ds-*"],"privileges":["manage"]},
              {"names":["shrink-*"],"privileges":["delete_index","indices:admin/aliases","indices:admin/data_stream/modify"]}
            ]}""");

        assertOutcome(awaitOutcome(firstBackingIndex()), "failed step [shrink]", "indices:admin/create", "shrunken index created [false]");
    }

    @After
    public void resetPollInterval() throws IOException {
        final Request reset = new Request("PUT", "/_cluster/settings");
        reset.setJsonEntity("""
            {"persistent":{"indices.lifecycle.poll_interval":null}}""");
        adminClient().performRequest(reset);
    }

    /**
     * Puts a shrink policy as a user with the given role, so that ILM stores the headers of that user, and then creates an index with two
     * primary shards that the policy manages.
     */
    private void runShrinkAs(String roleDefinition) throws IOException {
        putPolicyAs(roleDefinition);

        final Request createIndex = new Request("PUT", "/" + SOURCE);
        createIndex.setJsonEntity("""
            {"settings":{"index.number_of_shards":2,"index.number_of_replicas":0,"index.lifecycle.name":"%s"}}""".formatted(POLICY));
        assertOK(adminClient().performRequest(createIndex));
    }

    /** Puts the policy as the author, then creates a data stream with it and rolls it over, so that the first backing index can shrink. */
    private void runDataStreamShrinkAs(String roleDefinition) throws IOException {
        putPolicyAs(roleDefinition);

        final Request template = new Request("PUT", "/_index_template/ilm-ds-template");
        template.setJsonEntity("""
            {"index_patterns":["ilm-ds*"],"data_stream":{},"template":{"settings":{
              "index.number_of_shards":2,"index.number_of_replicas":0,"index.lifecycle.name":"%s"}}}""".formatted(POLICY));
        assertOK(adminClient().performRequest(template));
        assertOK(adminClient().performRequest(new Request("PUT", "/_data_stream/" + DATA_STREAM)));
        assertOK(adminClient().performRequest(new Request("POST", "/" + DATA_STREAM + "/_rollover")));
    }

    private void putPolicyAs(String roleDefinition) throws IOException {
        final Request fastPolling = new Request("PUT", "/_cluster/settings");
        fastPolling.setJsonEntity("""
            {"persistent":{"indices.lifecycle.poll_interval":"1s"}}""");
        assertOK(adminClient().performRequest(fastPolling));

        upsertRole(roleDefinition, "ilm_author_role");
        createUser("ilm_author", PASSWORD, List.of("ilm_author_role"));

        final Request putPolicy = new Request("PUT", "/_ilm/policy/" + POLICY);
        putPolicy.setJsonEntity("""
            {"policy":{"phases":{"warm":{"min_age":"0ms","actions":{"shrink":{"number_of_shards":1}}}}}}""");
        putPolicy.setOptions(RequestOptions.DEFAULT.toBuilder().addHeader("Authorization", basicAuthHeaderValue("ilm_author", PASSWORD)));
        assertOK(client().performRequest(putPolicy));
    }

    private String firstBackingIndex() throws IOException {
        final ObjectPath dataStream = ObjectPath.createFromResponse(
            adminClient().performRequest(new Request("GET", "/_data_stream/" + DATA_STREAM))
        );
        return dataStream.evaluate("data_streams.0.indices.0.index_name");
    }

    private ObjectPath explain(String index) throws IOException {
        return ObjectPath.createFromResponse(adminClient().performRequest(new Request("GET", "/" + index + "/_ilm/explain")));
    }

    /** Backing index names contain dots, which separate the parts of an {@link ObjectPath} expression unless they are escaped. */
    private static String path(String index, String field) {
        return "indices." + index.replace(".", "\\.") + "." + field;
    }

    /**
     * Waits until ILM has settled for the source index: it is in an error step, or the shrunken index is in an error step or completed,
     * or the source was replaced by the shrunken index. The result describes where each index ended up, including the failure reason.
     */
    private String awaitOutcome(String source) throws Exception {
        final String[] outcome = new String[1];
        assertBusy(() -> {
            String sourceStep;
            String sourceFailed = null;
            String sourceReason = null;
            try {
                final ObjectPath explain = explain(source);
                sourceStep = explain.evaluate(path(source, "step"));
                sourceFailed = explain.evaluate(path(source, "failed_step"));
                sourceReason = explain.evaluate(path(source, "step_info.reason"));
            } catch (ResponseException e) {
                if (e.getResponse().getStatusLine().getStatusCode() != 404) {
                    throw e;
                }
                sourceStep = "deleted";
            }
            final List<String> shrunken = shrunkenIndices();
            String shrunkenStep = "none";
            if (shrunken.isEmpty() == false) {
                shrunkenStep = explain(shrunken.get(0)).evaluate(path(shrunken.get(0), "step"));
            }
            final boolean settled = "ERROR".equals(sourceStep)
                || "ERROR".equals(shrunkenStep)
                || "complete".equals(shrunkenStep)
                || ("deleted".equals(sourceStep) && shrunken.isEmpty() == false);
            final String description = "source ["
                + sourceStep
                + "] failed step ["
                + sourceFailed
                + "] reason ["
                + sourceReason
                + "], shrunken index created ["
                + (shrunken.isEmpty() == false)
                + "] step ["
                + shrunkenStep
                + "]";
            assertTrue("ILM has not settled yet: " + description, settled);
            outcome[0] = description;
        }, 120, TimeUnit.SECONDS);
        return outcome[0];
    }

    private static void assertOutcome(String actual, String... expectedParts) {
        for (String expected : expectedParts) {
            assertThat("outcome", actual, containsString(expected));
        }
    }

    /** The names of the indices that ILM created with the shrink prefix, which includes a generated part. */
    private List<String> shrunkenIndices() throws IOException {
        final Request cat = new Request("GET", "/_cat/indices/shrink-*?format=json&h=index");
        cat.addParameter("expand_wildcards", "all");
        final List<Map<String, Object>> indices = entityAsList(adminClient().performRequest(cat)).stream().map(entry -> {
            @SuppressWarnings("unchecked")
            final Map<String, Object> asMap = (Map<String, Object>) entry;
            return asMap;
        }).toList();
        return indices.stream().map(entry -> (String) entry.get("index")).toList();
    }
}

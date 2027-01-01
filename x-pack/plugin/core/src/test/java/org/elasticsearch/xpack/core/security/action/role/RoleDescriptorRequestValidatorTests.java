/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.core.security.action.role;

import org.elasticsearch.action.ActionRequestValidationException;
import org.elasticsearch.action.support.WriteRequest;
import org.elasticsearch.common.settings.SecureString;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.core.security.action.apikey.BulkUpdateApiKeyRequest;
import org.elasticsearch.xpack.core.security.action.apikey.CreateApiKeyRequest;
import org.elasticsearch.xpack.core.security.action.apikey.CreateCrossClusterApiKeyRequest;
import org.elasticsearch.xpack.core.security.action.apikey.CrossClusterApiKeyRoleDescriptorBuilder;
import org.elasticsearch.xpack.core.security.action.apikey.GrantApiKeyRequest;
import org.elasticsearch.xpack.core.security.action.apikey.UpdateApiKeyRequest;
import org.elasticsearch.xpack.core.security.action.apikey.UpdateCrossClusterApiKeyRequest;
import org.elasticsearch.xpack.core.security.authz.RoleDescriptor;
import org.elasticsearch.xpack.core.security.authz.RoleDescriptor.IndicesPrivileges;
import org.elasticsearch.xpack.core.security.authz.privilege.IndexPrivilege;
import org.elasticsearch.xpack.core.security.authz.store.ReservedRolesStore;

import java.io.IOException;
import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;

import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.containsInAnyOrder;
import static org.hamcrest.Matchers.notNullValue;
import static org.hamcrest.Matchers.nullValue;

public class RoleDescriptorRequestValidatorTests extends ESTestCase {

    /**
     * A template DLS query that reads the DLS principal variable, which is reserved for implicitly granted queries.
     */
    private static final String DLS_PRINCIPAL_TEMPLATE = """
        {"template":{"source":"{\\"term\\":{\\"principal_id\\":\\"{{_kibana_principal.id}}\\"}}"}}""";
    private static final String USER_TEMPLATE = """
        {"template":{"source":"{\\"term\\":{\\"owner\\":\\"{{_user.username}}\\"}}"}}""";

    public void testDlsPrincipalReferenceIsRejectedInIndicesAndRemoteIndices() {
        final ActionRequestValidationException indices = RoleDescriptorRequestValidator.validate(
            roleWithQueries(DLS_PRINCIPAL_TEMPLATE, USER_TEMPLATE)
        );
        assertThat(indices, notNullValue());
        assertThat(
            indices.validationErrors(),
            contains("[_kibana_principal] is not supported in a role query, found for indices [local-*]")
        );

        final ActionRequestValidationException remoteIndices = RoleDescriptorRequestValidator.validate(
            roleWithQueries(USER_TEMPLATE, DLS_PRINCIPAL_TEMPLATE)
        );
        assertThat(remoteIndices, notNullValue());
        assertThat(
            remoteIndices.validationErrors(),
            contains("[_kibana_principal] is not supported in a role query, found for remote indices [remote-*] of clusters [other]")
        );

        // other templates, stored templates and queries that are not templates are not affected
        assertThat(RoleDescriptorRequestValidator.validate(roleWithQueries(USER_TEMPLATE, USER_TEMPLATE)), nullValue());
        final String stored = "{\"template\":{\"id\":\"a-stored-template\"}}";
        assertThat(RoleDescriptorRequestValidator.validate(roleWithQueries(stored, stored)), nullValue());
        final String plain = "{\"term\":{\"field\":\"_kibana_principal\"}}";
        assertThat(RoleDescriptorRequestValidator.validate(roleWithQueries(plain, plain)), nullValue());
        assertThat(RoleDescriptorRequestValidator.validate(roleWithQueries(null, null)), nullValue());
    }

    public void testDlsPrincipalReferenceIsRejectedInEveryRequestWithRoleDescriptors() throws IOException {
        final boolean inRemoteIndices = randomBoolean();
        final RoleDescriptor role = inRemoteIndices
            ? roleWithQueries(null, DLS_PRINCIPAL_TEMPLATE)
            : roleWithQueries(DLS_PRINCIPAL_TEMPLATE, null);
        final String expected = "[_kibana_principal] is not supported in a role query, found for "
            + (inRemoteIndices ? "remote indices [remote-*] of clusters [other]" : "indices [local-*]");

        new ReservedRolesStore(); // validating a role name needs the reserved role names
        final PutRoleRequest putRole = new PutRoleRequest();
        putRole.name(role.getName());
        putRole.addIndex(role.getIndicesPrivileges());
        putRole.addRemoteIndex(role.getRemoteIndicesPrivileges());
        assertThat(putRole.validate().validationErrors(), contains(expected));

        final CreateApiKeyRequest createApiKey = new CreateApiKeyRequest("key", List.of(role), null);
        createApiKey.setRefreshPolicy(randomFrom(WriteRequest.RefreshPolicy.values()));
        assertThat(createApiKey.validate().validationErrors(), contains(expected));

        final GrantApiKeyRequest grantApiKey = new GrantApiKeyRequest();
        grantApiKey.getGrant().setType("password");
        grantApiKey.getGrant().setUsername("user");
        grantApiKey.getGrant().setPassword(new SecureString("a-password".toCharArray()));
        grantApiKey.setApiKeyRequest(createApiKey);
        assertThat(grantApiKey.validate().validationErrors(), contains(expected));

        assertThat(new UpdateApiKeyRequest("id", List.of(role), null, null).validate().validationErrors(), contains(expected));
        assertThat(
            new BulkUpdateApiKeyRequest(List.of("id1", "id2"), List.of(role), null, null).validate().validationErrors(),
            contains(expected)
        );
    }

    public void testDlsPrincipalReferenceIsRejectedInCrossClusterApiKeyRequests() throws IOException {
        final String access = "{\"search\":[{\"names\":[\"local-*\"],\"query\":" + DLS_PRINCIPAL_TEMPLATE + "}]}";
        final String expected = "[_kibana_principal] is not supported in a role query, found for indices [local-*]";

        final CreateCrossClusterApiKeyRequest create = new CreateCrossClusterApiKeyRequest(
            "key",
            CrossClusterApiKeyRoleDescriptorBuilder.parse(access),
            null,
            null,
            null
        );
        create.setRefreshPolicy(randomFrom(WriteRequest.RefreshPolicy.values()));
        assertThat(create.validate().validationErrors(), contains(expected));

        final UpdateCrossClusterApiKeyRequest update = new UpdateCrossClusterApiKeyRequest(
            "id",
            CrossClusterApiKeyRoleDescriptorBuilder.parse(access),
            null,
            null,
            null
        );
        assertThat(update.validate().validationErrors(), contains(expected));

        final String accessWithUserTemplate = "{\"search\":[{\"names\":[\"local-*\"],\"query\":" + USER_TEMPLATE + "}]}";
        final CreateCrossClusterApiKeyRequest createWithUserTemplate = new CreateCrossClusterApiKeyRequest(
            "key",
            CrossClusterApiKeyRoleDescriptorBuilder.parse(accessWithUserTemplate),
            null,
            null,
            null
        );
        createWithUserTemplate.setRefreshPolicy(randomFrom(WriteRequest.RefreshPolicy.values()));
        assertThat(createWithUserTemplate.validate(), nullValue());
    }

    private static RoleDescriptor roleWithQueries(String indicesQuery, String remoteIndicesQuery) {
        return new RoleDescriptor(
            "a-role",
            null,
            new IndicesPrivileges[] { IndicesPrivileges.builder().indices("local-*").privileges("read").query(indicesQuery).build() },
            null,
            null,
            null,
            null,
            null,
            new RoleDescriptor.RemoteIndicesPrivileges[] {
                RoleDescriptor.RemoteIndicesPrivileges.builder("other")
                    .indices("remote-*")
                    .privileges("read")
                    .query(remoteIndicesQuery)
                    .build() },
            null,
            null,
            null
        );
    }

    public void testSelectorsValidation() {
        String[] invalidIndexNames = {
            "index::failures",
            ".fs-*::failures",
            ".ds-*::data",
            "*::failures",
            "*::",
            "?::?",
            "test?-*::data",
            "test-*::*", // actual selector is not relevant and not validated
            "test::irrelevant",
            "::test",
            "test::",
            "::",
            ":: ",
            " ::",
            ":::",
            "::::",
            randomAlphaOfLengthBetween(5, 10) + "\u003a\u003afailures",
            randomAlphaOfLengthBetween(5, 10) + "\072\072failures" };
        for (String indexName : invalidIndexNames) {
            validateAndAssertSelectorNotAllowed(roleWithIndexPrivileges(indexName), indexName);
            validateAndAssertSelectorNotAllowed(roleWithRemoteIndexPrivileges(indexName), indexName);
        }

        // these are not necessarily valid index names, but they should not trigger the selector validation
        String[] validIndexNames = {
            "index:failures", // single colon is allowed
            ":failures",
            "no double colon",
            ":",
            ": :",
            "",
            " ",
            ":\n:",
            null,
            "a:",
            ":b:",
            "*",
            "c?-*",
            "d-*e",
            "f:g:h",
            "/[a-b]*test:[a-b]*:failures/", // while this regex can match test::failures, it is not rejected - doing so would be too complex
            randomIntBetween(-10, 10) + "",
            randomAlphaOfLengthBetween(1, 10),
            randomAlphanumericOfLength(10) };
        for (String indexName : validIndexNames) {
            validateAndAssertNoException(roleWithIndexPrivileges(indexName), indexName);
            validateAndAssertNoException(roleWithRemoteIndexPrivileges(indexName), indexName);
        }
    }

    public void testCommaValidation() {
        String[] invalidIndexNames = {
            "index1,index2",
            "logs-*,metrics-*",
            ",leading",
            "trailing,",
            "a,b,c",
            "my,index",
            randomAlphaOfLengthBetween(3, 6) + "," + randomAlphaOfLengthBetween(3, 6) };
        for (String indexName : invalidIndexNames) {
            validateAndAssertCommaNotAllowed(roleWithIndexPrivileges(indexName), indexName);
            validateAndAssertCommaNotAllowed(roleWithRemoteIndexPrivileges(indexName), indexName);
        }

        String[] validIndexNames = {
            "no-comma",
            "logs-*",
            "*",
            "",
            null,
            "index:with:colons",
            "/regex,with,commas/",
            "/[a-z]+,[0-9]+/",
            "/logs-(foo|bar),.*/" };
        for (String indexName : validIndexNames) {
            validateAndAssertNoException(roleWithIndexPrivileges(indexName), indexName);
            validateAndAssertNoException(roleWithRemoteIndexPrivileges(indexName), indexName);
        }
    }

    public void testRegularExpressionValidation() {
        String[] invalidRegexPatterns = { "/", "/unclosed", "/[invalid/", "/(/", "/[a-/" };
        for (String indexName : invalidRegexPatterns) {
            validateAndAssertInvalidRegex(roleWithIndexPrivileges(indexName), indexName);
            validateAndAssertInvalidRegex(roleWithRemoteIndexPrivileges(indexName), indexName);
        }

        String[] validRegexPatterns = {
            "/logs-.*/",
            "/[a-z]+/",
            "/[abc]{2,5}/",
            "/index-[0-9]{4}/",
            "/.*/",
            "/*/",
            "/logs-[0-9]{4}\\.[0-9]{2}\\.[0-9]{2}/" };
        for (String indexName : validRegexPatterns) {
            validateAndAssertNoException(roleWithIndexPrivileges(indexName), indexName);
            validateAndAssertNoException(roleWithRemoteIndexPrivileges(indexName), indexName);
        }
    }

    private static void validateAndAssertSelectorNotAllowed(RoleDescriptor roleDescriptor, String indexName) {
        var validationException = RoleDescriptorRequestValidator.validate(roleDescriptor);
        assertThat("expected validation exception for " + indexName, validationException, notNullValue());
        assertThat(
            validationException.validationErrors(),
            containsInAnyOrder("selectors [::] are not allowed in the index name expression [" + indexName + "]")
        );
    }

    private static void validateAndAssertCommaNotAllowed(RoleDescriptor roleDescriptor, String indexName) {
        var validationException = RoleDescriptorRequestValidator.validate(roleDescriptor);
        assertThat("expected validation exception for " + indexName, validationException, notNullValue());
        assertThat(
            validationException.validationErrors(),
            containsInAnyOrder("commas [,] are not allowed in the index name expression [" + indexName + "]")
        );
    }

    private static void validateAndAssertInvalidRegex(RoleDescriptor roleDescriptor, String indexName) {
        var validationException = RoleDescriptorRequestValidator.validate(roleDescriptor);
        assertThat("expected validation exception for " + indexName, validationException, notNullValue());
        assertThat(validationException.validationErrors(), containsInAnyOrder("invalid regular expression pattern [" + indexName + "]"));
    }

    private static void validateAndAssertNoException(RoleDescriptor roleDescriptor, String indexName) {
        var validationException = RoleDescriptorRequestValidator.validate(roleDescriptor);
        assertThat("expected no validation exception for " + indexName, validationException, nullValue());
    }

    private static RoleDescriptor roleWithIndexPrivileges(String... indices) {
        return new RoleDescriptor(
            "test-role",
            null,
            new IndicesPrivileges[] {
                IndicesPrivileges.builder()
                    .allowRestrictedIndices(randomBoolean())
                    .indices(indices)
                    .privileges(randomSubsetOf(randomIntBetween(1, IndexPrivilege.names().size()), IndexPrivilege.names()))
                    .build() },
            null,
            null,
            null,
            null,
            null,
            null,
            null,
            null,
            null
        );
    }

    private static RoleDescriptor roleWithRemoteIndexPrivileges(String... indices) {
        Set<String> privileges = IndexPrivilege.names()
            .stream()
            .filter(p -> false == (p.equals("read_failure_store") || p.equals("manage_failure_store")))
            .collect(Collectors.toSet());
        return new RoleDescriptor(
            "remote-test-role",
            null,
            null,
            null,
            null,
            null,
            null,
            null,
            new RoleDescriptor.RemoteIndicesPrivileges[] {
                new RoleDescriptor.RemoteIndicesPrivileges(
                    IndicesPrivileges.builder()
                        .allowRestrictedIndices(randomBoolean())
                        .indices(indices)
                        .privileges(randomSubsetOf(randomIntBetween(1, privileges.size()), privileges))
                        .build(),
                    "my-remote-cluster"
                ) },
            null,
            null,
            null
        );
    }
}

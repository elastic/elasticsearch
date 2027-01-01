/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */
package org.elasticsearch.xpack.core.security.authz.support;

import org.apache.lucene.search.join.ScoreMode;
import org.elasticsearch.ElasticsearchParseException;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.bytes.BytesArray;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.index.query.BoolQueryBuilder;
import org.elasticsearch.index.query.BoostingQueryBuilder;
import org.elasticsearch.index.query.ConstantScoreQueryBuilder;
import org.elasticsearch.index.query.GeoShapeQueryBuilder;
import org.elasticsearch.index.query.MatchAllQueryBuilder;
import org.elasticsearch.index.query.QueryBuilder;
import org.elasticsearch.index.query.TermsQueryBuilder;
import org.elasticsearch.index.query.bitmapterms.BitmapPlugin;
import org.elasticsearch.index.query.bitmapterms.BitmapTermsQueryBuilder;
import org.elasticsearch.index.query.functionscore.FunctionScoreQueryBuilder;
import org.elasticsearch.indices.TermsLookup;
import org.elasticsearch.join.ParentJoinPlugin;
import org.elasticsearch.join.query.HasChildQueryBuilder;
import org.elasticsearch.join.query.HasParentQueryBuilder;
import org.elasticsearch.search.SearchModule;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xcontent.NamedXContentRegistry;
import org.elasticsearch.xpack.core.security.authz.RoleDescriptor;

import java.io.IOException;
import java.util.List;

import static org.elasticsearch.xcontent.XContentFactory.jsonBuilder;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.not;

public class DLSRoleQueryValidatorTests extends ESTestCase {

    private static final NamedXContentRegistry XCONTENT_REGISTRY = new NamedXContentRegistry(
        new SearchModule(Settings.EMPTY, List.of(new ParentJoinPlugin(), new BitmapPlugin())).getNamedXContents()
    );

    public void testVerifyRoleQuery() throws Exception {
        QueryBuilder queryBuilder1 = new TermsQueryBuilder("field", "val1", "val2");
        DLSRoleQueryValidator.evaluateAndVerifyRoleQuery(Strings.toString(queryBuilder1), XCONTENT_REGISTRY);

        QueryBuilder queryBuilder2 = new TermsQueryBuilder("field", new TermsLookup("_index", "_id", "_path"));
        Exception e = expectThrows(
            IllegalArgumentException.class,
            () -> DLSRoleQueryValidator.evaluateAndVerifyRoleQuery(Strings.toString(queryBuilder2), XCONTENT_REGISTRY)
        );
        assertThat(e.getMessage(), equalTo("terms query with terms lookup isn't supported as part of a role query"));

        QueryBuilder queryBuilder3 = new GeoShapeQueryBuilder("field", "_id");
        e = expectThrows(
            IllegalArgumentException.class,
            () -> DLSRoleQueryValidator.evaluateAndVerifyRoleQuery(Strings.toString(queryBuilder3), XCONTENT_REGISTRY)
        );
        assertThat(e.getMessage(), equalTo("geoshape query referring to indexed shapes isn't supported as part of a role query"));

        QueryBuilder queryBuilder4 = new HasChildQueryBuilder("_type", new MatchAllQueryBuilder(), ScoreMode.None);
        e = expectThrows(
            IllegalArgumentException.class,
            () -> DLSRoleQueryValidator.evaluateAndVerifyRoleQuery(Strings.toString(queryBuilder4), XCONTENT_REGISTRY)
        );
        assertThat(e.getMessage(), equalTo("has_child query isn't supported as part of a role query"));

        QueryBuilder queryBuilder5 = new HasParentQueryBuilder("_type", new MatchAllQueryBuilder(), false);
        e = expectThrows(
            IllegalArgumentException.class,
            () -> DLSRoleQueryValidator.evaluateAndVerifyRoleQuery(Strings.toString(queryBuilder5), XCONTENT_REGISTRY)
        );
        assertThat(e.getMessage(), equalTo("has_parent query isn't supported as part of a role query"));

        QueryBuilder queryBuilder6 = new BoolQueryBuilder().must(new GeoShapeQueryBuilder("field", "_id"));
        e = expectThrows(
            IllegalArgumentException.class,
            () -> DLSRoleQueryValidator.evaluateAndVerifyRoleQuery(Strings.toString(queryBuilder6), XCONTENT_REGISTRY)
        );
        assertThat(
            e.getCause().getMessage(),
            equalTo("geoshape query referring to indexed shapes isn't supported as part of a role query")
        );

        QueryBuilder queryBuilder7 = new ConstantScoreQueryBuilder(new GeoShapeQueryBuilder("field", "_id"));
        e = expectThrows(
            IllegalArgumentException.class,
            () -> DLSRoleQueryValidator.evaluateAndVerifyRoleQuery(Strings.toString(queryBuilder7), XCONTENT_REGISTRY)
        );
        assertThat(e.getMessage(), equalTo("geoshape query referring to indexed shapes isn't supported as part of a role query"));

        QueryBuilder queryBuilder8 = new FunctionScoreQueryBuilder(new GeoShapeQueryBuilder("field", "_id"));
        e = expectThrows(
            IllegalArgumentException.class,
            () -> DLSRoleQueryValidator.evaluateAndVerifyRoleQuery(Strings.toString(queryBuilder8), XCONTENT_REGISTRY)
        );
        assertThat(e.getMessage(), equalTo("geoshape query referring to indexed shapes isn't supported as part of a role query"));

        QueryBuilder queryBuilder9 = new BoostingQueryBuilder(new GeoShapeQueryBuilder("field", "_id"), new MatchAllQueryBuilder());
        e = expectThrows(
            IllegalArgumentException.class,
            () -> DLSRoleQueryValidator.evaluateAndVerifyRoleQuery(Strings.toString(queryBuilder9), XCONTENT_REGISTRY)
        );
        assertThat(e.getMessage(), equalTo("geoshape query referring to indexed shapes isn't supported as part of a role query"));
    }

    public void testBitmapTermsLookupIsRejected() throws Exception {
        // an inline bitmap is allowed in a role query
        QueryBuilder inline = new BitmapTermsQueryBuilder("field", "OjAAAAEAAAAAAAAAEAAAAAEA");
        DLSRoleQueryValidator.evaluateAndVerifyRoleQuery(Strings.toString(inline), XCONTENT_REGISTRY);

        // a lookup needs a fetch during rewrite, which role queries don't have
        QueryBuilder lookup = new BitmapTermsQueryBuilder("field", new TermsLookup("_index", "_id", "_path", BitmapTermsQueryBuilder.NAME));
        Exception e = expectThrows(
            IllegalArgumentException.class,
            () -> DLSRoleQueryValidator.evaluateAndVerifyRoleQuery(Strings.toString(lookup), XCONTENT_REGISTRY)
        );
        assertThat(e.getMessage(), equalTo("bitmap_terms query with lookup isn't supported as part of a role query"));

        QueryBuilder nested = new BoolQueryBuilder().filter(lookup);
        e = expectThrows(
            IllegalArgumentException.class,
            () -> DLSRoleQueryValidator.evaluateAndVerifyRoleQuery(Strings.toString(nested), XCONTENT_REGISTRY)
        );
        assertThat(e.getCause().getMessage(), equalTo("bitmap_terms query with lookup isn't supported as part of a role query"));
    }

    public void testTemplateQueryWithKibanaPrincipalIsRejectedInRoleDefinition() {
        final String source = randomFrom(
            "{\"term\":{\"principal_id\":\"{{_kibana_principal.id}}\"}}",
            "{{#_kibana_principal.known}}{\"match_all\":{}}{{/_kibana_principal.known}}"
        );
        final RoleDescriptor.IndicesPrivileges[] privileges = new RoleDescriptor.IndicesPrivileges[] {
            indicesPrivileges("{\"match_all\":{}}"),
            indicesPrivileges(templateQuery(source)) };

        final ElasticsearchParseException e = expectThrows(
            ElasticsearchParseException.class,
            () -> DLSRoleQueryValidator.validateQueryField(privileges, XCONTENT_REGISTRY)
        );

        assertThat(
            e.getMessage(),
            equalTo("failed to parse field 'query' for indices [principal-docs] at index privilege [1] of role descriptor")
        );
        assertThat(e.getCause(), instanceOf(IllegalArgumentException.class));
        assertThat(e.getCause().getMessage(), equalTo("[_kibana_principal] is not supported in a role query"));
    }

    public void testReferencesDlsPrincipal() {
        final String inline = templateQuery("{\"term\":{\"principal_id\":\"{{_kibana_principal.id}}\"}}");
        // the same query with the name spelled with a JSON escape, which the text of the query does not contain
        final String escaped = inline.replace("_kibana_principal", "_kibana\\u005fprincipal");
        assertThat(escaped, not(containsString("_kibana_principal")));
        final String inlineObjectSource = "{\"template\":{\"source\":{\"term\":{\"principal_id\":\"{{_kibana_principal.id}}\"}}}}";
        final String namedInParams = "{\"template\":{\"source\":\"{\\\"match_all\\\":{}}\",\"params\":{\"_kibana_principal\":{}}}}";
        for (String query : List.of(inline, escaped, inlineObjectSource, namedInParams)) {
            assertThat(query, DLSRoleQueryValidator.referencesDlsPrincipal(new BytesArray(query)), is(true));
            assertThat(query, DLSRoleQueryValidator.mayReadDlsPrincipal(new BytesArray(query)), is(true));
        }

        final String userTemplate = templateQuery("{\"term\":{\"field\":\"{{_user.username}}\"}}");
        // a query that is not a template is not evaluated, so the name is only text in it
        final String plain = "{\"term\":{\"field\":\"_kibana_principal\"}}";
        final String malformed = "{\"template\":";
        for (String query : List.of(userTemplate, plain, malformed)) {
            assertThat(query, DLSRoleQueryValidator.referencesDlsPrincipal(new BytesArray(query)), is(false));
            assertThat(query, DLSRoleQueryValidator.mayReadDlsPrincipal(new BytesArray(query)), is(false));
        }

        // the body of a stored template is not known: no reference can be seen in it, and it may read the principal
        final BytesArray stored = new BytesArray("{\"template\":{\"id\":\"a-stored-template\"}}");
        assertThat(DLSRoleQueryValidator.referencesDlsPrincipal(stored), is(false));
        assertThat(DLSRoleQueryValidator.mayReadDlsPrincipal(stored), is(true));
    }

    public void testEscapedKibanaPrincipalIsRejectedInRoleDefinition() {
        final String escaped = templateQuery("{\"term\":{\"principal_id\":\"{{_kibana_principal.id}}\"}}").replace(
            "_kibana_principal",
            "_kibana\\u005fprincipal"
        );
        final RoleDescriptor.IndicesPrivileges[] privileges = new RoleDescriptor.IndicesPrivileges[] { indicesPrivileges(escaped) };

        final ElasticsearchParseException e = expectThrows(
            ElasticsearchParseException.class,
            () -> DLSRoleQueryValidator.validateQueryField(privileges, XCONTENT_REGISTRY)
        );

        assertThat(e.getCause().getMessage(), equalTo("[_kibana_principal] is not supported in a role query"));
    }

    public void testStoredTemplateIsAcceptedInRoleDefinition() {
        // Its body cannot be validated here and can change later, so the restriction is enforced when it is evaluated
        final RoleDescriptor.IndicesPrivileges[] privileges = new RoleDescriptor.IndicesPrivileges[] {
            indicesPrivileges("{\"template\":{\"id\":\"a-stored-template\"}}") };

        DLSRoleQueryValidator.validateQueryField(privileges, XCONTENT_REGISTRY);
    }

    public void testValidateNoDlsPrincipalReference() {
        final String principalTemplate = templateQuery("{\"term\":{\"principal_id\":\"{{_kibana_principal.id}}\"}}");
        final String userTemplate = templateQuery("{\"term\":{\"field\":\"{{_user.username}}\"}}");

        DLSRoleQueryValidator.validateNoDlsPrincipalReference(roleDescriptor(userTemplate, userTemplate));
        DLSRoleQueryValidator.validateNoDlsPrincipalReference(roleDescriptor(null, null));

        IllegalArgumentException e = expectThrows(
            IllegalArgumentException.class,
            () -> DLSRoleQueryValidator.validateNoDlsPrincipalReference(roleDescriptor(principalTemplate, userTemplate))
        );
        assertThat(e.getMessage(), equalTo("[_kibana_principal] is not supported in a role query, found for indices [principal-docs]"));

        e = expectThrows(
            IllegalArgumentException.class,
            () -> DLSRoleQueryValidator.validateNoDlsPrincipalReference(roleDescriptor(userTemplate, principalTemplate))
        );
        assertThat(
            e.getMessage(),
            equalTo("[_kibana_principal] is not supported in a role query, found for remote indices [remote-docs] of clusters [other]")
        );
    }

    private static RoleDescriptor roleDescriptor(String indicesQuery, String remoteIndicesQuery) {
        return new RoleDescriptor(
            "a-role",
            null,
            new RoleDescriptor.IndicesPrivileges[] { indicesPrivileges(indicesQuery) },
            null,
            null,
            null,
            null,
            null,
            new RoleDescriptor.RemoteIndicesPrivileges[] {
                RoleDescriptor.RemoteIndicesPrivileges.builder("other")
                    .indices("remote-docs")
                    .privileges("read")
                    .query(remoteIndicesQuery)
                    .build() },
            null,
            null,
            null
        );
    }

    public void testTemplateQueryWithoutKibanaPrincipalIsAcceptedInRoleDefinition() {
        final RoleDescriptor.IndicesPrivileges[] privileges = new RoleDescriptor.IndicesPrivileges[] {
            indicesPrivileges(templateQuery("{\"term\":{\"field\":\"{{_user.username}}\"}}")) };

        DLSRoleQueryValidator.validateQueryField(privileges, XCONTENT_REGISTRY);
    }

    private static RoleDescriptor.IndicesPrivileges indicesPrivileges(String query) {
        return RoleDescriptor.IndicesPrivileges.builder().indices("principal-docs").privileges("read").query(query).build();
    }

    private static String templateQuery(String source) {
        try {
            return Strings.toString(jsonBuilder().startObject().startObject("template").field("source", source).endObject().endObject());
        } catch (IOException e) {
            throw new AssertionError(e);
        }
    }

    public void testHasStoredScript() throws IOException {
        assertThat(
            DLSRoleQueryValidator.hasStoredScript(new BytesArray("{\"template\":{\"id\":\"my-script\"}}"), NamedXContentRegistry.EMPTY),
            is(true)
        );
        assertThat(
            DLSRoleQueryValidator.hasStoredScript(new BytesArray("{\"template\":{\"source\":\"{}\"}}"), NamedXContentRegistry.EMPTY),
            is(false)
        );
    }
}

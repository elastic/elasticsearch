/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.core.security.authz.permission;

import org.apache.lucene.search.BooleanQuery;
import org.apache.lucene.search.MatchAllDocsQuery;
import org.elasticsearch.client.internal.Client;
import org.elasticsearch.common.bytes.BytesArray;
import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.common.io.stream.BytesStreamOutput;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.index.mapper.NestedLookup;
import org.elasticsearch.index.query.ParsedQuery;
import org.elasticsearch.index.query.QueryBuilder;
import org.elasticsearch.index.query.QueryRewriteContext;
import org.elasticsearch.index.query.SearchExecutionContext;
import org.elasticsearch.index.query.TermsQueryBuilder;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.indices.TermsLookup;
import org.elasticsearch.script.Script;
import org.elasticsearch.script.ScriptService;
import org.elasticsearch.script.TemplateScript;
import org.elasticsearch.script.mustache.MustacheScriptEngine;
import org.elasticsearch.search.SearchModule;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xcontent.NamedXContentRegistry;
import org.elasticsearch.xcontent.XContentParserConfiguration;
import org.elasticsearch.xpack.core.security.authz.support.ResolvedDlsPrincipal;
import org.elasticsearch.xpack.core.security.authz.support.SecurityQueryTemplateEvaluator;
import org.elasticsearch.xpack.core.security.user.User;
import org.mockito.ArgumentCaptor;

import java.io.IOException;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.IntStream;

import static org.elasticsearch.index.query.QueryBuilders.boolQuery;
import static org.elasticsearch.index.query.QueryBuilders.termQuery;
import static org.elasticsearch.xcontent.XContentFactory.jsonBuilder;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.notNullValue;
import static org.hamcrest.Matchers.nullValue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

public class DocumentPermissionsTests extends ESTestCase {

    public void testHasDocumentPermissions() throws IOException {
        final DocumentPermissions documentPermissions1 = DocumentPermissions.allowAll();
        assertThat(documentPermissions1, is(notNullValue()));
        assertThat(documentPermissions1.hasDocumentLevelPermissions(), is(false));
        assertThat(documentPermissions1.filter(null, null, null, null), is(nullValue()));

        final Set<BytesReference> queries = Collections.singleton(new BytesArray("{\"match_all\" : {}}"));
        final DocumentPermissions documentPermissions2 = DocumentPermissions.filteredBy(queries);
        assertThat(documentPermissions2, is(notNullValue()));
        assertThat(documentPermissions2.hasDocumentLevelPermissions(), is(true));
        assertThat(documentPermissions2.getListOfQueries(), equalTo(List.of(queries)));

        final DocumentPermissions documentPermissions3 = documentPermissions1.limitDocumentPermissions(documentPermissions2);
        assertThat(documentPermissions3, is(notNullValue()));
        assertThat(documentPermissions3.hasDocumentLevelPermissions(), is(true));
        assertThat(documentPermissions3.getListOfQueries(), equalTo(List.of(queries)));

        final DocumentPermissions documentPermissions4 = DocumentPermissions.allowAll()
            .limitDocumentPermissions(DocumentPermissions.allowAll());
        assertThat(documentPermissions4, is(notNullValue()));
        assertThat(documentPermissions4.hasDocumentLevelPermissions(), is(false));

        final DocumentPermissions documentPermissions5 = DocumentPermissions.allowAll().limitDocumentPermissions(documentPermissions3);
        assertThat(documentPermissions5, is(notNullValue()));
        assertThat(documentPermissions5.hasDocumentLevelPermissions(), is(true));
        assertThat(documentPermissions5.getListOfQueries(), equalTo(List.of(queries)));
    }

    public void testMultipleSetsOfQueries() {
        final Set<BytesReference> queries = Collections.singleton(new BytesArray("{\"match_all\" : {}}"));
        DocumentPermissions documentPermissions = DocumentPermissions.allowAll();
        final int nSets = randomIntBetween(2, 8);
        for (int i = 0; i < nSets; i++) {
            documentPermissions = documentPermissions.limitDocumentPermissions(DocumentPermissions.filteredBy(queries));
        }

        assertThat(documentPermissions.hasDocumentLevelPermissions(), is(true));
        assertThat(documentPermissions.getListOfQueries(), equalTo(IntStream.range(0, nSets).mapToObj(i -> queries).toList()));
    }

    public void testFailIfQueryUsesClient() throws Exception {
        Client client = mock(Client.class);
        when(client.settings()).thenReturn(Settings.EMPTY);
        final long nowInMillis = randomNonNegativeLong();
        QueryRewriteContext context = new QueryRewriteContext(parserConfig(), client, () -> nowInMillis);
        QueryBuilder queryBuilder1 = new TermsQueryBuilder("field", "val1", "val2");
        DocumentPermissions.failIfQueryUsesClient(queryBuilder1, context);

        QueryBuilder queryBuilder2 = new TermsQueryBuilder("field", new TermsLookup("_index", "_id", "_path"));
        Exception e = expectThrows(IllegalStateException.class, () -> DocumentPermissions.failIfQueryUsesClient(queryBuilder2, context));
        assertThat(e.getMessage(), equalTo("role queries are not allowed to execute additional requests"));
    }

    public void testWriteCacheKeyWillDistinguishBetweenQueriesAndLimitedByQueries() throws IOException {
        final BytesStreamOutput out0 = new BytesStreamOutput();
        final DocumentPermissions documentPermissions0 = DocumentPermissions.filteredBy(
            Set.of(
                new BytesArray("{\"term\":{\"q1\":\"v1\"}}"),
                new BytesArray("{\"term\":{\"q2\":\"v2\"}}"),
                new BytesArray("{\"term\":{\"q3\":\"v3\"}}")
            )
        );
        documentPermissions0.buildCacheKey(out0, BytesReference::utf8ToString);

        final BytesStreamOutput out1 = new BytesStreamOutput();
        final DocumentPermissions documentPermissions1 = DocumentPermissions.filteredBy(
            Set.of(new BytesArray("{\"term\":{\"q1\":\"v1\"}}"), new BytesArray("{\"term\":{\"q2\":\"v2\"}}"))
        ).limitDocumentPermissions(DocumentPermissions.filteredBy(Set.of(new BytesArray("{\"term\":{\"q3\":\"v3\"}}"))));
        documentPermissions1.buildCacheKey(out1, BytesReference::utf8ToString);

        final BytesStreamOutput out2 = new BytesStreamOutput();
        final DocumentPermissions documentPermissions2 = DocumentPermissions.filteredBy(
            Set.of(new BytesArray("{\"term\":{\"q1\":\"v1\"}}"))
        )
            .limitDocumentPermissions(
                DocumentPermissions.filteredBy(
                    Set.of(new BytesArray("{\"term\":{\"q2\":\"v2\"}}"), new BytesArray("{\"term\":{\"q3\":\"v3\"}}"))
                )
            );
        documentPermissions2.buildCacheKey(out2, BytesReference::utf8ToString);

        assertThat(Arrays.equals(BytesReference.toBytes(out0.bytes()), BytesReference.toBytes(out1.bytes())), is(false));
        assertThat(Arrays.equals(BytesReference.toBytes(out0.bytes()), BytesReference.toBytes(out2.bytes())), is(false));
        assertThat(Arrays.equals(BytesReference.toBytes(out1.bytes()), BytesReference.toBytes(out2.bytes())), is(false));
    }

    public void testRequiresDlsPrincipal() throws IOException {
        final BytesReference principalQuery = templateQuery(KIBANA_PRINCIPAL_CLAUSE);
        final BytesReference userTemplateQuery = templateQuery("{\"term\":{\"field\":\"{{_user.username}}\"}}");
        final BytesReference plainQuery = new BytesArray("{\"match_all\" : {}}");

        assertThat(DocumentPermissions.allowAll().requiresDlsPrincipal(), is(false));
        assertThat(DocumentPermissions.filteredBy(Set.of(userTemplateQuery)).requiresDlsPrincipal(), is(false));
        assertThat(DocumentPermissions.filteredBy(Set.of(plainQuery, userTemplateQuery)).requiresDlsPrincipal(), is(false));

        final DocumentPermissions withPrincipal = DocumentPermissions.filteredBy(Set.of(plainQuery, principalQuery));
        assertThat(withPrincipal.requiresDlsPrincipal(), is(true));
        // the answer is computed once and stays the same
        assertThat(withPrincipal.requiresDlsPrincipal(), is(true));

        // a limiting set of queries that mentions the variable counts as well
        assertThat(
            DocumentPermissions.filteredBy(Set.of(plainQuery))
                .limitDocumentPermissions(DocumentPermissions.filteredBy(Set.of(principalQuery)))
                .requiresDlsPrincipal(),
            is(true)
        );
    }

    public void testFilterRendersKnownDlsPrincipal() throws IOException {
        final String principalId = "u_" + randomAlphaOfLength(12) + "_0";
        final ResolvedDlsPrincipal principal = new ResolvedDlsPrincipal(
            Map.of(ResolvedDlsPrincipal.KNOWN_KEY, true, "type", "user", "id", principalId)
        );
        final DocumentPermissions documentPermissions = DocumentPermissions.filteredBy(Set.of(templateQuery(KIBANA_PRINCIPAL_CLAUSE)));
        // SearchExecutionContext is mocked because a real one needs a whole index service. It only hands out the query parsers
        // and records the query that the document permissions ask it to build.
        final SearchExecutionContext context = mock(SearchExecutionContext.class);
        final NamedXContentRegistry registry = new NamedXContentRegistry(new SearchModule(Settings.EMPTY, List.of()).getNamedXContents());
        when(context.getParserConfig()).thenReturn(XContentParserConfiguration.EMPTY.withRegistry(registry));
        when(context.toQuery(any(QueryBuilder.class))).thenReturn(new ParsedQuery(new MatchAllDocsQuery()));
        when(context.nestedLookup()).thenReturn(NestedLookup.EMPTY);

        final BooleanQuery filter = documentPermissions.filter(
            new User(randomAlphaOfLength(8)),
            principal,
            mustacheScriptService(),
            new ShardId("principal-docs", randomUUID(), 0),
            shardId -> context
        );

        assertThat(filter, is(notNullValue()));
        final ArgumentCaptor<QueryBuilder> queryCaptor = ArgumentCaptor.forClass(QueryBuilder.class);
        verify(context).toQuery(queryCaptor.capture());
        assertThat(
            queryCaptor.getValue(),
            equalTo(boolQuery().filter(termQuery("principal_type", "user")).filter(termQuery("principal_id", principalId)))
        );
    }

    /**
     * The own-documents clause a consumer of {@link SecurityQueryTemplateEvaluator#KIBANA_PRINCIPAL_TEMPLATE_VARIABLE} puts in
     * its template source.
     */
    private static final String KIBANA_PRINCIPAL_CLAUSE = "{{#_kibana_principal.known}}"
        + "{\"bool\":{\"filter\":[{\"term\":{\"principal_type\":\"{{_kibana_principal.type}}\"}},"
        + "{\"term\":{\"principal_id\":\"{{_kibana_principal.id}}\"}}]}}"
        + "{{/_kibana_principal.known}}"
        + "{{^_kibana_principal.known}}{\"match_none\":{}}{{/_kibana_principal.known}}";

    private static BytesReference templateQuery(String source) throws IOException {
        return BytesReference.bytes(jsonBuilder().startObject().startObject("template").field("source", source).endObject().endObject());
    }

    /**
     * A script service that compiles templates with the real mustache engine. The service itself is mocked because a real one
     * needs the script module wiring; the template rendering is the real one.
     */
    private static ScriptService mustacheScriptService() {
        final MustacheScriptEngine mustache = new MustacheScriptEngine(Settings.EMPTY);
        final ScriptService scriptService = mock(ScriptService.class);
        when(scriptService.compile(any(Script.class), eq(TemplateScript.CONTEXT))).thenAnswer(inv -> {
            Script script = (Script) inv.getArguments()[0];
            return mustache.compile(script.getIdOrCode(), script.getIdOrCode(), TemplateScript.CONTEXT, script.getOptions());
        });
        return scriptService;
    }

    public void testHasStoredScript() throws IOException {
        final Set<BytesReference> queries = new HashSet<>();
        if (randomBoolean()) {
            queries.add(new BytesArray("{\"term\":{\"username\":\"foo\"}}"));
        }
        final boolean hasStoredScript = randomBoolean();
        if (hasStoredScript) {
            queries.add(new BytesArray("{\"template\":{\"id\":\"my-script\"}}"));
        }
        if (queries.isEmpty() || randomBoolean()) {
            queries.add(new BytesArray("{\"term\":{\"tag\":\"prod\"}}"));
        }
        final DocumentPermissions documentPermissions0 = DocumentPermissions.filteredBy(queries);
        assertThat(documentPermissions0.hasStoredScript(), is(hasStoredScript));
    }
}

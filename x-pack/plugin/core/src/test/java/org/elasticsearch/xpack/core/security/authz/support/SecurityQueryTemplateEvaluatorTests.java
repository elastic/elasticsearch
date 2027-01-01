/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.core.security.authz.support;

import org.elasticsearch.common.Strings;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.index.query.TermQueryBuilder;
import org.elasticsearch.script.Script;
import org.elasticsearch.script.ScriptService;
import org.elasticsearch.script.ScriptType;
import org.elasticsearch.script.TemplateScript;
import org.elasticsearch.script.mustache.MustacheScriptEngine;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xcontent.ToXContent;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xpack.core.security.user.User;
import org.junit.Before;
import org.mockito.ArgumentCaptor;

import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;

import static org.elasticsearch.xcontent.XContentFactory.jsonBuilder;
import static org.hamcrest.Matchers.arrayWithSize;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.sameInstance;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoMoreInteractions;
import static org.mockito.Mockito.when;

public class SecurityQueryTemplateEvaluatorTests extends ESTestCase {
    private ScriptService scriptService;

    @Before
    public void setup() throws Exception {
        scriptService = mock(ScriptService.class);
    }

    public void testTemplating() throws Exception {
        User user = new User("_username", new String[] { "role1", "role2" }, "_full_name", "_email", Map.of("key", "value"), true);

        TemplateScript.Factory compiledTemplate = templateParams -> new TemplateScript(templateParams) {
            @Override
            public String execute() {
                return "rendered_text";
            }
        };

        when(scriptService.compile(any(Script.class), eq(TemplateScript.CONTEXT))).thenReturn(compiledTemplate);

        XContentBuilder builder = jsonBuilder();
        String query = Strings.toString(new TermQueryBuilder("field", "{{_user.username}}").toXContent(builder, ToXContent.EMPTY_PARAMS));
        Script script = new Script(ScriptType.INLINE, "mustache", query, Collections.singletonMap("custom", "value"));
        builder = jsonBuilder().startObject().field("template");
        script.toXContent(builder, ToXContent.EMPTY_PARAMS);
        String querySource = Strings.toString(builder.endObject());

        SecurityQueryTemplateEvaluator.evaluateTemplate(querySource, scriptService, user);
        ArgumentCaptor<Script> argument = ArgumentCaptor.forClass(Script.class);
        verify(scriptService).compile(argument.capture(), eq(TemplateScript.CONTEXT));
        Script usedScript = argument.getValue();
        assertThat(usedScript.getIdOrCode(), equalTo(script.getIdOrCode()));
        assertThat(usedScript.getType(), equalTo(script.getType()));
        assertThat(usedScript.getLang(), equalTo("mustache"));
        assertThat(usedScript.getOptions(), equalTo(script.getOptions()));
        assertThat(usedScript.getParams().size(), equalTo(2));
        assertThat(usedScript.getParams().get("custom"), equalTo("value"));

        Map<String, Object> userModel = new HashMap<>();
        userModel.put("username", user.principal());
        userModel.put("full_name", user.fullName());
        userModel.put("email", user.email());
        userModel.put("roles", Arrays.asList(user.roles()));
        userModel.put("metadata", user.metadata());
        assertThat(usedScript.getParams().get("_user"), equalTo(userModel));
    }

    public void testDocLevelSecurityTemplateWithOpenIdConnectStyleMetadata() throws Exception {
        User user = new User(
            randomAlphaOfLength(8),
            generateRandomStringArray(5, 5, false),
            randomAlphaOfLength(9),
            "sample@example.com",
            Map.of("oidc(email)", "sample@example.com"),
            true
        );

        final MustacheScriptEngine mustache = new MustacheScriptEngine(Settings.EMPTY);

        when(scriptService.compile(any(Script.class), eq(TemplateScript.CONTEXT))).thenAnswer(inv -> {
            assertThat(inv.getArguments(), arrayWithSize(2));
            Script script = (Script) inv.getArguments()[0];
            TemplateScript.Factory factory = mustache.compile(
                script.getIdOrCode(),
                script.getIdOrCode(),
                TemplateScript.CONTEXT,
                script.getOptions()
            );
            return factory;
        });

        String template = """
            {
              "template": {
                "source": {
                  "term": {
                    "field": "{{_user.metadata.oidc(email)}}"
                  }
                }
              }
            }""";

        String evaluated = SecurityQueryTemplateEvaluator.evaluateTemplate(template, scriptService, user);
        assertThat(evaluated, equalTo("""
            {"term":{"field":"sample@example.com"}}"""));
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

    public void testKibanaPrincipalClauseWithKnownPrincipal() throws Exception {
        mockRealMustacheEngine();
        final ResolvedDlsPrincipal principal = new ResolvedDlsPrincipal(
            Map.of(ResolvedDlsPrincipal.KNOWN_KEY, true, "type", "user", "id", "u_abc_0")
        );

        final String evaluated = SecurityQueryTemplateEvaluator.evaluateTemplate(
            templateQuery(KIBANA_PRINCIPAL_CLAUSE),
            scriptService,
            randomUser(),
            principal
        );

        assertThat(evaluated, equalTo("""
            {"bool":{"filter":[{"term":{"principal_type":"user"}},{"term":{"principal_id":"u_abc_0"}}]}}"""));
    }

    /**
     * The values are written between quotes with a plain variable tag, which the mustache engine JSON-escapes, so an id cannot
     * break out of the query.
     */
    public void testKibanaPrincipalClauseEscapesValues() throws Exception {
        mockRealMustacheEngine();
        final ResolvedDlsPrincipal principal = new ResolvedDlsPrincipal(
            Map.of(ResolvedDlsPrincipal.KNOWN_KEY, true, "type", "user", "id", "a\"b\\c{{_user.username}}}")
        );

        final String evaluated = SecurityQueryTemplateEvaluator.evaluateTemplate(
            templateQuery(KIBANA_PRINCIPAL_CLAUSE),
            scriptService,
            randomUser(),
            principal
        );

        assertThat(evaluated, equalTo("""
            {"bool":{"filter":[{"term":{"principal_type":"user"}},{"term":{"principal_id":"a\\"b\\\\c{{_user.username}}}"}}]}}"""));
    }

    public void testKibanaPrincipalClauseWithUnknownPrincipal() throws Exception {
        mockRealMustacheEngine();

        final String evaluated = SecurityQueryTemplateEvaluator.evaluateTemplate(
            templateQuery(KIBANA_PRINCIPAL_CLAUSE),
            scriptService,
            randomUser(),
            ResolvedDlsPrincipal.UNKNOWN
        );

        assertThat(evaluated, equalTo("{\"match_none\":{}}"));
    }

    public void testKibanaPrincipalClauseWithoutResolvedPrincipal() throws Exception {
        mockRealMustacheEngine();
        final String querySource = templateQuery(KIBANA_PRINCIPAL_CLAUSE);
        final User user = randomUser();

        assertThat(SecurityQueryTemplateEvaluator.evaluateTemplate(querySource, scriptService, user, null), equalTo("{\"match_none\":{}}"));
        assertThat(SecurityQueryTemplateEvaluator.evaluateTemplate(querySource, scriptService, user), equalTo("{\"match_none\":{}}"));
    }

    public void testTemplateWithoutKibanaPrincipalRendersAsBefore() throws Exception {
        mockRealMustacheEngine();
        final User user = randomUser();
        final String querySource = templateQuery("{\"term\":{\"field\":\"{{_user.username}}\"}}");
        final String expected = "{\"term\":{\"field\":\"" + user.principal() + "\"}}";
        final ResolvedDlsPrincipal principal = randomBoolean()
            ? ResolvedDlsPrincipal.UNKNOWN
            : new ResolvedDlsPrincipal(Map.of(ResolvedDlsPrincipal.KNOWN_KEY, true, "type", "user", "id", randomAlphaOfLength(8)));

        assertThat(SecurityQueryTemplateEvaluator.evaluateTemplate(querySource, scriptService, user), equalTo(expected));
        assertThat(SecurityQueryTemplateEvaluator.evaluateTemplate(querySource, scriptService, user, null), equalTo(expected));
        assertThat(SecurityQueryTemplateEvaluator.evaluateTemplate(querySource, scriptService, user, principal), equalTo(expected));
    }

    private static User randomUser() {
        return new User(randomAlphaOfLength(8), generateRandomStringArray(5, 5, false));
    }

    private static String templateQuery(String source) throws Exception {
        return Strings.toString(jsonBuilder().startObject().startObject("template").field("source", source).endObject().endObject());
    }

    /**
     * Compiles templates with the real mustache engine, so that the tests assert on what a shard would render.
     */
    private void mockRealMustacheEngine() {
        final MustacheScriptEngine mustache = new MustacheScriptEngine(Settings.EMPTY);
        when(scriptService.compile(any(Script.class), eq(TemplateScript.CONTEXT))).thenAnswer(inv -> {
            Script script = (Script) inv.getArguments()[0];
            return mustache.compile(script.getIdOrCode(), script.getIdOrCode(), TemplateScript.CONTEXT, script.getOptions());
        });
    }

    public void testSkipTemplating() throws Exception {
        XContentBuilder builder = jsonBuilder();
        String querySource = Strings.toString(new TermQueryBuilder("field", "value").toXContent(builder, ToXContent.EMPTY_PARAMS));
        String result = SecurityQueryTemplateEvaluator.evaluateTemplate(querySource, scriptService, null);
        assertThat(result, sameInstance(querySource));
        verifyNoMoreInteractions(scriptService);
    }

}

/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.core.security.authz.support;

import org.elasticsearch.ElasticsearchParseException;
import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.script.ScriptService;
import org.elasticsearch.xcontent.XContentFactory;
import org.elasticsearch.xcontent.XContentParser;
import org.elasticsearch.xcontent.XContentParserConfiguration;
import org.elasticsearch.xpack.core.security.support.MustacheTemplateEvaluator;
import org.elasticsearch.xpack.core.security.user.User;

import java.io.IOException;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;

/**
 * Helper class that helps to evaluate the query source template.
 */
public final class SecurityQueryTemplateEvaluator {

    /**
     * Name of the template variable that holds the principal resolved for the request by the installed
     * {@code DlsPrincipalResolver}. The variable is reserved for queries that an {@code ImplicitPrivilegesProvider}
     * contributes: no other query is evaluated with it, see {@link DlsQueryEvaluationContext#evaluateImplicit}.
     */
    public static final String KIBANA_PRINCIPAL_TEMPLATE_VARIABLE = "_kibana_principal";

    private SecurityQueryTemplateEvaluator() {}

    /**
     * If the query source is a template, then parses the script, compiles the
     * script with user details parameters and then executes it to return the
     * query string.
     * <p>
     * Note: This method always enforces "mustache" script language for the
     * template.
     *
     * @param querySource query string template to be evaluated.
     * @param scriptService {@link ScriptService}
     * @param user {@link User} details for user defined parameters in the
     * script.
     * @return resultant query string after compiling and executing the script.
     * If the source does not contain template then it will return the query
     * source without any modifications.
     */
    public static String evaluateTemplate(final String querySource, final ScriptService scriptService, final User user) {
        return evaluateTemplate(querySource, scriptService, user, null);
    }

    /**
     * Same as {@link #evaluateTemplate(String, ScriptService, User)}, and additionally exposes the principal resolved for the
     * request to the template as {@link #KIBANA_PRINCIPAL_TEMPLATE_VARIABLE}.
     * <p>
     * Every template evaluated with a principal can read it, whoever wrote the template. A caller must therefore pass a
     * principal only for a query that an {@code ImplicitPrivilegesProvider} contributed, and {@code null} for a query that
     * comes from a role definition.
     *
     * @param principal the principal resolved for the request, or {@code null} when nothing was resolved or the query must
     * not read it. The variable is then absent from the template parameters.
     */
    public static String evaluateTemplate(
        final String querySource,
        final ScriptService scriptService,
        final User user,
        @Nullable final ResolvedDlsPrincipal principal
    ) {
        // EMPTY is safe here because we never use namedObject
        try (XContentParser parser = XContentFactory.xContent(querySource).createParser(XContentParserConfiguration.EMPTY, querySource)) {
            XContentParser.Token token = parser.nextToken();
            if (token != XContentParser.Token.START_OBJECT) {
                throw new ElasticsearchParseException("Unexpected token [" + token + "]");
            }
            token = parser.nextToken();
            if (token != XContentParser.Token.FIELD_NAME) {
                throw new ElasticsearchParseException("Unexpected token [" + token + "]");
            }
            if ("template".equals(parser.currentName())) {
                token = parser.nextToken();
                if (token != XContentParser.Token.START_OBJECT) {
                    throw new ElasticsearchParseException("Unexpected token [" + token + "]");
                }
                Map<String, Object> userModel = new HashMap<>();
                userModel.put("username", user.principal());
                userModel.put("full_name", user.fullName());
                userModel.put("email", user.email());
                userModel.put("roles", Arrays.asList(user.roles()));
                userModel.put("metadata", Collections.unmodifiableMap(user.metadata()));
                Map<String, Object> extraParams = new HashMap<>();
                extraParams.put("_user", userModel);
                if (principal != null) {
                    extraParams.put(KIBANA_PRINCIPAL_TEMPLATE_VARIABLE, principal.value());
                }

                return MustacheTemplateEvaluator.evaluate(scriptService, parser, extraParams);
            } else {
                return querySource;
            }
        } catch (IOException ioe) {
            throw new ElasticsearchParseException("failed to parse query", ioe);
        }
    }

    public static DlsQueryEvaluationContext wrap(User user, ScriptService scriptService) {
        return wrap(user, scriptService, null);
    }

    /**
     * Same as {@link #wrap(User, ScriptService)}, with the principal resolved for the request, or {@code null} when nothing was
     * resolved. Only {@link DlsQueryEvaluationContext#evaluateImplicit} exposes the principal to a template.
     */
    public static DlsQueryEvaluationContext wrap(User user, ScriptService scriptService, @Nullable ResolvedDlsPrincipal principal) {
        return new DlsQueryEvaluationContext() {
            @Override
            public String evaluate(BytesReference query) {
                return SecurityQueryTemplateEvaluator.evaluateTemplate(query.utf8ToString(), scriptService, user, null);
            }

            @Override
            public String evaluateImplicit(BytesReference query) {
                return SecurityQueryTemplateEvaluator.evaluateTemplate(query.utf8ToString(), scriptService, user, principal);
            }
        };
    }

    @FunctionalInterface
    public interface DlsQueryEvaluationContext {
        /**
         * Evaluates a query that comes from a role definition. Such a query never receives the DLS principal.
         */
        String evaluate(BytesReference query);

        /**
         * Evaluates a query that an {@code ImplicitPrivilegesProvider} contributed. It is the only kind of query that may read
         * {@link #KIBANA_PRINCIPAL_TEMPLATE_VARIABLE}. A context that holds no principal evaluates it as any other query.
         */
        default String evaluateImplicit(BytesReference query) {
            return evaluate(query);
        }
    }

}

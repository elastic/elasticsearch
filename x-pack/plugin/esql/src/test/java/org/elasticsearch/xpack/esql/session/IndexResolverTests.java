/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.session;

import org.elasticsearch.TransportVersion;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.ActionRequest;
import org.elasticsearch.action.ActionResponse;
import org.elasticsearch.action.ActionType;
import org.elasticsearch.action.ResolvedIndexExpression;
import org.elasticsearch.action.ResolvedIndexExpression.LocalIndexResolutionResult;
import org.elasticsearch.action.ResolvedIndexExpressions;
import org.elasticsearch.action.fieldcaps.FieldCapabilitiesIndexResponse;
import org.elasticsearch.action.fieldcaps.FieldCapabilitiesResponse;
import org.elasticsearch.action.support.PlainActionFuture;
import org.elasticsearch.index.IndexMode;
import org.elasticsearch.index.IndexNotFoundException;
import org.elasticsearch.index.IndexVersion;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.test.client.NoOpClient;
import org.elasticsearch.threadpool.TestThreadPool;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.xpack.esql.VerificationException;
import org.elasticsearch.xpack.esql.action.EsqlResolveFieldsAction;
import org.elasticsearch.xpack.esql.action.EsqlResolveFieldsRequest;
import org.elasticsearch.xpack.esql.action.EsqlResolveFieldsResponse;
import org.elasticsearch.xpack.esql.view.IndexViewOrigins;

import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.hamcrest.Matchers.containsString;

public class IndexResolverTests extends ESTestCase {

    /**
     * The original indices of a derived pattern of data streams are the requested expressions that field caps resolved to at least one
     * index, per cluster; requested data streams that do not exist (here {@code exemplars-k8s} locally and {@code exemplars-cpu} on the
     * remote) are absent.
     */
    public void testResolvedExpressions() {
        FieldCapabilitiesResponse response = FieldCapabilitiesResponse.builder()
            .withResolvedLocally(
                resolved(
                    resolvedTo("exemplars-cpu", ".ds-exemplars-cpu-2026.09.01-000001", ".ds-exemplars-cpu-2026.09.08-000002"),
                    notFound("exemplars-k8s")
                )
            )
            .withResolvedRemotely(
                Map.of(
                    "remote",
                    resolved(
                        notFound("exemplars-cpu"),
                        resolvedTo("exemplars-generic.otel-default", ".ds-exemplars-generic.otel-default-2026.09.08-000001")
                    )
                )
            )
            .build();

        Map<String, List<String>> originalIndices = IndexResolver.RESOLVED_EXPRESSIONS.apply(
            "exemplars-cpu,exemplars-k8s,remote:exemplars-cpu,remote:exemplars-generic.otel-default",
            response
        );

        assertEquals(Map.of("", List.of("exemplars-cpu"), "remote", List.of("exemplars-generic.otel-default")), originalIndices);
    }

    public void testResolvedExpressionsWithoutMatches() {
        FieldCapabilitiesResponse response = FieldCapabilitiesResponse.builder()
            .withResolvedLocally(resolved(notFound("exemplars-cpu")))
            .build();
        assertEquals(Map.of(), IndexResolver.RESOLVED_EXPRESSIONS.apply("exemplars-cpu", response));
    }

    /**
     * Field caps leaves the resolution information out when a cluster involved is too old to provide it; the derived pattern cannot be
     * resolved then.
     */
    public void testResolvedExpressionsRequireResolutionInformation() {
        FieldCapabilitiesResponse response = FieldCapabilitiesResponse.builder().build();
        VerificationException e = expectThrows(
            VerificationException.class,
            () -> IndexResolver.RESOLVED_EXPRESSIONS.apply("exemplars-cpu,old:exemplars-cpu", response)
        );
        assertThat(
            e.getMessage(),
            containsString(
                "When querying exemplars, all nodes in all involved clusters must be at least at version 9.3.0; "
                    + "cannot resolve which of [exemplars-cpu,old:exemplars-cpu] exist otherwise"
            )
        );
    }

    /**
     * A strict CPS resolution only reports the first missing concrete name, but the error must name the whole expression when none of
     * the names exist, as in the non-CPS path.
     */
    public void testFlatStrictMissingConcreteNamesReportsWholePattern() {
        assertEquals("Unknown index [missing-a,missing-b]", flatStrictFailure("missing-a,missing-b", "missing-a", lenientResponse()));
    }

    public void testFlatStrictMissingWithWildcardReportsFailingName() {
        assertEquals("Unknown index [missing-a]", flatStrictFailure("missing-a,missing-*", "missing-a", lenientResponse()));
    }

    public void testFlatStrictMissingWithExclusionReportsFailingName() {
        assertEquals("Unknown index [missing-a]", flatStrictFailure("missing-a,-missing-b", "missing-a", lenientResponse()));
    }

    /** CPS accepts an exclusion with the minus sign either before or after the project alias. */
    public void testFlatStrictMissingWithQualifiedExclusionReportsFailingName() {
        assertEquals("Unknown index [missing-a]", flatStrictFailure("missing-a,-remote:excluded", "missing-a", lenientResponse()));
        assertEquals("Unknown index [missing-a]", flatStrictFailure("missing-a,remote:-excluded", "missing-a", lenientResponse()));
    }

    /** Something matched in the lenient resolution, so only the missing name is reported. */
    public void testFlatStrictPartiallyMissingReportsFailingName() {
        FieldCapabilitiesResponse found = FieldCapabilitiesResponse.builder()
            .withIndexResponses(
                List.of(
                    new FieldCapabilitiesIndexResponse(
                        "present",
                        null,
                        Map.of(),
                        true,
                        IndexMode.STANDARD,
                        1,
                        IndexVersion.current().id(),
                        0L,
                        0L,
                        null
                    )
                )
            )
            .withResolvedLocally(resolved(notFound("missing-a"), resolvedTo("present", "present")))
            .build();
        assertEquals("Unknown index [missing-a]", flatStrictFailure("missing-a,present", "missing-a", found));
    }

    /** A failing lenient retry must not hide the original error. */
    public void testFlatStrictRetryFailureReportsFailingName() {
        assertEquals("Unknown index [missing-a]", flatStrictFailure("missing-a,missing-b", "missing-a", null));
    }

    /**
     * Runs a strict flat resolution where the strict field caps request fails with {@link IndexNotFoundException} for {@code missing},
     * and the lenient one answers with {@code lenient} (or fails when it is {@code null}).
     */
    private static String flatStrictFailure(String pattern, String missing, FieldCapabilitiesResponse lenient) {
        ThreadPool threadPool = new TestThreadPool(getTestClass().getSimpleName());
        try {
            NoOpClient client = new NoOpClient(threadPool) {
                @Override
                @SuppressWarnings("unchecked")
                protected <Request extends ActionRequest, Response extends ActionResponse> void doExecute(
                    ActionType<Response> action,
                    Request request,
                    ActionListener<Response> listener
                ) {
                    assertSame(EsqlResolveFieldsAction.TYPE, action);
                    if (((EsqlResolveFieldsRequest) request).indicesOptions().ignoreUnavailable() == false) {
                        listener.onFailure(new IndexNotFoundException(missing));
                    } else if (lenient == null) {
                        listener.onFailure(new IllegalStateException("lenient failure"));
                    } else {
                        listener.onResponse((Response) new EsqlResolveFieldsResponse(lenient));
                    }
                }
            };
            PlainActionFuture<Object> future = new PlainActionFuture<>();
            new IndexResolver(client, () -> true).resolveFlatIndicesVersioned(
                false,
                pattern,
                null,
                Set.of("*"),
                null,
                false,
                false,
                TransportVersion.current(),
                false,
                false,
                false,
                false,
                false,
                false,
                null,
                null,
                IndexViewOrigins.EMPTY,
                future.map(r -> r)
            );
            return expectThrows(VerificationException.class, future::actionGet).getMessage()
                .replaceFirst("^Found 1 problem\\nline -?\\d+:-?\\d+: ", "");
        } finally {
            terminate(threadPool);
        }
    }

    private static FieldCapabilitiesResponse lenientResponse() {
        return FieldCapabilitiesResponse.builder().build();
    }

    private static ResolvedIndexExpressions resolved(ResolvedIndexExpression... expressions) {
        return new ResolvedIndexExpressions(List.of(expressions), null);
    }

    private static ResolvedIndexExpression resolvedTo(String expression, String... indices) {
        return new ResolvedIndexExpression(
            expression,
            new ResolvedIndexExpression.LocalExpressions(Set.of(indices), LocalIndexResolutionResult.SUCCESS),
            Set.of()
        );
    }

    private static ResolvedIndexExpression notFound(String expression) {
        return new ResolvedIndexExpression(
            expression,
            new ResolvedIndexExpression.LocalExpressions(Set.of(), LocalIndexResolutionResult.CONCRETE_RESOURCE_NOT_VISIBLE),
            Set.of()
        );
    }
}

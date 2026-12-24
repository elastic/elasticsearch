/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.index;

import org.elasticsearch.action.ResolvedIndexExpression;
import org.elasticsearch.action.ResolvedIndexExpression.LocalExpressions;
import org.elasticsearch.action.ResolvedIndexExpression.LocalIndexResolutionResult;
import org.elasticsearch.action.ResolvedIndexExpressions;
import org.elasticsearch.action.fieldcaps.FieldCapabilitiesResponse;
import org.elasticsearch.test.ESTestCase;

import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.hamcrest.Matchers.containsInAnyOrder;
import static org.hamcrest.Matchers.sameInstance;

public class GrantedNamesTests extends ESTestCase {

    /** Security replaced {@code first-*} with the alias it grants. */
    public void testAnAliasStandsForTheIndexBehindIt() {
        GrantedNames names = local(resolved("first-alias", "index-1"));
        assertThat(names.namesOf("", List.of("index-1")), containsInAnyOrder("first-alias"));
    }

    /** Most users may name the indices they read. Their queries keep opening on them. */
    public void testAUserWhoMayNameEveryIndexNamesThem() {
        List<String> concrete = List.of("index-1", "index-2");
        GrantedNames names = local(resolved("index-1", "index-1"), resolved("index-2", "index-2"), resolved("alias", "index-1"));
        assertThat(names.namesOf("", concrete), sameInstance(concrete));
    }

    public void testNamesOneIndexAndTheAliasOfAnother() {
        GrantedNames names = local(resolved("index-1", "index-1"), resolved("alias", "index-2"));
        assertThat(names.namesOf("", List.of("index-1", "index-2")), containsInAnyOrder("index-1", "alias"));
    }

    public void testADataStreamStandsForItsBackingIndices() {
        GrantedNames names = local(resolved("logs", ".ds-logs-1", ".ds-logs-2"));
        assertThat(names.namesOf("", List.of(".ds-logs-1", ".ds-logs-2")), containsInAnyOrder("logs"));
    }

    /**
     * {@code first-alias,idx-*} of a user who reads {@code index-1} through the alias only, and one of the indices of the wildcard.
     * Security replaced the wildcard with that index, so the names never include {@code index-1} itself.
     */
    public void testAnAliasNextToAWildcardThatGrantsAnIndex() {
        GrantedNames names = local(resolved("first-alias", "index-1"), resolved("idx-1", "idx-1"));
        assertThat(names.namesOf("", List.of("index-1", "idx-1")), containsInAnyOrder("first-alias", "idx-1"));
    }

    /** The request filter or an exclusion can leave out every index of a name. Opening it could fail on a block of that index. */
    public void testLeavesOutANameThatReachesNoIndexOfTheQuery() {
        GrantedNames names = local(resolved("alias", "index-1"), resolved("other-alias", "index-2"));
        assertThat(names.namesOf("", List.of("index-1")), containsInAnyOrder("alias"));
    }

    /** Without security the expressions are the user's own. They would resolve again, without their exclusions. */
    public void testWithoutSecurityNamesTheConcreteIndices() {
        List<String> concrete = List.of("index-1");
        for (String expression : List.of("index-*", "*", "_all", "<index-{now/d}>")) {
            GrantedNames names = local(resolved("alias", "index-1"), resolved(expression, "index-1", "index-excluded"));
            assertThat(expression, names.namesOf("", concrete), sameInstance(concrete));
        }
    }

    /** Across projects security keeps the expressions and records what it granted for each. */
    public void testAcrossProjectsTakesWhatSecurityRecorded() {
        FieldCapabilitiesResponse caps = FieldCapabilitiesResponse.builder()
            .withResolvedLocally(new ResolvedIndexExpressions(List.of(resolved("first-*", "first-alias")), null))
            .withResolvedRemotely(Map.of("linked", new ResolvedIndexExpressions(List.of(resolved("first-*", "index-1")), null)))
            .build();
        GrantedNames names = GrantedNames.from(caps, true);
        List<String> concrete = List.of("index-1");
        assertThat(names.namesOf("", concrete), containsInAnyOrder("first-alias"));
        assertThat(names.namesOf("linked", concrete), sameInstance(concrete));
    }

    public void testIgnoresAnExpressionThatWasDenied() {
        ResolvedIndexExpression denied = new ResolvedIndexExpression(
            "secret",
            new LocalExpressions(Set.of("secret"), LocalIndexResolutionResult.CONCRETE_RESOURCE_UNAUTHORIZED),
            Set.of()
        );
        FieldCapabilitiesResponse caps = FieldCapabilitiesResponse.builder()
            .withResolvedLocally(new ResolvedIndexExpressions(List.of(denied, resolved("first-*", "first-alias")), null))
            .build();
        assertThat(GrantedNames.from(caps, true).namesOf("", List.of("index-1")), containsInAnyOrder("first-alias"));
    }

    /** An older cluster doesn't say what it resolved. */
    public void testAClusterThatReportsNothingNamesItsConcreteIndices() {
        Collection<String> concrete = List.of("index-1");
        assertThat(local(resolved("alias", "index-1")).namesOf("remote", concrete), sameInstance(concrete));
        assertThat(GrantedNames.UNKNOWN.namesOf("", concrete), sameInstance(concrete));
        assertThat(
            GrantedNames.from(FieldCapabilitiesResponse.builder().build(), randomBoolean()).namesOf("", concrete),
            sameInstance(concrete)
        );
    }

    private static GrantedNames local(ResolvedIndexExpression... expressions) {
        return GrantedNames.from(
            FieldCapabilitiesResponse.builder().withResolvedLocally(new ResolvedIndexExpressions(List.of(expressions), null)).build(),
            false
        );
    }

    private static ResolvedIndexExpression resolved(String expression, String... indices) {
        return new ResolvedIndexExpression(expression, new LocalExpressions(Set.of(indices), LocalIndexResolutionResult.SUCCESS), Set.of());
    }
}

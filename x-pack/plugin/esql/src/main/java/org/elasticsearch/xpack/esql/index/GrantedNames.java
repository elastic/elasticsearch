/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.index;

import org.elasticsearch.action.ResolvedIndexExpression;
import org.elasticsearch.action.ResolvedIndexExpressions;
import org.elasticsearch.action.fieldcaps.FieldCapabilitiesResponse;
import org.elasticsearch.cluster.metadata.Metadata;
import org.elasticsearch.common.regex.Regex;
import org.elasticsearch.transport.RemoteClusterAware;

import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;

/**
 * The names under which a query may read the indices of its pattern. A user whose privileges come only through an alias can't
 * name the index behind it, so a request that names the concrete indices of the query is denied, though the query may read them.
 * <p>
 * Field caps knows these names. It resolves the pattern as the user, wildcards and exclusions included, so nothing has to
 * resolve them again.
 *
 * @param expressions  what field caps resolved on each cluster, by its alias. A cluster that didn't report it is missing.
 * @param crossProject whether the pattern was resolved across projects. Then each expression is the user's own and security
 *                     recorded what it granted. Otherwise security replaced the expressions with what it granted.
 */
public record GrantedNames(Map<String, List<ResolvedIndexExpression>> expressions, boolean crossProject) {
    /**
     * Nothing is known, so the concrete indices are the only names.
     */
    public static final GrantedNames UNKNOWN = new GrantedNames(Map.of(), false);

    /**
     * The names field caps reports for the pattern it resolved. It reports them only when the request asks for them, and a
     * cluster that is too old never does.
     *
     * @param crossProject whether the request resolved the pattern across projects
     */
    public static GrantedNames from(FieldCapabilitiesResponse caps, boolean crossProject) {
        Map<String, List<ResolvedIndexExpression>> expressions = new HashMap<>();
        if (caps.getResolvedLocally() != null) {
            expressions.put(RemoteClusterAware.LOCAL_CLUSTER_GROUP_KEY, resolved(caps.getResolvedLocally()));
        }
        caps.getResolvedRemotely().forEach((cluster, remotely) -> expressions.put(cluster, resolved(remotely)));
        return new GrantedNames(expressions, crossProject);
    }

    private static List<ResolvedIndexExpression> resolved(ResolvedIndexExpressions expressions) {
        return expressions.expressions()
            .stream()
            .filter(e -> e.localExpressions().localIndexResolutionResult() == ResolvedIndexExpression.LocalIndexResolutionResult.SUCCESS)
            .toList();
    }

    /**
     * The names to read {@code concreteIndices} of the cluster {@code clusterAlias} under. They are the concrete indices
     * themselves if the user may name every one of them, or if security doesn't restrict the user.
     */
    public Collection<String> namesOf(String clusterAlias, Collection<String> concreteIndices) {
        // a wildcard can resolve to thousands of indices, and each of them is looked up here
        Set<String> concrete = Set.copyOf(concreteIndices);
        Set<String> granted = new TreeSet<>();
        for (ResolvedIndexExpression expression : expressions.getOrDefault(clusterAlias, List.of())) {
            Set<String> resolved = expression.localExpressions().indices();
            if (crossProject) {
                granted.addAll(resolved);
            } else if (isUnresolved(expression.original())) {
                // Security replaces every wildcard with the names it grants, and drops one that grants none. So nothing restricts
                // the user on this cluster, and the expressions would resolve again without the exclusions of the query.
                return concreteIndices;
            } else if (resolved.stream().anyMatch(concrete::contains)) {
                // not a name that only reaches indices the query left out
                granted.add(expression.original());
            }
        }
        return granted.isEmpty() || granted.containsAll(concrete) ? concreteIndices : granted;
    }

    /**
     * Whether {@code expression} is still what the user wrote: a wildcard or date math.
     */
    private static boolean isUnresolved(String expression) {
        return Regex.isSimpleMatchPattern(expression) || Metadata.ALL.equals(expression) || expression.startsWith("<");
    }
}

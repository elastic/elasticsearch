/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.plan.logical;

import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.tree.Source;

import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

import static org.elasticsearch.xpack.esql.expression.NamedExpressions.mergeOutputAttributes;

/**
 * Turns each parent row into one row per nested object, repeating the parent columns. A parent without objects keeps one row
 * with null child columns, as {@code MV_EXPAND} does. Subclasses say where the objects are.
 */
public abstract class AbstractNestedExpand extends UnaryPlan implements SortAgnostic, DocPreserving {
    protected final List<Attribute> expanded;
    protected final List<String> paths;

    private volatile List<Attribute> output;

    protected AbstractNestedExpand(Source source, LogicalPlan child, List<Attribute> expanded, List<String> paths) {
        super(source, child);
        this.expanded = List.copyOf(expanded);
        this.paths = List.copyOf(paths);
    }

    /** One column per child field, named by its full path. */
    public List<Attribute> expanded() {
        return expanded;
    }

    /** Each child field's path relative to the nested object. */
    public List<String> paths() {
        return paths;
    }

    /** This expansion with other child columns. */
    public abstract AbstractNestedExpand with(List<Attribute> newExpanded, List<String> newPaths);

    /** Whether the expansion puts its child columns in the place of {@code attribute}. */
    protected abstract boolean replaces(Attribute attribute);

    /**
     * Where the command must run. It fills the error for a plan that puts the command after one that runs on the
     * coordinator, such as {@code NESTED_EXPAND must run on the data nodes, so it cannot follow [LIMIT 2]}.
     */
    public abstract String mustRunWhere();

    @Override
    public List<Attribute> output() {
        if (output == null) {
            List<Attribute> result = new ArrayList<>();
            for (Attribute attribute : child().output()) {
                if (replaces(attribute) == false) {
                    result.add(attribute);
                }
            }
            output = mergeOutputAttributes(expanded, result);
        }
        return output;
    }

    @Override
    public boolean skipTelemetry() {
        // Unadvertised. A FeatureMetric would change the _xpack/usage shape; add one before advertising the command.
        return true;
    }

    @Override
    public int hashCode() {
        return Objects.hash(super.hashCode(), expanded, paths);
    }

    @Override
    public boolean equals(Object obj) {
        if (super.equals(obj) == false) {
            return false;
        }
        AbstractNestedExpand other = (AbstractNestedExpand) obj;
        return expanded.equals(other.expanded) && paths.equals(other.paths);
    }
}

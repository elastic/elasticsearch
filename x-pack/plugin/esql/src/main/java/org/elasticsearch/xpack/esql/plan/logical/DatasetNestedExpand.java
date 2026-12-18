/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.plan.logical;

import org.elasticsearch.TransportVersion;
import org.elasticsearch.common.io.stream.NamedWriteableRegistry;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.xpack.esql.common.Failure;
import org.elasticsearch.xpack.esql.common.Failures;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.AttributeSet;
import org.elasticsearch.xpack.esql.core.expression.DatasetNestedAttribute;
import org.elasticsearch.xpack.esql.core.tree.NodeInfo;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.datasources.DatasetExpansionChain;
import org.elasticsearch.xpack.esql.datasources.DatasetFieldSerialization;
import org.elasticsearch.xpack.esql.datasources.spi.DatasetField;
import org.elasticsearch.xpack.esql.io.stream.PlanStreamInput;
import org.elasticsearch.xpack.esql.plan.logical.inference.InferencePlan;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

import static org.elasticsearch.xpack.esql.common.Failure.fail;

/**
 * {@code NESTED_EXPAND} of a dataset's list of structs, whose objects are the elements of a list in the parent row. It reads
 * that list's column and replaces it. It stays a separate step until the last rule of the local physical optimizer moves it
 * into the dataset's scan. The coordinator refuses an expansion that rule could not move, with
 * {@link #checkPlan}.
 */
public final class DatasetNestedExpand extends AbstractNestedExpand {
    public static final TransportVersion VERSION = TransportVersion.fromName("esql_dataset_nested_expand");
    public static final NamedWriteableRegistry.Entry ENTRY = new NamedWriteableRegistry.Entry(
        LogicalPlan.class,
        "DatasetNestedExpand",
        DatasetNestedExpand::readFrom
    );

    private final DatasetNestedAttribute column;

    public DatasetNestedExpand(
        Source source,
        LogicalPlan child,
        DatasetNestedAttribute column,
        List<Attribute> expanded,
        List<String> paths
    ) {
        super(source, child, expanded, paths);
        this.column = column;
    }

    /** The column to expand, a list of structs whose elements become the rows. */
    public DatasetNestedAttribute column() {
        return column;
    }

    @Override
    public DatasetNestedExpand with(List<Attribute> newExpanded, List<String> newPaths) {
        return new DatasetNestedExpand(source(), child(), column, newExpanded, newPaths);
    }

    @Override
    public DatasetNestedExpand replaceChild(LogicalPlan newChild) {
        return new DatasetNestedExpand(source(), newChild, column, expanded, paths);
    }

    @Override
    protected NodeInfo<DatasetNestedExpand> info() {
        return NodeInfo.create(this, DatasetNestedExpand::new, child(), column, expanded, paths);
    }

    @Override
    public boolean expressionsResolved() {
        return column.resolved();
    }

    @Override
    protected AttributeSet computeReferences() {
        return column.references();
    }

    @Override
    protected boolean replaces(Attribute attribute) {
        return attribute.semanticEquals(column);
    }

    /** Only the dataset's scan reads the elements, so the expansion stays with the scan. */
    @Override
    public String mustRunWhere() {
        return "where the dataset is read";
    }

    /**
     * Refuses each expansion of a dataset's column in {@code plan} that could not move into the dataset's scan, saying why,
     * and each command after an expansion that no test runs over a dataset: {@code COMPLETION} and {@code RERANK}.
     * <p>
     * The rows the query needs come from a limit just above each expansion, so this checks the whole plan, not one node. It
     * runs only on the coordinator: a data node's plan is the coordinator's plan, optimized again.
     */
    public static void checkPlan(LogicalPlan plan, Failures failures) {
        if (plan instanceof DatasetNestedExpand expand) {
            failures.add(whyNot(expand, DatasetExpansionChain.ALL_ROWS));
        }
        plan.forEachDown(parent -> {
            if (parent instanceof InferencePlan<?> inference) {
                List<DatasetNestedExpand> below = inference.child().collect(DatasetNestedExpand.class);
                if (below.isEmpty() == false) {
                    failures.add(
                        fail(
                            inference,
                            "[{}] after [{}] over a dataset is not supported yet",
                            inference.sourceText(),
                            below.getFirst().sourceText()
                        )
                    );
                }
            }
            for (LogicalPlan child : parent.children()) {
                if (child instanceof DatasetNestedExpand expand) {
                    long needed = parent instanceof Limit limit
                        ? DatasetExpansionChain.limitRows(limit.limit())
                        : DatasetExpansionChain.ALL_ROWS;
                    failures.add(whyNot(expand, needed));
                }
            }
        });
    }

    @Nullable
    private static Failure whyNot(DatasetNestedExpand expand, long needed) {
        // No dataset is left below, as after LIMIT 0, so there is no move to check
        if (expand.child().anyMatch(ExternalRelation.class::isInstance) == false) {
            return null;
        }
        return DatasetExpansionChain.check(
            expand,
            expand.column(),
            expand.expanded(),
            expand.paths(),
            expand.child(),
            needed,
            DatasetExpansionChain::step
        );
    }

    /**
     * The column is written as the reference it extends, and its field and field path next to it, so that a reference to the
     * column elsewhere in the plan reads back as the same attribute. The column and the child columns that are themselves
     * lists or maps are rebuilt with their fields from the column's field, under the ids they were written with.
     */
    private static DatasetNestedExpand readFrom(StreamInput in) throws IOException {
        Source source = Source.readFrom((PlanStreamInput) in);
        LogicalPlan child = in.readNamedWriteable(LogicalPlan.class);
        Attribute reference = in.readNamedWriteable(Attribute.class);
        DatasetField field = DatasetFieldSerialization.readFrom(in);
        String fieldPath = in.readString();
        List<Attribute> expanded = in.readNamedWriteableCollectionAsList(Attribute.class);
        List<String> paths = in.readStringCollectionAsList();
        DatasetNestedAttribute column = new DatasetNestedAttribute(
            reference.source(),
            reference.qualifier(),
            reference.name(),
            field,
            fieldPath,
            reference.nullable(),
            reference.id(),
            reference.synthetic()
        );
        if (expanded.size() != paths.size()) {
            throw new IOException("NESTED_EXPAND has [" + expanded.size() + "] child columns and [" + paths.size() + "] paths");
        }
        List<Attribute> rebuilt = new ArrayList<>(expanded.size());
        for (int i = 0; i < expanded.size(); i++) {
            rebuilt.add(withField(column, expanded.get(i), paths.get(i)));
        }
        return new DatasetNestedExpand(source, child, column, rebuilt, paths);
    }

    /**
     * The child column at {@code path} as the analyzer made it: a list or a map below the element carries its field. A path
     * two fields share has no field; its column is the unsupported one the analyzer made, read back as it was written.
     */
    private static Attribute withField(DatasetNestedAttribute column, Attribute attribute, String path) {
        DatasetField field = column.childField(path);
        if (field == null) {
            return attribute;
        }
        return switch (field.kind()) {
            case VALUE, STRUCT -> attribute;
            case LIST, MAP -> column.attributeOf(attribute.source(), attribute.name(), path, field).withId(attribute.id());
        };
    }

    /** Reject older peers before writing the expansion. */
    private static void checkVersion(StreamOutput out) throws IOException {
        if (out.getTransportVersion().supports(VERSION) == false) {
            throw new IOException("NESTED_EXPAND requires dataset nested expansion transport support");
        }
    }

    @Override
    public void writeTo(StreamOutput out) throws IOException {
        checkVersion(out);
        Source.EMPTY.writeTo(out);
        out.writeNamedWriteable(child());
        out.writeNamedWriteable(column);
        DatasetFieldSerialization.writeTo(out, column.field());
        out.writeString(column.fieldPath());
        out.writeNamedWriteableCollection(expanded);
        out.writeStringCollection(paths);
    }

    @Override
    public String getWriteableName() {
        return ENTRY.name;
    }

    @Override
    public int hashCode() {
        return Objects.hash(super.hashCode(), column);
    }

    @Override
    public boolean equals(Object obj) {
        return super.equals(obj) && column.equals(((DatasetNestedExpand) obj).column);
    }
}

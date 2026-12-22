/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */
package org.elasticsearch.xpack.esql.plan.logical;

import org.apache.lucene.util.BytesRef;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BlockUtils;
import org.elasticsearch.compute.data.ElementType;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.Releasables;
import org.elasticsearch.xpack.esql.analysis.ColumnDescription;
import org.elasticsearch.xpack.esql.approximation.ApproximationColumns;
import org.elasticsearch.xpack.esql.capabilities.TelemetryAware;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.NameId;
import org.elasticsearch.xpack.esql.core.expression.ReferenceAttribute;
import org.elasticsearch.xpack.esql.core.tree.NodeInfo;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.plan.logical.local.LocalRelation;
import org.elasticsearch.xpack.esql.plan.logical.local.LocalSupplier;
import org.elasticsearch.xpack.esql.planner.PlannerUtils;

import java.io.IOException;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

/**
 * {@code DESCRIBE} returns one row per column of its input: what the column is, where it comes from,
 * and what the mappings say about it.
 * <p>
 * Analysis describes its input and replaces the node with a {@link LocalRelation} once the whole query
 * is verified, so the input is verified like any other query. It reads no data, so it costs
 * a field caps call and works after any command. Unlike {@code LIMIT 0}, the result is a table that the rest of
 * the query can filter, and it carries the semantics that field caps reports and ES|QL otherwise drops.
 * The node never escapes the coordinator.
 */
public class Describe extends UnaryPlan implements TelemetryAware {

    private static final List<Column> COLUMNS = List.of(
        new Column("name", DataType.KEYWORD),
        new Column("type", DataType.KEYWORD),
        new Column("role", DataType.KEYWORD),
        new Column("field", DataType.KEYWORD),
        new Column("origin", DataType.KEYWORD),
        new Column("metric_type", DataType.KEYWORD),
        new Column("unit", DataType.KEYWORD),
        new Column("interval", DataType.KEYWORD),
        new Column("time_zone", DataType.KEYWORD),
        new Column("description", DataType.KEYWORD),
        new Column("original_types", DataType.KEYWORD),
        new Column("suggested_cast", DataType.KEYWORD),
        new Column("approximation.type", DataType.KEYWORD),
        new Column("approximation.column", DataType.KEYWORD)
    );

    private record Column(String name, DataType type) {}

    private final List<Attribute> output;
    @Nullable
    private final Map<NameId, ColumnDescription> descriptions;

    public Describe(Source source, LogicalPlan child) {
        this(source, child, COLUMNS.stream().map(c -> (Attribute) new ReferenceAttribute(source, null, c.name(), c.type())).toList(), null);
    }

    public Describe(Source source, LogicalPlan child, List<Attribute> output, @Nullable Map<NameId, ColumnDescription> descriptions) {
        super(source, child);
        this.output = output;
        this.descriptions = descriptions;
    }

    /**
     * The description of each column of the child, keyed by attribute id, once analysis collected them.
     */
    @Nullable
    public Map<NameId, ColumnDescription> descriptions() {
        return descriptions;
    }

    public Describe withDescriptions(Map<NameId, ColumnDescription> newDescriptions) {
        return new Describe(source(), child(), output, newDescriptions);
    }

    @Override
    public List<Attribute> output() {
        return output;
    }

    @Override
    public Describe replaceChild(LogicalPlan newChild) {
        return new Describe(source(), newChild, output, descriptions);
    }

    @Override
    public boolean expressionsResolved() {
        return true;
    }

    @Override
    protected NodeInfo<Describe> info() {
        return NodeInfo.create(this, Describe::new, child(), output, descriptions);
    }

    @Override
    public String telemetryLabel() {
        return "DESCRIBE";
    }

    /**
     * Whether the result of {@code plan} is a {@code DESCRIBE}, possibly followed by commands on its rows. Such a query reads
     * no data, so it is not approximated.
     */
    public static boolean isDescribe(LogicalPlan plan) {
        while (plan instanceof UnaryPlan unary && plan instanceof Describe == false) {
            plan = unary.child();
        }
        return plan instanceof Describe;
    }

    /**
     * The table that describes the child: a row per column of the child, then a row per column of {@code approximation},
     * the columns that approximation adds to the child's output. A column of the child with the name of an approximation
     * column is left out: the approximation column shadows it.
     */
    public LocalRelation table(List<Attribute> approximation) {
        Set<String> approximationNames = new HashSet<>();
        for (Attribute column : approximation) {
            approximationNames.add(column.name());
        }
        List<Object[]> rows = new ArrayList<>();
        for (Attribute column : child().output()) {
            if (column.synthetic() || approximationNames.contains(column.name())) {
                continue;
            }
            ColumnDescription description = descriptions.get(column.id());
            Object[] row = row(column);
            row[index("role")] = description.role() == null ? null : description.role().label();
            row[index("field")] = description.field();
            row[index("origin")] = description.origin();
            row[index("metric_type")] = description.metricType();
            row[index("unit")] = description.units();
            row[index("interval")] = description.interval();
            row[index("time_zone")] = description.timeZone();
            row[index("description")] = description.descriptions();
            row[index("original_types")] = description.originalTypes();
            row[index("suggested_cast")] = description.suggestedCast();
            rows.add(row);
        }
        for (Attribute column : approximation) {
            ApproximationColumns.Approximation reports = ApproximationColumns.approximation(column);
            assert reports != null : column;
            Object[] row = row(column);
            row[index("origin")] = "approximation";
            row[index("approximation.type")] = reports.type();
            row[index("approximation.column")] = reports.column();
            rows.add(row);
        }
        ElementType[] elementTypes = new ElementType[COLUMNS.size()];
        Block.Builder[] builders = new Block.Builder[COLUMNS.size()];
        try {
            for (int i = 0; i < builders.length; i++) {
                elementTypes[i] = COLUMNS.get(i).type() == DataType.BOOLEAN ? ElementType.BOOLEAN : ElementType.BYTES_REF;
                builders[i] = elementTypes[i].newBlockBuilder(rows.size(), PlannerUtils.NON_BREAKING_BLOCK_FACTORY);
            }
            for (Object[] row : rows) {
                for (int i = 0; i < row.length; i++) {
                    append(builders[i], row[i], elementTypes[i]);
                }
            }
            Block[] blocks = new Block[builders.length];
            for (int i = 0; i < builders.length; i++) {
                blocks[i] = builders[i].build();
            }
            return new LocalRelation(source(), output, LocalSupplier.of(new Page(rows.size(), blocks)));
        } finally {
            Releasables.closeExpectNoException(builders);
        }
    }

    private static Object[] row(Attribute column) {
        Object[] row = new Object[COLUMNS.size()];
        row[index("name")] = column.name();
        row[index("type")] = column.resultType().outputType();
        return row;
    }

    private static int index(String column) {
        for (int i = 0; i < COLUMNS.size(); i++) {
            if (COLUMNS.get(i).name().equals(column)) {
                return i;
            }
        }
        throw new IllegalArgumentException("no DESCRIBE column [" + column + "]");
    }

    /**
     * Appends a value, or a list of values as one multi-valued position.
     */
    private static void append(Block.Builder builder, @Nullable Object value, ElementType type) {
        if (value instanceof List<?> values && values.size() > 1) {
            builder.beginPositionEntry();
            for (Object v : values) {
                BlockUtils.appendValue(builder, toBytesRef(v), type);
            }
            builder.endPositionEntry();
        } else if (value instanceof List<?> values) {
            BlockUtils.appendValue(builder, values.isEmpty() ? null : toBytesRef(values.get(0)), type);
        } else {
            BlockUtils.appendValue(builder, toBytesRef(value), type);
        }
    }

    private static Object toBytesRef(@Nullable Object value) {
        return value instanceof String s ? new BytesRef(s) : value;
    }

    @Override
    public int hashCode() {
        return Objects.hash(super.hashCode(), output, descriptions);
    }

    @Override
    public boolean equals(Object obj) {
        return super.equals(obj)
            && Objects.equals(output, ((Describe) obj).output)
            && Objects.equals(descriptions, ((Describe) obj).descriptions);
    }

    @Override
    public void writeTo(StreamOutput out) throws IOException {
        throw new UnsupportedOperationException("doesn't escape the coordinator node");
    }

    @Override
    public String getWriteableName() {
        throw new UnsupportedOperationException("doesn't escape the coordinator node");
    }

}

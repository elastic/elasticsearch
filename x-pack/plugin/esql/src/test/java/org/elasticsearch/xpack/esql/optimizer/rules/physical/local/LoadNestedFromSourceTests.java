/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.optimizer.rules.physical.local;

import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.common.Failures;
import org.elasticsearch.xpack.esql.core.expression.Alias;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.FieldAttribute;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.expression.NamedExpression;
import org.elasticsearch.xpack.esql.core.expression.ReferenceAttribute;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.type.NestedCarrierField;
import org.elasticsearch.xpack.esql.optimizer.PhysicalVerifier;
import org.elasticsearch.xpack.esql.plan.logical.local.EmptyLocalSupplier;
import org.elasticsearch.xpack.esql.plan.physical.EsQueryExec;
import org.elasticsearch.xpack.esql.plan.physical.EvalExec;
import org.elasticsearch.xpack.esql.plan.physical.ExternalSourceExec;
import org.elasticsearch.xpack.esql.plan.physical.LocalSourceExec;
import org.elasticsearch.xpack.esql.plan.physical.LookupJoinExec;
import org.elasticsearch.xpack.esql.plan.physical.NestedExpandExec;
import org.elasticsearch.xpack.esql.plan.physical.PhysicalPlan;
import org.elasticsearch.xpack.esql.plan.physical.ProjectExec;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.elasticsearch.xpack.esql.EsqlTestUtils.as;
import static org.elasticsearch.xpack.esql.core.type.NestedCarrierField.Role.COUNTS;
import static org.elasticsearch.xpack.esql.core.type.NestedCarrierField.Role.ELEMENTS;
import static org.elasticsearch.xpack.esql.core.type.NestedCarrierField.Role.VALUES;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasItem;
import static org.hamcrest.Matchers.not;

/**
 * What the nested-read rule keeps through the plan below a {@code NESTED_EXPAND}: the index's {@code _doc}, or a dataset's
 * element columns, carried through every projection, evaluation and lookup join between the scan and the expansion.
 */
public class LoadNestedFromSourceTests extends ESTestCase {

    private static final Attribute DOC = new FieldAttribute(Source.EMPTY, EsQueryExec.DOC_ID_FIELD.getName(), EsQueryExec.DOC_ID_FIELD);
    private static final Attribute ID = new ReferenceAttribute(Source.EMPTY, null, "id", DataType.LONG);
    private static final Attribute SKU = new ReferenceAttribute(Source.EMPTY, null, "items.sku", DataType.KEYWORD);

    /** A projection below the expansion that drops {@code _doc} keeps it. */
    public void testIndexProjectionKeepsDoc() {
        PhysicalPlan plan = expand(new ProjectExec(Source.EMPTY, index(), List.of(ID)));
        ProjectExec project = as(as(apply(plan), NestedExpandExec.class).child(), ProjectExec.class);
        assertThat(project.output(), equalTo(List.of(ID, DOC)));
    }

    /** A projection whose own column is named {@code _doc} keeps the index's under a name of its own. */
    public void testIndexDocUnderAnotherNameBesideAColumnNamedDoc() {
        Alias named = new Alias(Source.EMPTY, EsQueryExec.DOC_ID_FIELD.getName(), new Literal(Source.EMPTY, 1L, DataType.LONG));
        PhysicalPlan eval = new EvalExec(Source.EMPTY, index(), List.of(named));
        PhysicalPlan plan = expand(new ProjectExec(Source.EMPTY, eval, List.of(ID, named.toAttribute())));
        ProjectExec project = as(as(apply(plan), NestedExpandExec.class).child(), ProjectExec.class);
        List<? extends NamedExpression> projections = project.projections();
        assertThat(projections.size(), equalTo(3));
        Alias carried = as(projections.get(2), Alias.class);
        assertThat(carried.name(), equalTo("$$nested_expand$_doc"));
        // The evaluation's column replaced _doc by name, so it was carried below it under the same name
        assertThat(as(carried.child(), Attribute.class).name(), equalTo("$$nested_expand$_doc"));
        assertTrue(EsQueryExec.isDocAttribute(as(carried.child(), Attribute.class)));
    }

    /** A lookup join below the expansion keeps {@code _doc} through its left side. */
    public void testIndexDocThroughALookupJoin() {
        PhysicalPlan left = new ProjectExec(Source.EMPTY, index(), List.of(ID));
        LocalSourceExec lookup = new LocalSourceExec(Source.EMPTY, List.of(ID), EmptyLocalSupplier.EMPTY);
        PhysicalPlan join = new LookupJoinExec(Source.EMPTY, left, lookup, List.of(ID), List.of(ID), List.of(), null);
        LookupJoinExec kept = as(as(apply(expand(join)), NestedExpandExec.class).child(), LookupJoinExec.class);
        assertThat(kept.output(), hasItem(DOC));
        assertThat(kept.left().output(), equalTo(List.of(ID, DOC)));
    }

    /** A plan whose scan has no {@code _doc} to keep is left as it is. */
    public void testNoDocLeavesThePlan() {
        LocalSourceExec source = new LocalSourceExec(Source.EMPTY, List.of(ID), EmptyLocalSupplier.EMPTY);
        PhysicalPlan plan = expand(new ProjectExec(Source.EMPTY, source, List.of(ID)));
        assertThat(apply(plan), equalTo(plan));
        assertThat(as(plan, NestedExpandExec.class).child().output(), not(hasItem(DOC)));
    }

    /**
     * Over a dataset, the scan is asked for the element columns of the collection: the element counts, then a values and
     * a counts column per leaf, after its own columns. The projection between keeps them, the expansion reads them and
     * leaves them out of its output.
     */
    public void testDatasetScanAddsElementColumnsThroughAProjection() {
        PhysicalPlan plan = expand(new ProjectExec(Source.EMPTY, dataset(), List.of(ID)));
        NestedExpandExec expand = as(apply(plan), NestedExpandExec.class);
        ExternalSourceExec scan = as(as(expand.child(), ProjectExec.class).child(), ExternalSourceExec.class);
        List<NestedCarrierField> carried = elementColumns(scan.output());
        assertThat(scan.output().getFirst(), equalTo(ID));
        assertThat(carried.stream().map(NestedCarrierField::role).toList(), equalTo(List.of(ELEMENTS, VALUES, COUNTS)));
        assertThat(
            carried.stream().map(NestedCarrierField::getDataType).toList(),
            equalTo(List.of(DataType.INTEGER, DataType.KEYWORD, DataType.INTEGER))
        );
        assertThat(carried.get(1).leaf(), equalTo("sku"));
        assertThat(expand.child().output().size(), equalTo(4));
        assertThat(expand.output(), equalTo(List.of(ID, SKU)));
        assertThat(expand.references().size(), equalTo(3));
    }

    /** An evaluation and a lookup join between the scan and the expansion keep the element columns too. */
    public void testDatasetElementColumnsThroughAnEvalAndALookupJoin() {
        Alias one = new Alias(Source.EMPTY, "one", new Literal(Source.EMPTY, 1L, DataType.LONG));
        PhysicalPlan left = new ProjectExec(
            Source.EMPTY,
            new EvalExec(Source.EMPTY, dataset(), List.of(one)),
            List.of(ID, one.toAttribute())
        );
        LocalSourceExec lookup = new LocalSourceExec(Source.EMPTY, List.of(ID), EmptyLocalSupplier.EMPTY);
        PhysicalPlan join = new LookupJoinExec(Source.EMPTY, left, lookup, List.of(ID), List.of(ID), List.of(), null);
        NestedExpandExec expand = as(apply(expand(join)), NestedExpandExec.class);
        assertThat(elementColumns(expand.child().output()).size(), equalTo(3));
        assertThat(elementColumns(expand.output()), equalTo(List.of()));
    }

    /**
     * Two expansions, of two collections: the scan carries the element columns of both, and the lower expansion passes
     * the upper one's through as it passes any column.
     */
    public void testDatasetTwoExpansionsEachKeepTheirOwn() {
        Attribute name = new ReferenceAttribute(Source.EMPTY, null, "parts.name", DataType.KEYWORD);
        PhysicalPlan lower = expand(new ProjectExec(Source.EMPTY, dataset(), List.of(ID)));
        PhysicalPlan plan = new NestedExpandExec(Source.EMPTY, lower, "parts", List.of(name), List.of("name"));
        NestedExpandExec upper = as(new LoadNestedFromSource().apply(plan), NestedExpandExec.class);
        NestedExpandExec kept = as(upper.child(), NestedExpandExec.class);
        ExternalSourceExec scan = as(as(kept.child(), ProjectExec.class).child(), ExternalSourceExec.class);
        assertThat(
            elementColumns(scan.output()).stream().map(NestedCarrierField::path).distinct().toList(),
            equalTo(List.of("parts", "items"))
        );
        assertThat(elementColumns(kept.output()).stream().map(NestedCarrierField::path).distinct().toList(), equalTo(List.of("parts")));
        assertThat(elementColumns(upper.output()), equalTo(List.of()));
    }

    /** A leaf of a type the reader cannot read is still asked for, at that type, so the reader answers it with nulls. */
    public void testDatasetUnsupportedLeaf() {
        Attribute variant = new ReferenceAttribute(Source.EMPTY, null, "items.v", DataType.UNSUPPORTED);
        PhysicalPlan plan = new NestedExpandExec(Source.EMPTY, dataset(), "items", List.of(variant), List.of("v"));
        ExternalSourceExec scan = as(as(apply(plan), NestedExpandExec.class).child(), ExternalSourceExec.class);
        assertThat(elementColumns(scan.output()).get(1).getDataType(), equalTo(DataType.UNSUPPORTED));
    }

    /**
     * The local plan check: an expansion left with neither {@code _doc} nor its element columns, below a command this
     * rule cannot see through, fails verification rather than planning. The same expansion once the rule kept the element
     * columns passes.
     */
    public void testVerifierRefusesAnExpansionWithNothingToRead() {
        LocalSourceExec source = new LocalSourceExec(Source.EMPTY, List.of(ID), EmptyLocalSupplier.EMPTY);
        PhysicalPlan unread = expand(source);
        Failures failures = PhysicalVerifier.LOCAL_INSTANCE.verify(unread, unread.output());
        assertThat(failures.toString(), containsString("cannot read the nested values of its rows"));

        PhysicalPlan read = apply(expand(dataset()));
        assertThat(PhysicalVerifier.LOCAL_INSTANCE.verify(read, read.output()).hasFailures(), equalTo(false));
    }

    /** Applied to a plan that already carries the element columns, the rule finds them by collection and adds none. */
    public void testDatasetRuleIsIdempotent() {
        PhysicalPlan once = apply(expand(new ProjectExec(Source.EMPTY, dataset(), List.of(ID))));
        assertThat(apply(once), equalTo(once));
    }

    /** The element columns take names no column of the plan has, whatever the query's own columns are called. */
    public void testDatasetElementColumnNamesAvoidTheQuerysColumns() {
        PhysicalPlan first = apply(expand(dataset()));
        List<String> names = elementColumnNames(as(first, NestedExpandExec.class).child().output());
        List<Attribute> taken = new ArrayList<>(List.of(ID));
        for (String name : names) {
            taken.add(new ReferenceAttribute(Source.EMPTY, null, name, DataType.KEYWORD));
        }
        ExternalSourceExec crowded = new ExternalSourceExec(
            Source.EMPTY,
            "s3://bucket/data.parquet",
            "file",
            taken,
            Map.of(),
            Map.of(),
            null,
            null
        );
        PhysicalPlan second = apply(expand(crowded));
        List<String> renamed = elementColumnNames(as(second, NestedExpandExec.class).child().output());
        assertThat(renamed.size(), equalTo(3));
        for (String name : renamed) {
            assertThat(names, not(hasItem(name)));
        }
    }

    private static List<String> elementColumnNames(List<Attribute> attributes) {
        return attributes.stream().filter(a -> NestedCarrierField.of(a) != null).map(Attribute::name).toList();
    }

    private static ExternalSourceExec dataset() {
        return new ExternalSourceExec(Source.EMPTY, "s3://bucket/data.parquet", "file", List.of(ID), Map.of(), Map.of(), null, null);
    }

    private static List<NestedCarrierField> elementColumns(List<Attribute> attributes) {
        return attributes.stream()
            .filter(a -> a instanceof FieldAttribute field && field.field() instanceof NestedCarrierField)
            .map(a -> (NestedCarrierField) ((FieldAttribute) a).field())
            .toList();
    }

    private static LocalSourceExec index() {
        return new LocalSourceExec(Source.EMPTY, List.of(ID, DOC), EmptyLocalSupplier.EMPTY);
    }

    private static NestedExpandExec expand(PhysicalPlan child) {
        return new NestedExpandExec(Source.EMPTY, child, "items", List.of(SKU), List.of("sku"));
    }

    private static PhysicalPlan apply(PhysicalPlan plan) {
        return new LoadNestedFromSource().apply(plan);
    }
}

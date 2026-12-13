/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.plan.logical;

import org.elasticsearch.common.io.stream.BytesStreamOutput;
import org.elasticsearch.test.TransportVersionUtils;
import org.elasticsearch.xpack.esql.SerializationTestUtils;
import org.elasticsearch.xpack.esql.action.EsqlCapabilities;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.FieldAttribute;
import org.elasticsearch.xpack.esql.core.expression.ReferenceAttribute;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.UnionTypeEsField;
import org.elasticsearch.xpack.esql.expression.function.fulltext.Match;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;

import static org.elasticsearch.xpack.esql.analysis.AnalyzerNestedExpandTests.nestedAnalyzer;
import static org.elasticsearch.xpack.esql.expression.function.ReferenceAttributeTestUtils.randomReferenceAttribute;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.instanceOf;

/** Only a bound {@link NestedExpand} is serialized, and it is read back without the name the user wrote. */
public class NestedExpandSerializationTests extends AbstractLogicalPlanSerializationTests<NestedExpand> {
    @Override
    protected NestedExpand createTestInstance() {
        Source source = randomSource();
        LogicalPlan child = randomChild(0);
        int size = between(0, 3);
        return new NestedExpand(source, child, null, randomAlphaOfLength(5), randomExpanded(size), randomExpanded(size), randomPaths(size));
    }

    @Override
    protected NestedExpand mutateInstance(NestedExpand instance) throws IOException {
        LogicalPlan child = instance.child();
        String path = instance.path();
        List<Attribute> expanded = instance.expanded();
        List<Attribute> sources = instance.sources();
        List<String> paths = instance.paths();
        int size = paths.size();
        switch (size == 0 ? between(0, 2) : between(0, 5)) {
            case 0 -> child = randomValueOtherThan(child, () -> randomChild(0));
            case 1 -> path = randomValueOtherThan(path, () -> randomAlphaOfLength(5));
            case 2 -> {
                expanded = randomExpanded(size + 1);
                sources = randomExpanded(size + 1);
                paths = randomPaths(size + 1);
            }
            case 3 -> expanded = randomValueOtherThan(expanded, () -> randomExpanded(size));
            case 4 -> paths = randomValueOtherThan(paths, () -> randomPaths(size));
            case 5 -> sources = randomValueOtherThan(sources, () -> randomExpanded(size));
            default -> throw new UnsupportedOperationException();
        }
        return new NestedExpand(instance.source(), child, null, path, expanded, sources, paths);
    }

    @Override
    protected boolean alwaysEmptySource() {
        return true;
    }

    public void testWriteToRefusesNodesWithoutNestedExpand() throws IOException {
        try (BytesStreamOutput out = new BytesStreamOutput()) {
            out.setTransportVersion(TransportVersionUtils.randomVersionNotSupporting(NestedExpand.VERSION));
            IOException e = expectThrows(IOException.class, () -> createTestInstance().writeTo(out));
            assertThat(e.getMessage(), containsString("NESTED_EXPAND requires nested expansion transport support"));
        }
    }

    public void testRoundTripsChildrenTheTypesOfTwoIndicesMerged() throws IOException {
        SerializationTestUtils.assertSerialization(analyzedExpand("FROM ne_types | NESTED_EXPAND items | KEEP items.small | LIMIT 10"));
    }

    public void testRoundTripsTheSourceFieldsOfTheExpandedColumns() throws IOException {
        NestedExpand expand = analyzedExpand("FROM ne_text | NESTED_EXPAND items | LIMIT 10");
        assertThat(expand.sources(), hasSize(expand.expanded().size()));
        assertThat(expand.sources().getFirst(), instanceOf(FieldAttribute.class));
        SerializationTestUtils.assertSerialization(expand);
    }

    public void testRoundTripsAChildTheExpansionConverts() throws IOException {
        NestedExpand expand = analyzedExpand("FROM ne_types | NESTED_EXPAND items | EVAL x = TO_LONG(items.v) | KEEP x | LIMIT 10");
        Attribute converted = expand.expanded().stream().filter(a -> a.name().contains("converted_to")).findFirst().orElseThrow();
        assertThat(((FieldAttribute) converted).field(), instanceOf(UnionTypeEsField.class));
        SerializationTestUtils.assertSerialization(expand);
    }

    public void testRoundTripsATextChildColumnWithItsAnalyzer() throws IOException {
        assumeTrue("NESTED_EXPAND is snapshot-only", EsqlCapabilities.Cap.NESTED_EXPAND.isEnabled());
        LogicalPlan plan = nestedAnalyzer(NestedExpand.VERSION).query(
            "FROM ne_text | NESTED_EXPAND items | WHERE MATCH(items.note, \"a\") | KEEP items.note | LIMIT 10"
        );
        Filter filter = plan.collect(Filter.class).getFirst();
        Match match = (Match) filter.condition();
        assertThat(match.field(), instanceOf(ReferenceAttribute.class));
        assertThat(((ReferenceAttribute) match.field()).valuesAnalyzer(), equalTo("standard"));
        SerializationTestUtils.assertSerialization(plan);
    }

    public static NestedExpand analyzedExpand(String query) {
        assumeTrue("NESTED_EXPAND is snapshot-only", EsqlCapabilities.Cap.NESTED_EXPAND.isEnabled());
        List<NestedExpand> found = new ArrayList<>();
        nestedAnalyzer(NestedExpand.VERSION).query(query).forEachDown(NestedExpand.class, found::add);
        return found.getFirst();
    }

    private static List<Attribute> randomExpanded(int size) {
        List<Attribute> expanded = new ArrayList<>(size);
        for (int i = 0; i < size; i++) {
            expanded.add(randomReferenceAttribute(false));
        }
        return expanded;
    }

    private static List<String> randomPaths(int size) {
        List<String> paths = new ArrayList<>(size);
        for (int i = 0; i < size; i++) {
            paths.add(randomAlphaOfLength(4));
        }
        return paths;
    }
}

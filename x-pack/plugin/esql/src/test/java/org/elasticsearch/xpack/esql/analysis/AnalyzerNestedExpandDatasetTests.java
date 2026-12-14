/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.analysis;

import org.elasticsearch.Build;
import org.elasticsearch.TransportVersion;
import org.elasticsearch.xpack.esql.TestAnalyzer;
import org.elasticsearch.xpack.esql.VerificationException;
import org.elasticsearch.xpack.esql.VersionMode;
import org.elasticsearch.xpack.esql.action.EsqlCapabilities;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.expression.ReferenceAttribute;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.type.NestedField;
import org.elasticsearch.xpack.esql.datasources.DeclaredReadSpec;
import org.elasticsearch.xpack.esql.datasources.ExternalSourceMetadata;
import org.elasticsearch.xpack.esql.datasources.ExternalSourceResolution;
import org.elasticsearch.xpack.esql.datasources.ExternalSourceResolver;
import org.elasticsearch.xpack.esql.datasources.ExternalSourceSpec;
import org.elasticsearch.xpack.esql.datasources.spi.DatasetField;
import org.elasticsearch.xpack.esql.datasources.spi.FileList;
import org.elasticsearch.xpack.esql.expression.function.scalar.nested.NestedPredicate;
import org.elasticsearch.xpack.esql.io.stream.PlanStreamOutput;
import org.elasticsearch.xpack.esql.plan.logical.ExternalRelation;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.NestedExpand;
import org.elasticsearch.xpack.esql.plan.logical.UnresolvedExternalRelation;
import org.elasticsearch.xpack.esql.plan.logical.UnresolvedRelation;
import org.hamcrest.Matcher;
import org.junit.Before;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.elasticsearch.xpack.esql.EsqlTestUtils.TEST_PARSER;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.withDefaultLimitWarning;
import static org.elasticsearch.xpack.esql.SerializationTestUtils.serializeDeserialize;
import static org.elasticsearch.xpack.esql.core.type.DataType.DOUBLE;
import static org.elasticsearch.xpack.esql.core.type.DataType.KEYWORD;
import static org.elasticsearch.xpack.esql.core.type.DataType.LONG;
import static org.elasticsearch.xpack.esql.core.type.DataType.UNSUPPORTED;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.everyItem;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.startsWith;

/**
 * {@code NESTED_EXPAND} and {@code NESTED_ANY} over a dataset's list column, through the analyzer. The scope a dataset gets for a
 * named list column is attached and removed again inside the analyzer, so these cases check what a query sees: the messages, and
 * a plan that carries no scope and serializes. Every {@code FROM ds} reads a dataset with {@code id}, {@code price}, a list
 * {@code items} whose elements hold {@code sku}, {@code qty}, a struct {@code dims} with {@code w} and a list {@code parts}, and a
 * list {@code blob} whose elements are not described. {@code FROM ds_renamed} reads the same columns with {@code items} declared
 * under another name in the files, and {@code FROM ds_clash} adds a column named like the nested scope. The indices are those of
 * {@link AnalyzerNestedExpandTests}.
 */
public class AnalyzerNestedExpandDatasetTests extends AnalyzerTestCase {
    private static final String PATH = "s3://bucket/ds.parquet";
    private static final List<DatasetField> SCHEMA = List.of(
        DatasetField.value("id", KEYWORD, false),
        DatasetField.value("price", DOUBLE, true),
        list(
            "items",
            DatasetField.value("sku", KEYWORD, true),
            DatasetField.value("qty", LONG, true),
            DatasetField.value("dims.w", DOUBLE, true),
            DatasetField.value("parts", UNSUPPORTED, true)
        ),
        list("blob")
    );

    public AnalyzerNestedExpandDatasetTests(VersionMode versionMode) {
        super(versionMode);
    }

    @Before
    public void requireCapabilities() {
        assumeTrue("NESTED_EXPAND is snapshot-only", EsqlCapabilities.Cap.NESTED_EXPAND.isEnabled());
        assumeTrue("requires dataset-in-FROM support", EsqlCapabilities.Cap.DATASET_IN_FROM_COMMAND.isEnabled());
    }

    @Override
    protected List<String> filteredWarnings() {
        return withDefaultLimitWarning(super.filteredWarnings());
    }

    /** Binding a dataset's list column is not built yet, and says so rather than failing in code built for indices. */
    public void testExpandIsNotSupportedYet() {
        assertError("FROM ds | NESTED_EXPAND items", "NESTED_EXPAND cannot read [items]: nested fields of a dataset are not supported yet");
        assertError(
            "FROM ds METADATA _file.path | KEEP * | NESTED_EXPAND items",
            "NESTED_EXPAND cannot read [items]: nested fields of a dataset are not supported yet"
        );
        assertError(
            "FROM ds | INLINE STATS n = COUNT(*) BY id | NESTED_EXPAND items",
            "NESTED_EXPAND cannot read [items]: nested fields of a dataset are not supported yet"
        );
    }

    /** {@code DROP} leaves the scope, which is synthetic, so the expansion is still refused as not built. */
    public void testExpandAfterDropUnderUnmappedFields() {
        for (UnmappedResolution unmapped : UnmappedResolution.values()) {
            VerificationException e = expectThrows(
                VerificationException.class,
                () -> analyze(datasetAnalyzer().unmappedResolution(unmapped), "FROM ds | DROP items | NESTED_EXPAND items")
            );
            assertThat(
                unmapped.toString(),
                e.getMessage(),
                containsString("NESTED_EXPAND cannot read [items]: nested fields of a dataset are not supported yet")
            );
        }
    }

    public void testUndescribedElementsNameTheWidthSetting() {
        assertError(
            "FROM ds | NESTED_EXPAND blob",
            "NESTED_EXPAND cannot read [blob]: its element fields are not known: it is not a list of objects, "
                + "or its objects have more fields than [schema_max_fields] allows"
        );
    }

    public void testDeclaredRenameIsRefusedAtAnalysis() {
        assertError(
            "FROM ds_renamed | NESTED_EXPAND items",
            "NESTED_EXPAND cannot read [items]: the dataset maps it to another column, which NESTED_EXPAND cannot follow yet"
        );
    }

    public void testColumnWithATypeIsNotNested() {
        assertError("FROM ds | NESTED_EXPAND price", "NESTED_EXPAND requires a mapped nested field, not [price]");
    }

    public void testColumnNamedLikeTheScopeIsRefused() {
        assertError("FROM ds_clash | NESTED_EXPAND items", "column [$$nested_scope.x] conflicts with the nested scope");
    }

    public void testNestedAnyIsNotSupportedYet() {
        assumeTrue("NESTED_ANY is snapshot-only", Build.current().isSnapshot());
        assertError(
            "FROM ds | WHERE NESTED_ANY(items.sku == \"a\") | NESTED_EXPAND items",
            "NESTED_ANY cannot read [items.sku]: nested fields of a dataset are not supported yet"
        );
        assertError(
            "FROM ds | WHERE NESTED_ANY(items, items.sku == \"a\") | NESTED_EXPAND items",
            "NESTED_ANY cannot read [items]: nested fields of a dataset are not supported yet"
        );
    }

    /** Without {@code NESTED_EXPAND} no scope is attached, so the name is an ordinary column, or none. */
    public void testNestedAnyWithoutExpandSeesNoScope() {
        assumeTrue("NESTED_ANY is snapshot-only", Build.current().isSnapshot());
        assertError("FROM ds | WHERE NESTED_ANY(items.sku == \"a\")", "Unknown column [items.sku]");
        assertError("FROM ds | WHERE NESTED_ANY(items, items.sku == \"a\")", "Unknown column [items.sku]");
    }

    /** A query without a nested command plans the dataset's columns as it always has: same names, types, order and ids. */
    public void testNoNestedCommandLeavesTheRelationUntouched() {
        for (String query : List.of("FROM ds | KEEP *", "FROM ds | WHERE price > 1")) {
            LogicalPlan plan = analyze(datasetAnalyzer(), query);
            ExternalRelation relation = relation(plan);
            List<Attribute> expected = Analyzer.datasetFieldsAsAttributes(Source.EMPTY, SCHEMA);
            assertThat(query, names(relation.output()), equalTo(names(expected)));
            assertThat(query, relation.output().stream().map(Attribute::dataType).toList(), equalTo(types(expected)));
            assertThat(query, relation.output(), everyItem(instanceOf(ReferenceAttribute.class)));
            assertThat(
                query,
                plan.output().stream().map(Attribute::id).toList(),
                equalTo(relation.output().stream().map(Attribute::id).toList())
            );
        }
    }

    /**
     * The expansion binds in the index branch, and the dataset in the other branch still gets the scope of the column of that
     * name. The analyzed plan carries none of it, in the relation or above.
     */
    public void testScopeIsRemovedFromTheAnalyzedPlan() {
        for (String query : List.of(
            "FROM ds, (FROM ne | NESTED_EXPAND items | KEEP id, items.sku)",
            "FROM ds, (FROM ne | NESTED_EXPAND items | KEEP id, items.sku) | KEEP *",
            "FROM ds, (FROM ne | NESTED_EXPAND items | KEEP id, items.sku) | DROP price",
            "FROM ds, (FROM ne | NESTED_EXPAND items | KEEP id, items.sku) | RENAME price AS p"
        )) {
            LogicalPlan plan = analyze(datasetAnalyzer(), query);
            plan.forEachDown(node -> assertThat(query, names(node.output()), everyItem(not(startsWith(NestedField.PREFIX)))));
            assertThat(query, names(relation(plan).output()), equalTo(names(Analyzer.datasetFieldsAsAttributes(Source.EMPTY, SCHEMA))));
        }
    }

    /** The analyzed relation crosses the wire, and the scan it becomes reads no scope. */
    public void testAnalyzedRelationSerializes() {
        ExternalRelation relation = relation(analyze(datasetAnalyzer(), "FROM ds, (FROM ne | NESTED_EXPAND items | KEEP id, items.sku)"));
        LogicalPlan copy = serializeDeserialize(
            relation,
            PlanStreamOutput::writeNamedWriteable,
            in -> in.readNamedWriteable(LogicalPlan.class)
        );
        assertThat(names(copy.output()), equalTo(names(relation.output())));
        assertThat(names(relation.toPhysicalExec().output()), everyItem(not(startsWith(NestedField.PREFIX))));
    }

    /** A pruned union branch held the only expansion: the remaining dataset carries no scope and serializes. */
    public void testPrunedBranchLeavesNoScope() {
        LogicalPlan plan = analyze(datasetAnalyzer().addRemoteMissingIndex(), "FROM ds, (FROM remote:missingIndex | NESTED_EXPAND items)");
        assertTrue(plan.anyMatch(NestedExpand.class::isInstance) == false);
        ExternalRelation relation = relation(plan);
        assertThat(names(relation.output()), equalTo(names(Analyzer.datasetFieldsAsAttributes(Source.EMPTY, SCHEMA))));
        serializeDeserialize(relation, PlanStreamOutput::writeNamedWriteable, in -> in.readNamedWriteable(LogicalPlan.class));
    }

    private TestAnalyzer datasetAnalyzer() {
        Map<ExternalSourceSpec, ExternalSourceResolution.ResolvedSource> sources = new HashMap<>();
        sources.put(spec("ds"), resolved(SCHEMA, DeclaredReadSpec.NONE));
        sources.put(spec("ds_renamed"), resolved(SCHEMA, DeclaredReadSpec.of(Map.of("items", "items_in_file"))));
        List<DatasetField> clash = new ArrayList<>(SCHEMA);
        clash.add(DatasetField.value("$$nested_scope.x", KEYWORD, true));
        sources.put(spec("ds_clash"), resolved(clash, DeclaredReadSpec.NONE));
        // NESTED_ANY and NESTED_EXPAND are each gated on a version of their own
        TransportVersion floor = NestedPredicate.VERSION.supports(NestedExpand.VERSION) ? NestedPredicate.VERSION : NestedExpand.VERSION;
        return AnalyzerNestedExpandTests.nestedAnalyzer(minimumVersionAtLeast(floor))
            .externalSourceResolution(new ExternalSourceResolution(sources));
    }

    /** {@code query} with each {@code FROM ds*} read as that dataset, analyzed. */
    private static LogicalPlan analyze(TestAnalyzer analyzer, String query) {
        LogicalPlan plan = TEST_PARSER.parseQuery(query).transformUp(UnresolvedRelation.class, r -> {
            String name = r.indexPattern().indexPattern();
            if (name.startsWith("ds") == false) {
                return r;
            }
            return new UnresolvedExternalRelation(r.source(), Literal.keyword(r.source(), PATH), config(name), r.metadataFields(), name);
        });
        return analyzer.buildAnalyzer().analyze(plan);
    }

    private void assertError(String query, String message) {
        assertError(datasetAnalyzer(), query, containsString(message));
    }

    private static void assertError(TestAnalyzer analyzer, String query, Matcher<String> message) {
        VerificationException e = expectThrows(VerificationException.class, () -> analyze(analyzer, query));
        assertThat(e.getMessage(), message);
    }

    private static ExternalSourceSpec spec(String dataset) {
        return new ExternalSourceSpec(PATH, config(dataset));
    }

    private static Map<String, Object> config(String dataset) {
        return Map.of("format", "parquet", ExternalSourceResolver.DATASET_CONTEXT_KEY, Map.of("dataset", dataset));
    }

    private static ExternalSourceResolution.ResolvedSource resolved(List<DatasetField> schema, DeclaredReadSpec spec) {
        ExternalSourceMetadata metadata = new ExternalSourceMetadata() {
            @Override
            public String location() {
                return PATH;
            }

            @Override
            public List<DatasetField> schema() {
                return schema;
            }

            @Override
            public String sourceType() {
                return "parquet";
            }
        };
        return new ExternalSourceResolution.ResolvedSource(metadata, FileList.UNRESOLVED, Map.of(), spec);
    }

    private static DatasetField list(String name, DatasetField... children) {
        Map<String, DatasetField> byName = new HashMap<>();
        for (DatasetField child : children) {
            byName.put(child.name(), child);
        }
        return new DatasetField(name, UNSUPPORTED, true, byName);
    }

    private static ExternalRelation relation(LogicalPlan plan) {
        List<ExternalRelation> relations = new ArrayList<>();
        plan.forEachDown(ExternalRelation.class, relations::add);
        assertThat(relations, hasSize(1));
        return relations.getFirst();
    }

    private static List<String> names(List<Attribute> attributes) {
        return attributes.stream().map(Attribute::name).toList();
    }

    private static List<DataType> types(List<Attribute> attributes) {
        return attributes.stream().map(Attribute::dataType).toList();
    }
}

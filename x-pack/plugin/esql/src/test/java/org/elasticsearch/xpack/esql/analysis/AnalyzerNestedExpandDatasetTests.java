/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.analysis;

import org.elasticsearch.Build;
import org.elasticsearch.TransportVersion;
import org.elasticsearch.test.TransportVersionUtils;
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
import org.elasticsearch.xpack.esql.datasources.spi.SimpleSourceMetadata;
import org.elasticsearch.xpack.esql.expression.function.scalar.nested.NestedPredicate;
import org.elasticsearch.xpack.esql.io.stream.PlanStreamOutput;
import org.elasticsearch.xpack.esql.optimizer.LogicalPlanOptimizer;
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
import static org.elasticsearch.xpack.esql.EsqlTestUtils.unboundLogicalOptimizerContext;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.withDefaultLimitWarning;
import static org.elasticsearch.xpack.esql.SerializationTestUtils.serializeDeserialize;
import static org.elasticsearch.xpack.esql.core.type.DataType.DATETIME;
import static org.elasticsearch.xpack.esql.core.type.DataType.DATE_NANOS;
import static org.elasticsearch.xpack.esql.core.type.DataType.DOUBLE;
import static org.elasticsearch.xpack.esql.core.type.DataType.KEYWORD;
import static org.elasticsearch.xpack.esql.core.type.DataType.LONG;
import static org.elasticsearch.xpack.esql.core.type.DataType.UNSUPPORTED;
import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.everyItem;
import static org.hamcrest.Matchers.hasItem;
import static org.hamcrest.Matchers.hasItems;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.notNullValue;
import static org.hamcrest.Matchers.sameInstance;
import static org.hamcrest.Matchers.startsWith;

/**
 * {@code NESTED_EXPAND} and {@code NESTED_ANY} over a dataset's list column, through the analyzer. The scope a dataset gets for a
 * named list column is attached and removed again inside the analyzer, so these cases check what a query sees: the messages, and
 * a plan that carries no scope and serializes. Every {@code FROM ds} reads a dataset with {@code id}, {@code price}, a list
 * {@code items} whose elements hold {@code sku}, {@code qty}, a struct {@code dims} with {@code w} and a list {@code parts}, and a
 * list {@code blob} whose elements are not described. {@code FROM ds_renamed} reads the same columns with {@code items} declared
 * under another name in the files, {@code FROM ds_clash} adds a column named like the nested scope, and {@code FROM ds_ms},
 * {@code FROM ds_ns} and {@code FROM ds_kw} hold only a list {@code items} whose elements have one field, typed so that a union
 * with another of them or with {@code ds} needs a cast or has no common type. The indices are those of
 * {@link AnalyzerNestedExpandTests}.
 */
public class AnalyzerNestedExpandDatasetTests extends AnalyzerTestCase {
    private static final TransportVersion COLLECTION = TransportVersion.fromName("esql_nested_expand_collection");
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
        list("blob"),
        list("events", DatasetField.value("start", KEYWORD, true))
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

    /** The expansion reads the relation's own list column, and its children become ordinary columns of their element types. */
    public void testBindsTheCollectionColumn() {
        LogicalPlan plan = analyze(datasetAnalyzer(), "FROM ds | NESTED_EXPAND items");
        NestedExpand expand = expand(plan);
        assertThat(expand.path(), equalTo("items"));
        assertThat(expand.collection(), notNullValue());
        assertThat(expand.collection().id(), equalTo(column(relation(plan).output(), "items").id()));
        assertThat(names(expand.expanded()), contains("items.dims.w", "items.parts", "items.qty", "items.sku"));
        assertThat(expand.paths(), contains("dims.w", "parts", "qty", "sku"));
        assertThat(types(expand.expanded()), contains(DOUBLE, UNSUPPORTED, LONG, KEYWORD));
        assertThat(expand.expanded(), everyItem(instanceOf(ReferenceAttribute.class)));
        assertThat(expand.expanded().stream().map(Attribute::synthetic).toList(), everyItem(is(false)));
        AnalyzerNestedExpandTests.assertConsistent(plan);
    }

    /** As an index's nested field, the list column is not a column after the expansion, and no scope is left in the plan. */
    public void testOutputHasNoCollectionColumn() {
        LogicalPlan plan = analyze(datasetAnalyzer(), "FROM ds | NESTED_EXPAND items");
        assertThat(
            names(plan.output()),
            contains("id", "price", "blob", "events", "items.dims.w", "items.parts", "items.qty", "items.sku")
        );
        plan.forEachDown(node -> assertThat(names(node.output()), everyItem(not(startsWith(NestedField.PREFIX)))));
        LogicalPlan kept = analyze(datasetAnalyzer(), "FROM ds | NESTED_EXPAND items | KEEP *");
        assertThat(names(kept.output()), equalTo(names(plan.output())));
    }

    /** A projection before the expansion and the scan's metadata leave the list column, so it still binds. */
    public void testBindsAfterProjections() {
        for (String query : List.of(
            "FROM ds | KEEP * | NESTED_EXPAND items",
            "FROM ds METADATA _file.path | KEEP * | NESTED_EXPAND items",
            "FROM ds | DROP id | NESTED_EXPAND items | KEEP items.sku",
            "FROM ds | RENAME id AS x | NESTED_EXPAND items | KEEP x, items.sku"
        )) {
            LogicalPlan plan = analyze(datasetAnalyzer(), query);
            assertThat(query, expand(plan).collection(), notNullValue());
            AnalyzerNestedExpandTests.assertConsistent(plan);
        }
        LogicalPlan renamed = analyze(datasetAnalyzer(), "FROM ds | RENAME id AS x | NESTED_EXPAND items | KEEP x, items.sku");
        assertThat(names(renamed.output()), contains("x", "items.sku"));
    }

    /**
     * The queries an index answers with an error give the same error, at the same place, over a dataset. The two fixtures have
     * different columns, so the suggestions of an unknown-column message are left out of the comparison.
     */
    public void testSameErrorsAsAnIndex() {
        List<String> differences = new ArrayList<>();
        for (String tail : List.of(
            "NESTED_EXPAND items | KEEP items",
            "NESTED_EXPAND items | DROP items",
            "NESTED_EXPAND items | KEEP id, items",
            "KEEP id | NESTED_EXPAND items",
            "EVAL items = 1 | NESTED_EXPAND items",
            "RENAME id AS items | NESTED_EXPAND items",
            "STATS c = COUNT(*) BY id | NESTED_EXPAND items",
            "INLINE STATS c = COUNT(*) BY id | NESTED_EXPAND items",
            "NESTED_EXPAND items | NESTED_EXPAND items",
            "NESTED_EXPAND missing",
            "NESTED_EXPAND items.sku",
            "KEEP items.sku",
            "WHERE items.sku == \"a\" | NESTED_EXPAND items"
        )) {
            String index = withoutSuggestions(
                expectThrows(
                    VerificationException.class,
                    () -> AnalyzerNestedExpandTests.nestedAnalyzer(minimumVersionAtLeast(NestedExpand.VERSION)).query("FROM ne | " + tail)
                ).getMessage()
            );
            String dataset = withoutSuggestions(
                expectThrows(VerificationException.class, () -> analyze(datasetAnalyzer(), "FROM ds | " + tail)).getMessage()
            );
            if (dataset.equals(index) == false) {
                differences.add(tail + "\n  index:   " + index + "\n  dataset: " + dataset);
            }
        }
        assertThat(String.join("\n", differences), differences, empty());
    }

    private static String withoutSuggestions(String message) {
        return message.replaceAll(", did you mean (any of )?\\[[^]]*]\\?", "");
    }

    public void testColumnNamedLikeTheCollection() {
        assertError(
            "FROM ds | EVAL items = 1 | NESTED_EXPAND items",
            "1:42: NESTED_EXPAND cannot use [items]: a column of that name replaces it here"
        );
        assertError(
            "FROM ds | RENAME id AS items | NESTED_EXPAND items",
            "1:46: NESTED_EXPAND cannot use [items]: a column of that name replaces it here"
        );
    }

    /** A projection that names its columns leaves the scope out, so the command's target is an unknown column, as for an index. */
    public void testScopeBelowAProjectionIsUnknown() {
        assertError("FROM ds | KEEP id | NESTED_EXPAND items", "1:35: Unknown column [items]");
        assertError("FROM ds | STATS c = COUNT(*) BY id | NESTED_EXPAND items", "1:52: Unknown column [items]");
    }

    /**
     * Another column took the list column's name, so that is said before anything about the list column: that its elements are
     * not described, that the files name it otherwise, or that an older node cannot read it.
     */
    public void testColumnNamedLikeTheCollectionIsSaidFirst() {
        assertError(
            "FROM ds | EVAL blob = 1 | NESTED_EXPAND blob",
            "1:41: NESTED_EXPAND cannot use [blob]: a column of that name replaces it here"
        );
        assertError(
            "FROM ds_renamed | EVAL items = 1 | NESTED_EXPAND items",
            "1:50: NESTED_EXPAND cannot use [items]: a column of that name replaces it here"
        );
        TransportVersion beforeCollection = TransportVersionUtils.getPreviousVersion(COLLECTION);
        assumeTrue("the collection column is newer than the expansion", beforeCollection.supports(NestedExpand.VERSION));
        TestAnalyzer older = AnalyzerNestedExpandTests.nestedAnalyzer(beforeCollection)
            .externalSourceResolution(new ExternalSourceResolution(sources()));
        assertError(
            older,
            "FROM ds | EVAL items = 1 | NESTED_EXPAND items",
            containsString("1:42: NESTED_EXPAND cannot use [items]: a column of that name replaces it here")
        );
    }

    /** The list column was dropped, so there are no elements to read: the name is unknown, under every unmapped-fields mode. */
    public void testDroppedCollectionIsUnknown() {
        assertError("FROM ds | DROP items | NESTED_EXPAND items", "1:38: Unknown column [items]");
        for (UnmappedResolution unmapped : UnmappedResolution.values()) {
            VerificationException e = expectThrows(
                VerificationException.class,
                () -> analyze(datasetAnalyzer().unmappedResolution(unmapped), "FROM ds | DROP items | NESTED_EXPAND items")
            );
            assertThat(unmapped.toString(), e.getMessage(), containsString("Unknown column [items]"));
        }
    }

    /**
     * The list column is gone, so its name is unknown before anything else is said about it: that its elements are not described,
     * that the files name it otherwise, or that an older node cannot read it.
     */
    public void testDroppedCollectionIsUnknownFirst() {
        assertError("FROM ds | DROP blob | NESTED_EXPAND blob", "1:37: Unknown column [blob]");
        assertError("FROM ds_renamed | DROP items | NESTED_EXPAND items", "1:46: Unknown column [items]");
        TransportVersion beforeCollection = TransportVersionUtils.getPreviousVersion(COLLECTION);
        assumeTrue("the collection column is newer than the expansion", beforeCollection.supports(NestedExpand.VERSION));
        TestAnalyzer older = AnalyzerNestedExpandTests.nestedAnalyzer(beforeCollection)
            .externalSourceResolution(new ExternalSourceResolution(sources()));
        assertError(older, "FROM ds | DROP items | NESTED_EXPAND items", containsString("1:38: Unknown column [items]"));
    }

    /** A rename makes another column of the list, which is not the one the scope describes: neither name expands. */
    public void testRenamedCollectionIsNotExpanded() {
        assertError("FROM ds | RENAME items AS i | NESTED_EXPAND items", "1:45: Unknown column [items]");
        assertError("FROM ds | RENAME items AS i | NESTED_EXPAND i", "1:45: NESTED_EXPAND requires a mapped nested field, not [i]");
    }

    /** {@code KEEP items} keeps the list column but not its scope, as {@code KEEP} keeps no synthetic column. */
    public void testKeptCollectionIsNotNested() {
        assertError("FROM ds | KEEP id, items | NESTED_EXPAND items", "1:42: NESTED_EXPAND requires a mapped nested field, not [items]");
    }

    public void testOlderNode() {
        TransportVersion beforeCollection = TransportVersionUtils.getPreviousVersion(COLLECTION);
        assumeTrue("the collection column is newer than the expansion", beforeCollection.supports(NestedExpand.VERSION));
        TestAnalyzer analyzer = AnalyzerNestedExpandTests.nestedAnalyzer(beforeCollection)
            .externalSourceResolution(new ExternalSourceResolution(sources()));
        assertError(
            analyzer,
            "FROM ds | NESTED_EXPAND items",
            containsString("1:25: NESTED_EXPAND requires all nodes to support nested expansion")
        );
        // The index's expansion has no collection column, so the same nodes still run it
        assertTrue(
            AnalyzerNestedExpandTests.nestedAnalyzer(beforeCollection)
                .query("FROM ne | NESTED_EXPAND items")
                .anyMatch(NestedExpand.class::isInstance)
        );
    }

    /** The second list keeps its scope after the first expands, so it expands in turn, and each leaves its own column. */
    public void testSiblingCollection() {
        LogicalPlan plan = analyze(datasetAnalyzer(), "FROM ds | NESTED_EXPAND items | NESTED_EXPAND events");
        NestedExpand events = expand(plan);
        assertThat(events.path(), equalTo("events"));
        assertThat(names(events.expanded()), contains("events.start"));
        assertThat(events.collection().name(), equalTo("events"));
        NestedExpand items = expand(events.child());
        assertThat(items.collection().name(), equalTo("items"));
        assertThat(names(plan.output()), hasItems("id", "items.sku", "events.start"));
        assertThat(names(plan.output()), not(hasItems("items")));
        assertThat(names(plan.output()), not(hasItems("events")));
        AnalyzerNestedExpandTests.assertConsistent(plan);
    }

    /**
     * A list inside the element is an unsupported column after the expansion, not a second nesting level: it cannot be expanded,
     * and like any unsupported column it reads as null when kept. An unsupported field of the elements need not be a list, so
     * alone it is refused as any field of the elements is, as an index refuses one that is not nested.
     */
    public void testListInsideTheElementIsNotExpanded() {
        assertError(
            "FROM ds | NESTED_EXPAND items | NESTED_EXPAND items.parts",
            "1:47: NESTED_EXPAND requires a mapped nested field, not [items.parts]"
        );
        assertError("FROM ds | NESTED_EXPAND items.parts", "1:25: NESTED_EXPAND requires a mapped nested field, not [items.parts]");
        LogicalPlan plan = analyze(datasetAnalyzer(), "FROM ds | NESTED_EXPAND items | KEEP id, items.parts");
        assertThat(names(plan.output()), contains("id", "items.parts"));
        assertThat(types(plan.output()), contains(KEYWORD, UNSUPPORTED));
    }

    /** A dataset is never the right side of a LOOKUP JOIN, so its list column after one is the driving rows' and binds. */
    public void testCollectionOfTheDrivingDatasetAfterALookupJoin() {
        NestedExpand expand = expand(analyze(datasetAnalyzer(), "FROM ds | LOOKUP JOIN ne_lookup_note ON id | NESTED_EXPAND items"));
        assertThat(expand.collection().name(), equalTo("items"));
        assertThat(names(expand.expanded()), contains("items.dims.w", "items.parts", "items.qty", "items.sku"));
    }

    /** A union's output holds the list column but not its scope, as for an index. */
    public void testExpansionAfterSubqueryIsRejected() {
        assertError(
            "FROM ds, (FROM ds | WHERE id == \"1\") | NESTED_EXPAND items",
            "NESTED_EXPAND requires a mapped nested field, not [items]"
        );
    }

    public void testExpansionInSubqueryBinds() {
        LogicalPlan plan = analyze(datasetAnalyzer(), "FROM ne, (FROM ds | NESTED_EXPAND items | KEEP id, items.sku)");
        assertThat(expand(plan).collection().name(), equalTo("items"));
        AnalyzerNestedExpandTests.assertConsistentOnceAligned(plan);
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
        assertError("FROM ds_clash | NESTED_EXPAND items", "1:31: column [$$nested_scope.x] conflicts with the nested scope");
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

    /** {@code NESTED_ANY} gives the list column its scope as {@code NESTED_EXPAND} does, so it is refused the same way alone. */
    public void testNestedAnyAloneIsNotSupportedYet() {
        assumeTrue("NESTED_ANY is snapshot-only", Build.current().isSnapshot());
        assertError(
            "FROM ds | WHERE NESTED_ANY(items.sku == \"a\")",
            "1:28: NESTED_ANY cannot read [items.sku]: nested fields of a dataset are not supported yet"
        );
        assertError(
            "FROM ds | WHERE NESTED_ANY(items, items.sku == \"a\")",
            "1:28: NESTED_ANY cannot read [items]: nested fields of a dataset are not supported yet"
        );
    }

    /**
     * A query without a nested command plans the dataset's columns as it always has. The relation is handed to the analyzer
     * already resolved, so its columns are known: it must come out as the same instance, with the same attributes and ids. A scope
     * attached and stripped again would leave a rebuilt relation.
     */
    public void testNoNestedCommandLeavesTheRelationUntouched() {
        for (String query : List.of("FROM ds | KEEP *", "FROM ds | WHERE price > 1")) {
            ExternalRelation given = resolvedRelation();
            LogicalPlan plan = datasetAnalyzer().buildAnalyzer()
                .analyze(TEST_PARSER.parseQuery(query).transformUp(UnresolvedRelation.class, r -> given));
            ExternalRelation relation = relation(plan);
            assertThat(query, relation, sameInstance(given));
            assertThat(
                query,
                plan.output().stream().map(Attribute::id).toList(),
                equalTo(given.output().stream().map(Attribute::id).toList())
            );
        }
    }

    /**
     * A command reads only the relations below it in its own branch, so a dataset in another branch of a union gets no scope:
     * none can become a column of the union, whether the branches agree on its type, need a cast to a common one, or have none.
     */
    public void testDatasetTheCommandCannotReachGetsNoScope() {
        for (String query : List.of(
            "FROM ds, (FROM ne | NESTED_EXPAND items | KEEP id, items.sku)",
            "FROM ds_ms, (FROM ds_ns | WHERE true), (FROM ne | NESTED_EXPAND items | KEEP id)",
            "FROM ds, (FROM ds_kw | WHERE true), (FROM ne | NESTED_EXPAND items | KEEP id)",
            "FROM ds_kw, (FROM ds | WHERE true), (FROM ne | NESTED_EXPAND items | KEEP id)"
        )) {
            LogicalPlan plan = analyze(datasetAnalyzer(), query);
            AnalyzerNestedExpandTests.assertConsistentOnceAligned(plan);
        }
        // A dataset no command reads is not refused for a column named like the scope
        LogicalPlan clash = analyze(datasetAnalyzer(), "FROM ds_clash, (FROM ne | NESTED_EXPAND items | KEEP id)");
        assertThat(names(clash.output()), hasItem("$$nested_scope.x"));
    }

    /** The expansion binds in the index branch, and the analyzed plan carries no scope, in the relation or above. */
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

    /**
     * The optimizer prunes a relation's unused columns, scope included, except under a union it does not descend into. There
     * only the analyzer's removal keeps the scope from reaching a data node, which cannot read it.
     */
    public void testScopeIsGoneFromTheOptimizedUnionBranch() {
        LogicalPlan optimized = new LogicalPlanOptimizer(unboundLogicalOptimizerContext()).optimize(
            analyze(datasetAnalyzer(), "FROM ne, (FROM ds | NESTED_EXPAND items)")
        );
        ExternalRelation relation = relation(optimized);
        assertThat(names(relation.output()), everyItem(not(startsWith(NestedField.PREFIX))));
        serializeDeserialize(relation, PlanStreamOutput::writeNamedWriteable, in -> in.readNamedWriteable(LogicalPlan.class));
    }

    private TestAnalyzer datasetAnalyzer() {
        // NESTED_ANY and NESTED_EXPAND are each gated on a version of their own, and a dataset's expansion on a third
        TransportVersion floor = NestedPredicate.VERSION.supports(NestedExpand.VERSION) ? NestedPredicate.VERSION : NestedExpand.VERSION;
        floor = floor.supports(COLLECTION) ? floor : COLLECTION;
        return AnalyzerNestedExpandTests.nestedAnalyzer(minimumVersionAtLeast(floor))
            .externalSourceResolution(new ExternalSourceResolution(sources()));
    }

    private static Map<ExternalSourceSpec, ExternalSourceResolution.ResolvedSource> sources() {
        Map<ExternalSourceSpec, ExternalSourceResolution.ResolvedSource> sources = new HashMap<>();
        sources.put(spec("ds"), resolved(SCHEMA, DeclaredReadSpec.NONE));
        sources.put(spec("ds_renamed"), resolved(SCHEMA, DeclaredReadSpec.of(Map.of("items", "items_in_file"))));
        List<DatasetField> clash = new ArrayList<>(SCHEMA);
        clash.add(DatasetField.value("$$nested_scope.x", KEYWORD, true));
        sources.put(spec("ds_clash"), resolved(clash, DeclaredReadSpec.NONE));
        // Datasets whose list elements hold a field typed differently from ds or from each other
        sources.put(spec("ds_ms"), resolved(List.of(list("items", DatasetField.value("ts", DATETIME, true))), DeclaredReadSpec.NONE));
        sources.put(spec("ds_ns"), resolved(List.of(list("items", DatasetField.value("ts", DATE_NANOS, true))), DeclaredReadSpec.NONE));
        sources.put(spec("ds_kw"), resolved(List.of(list("items", DatasetField.value("parts", KEYWORD, true))), DeclaredReadSpec.NONE));
        return sources;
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
        return DatasetField.listOfStructs(name, true, byName);
    }

    private static ExternalRelation resolvedRelation() {
        return new ExternalRelation(
            Source.EMPTY,
            PATH,
            new SimpleSourceMetadata(SCHEMA, "parquet", PATH),
            Analyzer.datasetFieldsAsAttributes(Source.EMPTY, SCHEMA),
            FileList.UNRESOLVED,
            Map.of(),
            "ds",
            List.of(),
            DeclaredReadSpec.NONE
        );
    }

    private static NestedExpand expand(LogicalPlan plan) {
        List<NestedExpand> found = new ArrayList<>();
        plan.forEachDown(NestedExpand.class, found::add);
        assertThat(found, not(empty()));
        return found.getFirst();
    }

    private static Attribute column(List<Attribute> attributes, String name) {
        return attributes.stream().filter(a -> a.name().equals(name)).findFirst().orElseThrow();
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

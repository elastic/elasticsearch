/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.analysis;

import org.elasticsearch.TransportVersion;
import org.elasticsearch.test.TransportVersionUtils;
import org.elasticsearch.xpack.esql.TestAnalyzer;
import org.elasticsearch.xpack.esql.VerificationException;
import org.elasticsearch.xpack.esql.VersionMode;
import org.elasticsearch.xpack.esql.action.EsqlCapabilities;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.DatasetNestedAttribute;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.expression.Nullability;
import org.elasticsearch.xpack.esql.core.expression.ReferenceAttribute;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.datasources.ExternalSourceMetadata;
import org.elasticsearch.xpack.esql.datasources.ExternalSourceResolution;
import org.elasticsearch.xpack.esql.datasources.ExternalSourceResolver;
import org.elasticsearch.xpack.esql.datasources.ExternalSourceSpec;
import org.elasticsearch.xpack.esql.datasources.spi.DatasetField;
import org.elasticsearch.xpack.esql.datasources.spi.FileList;
import org.elasticsearch.xpack.esql.expression.function.scalar.nested.NestedPredicate;
import org.elasticsearch.xpack.esql.plan.logical.BranchIdentity;
import org.elasticsearch.xpack.esql.plan.logical.BranchPlan;
import org.elasticsearch.xpack.esql.plan.logical.DatasetNestedExpand;
import org.elasticsearch.xpack.esql.plan.logical.EsRelation;
import org.elasticsearch.xpack.esql.plan.logical.ExternalRelation;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.NestedExpand;
import org.elasticsearch.xpack.esql.plan.logical.UnresolvedExternalRelation;
import org.elasticsearch.xpack.esql.plan.logical.UnresolvedRelation;
import org.hamcrest.Matcher;
import org.junit.Before;

import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.elasticsearch.xpack.esql.EsqlTestUtils.TEST_PARSER;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.withDefaultLimitWarning;
import static org.elasticsearch.xpack.esql.core.type.DataType.DOUBLE;
import static org.elasticsearch.xpack.esql.core.type.DataType.INTEGER;
import static org.elasticsearch.xpack.esql.core.type.DataType.KEYWORD;
import static org.elasticsearch.xpack.esql.core.type.DataType.LONG;
import static org.elasticsearch.xpack.esql.core.type.DataType.NESTED;
import static org.elasticsearch.xpack.esql.core.type.DataType.UNSUPPORTED;
import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.endsWith;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.everyItem;
import static org.hamcrest.Matchers.hasItem;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.sameInstance;
import static org.hamcrest.Matchers.startsWith;

/**
 * Binding and rejection of {@code NESTED_EXPAND} on a dataset's columns. The indices are those of
 * {@link AnalyzerNestedExpandTests}, and the datasets are:
 * <ul>
 *     <li>{@code v}: a view that is {@code FROM ds}.</li>
 *     <li>{@code ds}: {@code id}; {@code items}, a list of structs with {@code sku}, {@code qty}, a struct {@code dims} with
 *     {@code w}, a list of structs {@code parts} and a map {@code tags}; {@code events}, a list of structs with {@code start};
 *     {@code codes}, a list of values; {@code grid}, a list of lists; {@code attrs}, a map; and {@code odd}, a value of type
 *     {@code unsupported}.</li>
 *     <li>{@code ds_dots}: a list of structs {@code items} that has a struct {@code a} with {@code b} and a field named {@code a.b},
 *     and a column named {@code items.sku}; and a list {@code parts}, whose field equals that of the {@code parts} in the element.</li>
 * </ul>
 */
public class AnalyzerNestedExpandDatasetTests extends AnalyzerTestCase {
    private static final String LOST = "it is not a list of structs, or it comes from a FORK, a JOIN subquery or several sources; "
        + "use NESTED_EXPAND there instead";
    private static final String PATH = "s3://bucket/ds.parquet";
    private static final TransportVersion NESTED_TYPE = TransportVersion.fromName("esql_nested_data_type");
    private static final DatasetField PARTS = parts();
    private static final DatasetField ITEMS = DatasetField.list(
        "items",
        true,
        struct(
            DatasetField.value("sku", KEYWORD, true),
            DatasetField.value("qty", LONG, false),
            struct(DatasetField.value("w", DOUBLE, true)).withName("dims"),
            PARTS,
            DatasetField.map("tags", true, DatasetField.value("k", KEYWORD, false), DatasetField.value("v", LONG, true))
        )
    );
    private static final List<DatasetField> DS = List.of(
        DatasetField.value("id", KEYWORD, false),
        ITEMS,
        DatasetField.list("events", true, struct(DatasetField.value("start", LONG, true))),
        DatasetField.list("codes", true, DatasetField.value("e", LONG, true)),
        DatasetField.list("grid", true, DatasetField.list("e", true, DatasetField.value("e", LONG, true))),
        DatasetField.map("attrs", true, DatasetField.value("k", KEYWORD, false), struct(DatasetField.value("n", LONG, true))),
        DatasetField.value("odd", UNSUPPORTED, true)
    );
    private static final List<DatasetField> DS_DOTS = List.of(
        DatasetField.value("items.sku", INTEGER, true),
        DatasetField.list(
            "items",
            true,
            struct(
                struct(DatasetField.value("b", LONG, true)).withName("a"),
                DatasetField.value("a.b", KEYWORD, true),
                DatasetField.value("sku", KEYWORD, true),
                parts()
            )
        ),
        parts()
    );

    /** One instance of a non-nullable list, used both as a column and inside the element of another. */
    private static final DatasetField SHARED = DatasetField.list("parts", false, struct(DatasetField.value("pn", KEYWORD, false)));
    private static final List<DatasetField> DS_SHARED = List.of(
        DatasetField.value("id", KEYWORD, false),
        DatasetField.list("items", true, struct(DatasetField.value("sku", KEYWORD, true), SHARED)),
        SHARED
    );

    /** A top-level list whose name is the path of a list inside another column. */
    private static final List<DatasetField> DS_COLLIDE = List.of(
        DatasetField.value("id", KEYWORD, false),
        DatasetField.list("items", true, struct(DatasetField.value("sku", KEYWORD, true), parts())),
        DatasetField.list("items.parts", true, struct(DatasetField.value("pn", KEYWORD, true)))
    );

    private static DatasetField parts() {
        return DatasetField.list("parts", true, struct(DatasetField.value("pn", KEYWORD, true)));
    }

    public AnalyzerNestedExpandDatasetTests(VersionMode versionMode) {
        super(versionMode);
    }

    @Before
    public void requireCapabilities() {
        assumeTrue("NESTED_EXPAND needs the nested feature flag", EsqlCapabilities.Cap.NESTED_EXPAND.isEnabled());
        assumeTrue("requires dataset-in-FROM support", EsqlCapabilities.Cap.DATASET_IN_FROM_COMMAND.isEnabled());
    }

    @Override
    protected List<String> filteredWarnings() {
        return withDefaultLimitWarning(super.filteredWarnings());
    }

    /** One column per value, list and map below the element, in name order as for an index; a struct is walked into. */
    public void testBindsElementColumns() {
        LogicalPlan plan = analyze("FROM ds | NESTED_EXPAND items");
        DatasetNestedExpand expand = expand(plan);
        assertThat(names(expand.expanded()), contains("items.dims.w", "items.parts", "items.qty", "items.sku", "items.tags"));
        assertThat(expand.paths(), contains("dims.w", "parts", "qty", "sku", "tags"));
        assertThat(types(expand.expanded()), contains(DOUBLE, NESTED, LONG, KEYWORD, UNSUPPORTED));
        assertThat(expand.expanded().stream().map(Attribute::synthetic).toList(), everyItem(is(false)));
        assertThat(expand.expanded().get(0).getClass(), equalTo(ReferenceAttribute.class));
        assertThat(expand.expanded().get(1), instanceOf(DatasetNestedAttribute.class));
        assertThat(expand.expanded().get(4), instanceOf(DatasetNestedAttribute.class));
        AnalyzerNestedExpandTests.assertConsistent(plan);
    }

    /** A row whose list has no elements is kept, so a field that every element has is still null there. */
    public void testElementColumnsAreNullable() {
        DatasetNestedExpand expand = expand(analyze("FROM ds | NESTED_EXPAND items"));
        assertThat(expand.expanded().stream().map(Attribute::nullable).toList(), everyItem(equalTo(Nullability.TRUE)));
    }

    /**
     * A list of structs is a column of the nested type, as an index's nested parent is, and the result shows it as an unsupported
     * column of nulls. A list of values or of lists, and a map, stay unsupported columns.
     */
    public void testAListOfStructsIsANestedColumnOfNullsInTheResult() {
        LogicalPlan plan = analyze("FROM ds");
        assertThat(types(relation(plan).output()), contains(KEYWORD, NESTED, NESTED, UNSUPPORTED, UNSUPPORTED, UNSUPPORTED, UNSUPPORTED));
        assertThat(names(plan.output()), contains("id", "items", "events", "codes", "grid", "attrs", "odd"));
        assertThat(plan.output().get(1).isAlwaysNull(), is(true));
        assertThat(names(analyze("FROM ds | KEEP items").output()), contains("items"));
        assertThat(names(analyze("FROM ds | KEEP id, events").output()), contains("id", "events"));
    }

    /** The command reads the relation's own list column, which stays a column, as an index's nested parent does. */
    public void testReadsTheListColumnAndKeepsIt() {
        LogicalPlan plan = analyze("FROM ds | NESTED_EXPAND items");
        DatasetNestedExpand expand = expand(plan);
        Attribute items = relation(plan).output().get(1);
        assertThat(expand.column(), sameInstance(items));
        assertThat(expand.column().field(), sameInstance(ITEMS));
        assertThat(expand.references().stream().toList(), contains(items));
        assertThat(expand.output(), hasItem(items));
        assertThat(
            names(plan.output()),
            contains(
                "id",
                "items",
                "events",
                "codes",
                "grid",
                "attrs",
                "odd",
                "items.dims.w",
                "items.parts",
                "items.qty",
                "items.sku",
                "items.tags"
            )
        );
        assertThat(names(analyze("FROM ds | NESTED_EXPAND items | KEEP *").output()), equalTo(names(plan.output())));
        assertThat(names(analyze("FROM ds | NESTED_EXPAND items | KEEP items").output()), contains("items"));
        assertThat(
            names(analyze("FROM ds | NESTED_EXPAND items | DROP items").output()),
            contains("id", "events", "codes", "grid", "attrs", "odd", "items.dims.w", "items.parts", "items.qty", "items.sku", "items.tags")
        );
        for (String tail : List.of("NESTED_EXPAND items | KEEP items", "NESTED_EXPAND items | KEEP id, items, items.sku")) {
            assertThat(
                tail,
                names(analyze("FROM ds | " + tail).output()),
                equalTo(names(nestedAnalyzer().statement("FROM ne | " + tail).output()))
            );
        }
    }

    /** A list of structs is no value, as an index's nested parent is not: the same queries fail with the same words. */
    public void testReadingTheListAsAValueFailsAsForAnIndex() {
        for (String tail : List.of(
            "WHERE items IS NOT NULL",
            "EVAL o = items | NESTED_EXPAND items | WHERE o IS NOT NULL",
            "NESTED_EXPAND items | WHERE items IS NOT NULL",
            "STATS v = VALUES(items)",
            "MV_EXPAND items"
        )) {
            String index = expectThrows(VerificationException.class, () -> nestedAnalyzer().statement("FROM ne | " + tail)).getMessage();
            String dataset = expectThrows(VerificationException.class, () -> analyze("FROM ds | " + tail)).getMessage();
            assertThat(tail, dataset, equalTo(index));
            assertThat(tail, dataset, containsString("] is a nested collection [items]"));
        }
    }

    /** A copy of the list is the list, as for an index, and it keeps the field it was made from. */
    public void testACopyOfTheListIsTheList() {
        LogicalPlan plan = analyze("FROM ds | EVAL c = items | NESTED_EXPAND c | KEEP id, c.sku");
        DatasetNestedExpand expand = expand(plan);
        assertThat(expand.column().name(), equalTo("c"));
        assertThat(expand.column().dataType(), equalTo(NESTED));
        assertThat(expand.column().field(), sameInstance(ITEMS));
        assertThat(names(plan.output()), contains("id", "c.sku"));
        AnalyzerNestedExpandTests.assertConsistent(plan);
        assertThat(names(analyze("FROM ds | EVAL c = items | KEEP id, c").output()), contains("id", "c"));
    }

    /** Whatever name it goes by, a list is expanded once. */
    public void testAListIsExpandedOnce() {
        for (String query : List.of(
            "FROM ds | NESTED_EXPAND items | NESTED_EXPAND items",
            "FROM ds | NESTED_EXPAND items | EVAL c = items | NESTED_EXPAND c",
            "FROM ds | NESTED_EXPAND items | RENAME items AS c | NESTED_EXPAND c",
            "FROM ds | EVAL c = items | NESTED_EXPAND c | NESTED_EXPAND items"
        )) {
            String target = query.substring(query.lastIndexOf(' ') + 1);
            assertError(
                query,
                equalTo(
                    "1:" + (query.lastIndexOf(' ') + 2) + ": NESTED_EXPAND cannot read [" + target + "]: NESTED_EXPAND already expanded it"
                )
            );
        }
    }

    /** An expansion of the list in an {@code IN} subquery is of the subquery's rows, not of those the outer one reads. */
    public void testAnExpansionInAnInSubqueryIsOfOtherRows() {
        LogicalPlan plan = analyze(
            "FROM ds | WHERE id IN (FROM ds | NESTED_EXPAND items | KEEP id) | NESTED_EXPAND items | KEEP id, items.sku"
        );
        assertThat(names(plan.output()), contains("id", "items.sku"));
        assertThat(plan.collect(DatasetNestedExpand.class), hasSize(2));
    }

    /** A read of the list after an expansion of it in an {@code IN} subquery is a read of a list no expansion of these rows made. */
    public void testAReadAfterAnExpansionInAnInSubqueryIsOfAnUnexpandedList() {
        for (String query : List.of(
            "FROM ds | WHERE id IN (FROM ds | NESTED_EXPAND items | KEEP id) | WHERE items IS NOT NULL",
            "FROM ne | WHERE id IN (FROM ne | NESTED_EXPAND items | KEEP id) | WHERE items IS NOT NULL"
        )) {
            assertError(query, equalTo("1:73: [items] is a nested collection [items]; read it with NESTED_EXPAND or NESTED_ANY"));
        }
    }

    /** Where a node does not know the nested type, a list of structs is the unsupported column it is on such a node. */
    public void testAListOfStructsIsUnsupportedWhereANodeDoesNotKnowTheNestedType() {
        LogicalPlan plan = analyze("FROM ds", NestedPredicate.VERSION);
        assertThat(types(relation(plan).output()), everyItem(not(equalTo(NESTED))));
        assertThat(names(plan.output()), contains("id", "items", "events", "codes", "grid", "attrs", "odd"));
        assertThat(plan.output().get(1).dataType(), equalTo(UNSUPPORTED));
        LogicalPlan expanded = analyze("FROM ds | NESTED_EXPAND items", NestedPredicate.VERSION);
        assertThat(expand(expanded).column().field(), sameInstance(ITEMS));
        assertThat(
            names(expanded.output()),
            contains("id", "events", "codes", "grid", "attrs", "odd", "items.dims.w", "items.parts", "items.qty", "items.sku", "items.tags")
        );
    }

    /** These fail for an index as well, at the same place and with the same words. */
    public void testSameErrorsAsAnIndex() {
        for (String tail : List.of(
            "KEEP id | NESTED_EXPAND items",
            "STATS c = COUNT(*) BY id | NESTED_EXPAND items",
            "LOOKUP JOIN ne_lookup ON id | NESTED_EXPAND items",
            "NESTED_EXPAND missing"
        )) {
            String index = withoutSuggestions(
                expectThrows(VerificationException.class, () -> nestedAnalyzer().query("FROM ne | " + tail)).getMessage()
            );
            String dataset = withoutSuggestions(expectThrows(VerificationException.class, () -> analyze("FROM ds | " + tail)).getMessage());
            assertThat(tail, dataset, equalTo(index));
        }
    }

    /** The two sources have different columns, so different ones are suggested for an unknown name. */
    private static String withoutSuggestions(String message) {
        return message.replaceAll(", did you mean (any of )?\\[[^]]*]\\?", "");
    }

    public void testNotAListOfStructs() {
        assertError("FROM ds | NESTED_EXPAND codes", equalTo("1:25: NESTED_EXPAND cannot read [codes]: it is not a list of structs"));
        assertError("FROM ds | NESTED_EXPAND grid", equalTo("1:25: NESTED_EXPAND cannot read [grid]: it is not a list of structs"));
        assertError("FROM ds | NESTED_EXPAND attrs", equalTo("1:25: NESTED_EXPAND cannot read [attrs]: it is not a list of structs"));
        assertError("FROM ds | NESTED_EXPAND odd", equalTo("1:25: NESTED_EXPAND cannot read [odd]: it is not a list of structs"));
        assertError("FROM ds | NESTED_EXPAND id", equalTo("1:25: NESTED_EXPAND cannot read [id]: it is not a list of structs"));
        // A struct is no column itself, but those below it are
        assertError(
            "FROM ds | NESTED_EXPAND items | NESTED_EXPAND items.dims",
            equalTo("1:47: NESTED_EXPAND cannot read [items.dims]: it is not a list of structs")
        );
        // Another column has the name since
        assertError(
            "FROM ds | NESTED_EXPAND items | EVAL items = 1 | NESTED_EXPAND items",
            equalTo("1:64: NESTED_EXPAND cannot read [items]: it is not a list of structs")
        );
    }

    /** A dataset elsewhere in the query does not change what is said about an index's field. */
    public void testIndexFieldBesideADataset() {
        assertError(
            "FROM ne | WHERE id IN (FROM ds | KEEP id) | NESTED_EXPAND id",
            equalTo("1:59: NESTED_EXPAND requires a mapped nested field, not [id]")
        );
        assertError(
            "FROM ne | WHERE id IN (FROM ds | KEEP id) | NESTED_EXPAND items.sku",
            equalTo("1:59: Unknown column [items.sku], did you mean [items]?")
        );
        assertError(
            "FROM ne | WHERE id IN (FROM ds | KEEP id) | NESTED_EXPAND items | NESTED_EXPAND items",
            equalTo("1:81: NESTED_EXPAND requires a mapped nested field, not [items]")
        );
        // A column that is not a field of the index is not the dataset's either
        assertError(
            "FROM ne | WHERE id IN (FROM ds | KEEP id) | EVAL x = 1 | NESTED_EXPAND x",
            equalTo("1:72: NESTED_EXPAND requires a mapped nested field, not [x]")
        );
        assertError(
            "FROM ne | WHERE id IN (FROM ds | KEEP id) | FORK (WHERE id == \"1\") (WHERE id == \"2\") | NESTED_EXPAND id",
            equalTo("1:102: NESTED_EXPAND requires a mapped nested field, not [id]")
        );
    }

    /** An index gets its private nested fields for any NESTED_EXPAND in the query, so they go also when only a dataset has one. */
    public void testPrivateFieldsOfAnIndexBesideADataset() {
        for (String query : List.of(
            "FROM ne | WHERE id IN (FROM ds | NESTED_EXPAND items | KEEP id)",
            "FROM ne, (FROM ds | NESTED_EXPAND items | KEEP id, items.sku)"
        )) {
            List<EsRelation> indices = analyze(query).collect(EsRelation.class);
            assertThat(query, indices, hasSize(1));
            assertThat(query, names(indices.getFirst().output()), not(hasItem(startsWith("$$"))));
        }
    }

    /** The list is a column, so it can be renamed like an index's nested collection, and its elements go by the new name. */
    public void testRenamedList() {
        LogicalPlan plan = analyze("FROM ds | RENAME items AS i | NESTED_EXPAND i | KEEP id, i.sku, i.dims.w");
        DatasetNestedExpand expand = expand(plan);
        assertThat(expand.paths(), contains("dims.w", "parts", "qty", "sku", "tags"));
        assertThat(expand.column().name(), equalTo("i"));
        assertThat(expand.column().field(), sameInstance(ITEMS));
        assertThat(names(plan.output()), contains("id", "i.sku", "i.dims.w"));
        AnalyzerNestedExpandTests.assertConsistent(plan);
        assertError("FROM ds | RENAME items AS i | NESTED_EXPAND items", containsString("1:45: Unknown column [items]"));
    }

    /** The list is found by name in what the commands before leave, as any column is. */
    public void testBindsAfterOtherCommands() {
        for (String commands : List.of(
            "KEEP id, items",
            "DROP events",
            "RENAME id AS x",
            "WHERE id == \"1\"",
            "SORT id | LIMIT 5",
            "LOOKUP JOIN ne_lookup_note ON id"
        )) {
            LogicalPlan plan = analyze("FROM ds | " + commands + " | NESTED_EXPAND items | KEEP items.sku");
            assertThat(commands, expand(plan).column().field(), sameInstance(ITEMS));
            AnalyzerNestedExpandTests.assertConsistent(plan);
        }
    }

    /** A column that takes the list's name is the one the command finds. */
    public void testColumnNamedLikeTheList() {
        assertError(
            "FROM ds | EVAL items = 1 | NESTED_EXPAND items",
            equalTo("1:42: NESTED_EXPAND cannot read [items]: it is not a list of structs")
        );
        assertError(
            "FROM ds | RENAME id AS items | NESTED_EXPAND items",
            equalTo("1:46: NESTED_EXPAND cannot read [items]: it is not a list of structs")
        );
    }

    /** An element column replaces a column that has its name already, as any column a command adds does. */
    public void testElementColumnReplacesAColumnOfItsName() {
        LogicalPlan plan = analyze("FROM ds_dots | NESTED_EXPAND items");
        assertThat(names(plan.output()), contains("items", "parts", "items.a.b", "items.parts", "items.sku"));
        assertThat(plan.output().getLast().dataType(), equalTo(KEYWORD));

        assertThat(
            analyze("FROM ds | EVAL items.sku = 1 | NESTED_EXPAND items | KEEP items.sku").output().getFirst().dataType(),
            equalTo(KEYWORD)
        );
        assertThat(
            nestedAnalyzer().query("FROM ne | EVAL items.sku = 1 | NESTED_EXPAND items | KEEP items.sku").output().getFirst().dataType(),
            equalTo(KEYWORD)
        );
    }

    /** Two fields of the elements that go by one name stop only a query that uses the name. */
    public void testTwoElementFieldsOfOneName() {
        LogicalPlan plan = analyze("FROM ds_dots | NESTED_EXPAND items | KEEP items.a.b, items.sku");
        assertThat(expand(plan).paths(), contains("a.b", "parts", "sku"));
        assertThat(types(plan.output()), contains(UNSUPPORTED, KEYWORD));
        assertError(
            "FROM ds_dots | NESTED_EXPAND items | WHERE items.a.b == \"x\"",
            equalTo("1:44: Cannot use field [items.a.b]: [items] has more than one field of that name")
        );
    }

    public void testTwoLists() {
        LogicalPlan plan = analyze("FROM ds | NESTED_EXPAND items | NESTED_EXPAND events");
        DatasetNestedExpand events = expand(plan);
        assertThat(events.column().name(), equalTo("events"));
        assertThat(names(events.expanded()), contains("events.start"));
        assertThat(expand(events.child()).column().name(), equalTo("items"));
        AnalyzerNestedExpandTests.assertConsistent(plan);
    }

    /**
     * A source may describe two lists with one field instance. Where a list sits is what makes it a second level, not which
     * object describes it.
     */
    public void testTwoListsFromOneFieldInstance() {
        DatasetNestedExpand parts = expand(analyze("FROM ds_shared | NESTED_EXPAND items | NESTED_EXPAND parts"));
        assertThat(names(parts.expanded()), contains("parts.pn"));
    }

    /**
     * A top-level list may be named like the path of a list inside another column. It is still its own column, and a rename
     * leaves it one, so expanding it is not a second level.
     */
    public void testTopLevelListNamedLikeAPathInsideAnother() {
        DatasetNestedExpand p = expand(analyze("FROM ds_collide | RENAME items.parts AS p | NESTED_EXPAND items | NESTED_EXPAND p"));
        assertThat(names(p.expanded()), contains("p.pn"));
    }

    /** A list in the element that looks the same does not make this one a second level. */
    public void testTwoListsWithEqualFields() {
        DatasetNestedExpand parts = expand(analyze("FROM ds_dots | NESTED_EXPAND items | NESTED_EXPAND parts"));
        assertThat(names(parts.expanded()), contains("parts.pn"));
    }

    /** The list keeps the name it has in the element, whatever the column is called, and as for an index it is not expanded. */
    public void testListInsideTheElement() {
        Attribute parts = expand(analyze("FROM ds | RENAME items AS i | NESTED_EXPAND i")).expanded().get(1);
        assertThat(parts.name(), equalTo("i.parts"));
        assertThat(((DatasetNestedAttribute) parts).field(), sameInstance(ITEMS.element().children().get("parts")));

        assertError("FROM ds | NESTED_EXPAND items | NESTED_EXPAND items.parts", equalTo("1:47: NESTED_EXPAND supports one nesting level"));
        assertError(
            "FROM ds | NESTED_EXPAND items | RENAME items.parts AS p | NESTED_EXPAND p",
            equalTo("1:73: NESTED_EXPAND supports one nesting level")
        );
    }

    public void testAfterInlineStats() {
        assertError(
            "FROM ds | INLINE STATS c = COUNT(*) BY id | NESTED_EXPAND items",
            equalTo("1:59: NESTED_EXPAND reads each row's list, so it cannot follow [INLINE STATS c = COUNT(*) BY id]")
        );
    }

    /** Unlike an index's, a dataset's element is a value of the row, so a full-text function can search it. */
    public void testFullTextFunctionOnAnElementColumn() {
        LogicalPlan plan = analyze("FROM ds | NESTED_EXPAND items | WHERE MATCH(items.sku, \"a\") | KEEP id");
        AnalyzerNestedExpandTests.assertConsistent(plan);
    }

    /** A column that several sources or a subquery's result supply has no field, under any name. */
    public void testListThatLostItsField() {
        for (String query : List.of(
            "FROM ds | FORK (WHERE id == \"1\") (WHERE id == \"2\") | NESTED_EXPAND items",
            "FROM ds, (FROM ds | WHERE id == \"1\") | NESTED_EXPAND items",
            "FROM ds, (FROM ds_dots) | NESTED_EXPAND items",
            // The merged column has the type of the branch whose column is supported
            "FROM ds, (FROM ds | EVAL items = \"x\") | NESTED_EXPAND items"
        )) {
            assertError(query, equalTo("1:" + (query.lastIndexOf("items") + 1) + ": NESTED_EXPAND cannot read [items]: " + LOST));
        }
        assertError(
            "FROM ds | FORK (WHERE id == \"1\") (WHERE id == \"2\") | RENAME items AS i | NESTED_EXPAND i",
            equalTo("1:88: NESTED_EXPAND cannot read [i]: " + LOST)
        );
        // Never a list, so it cannot be expanded in the branch either
        assertError(
            "FROM ds | FORK (WHERE id == \"1\") (WHERE id == \"2\") | NESTED_EXPAND odd",
            equalTo("1:68: NESTED_EXPAND cannot read [odd]: it is not a list of structs")
        );
    }

    public void testListNextToAnIndexCollectionAfterAMerge() {
        String query = "FROM ne, (FROM ds) | NESTED_EXPAND items";
        assertError(
            query,
            equalTo(
                "1:"
                    + (query.lastIndexOf("items") + 1)
                    + ": NESTED_EXPAND cannot read [items]: in a branch of the FORK or subquery it is not a nested field of that branch's"
                    + " index rows"
            )
        );
    }

    public void testListFromAJoinSubquery() {
        assumeTrue("requires JOIN on a subquery", EsqlCapabilities.Cap.JOIN_ON_SUBQUERY.isEnabled());
        String query = "FROM ne_orders | LEFT OUTER JOIN (FROM ds | KEEP id, items) ON id | NESTED_EXPAND items";
        assertError(query, equalTo("1:" + (query.lastIndexOf("items") + 1) + ": NESTED_EXPAND cannot read [items]: " + LOST));
    }

    /** A view stays a merge of one branch under {@code unmapped_fields} or a request filter, and that merges nothing. */
    public void testViewOverOneDataset() {
        LogicalPlan plan = analyze(
            nestedAnalyzer().unmappedResolution(UnmappedResolution.NULLIFY),
            "FROM v | NESTED_EXPAND items | KEEP id, items.sku"
        );
        assertThat(plan.collect(BranchPlan.class).getFirst().children().size(), equalTo(1));
        assertThat(expand(plan).column().field(), sameInstance(ITEMS));
        AnalyzerNestedExpandTests.assertConsistentOnceAligned(plan);

        Exception e = expectThrows(
            VerificationException.class,
            () -> analyze(nestedAnalyzer().unmappedResolution(UnmappedResolution.NULLIFY), "FROM v | NESTED_EXPAND odd")
        );
        assertThat(e.getMessage(), endsWith("NESTED_EXPAND cannot read [odd]: it is not a list of structs"));
    }

    public void testInABranch() {
        AnalyzerNestedExpandTests.assertConsistent(
            analyze("FROM ds | FORK (NESTED_EXPAND items | KEEP id, items.sku) (NESTED_EXPAND items | KEEP id, items.sku)")
        );
        LogicalPlan plan = analyze("FROM ne, (FROM ds | NESTED_EXPAND items | KEEP id, items.sku)");
        assertThat(expand(plan).column().field(), sameInstance(ITEMS));
        AnalyzerNestedExpandTests.assertConsistentOnceAligned(plan);
    }

    public void testOlderNode() {
        TestAnalyzer analyzer = nestedAnalyzer().minimumTransportVersion(
            TransportVersionUtils.randomVersionNotSupporting(NestedExpand.VERSION)
        );
        VerificationException e = expectThrows(VerificationException.class, () -> analyze(analyzer, "FROM ds | NESTED_EXPAND items"));
        assertThat(e.getMessage(), containsString("1:25: NESTED_EXPAND requires all nodes to support nested expansion"));
    }

    /** {@code query} over the datasets and indices this class describes, analyzed for nodes of {@code minimumVersion}. */
    public static LogicalPlan analyze(String query, TransportVersion minimumVersion) {
        return analyze(AnalyzerNestedExpandTests.nestedAnalyzer(minimumVersion), query);
    }

    private LogicalPlan analyze(String query) {
        return analyze(nestedAnalyzer(), query);
    }

    private static LogicalPlan analyze(TestAnalyzer analyzer, String query) {
        LogicalPlan parsed = analyzer.resolveViewsAndInSubqueries(TEST_PARSER.parseQuery(query));
        LogicalPlan plan = parsed.transformUp(UnresolvedRelation.class, r -> {
            String name = r.indexPattern().indexPattern();
            if (name.equals("v")) {
                // What view resolution leaves of a view over ds that has to keep its boundary
                LinkedHashMap<String, LogicalPlan> branches = new LinkedHashMap<>(Map.of("v", datasetRead(r, "ds")));
                return new BranchPlan(r.source(), branches, Map.of("v", BranchIdentity.view("v")), List.of());
            }
            return name.startsWith("ds") ? datasetRead(r, name) : r;
        });
        return analyzer.externalSourceResolution(
            new ExternalSourceResolution(
                Map.of(
                    new ExternalSourceSpec(PATH, config("ds")),
                    resolvedSource(DS),
                    new ExternalSourceSpec(PATH, config("ds_dots")),
                    resolvedSource(DS_DOTS),
                    new ExternalSourceSpec(PATH, config("ds_shared")),
                    resolvedSource(DS_SHARED),
                    new ExternalSourceSpec(PATH, config("ds_collide")),
                    resolvedSource(DS_COLLIDE)
                )
            )
        ).buildAnalyzer().analyze(plan);
    }

    private static LogicalPlan datasetRead(UnresolvedRelation r, String dataset) {
        return new UnresolvedExternalRelation(r.source(), Literal.keyword(r.source(), PATH), config(dataset), r.metadataFields(), dataset);
    }

    /** Analyzes for nodes that all know the nested type, so that a list of structs is a nested column. */
    private TestAnalyzer nestedAnalyzer() {
        return AnalyzerNestedExpandTests.nestedAnalyzer(minimumVersionAtLeast(NESTED_TYPE));
    }

    private void assertError(String query, Matcher<String> message) {
        String error = expectThrows(VerificationException.class, () -> analyze(query)).getMessage();
        assertThat(error.replaceFirst("(?s)^Found \\d+ problems?\\nline ", ""), message);
    }

    private static Map<String, Object> config(String dataset) {
        return Map.of("format", "parquet", ExternalSourceResolver.DATASET_CONTEXT_KEY, Map.of("dataset", dataset));
    }

    private static ExternalSourceResolution.ResolvedSource resolvedSource(List<DatasetField> schema) {
        return new ExternalSourceResolution.ResolvedSource(new ExternalSourceMetadata() {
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
        }, FileList.UNRESOLVED, Map.of());
    }

    private static DatasetField struct(DatasetField... fields) {
        Map<String, DatasetField> byName = new HashMap<>();
        for (DatasetField field : fields) {
            byName.put(field.name(), field);
        }
        return DatasetField.struct("e", true, byName);
    }

    /** The topmost {@link DatasetNestedExpand} of {@code plan}. */
    private static DatasetNestedExpand expand(LogicalPlan plan) {
        return plan.collect(DatasetNestedExpand.class).getFirst();
    }

    private static ExternalRelation relation(LogicalPlan plan) {
        return plan.collect(ExternalRelation.class).getFirst();
    }

    private static List<String> names(List<Attribute> attributes) {
        return attributes.stream().map(Attribute::name).toList();
    }

    private static List<DataType> types(List<Attribute> attributes) {
        return attributes.stream().map(Attribute::dataType).toList();
    }
}

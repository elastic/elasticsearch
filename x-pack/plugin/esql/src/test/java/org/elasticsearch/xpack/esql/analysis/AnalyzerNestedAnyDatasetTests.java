/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.analysis;

import org.apache.lucene.util.BytesRef;
import org.elasticsearch.Build;
import org.elasticsearch.TransportVersion;
import org.elasticsearch.cluster.metadata.DataSourceReference;
import org.elasticsearch.cluster.metadata.Dataset;
import org.elasticsearch.cluster.metadata.ProjectId;
import org.elasticsearch.cluster.metadata.ProjectMetadata;
import org.elasticsearch.compute.data.BytesRefBlock;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.indices.TestIndexNameExpressionResolver;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.test.TransportVersionUtils;
import org.elasticsearch.xpack.esql.EsqlTestUtils;
import org.elasticsearch.xpack.esql.TestAnalyzer;
import org.elasticsearch.xpack.esql.VerificationException;
import org.elasticsearch.xpack.esql.action.EsqlCapabilities;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.DatasetNestedAttribute;
import org.elasticsearch.xpack.esql.core.expression.FieldAttribute;
import org.elasticsearch.xpack.esql.core.expression.NameId;
import org.elasticsearch.xpack.esql.core.expression.Nullability;
import org.elasticsearch.xpack.esql.core.expression.ReferenceAttribute;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.type.NestedScopeField;
import org.elasticsearch.xpack.esql.datasources.ExternalSchema;
import org.elasticsearch.xpack.esql.datasources.SchemaReconciliation;
import org.elasticsearch.xpack.esql.datasources.WarningSinks;
import org.elasticsearch.xpack.esql.datasources.metadata.DataSource;
import org.elasticsearch.xpack.esql.datasources.metadata.DataSourceMetadata;
import org.elasticsearch.xpack.esql.datasources.spi.DatasetField;
import org.elasticsearch.xpack.esql.datasources.spi.SimpleSourceMetadata;
import org.elasticsearch.xpack.esql.datasources.spi.SourceMetadata;
import org.elasticsearch.xpack.esql.datasources.spi.StoragePath;
import org.elasticsearch.xpack.esql.expression.function.scalar.nested.AbstractNestedPredicate;
import org.elasticsearch.xpack.esql.expression.function.scalar.nested.DatasetNestedPredicate;
import org.elasticsearch.xpack.esql.expression.function.scalar.nested.NestedAny;
import org.elasticsearch.xpack.esql.expression.function.scalar.nested.NestedPredicate;
import org.elasticsearch.xpack.esql.plan.logical.ExternalRelation;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.local.LocalRelation;
import org.hamcrest.Matcher;
import org.junit.Before;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.elasticsearch.xpack.esql.EsqlTestUtils.TEST_PARSER;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.analyzer;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.rewriteDatasetsUnsecured;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.withDefaultLimitWarning;
import static org.elasticsearch.xpack.esql.core.type.DataType.KEYWORD;
import static org.elasticsearch.xpack.esql.core.type.DataType.LONG;
import static org.elasticsearch.xpack.esql.core.type.DataType.UNSUPPORTED;
import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.containsInAnyOrder;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.everyItem;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.startsWith;

/**
 * Analysis of {@code NESTED_ANY} over a dataset whose column {@code answers} is a list of structs. The column is a nested column
 * that carries its dataset field, and the predicate reads the element fields from it. {@link #bind} stops
 * before the verifier, which refuses the bound predicate until a dataset can run it.
 */
public class AnalyzerNestedAnyDatasetTests extends ESTestCase {
    private static final String S3_PATH = "s3://bucket/dns.parquet";
    private static final TransportVersion NESTED_TYPE = TransportVersion.fromName("esql_nested_data_type");
    private static final String DATASET = "dns";
    private static final String REFUSAL = "NESTED_ANY is not supported over a dataset";

    @Before
    public void requireCapabilities() {
        assumeTrue("NESTED_ANY is snapshot-only", Build.current().isSnapshot());
        assumeTrue("requires dataset-in-FROM support", EsqlCapabilities.Cap.DATASET_IN_FROM_COMMAND.isEnabled());
    }

    @Override
    protected List<String> filteredWarnings() {
        return withDefaultLimitWarning(super.filteredWarnings());
    }

    /** A dataset binds its own form of the predicate, carrying the list the body reads from. */
    public void testWhereBindsToTheDatasetForm() {
        DatasetNestedPredicate predicate = datasetPredicate(bind("FROM dns | WHERE NESTED_ANY(answers, answers.ttl < 60)"));
        assertThat(predicate.path(), equalTo("answers"));
        assertThat(predicate.list(), equalTo(answers().withChildFields(Set.of("ttl")::contains)));
        assertThat(predicate.dataType(), equalTo(DataType.BOOLEAN));
    }

    /** The list is the dataset's own field, with the element fields the body reads and nothing else. */
    public void testTheListIsTheDatasetFieldRestrictedToWhatTheBodyReads() {
        DatasetField answers = answers();
        DatasetNestedPredicate predicate = datasetPredicate(
            bind("FROM dns | WHERE NESTED_ANY(answers, answers.type == \"CNAME\" AND answers.meta.src == \"x\")")
        );
        assertThat(predicate.list().name(), equalTo("answers"));
        assertThat(predicate.list().kind(), equalTo(DatasetField.Kind.LIST));
        assertThat(predicate.list().nullable(), equalTo(answers.nullable()));
        assertThat(predicate.list().element().children().keySet(), containsInAnyOrder("type", "meta"));
        assertThat(predicate.list().childFields().keySet(), contains("meta.src", "type"));
        assertThat(predicate.list().childFields().get("type"), contains(answers.element().children().get("type")));
        assertThat(predicate.list().element().children().get("meta").nullable(), equalTo(true));
    }

    /** A predicate that reads no element field keeps the list, with an element that has no fields. */
    public void testTheListOfAPredicateThatReadsNothingHasNoElementFields() {
        DatasetNestedPredicate predicate = datasetPredicate(bind("FROM dns | EVAL hit = NESTED_ANY(answers, true)"));
        assertThat(predicate.inputs(), hasSize(0));
        assertThat(predicate.list().name(), equalTo("answers"));
        assertThat(predicate.list().element().children().keySet(), equalTo(Set.of()));
    }

    /**
     * The path is where the list is in the dataset, not the name the list has in its own parent: a list below an element is
     * read through the list that holds it, and another column may have the same name.
     */
    public void testPathOfAListBelowAnElementIsItsFieldPath() {
        assumeTrue("NESTED_EXPAND needs the nested feature flag", EsqlCapabilities.Cap.NESTED_EXPAND.isEnabled());
        DatasetField parts = DatasetField.list(
            "parts",
            true,
            DatasetField.struct("p", true, Map.of("pn", DatasetField.value("pn", KEYWORD, true)))
        );
        DatasetField items = DatasetField.list(
            "items",
            true,
            DatasetField.struct("e", true, Map.of("sku", DatasetField.value("sku", KEYWORD, true), "parts", parts))
        );
        List<DatasetField> columns = List.of(DatasetField.value("question", KEYWORD, true), items, parts);

        DatasetNestedPredicate predicate = datasetPredicate(
            bind(columns, "FROM dns | NESTED_EXPAND items | WHERE NESTED_ANY(items.parts.pn == \"x\")", TransportVersion.current())
        );
        assertThat(predicate.path(), equalTo("items.parts"));
        assertThat(predicate.relativePaths(), contains("pn"));
        assertThat(names(predicate.inputs()), contains("items.parts.pn"));
        assertThat(predicate.list(), equalTo(parts));
    }

    /** The list is the dataset's own field: expanding the column that holds it does not make it nullable here. */
    public void testListBelowAnElementKeepsTheNullabilityTheDatasetGivesIt() {
        assumeTrue("NESTED_EXPAND needs the nested feature flag", EsqlCapabilities.Cap.NESTED_EXPAND.isEnabled());
        DatasetField parts = DatasetField.list(
            "parts",
            false,
            DatasetField.struct("p", false, Map.of("pn", DatasetField.value("pn", KEYWORD, false)))
        );
        DatasetField items = DatasetField.list(
            "items",
            true,
            DatasetField.struct("e", true, Map.of("sku", DatasetField.value("sku", KEYWORD, true), "parts", parts))
        );
        List<DatasetField> columns = List.of(DatasetField.value("question", KEYWORD, true), items);

        DatasetNestedPredicate predicate = datasetPredicate(
            bind(columns, "FROM dns | NESTED_EXPAND items | WHERE NESTED_ANY(items.parts.pn == \"x\")", TransportVersion.current())
        );
        assertThat(predicate.path(), equalTo("items.parts"));
        assertThat(predicate.list(), equalTo(parts));
        assertFalse(predicate.list().nullable());
        assertFalse(predicate.list().element().nullable());
        assertFalse(predicate.list().element().children().get("pn").nullable());
    }

    public void testWhereBindsToANestedPredicate() {
        LogicalPlan plan = bind("FROM dns | WHERE NESTED_ANY(answers, answers.type == \"CNAME\" AND answers.ttl < 60) | KEEP question");
        AbstractNestedPredicate predicate = predicate(plan);
        assertThat(predicate.path(), equalTo("answers"));
        assertThat(predicate.dataType(), equalTo(DataType.BOOLEAN));
        assertThat(predicate.relativePaths(), contains("type", "ttl"));
        assertThat(anyNestedAny(plan), equalTo(false));
        assertThat(names(plan.output()), contains("question"));
    }

    public void testPathInferredFormBindsToTheSamePath() {
        LogicalPlan plan = bind("FROM dns | WHERE NESTED_ANY(answers.ttl < 60)");
        assertThat(predicate(plan).path(), equalTo("answers"));
        assertThat(names(plan.output()), contains("question", "ttl_cap", "answers"));
    }

    public void testEvalBindsToABooleanColumn() {
        LogicalPlan plan = bind("FROM dns | EVAL hit = NESTED_ANY(answers, answers.ttl < 60) | KEEP question, hit");
        assertThat(names(plan.output()), contains("question", "hit"));
        assertThat(plan.output().getLast().dataType(), equalTo(DataType.BOOLEAN));
        assertThat(predicate(plan).path(), equalTo("answers"));
    }

    public void testChildrenAreReferencesWithTheElementFieldTypes() {
        AbstractNestedPredicate predicate = predicate(
            bind("FROM dns | WHERE NESTED_ANY(answers, answers.type == \"A\" AND answers.ttl < 60 AND answers.meta.src == \"x\")")
        );
        assertThat(predicate.inputs(), hasSize(3));
        List<String> names = new ArrayList<>();
        List<DataType> types = new ArrayList<>();
        for (Attribute input : predicate.inputs()) {
            assertThat(input, instanceOf(ReferenceAttribute.class));
            assertThat(input, not(instanceOf(FieldAttribute.class)));
            names.add(input.name());
            types.add(input.dataType());
        }
        assertThat(names, contains("answers.type", "answers.ttl", "answers.meta.src"));
        assertThat(types, contains(KEYWORD, LONG, KEYWORD));
        assertThat(predicate.relativePaths(), contains("type", "ttl", "meta.src"));
    }

    public void testAFieldReadTwiceIsOneInput() {
        AbstractNestedPredicate predicate = predicate(bind("FROM dns | WHERE NESTED_ANY(answers, answers.ttl > 10 AND answers.ttl < 60)"));
        assertThat(predicate.inputs(), hasSize(1));
        assertThat(predicate.relativePaths(), contains("ttl"));
        Set<NameId> ids = new HashSet<>();
        predicate.body().forEachDown(Attribute.class, attribute -> ids.add(attribute.id()));
        assertThat(ids, hasSize(1));
    }

    public void testInputsAreNullableWhateverTheFieldSays() {
        DatasetField element = DatasetField.struct(
            "e",
            true,
            Map.of(
                "ttl",
                DatasetField.value("ttl", LONG, false),
                "meta",
                DatasetField.struct("meta", true, Map.of("src", DatasetField.value("src", KEYWORD, false)))
            )
        );
        TestAnalyzer analyzer = analyzer().externalSourceUnresolvedFields(
            project(),
            S3_PATH,
            List.of(DatasetField.value("question", KEYWORD, true), DatasetField.list("answers", false, element))
        ).minimumTransportVersion(NESTED_TYPE);
        LogicalPlan plan = new UnverifiedAnalyzer(analyzer.buildContext()).bind(
            rewrite("FROM dns | WHERE NESTED_ANY(answers, answers.ttl < 60 AND answers.meta.src == \"x\")")
        );
        for (Attribute input : predicate(plan).inputs()) {
            assertThat(input.name(), input.nullable(), equalTo(Nullability.TRUE));
        }
    }

    public void testOverlappingListColumnsResolveToTheListThatHoldsTheField() {
        DatasetField a = DatasetField.list("a", true, DatasetField.struct("e", true, Map.of("x", DatasetField.value("x", LONG, true))));
        DatasetField ab = DatasetField.list(
            "a.b",
            true,
            DatasetField.struct("e", true, Map.of("ttl", DatasetField.value("ttl", LONG, true)))
        );
        for (List<DatasetField> columns : List.of(List.of(a, ab), List.of(ab, a))) {
            for (String query : List.of("FROM dns | WHERE NESTED_ANY(a.b.ttl < 60)", "FROM dns | WHERE NESTED_ANY(a.b, a.b.ttl < 60)")) {
                AbstractNestedPredicate predicate = predicate(bind(columns, query));
                assertThat(predicate.path(), equalTo("a.b"));
                assertThat(predicate.relativePaths(), contains("ttl"));
            }
        }
    }

    public void testOverlappingListColumnsThatBothHoldTheFieldResolveToTheLongerName() {
        DatasetField a = DatasetField.list(
            "a",
            true,
            DatasetField.struct(
                "e",
                true,
                Map.of("b", DatasetField.struct("b", true, Map.of("ttl", DatasetField.value("ttl", LONG, true))))
            )
        );
        DatasetField ab = DatasetField.list(
            "a.b",
            true,
            DatasetField.struct("e", true, Map.of("ttl", DatasetField.value("ttl", LONG, true)))
        );
        for (List<DatasetField> columns : List.of(List.of(a, ab), List.of(ab, a))) {
            AbstractNestedPredicate predicate = predicate(bind(columns, "FROM dns | WHERE NESTED_ANY(a.b.ttl < 60)"));
            assertThat(predicate.path(), equalTo("a.b"));
            assertThat(predicate.relativePaths(), contains("ttl"));
        }
    }

    public void testNamedCollectionMustBeTheOwnerOfTheField() {
        DatasetField a = DatasetField.list(
            "a",
            true,
            DatasetField.struct(
                "e",
                true,
                Map.of("b", DatasetField.struct("b", true, Map.of("ttl", DatasetField.value("ttl", LONG, true))))
            )
        );
        DatasetField ab = DatasetField.list(
            "a.b",
            true,
            DatasetField.struct("e", true, Map.of("ttl", DatasetField.value("ttl", LONG, true)))
        );
        for (List<DatasetField> columns : List.of(List.of(a, ab), List.of(ab, a))) {
            error(
                datasetAnalyzer(columns),
                "FROM dns | WHERE NESTED_ANY(a, a.b.ttl < 60)",
                containsString("NESTED_ANY cannot read [a.b.ttl]: it is a field of [a.b], not of [a]")
            );
        }
    }

    public void testListWithElementFieldsOfOnePathDoesNotHideAnotherListInAnyOrder() {
        DatasetField a = DatasetField.list(
            "a",
            true,
            DatasetField.struct(
                "e",
                true,
                Map.of(
                    "p",
                    DatasetField.struct("p", true, Map.of("q", DatasetField.value("q", LONG, true))),
                    "p.q",
                    DatasetField.value("p.q", LONG, true)
                )
            )
        );
        DatasetField ab = DatasetField.list(
            "a.b",
            true,
            DatasetField.struct("e", true, Map.of("ttl", DatasetField.value("ttl", LONG, true)))
        );
        for (List<DatasetField> columns : List.of(List.of(a, ab), List.of(ab, a))) {
            AbstractNestedPredicate predicate = predicate(bind(columns, "FROM dns | WHERE NESTED_ANY(a.b.ttl < 60)"));
            assertThat(predicate.path(), equalTo("a.b"));
            assertThat(predicate.relativePaths(), contains("ttl"));
        }
    }

    public void testNamedCollectionIsNotReadAsAChildOfAnotherList() {
        DatasetField a = DatasetField.list(
            "a",
            true,
            DatasetField.struct(
                "e",
                true,
                Map.of("b", DatasetField.struct("b", true, Map.of("ttl", DatasetField.value("ttl", LONG, true))))
            )
        );
        DatasetField ab = DatasetField.list(
            "a.b",
            true,
            DatasetField.struct("e", true, Map.of("ttl", DatasetField.value("ttl", LONG, true)))
        );
        for (List<DatasetField> columns : List.of(List.of(a, ab), List.of(ab, a))) {
            AbstractNestedPredicate predicate = predicate(bind(columns, "FROM dns | WHERE NESTED_ANY(a.b, a.b.ttl < 60)"));
            assertThat(predicate.path(), equalTo("a.b"));
            assertThat(predicate.relativePaths(), contains("ttl"));
        }
    }

    public void testSeveralListsInOnePredicateAreRefused() {
        DatasetField a = DatasetField.list("a", true, DatasetField.struct("e", true, Map.of("x", DatasetField.value("x", LONG, true))));
        DatasetField ab = DatasetField.list(
            "a.b",
            true,
            DatasetField.struct("e", true, Map.of("ttl", DatasetField.value("ttl", LONG, true)))
        );
        TestAnalyzer analyzer = analyzer().externalSourceUnresolvedFields(project(), S3_PATH, List.of(a, ab))
            .minimumTransportVersion(NESTED_TYPE);
        error(analyzer, "FROM dns | WHERE NESTED_ANY(a.b.ttl < 60 AND a.x == 1)", containsString("NESTED_ANY requires one nested path"));
    }

    public void testNamedCollectionThatDoesNotHoldTheFieldIsRefused() {
        DatasetField a = DatasetField.list("a", true, DatasetField.struct("e", true, Map.of("x", DatasetField.value("x", LONG, true))));
        DatasetField ab = DatasetField.list(
            "a.b",
            true,
            DatasetField.struct("e", true, Map.of("ttl", DatasetField.value("ttl", LONG, true)))
        );
        TestAnalyzer analyzer = analyzer().externalSourceUnresolvedFields(project(), S3_PATH, List.of(a, ab))
            .minimumTransportVersion(NESTED_TYPE);
        error(
            analyzer,
            "FROM dns | WHERE NESTED_ANY(a, a.b.ttl < 60)",
            containsString("NESTED_ANY cannot read [a.b.ttl]: it is a field of [a.b], not of [a]")
        );
    }

    public void testTwoPredicatesOverDifferentListsBindSeparately() {
        DatasetField authorities = DatasetField.list(
            "authorities",
            true,
            DatasetField.struct("e", true, Map.of("ttl", DatasetField.value("ttl", LONG, true)))
        );
        List<DatasetField> columns = new ArrayList<>(schema());
        columns.add(authorities);
        LogicalPlan plan = bind(columns, "FROM dns | WHERE NESTED_ANY(answers.ttl < 60) AND NESTED_ANY(authorities.ttl > 1)");
        List<String> paths = new ArrayList<>();
        plan.forEachExpressionDown(AbstractNestedPredicate.class, predicate -> paths.add(predicate.path()));
        assertThat(paths, containsInAnyOrder("answers", "authorities"));
    }

    public void testPredicateOverAListWithoutReadingAFieldBinds() {
        AbstractNestedPredicate predicate = predicate(bind("FROM dns | WHERE NESTED_ANY(answers, true)"));
        assertThat(predicate.path(), equalTo("answers"));
        assertThat(predicate.inputs(), hasSize(0));
    }

    public void testListsOfListsAndOfMapsAreNotReadByTheShortForm() {
        DatasetField struct = DatasetField.struct("e", true, Map.of("ttl", DatasetField.value("ttl", LONG, true)));
        List<DatasetField> columns = List.of(
            DatasetField.value("question", KEYWORD, true),
            DatasetField.list("lists", true, DatasetField.list("e", true, struct)),
            DatasetField.list("maps", true, DatasetField.map("e", true, DatasetField.value("k", KEYWORD, true), struct))
        );
        TestAnalyzer analyzer = analyzer().externalSourceUnresolvedFields(project(), S3_PATH, columns).minimumTransportVersion(NESTED_TYPE);
        error(analyzer, "FROM dns | WHERE NESTED_ANY(lists._element.ttl < 60)", containsString("Unknown column [lists._element.ttl]"));
        error(analyzer, "FROM dns | WHERE NESTED_ANY(maps._value.ttl < 60)", containsString("Unknown column [maps._value.ttl]"));
        error(
            analyzer,
            "FROM dns | WHERE NESTED_ANY(lists, lists._element.ttl < 60)",
            containsString("Unknown column [lists._element.ttl]")
        );
    }

    public void testAFieldBelowAListInsideTheElementIsUnknownNotANestingLevelError() {
        DatasetField inner = DatasetField.list(
            "tags",
            true,
            DatasetField.struct("t", true, Map.of("x", DatasetField.value("x", KEYWORD, true)))
        );
        List<DatasetField> columns = List.of(
            DatasetField.value("question", KEYWORD, true),
            DatasetField.list("answers", true, DatasetField.struct("e", true, Map.of("tags", inner)))
        );
        for (String query : List.of(
            "FROM dns | WHERE NESTED_ANY(answers.tags.x == \"x\")",
            "FROM dns | WHERE NESTED_ANY(answers, answers.tags.x == \"x\")"
        )) {
            String message = error(datasetAnalyzer(columns), query, containsString("Unknown column [answers.tags.x]"));
            assertThat(message, not(containsString("nesting level")));
        }
    }

    public void testListOfValuesIsNotACollection() {
        TestAnalyzer analyzer = analyzer().externalSourceUnresolvedFields(
            project(),
            S3_PATH,
            List.of(DatasetField.value("question", KEYWORD, true), DatasetField.list("tags", true, DatasetField.value("e", KEYWORD, true)))
        ).minimumTransportVersion(NESTED_TYPE);
        error(analyzer, "FROM dns | WHERE NESTED_ANY(tags, true)", containsString("NESTED_ANY requires a nested collection first"));
    }

    public void testRenameCanMakeListColumnsOverlap() {
        DatasetField a = DatasetField.list("a", true, DatasetField.struct("e", true, Map.of("x", DatasetField.value("x", LONG, true))));
        DatasetField q = DatasetField.list("q", true, DatasetField.struct("e", true, Map.of("ttl", DatasetField.value("ttl", LONG, true))));
        for (List<DatasetField> columns : List.of(List.of(a, q), List.of(q, a))) {
            AbstractNestedPredicate predicate = predicate(bind(columns, "FROM dns | RENAME q AS a.b | WHERE NESTED_ANY(a.b.ttl < 60)"));
            assertThat(predicate.path(), equalTo("q"));
            assertThat(predicate.relativePaths(), contains("ttl"));
        }
    }

    public void testNegationAndOtherOperatorsAroundThePredicateBind() {
        assertThat(predicate(bind("FROM dns | WHERE NOT NESTED_ANY(answers, answers.ttl < 60)")).path(), equalTo("answers"));
        assertThat(predicate(bind("FROM dns | WHERE question == \"x\" OR NESTED_ANY(answers.ttl < 60)")).path(), equalTo("answers"));
        assertThat(predicate(bind("FROM dns | WHERE COALESCE(NESTED_ANY(answers.ttl < 60), false)")).path(), equalTo("answers"));
        assertThat(predicate(bind("FROM dns | EVAL hit = NESTED_ANY(answers.ttl < 60) AND question == \"x\"")).path(), equalTo("answers"));
    }

    public void testBodyCannotReadAnOuterColumn() {
        error(
            "FROM dns | EVAL cap = ttl_cap * 2 | WHERE NESTED_ANY(answers, answers.ttl < cap)",
            containsString("Field [cap] is outside the nested scope")
        );
    }

    public void testUnknownElementFieldStaysUnknown() {
        error("FROM dns | WHERE NESTED_ANY(answers, answers.nope == 1)", containsString("Unknown column [answers.nope]"));
    }

    public void testElementTypesWithoutAnEsqlTypeAreUnsupported() {
        error(
            "FROM dns | WHERE NESTED_ANY(answers, answers.raw == 1)",
            containsString("Cannot use field [answers.raw] with unsupported type [unsupported]")
        );
        error(
            "FROM dns | WHERE NESTED_ANY(answers, answers.tags == \"a\")",
            containsString("Cannot use field [answers.tags] with unsupported type [list]")
        );
        error(
            "FROM dns | WHERE NESTED_ANY(answers, answers.attrs == \"a\")",
            containsString("Cannot use field [answers.attrs] with unsupported type [map]")
        );
    }

    /** The list is a nested column, as an index's nested parent is, and the result shows it as an unsupported column of nulls. */
    public void testListColumnIsANestedColumnOfNullsInTheResult() {
        LogicalPlan plan = analyze("FROM dns");
        Attribute answers = plan.collect(ExternalRelation.class)
            .getFirst()
            .output()
            .stream()
            .filter(a -> a.name().equals("answers"))
            .findFirst()
            .orElseThrow();
        assertThat(answers, instanceOf(DatasetNestedAttribute.class));
        assertThat(answers.dataType(), equalTo(DataType.NESTED));
        assertThat(answers.synthetic(), equalTo(false));
        assertThat(answers.isAlwaysNull(), equalTo(true));
        assertThat(names(plan.output()), contains("question", "ttl_cap", "answers"));
    }

    /** Where a node does not know the nested type, the list stays an unsupported column, and the predicate binds the same. */
    public void testListColumnStaysAnUnsupportedColumnWhereANodeDoesNotKnowTheNestedType() {
        TestAnalyzer analyzer = datasetAnalyzer().minimumTransportVersion(NestedPredicate.VERSION);
        LogicalPlan plan = analyze(analyzer, "FROM dns");
        Attribute answers = plan.output().stream().filter(a -> a.name().equals("answers")).findFirst().orElseThrow();
        assertThat(answers.dataType(), equalTo(UNSUPPORTED));
        assertThat(names(plan.output()), contains("question", "ttl_cap", "answers"));
        for (String query : List.of(
            "FROM dns | WHERE NESTED_ANY(answers.ttl < 60)",
            "FROM dns | WHERE NESTED_ANY(answers, answers.ttl < 60 AND answers.type == \"A\")",
            "FROM dns | EVAL hit = NESTED_ANY(answers, answers.ttl < 60) | KEEP question, hit"
        )) {
            LogicalPlan bound = new UnverifiedAnalyzer(analyzer.buildContext()).bind(rewrite(query));
            assertThat(query, predicate(bound).path(), equalTo("answers"));
        }
    }

    public void testOlderNodeIsRejected() {
        error(
            datasetAnalyzer().minimumTransportVersion(TransportVersionUtils.randomVersionNotSupporting(NestedPredicate.VERSION)),
            "FROM dns | WHERE NESTED_ANY(answers.ttl < 60)",
            containsString("NESTED_ANY requires all nodes to support nested predicates")
        );
    }

    public void testScopeIsNotInDescribe() {
        List<LocalRelation> tables = new ArrayList<>();
        analyze("FROM dns | DESCRIBE").forEachDown(LocalRelation.class, tables::add);
        assertThat(tables, hasSize(1));
        Page page = tables.getFirst().supplier().get();
        BytesRefBlock columns = page.getBlock(0);
        List<String> described = new ArrayList<>();
        for (int i = 0; i < columns.getPositionCount(); i++) {
            described.add(columns.getBytesRef(columns.getFirstValueIndex(i), new BytesRef()).utf8ToString());
        }
        assertThat(described, contains("question", "ttl_cap", "answers"));
    }

    public void testScopeIsNotInUnionBranches() {
        for (String query : List.of(
            "FROM dns, (FROM dns | WHERE ttl_cap > 1)",
            "FROM (FROM dns | WHERE ttl_cap > 1), (FROM dns | WHERE ttl_cap < 1)",
            "FROM dns | FORK (WHERE ttl_cap > 1) (WHERE ttl_cap < 1)",
            "FROM dns | FORK (KEEP question) (DROP ttl_cap)"
        )) {
            LogicalPlan plan = analyze(query);
            assertNoScope(plan);
            plan.forEachDown(ExternalRelation.class, relation -> assertNoScope(relation));
        }
    }

    public void testScopeIsNotInUnionBranchesWhenThePredicateBinds() {
        for (String query : List.of(
            "FROM dns, (FROM dns | WHERE NESTED_ANY(answers.ttl < 60))",
            "FROM dns | FORK (WHERE NESTED_ANY(answers.ttl < 60)) (WHERE ttl_cap < 1)",
            "FROM dns | FORK (WHERE NESTED_ANY(answers.ttl < 60) | KEEP question) (DROP ttl_cap)"
        )) {
            assertNoScope(bind(query));
        }
    }

    public void testQueryDefinedColumnWithTheCollectionsNameStillCollides() {
        for (String query : List.of(
            "FROM dns | EVAL answers = 1 | WHERE NESTED_ANY(answers, answers.ttl < 60)",
            "FROM dns | DROP answers | EVAL answers = 1 | WHERE NESTED_ANY(answers, answers.ttl < 60)",
            "FROM dns | RENAME question AS answers | WHERE NESTED_ANY(answers, answers.ttl < 60)",
            "FROM dns | EVAL answers = 1 | EVAL hit = NESTED_ANY(answers, answers.ttl < 60)"
        )) {
            error(query, containsString("Unknown column [answers.ttl]"));
        }
    }

    public void testEvalDefiningTheCollectionsNameInTheSameCommandCollides() {
        error(
            "FROM dns | EVAL answers = 1, hit = NESTED_ANY(answers, answers.ttl < 60)",
            containsString("NESTED_ANY cannot use [answers.ttl]: a column of that name replaces it here")
        );
    }

    public void testListColumnDoesNotCollideWhateverItsPlace() {
        assertThat(predicate(bind("FROM dns | WHERE NESTED_ANY(answers.ttl < 60)")).path(), equalTo("answers"));
        assertThat(predicate(bind("FROM dns | WHERE NESTED_ANY(answers, answers.ttl < 60)")).path(), equalTo("answers"));
        assertThat(predicate(bind("FROM dns | SORT question | LIMIT 5 | WHERE NESTED_ANY(answers.ttl < 60)")).path(), equalTo("answers"));
        assertThat(predicate(bind("FROM dns | EVAL x = 1 | EVAL hit = NESTED_ANY(answers, answers.ttl < 60)")).path(), equalTo("answers"));
    }

    public void testKeepingTheListColumnKeepsThePredicateBound() {
        assertThat(predicate(bind("FROM dns | KEEP answers, question | WHERE NESTED_ANY(answers.ttl < 60)")).path(), equalTo("answers"));
    }

    public void testKeepingOtherColumnsLeavesThePredicateUnbound() {
        error("FROM dns | KEEP question | WHERE NESTED_ANY(answers.ttl < 60)", containsString("Unknown column [answers.ttl]"));
    }

    public void testRenamedListColumnKeepsThePredicateBoundToTheFieldsName() {
        AbstractNestedPredicate predicate = predicate(bind("FROM dns | RENAME answers AS a | WHERE NESTED_ANY(a, a.ttl < 60)"));
        assertThat(predicate.path(), equalTo("answers"));
        assertThat(predicate.relativePaths(), contains("ttl"));
        assertThat(names(predicate.inputs()), contains("answers.ttl"));
        Set<String> bodyNames = new HashSet<>();
        predicate.body().forEachDown(Attribute.class, attribute -> bodyNames.add(attribute.name()));
        assertThat(bodyNames, equalTo(Set.of("answers.ttl")));
    }

    public void testQueryDefinedColumnNamedLikeAChildCollides() {
        error(
            "FROM dns | EVAL answers.ttl = 1 | WHERE NESTED_ANY(answers, answers.ttl < 60)",
            containsString("NESTED_ANY cannot use [answers.ttl]: a column of that name replaces it here")
        );
    }

    public void testDroppedListColumnLeavesThePredicateUnbound() {
        error("FROM dns | DROP answers | WHERE NESTED_ANY(answers.ttl < 60)", containsString("Unknown column [answers.ttl]"));
    }

    public void testBoundPredicateIsRefusedAfterAnalysis() {
        error("FROM dns | WHERE NESTED_ANY(answers, answers.ttl < 60)", containsString(REFUSAL));
        error("FROM dns | WHERE NESTED_ANY(answers.ttl < 60)", containsString(REFUSAL));
        error("FROM dns | WHERE NOT NESTED_ANY(answers.ttl < 60)", containsString(REFUSAL));
        error("FROM dns | EVAL hit = NESTED_ANY(answers, answers.ttl < 60) | KEEP question, hit", containsString(REFUSAL));
    }

    public void testRefusalDoesNotDependOnWhereThePredicateSits() {
        error("FROM dns | WHERE question == \"x\" OR NESTED_ANY(answers.ttl < 60)", containsString(REFUSAL));
        error("FROM dns | WHERE COALESCE(NESTED_ANY(answers.ttl < 60), false)", containsString(REFUSAL));
        error("FROM dns | EVAL hit = NESTED_ANY(answers.ttl < 60) AND question == \"x\"", containsString(REFUSAL));
        error("FROM dns | SORT question | LIMIT 10 | WHERE NESTED_ANY(answers.ttl < 60) | KEEP question", containsString(REFUSAL));
        error("FROM dns | WHERE NESTED_ANY(answers.ttl < 60) | STATS c = COUNT(*)", containsString(REFUSAL));
    }

    public void testRefusalReportsEachPredicate() {
        String message = error(
            "FROM dns | WHERE NESTED_ANY(answers.ttl < 60) | EVAL hit = NESTED_ANY(answers.type == \"A\")",
            containsString(REFUSAL)
        );
        assertThat(message, startsWith("Found 2 problems"));
    }

    public void testRefusalReachesPredicatesInSubqueries() {
        error("FROM dns, (FROM dns | WHERE NESTED_ANY(answers.ttl < 60))", containsString(REFUSAL));
        error("FROM (FROM dns | WHERE NESTED_ANY(answers.ttl < 60)), (FROM dns | WHERE ttl_cap > 1)", containsString(REFUSAL));
        error("FROM dns, (FROM dns | EVAL hit = NESTED_ANY(answers.ttl < 60) | KEEP question, hit)", containsString(REFUSAL));
    }

    public void testRefusalReachesPredicatesInForkBranches() {
        error("FROM dns | FORK (WHERE NESTED_ANY(answers.ttl < 60)) (WHERE ttl_cap > 1)", containsString(REFUSAL));
        error("FROM dns | FORK (WHERE ttl_cap > 1) (EVAL hit = NESTED_ANY(answers.ttl < 60))", containsString(REFUSAL));
        String message = error(
            "FROM dns | FORK (WHERE NESTED_ANY(answers.ttl < 60)) (WHERE NESTED_ANY(answers.type == \"A\"))",
            containsString(REFUSAL)
        );
        assertThat(message, startsWith("Found 2 problems"));
    }

    public void testPredicateOverAnIndexInAnInSubqueryOfADatasetIsNotRefused() {
        LogicalPlan plan = analyze(
            datasetAndIndexAnalyzer(),
            "FROM dns | WHERE question IN (FROM ne | WHERE NESTED_ANY(items.sku == \"a\") | KEEP id)"
        );
        assertThat(predicate(plan).path(), equalTo("items"));
    }

    public void testPredicateOverAnIndexBesideAnInSubqueryOfADatasetIsNotRefused() {
        LogicalPlan plan = analyze(
            datasetAndIndexAnalyzer(),
            "FROM ne | WHERE NESTED_ANY(items.sku == \"a\") | WHERE id IN (FROM dns | KEEP question)"
        );
        assertThat(predicate(plan).path(), equalTo("items"));
    }

    public void testPredicateOverADatasetInAnInSubqueryOfAnIndexIsRefused() {
        error(
            datasetAndIndexAnalyzer(),
            "FROM ne | WHERE id IN (FROM dns | WHERE NESTED_ANY(answers.ttl < 60) | KEEP question)",
            containsString(REFUSAL)
        );
    }

    public void testPredicateOverAnIndexNextToAJoinSubqueryOfADatasetIsNotRefused() {
        assumeTrue("LEFT OUTER JOIN requires snapshot builds", EsqlCapabilities.Cap.JOIN_ON_SUBQUERY.isEnabled());
        for (String query : List.of(
            "FROM ne | LEFT OUTER JOIN (FROM dns | EVAL id = question | KEEP id) ON id | WHERE NESTED_ANY(items.sku == \"a\")",
            "FROM ne | WHERE NESTED_ANY(items.sku == \"a\") | LEFT OUTER JOIN (FROM dns | EVAL id = question | KEEP id) ON id"
        )) {
            assertThat(predicate(analyze(datasetAndIndexAnalyzer(), query)).path(), equalTo("items"));
        }
    }

    public void testPredicateOverAnIndexInAJoinSubqueryOfADatasetIsNotRefused() {
        assumeTrue("LEFT OUTER JOIN requires snapshot builds", EsqlCapabilities.Cap.JOIN_ON_SUBQUERY.isEnabled());
        LogicalPlan plan = analyze(
            datasetAndIndexAnalyzer(),
            "FROM dns | EVAL id = question | LEFT OUTER JOIN (FROM ne | WHERE NESTED_ANY(items.sku == \"a\") | KEEP id) ON id"
        );
        assertThat(predicate(plan).path(), equalTo("items"));
    }

    public void testPredicateOverADatasetInAJoinSubqueryOfAnIndexIsRefused() {
        assumeTrue("LEFT OUTER JOIN requires snapshot builds", EsqlCapabilities.Cap.JOIN_ON_SUBQUERY.isEnabled());
        error(
            datasetAndIndexAnalyzer(),
            "FROM ne | LEFT OUTER JOIN (FROM dns | WHERE NESTED_ANY(answers.ttl < 60) | EVAL id = question | KEEP id) ON id",
            containsString(REFUSAL)
        );
    }

    public void testRefusalIsTheOnlyCheckOfABoundPredicate() {
        String message = error("FROM dns | WHERE NESTED_ANY(answers.ttl < 60)", containsString(REFUSAL));
        assertThat(message, startsWith("Found 1 problem"));
        assertThat(message, not(containsString("must be a whole")));
    }

    public void testMergedSchemaOfSeveralFilesBinds() {
        Map<StoragePath, SourceMetadata> files = new LinkedHashMap<>();
        files.put(StoragePath.of("s3://bucket/a.parquet"), new SimpleSourceMetadata(schema(), "parquet", "s3://bucket/a.parquet"));
        files.put(StoragePath.of("s3://bucket/b.parquet"), new SimpleSourceMetadata(schema(), "parquet", "s3://bucket/b.parquet"));
        ExternalSchema merged = SchemaReconciliation.reconcileUnionByName(files, WarningSinks.FAILING).unifiedSchema();
        TestAnalyzer analyzer = analyzer().externalSourceUnresolvedFields(project(), S3_PATH, merged.attributes())
            .minimumTransportVersion(NESTED_TYPE);

        LogicalPlan plan = analyze(analyzer, "FROM dns");
        assertNoScope(plan);
        assertThat(names(plan.output()), contains("question", "ttl_cap", "answers"));
        error(analyzer, "FROM dns | WHERE NESTED_ANY(answers.ttl < 60)", containsString(REFUSAL));
    }

    public void testPredicateAboveAUnionLeavesItUnbound() {
        error(
            "FROM dns, (FROM dns | WHERE ttl_cap > 1) | WHERE NESTED_ANY(answers.ttl < 60)",
            containsString("Unknown column [answers.ttl]")
        );
    }

    public void testFullTextFunctionOverAnElementFieldIsNotBound() {
        error(
            datasetAnalyzer().minimumTransportVersion(NestedPredicate.FULL_TEXT),
            "FROM dns | WHERE NESTED_ANY(answers, MATCH(answers.name, \"a\"))",
            containsString("NESTED_ANY cannot use [MATCH] over a dataset list: full-text search is not supported there")
        );
    }

    public void testStructChildIsNotAValue() {
        error(
            "FROM dns | WHERE NESTED_ANY(answers, answers.meta IS NOT NULL)",
            containsString("NESTED_ANY requires a predicate over nested fields, not [answers.meta]")
        );
    }

    public void testElementFieldsWithOnePathAreRefused() {
        DatasetField element = DatasetField.struct(
            "e",
            true,
            Map.of(
                "a",
                DatasetField.struct("a", true, Map.of("b", DatasetField.value("b", LONG, true))),
                "a.b",
                DatasetField.value("a.b", LONG, true)
            )
        );
        TestAnalyzer analyzer = analyzer().externalSourceUnresolvedFields(
            project(),
            S3_PATH,
            List.of(DatasetField.value("question", KEYWORD, true), DatasetField.list("answers", true, element))
        ).minimumTransportVersion(NESTED_TYPE);

        error(
            analyzer,
            "FROM dns | WHERE NESTED_ANY(answers.a.b < 60)",
            containsString("NESTED_ANY cannot read [answers]: more than one field has the path [a.b]")
        );
    }

    public void testAFieldWithASharedPathDoesNotBlockTheOtherFields() {
        DatasetField element = DatasetField.struct(
            "e",
            true,
            Map.of(
                "a",
                DatasetField.struct("a", true, Map.of("b", DatasetField.value("b", LONG, true))),
                "a.b",
                DatasetField.value("a.b", LONG, true),
                "c",
                DatasetField.value("c", LONG, true)
            )
        );
        List<DatasetField> columns = List.of(DatasetField.value("question", KEYWORD, true), DatasetField.list("answers", true, element));
        for (String query : List.of(
            "FROM dns | WHERE NESTED_ANY(answers, answers.c < 60)",
            "FROM dns | WHERE NESTED_ANY(answers.c < 60)"
        )) {
            AbstractNestedPredicate predicate = predicate(bind(columns, query));
            assertThat(predicate.path(), equalTo("answers"));
            assertThat(predicate.relativePaths(), contains("c"));
        }
    }

    public void testListOfValuesHasNoScope() {
        TestAnalyzer analyzer = analyzer().externalSourceUnresolvedFields(
            project(),
            S3_PATH,
            List.of(
                DatasetField.value("question", KEYWORD, true),
                DatasetField.list("answers", true, DatasetField.value("e", LONG, true)),
                DatasetField.map("attrs", true, DatasetField.value("k", KEYWORD, true), DatasetField.value("v", LONG, true))
            )
        ).minimumTransportVersion(NESTED_TYPE);

        assertNoScope(analyze(analyzer, "FROM dns"));
        error(analyzer, "FROM dns | WHERE NESTED_ANY(answers.ttl < 60)", containsString("Unknown column [answers.ttl]"));
    }

    public void testStructColumnIsNotACollection() {
        TestAnalyzer analyzer = analyzer().externalSourceUnresolvedFields(
            project(),
            S3_PATH,
            List.of(
                DatasetField.value("question", KEYWORD, true),
                DatasetField.struct("answers", true, Map.of("ttl", DatasetField.value("ttl", LONG, true)))
            )
        ).minimumTransportVersion(NESTED_TYPE);

        assertNoScope(analyze(analyzer, "FROM dns"));
        error(analyzer, "FROM dns | WHERE NESTED_ANY(answers.ttl < 60)", containsString("Unknown column [answers.ttl]"));
    }

    /** The {@code answers} list of {@link #schema}. */
    private static DatasetField answers() {
        return schema().get(2);
    }

    private static List<DatasetField> schema() {
        DatasetField element = DatasetField.struct(
            "e",
            true,
            Map.of(
                "name",
                DatasetField.value("name", KEYWORD, true),
                "type",
                DatasetField.value("type", KEYWORD, true),
                "ttl",
                DatasetField.value("ttl", LONG, true),
                "meta",
                DatasetField.struct("meta", true, Map.of("src", DatasetField.value("src", KEYWORD, true))),
                "tags",
                DatasetField.list("tags", true, DatasetField.value("e", KEYWORD, true)),
                "attrs",
                DatasetField.map("attrs", true, DatasetField.value("k", KEYWORD, true), DatasetField.value("v", KEYWORD, true)),
                "raw",
                DatasetField.value("raw", UNSUPPORTED, true)
            )
        );
        return List.of(
            DatasetField.value("question", KEYWORD, true),
            DatasetField.value("ttl_cap", LONG, true),
            DatasetField.list("answers", true, element)
        );
    }

    private static TestAnalyzer datasetAndIndexAnalyzer() {
        return AnalyzerNestedExpandTests.nestedAnalyzer(DataType.DataTypesTransportVersions.ESQL_NESTED_DATA_TYPE)
            .externalSourceUnresolvedFields(project(), S3_PATH, schema());
    }

    private static TestAnalyzer datasetAnalyzer() {
        return analyzer().externalSourceUnresolvedFields(project(), S3_PATH, schema()).minimumTransportVersion(NESTED_TYPE);
    }

    private static LogicalPlan analyze(TestAnalyzer analyzer, String query) {
        LogicalPlan resolved = analyzer.resolveViewsAndInSubqueries(TEST_PARSER.parseQuery(query));
        return analyzer.buildAnalyzer().analyze(rewriteDatasets(resolved));
    }

    private static String error(TestAnalyzer analyzer, String query, Matcher<String> messageMatcher) {
        VerificationException e = expectThrows(VerificationException.class, () -> analyze(analyzer, query));
        assertThat(e.getMessage(), messageMatcher);
        return e.getMessage();
    }

    private static LogicalPlan analyze(String query) {
        return analyze(datasetAnalyzer(), query);
    }

    private static String error(String query, Matcher<String> messageMatcher) {
        return error(datasetAnalyzer(), query, messageMatcher);
    }

    private static TestAnalyzer datasetAnalyzer(List<DatasetField> columns) {
        return analyzer().externalSourceUnresolvedFields(project(), S3_PATH, columns).minimumTransportVersion(NESTED_TYPE);
    }

    private static LogicalPlan bind(List<DatasetField> columns, String query) {
        return bind(columns, query, NESTED_TYPE);
    }

    private static LogicalPlan bind(List<DatasetField> columns, String query, TransportVersion minimumVersion) {
        TestAnalyzer analyzer = analyzer().externalSourceUnresolvedFields(project(), S3_PATH, columns)
            .minimumTransportVersion(minimumVersion);
        return new UnverifiedAnalyzer(analyzer.buildContext()).bind(rewrite(query));
    }

    private static LogicalPlan bind(String query) {
        TestAnalyzer analyzer = datasetAnalyzer();
        return new UnverifiedAnalyzer(analyzer.buildContext()).bind(rewrite(query));
    }

    private static class UnverifiedAnalyzer extends Analyzer {
        UnverifiedAnalyzer(AnalyzerContext context) {
            super(context, EsqlTestUtils.TEST_VERIFIER);
        }

        LogicalPlan bind(LogicalPlan plan) {
            return execute(plan);
        }
    }

    private static LogicalPlan rewrite(String query) {
        return rewriteDatasets(TEST_PARSER.parseQuery(query));
    }

    private static LogicalPlan rewriteDatasets(LogicalPlan plan) {
        return rewriteDatasetsUnsecured(plan, project(), TestIndexNameExpressionResolver.newInstance(), false);
    }

    private static ProjectMetadata project() {
        DataSource dataSource = new DataSource("ds_source", "test", null, Map.of());
        Dataset dataset = new Dataset(DATASET, new DataSourceReference("ds_source"), S3_PATH, null, Map.of(), null);
        return ProjectMetadata.builder(ProjectId.DEFAULT)
            .putCustom(DataSourceMetadata.TYPE, new DataSourceMetadata(Map.of("ds_source", dataSource)))
            .datasets(Map.of(DATASET, dataset))
            .build();
    }

    private static AbstractNestedPredicate predicate(LogicalPlan plan) {
        List<AbstractNestedPredicate> found = new ArrayList<>();
        plan.forEachExpressionDown(AbstractNestedPredicate.class, found::add);
        assertThat(found, hasSize(1));
        return found.getFirst();
    }

    /** The one predicate of the plan, which a dataset binds to its own form. */
    private static DatasetNestedPredicate datasetPredicate(LogicalPlan plan) {
        AbstractNestedPredicate predicate = predicate(plan);
        assertThat(predicate, instanceOf(DatasetNestedPredicate.class));
        return (DatasetNestedPredicate) predicate;
    }

    private static boolean anyNestedAny(LogicalPlan plan) {
        List<NestedAny> found = new ArrayList<>();
        plan.forEachExpressionDown(NestedAny.class, found::add);
        return found.isEmpty() == false;
    }

    private static List<String> names(List<Attribute> attributes) {
        return attributes.stream().map(Attribute::name).toList();
    }

    private static void assertNoScope(LogicalPlan plan) {
        plan.forEachDown(node -> assertThat(names(node.output()), everyItem(not(startsWith(NestedScopeField.PREFIX)))));
    }
}

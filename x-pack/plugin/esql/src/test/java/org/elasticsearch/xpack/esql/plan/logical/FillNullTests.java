/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.plan.logical;

import org.apache.lucene.util.BytesRef;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.core.expression.Alias;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.Expressions;
import org.elasticsearch.xpack.esql.core.expression.FieldAttribute;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.expression.MetadataAttribute;
import org.elasticsearch.xpack.esql.core.expression.NamedExpression;
import org.elasticsearch.xpack.esql.core.expression.Nullability;
import org.elasticsearch.xpack.esql.core.expression.ReferenceAttribute;
import org.elasticsearch.xpack.esql.core.expression.UnsupportedAttribute;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.type.EsField;
import org.elasticsearch.xpack.esql.core.type.NestedEsField;
import org.elasticsearch.xpack.esql.core.type.UnsupportedEsField;
import org.elasticsearch.xpack.esql.core.util.NumericUtils;
import org.elasticsearch.xpack.esql.expression.function.scalar.convert.ToText;
import org.elasticsearch.xpack.esql.expression.function.scalar.nulls.Coalesce;
import org.elasticsearch.xpack.esql.plan.QuerySettings;
import org.elasticsearch.xpack.esql.plan.logical.local.EmptyLocalSupplier;
import org.elasticsearch.xpack.esql.plan.logical.local.LocalRelation;
import org.elasticsearch.xpack.esql.session.Configuration;

import java.math.BigInteger;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.elasticsearch.xpack.esql.EsqlTestUtils.TEST_CFG;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.getFieldAttribute;

/**
 * Direct unit coverage for the {@link FillNull} alias machinery (alias derivation / resolveDefaultValue / defaultForType /
 * expressionsResolved / unfillableTargets) against a synthetic child output, pinning behaviors only reachable indirectly
 * through the analyzer.
 */
public class FillNullTests extends ESTestCase {

    private static LocalRelation childWith(List<Attribute> output) {
        return new LocalRelation(Source.EMPTY, output, EmptyLocalSupplier.EMPTY);
    }

    /** A union of one branch, as the child that makes the attributes of {@code output} the ones a union produces. */
    private static UnionAll unionWith(List<Attribute> output) {
        return new UnionAll(Source.EMPTY, List.of(childWith(output)), output);
    }

    /** A union of the given branches, whose output is the reference attributes {@code output} that a union turns its columns into. */
    private static UnionAll unionOf(List<Attribute> output, LogicalPlan... branches) {
        return new UnionAll(Source.EMPTY, List.of(branches), output);
    }

    /** A branch with a column that holds nothing but nulls, as the alignment of a union makes it, or as {@code EVAL x = null} does. */
    private static Eval withNullColumn(LogicalPlan branch, String name) {
        return new Eval(Source.EMPTY, branch, List.of(new Alias(Source.EMPTY, name, new Literal(Source.EMPTY, null, DataType.KEYWORD))));
    }

    /** A branch with a column that the query computes from another one, so it is not known to be null. */
    private static Eval withComputedColumn(LogicalPlan branch, String name, Attribute from) {
        return new Eval(Source.EMPTY, branch, List.of(new Alias(Source.EMPTY, name, from)));
    }

    private static FillNull allFields(List<Attribute> childOutput) {
        return new FillNull(Source.EMPTY, childWith(childOutput), null, List.of());
    }

    private static Literal keyword(String value) {
        return new Literal(Source.EMPTY, new BytesRef(value), DataType.KEYWORD);
    }

    private static Alias aliasFor(FillNull fillNull, String name) {
        for (Alias a : fillNull.fillAliases()) {
            if (a.name().equals(name)) {
                return a;
            }
        }
        throw new AssertionError("no fill alias for [" + name + "] in " + fillNull.fillAliases());
    }

    private static Set<String> filledNames(FillNull fillNull) {
        Set<String> names = new HashSet<>();
        for (Alias a : fillNull.fillAliases()) {
            names.add(a.name());
        }
        return names;
    }

    private static Set<String> unfillableNames(FillNull fillNull) {
        Set<String> names = new HashSet<>();
        for (Attribute a : fillNull.unfillableTargets()) {
            names.add(a.name());
        }
        return names;
    }

    private static Configuration cfgWithZone(String zone) {
        return TEST_CFG.withSetting(QuerySettings.TIME_ZONE, ZoneId.of(zone));
    }

    /** The converted fill literal a derived alias will COALESCE the column with, looking through any TO_TEXT wrapper. */
    private static Literal fillLiteralFor(FillNull fillNull, String name) {
        Expression fill = aliasFor(fillNull, name).child();
        Coalesce coalesce = (Coalesce) (fill instanceof ToText toText ? toText.field() : fill);
        return (Literal) coalesce.children().get(1);
    }

    /**
     * Re-childs the node over {@code childOutput} and supplies the {@link Configuration}, the way the analyzer does. The aliases are a
     * pure function of the child output, derived on demand.
     */
    private static FillNull materialize(FillNull fillNull, List<Attribute> childOutput, Configuration configuration) {
        return fillNull.replaceChild(childWith(childOutput)).withConfiguration(configuration);
    }

    private static List<NamedExpression> startingWith(String prefix, List<Attribute> input) {
        List<NamedExpression> matched = new ArrayList<>();
        for (Attribute a : input) {
            if (a.name().startsWith(prefix)) {
                matched.add(a);
            }
        }
        return matched;
    }

    public void testAllFieldsMaterializeFillsSupportedTypesOnly() {
        Attribute i = getFieldAttribute("i", DataType.INTEGER);
        Attribute s = getFieldAttribute("s", DataType.KEYWORD);
        Attribute d = getFieldAttribute("d", DataType.DATETIME); // unsupported default -> skipped
        List<Attribute> output = List.of(i, s, d);

        FillNull materialized = materialize(allFields(output), output, TEST_CFG);

        assertEquals("only the numeric and string columns should be filled", Set.of("i", "s"), filledNames(materialized));
        assertTrue("the fill alias wraps a COALESCE", aliasFor(materialized, "i").child() instanceof Coalesce);
    }

    /**
     * A {@code *} leaves alone every column whose name starts with an underscore, by that name alone: a metadata column that a union or
     * a {@code FORK} turned into a reference attribute cannot be told from one that the query made, and the name is what is left.
     * Neither form of {@code *} reports such a column as left unchanged, since it was never in scope.
     */
    public void testAllColumnsLeaveAColumnWithAnUnderscoreNameAlone() {
        for (String name : List.of("_index", "_id", "_score", "_foo", "_")) {
            Attribute underscore = new ReferenceAttribute(Source.EMPTY, name, DataType.KEYWORD);
            Attribute k = getFieldAttribute("k", DataType.KEYWORD);
            List<Attribute> output = List.of(underscore, k);

            FillNull defaults = materialize(allFields(output), output, TEST_CFG);
            assertEquals(Set.of("k"), filledNames(defaults));
            assertEquals("a column left alone is not reported either", Set.of(), unfillableNames(defaults));

            FillNull value = new FillNull(Source.EMPTY, childWith(output), keyword("x"), List.of()).withConfiguration(TEST_CFG);
            assertEquals(Set.of("k"), filledNames(value));
        }
    }

    /**
     * Where the column comes from does not matter, also through merges: whether a branch holds it as metadata, as nulls or computes it,
     * and however deep the unions are nested, a {@code *} leaves it alone.
     */
    public void testAllColumnsLeaveAColumnWithAnUnderscoreNameAloneWhateverTheBranchesHold() {
        for (String name : List.of("_index", "_score", "_foo")) {
            Attribute metadata = new MetadataAttribute(Source.EMPTY, name, DataType.KEYWORD, false);
            Attribute k = getFieldAttribute("k", DataType.KEYWORD);
            Attribute merged = new ReferenceAttribute(Source.EMPTY, name, DataType.KEYWORD);
            List<Attribute> output = List.of(merged, k);
            LogicalPlan live = childWith(List.of(metadata, k));
            LogicalPlan nulls = withNullColumn(childWith(List.of(k)), name);
            LogicalPlan computed = withComputedColumn(childWith(List.of(k)), name, k);

            for (UnionAll union : List.of(
                unionOf(output, live),
                unionOf(output, nulls),
                unionOf(output, computed),
                unionOf(output, live, nulls),
                unionOf(output, computed, nulls),
                unionOf(output, computed, live)
            )) {
                FillNull fill = allFields(output).replaceChild(union).withConfiguration(TEST_CFG);
                assertEquals(Set.of("k"), filledNames(fill));
            }

            LogicalPlan nested = computed;
            Attribute outer = merged;
            for (int depth = 0; depth < 40; depth++) {
                outer = new ReferenceAttribute(Source.EMPTY, name, DataType.KEYWORD);
                nested = unionOf(List.of(outer, k), nested, nulls);
            }
            FillNull deep = allFields(List.of(outer, k)).replaceChild(nested).withConfiguration(TEST_CFG);
            assertEquals(Set.of("k"), filledNames(deep));
        }
    }

    public void testNamedReferenceWithAMetadataNameIsFilled() {
        Attribute metadata = new ReferenceAttribute(Source.EMPTY, "_index", DataType.KEYWORD);
        Attribute other = getFieldAttribute("k", DataType.KEYWORD);
        List<Attribute> output = List.of(metadata, other);
        for (List<NamedExpression> targets : List.of(List.<NamedExpression>of(metadata), List.<NamedExpression>of(other, metadata))) {
            FillNull fillNull = new FillNull(Source.EMPTY, unionWith(output), keyword("x"), targets).withConfiguration(TEST_CFG);
            assertTrue("naming _index fills it", filledNames(fillNull).contains("_index"));
        }
    }

    /** A column with an underscore name that is named is filled, alone or next to a {@code *}, as a metadata one is. */
    public void testNamedColumnWithAnUnderscoreNameIsFilled() {
        Attribute underscore = new ReferenceAttribute(Source.EMPTY, "_foo", DataType.KEYWORD);
        Attribute k = getFieldAttribute("k", DataType.KEYWORD);
        List<Attribute> output = List.of(underscore, k);
        FillNull named = new FillNull(Source.EMPTY, childWith(output), keyword("x"), List.<NamedExpression>of(underscore))
            .withConfiguration(TEST_CFG);
        assertEquals(Set.of("_foo"), filledNames(named));
    }

    /**
     * Columns that a wildcard pattern matched, which the targets are by the time {@link FillNull} sees them, are in scope, as naming
     * them is, whatever their name starts with. That the pattern expands to them is covered by
     * {@code fillNullPatternMatchingSeveralUnderscoreColumnsFillsThem} in {@code fillnull.csv-spec}.
     */
    public void testPatternMatchingColumnsWithAnUnderscoreNameFillsThem() {
        Attribute foo = new ReferenceAttribute(Source.EMPTY, "_foo", DataType.KEYWORD);
        Attribute fox = new ReferenceAttribute(Source.EMPTY, "_fox", DataType.KEYWORD);
        Attribute k = getFieldAttribute("k", DataType.KEYWORD);
        List<Attribute> output = List.of(foo, fox, k);
        FillNull pattern = new FillNull(Source.EMPTY, childWith(output), keyword("x"), startingWith("_fo", output)).withConfiguration(
            TEST_CFG
        );
        assertEquals(Set.of("_foo", "_fox"), filledNames(pattern));
    }

    /**
     * Types that have no default and that no value converts into, not even a string that would cast: ES|QL converts a string only to
     * datetime, date_nanos, ip, version and boolean. Both forms leave the column unchanged and report it.
     */
    private static final List<DataType> UNFILLABLE_TYPES = List.of(
        DataType.GEO_POINT,
        DataType.GEO_SHAPE,
        DataType.CARTESIAN_POINT,
        DataType.CARTESIAN_SHAPE,
        DataType.GEOHASH,
        DataType.GEOTILE,
        DataType.GEOHEX,
        DataType.DENSE_VECTOR,
        DataType.AGGREGATE_METRIC_DOUBLE,
        DataType.DATE_RANGE,
        DataType.DOUBLE_RANGE,
        DataType.HISTOGRAM,
        DataType.EXPONENTIAL_HISTOGRAM,
        DataType.TDIGEST,
        DataType.COUNTER_LONG,
        DataType.COUNTER_INTEGER,
        DataType.COUNTER_DOUBLE
    );

    /** Strings that parse as a value of a type that FILLNULL still does not convert a string into. */
    private static final Map<DataType, List<String>> VALID_STRINGS = Map.of(
        DataType.GEOTILE,
        List.of("4/8/5"),
        DataType.GEOHEX,
        List.of("841f059ffffffff")
    );

    /** The types that DEFAULT fills, because {@link FillNull#defaultForType} gives each of them a zero-like literal. */
    private static final Set<DataType> FILLED_BY_DEFAULT = Set.of(
        DataType.INTEGER,
        DataType.LONG,
        DataType.UNSIGNED_LONG,
        DataType.DOUBLE,
        DataType.KEYWORD,
        DataType.TEXT,
        DataType.BOOLEAN
    );

    public void testDefaultFillLeavesTypesWithoutADefaultUnchanged() {
        for (DataType type : UNFILLABLE_TYPES) {
            Attribute column = getFieldAttribute("c", type);
            FillNull materialized = materialize(allFields(List.of(column)), List.of(column), TEST_CFG);
            assertTrue("DEFAULT has no value for " + type, materialized.fillAliases().isEmpty());
            assertEquals(type + " is reported", Set.of("c"), unfillableNames(materialized));
        }
    }

    public void testStringFillLeavesTypesThatCannotTakeItUnchanged() {
        for (DataType type : UNFILLABLE_TYPES) {
            Attribute column = getFieldAttribute("c", type);
            List<String> values = new ArrayList<>(List.of("POINT(1 2)", "0", "{}"));
            // A string that is valid for the type, so that it is the type that refuses it and not a value that does not parse.
            values.addAll(VALID_STRINGS.getOrDefault(type, List.of()));
            for (String value : values) {
                FillNull fillNull = new FillNull(Source.EMPTY, childWith(List.of(column)), keyword(value), List.of(column));
                FillNull materialized = materialize(fillNull, List.of(column), TEST_CFG);
                assertTrue("[" + value + "] is not converted into " + type, materialized.fillAliases().isEmpty());
                assertEquals(type + " is reported", Set.of("c"), unfillableNames(materialized));
            }
        }
    }

    public void testNumericFillLeavesTypesThatCannotTakeItUnchanged() {
        for (DataType type : UNFILLABLE_TYPES) {
            Attribute column = getFieldAttribute("c", type);
            List<Literal> fills = List.of(
                new Literal(Source.EMPTY, 0, DataType.INTEGER),
                new Literal(Source.EMPTY, 0L, DataType.LONG),
                new Literal(Source.EMPTY, 0.0, DataType.DOUBLE)
            );
            for (Literal fill : fills) {
                FillNull fillNull = new FillNull(Source.EMPTY, childWith(List.of(column)), fill, List.of(column));
                FillNull materialized = materialize(fillNull, List.of(column), TEST_CFG);
                assertTrue(fill + " is not converted into " + type, materialized.fillAliases().isEmpty());
                assertEquals(type + " is reported", Set.of("c"), unfillableNames(materialized));
            }
        }
    }

    /**
     * Every type a column can carry into a result is either one DEFAULT fills or one FILLNULL reports as un-fillable: unfilled and
     * unreported is the one outcome FILLNULL must never produce. Driving this off {@link DataType#isRepresentableInOutput} rather than
     * the hand-kept {@link #UNFILLABLE_TYPES} matrix means a type added to ES|QL has to be classified here before it can slip through
     * silently, which the fixed matrix cannot catch on its own.
     */
    public void testEveryRepresentableColumnTypeIsEitherFilledByDefaultOrReported() {
        for (DataType type : DataType.values()) {
            if (DataType.isRepresentableInOutput(type) == false
                || type == DataType.NULL             // a NULL column has its own coverage, see testNullTypedColumnIsSkipped
                || type == DataType.UNSUPPORTED      // only an UnsupportedAttribute, see testUnsupportedColumnIsReportedUnlessAlwaysNull
                || type == DataType.NESTED           // holds a value only as a nested parent, see
                                                     // testNestedColumnIsReportedUnlessAlwaysNull
                || type == DataType.SOURCE           // _source/_tsid: a bare `*` skips them by their underscore names and no mapped
                || type == DataType.TSID_DATA_TYPE) {// field carries them; the renamed case is testRenamedSourceAndTsidColumnsAreReported
                continue;
            }
            Attribute column = getFieldAttribute("c", type);
            FillNull materialized = materialize(allFields(List.of(column)), List.of(column), TEST_CFG);
            if (FILLED_BY_DEFAULT.contains(type)) {
                assertEquals(type + " has a DEFAULT, so it is filled", Set.of("c"), filledNames(materialized));
                assertTrue(type + " is filled, so it must not also be reported", unfillableNames(materialized).isEmpty());
            } else {
                assertTrue(type + " has no DEFAULT, so DEFAULT must leave it unchanged", materialized.fillAliases().isEmpty());
                assertEquals(type + " must be reported, not silently dropped", Set.of("c"), unfillableNames(materialized));
            }
        }
    }

    /**
     * An {@link UnsupportedAttribute} column has no type to fill it as, so it is never filled. One that may hold values, like a field the
     * indices map to conflicting types, is reported as left unchanged; one that is {@link UnsupportedAttribute#isAlwaysNull() always
     * null}, like a field of a type ES|QL does not support, holds nothing a fill would replace, so it is not.
     */
    public void testUnsupportedColumnIsReportedUnlessAlwaysNull() {
        Attribute mayHoldValues = new UnsupportedAttribute(
            Source.EMPTY,
            "may_hold_values",
            new UnsupportedEsField("may_hold_values", List.of("keyword", "long")),
            "Cannot use field [may_hold_values] due to ambiguities being mapped as [2] incompatible types"
        );
        Attribute alwaysNull = UnsupportedAttribute.ofUnsupportedType(
            Source.EMPTY,
            "always_null",
            new UnsupportedEsField("always_null", List.of("flattened"))
        );
        List<Attribute> output = List.of(mayHoldValues, alwaysNull);
        for (Expression fill : Arrays.asList(null, keyword("x"), new Literal(Source.EMPTY, 0, DataType.INTEGER))) {
            FillNull fillNull = new FillNull(Source.EMPTY, childWith(output), fill, List.of(), true);
            FillNull materialized = materialize(fillNull, output, TEST_CFG);
            assertTrue("an unsupported column is never filled", materialized.fillAliases().isEmpty());
            assertEquals(Set.of("may_hold_values"), unfillableNames(materialized));
        }
    }

    /**
     * A nested column has no type to fill it as, so it is never filled. The parent of an index's nested objects that holds them, as its
     * field carries their fields, is reported as left unchanged; a nested column that holds no value is always null, so it is not.
     */
    public void testNestedColumnIsReportedUnlessAlwaysNull() {
        EsField plain = new EsField("always_null", DataType.NESTED, Map.of(), false, EsField.TimeSeriesFieldType.NONE);
        Attribute holdsValue = new FieldAttribute(
            Source.EMPTY,
            "holds_value",
            new NestedEsField(
                new EsField("holds_value", DataType.NESTED, Map.of(), false, EsField.TimeSeriesFieldType.NONE),
                Map.of("qty", new EsField("qty", DataType.LONG, Map.of(), true, EsField.TimeSeriesFieldType.NONE)),
                Set.of()
            )
        );
        Attribute alwaysNull = new FieldAttribute(Source.EMPTY, "always_null", plain);
        List<Attribute> output = List.of(holdsValue, alwaysNull);
        FillNull materialized = materialize(allFields(output), output, TEST_CFG);
        assertTrue("a nested column is never filled", materialized.fillAliases().isEmpty());
        assertEquals(Set.of("holds_value"), unfillableNames(materialized));
    }

    /**
     * {@code RENAME _source AS s} (or {@code _tsid}) strips the underscore, so the column is no longer left alone by name and a bare
     * {@code *} targets it as an ordinary {@link ReferenceAttribute}. Neither type has a default, so it must be reported, not silently
     * skipped. {@link #testEveryRepresentableColumnTypeIsEitherFilledByDefaultOrReported} excludes these two types because a bare
     * {@code *} skips _source/_tsid by their underscore names and no mapped field carries them; this covers the one way they reach a
     * {@code *} under an ordinary name.
     */
    public void testRenamedSourceAndTsidColumnsAreReported() {
        for (DataType type : List.of(DataType.SOURCE, DataType.TSID_DATA_TYPE)) {
            Attribute renamed = new ReferenceAttribute(Source.EMPTY, "renamed", type);
            List<Attribute> output = List.of(renamed);
            FillNull materialized = materialize(allFields(output), output, TEST_CFG);
            assertTrue(type + " has no default, so it is left unchanged", materialized.fillAliases().isEmpty());
            assertEquals(
                type + " under an ordinary name must be reported, not silently skipped",
                Set.of("renamed"),
                unfillableNames(materialized)
            );
        }
    }

    public void testOutputKeepsTheChildIdsAndTurnsFilledColumnsIntoReferences() {
        Attribute i = getFieldAttribute("i", DataType.INTEGER);
        Attribute d = getFieldAttribute("d", DataType.DATETIME);
        List<Attribute> output = List.of(i, d);

        FillNull unconfigured = allFields(output);
        FillNull materialized = materialize(unconfigured, output, TEST_CFG);

        assertEquals(output, unconfigured.output());
        Attribute filled = materialized.output().get(0);
        assertTrue(filled instanceof ReferenceAttribute);
        assertEquals(i.id(), filled.id());
        assertEquals(i.dataType(), filled.dataType());
        assertSame(d, materialized.output().get(1));
        assertEquals(Set.of("i"), filledNames(materialized));
    }

    public void testFillAliasesFollowTheCurrentChildOutput() {
        Attribute asLong = getFieldAttribute("c", DataType.LONG);
        FillNull first = materialize(allFields(List.of(asLong)), List.of(asLong), TEST_CFG);
        assertEquals(DataType.LONG, aliasFor(first, "c").dataType());

        Attribute asInt = getFieldAttribute("c", DataType.INTEGER);
        Attribute injected = getFieldAttribute("loaded", DataType.KEYWORD);
        FillNull second = first.replaceChild(childWith(List.of(asInt, injected)));

        assertEquals(DataType.INTEGER, aliasFor(second, "c").dataType());
        assertEquals(asInt, ((Coalesce) aliasFor(second, "c").child()).children().get(0));
        assertEquals(Set.of("c", "loaded"), filledNames(second));
        assertEquals(List.of(asInt.id(), injected.id()), second.output().stream().map(Attribute::id).toList());
        assertEquals(DataType.INTEGER, second.output().get(0).dataType());
    }

    public void testReplaceChildReResolvesTheTargets() {
        Attribute first = getFieldAttribute("f_one", DataType.KEYWORD);
        Attribute other = getFieldAttribute("other", DataType.KEYWORD);
        FillNull fillNull = new FillNull(Source.EMPTY, childWith(List.of(first, other)), keyword("x"), List.of()).withTargetResolver(
            input -> startingWith("f_", input)
        ).withConfiguration(TEST_CFG);
        assertEquals(List.of(first), fillNull.targetFields());

        Attribute loaded = getFieldAttribute("f_loaded", DataType.KEYWORD);
        FillNull rebuilt = fillNull.replaceChild(childWith(List.of(first, other, loaded)));

        assertEquals(List.of(first, loaded), rebuilt.targetFields());
        assertEquals(Set.of("f_one", "f_loaded"), filledNames(rebuilt));
        assertNotNull(rebuilt.targetResolver());
        assertTrue(rebuilt.expressionsResolved());
    }

    public void testPropertyRebuildKeepsTheTargetResolverAndConfiguration() {
        Attribute first = getFieldAttribute("f_one", DataType.KEYWORD);
        FillNull fillNull = new FillNull(Source.EMPTY, childWith(List.of(first)), keyword("x"), List.of()).withTargetResolver(
            input -> startingWith("f_", input)
        ).withConfiguration(TEST_CFG);

        FillNull rebuilt = (FillNull) fillNull.transformExpressionsOnly(Literal.class, l -> keyword("y"));
        assertTrue(rebuilt.expressionsResolved());

        Attribute loaded = getFieldAttribute("f_loaded", DataType.KEYWORD);
        assertEquals(List.of(first, loaded), rebuilt.replaceChild(childWith(List.of(first, loaded))).targetFields());
    }

    public void testExpandReplacesOnlyTheFilledColumnsInPlace() {
        Attribute i = getFieldAttribute("i", DataType.INTEGER);
        Attribute d = getFieldAttribute("d", DataType.DATETIME);
        Attribute s = getFieldAttribute("s", DataType.KEYWORD);
        List<Attribute> output = List.of(i, d, s);

        LogicalPlan expanded = FillNull.expandAll(materialize(allFields(output), output, TEST_CFG));

        Project project = (Project) expanded;
        Eval eval = (Eval) project.child();
        assertEquals(List.of("i", "s"), Expressions.names(eval.fields()));
        List<Attribute> expandedOutput = expanded.output();
        assertEquals(List.of("i", "d", "s"), Expressions.names(expandedOutput));
        assertEquals(eval.fields().get(0).id(), expandedOutput.get(0).id());
        assertEquals(d, expandedOutput.get(1));
        assertEquals(eval.fields().get(1).id(), expandedOutput.get(2).id());
        assertNotEquals(i.id(), expandedOutput.get(0).id());
    }

    public void testExpandWithNothingToFillIsTheChild() {
        Attribute d = getFieldAttribute("d", DataType.DATETIME);
        FillNull fillNull = materialize(allFields(List.of(d)), List.of(d), TEST_CFG);
        assertSame(fillNull.child(), FillNull.expandAll(fillNull));
    }

    /**
     * FILLNULL changes a column's null positions, never its type. {@link Coalesce} normalizes its own type to
     * {@code keyword}, so a {@code text} column would be silently re-typed without the {@code TO_TEXT} wrapper.
     */
    public void testFillingATextColumnKeepsItText() {
        Attribute t = getFieldAttribute("t", DataType.TEXT);
        Attribute k = getFieldAttribute("k", DataType.KEYWORD);
        List<Attribute> output = List.of(t, k);

        FillNull materialized = materialize(allFields(output), output, TEST_CFG);
        assertEquals("a text column must stay text", DataType.TEXT, aliasFor(materialized, "t").dataType());
        assertEquals("a keyword column stays keyword", DataType.KEYWORD, aliasFor(materialized, "k").dataType());
        assertTrue("the text fill is wrapped in TO_TEXT", aliasFor(materialized, "t").child() instanceof ToText);
        assertTrue("the keyword fill is not wrapped", aliasFor(materialized, "k").child() instanceof Coalesce);
        // The output schema the rest of the plan sees must carry the original types too.
        assertEquals(DataType.TEXT, materialized.output().get(0).dataType());
        assertEquals(DataType.KEYWORD, materialized.output().get(1).dataType());
    }

    public void testNullTypedColumnIsSkipped() {
        Attribute nullCol = getFieldAttribute("n", DataType.NULL);
        List<Attribute> output = List.of(nullCol);
        FillNull materialized = materialize(allFields(output), output, TEST_CFG);
        assertTrue("NULL-typed columns cannot be promoted and must be left unchanged", materialized.fillAliases().isEmpty());
    }

    public void testFillWithNullLiteralIsNoOp() {
        Attribute s = getFieldAttribute("s", DataType.KEYWORD);
        Literal nullFill = new Literal(Source.EMPTY, null, DataType.KEYWORD);
        FillNull fillNull = new FillNull(Source.EMPTY, childWith(List.of(s)), nullFill, List.of(s));
        FillNull materialized = materialize(fillNull, List.of(s), TEST_CFG);
        assertTrue("FILLNULL WITH null must not rewrite any column", materialized.fillAliases().isEmpty());
    }

    public void testAllFieldsOutOfRangeFillIsSkipped() {
        Attribute intCol = getFieldAttribute("i", DataType.INTEGER);
        Literal outOfRange = new Literal(Source.EMPTY, (long) Integer.MAX_VALUE + 1, DataType.LONG);
        FillNull fillNull = new FillNull(Source.EMPTY, childWith(List.of(intCol)), outOfRange, List.of());
        FillNull materialized = materialize(fillNull, List.of(intCol), TEST_CFG);
        assertTrue("an out-of-range fill value must not be applied", materialized.fillAliases().isEmpty());
        assertEquals("and the column is reported", Set.of("i"), unfillableNames(materialized));
    }

    public void testWholeNumberFillIntoUnsignedLongColumnIsApplied() {
        Attribute ul = getFieldAttribute("ul", DataType.UNSIGNED_LONG);
        for (Literal fill : List.of(
            new Literal(Source.EMPTY, 7, DataType.INTEGER),
            new Literal(Source.EMPTY, 7L, DataType.LONG),
            new Literal(Source.EMPTY, 0L, DataType.LONG),
            new Literal(Source.EMPTY, Long.MAX_VALUE, DataType.LONG)
        )) {
            FillNull fillNull = new FillNull(Source.EMPTY, childWith(List.of(ul)), fill, List.of());
            FillNull materialized = materialize(fillNull, List.of(ul), TEST_CFG);
            assertEquals(fill + " is applied", 1, materialized.fillAliases().size());
            assertEquals(Set.of(), unfillableNames(materialized));
            Coalesce coalesce = (Coalesce) aliasFor(materialized, "ul").child();
            Literal filled = (Literal) coalesce.children().get(1);
            assertEquals(DataType.UNSIGNED_LONG, filled.dataType());
            // The literal carries the long encoding of unsigned_long values, which is not the value itself above Long.MAX_VALUE
            assertEquals(
                NumericUtils.asLongUnsigned(BigInteger.valueOf(((Number) fill.value()).longValue())),
                ((Number) filled.value()).longValue()
            );
        }
    }

    public void testNegativeFillIntoUnsignedLongColumnIsSkipped() {
        Attribute ul = getFieldAttribute("ul", DataType.UNSIGNED_LONG);
        for (Literal fill : List.of(new Literal(Source.EMPTY, -1, DataType.INTEGER), new Literal(Source.EMPTY, -1L, DataType.LONG))) {
            FillNull fillNull = new FillNull(Source.EMPTY, childWith(List.of(ul)), fill, List.of());
            FillNull materialized = materialize(fillNull, List.of(ul), TEST_CFG);
            assertTrue(fill + " does not fit unsigned_long", materialized.fillAliases().isEmpty());
            assertEquals("and the column is reported", Set.of("ul"), unfillableNames(materialized));
        }
    }

    public void testFractionalFillIntoUnsignedLongColumnIsSkipped() {
        Attribute ul = getFieldAttribute("ul", DataType.UNSIGNED_LONG);
        Literal fill = new Literal(Source.EMPTY, 0.5, DataType.DOUBLE);
        FillNull fillNull = new FillNull(Source.EMPTY, childWith(List.of(ul)), fill, List.of());
        FillNull materialized = materialize(fillNull, List.of(ul), TEST_CFG);
        assertTrue("a fractional value does not convert to unsigned_long exactly", materialized.fillAliases().isEmpty());
        assertEquals("and the column is reported", Set.of("ul"), unfillableNames(materialized));
    }

    public void testUnsignedLongFillIntoLongColumnIsSkipped() {
        Attribute l = getFieldAttribute("l", DataType.LONG);
        Literal fill = new Literal(
            Source.EMPTY,
            NumericUtils.asLongUnsigned(new BigInteger("18446744073709551615")),
            DataType.UNSIGNED_LONG
        );
        FillNull fillNull = new FillNull(Source.EMPTY, childWith(List.of(l)), fill, List.of());
        FillNull materialized = materialize(fillNull, List.of(l), TEST_CFG);
        assertTrue("a value above Long.MAX_VALUE does not fit a long column", materialized.fillAliases().isEmpty());
        assertEquals("and the column is reported", Set.of("l"), unfillableNames(materialized));
    }

    public void testAllFieldsInRangeFillConvertsLiteralToColumnType() {
        Attribute intCol = getFieldAttribute("i", DataType.INTEGER);
        Literal inRange = new Literal(Source.EMPTY, 7L, DataType.LONG);
        FillNull fillNull = new FillNull(Source.EMPTY, childWith(List.of(intCol)), inRange, List.of());
        FillNull materialized = materialize(fillNull, List.of(intCol), TEST_CFG);
        assertEquals(1, materialized.fillAliases().size());
        assertEquals("the fill literal must be converted to the column type", DataType.INTEGER, aliasFor(materialized, "i").dataType());
    }

    public void testStringFillIsImplicitlyCastToDatetime() {
        Attribute d = getFieldAttribute("d", DataType.DATETIME);
        FillNull fillNull = new FillNull(Source.EMPTY, childWith(List.of(d)), keyword("2025-04-11T00:00:00.000Z"), List.of(d));
        FillNull materialized = materialize(fillNull, List.of(d), TEST_CFG);
        assertEquals(1, materialized.fillAliases().size());
        assertEquals("a string fill must be cast to the DATETIME column type", DataType.DATETIME, aliasFor(materialized, "d").dataType());
    }

    public void testStringFillIsImplicitlyCastToDateNanos() {
        Attribute d = getFieldAttribute("d", DataType.DATE_NANOS);
        FillNull fillNull = new FillNull(Source.EMPTY, childWith(List.of(d)), keyword("2025-04-11T00:00:00.000Z"), List.of(d));
        FillNull materialized = materialize(fillNull, List.of(d), TEST_CFG);
        assertEquals(1, materialized.fillAliases().size());
        assertEquals(
            "a string fill must be cast to the DATE_NANOS column type",
            DataType.DATE_NANOS,
            aliasFor(materialized, "d").dataType()
        );
    }

    public void testStringFillIsImplicitlyCastToBoolean() {
        Attribute b = getFieldAttribute("b", DataType.BOOLEAN);
        FillNull fillNull = new FillNull(Source.EMPTY, childWith(List.of(b)), keyword("true"), List.of(b));
        FillNull materialized = materialize(fillNull, List.of(b), TEST_CFG);
        assertEquals(1, materialized.fillAliases().size());
        assertEquals("a string fill must be cast to the BOOLEAN column type", DataType.BOOLEAN, aliasFor(materialized, "b").dataType());
    }

    public void testBooleanStringFillIsCaseInsensitive() {
        Attribute b = getFieldAttribute("b", DataType.BOOLEAN);
        for (String value : List.of("true", "TRUE", "True", "tRuE", "false", "FALSE", "False", "fAlSe")) {
            FillNull fillNull = new FillNull(Source.EMPTY, childWith(List.of(b)), keyword(value), List.of(b));
            FillNull materialized = materialize(fillNull, List.of(b), TEST_CFG);
            Literal fill = fillLiteralFor(materialized, "b");
            assertEquals("[" + value + "] must fill the BOOLEAN column", DataType.BOOLEAN, fill.dataType());
            assertEquals("[" + value + "] must fill the matching boolean", "true".equalsIgnoreCase(value), fill.value());
            assertTrue("[" + value + "] must not be reported", unfillableNames(materialized).isEmpty());
        }
    }

    public void testNonBooleanStringFillIntoBooleanIsSkipped() {
        Attribute b = getFieldAttribute("b", DataType.BOOLEAN);
        for (String value : List.of("banana", "yes", "no", "1", "0", "on", "off", "t", "", " true", "false ")) {
            FillNull fillNull = new FillNull(Source.EMPTY, childWith(List.of(b)), keyword(value), List.of(b));
            FillNull materialized = materialize(fillNull, List.of(b), TEST_CFG);
            assertTrue("[" + value + "] must not fill a BOOLEAN column", materialized.fillAliases().isEmpty());
            assertEquals("[" + value + "] must be reported", Set.of("b"), unfillableNames(materialized));
        }
    }

    public void testAllFieldsNonBooleanStringFillsStringsSkipsBoolean() {
        Attribute b = getFieldAttribute("b", DataType.BOOLEAN);
        Attribute k = getFieldAttribute("k", DataType.KEYWORD);
        List<Attribute> output = List.of(b, k);
        FillNull fillNull = new FillNull(Source.EMPTY, childWith(output), keyword("banana"), List.of(), true);
        FillNull materialized = materialize(fillNull, output, TEST_CFG);
        assertEquals("only the KEYWORD column takes a non-boolean string", Set.of("k"), filledNames(materialized));
        assertEquals("the BOOLEAN column is reported", Set.of("b"), unfillableNames(materialized));
    }

    public void testStringFillIsImplicitlyCastToIp() {
        Attribute ip = getFieldAttribute("addr", DataType.IP);
        FillNull fillNull = new FillNull(Source.EMPTY, childWith(List.of(ip)), keyword("1.2.3.4"), List.of(ip));
        FillNull materialized = materialize(fillNull, List.of(ip), TEST_CFG);
        assertEquals(1, materialized.fillAliases().size());
        assertEquals("a string fill must be cast to the IP column type", DataType.IP, aliasFor(materialized, "addr").dataType());
    }

    public void testStringFillIsImplicitlyCastToVersion() {
        Attribute v = getFieldAttribute("ver", DataType.VERSION);
        FillNull fillNull = new FillNull(Source.EMPTY, childWith(List.of(v)), keyword("1.2.3"), List.of(v));
        FillNull materialized = materialize(fillNull, List.of(v), TEST_CFG);
        assertEquals(1, materialized.fillAliases().size());
        assertEquals("a string fill must be cast to the VERSION column type", DataType.VERSION, aliasFor(materialized, "ver").dataType());
    }

    public void testUnparsableStringDateFillIsSkipped() {
        Attribute d = getFieldAttribute("d", DataType.DATETIME);
        FillNull fillNull = new FillNull(Source.EMPTY, childWith(List.of(d)), keyword("not-a-date"), List.of(d));
        FillNull materialized = materialize(fillNull, List.of(d), TEST_CFG);
        assertTrue("an unparsable date fill must not produce an alias", materialized.fillAliases().isEmpty());
    }

    public void testUnfillableTargetsForExplicitDateFieldWithoutWith() {
        Attribute d = getFieldAttribute("d", DataType.DATETIME);
        FillNull fillNull = new FillNull(Source.EMPTY, childWith(List.of(d)), null, List.of(d));
        FillNull materialized = materialize(fillNull, List.of(d), TEST_CFG);
        assertEquals("a targeted date field without WITH is un-fillable", Set.of("d"), unfillableNames(materialized));
    }

    public void testUnfillableTargetsForAllFieldsFormListsUnfillableColumns() {
        Attribute i = getFieldAttribute("i", DataType.INTEGER);
        Attribute d = getFieldAttribute("d", DataType.DATETIME);
        Attribute ip = getFieldAttribute("addr", DataType.IP);
        List<Attribute> output = List.of(i, d, ip);
        FillNull materialized = materialize(allFields(output), output, TEST_CFG);
        assertEquals("only the un-fillable columns are reported", Set.of("d", "addr"), unfillableNames(materialized));
    }

    public void testUnfillableTargetsForNullTypedField() {
        Attribute n = getFieldAttribute("n", DataType.NULL);
        FillNull fillNull = new FillNull(Source.EMPTY, childWith(List.of(n)), null, List.of(n));
        FillNull materialized = materialize(fillNull, List.of(n), TEST_CFG);
        assertEquals("a NULL-typed targeted field is un-fillable", Set.of("n"), unfillableNames(materialized));
    }

    public void testFillableTargetHasNoUnfillableEntry() {
        Attribute i = getFieldAttribute("i", DataType.INTEGER);
        FillNull fillNull = new FillNull(Source.EMPTY, childWith(List.of(i)), null, List.of(i));
        FillNull materialized = materialize(fillNull, List.of(i), TEST_CFG);
        assertTrue("a fillable target must not be reported as un-fillable", unfillableNames(materialized).isEmpty());
    }

    public void testExpressionsResolvedRequiresTheConfiguration() {
        Attribute i = getFieldAttribute("i", DataType.INTEGER);
        FillNull beforeMaterialize = new FillNull(Source.EMPTY, childWith(List.of(i)), null, List.of(i));
        assertFalse("a node without the Configuration must report unresolved so ResolveRefs runs", beforeMaterialize.expressionsResolved());
        assertTrue(beforeMaterialize.fillAliases().isEmpty());

        FillNull materialized = materialize(beforeMaterialize, List.of(i), TEST_CFG);
        assertTrue("a node with resolved inputs and the Configuration is resolved", materialized.expressionsResolved());
    }

    public void testReMaterializeIsIdempotent() {
        Attribute i = getFieldAttribute("i", DataType.INTEGER);
        Attribute s = getFieldAttribute("s", DataType.KEYWORD);
        // A TEXT column's alias reports KEYWORD, the shape most at risk of being rebuilt with a fresh id every pass.
        Attribute t = getFieldAttribute("t", DataType.TEXT);
        // An un-fillable column never gets an alias and must not make the node churn either.
        Attribute d = getFieldAttribute("d", DataType.DATETIME);
        List<Attribute> output = List.of(i, s, t, d);

        FillNull first = materialize(allFields(output), output, TEST_CFG);
        FillNull second = materialize(first, output, TEST_CFG);
        assertEquals("re-materializing against an unchanged child output must be a no-op", first, second);
        assertEquals(first.hashCode(), second.hashCode());
    }

    public void testReMaterializeIsIdempotentForTargetedFields() {
        Attribute i = getFieldAttribute("i", DataType.INTEGER);
        Attribute s = getFieldAttribute("s", DataType.KEYWORD);
        List<Attribute> output = List.of(i, s);
        FillNull fillNull = new FillNull(Source.EMPTY, childWith(output), null, List.of(i));

        FillNull first = materialize(fillNull, output, TEST_CFG);
        assertEquals(Set.of("i"), filledNames(first));
        assertEquals("a targeted FILLNULL must also be idempotent", first, materialize(first, output, TEST_CFG));

        // an unrelated column appearing later changes nothing for a targeted FILLNULL, so re-materializing must leave the node untouched
        Attribute injected = getFieldAttribute("loaded", DataType.LONG);
        FillNull afterInjection = materialize(first, List.of(i, s, injected), TEST_CFG);
        assertEquals("an injected non-target column must not alter the fill aliases", Set.of("i"), filledNames(afterInjection));
        assertTrue(afterInjection.expressionsResolved());
    }

    /**
     * SET unmapped_fields="nullify" injects a NULL-typed column, which can never be filled.
     */
    public void testReplaceChildWithAnInjectedNullTypedColumnStaysResolved() {
        Attribute i = getFieldAttribute("i", DataType.INTEGER);
        FillNull materialized = materialize(allFields(List.of(i)), List.of(i), TEST_CFG);

        Attribute nullified = getFieldAttribute("nullified", DataType.NULL);
        FillNull rebuilt = materialized.replaceChild(childWith(List.of(i, nullified)));
        assertEquals("an un-fillable NULL column adds no alias", Set.of("i"), filledNames(rebuilt));
        assertTrue("and must not wedge the node", rebuilt.expressionsResolved());
    }

    public void testReplaceChildWithAnInjectedUnfillableColumnStaysResolved() {
        Attribute i = getFieldAttribute("i", DataType.INTEGER);
        Literal zero = new Literal(Source.EMPTY, 0, DataType.INTEGER);
        FillNull fillNull = new FillNull(Source.EMPTY, childWith(List.of(i)), zero, List.of(), true);
        FillNull materialized = materialize(fillNull, List.of(i), TEST_CFG);
        assertEquals(Set.of("i"), filledNames(materialized));

        Attribute injected = getFieldAttribute("loaded", DataType.KEYWORD);
        FillNull rebuilt = materialized.replaceChild(childWith(List.of(i, injected)));
        assertEquals("an INTEGER value cannot fill a KEYWORD column, so no alias is added", Set.of("i"), filledNames(rebuilt));
        assertTrue("and the node must still be resolved", rebuilt.expressionsResolved());
    }

    /** A targeted FILLNULL does not care about a column it never fills. */
    public void testReplaceChildWithAnInjectedNonTargetColumnStaysResolved() {
        Attribute i = getFieldAttribute("i", DataType.INTEGER);
        Attribute s = getFieldAttribute("s", DataType.KEYWORD);
        FillNull fillNull = new FillNull(Source.EMPTY, childWith(List.of(i, s)), null, List.of(i));
        FillNull materialized = materialize(fillNull, List.of(i, s), TEST_CFG);

        Attribute injected = getFieldAttribute("loaded", DataType.KEYWORD);
        FillNull rebuilt = materialized.replaceChild(childWith(List.of(i, s, injected)));
        assertEquals(Set.of("i"), filledNames(rebuilt));
        assertTrue(rebuilt.expressionsResolved());
    }

    /** A retyped target is rebuilt by replaceChild, with no intermediate unresolved state. */
    public void testReplaceChildRebuildsARetypedTarget() {
        Attribute asLong = getFieldAttribute("c", DataType.LONG);
        FillNull materialized = materialize(
            new FillNull(Source.EMPTY, childWith(List.of(asLong)), null, List.of(asLong)),
            List.of(asLong),
            TEST_CFG
        );
        assertEquals(DataType.LONG, aliasFor(materialized, "c").dataType());

        Attribute asInt = getFieldAttribute("c", DataType.INTEGER);
        FillNull rebuilt = materialized.replaceChild(childWith(List.of(asInt)));
        assertEquals("the alias must follow the new column type", DataType.INTEGER, aliasFor(rebuilt, "c").dataType());
        assertTrue(rebuilt.expressionsResolved());
    }

    /** {@code ON *} means every user column, not internal ones. */
    public void testAllFieldsSkipsMetadataAndSyntheticColumns() {
        Attribute i = getFieldAttribute("i", DataType.INTEGER);
        Attribute index = new MetadataAttribute(Source.EMPTY, "_index", DataType.KEYWORD, true);
        Attribute synthetic = new ReferenceAttribute(
            Source.EMPTY,
            null,
            "$$c$converted_to$keyword",
            DataType.KEYWORD,
            Nullability.TRUE,
            null,
            true
        );
        List<Attribute> output = List.of(i, index, synthetic);

        FillNull materialized = materialize(allFields(output), output, TEST_CFG);
        assertEquals("only the user column is filled", Set.of("i"), filledNames(materialized));
    }

    public void testAllFieldsSkipsTheUnmappedFieldsColumn() {
        Attribute s = getFieldAttribute("s", DataType.KEYWORD);
        Attribute unmappedFields = new UnmappedFieldsAttribute(Source.EMPTY, UnmappedFieldsPattern.ALL);
        List<Attribute> output = List.of(s, unmappedFields);

        FillNull materialized = materialize(allFields(output), output, TEST_CFG);
        assertEquals("only the user column is filled", Set.of("s"), filledNames(materialized));
        assertEquals("and the LOAD_ALL column is not reported as unfillable", Set.of(), unfillableNames(materialized));
    }

    /** An explicitly named metadata column is still honoured, matching how the language treats metadata elsewhere. */
    public void testExplicitlyTargetedMetadataColumnIsFilled() {
        Attribute index = new MetadataAttribute(Source.EMPTY, "_index", DataType.KEYWORD, true);
        FillNull fillNull = new FillNull(Source.EMPTY, childWith(List.of(index)), keyword("unknown"), List.of(index));
        assertEquals(Set.of("_index"), filledNames(materialize(fillNull, List.of(index), TEST_CFG)));
    }

    /**
     * Naming a metadata column alongside a {@code *} must fill it exactly as naming it alone does. What a column does
     * cannot depend on whether a {@code *} happens to share the target list - that is the whole point of the contract.
     * It must also not be silently dropped: unfilled and unreported is the one outcome FILLNULL must never produce.
     */
    public void testMetadataColumnNamedAlongsideStarIsStillFilled() {
        Attribute i = getFieldAttribute("i", DataType.INTEGER);
        Attribute index = new MetadataAttribute(Source.EMPTY, "_index", DataType.KEYWORD, true);
        List<Attribute> output = List.of(i, index);
        FillNull fillNull = new FillNull(Source.EMPTY, childWith(output), keyword("unknown"), List.of(index), true);

        FillNull materialized = materialize(fillNull, output, TEST_CFG);
        assertEquals("the named metadata column is filled; `i` cannot take a keyword", Set.of("_index"), filledNames(materialized));
        assertEquals("and `i` is reported, not dropped", Set.of("i"), unfillableNames(materialized));
    }

    /** A metadata column that is only swept up by `*` stays out of scope entirely - neither filled nor reported. */
    public void testMetadataColumnIsUntouchedByABareStar() {
        Attribute s = getFieldAttribute("s", DataType.KEYWORD);
        Attribute index = new MetadataAttribute(Source.EMPTY, "_index", DataType.KEYWORD, true);
        List<Attribute> output = List.of(s, index);

        FillNull materialized = materialize(allFields(output), output, TEST_CFG);
        assertEquals(Set.of("s"), filledNames(materialized));
        assertTrue("_index was never in scope, so it is not reported either", unfillableNames(materialized).isEmpty());
    }

    /**
     * {@code SET time_zone = "+10:00"; ROW foo_date = NULL::date_nanos | FILLNULL "1970-01-01T05:00:00" ON foo_date}.
     * At +10:00 the zone-less literal is 1969-12-31T19:00:00Z, which {@code DateUtils.toLong} rejects as before the
     * date_nanos epoch, so nothing is filled and the explicitly targeted column is reported. The same literal fits
     * under UTC - the verdict follows the query time zone, so the alias derivation must use the query Configuration
     * rather than deriving fillability without one.
     */
    public void testDateNanosFillRejectedOnlyUnderQueryTimeZone() {
        Attribute d = getFieldAttribute("foo_date", DataType.DATE_NANOS);
        FillNull fillNull = new FillNull(Source.EMPTY, childWith(List.of(d)), keyword("1970-01-01T05:00:00"), List.of(d));

        FillNull atPlusTen = materialize(fillNull, List.of(d), cfgWithZone("+10:00"));
        assertTrue("1969-12-31T19:00:00Z is out of date_nanos range, so no fill alias is built", atPlusTen.fillAliases().isEmpty());
        assertEquals("the column is reported as un-fillable, and warned about", Set.of("foo_date"), unfillableNames(atPlusTen));

        FillNull atUtc = materialize(fillNull, List.of(d), cfgWithZone("Z"));
        assertEquals("the very same literal is in range under UTC", 1, atUtc.fillAliases().size());
        assertEquals(5L * 3600 * 1_000_000_000L, fillLiteralFor(atUtc, "foo_date").value());
        assertTrue("a filled column must not be reported", unfillableNames(atUtc).isEmpty());
    }

    /**
     * {@code SET time_zone = "-10:00"; ROW foo_date = NULL::date_nanos | FILLNULL "1969-12-31T20:00:00" ON foo_date}.
     * The mirror image of {@link #testDateNanosFillRejectedOnlyUnderQueryTimeZone}: at -10:00 the literal is
     * 1970-01-01T06:00:00Z and fills, while under UTC it is pre-epoch and is not applied. Ignoring the time zone here
     * would silently leave the column unfilled.
     */
    public void testDateNanosFillAcceptedOnlyUnderQueryTimeZone() {
        Attribute d = getFieldAttribute("foo_date", DataType.DATE_NANOS);
        FillNull fillNull = new FillNull(Source.EMPTY, childWith(List.of(d)), keyword("1969-12-31T20:00:00"), List.of(d));

        FillNull atMinusTen = materialize(fillNull, List.of(d), cfgWithZone("-10:00"));
        assertEquals("1970-01-01T06:00:00Z is in date_nanos range", 1, atMinusTen.fillAliases().size());
        assertEquals(DataType.DATE_NANOS, aliasFor(atMinusTen, "foo_date").dataType());
        assertEquals(6L * 3600 * 1_000_000_000L, fillLiteralFor(atMinusTen, "foo_date").value());
        assertTrue(unfillableNames(atMinusTen).isEmpty());

        FillNull atUtc = materialize(fillNull, List.of(d), cfgWithZone("Z"));
        assertTrue("the very same literal is pre-epoch under UTC", atUtc.fillAliases().isEmpty());
        assertEquals("so it is reported and warned about instead", Set.of("foo_date"), unfillableNames(atUtc));
    }

    /**
     * A DATETIME column accepts the literal under either zone (its range spans the epoch), so only the resulting
     * instant differs. This pins that the zone is threaded through for datetime too, not just date_nanos.
     */
    public void testDatetimeFillUsesQueryTimeZone() {
        Attribute d = getFieldAttribute("foo_date", DataType.DATETIME);
        FillNull fillNull = new FillNull(Source.EMPTY, childWith(List.of(d)), keyword("1970-01-01T05:00:00"), List.of(d));

        assertEquals(-5L * 3600 * 1000, fillLiteralFor(materialize(fillNull, List.of(d), cfgWithZone("+10:00")), "foo_date").value());
        assertEquals(5L * 3600 * 1000, fillLiteralFor(materialize(fillNull, List.of(d), cfgWithZone("Z")), "foo_date").value());
    }

    /**
     * {@code RATIONAL_TO_INT}/{@code RATIONAL_TO_LONG} round through {@code Math.round} rather than failing, so a
     * fractional fill would be silently altered on the way into an integral column. The conversion must be exactly
     * reversible.
     */
    public void testFractionalFillIntoIntegralColumnIsNotRounded() {
        Attribute i = getFieldAttribute("i", DataType.INTEGER);
        Literal fractional = new Literal(Source.EMPTY, 2.7, DataType.DOUBLE);
        FillNull fillNull = new FillNull(Source.EMPTY, childWith(List.of(i)), fractional, List.of(i));

        FillNull materialized = materialize(fillNull, List.of(i), TEST_CFG);
        assertTrue("2.7 must not be rounded to 3 behind the user's back", materialized.fillAliases().isEmpty());
        assertEquals("and is reported so the user is warned, not failed", Set.of("i"), unfillableNames(materialized));
    }

    public void testWholeDoubleFillIntoIntegralColumnIsAccepted() {
        Attribute i = getFieldAttribute("i", DataType.INTEGER);
        Literal whole = new Literal(Source.EMPTY, 2.0, DataType.DOUBLE);
        FillNull fillNull = new FillNull(Source.EMPTY, childWith(List.of(i)), whole, List.of(i));

        FillNull materialized = materialize(fillNull, List.of(i), TEST_CFG);
        assertEquals("2.0 round-trips exactly, so it fills", 1, materialized.fillAliases().size());
        assertEquals(2, fillLiteralFor(materialized, "i").value());
        assertTrue(unfillableNames(materialized).isEmpty());
    }

    /**
     * 2^53+1 is not representable as a double, so LONG -&gt; DOUBLE loses it. The round trip catches that even though
     * the forward conversion itself never throws.
     */
    public void testLongFillNotExactlyRepresentableAsDoubleIsRejected() {
        Attribute dbl = getFieldAttribute("d", DataType.DOUBLE);
        Literal notRepresentable = new Literal(Source.EMPTY, 9007199254740993L, DataType.LONG);
        FillNull fillNull = new FillNull(Source.EMPTY, childWith(List.of(dbl)), notRepresentable, List.of(dbl));

        FillNull materialized = materialize(fillNull, List.of(dbl), TEST_CFG);
        assertTrue("a long that does not survive the round trip to double must not be filled", materialized.fillAliases().isEmpty());
    }

    /** The all-fields form skips the same fractional value and reports it, exactly as a named target does. */
    public void testFractionalFillIntoIntegralColumnIsReportedForAllFields() {
        Attribute i = getFieldAttribute("i", DataType.INTEGER);
        Attribute dbl = getFieldAttribute("d", DataType.DOUBLE);
        List<Attribute> output = List.of(i, dbl);
        Literal fractional = new Literal(Source.EMPTY, 2.7, DataType.DOUBLE);
        FillNull fillNull = new FillNull(Source.EMPTY, childWith(output), fractional, List.of(), true);

        FillNull materialized = materialize(fillNull, output, TEST_CFG);
        assertEquals("only the double column takes the fractional value", Set.of("d"), filledNames(materialized));
        assertEquals("the skipped column is still reported, as it is for a named target", Set.of("i"), unfillableNames(materialized));
    }

    public void testDefaultForTypeCoversNumericStringBoolean() {
        assertEquals(0, ((Literal) FillNull.defaultForType(DataType.INTEGER)).value());
        assertEquals(0L, ((Literal) FillNull.defaultForType(DataType.LONG)).value());
        // Held as the unsigned-long encoding of 0, not a plain 0L - a plain 0L would render as 9223372036854775808.
        assertEquals(NumericUtils.ZERO_AS_UNSIGNED_LONG, ((Literal) FillNull.defaultForType(DataType.UNSIGNED_LONG)).value());
        assertEquals(0.0, ((Literal) FillNull.defaultForType(DataType.DOUBLE)).value());
        assertEquals(false, ((Literal) FillNull.defaultForType(DataType.BOOLEAN)).value());
        assertEquals(DataType.KEYWORD, FillNull.defaultForType(DataType.KEYWORD).dataType());
        assertEquals("a TEXT column takes a KEYWORD default literal", DataType.KEYWORD, FillNull.defaultForType(DataType.TEXT).dataType());
    }

    public void testDefaultForTypeSkipsUnsupportedTypes() {
        assertNull(FillNull.defaultForType(DataType.NULL));
        assertNull(FillNull.defaultForType(DataType.DATETIME));
        assertNull(FillNull.defaultForType(DataType.IP));
        assertNull(FillNull.defaultForType(DataType.VERSION));
    }
}

/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.analysis;

import org.elasticsearch.TransportVersion;
import org.elasticsearch.action.fieldcaps.FieldCapabilitiesIndexResponse;
import org.elasticsearch.action.fieldcaps.FieldCapabilitiesResponse;
import org.elasticsearch.action.fieldcaps.IndexFieldCapabilities;
import org.elasticsearch.action.fieldcaps.IndexFieldCapabilitiesBuilder;
import org.elasticsearch.index.IndexMode;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.EsqlTestUtils;
import org.elasticsearch.xpack.esql.TestAnalyzer;
import org.elasticsearch.xpack.esql.action.EsqlCapabilities;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.Expressions;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.expression.function.scalar.map.ChildRead;
import org.elasticsearch.xpack.esql.index.IndexResolution;
import org.elasticsearch.xpack.esql.plan.logical.EsRelation;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.join.SubqueryJoin;
import org.elasticsearch.xpack.esql.session.FieldNameUtils;
import org.elasticsearch.xpack.esql.session.IndexResolver;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.elasticsearch.xpack.esql.EsqlTestUtils.TEST_PARSER;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.analyzer;
import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasItem;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.not;

/**
 * The scope of a name under a map-like column, see {@link ChildReads} and {@link ChildReadsTests}: the name is resolved where it
 * is written, in the subquery of a join, of a {@code FROM} or of an {@code IN}, or in a branch of a {@code FORK}. There it is the
 * column of that name, else a child that is read from the most specific map-like column of that scope, and it adds no column to
 * any other scope.
 * <p>
 * Each query is analyzed twice:
 * <ul>
 * <li>{@link #withoutKeyColumns()} resolves the indices with the fields they map. A name under a {@code flattened} field is a
 * child there, which shows the rule on its own.</li>
 * <li>{@link #asResolvedFor(String)} resolves them the way a query does, which gives every index a keyword column for each name
 * that the query uses under one of its {@code flattened} fields, wherever in the query the name is written. That column is in
 * scope like any other column of the index, so it also shows up in scopes that never name it. The assertions marked
 * {@code TODO} pin that.</li>
 * </ul>
 * The scenarios are those of Julian (julian-elastic) in elastic/elasticsearch#171102 and elastic/elasticsearch#171314, written
 * for elastic/elasticsearch#170923.
 * <p>
 * The indices: {@code flat} maps {@code attrs} as {@code flattened}, {@code kw} maps a keyword {@code attrs.host} and no
 * {@code attrs}, {@code plain} has only an {@code id}, {@code flat_unsup} is a pattern of two indices that map {@code attrs} with
 * types that have no common one, and {@code nested_flat} maps {@code items} as {@code nested} with a {@code flattened}
 * {@code items.attrs} in it, where {@code nested_kw} maps a keyword {@code items.attrs.host}.
 */
public class ChildReadsInSubqueriesTests extends ESTestCase {

    private static final List<String> JOIN_TYPES = List.of("LEFT OUTER", "INNER");

    /** The queries have no {@code LIMIT}, and the warning about the default one is not what these tests are about. */
    @Override
    protected boolean enableWarningsCheck() {
        return false;
    }

    /**
     * Only the subquery names {@code attrs.host}, where it is the keyword of {@code kw}, and the subquery does not output it.
     */
    public void testAKeyNamedOnlyInAJoinSubqueryAddsNoColumn() {
        assumeJoinOnSubquery();
        for (String type : JOIN_TYPES) {
            String query = "FROM flat | "
                + type
                + " JOIN (FROM kw | SORT attrs.host | EVAL val = \"ok\" | KEEP id, val | LIMIT 100) ON id"
                + " | KEEP id, attrs*, val";
            LogicalPlan plan = withoutKeyColumns().query(query);
            assertThat(type, Expressions.names(plan.output()), contains("id", "attrs", "val"));
            assertThat(type, reads(plan), empty());
            assertThat(type, fieldsOfAll(plan, "flat"), not(hasItem("attrs.host")));

            // TODO: the output should be [id, attrs, val]. The left index has a column for the key although only the subquery
            // names it.
            plan = asResolvedFor(query).query(query);
            assertThat(type, Expressions.names(plan.output()), contains("id", "attrs", "attrs.host", "val"));
            assertThat(type, indexOf(plan, plan.output().get(2)), equalTo("flat"));
        }
    }

    /**
     * Both sides of the join are the same index, which a query resolves once. The subquery reads the key and outputs it only as
     * {@code host}.
     */
    public void testAKeyNamedOnlyInASelfJoinSubqueryAddsNoColumn() {
        assumeJoinOnSubquery();
        String query = "FROM flat | LEFT OUTER JOIN (FROM flat | EVAL host = attrs.host | KEEP id, host) ON id | KEEP id, attrs*, host";
        LogicalPlan plan = withoutKeyColumns().query(query);
        assertThat(Expressions.names(plan.output()), contains("id", "attrs", "host"));
        assertThat(fieldsOfAll(plan, "flat"), not(hasItem("attrs.host")));
        // the subquery reads the child from its own map
        assertThat(reads(join(plan).right()), hasSize(1));
        assertThat(reads(plan), hasSize(1));

        // TODO: the output should be [id, attrs, host]. The index has a column for the key on the left side as well.
        plan = asResolvedFor(query).query(query);
        assertThat(Expressions.names(plan.output()), contains("id", "attrs", "attrs.host", "host"));
        assertThat(reads(plan), empty());
    }

    /**
     * A subquery outputs a child only as a column that it makes of it, which the join then adds to the left side. A {@code KEEP}
     * does not take a child, in a subquery like anywhere else, unless the index has a column for the key.
     */
    public void testAChildThatAJoinSubqueryOutputsComesFromTheSubquery() {
        assumeJoinOnSubquery();
        String evaluated = "ROW id = \"f2\" | LEFT OUTER JOIN (FROM flat | EVAL attrs.host = attrs.host | KEEP id, attrs.host) ON id"
            + " | KEEP attrs.host";
        LogicalPlan plan = withoutKeyColumns().query(evaluated);
        assertThat(Expressions.names(plan.output()), contains("attrs.host"));
        assertThat(reads(join(plan).right()), hasSize(1));

        for (String query : List.of(
            "ROW id = \"f2\" | LEFT OUTER JOIN (FROM flat | KEEP id, attrs.host) ON id | KEEP attrs.host",
            "FROM flat | KEEP id | LEFT OUTER JOIN (FROM flat | KEEP id, attrs.host) ON id | KEEP id, attrs.host",
            "FROM flat | INNER JOIN (FROM flat | WHERE attrs.env == \"prod\" | KEEP attrs.host) ON attrs.host | KEEP id, attrs.host"
        )) {
            withoutKeyColumns().error(query, containsString("Unknown column [attrs.host], did you mean [attrs]?"));
            // The index has a column for the key, because the query names it, and that is what the name means on both sides
            plan = asResolvedFor(query).query(query);
            assertThat(query, Expressions.names(plan.output()), hasItem("attrs.host"));
            assertThat(query, reads(plan), empty());
            assertThat(query, Expressions.names(join(plan).right().output()), hasItem("attrs.host"));
        }
    }

    /**
     * The left side has a column {@code attrs.host}. The subquery does not name it, so it outputs the map {@code attrs} and no
     * column of that name, and the column of the left side stays what it is.
     */
    public void testAColumnOfTheLeftSideIsNotReplacedByAKeyOfTheJoinSubquery() {
        assumeJoinOnSubquery();
        for (String query : List.of(
            "FROM kw | LEFT OUTER JOIN (FROM flat) ON id | KEEP id, attrs.host",
            "FROM kw | WHERE attrs.host == \"k\" | LEFT OUTER JOIN (FROM flat) ON id | KEEP id, attrs.host"
        )) {
            LogicalPlan plan = withoutKeyColumns().query(query);
            assertThat(query, Expressions.names(plan.output()), contains("id", "attrs.host"));
            assertThat(query, indexOf(plan, plan.output().get(1)), equalTo("kw"));
            assertThat(query, Expressions.names(join(plan).right().output()), not(hasItem("attrs.host")));
            assertThat(query, reads(plan), empty());

            // TODO: [attrs.host] should be the column of [kw]. The index of the subquery has a column for the key, although the
            // subquery does not name it, and the join replaces the column of the left side with it.
            plan = asResolvedFor(query).query(query);
            assertThat(query, Expressions.names(plan.output()), contains("id", "attrs.host"));
            assertThat(query, indexOf(plan, plan.output().get(1)), equalTo("flat"));
            assertThat(query, Expressions.names(join(plan).right().output()), hasItem("attrs.host"));
        }
    }

    /**
     * The left side reads the child and keeps only {@code id}. The subquery does not name it and outputs only the map.
     */
    public void testAKeyThatIsDroppedBeforeAJoinDoesNotComeBackFromTheSubquery() {
        assumeJoinOnSubquery();
        String query = "FROM flat | WHERE attrs.host == \"a\" | KEEP id | LEFT OUTER JOIN (FROM flat) ON id | KEEP id, attrs*";
        LogicalPlan plan = withoutKeyColumns().query(query);
        assertThat(Expressions.names(plan.output()), contains("id", "attrs"));
        assertThat(reads(join(plan).left()), hasSize(1));
        assertThat(reads(join(plan).right()), empty());
        assertThat(fieldsOfAll(plan, "flat"), not(hasItem("attrs.host")));

        // TODO: the output should be [id, attrs]. The index of the subquery has a column for the key that only the left side
        // names.
        plan = asResolvedFor(query).query(query);
        assertThat(Expressions.names(plan.output()), contains("id", "attrs", "attrs.host"));
        assertThat(Expressions.names(join(plan).right().output()), hasItem("attrs.host"));
    }

    /**
     * After the join {@code attrs} is the map of the subquery, as for any column that both sides have, and a name under it is
     * read from that map. A {@code KEEP} does not take the child.
     */
    public void testAChildNamedAfterAJoinIsReadFromTheMapOfTheSubquery() {
        assumeJoinOnSubquery();
        for (String left : List.of("ROW id = \"f2\"", "FROM plain", "FROM flat")) {
            String join = left + " | LEFT OUTER JOIN (FROM flat | WHERE id == \"f1\") ON id";
            String query = join + " | EVAL h = attrs.host | KEEP id, h";
            LogicalPlan plan = withoutKeyColumns().query(query);
            assertThat(left, Expressions.names(plan.output()), contains("id", "h"));
            ChildRead read = EsqlTestUtils.singleValue(reads(plan));
            assertThat(left, join(plan).right().outputSet().contains((Attribute) read.map()), equalTo(true));
            assertThat(left, fieldsOfAll(plan, "flat"), not(hasItem("attrs.host")));

            withoutKeyColumns().error(
                join + " | KEEP id, attrs.host",
                containsString("Unknown column [attrs.host], did you mean [attrs]?")
            );

            // The index has a column for the key, and the one of the subquery is the column after the join, like its map
            query = join + " | KEEP id, attrs.host";
            plan = asResolvedFor(query).query(query);
            assertThat(left, Expressions.names(plan.output()), contains("id", "attrs.host"));
            assertThat(left, join(plan).right().outputSet().contains(plan.output().get(1)), equalTo(true));
        }
    }

    /**
     * A subquery that does not output the map leaves nothing to read the child from, whatever its index maps.
     */
    public void testAJoinSubqueryThatDoesNotOutputTheMap() {
        assumeJoinOnSubquery();
        String query = "FROM plain | LEFT OUTER JOIN (FROM flat | KEEP id) ON id | KEEP id, attrs.host";
        withoutKeyColumns().error(query, containsString("Unknown column [attrs.host]"));
        asResolvedFor(query).error(query, containsString("Unknown column [attrs.host]"));
        query = "FROM plain | LEFT OUTER JOIN (FROM flat | KEEP id) ON id | EVAL h = attrs.host";
        withoutKeyColumns().error(query, containsString("Unknown column [attrs.host]"));
        asResolvedFor(query).error(query, containsString("Unknown column [attrs.host]"));
    }

    /**
     * The indices of {@code flat_unsup} map {@code attrs} with types that have no common one, so the column is unsupported. A
     * name under it that only the subquery uses, for the keyword of {@code kw}, adds no column.
     */
    public void testAKeyUnderAnUnsupportedParentNamedOnlyInAJoinSubquery() {
        assumeJoinOnSubquery();
        String query = "FROM flat_unsup | INNER JOIN (FROM kw | SORT attrs.host | KEEP id) ON id | KEEP id, attrs*";
        LogicalPlan plan = withoutKeyColumns().query(query);
        assertThat(Expressions.names(plan.output()), contains("id", "attrs"));
        assertThat(plan.output().get(1).dataType(), equalTo(DataType.UNSUPPORTED));
        assertThat(reads(plan), empty());

        // TODO: the output should be [id, attrs]. The pattern has an unsupported column for the name that only the subquery uses.
        plan = asResolvedFor(query).query(query);
        assertThat(Expressions.names(plan.output()), contains("id", "attrs", "attrs.host"));
        assertThat(plan.output().get(2).dataType(), equalTo(DataType.UNSUPPORTED));
    }

    /**
     * The map is a field of a {@code nested} one. A name under it that only the subquery uses, for the keyword of
     * {@code nested_kw}, adds no column, and one that the left side uses is read there.
     */
    public void testAKeyOfANestedMapNamedOnlyInAJoinSubquery() {
        assumeJoinOnSubquery();
        assumeTrue("requires NESTED_EXPAND", EsqlCapabilities.Cap.NESTED_EXPAND.isEnabled());
        String query = "FROM nested_flat | NESTED_EXPAND items | INNER JOIN (FROM nested_kw | SORT items.attrs.host | KEEP id) ON id"
            + " | KEEP id, items.*";
        LogicalPlan plan = withoutKeyColumns().query(query);
        assertThat(Expressions.names(plan.output()), contains("id", "items.attrs"));
        assertThat(reads(plan), empty());

        // TODO: the output should be [id, items.attrs]. The nested field has a column for the key that only the subquery names.
        plan = asResolvedFor(query).query(query);
        assertThat(Expressions.names(plan.output()), contains("id", "items.attrs", "items.attrs.host"));

        query = "FROM nested_flat | NESTED_EXPAND items | WHERE items.attrs.host == \"a\" | INNER JOIN (FROM nested_kw | KEEP id) ON id"
            + " | KEEP id, items.*";
        plan = withoutKeyColumns().query(query);
        assertThat(Expressions.names(plan.output()), contains("id", "items.attrs"));
        ChildRead read = EsqlTestUtils.singleValue(reads(join(plan).left()));
        assertThat(((Attribute) read.map()).name(), equalTo("items.attrs"));
        assertThat(read.path(), equalTo("host"));

        // The left side names the key, so the nested field has a column for it there
        plan = asResolvedFor(query).query(query);
        assertThat(Expressions.names(plan.output()), contains("id", "items.attrs", "items.attrs.host"));
        assertThat(reads(plan), empty());
    }

    /**
     * Only one branch names {@code attrs.host}: a subquery of the {@code FROM}, where it is the keyword of {@code kw}, or a branch
     * of a {@code FORK}, which reads the child. Neither outputs it, so the union has no column of that name.
     */
    public void testAKeyNamedOnlyInOneBranchAddsNoColumn() {
        String union = "FROM flat, (FROM kw | SORT attrs.host | KEEP id) | KEEP id, attrs*";
        LogicalPlan plan = withoutKeyColumns().query(union);
        assertThat(Expressions.names(plan.output()), contains("id", "attrs"));
        assertThat(reads(plan), empty());
        assertThat(fieldsOfAll(plan, "flat"), not(hasItem("attrs.host")));

        // TODO: the output should be [id, attrs]. The main index has a column for the key although only the subquery names it.
        plan = asResolvedFor(union).query(union);
        assertThat(Expressions.names(plan.output()), contains("id", "attrs", "attrs.host"));

        String fork = "FROM flat | FORK (WHERE attrs.host == \"a\" | KEEP id) (KEEP id, attrs*) | KEEP _fork, id, attrs*";
        plan = withoutKeyColumns().query(fork);
        assertThat(Expressions.names(plan.output()), contains("_fork", "id", "attrs"));
        assertThat(reads(plan), hasSize(1));
        assertThat(fieldsOfAll(plan, "flat"), not(hasItem("attrs.host")));

        // TODO: the output should be [_fork, id, attrs]. The index has a column for the key, which the pattern of the second
        // branch matches although that branch does not name it.
        plan = asResolvedFor(fork).query(fork);
        assertThat(Expressions.names(plan.output()), contains("_fork", "id", "attrs", "attrs.host"));
        assertThat(reads(plan), empty());
    }

    /**
     * Only the subquery of an {@code IN} names {@code attrs.host}: as a child of its own map, or as the keyword of {@code kw}.
     */
    public void testAKeyNamedOnlyInAnInSubqueryAddsNoColumn() {
        String self = "FROM flat | WHERE id IN (FROM flat | WHERE attrs.host == \"c\" | KEEP id) | KEEP id, attrs*";
        LogicalPlan plan = withoutKeyColumns().query(self);
        assertThat(Expressions.names(plan.output()), contains("id", "attrs"));
        assertThat(reads(plan), hasSize(1));
        assertThat(fieldsOfAll(plan, "flat"), not(hasItem("attrs.host")));

        // TODO: the output should be [id, attrs]. The index has a column for the key outside the subquery as well.
        plan = asResolvedFor(self).query(self);
        assertThat(Expressions.names(plan.output()), contains("id", "attrs", "attrs.host"));
        assertThat(reads(plan), empty());

        String other = "FROM flat | WHERE id IN (FROM kw | WHERE attrs.host == \"k\" | KEEP id) | KEEP id, attrs*";
        plan = withoutKeyColumns().query(other);
        assertThat(Expressions.names(plan.output()), contains("id", "attrs"));
        assertThat(reads(plan), empty());
        assertThat(fieldsOfAll(plan, "flat"), not(hasItem("attrs.host")));

        // TODO: the output should be [id, attrs]. The main index has a column for the key although only the subquery names it.
        plan = asResolvedFor(other).query(other);
        assertThat(Expressions.names(plan.output()), contains("id", "attrs", "attrs.host"));
        assertThat(indexOf(plan, plan.output().get(2)), equalTo("flat"));

        // The subquery reads a child of its map and adds no column to a main index that has a column of that name
        String keyword = "FROM kw | WHERE id IN (FROM flat | WHERE attrs.host == \"k\" | KEEP id) | KEEP id, attrs*";
        for (TestAnalyzer analyzer : List.of(withoutKeyColumns(), asResolvedFor(keyword))) {
            plan = analyzer.query(keyword);
            assertThat(Expressions.names(plan.output()), contains("id", "attrs.host"));
            assertThat(indexOf(plan, plan.output().get(1)), equalTo("kw"));
        }
    }

    /**
     * Each side of an {@code IN} resolves the name in its own scope. The left side of an {@code IN} with a subquery and a
     * {@code KEEP} take a column and no child.
     */
    public void testAKeyOnBothSidesOfAnInSubquery() {
        String read = "FROM flat | WHERE id IN (FROM flat | WHERE attrs.host == \"c\" | KEEP id) | EVAL h = attrs.host | KEEP id, h";
        LogicalPlan plan = withoutKeyColumns().query(read);
        assertThat(Expressions.names(plan.output()), contains("id", "h"));
        // one read in the subquery and one after the IN, each from the map of its own scope
        List<ChildRead> reads = reads(plan);
        assertThat(reads, hasSize(2));
        assertThat(reads.get(0).map().semanticEquals(reads.get(1).map()), equalTo(false));

        String column = "FROM flat | WHERE attrs.host IN (FROM flat | WHERE attrs.env == \"prod\" | KEEP attrs.host) | KEEP id, attrs.host";
        withoutKeyColumns().error(column, containsString("Unknown column [attrs.host], did you mean [attrs]?"));
        // The index has a column for each key, because the query names them
        plan = asResolvedFor(column).query(column);
        assertThat(Expressions.names(plan.output()), contains("id", "attrs.host"));
        assertThat(reads(plan), empty());
    }

    /**
     * An {@code EQL} source has the columns of its index, where a {@code flattened} field is unsupported, so no child is read from
     * it. A name that only the subquery of an {@code IN} uses adds no column to it.
     */
    public void testAKeyNamedOnlyInAnInSubqueryAfterAnEqlSource() {
        assumeTrue("requires the EQL command", EsqlCapabilities.Cap.EQL_COMMAND.isEnabled());
        for (String subquery : List.of(
            "FROM kw | WHERE attrs.host == \"k\" | KEEP id",
            "FROM flat | WHERE attrs.host == \"k\" | KEEP id"
        )) {
            String query = "EQL flat \"process where true\" | WHERE id IN (" + subquery + ") | KEEP id, attrs*";
            LogicalPlan plan = withoutKeyColumns().query(query);
            assertThat(subquery, Expressions.names(plan.output()), contains("id", "attrs"));
            assertThat(subquery, plan.output().get(1).dataType(), equalTo(DataType.UNSUPPORTED));
            assertThat(subquery, fieldsOfAll(plan, "flat"), not(hasItem("attrs.host")));

            // TODO: the output should be [id, attrs]. The index of the EQL source has a column for the key although only the
            // subquery names it.
            plan = asResolvedFor(query).query(query);
            assertThat(subquery, Expressions.names(plan.output()), contains("id", "attrs", "attrs.host"));
            assertThat(subquery, plan.output().get(2).dataType(), equalTo(DataType.KEYWORD));
        }

        // The map is no column of the EQL source that a child could be read from
        String named = "EQL flat \"process where true\" | WHERE id IN (FROM kw | KEEP id) | EVAL h = attrs.host | KEEP id, h";
        withoutKeyColumns().error(named, containsString("Unknown column [attrs.host], did you mean [attrs]?"));
        // The index has a column for the key that the query names after the source
        LogicalPlan plan = asResolvedFor(named).query(named);
        assertThat(Expressions.names(plan.output()), contains("id", "h"));
        assertThat(reads(plan), empty());
    }

    /**
     * Along one pipeline: once neither a column of that name nor a map is in scope, the name is unknown. Dropping the column that
     * the index has for a key leaves the map in scope, and the name is read from it.
     */
    public void testAKeyAfterItsColumnOrItsMapIsDropped() {
        String kept = "FROM flat | KEEP id | WHERE attrs.host == \"a\"";
        withoutKeyColumns().error(kept, containsString("Unknown column [attrs.host]"));
        asResolvedFor(kept).error(kept, containsString("Unknown column [attrs.host]"));

        String dropped = "FROM flat | DROP attrs.host | WHERE attrs.host == \"a\"";
        // A DROP does not take a child
        withoutKeyColumns().error(dropped, containsString("Unknown column [attrs.host], did you mean [attrs]?"));
        LogicalPlan plan = asResolvedFor(dropped).query(dropped);
        assertThat(Expressions.names(plan.output()), not(hasItem("attrs.host")));
        assertThat(((Attribute) EsqlTestUtils.singleValue(reads(plan)).map()).name(), equalTo("attrs"));
    }

    private static void assumeJoinOnSubquery() {
        assumeTrue("requires a join on a subquery", EsqlCapabilities.Cap.JOIN_ON_SUBQUERY.isEnabled());
    }

    /** The indices with the fields that they map: a {@code flattened} field has no column for any of its keys. */
    private static TestAnalyzer withoutKeyColumns() {
        return indices(Set.of());
    }

    /**
     * The indices as {@code query} resolves them: with a column for each name that the query uses under a {@code flattened} field
     * of the index. The names are those of the whole query after its {@code IN} subqueries are part of the plan, as in
     * {@code EsqlSession}.
     */
    private static TestAnalyzer asResolvedFor(String query) {
        return indices(FieldNameUtils.namedFields(InSubqueryResolver.resolve(TEST_PARSER.parseQuery(query))));
    }

    private static TestAnalyzer indices(Set<String> names) {
        return analyzer().configuration(EsqlTestUtils.TEST_CFG.withFlattenedKeys(true))
            .minimumTransportVersion(TransportVersion.current())
            .addIndex(
                "flat",
                resolve(
                    "flat",
                    names,
                    false,
                    // the timestamp and the category are what an EQL source needs
                    caps("flat", cap("@timestamp", "date"), cap("category", "keyword"), cap("id", "keyword"), cap("attrs", "flattened"))
                )
            )
            .addIndex("kw", resolve("kw", names, false, caps("kw", cap("id", "keyword"), cap("attrs.host", "keyword"))))
            .addIndex("plain", resolve("plain", names, false, caps("plain", cap("id", "keyword"))))
            .addIndex(
                "flat_unsup",
                resolve(
                    "flat_unsup",
                    names,
                    false,
                    caps("flat", cap("id", "keyword"), cap("attrs", "flattened")),
                    caps("unsup", cap("id", "keyword"), cap("attrs", "completion"))
                )
            )
            .addIndex(
                "nested_flat",
                resolve(
                    "nested_flat",
                    names,
                    true,
                    caps("nested_flat", cap("id", "keyword"), cap("items", "nested"), cap("items.attrs", "flattened"))
                )
            )
            .addIndex(
                "nested_kw",
                resolve("nested_kw", names, false, caps("nested_kw", cap("id", "keyword"), cap("items.attrs.host", "keyword")))
            );
    }

    /** What the index resolver makes of the field caps of {@code indices}, for a query that uses {@code names}. */
    private static IndexResolution resolve(
        String pattern,
        Set<String> names,
        boolean nestedScope,
        FieldCapabilitiesIndexResponse... indices
    ) {
        FieldCapabilitiesResponse caps = FieldCapabilitiesResponse.builder().withIndexResponses(List.of(indices)).build();
        return IndexResolver.mergedMappings(
            pattern,
            false,
            new IndexResolver.FieldsInfo(
                caps,
                TransportVersion.current(),
                false,
                false,
                false,
                false,
                false,
                false,
                true,
                new IndexResolver.NamedFields(names, Set.of()),
                nestedScope
            ),
            false,
            IndexResolver.DO_NOT_GROUP
        );
    }

    private static IndexFieldCapabilities cap(String name, String type) {
        return new IndexFieldCapabilitiesBuilder(name, type).build();
    }

    private static FieldCapabilitiesIndexResponse caps(String index, IndexFieldCapabilities... fields) {
        Map<String, IndexFieldCapabilities> byName = new HashMap<>();
        for (IndexFieldCapabilities field : fields) {
            byName.put(field.name(), field);
        }
        return new FieldCapabilitiesIndexResponse(index, index, byName, true, IndexMode.STANDARD, 1, 0, 1L, 1L, null);
    }

    private static SubqueryJoin join(LogicalPlan plan) {
        return EsqlTestUtils.singleValue(plan.collect(SubqueryJoin.class));
    }

    private static List<ChildRead> reads(LogicalPlan plan) {
        List<ChildRead> reads = new ArrayList<>();
        plan.forEachExpressionDown(ChildRead.class, reads::add);
        return reads;
    }

    /** The names of the fields of every relation of {@code index} in {@code plan}. */
    private static List<String> fieldsOfAll(LogicalPlan plan, String index) {
        List<String> fields = new ArrayList<>();
        for (EsRelation relation : plan.collect(EsRelation.class)) {
            if (relation.indexPattern().equals(index)) {
                fields.addAll(Expressions.names(relation.output()));
            }
        }
        return fields;
    }

    /** The index whose relation {@code attribute} is a field of. */
    private static String indexOf(LogicalPlan plan, Attribute attribute) {
        for (EsRelation relation : plan.collect(EsRelation.class)) {
            if (relation.outputSet().contains(attribute)) {
                return relation.indexPattern();
            }
        }
        throw new AssertionError("no relation has [" + attribute + "] in\n" + plan);
    }
}

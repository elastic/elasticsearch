/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.optimizer.rules.physical;

import com.carrotsearch.randomizedtesting.annotations.Name;
import com.carrotsearch.randomizedtesting.annotations.ParametersFactory;

import org.elasticsearch.xpack.esql.EsqlTestUtils;
import org.elasticsearch.xpack.esql.action.EsqlCapabilities;
import org.elasticsearch.xpack.esql.optimizer.GoldenTestCase;
import org.junit.Before;

import java.util.EnumSet;

/**
 * The plans of queries that read children of a map-like field of the lookup index of a {@code LOOKUP JOIN}, see
 * {@link PushChildReadsToLookup}: the plan of the node that runs the join, and the plan of the node that holds the lookup
 * index.
 * <p>
 * {@code flattened_paths_lookup} maps {@code attributes} as {@code flattened}. Where the read is moved, the join adds a column
 * for the child and not {@code attributes}, and the lookup index loads the child without the rest of the field.
 */
public class PushChildReadsToLookupJoinGoldenTests extends GoldenTestCase {
    /** The join runs on the data node. */
    private static final EnumSet<Stage> DATA_NODE = EnumSet.of(Stage.LOCAL_PHYSICAL_OPTIMIZATION, Stage.LOOKUP_PHYSICAL_OPTIMIZATION);
    /** The join runs on the coordinator. */
    private static final EnumSet<Stage> COORDINATOR = EnumSet.of(Stage.PHYSICAL_OPTIMIZATION, Stage.LOOKUP_PHYSICAL_OPTIMIZATION);

    /** The transport version from which on a name under a {@code flattened} column is a child of it. */
    private static final String FLATTENED_KEYS = "esql_flattened_keys";

    @ParametersFactory(argumentFormatting = "%1$s")
    public static Iterable<Object[]> parameters() {
        return goldenModes();
    }

    public PushChildReadsToLookupJoinGoldenTests(@Name("mode") String mode) {
        super(mode);
    }

    @Before
    public void checkCapabilities() {
        assumeTrue("requires reads of the children of a flattened column", EsqlCapabilities.Cap.FLATTENED_KEY_READS.isEnabled());
        assumeTrue("requires the load of a key of a flattened field", EsqlCapabilities.Cap.FIELD_EXTRACT_FLATTENED_PUSHDOWN.isEnabled());
    }

    private void run(String query, EnumSet<Stage> stages) {
        builder(query).stages(stages).flattenedKeys().since(FLATTENED_KEYS).run();
    }

    public void testChild() {
        run("""
            FROM flattened_paths_keyword
            | LOOKUP JOIN flattened_paths_lookup ON id
            | EVAL zone = attributes.zone
            | KEEP id, zone
            """, DATA_NODE);
    }

    /**
     * Each child is read once, however often the query names it.
     */
    public void testSeveralChildren() {
        run("""
            FROM flattened_paths_keyword
            | LOOKUP JOIN flattened_paths_lookup ON id
            | EVAL zone = attributes.zone, env = attributes.env, same_zone = attributes.zone
            | KEEP id, zone, env, same_zone
            """, DATA_NODE);
    }

    public void testChildInWhereAndStats() {
        run("""
            FROM flattened_paths_keyword
            | LOOKUP JOIN flattened_paths_lookup ON id
            | WHERE attributes.zone == "L"
            | STATS c = COUNT(*) BY attributes.env
            """, DATA_NODE);
    }

    public void testChildInSort() {
        run("""
            FROM flattened_paths_keyword
            | LOOKUP JOIN flattened_paths_lookup ON id
            | SORT attributes.zone
            | LIMIT 5
            | KEEP id
            """, DATA_NODE);
    }

    /**
     * The left side has a column of the same name, which the map of the lookup index hides.
     */
    public void testChildOfMapThatHidesAColumnOfTheLeftSide() {
        run("""
            FROM flattened_paths_keyword
            | EVAL attributes = "left"
            | LOOKUP JOIN flattened_paths_lookup ON id
            | EVAL zone = attributes.zone
            | KEEP id, zone
            """, DATA_NODE);
    }

    /**
     * The condition on the lookup index alone is a filter of the lookup, below the reads of the children.
     */
    public void testConditionOnTheLookupIndexAlone() {
        run("""
            FROM flattened_paths_keyword
            | EVAL left_id = CONCAT(id, "")
            | KEEP left_id
            | LOOKUP JOIN flattened_paths_lookup ON left_id == id AND id != "k1"
            | EVAL zone = attributes.zone
            | KEEP left_id, zone
            """, DATA_NODE);
    }

    /**
     * The query returns the map, so the join returns it and the child is read from it.
     */
    public void testWholeMapIsNeededToo() {
        run("""
            FROM flattened_paths_keyword
            | LOOKUP JOIN flattened_paths_lookup ON id
            | EVAL zone = attributes.zone
            | KEEP id, attributes, zone
            """, DATA_NODE);
    }

    public void testChildOfRenamedMap() {
        run("""
            FROM flattened_paths_keyword
            | LOOKUP JOIN flattened_paths_lookup ON id
            | RENAME attributes AS a
            | EVAL zone = a.zone
            | KEEP id, zone
            """, DATA_NODE);
    }

    /**
     * The map is a column of its own after the rename, which the query returns.
     */
    public void testChildOfRenamedMapThatIsNeededToo() {
        run("""
            FROM flattened_paths_keyword
            | LOOKUP JOIN flattened_paths_lookup ON id
            | RENAME attributes AS a
            | EVAL zone = a.zone
            | KEEP id, a, zone
            """, DATA_NODE);
    }

    /**
     * Each join reads the children of its own map.
     */
    public void testTwoJoins() {
        run("""
            FROM flattened_paths_keyword
            | LOOKUP JOIN flattened_paths_lookup ON id
            | EVAL zone = attributes.zone
            | LOOKUP JOIN flattened_paths_lookup ON id
            | EVAL env = attributes.env
            | KEEP id, zone, env
            """, DATA_NODE);
    }

    /**
     * The data node runs the join and the top N, and the coordinator reads the child from the map that the data node returns.
     */
    public void testChildIsReadOnAnotherNodeThanTheJoin() {
        run("""
            FROM flattened_paths_keyword
            | LOOKUP JOIN flattened_paths_lookup ON id
            | SORT id
            | LIMIT 3
            | EVAL zone = attributes.zone
            | KEEP id, zone
            """, DATA_NODE);
    }

    public void testJoinOnTheCoordinator() {
        run("""
            FROM flattened_paths_keyword
            | STATS c = COUNT(*) BY id
            | LOOKUP JOIN flattened_paths_lookup ON id
            | EVAL zone = attributes.zone
            | KEEP id, zone
            """, COORDINATOR);
    }

    public void testFilterAfterJoinOnTheCoordinator() {
        run("""
            FROM flattened_paths_keyword
            | STATS c = COUNT(*) BY id
            | LOOKUP JOIN flattened_paths_lookup ON id
            | WHERE attributes.zone == "L"
            | KEEP id, c
            """, COORDINATOR);
    }

    /**
     * The lookup index cannot load the child by itself, so it loads the map and reads the child from it.
     */
    public void testLookupIndexCannotLoadTheChildByItself() {
        builder("""
            FROM flattened_paths_keyword
            | LOOKUP JOIN flattened_paths_lookup ON id
            | EVAL zone = attributes.zone
            | KEEP id, zone
            """).stages(DATA_NODE).flattenedKeys().since(FLATTENED_KEYS).searchStats(new EsqlTestUtils.TestSearchStats(false)).run();
    }

    /**
     * The data nodes run the join and the coordinator reads the child after the {@code INLINE STATS}, from the map that the data
     * nodes return.
     */
    public void testChildIsReadAfterInlineStats() {
        run("""
            FROM flattened_paths_keyword
            | LOOKUP JOIN flattened_paths_lookup ON id
            | INLINE STATS c = COUNT(*) BY env = attributes.env
            | EVAL zone = attributes.zone
            | KEEP id, env, c, zone
            """, EnumSet.of(Stage.PHYSICAL_OPTIMIZATION));
    }
}

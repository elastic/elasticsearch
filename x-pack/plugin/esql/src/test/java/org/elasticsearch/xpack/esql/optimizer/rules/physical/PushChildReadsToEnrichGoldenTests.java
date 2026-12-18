/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.optimizer.rules.physical;

import com.carrotsearch.randomizedtesting.annotations.Name;
import com.carrotsearch.randomizedtesting.annotations.ParametersFactory;

import org.elasticsearch.xpack.esql.action.EsqlCapabilities;
import org.elasticsearch.xpack.esql.optimizer.GoldenTestCase;
import org.junit.Before;

import java.util.EnumSet;

/**
 * The plans of queries that read children of a map-like field that an {@code ENRICH} adds, see {@link PushChildReadsToLookup}:
 * the plan of the node that runs the enrich.
 * <p>
 * {@code flattened_attributes_policy} has the enrich field {@code attributes}, which is {@code flattened}. Where the read is
 * moved, the enrich has a field for the child and not {@code attributes}.
 */
public class PushChildReadsToEnrichGoldenTests extends GoldenTestCase {
    /** The enrich runs on the data node. */
    private static final EnumSet<Stage> DATA_NODE = EnumSet.of(Stage.LOCAL_PHYSICAL_OPTIMIZATION);
    /** The enrich runs on the coordinator. */
    private static final EnumSet<Stage> COORDINATOR = EnumSet.of(Stage.PHYSICAL_OPTIMIZATION);

    /** The transport version from which on a name under a {@code flattened} column is a child of it. */
    private static final String FLATTENED_KEYS = "esql_flattened_keys";

    @ParametersFactory(argumentFormatting = "%1$s")
    public static Iterable<Object[]> parameters() {
        return goldenModes();
    }

    public PushChildReadsToEnrichGoldenTests(@Name("mode") String mode) {
        super(mode);
    }

    @Before
    public void checkCapabilities() {
        assumeTrue("requires reads of the children of a flattened column", EsqlCapabilities.Cap.FLATTENED_KEY_READS.isEnabled());
    }

    private void run(String query, EnumSet<Stage> stages) {
        builder(query).stages(stages).flattenedKeys().since(FLATTENED_KEYS).run();
    }

    public void testChild() {
        run("""
            FROM flattened_paths_keyword
            | ENRICH flattened_attributes_policy ON id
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
            | ENRICH flattened_attributes_policy ON id
            | EVAL zone = attributes.zone, env = attributes.env, same_zone = attributes.zone
            | KEEP id, zone, env, same_zone
            """, DATA_NODE);
    }

    public void testChildInWhereAndStats() {
        run("""
            FROM flattened_paths_keyword
            | ENRICH flattened_attributes_policy ON id
            | WHERE attributes.zone == "L"
            | STATS c = COUNT(*) BY attributes.env
            """, DATA_NODE);
    }

    public void testChildInSort() {
        run("""
            FROM flattened_paths_keyword
            | ENRICH flattened_attributes_policy ON id
            | SORT attributes.zone
            | LIMIT 5
            | KEEP id
            """, DATA_NODE);
    }

    /**
     * The query returns the map, so the enrich returns it and the child is read from it.
     */
    public void testWholeMapIsNeededToo() {
        run("""
            FROM flattened_paths_keyword
            | ENRICH flattened_attributes_policy ON id
            | EVAL zone = attributes.zone
            | KEEP id, attributes, zone
            """, DATA_NODE);
    }

    /**
     * The enrich loads the child from the field of the enrich index, whatever the query calls the map.
     */
    public void testChildOfRenamedField() {
        run("""
            FROM flattened_paths_keyword
            | ENRICH flattened_attributes_policy ON id WITH a = attributes
            | EVAL zone = a.zone
            | KEEP id, zone
            """, DATA_NODE);
    }

    public void testChildOfRenamedFieldThatIsNeededToo() {
        run("""
            FROM flattened_paths_keyword
            | ENRICH flattened_attributes_policy ON id WITH a = attributes
            | EVAL zone = a.zone
            | KEEP id, a, zone
            """, DATA_NODE);
    }

    /**
     * Only the map that the query returns is loaded as a whole.
     */
    public void testFieldTwiceOfWhichOneIsNeededAsAWhole() {
        run("""
            FROM flattened_paths_keyword
            | ENRICH flattened_attributes_policy ON id WITH a = attributes, b = attributes
            | EVAL zone = a.zone
            | KEEP id, b, zone
            """, DATA_NODE);
    }

    /**
     * Each enrich loads the children of its own map.
     */
    public void testTwoEnriches() {
        run("""
            FROM flattened_paths_keyword
            | ENRICH flattened_attributes_policy ON id
            | EVAL zone = attributes.zone
            | ENRICH flattened_attributes_policy ON id
            | EVAL env = attributes.env
            | KEEP id, zone, env
            """, DATA_NODE);
    }

    public void testEnrichAndLookupJoin() {
        run("""
            FROM flattened_paths_keyword
            | ENRICH flattened_attributes_policy ON id
            | EVAL zone = attributes.zone
            | LOOKUP JOIN flattened_paths_lookup ON id
            | EVAL env = attributes.env
            | KEEP id, zone, env
            """, DATA_NODE);
    }

    /**
     * The data node runs the enrich and the top N, and the coordinator reads the child from the map that the data node returns.
     */
    public void testChildIsReadOnAnotherNodeThanTheEnrich() {
        run("""
            FROM flattened_paths_keyword
            | ENRICH flattened_attributes_policy ON id
            | SORT id
            | LIMIT 3
            | EVAL zone = attributes.zone
            | KEEP id, zone
            """, DATA_NODE);
    }

    public void testEnrichOnTheCoordinator() {
        run("""
            FROM flattened_paths_keyword
            | ENRICH _coordinator:flattened_attributes_policy ON id
            | EVAL zone = attributes.zone
            | KEEP id, zone
            """, COORDINATOR);
    }

    /**
     * The data nodes run the enrich and the coordinator reads the child after the {@code INLINE STATS}, from the map that the data
     * nodes return.
     */
    public void testChildIsReadAfterInlineStats() {
        run("""
            FROM flattened_paths_keyword
            | ENRICH flattened_attributes_policy ON id
            | INLINE STATS c = COUNT(*) BY env = attributes.env
            | EVAL zone = attributes.zone
            | KEEP id, env, c, zone
            """, EnumSet.of(Stage.PHYSICAL_OPTIMIZATION));
    }
}

/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.optimizer;

import org.elasticsearch.TransportVersion;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.index.query.QueryBuilder;
import org.elasticsearch.xpack.esql.EsqlTestUtils;
import org.elasticsearch.xpack.esql.analysis.Analyzer;
import org.elasticsearch.xpack.esql.core.expression.FoldContext;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.physical.EstimatesRowSize;
import org.elasticsearch.xpack.esql.plan.physical.PhysicalPlan;
import org.elasticsearch.xpack.esql.planner.PlannerSettings;
import org.elasticsearch.xpack.esql.planner.PlannerUtils;
import org.elasticsearch.xpack.esql.planner.mapper.Mapper;
import org.elasticsearch.xpack.esql.plugin.EsqlFlags;
import org.elasticsearch.xpack.esql.session.Configuration;
import org.elasticsearch.xpack.esql.session.SubPlans;
import org.elasticsearch.xpack.esql.session.Versioned;
import org.elasticsearch.xpack.esql.stats.SearchStats;

import java.util.function.UnaryOperator;

import static org.elasticsearch.xpack.esql.EsqlTestUtils.TEST_PARSER;

public class TestPlannerOptimizer {
    private final Analyzer analyzer;
    private final LogicalPlanOptimizer logicalOptimizer;
    private final PhysicalPlanOptimizer physicalPlanOptimizer;
    private final Mapper mapper;
    private final Configuration config;

    public TestPlannerOptimizer(Configuration config, Analyzer analyzer) {
        this(config, analyzer, EsqlFlags.DEFAULTS);
    }

    /**
     * @param flags the flags of the logical optimizer, such as whether the fetch phase is on
     */
    public TestPlannerOptimizer(Configuration config, Analyzer analyzer, EsqlFlags flags) {
        this(
            config,
            analyzer,
            new LogicalPlanOptimizer(new LogicalOptimizerContext(config, FoldContext.small(), analyzer.context().minimumVersion(), flags))
        );
    }

    public TestPlannerOptimizer(Configuration config, Analyzer analyzer, LogicalPlanOptimizer logicalOptimizer) {
        this.analyzer = analyzer;
        this.config = config;
        this.logicalOptimizer = logicalOptimizer;

        physicalPlanOptimizer = new PhysicalPlanOptimizer(new PhysicalOptimizerContext(config, analyzer.context().minimumVersion()));
        mapper = new Mapper();

    }

    /**
     * A planner for queries against another analyzer, such as one with other mappings or another minimum version.
     * Every stage of the new planner is built for that analyzer, so a plan never mixes the analyzer of one planner
     * with the optimizers of another. The new planner keeps the configuration and uses the default flags.
     */
    public TestPlannerOptimizer withAnalyzer(Analyzer analyzer) {
        return new TestPlannerOptimizer(config, analyzer);
    }

    /**
     * The optimized logical plan of the query, before the mapper turns it into a physical plan.
     */
    public LogicalPlan logicalPlan(String query) {
        return logicalOptimizer.optimize(analyzer.analyze(TEST_PARSER.parseQuery(query, false)));
    }

    public PhysicalPlan plan(String query) {
        return plan(query, EsqlTestUtils.TEST_SEARCH_STATS);
    }

    public PhysicalPlan plan(String query, SearchStats stats) {
        return plan(query, stats, (QueryBuilder) null);
    }

    public PhysicalPlan plan(String query, SearchStats stats, @Nullable QueryBuilder esFilter) {
        PhysicalPlan plan = PlannerUtils.integrateEsFilterIntoFragment(physicalPlan(query), esFilter, TransportVersion.current());
        return optimizedPlan(plan, stats);
    }

    /**
     * The plan of the query, with {@code afterAnalysis} applied to the analyzed plan before it is optimized. This is for plans
     * with an expression that only the analyzer makes and that no query can write.
     */
    public PhysicalPlan plan(String query, UnaryOperator<LogicalPlan> afterAnalysis, SearchStats stats) {
        LogicalPlan analyzed = afterAnalysis.apply(analyzer.analyze(TEST_PARSER.parseQuery(query, false)));
        LogicalPlan logical = logicalOptimizer.optimize(analyzed);
        return optimizedPlan(mapper.map(new Versioned<>(logical, analyzer.context().minimumVersion())), stats);
    }

    public PhysicalPlan plan(String query, SearchStats stats, EsqlFlags esqlFlags) {
        return optimizedPlan(physicalPlan(query), stats, esqlFlags);
    }

    /**
     * Builds the distributed physical plan before it is split into coordinator and data-node plans.
     * This exposes the same boundary used by {@link PlannerUtils#breakPlanBetweenCoordinatorAndDataNode} to planner tests.
     */
    public PhysicalPlan distributedPlan(String query) {
        return EstimatesRowSize.estimateRowSize(0, physicalPlanOptimizer.optimize(physicalPlan(query)));
    }

    /**
     * Plans the right side of the first {@code INLINE STATS}, which runs as its own plan before the main one.
     */
    public PhysicalPlan planFirstInlineSubPlan(String query, SearchStats stats) {
        LogicalPlan subPlan = SubPlans.of(logicalPlan(query)).next().plan();
        return optimizedPlan(mapper.map(new Versioned<>(subPlan, analyzer.context().minimumVersion())), stats);
    }

    private PhysicalPlan optimizedPlan(PhysicalPlan plan, SearchStats searchStats) {
        return optimizedPlan(plan, searchStats, new EsqlFlags(true));
    }

    private PhysicalPlan optimizedPlan(PhysicalPlan plan, SearchStats searchStats, EsqlFlags esqlFlags) {
        // System.out.println("* Physical Before\n" + plan);
        var physicalPlan = EstimatesRowSize.estimateRowSize(0, physicalPlanOptimizer.optimize(plan));
        // System.out.println("* Physical After\n" + physicalPlan);
        // the real execution breaks the plan at the exchange and then decouples the plan
        // this is of no use in the unit tests, which checks the plan as a whole instead of each
        // individually hence why here the plan is kept as is

        var logicalTestOptimizer = new LocalLogicalPlanOptimizer(
            new LocalLogicalOptimizerContext(config, FoldContext.small(), searchStats)
        );
        var physicalTestOptimizer = new LocalPhysicalPlanOptimizer(
            new LocalPhysicalOptimizerContext(PlannerSettings.DEFAULTS, esqlFlags, config, FoldContext.small(), searchStats)
        );
        var l = PlannerUtils.localPlan(physicalPlan, logicalTestOptimizer, physicalTestOptimizer, null);

        // handle local reduction alignment
        l = PhysicalPlanOptimizerTests.localRelationshipAlignment(l);

        // System.out.println("* Localized DataNode Plan\n" + l);
        return l;
    }

    /**
     * The physical plan the mapper builds, before the physical optimizer has run any rule on it.
     */
    PhysicalPlan physicalPlan(String query) {
        LogicalPlan logical = logicalPlan(query);
        // System.out.println("Logical\n" + logical);
        return mapper.map(new Versioned<>(logical, analyzer.context().minimumVersion()));
    }
}

/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.planner.mapper;

import org.elasticsearch.xpack.esql.action.EsqlCapabilities;
import org.elasticsearch.xpack.esql.optimizer.GoldenTestCase;
import org.junit.Before;

import java.util.EnumSet;

public class IntoGoldenTests extends GoldenTestCase {
    @Before
    public void requiresIntoCommand() {
        assumeTrue("INTO command required", EsqlCapabilities.Cap.INTO_COMMAND.isEnabled());
    }

    public void testFromInto() {
        builder("FROM employees | KEEP emp_no | INTO dst").stages(
            EnumSet.of(Stage.PHYSICAL_OPTIMIZATION, Stage.LOCAL_PHYSICAL_OPTIMIZATION, Stage.NODE_REDUCE)
        ).run();
    }

    public void testFromStatsInto() {
        builder("FROM employees | STATS c = COUNT(*) BY gender | INTO dst").stages(
            EnumSet.of(Stage.PHYSICAL_OPTIMIZATION, Stage.LOCAL_PHYSICAL_OPTIMIZATION, Stage.NODE_REDUCE)
        ).run();
    }

    public void testFromSortLimitInto() {
        builder("FROM employees | KEEP emp_no | SORT emp_no | LIMIT 10 | INTO dst").stages(
            EnumSet.of(Stage.PHYSICAL_OPTIMIZATION, Stage.LOCAL_PHYSICAL_OPTIMIZATION, Stage.NODE_REDUCE)
        ).run();
    }

    public void testFromIntoWithOptions() {
        builder("FROM employees | KEEP emp_no | INTO dst WITH {\"refresh\": false, \"keep_going\": true}").stages(
            EnumSet.of(Stage.LOGICAL_OPTIMIZATION, Stage.PHYSICAL_OPTIMIZATION)
        ).run();
    }

    public void testFromWhereFalseInto() {
        builder("FROM employees | WHERE false | INTO dst").stages(EnumSet.of(Stage.LOGICAL_OPTIMIZATION, Stage.PHYSICAL_OPTIMIZATION))
            .run();
    }

    public void testFromIntoWithCollisions() {
        builder("FROM employees | KEEP emp_no | INTO dst WITH {\"collisions\": \"replace\"}").stages(
            EnumSet.of(Stage.PHYSICAL_OPTIMIZATION, Stage.LOCAL_PHYSICAL_OPTIMIZATION)
        ).run();
    }

    public void testForkInto() {
        builder("FROM employees | FORK (WHERE emp_no < 10010 | KEEP emp_no) (WHERE emp_no > 10090 | KEEP emp_no) | KEEP emp_no | INTO dst")
            .stages(EnumSet.of(Stage.PHYSICAL_OPTIMIZATION, Stage.LOCAL_PHYSICAL_OPTIMIZATION))
            .run();
    }

    public void testSubqueryInto() {
        builder("FROM employees, (FROM employees | WHERE emp_no < 10010) | KEEP emp_no | INTO dst").stages(
            EnumSet.of(Stage.PHYSICAL_OPTIMIZATION, Stage.LOCAL_PHYSICAL_OPTIMIZATION)
        ).run();
    }
}

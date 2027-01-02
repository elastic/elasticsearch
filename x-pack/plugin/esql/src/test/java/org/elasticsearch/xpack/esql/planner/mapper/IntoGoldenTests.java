/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.planner.mapper;

import org.elasticsearch.cluster.metadata.DataSourceReference;
import org.elasticsearch.cluster.metadata.Dataset;
import org.elasticsearch.cluster.metadata.ProjectId;
import org.elasticsearch.cluster.metadata.ProjectMetadata;
import org.elasticsearch.xpack.esql.action.EsqlCapabilities;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.datasources.ExternalSourceMetadata;
import org.elasticsearch.xpack.esql.datasources.ExternalSourceResolution;
import org.elasticsearch.xpack.esql.datasources.metadata.DataSource;
import org.elasticsearch.xpack.esql.datasources.metadata.DataSourceMetadata;
import org.elasticsearch.xpack.esql.datasources.spi.DatasetField;
import org.elasticsearch.xpack.esql.datasources.spi.FileList;
import org.elasticsearch.xpack.esql.optimizer.GoldenTestCase;
import org.junit.Before;

import java.util.EnumSet;
import java.util.List;
import java.util.Map;

import static org.elasticsearch.xpack.esql.EsqlTestUtils.datasetColumn;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.externalResolutionFor;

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

    /** An external source is mapped like an index: the write runs inside the data-node fragment and the merge on the coordinator. */
    public void testExternalInto() {
        assumeTrue("Requires external data source FROM support", EsqlCapabilities.Cap.DATASET_IN_FROM_COMMAND.isEnabled());
        String resource = "s3://bucket/events.parquet";
        DataSource dataSource = new DataSource("events_ds", "test", null, Map.of());
        Dataset dataset = new Dataset("events", new DataSourceReference("events_ds"), resource, null, Map.of());
        ProjectMetadata metadata = ProjectMetadata.builder(ProjectId.DEFAULT)
            .putCustom(DataSourceMetadata.TYPE, new DataSourceMetadata(Map.of("events_ds", dataSource)))
            .datasets(Map.of("events", dataset))
            .build();
        List<DatasetField> schema = List.of(datasetColumn("id", DataType.INTEGER, false), datasetColumn("name", DataType.KEYWORD, true));
        ExternalSourceMetadata source = new ExternalSourceMetadata() {
            @Override
            public String location() {
                return resource;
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
        ExternalSourceResolution resolution = externalResolutionFor(
            metadata,
            Map.of(resource, new ExternalSourceResolution.ResolvedSource(source, FileList.UNRESOLVED, Map.of()))
        );
        builder("FROM events | INTO dst").datasetMetadata(metadata)
            .externalSourceResolution(resolution)
            .stages(EnumSet.of(Stage.PHYSICAL_OPTIMIZATION, Stage.LOCAL_PHYSICAL_OPTIMIZATION, Stage.NODE_REDUCE))
            .run();
    }
}

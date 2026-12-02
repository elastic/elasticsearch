/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.session;

import org.elasticsearch.cluster.metadata.DataSourceReference;
import org.elasticsearch.cluster.metadata.Dataset;
import org.elasticsearch.cluster.metadata.DatasetMetadata;
import org.elasticsearch.cluster.metadata.ProjectId;
import org.elasticsearch.cluster.metadata.ProjectMetadata;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.action.EsqlExecutionInfo;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.UnionAll;
import org.elasticsearch.xpack.esql.plan.logical.UnresolvedExternalRelation;

import java.util.List;
import java.util.Map;

import static org.hamcrest.Matchers.containsInAnyOrder;
import static org.hamcrest.Matchers.empty;

public class DatasetNamesRecordingTests extends ESTestCase {

    private static UnresolvedExternalRelation relation(String datasetName) {
        return new UnresolvedExternalRelation(
            Source.EMPTY,
            Literal.keyword(Source.EMPTY, "s3://bucket/data.parquet"),
            Map.of(),
            List.of(),
            datasetName
        );
    }

    private static final ProjectMetadata PROJECT = ProjectMetadata.builder(ProjectId.DEFAULT)
        .putCustom(
            DatasetMetadata.TYPE,
            new DatasetMetadata(
                Map.of(
                    "sales",
                    new Dataset("sales", new DataSourceReference("s3_main"), "*", null, Map.of()),
                    "returns",
                    new Dataset("returns", new DataSourceReference("s3_main"), "*", null, Map.of()),
                    "clicks",
                    new Dataset("clicks", new DataSourceReference("gcs_web"), "*", null, Map.of())
                )
            )
        )
        .build();

    /** Each dataset the resolved plan reads is recorded once, with its data source, and a relation from no dataset is not. */
    public void testDatasetsAndTheirDataSourcesAreRecorded() {
        LogicalPlan plan = new UnionAll(
            Source.EMPTY,
            List.of(relation("sales"), relation("clicks"), relation("returns"), relation("sales"), relation(null)),
            List.of()
        );
        EsqlExecutionInfo executionInfo = new EsqlExecutionInfo(clusterAlias -> false, EsqlExecutionInfo.IncludeExecutionMetadata.NEVER);

        EsqlSession.recordDatasetNames(plan, PROJECT, executionInfo);

        assertThat(executionInfo.datasets(), containsInAnyOrder("sales", "returns", "clicks"));
        assertThat(executionInfo.dataSources(), containsInAnyOrder("s3_main", "gcs_web"));
    }

    public void testAPlanReadingNoDatasetRecordsNone() {
        EsqlExecutionInfo executionInfo = new EsqlExecutionInfo(clusterAlias -> false, EsqlExecutionInfo.IncludeExecutionMetadata.NEVER);

        EsqlSession.recordDatasetNames(relation(null), PROJECT, executionInfo);

        assertThat(executionInfo.datasets(), empty());
        assertThat(executionInfo.dataSources(), empty());
    }
}

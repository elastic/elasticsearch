/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources;

import org.apache.lucene.util.BytesRef;
import org.elasticsearch.cluster.metadata.AliasMetadata;
import org.elasticsearch.cluster.metadata.DataSourceReference;
import org.elasticsearch.cluster.metadata.DataStream;
import org.elasticsearch.cluster.metadata.DataStreamTestHelper;
import org.elasticsearch.cluster.metadata.Dataset;
import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.cluster.metadata.IndexNameExpressionResolver;
import org.elasticsearch.cluster.metadata.ProjectId;
import org.elasticsearch.cluster.metadata.ProjectMetadata;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.lucene.BytesRefs;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.index.IndexMode;
import org.elasticsearch.index.IndexVersion;
import org.elasticsearch.indices.TestIndexNameExpressionResolver;
import org.elasticsearch.rest.RestStatus;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.encryption.spi.EncryptedData;
import org.elasticsearch.xpack.esql.VerificationException;
import org.elasticsearch.xpack.esql.analysis.UnmappedResolution;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.expression.MetadataAttribute;
import org.elasticsearch.xpack.esql.core.expression.UnresolvedMetadataAttributeExpression;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.datasources.metadata.DataSource;
import org.elasticsearch.xpack.esql.datasources.metadata.DataSourceMetadata;
import org.elasticsearch.xpack.esql.datasources.metadata.DataSourceSetting;
import org.elasticsearch.xpack.esql.datasources.spi.FileDataSourceValidator;
import org.elasticsearch.xpack.esql.plan.IndexPattern;
import org.elasticsearch.xpack.esql.plan.logical.BranchIdentity;
import org.elasticsearch.xpack.esql.plan.logical.BranchPlan;
import org.elasticsearch.xpack.esql.plan.logical.DatasetShadowRelation;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.UnionAll;
import org.elasticsearch.xpack.esql.plan.logical.UnresolvedExternalRelation;
import org.elasticsearch.xpack.esql.plan.logical.UnresolvedRelation;
import org.elasticsearch.xpack.esql.plugin.EsqlFlags;
import org.elasticsearch.xpack.esql.plugin.QueryPragmas;
import org.elasticsearch.xpack.esql.view.ViewQuerySettings;

import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.elasticsearch.xpack.esql.EsqlTestUtils.rewriteDatasetsUnsecured;
import static org.hamcrest.Matchers.containsInAnyOrder;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasKey;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.nullValue;

public class DatasetRewriterTests extends ESTestCase {

    private static final IndexNameExpressionResolver RESOLVER = TestIndexNameExpressionResolver.newInstance();

    public void testNoDatasetsLeavesPlanUnchanged() {
        UnresolvedRelation relation = relationOf("my_index");
        ProjectMetadata project = projectWith(Map.of(), Map.of());
        assertSame(relation, rewrite(relation, project));
    }

    public void testUnknownNameLeavesPlanUnchanged() {
        // Even when the cluster has datasets registered, a FROM target whose name matches neither a
        // dataset nor an index is left unchanged for the analyzer to resolve (or fail) as an index.
        DataSource parent = dataSource("s3_parent", Map.of());
        Dataset dataset = new Dataset("logs", new DataSourceReference("s3_parent"), "s3://logs/", null, Map.of());
        ProjectMetadata project = projectWith(Map.of("s3_parent", parent), Map.of("logs", dataset));

        UnresolvedRelation relation = relationOf("not_a_dataset_or_index");
        assertSame(relation, rewrite(relation, project));
    }

    public void testSingleDatasetRewritesToUnresolvedExternalRelation() {
        DataSource parent = dataSource("s3_parent", Map.of("region", new DataSourceSetting("us-east-1", false)));
        Dataset dataset = new Dataset(
            "logs",
            new DataSourceReference("s3_parent"),
            "s3://logs/*.parquet",
            null,
            Map.of("format", "parquet")
        );
        ProjectMetadata project = projectWith(Map.of("s3_parent", parent), Map.of("logs", dataset));

        LogicalPlan rewritten = rewrite(relationOf("logs"), project);

        assertThat(rewritten, instanceOf(UnresolvedExternalRelation.class));
        UnresolvedExternalRelation out = (UnresolvedExternalRelation) rewritten;
        assertThat(tablePathString(out), equalTo("s3://logs/*.parquet"));
        assertThat(datasourceParamValue(out, "region"), nullValue());
        assertThat(paramValue(out, "format"), equalTo("parquet"));
        assertThat(
            "legacy stored document without schema_resolution hydrates as union_by_name",
            paramValue(out, ExternalSourceResolver.CONFIG_SCHEMA_RESOLUTION),
            equalTo("union_by_name")
        );
    }

    /** The dataset's cache choice travels under its framework key, which the storage registry reads, and not as a query option. */
    public void testDatasetCacheChoiceGoesToTheStorageConfiguration() {
        for (Map<String, DataSourceSetting> parentSettings : List.of(
            Map.of("region", new DataSourceSetting("us-east-1", false)),
            Map.<String, DataSourceSetting>of()
        )) {
            DataSource parent = dataSource("s3_parent", parentSettings);
            Dataset dataset = new Dataset(
                "logs",
                new DataSourceReference("s3_parent"),
                "s3://logs/*.parquet",
                null,
                Map.of("format", "parquet", FileDataSourceValidator.CACHE_SETTING, true)
            );
            ProjectMetadata project = projectWith(Map.of("s3_parent", parent), Map.of("logs", dataset));

            UnresolvedExternalRelation out = (UnresolvedExternalRelation) rewrite(relationOf("logs"), project);

            assertThat(datasourceParamValue(out, FileDataSourceValidator.CACHE_SETTING), nullValue());
            assertThat(out.config().get(FileDataSourceValidator.CACHE_CONFIG_KEY), equalTo(true));
            assertFalse(out.config().containsKey(FileDataSourceValidator.CACHE_SETTING));
            assertTrue(FileDataSourceValidator.cacheRequested(ExternalSourceResolver.storageConfig(out.config())));
        }
    }

    /** A data source cannot turn the cache on for its datasets: only the dataset's own choice reaches the storage configuration. */
    public void testDataSourceCacheSettingIsNotInherited() {
        DataSource parent = dataSource(
            "s3_parent",
            Map.of(
                "region",
                new DataSourceSetting("us-east-1", false),
                FileDataSourceValidator.CACHE_SETTING,
                new DataSourceSetting(true, false)
            )
        );
        Dataset dataset = new Dataset(
            "logs",
            new DataSourceReference("s3_parent"),
            "s3://logs/*.parquet",
            null,
            Map.of("format", "parquet")
        );
        ProjectMetadata project = projectWith(Map.of("s3_parent", parent), Map.of("logs", dataset));

        UnresolvedExternalRelation out = (UnresolvedExternalRelation) rewrite(relationOf("logs"), project);

        assertThat(datasourceParamValue(out, FileDataSourceValidator.CACHE_SETTING), nullValue());
        assertFalse(FileDataSourceValidator.cacheRequested(ExternalSourceResolver.storageConfig(out.config())));
    }

    /** A dataset that does not ask for the cache adds nothing to the storage configuration. */
    public void testDatasetWithoutCacheChoiceLeavesTheStorageConfigurationAlone() {
        DataSource parent = dataSource("s3_parent", Map.of());
        Dataset dataset = new Dataset(
            "logs",
            new DataSourceReference("s3_parent"),
            "s3://logs/*.parquet",
            null,
            Map.of("format", "parquet")
        );
        ProjectMetadata project = projectWith(Map.of("s3_parent", parent), Map.of("logs", dataset));

        UnresolvedExternalRelation out = (UnresolvedExternalRelation) rewrite(relationOf("logs"), project);

        assertFalse(out.config().containsKey(ExternalSourceResolver.DATASOURCE_CONFIG_KEY));
        assertFalse(FileDataSourceValidator.cacheRequested(ExternalSourceResolver.storageConfig(out.config())));
    }

    public void testRemovedParquetDatasetSettingsAreStrippedOnRewrite() {
        // Stored kill-switch keys from before they were removed must not reach config validation:
        // mergeSettings strips them; the parent _datasource map is left alone.
        DataSource parent = dataSource("s3_parent", Map.of("region", new DataSourceSetting("us-east-1", false)));
        Map<String, Object> settings = new HashMap<>();
        settings.put("format", "parquet");
        for (String key : RemovedParquetDatasetSettings.KEYS) {
            settings.put(key, false);
        }
        Dataset dataset = new Dataset("logs", new DataSourceReference("s3_parent"), "s3://logs/*.parquet", null, settings);
        ProjectMetadata project = projectWith(Map.of("s3_parent", parent), Map.of("logs", dataset));

        LogicalPlan rewritten = rewrite(relationOf("logs"), project);

        assertThat(rewritten, instanceOf(UnresolvedExternalRelation.class));
        UnresolvedExternalRelation out = (UnresolvedExternalRelation) rewritten;
        assertThat(tablePathString(out), equalTo("s3://logs/*.parquet"));
        assertThat(datasourceParamValue(out, "region"), nullValue());
        assertThat(paramValue(out, "format"), equalTo("parquet"));
        for (String key : RemovedParquetDatasetSettings.KEYS) {
            assertFalse(out.config().containsKey(key));
        }
        assertThat(paramValue(out, ExternalSourceResolver.CONFIG_SCHEMA_RESOLUTION), equalTo("union_by_name"));
    }

    /**
     * The executing node rebuilds a dataset's config from its own cluster state through {@link DatasetRewriter#datasetConfig}
     * instead of trusting the plan's copy, so that builder must produce exactly what the rewrite put on the relation.
     */
    public void testDatasetConfigIsWhatTheRewritePutsOnTheRelation() {
        DataSource parent = dataSource(
            "s3_parent",
            Map.of("access_key", new DataSourceSetting("AKIA", true), "endpoint", new DataSourceSetting("https://s3.example", false))
        );
        Dataset dataset = new Dataset(
            "logs",
            new DataSourceReference("s3_parent"),
            "s3://logs/*.parquet",
            null,
            Map.of("format", "parquet")
        );
        ProjectMetadata project = projectWith(Map.of("s3_parent", parent), Map.of("logs", dataset));

        UnresolvedExternalRelation out = (UnresolvedExternalRelation) rewrite(relationOf("logs"), project);

        assertThat(DatasetRewriter.datasetConfig(parent, dataset), equalTo(out.config()));
        assertThat(out.config(), hasKey(DefinitionVersion.CONFIG_KEY));
        assertThat(out.config(), hasKey(ExternalSourceResolver.DATASOURCE_CONFIG_KEY));
        assertThat(out.config(), hasKey(ExternalSourceResolver.DATASET_CONTEXT_KEY));
    }

    public void testStoredFirstFileWinsIsNotHydratedToUnionByName() {
        DataSource parent = dataSource("s3_parent", Map.of("region", new DataSourceSetting("us-east-1", false)));
        Dataset dataset = new Dataset(
            "logs",
            new DataSourceReference("s3_parent"),
            "s3://logs/*.parquet",
            null,
            Map.of("format", "parquet", "schema_resolution", "first_file_wins")
        );
        ProjectMetadata project = projectWith(Map.of("s3_parent", parent), Map.of("logs", dataset));

        LogicalPlan rewritten = rewrite(relationOf("logs"), project);
        UnresolvedExternalRelation out = (UnresolvedExternalRelation) rewritten;
        assertThat(paramValue(out, ExternalSourceResolver.CONFIG_SCHEMA_RESOLUTION), equalTo("first_file_wins"));
    }

    public void testDatasetSettingsOverrideParentOnKeyCollision() {
        DataSource parent = dataSource("s3_parent", Map.of("region", new DataSourceSetting("us-east-1", false)));
        Dataset dataset = new Dataset("logs", new DataSourceReference("s3_parent"), "s3://logs/", null, Map.of("region", "eu-west-2"));
        ProjectMetadata project = projectWith(Map.of("s3_parent", parent), Map.of("logs", dataset));

        LogicalPlan rewritten = rewrite(relationOf("logs"), project);
        assertThat(paramValue((UnresolvedExternalRelation) rewritten, "region"), equalTo("eu-west-2"));
    }

    public void testMultipleDatasetsProduceUnionAll() {
        DataSource parent = dataSource("s3_parent", Map.of());
        Dataset ds1 = new Dataset("ds1", new DataSourceReference("s3_parent"), "s3://a/", null, Map.of());
        Dataset ds2 = new Dataset("ds2", new DataSourceReference("s3_parent"), "s3://b/", null, Map.of());
        ProjectMetadata project = projectWith(Map.of("s3_parent", parent), Map.of("ds1", ds1, "ds2", ds2));

        LogicalPlan rewritten = rewrite(relationOf("ds1,ds2"), project);

        assertThat(rewritten, instanceOf(UnionAll.class));
        UnionAll union = (UnionAll) rewritten;
        assertThat(union.children(), hasSize(2));
        assertThat(union.children().get(0), instanceOf(UnresolvedExternalRelation.class));
        assertThat(union.children().get(1), instanceOf(UnresolvedExternalRelation.class));
    }

    public void testMixedDatasetsAndNonDatasetsProducesUnionAll() {
        // Phase 2: heterogeneous FROM (index + dataset) produces UnionAll instead of rejecting.
        DataSource parent = dataSource("s3_parent", Map.of());
        Dataset dataset = new Dataset("logs", new DataSourceReference("s3_parent"), "s3://logs/", null, Map.of());
        ProjectMetadata project = projectWithIndices(Map.of("s3_parent", parent), Map.of("logs", dataset), Set.of("some_idx"));

        LogicalPlan rewritten = rewrite(relationOf("some_idx,logs"), project);

        assertThat(rewritten, instanceOf(UnionAll.class));
        UnionAll union = (UnionAll) rewritten;
        assertThat(union.children(), hasSize(2));
        // Dataset branches precede the index branch under the unified rail.
        // First child: UnresolvedExternalRelation for the dataset
        assertThat(union.children().get(0), instanceOf(UnresolvedExternalRelation.class));
        UnresolvedExternalRelation datasetBranch = (UnresolvedExternalRelation) union.children().get(0);
        assertThat(tablePathString(datasetBranch), equalTo("s3://logs/"));
        // Second child: UnresolvedRelation for the non-dataset index
        assertThat(union.children().get(1), instanceOf(UnresolvedRelation.class));
        UnresolvedRelation indexBranch = (UnresolvedRelation) union.children().get(1);
        assertThat(indexBranch.indexPattern().indexPattern(), equalTo("some_idx"));
    }

    public void testMixedMultipleIndicesAndDatasetsProducesUnionAll() {
        // Multiple non-dataset indices are joined into a single UnresolvedRelation branch;
        // each dataset becomes its own UnresolvedExternalRelation branch.
        DataSource parent = dataSource("s3_parent", Map.of());
        Dataset ds1 = new Dataset("ds1", new DataSourceReference("s3_parent"), "s3://ds1/", null, Map.of());
        Dataset ds2 = new Dataset("ds2", new DataSourceReference("s3_parent"), "s3://ds2/", null, Map.of());
        ProjectMetadata project = projectWithIndices(Map.of("s3_parent", parent), Map.of("ds1", ds1, "ds2", ds2), Set.of("idx1", "idx2"));

        LogicalPlan rewritten = rewrite(relationOf("idx1,idx2,ds1,ds2"), project);

        assertThat(rewritten, instanceOf(UnionAll.class));
        UnionAll union = (UnionAll) rewritten;
        // 1 index branch + 2 dataset branches = 3 children
        assertThat(union.children(), hasSize(3));
        assertThat(union.children().get(0), instanceOf(UnresolvedExternalRelation.class));
        assertThat(union.children().get(1), instanceOf(UnresolvedExternalRelation.class));
        assertThat(union.children().get(2), instanceOf(UnresolvedRelation.class));
    }

    public void testIndexModeNonStandardRejected() {
        // Note on coverage: only TIME_SERIES (via TS) and LOOKUP (via LOOKUP JOIN) are user-reachable
        // through ESQL syntax; LOGSDB has no user-syntax path that constructs an UnresolvedRelation
        // with IndexMode.LOGSDB pointing at a dataset name. The LOGSDB branch is defensive code for
        // any future path that might set it. There is no IT analogue for LOGSDB — this unit case
        // pins the rejection-message contract.
        DataSource parent = dataSource("s3_parent", Map.of());
        Dataset dataset = new Dataset("logs", new DataSourceReference("s3_parent"), "s3://logs/", null, Map.of());
        ProjectMetadata project = projectWith(Map.of("s3_parent", parent), Map.of("logs", dataset));

        Map<IndexMode, String> expectedFragments = Map.of(
            IndexMode.TIME_SERIES,
            "TS command is not supported for datasets",
            IndexMode.LOOKUP,
            "LOOKUP JOIN against a dataset is not supported",
            IndexMode.LOGSDB,
            "LOGSDB index mode on FROM <dataset> is not supported"
        );

        for (Map.Entry<IndexMode, String> entry : expectedFragments.entrySet()) {
            VerificationException ex = expectThrows(
                VerificationException.class,
                () -> rewrite(relationOfWithMode("logs", entry.getKey()), project)
            );
            assertThat(ex.getMessage(), containsString(entry.getValue()));
            assertThat(ex.getMessage(), containsString("logs"));
        }
    }

    public void testMetadataFieldsThreadedToUnresolvedExternalRelation() {
        // METADATA fields on FROM <dataset> are no longer rejected; the rewriter carries them
        // verbatim into UnresolvedExternalRelation so the analyzer's ResolveExternalRelations can
        // bind each one to an ExternalMetadataAttribute. The registered dataset name also flows
        // through (drives the per-file _index synthesizer).
        DataSource parent = dataSource("s3_parent", Map.of());
        Dataset dataset = new Dataset("logs", new DataSourceReference("s3_parent"), "s3://logs/", null, Map.of());
        ProjectMetadata project = projectWith(Map.of("s3_parent", parent), Map.of("logs", dataset));

        UnresolvedRelation relation = new UnresolvedRelation(
            Source.EMPTY,
            new IndexPattern(Source.EMPTY, "logs"),
            false,
            List.of(
                new UnresolvedMetadataAttributeExpression(Source.EMPTY, MetadataAttribute.INDEX),
                new UnresolvedMetadataAttributeExpression(Source.EMPTY, "_id")
            ),
            IndexMode.STANDARD,
            null
        );
        LogicalPlan rewritten = rewrite(relation, project);

        assertThat(rewritten, instanceOf(UnresolvedExternalRelation.class));
        UnresolvedExternalRelation out = (UnresolvedExternalRelation) rewritten;
        assertThat("metadata fields preserved verbatim", out.metadataFields(), hasSize(2));
        assertThat(MetadataAttribute.metadataName(out.metadataFields().get(0)), equalTo(MetadataAttribute.INDEX));
        assertThat(MetadataAttribute.metadataName(out.metadataFields().get(1)), equalTo("_id"));
        assertThat("dataset name threaded", out.datasetName(), equalTo("logs"));
    }

    public void testDatasetReferencingUnknownDataSourceFailsWithExplicitMessage() {
        // Production scenario: a broken cluster-state restore leaves a Dataset whose parent
        // DataSource is no longer registered. DataSourceService.deleteDataSources rejects (409)
        // when any dataset still references a data source, so this is normally impossible —
        // but if the invariant breaks, the rewriter must fail with a message that names the
        // missing parent, not NPE inside mergeSettings. Asserts are off in production, so the
        // rewriter throws IllegalStateException explicitly.
        Dataset orphan = new Dataset("orphan_ds", new DataSourceReference("missing_parent"), "s3://orphan/", null, Map.of());
        // Note: dataSources map intentionally does NOT contain "missing_parent" — this is the
        // broken-state we're simulating.
        ProjectMetadata project = projectWith(Map.of(), Map.of("orphan_ds", orphan));

        IllegalStateException ex = expectThrows(IllegalStateException.class, () -> rewrite(relationOf("orphan_ds"), project));
        assertThat(ex.getMessage(), containsString("dataset [orphan_ds]"));
        assertThat(ex.getMessage(), containsString("unknown data source [missing_parent]"));
    }

    public void testClosedDatasetFailsWithADatasetClosedError() {
        DataSource parent = dataSource("s3_parent", Map.of());
        Dataset dataset = new Dataset("logs", new DataSourceReference("s3_parent"), "s3://logs/", null, Map.of(), null, false);
        ProjectMetadata project = projectWith(Map.of("s3_parent", parent), Map.of("logs", dataset));

        DatasetClosedException ex = expectThrows(DatasetClosedException.class, () -> rewrite(relationOf("logs"), project));
        assertThat(ex.getMessage(), equalTo("dataset [logs] is closed"));
        assertThat(ex.status(), equalTo(RestStatus.BAD_REQUEST));
    }

    public void testDatasetOfAClosedDataSourceFailsWithoutNamingTheDataSource() {
        DataSource parent = new DataSource("s3_parent", "test", null, Map.of(), false);
        Dataset dataset = new Dataset("logs", new DataSourceReference("s3_parent"), "s3://logs/", null, Map.of());
        ProjectMetadata project = projectWith(Map.of("s3_parent", parent), Map.of("logs", dataset));

        DatasetClosedException ex = expectThrows(DatasetClosedException.class, () -> rewrite(relationOf("logs"), project));
        assertThat(ex.getMessage(), equalTo("dataset [logs] is closed"));
        assertThat("the data source is not named", ex.getMessage(), not(containsString("s3_parent")));
    }

    /**
     * The names come from the cluster state when the resolve action ran; a dataset created since is not in the query's snapshot.
     * A wildcard skips it. A name the query gave fails, whether it is alone or next to a dataset that is in the snapshot.
     */
    public void testDatasetCreatedAfterTheSnapshotIsSkippedByAWildcardButNotWhenNamed() {
        DataSource parent = dataSource("s3_parent", Map.of());
        Dataset logsA = new Dataset("logs_a", new DataSourceReference("s3_parent"), "s3://a/", null, Map.of());
        Dataset logsB = new Dataset("logs_b", new DataSourceReference("s3_parent"), "s3://b/", null, Map.of());
        ProjectMetadata snapshot = projectWith(Map.of("s3_parent", parent), Map.of("logs_a", logsA));
        ProjectMetadata resolvedAgainst = projectWith(Map.of("s3_parent", parent), Map.of("logs_a", logsA, "logs_b", logsB));

        UnresolvedRelation wildcard = relationOf("logs_*");
        DatasetRewriter.DatasetResolution resolution = resolve("logs_*", resolvedAgainst, Set.of("logs_a", "logs_b"));
        LogicalPlan rewritten = DatasetRewriter.rewrite(
            wildcard,
            snapshot,
            Map.of(wildcard, resolution),
            false,
            QueryPragmas.EMPTY,
            EsqlFlags.DEFAULTS
        );
        assertThat(tablePathString((UnresolvedExternalRelation) rewritten), equalTo("s3://a/"));

        UnresolvedRelation named = relationOf("logs_b");
        DatasetRewriter.DatasetResolution namedResolution = resolve("logs_b", resolvedAgainst, Set.of("logs_b"));
        VerificationException alone = expectThrows(
            VerificationException.class,
            () -> DatasetRewriter.rewrite(named, snapshot, Map.of(named, namedResolution), false, QueryPragmas.EMPTY, EsqlFlags.DEFAULTS)
        );
        assertThat(alone.getMessage(), containsString("Unknown index [logs_b]"));

        // Next to a dataset that is in the snapshot it must not answer with that one alone
        UnresolvedRelation mixed = relationOf("logs_a,logs_b");
        DatasetRewriter.DatasetResolution mixedResolution = resolve("logs_a,logs_b", resolvedAgainst, Set.of("logs_a", "logs_b"));
        VerificationException next = expectThrows(
            VerificationException.class,
            () -> DatasetRewriter.rewrite(mixed, snapshot, Map.of(mixed, mixedResolution), false, QueryPragmas.EMPTY, EsqlFlags.DEFAULTS)
        );
        assertThat(next.getMessage(), containsString("Unknown index [logs_b]"));
    }

    /** A wildcard skips a closed dataset silently, as it skips a closed index: no warning, no error. */
    public void testWildcardSkipsAClosedDataset() {
        DataSource parent = dataSource("s3_parent", Map.of());
        Dataset open = new Dataset("logs_a", new DataSourceReference("s3_parent"), "s3://a/", null, Map.of());
        Dataset closed = new Dataset("logs_b", new DataSourceReference("s3_parent"), "s3://b/", null, Map.of(), null, false);
        ProjectMetadata project = projectWith(Map.of("s3_parent", parent), Map.of("logs_a", open, "logs_b", closed));

        LogicalPlan rewritten = rewrite(relationOf("logs_*"), project);
        assertThat(rewritten, instanceOf(UnresolvedExternalRelation.class));
        assertThat(tablePathString((UnresolvedExternalRelation) rewritten), equalTo("s3://a/"));
    }

    /** A wildcard skips the datasets of a closed data source silently, as it skips a closed index: no warning, no error. */
    public void testWildcardSkipsTheDatasetsOfAClosedDataSource() {
        DataSource closedParent = new DataSource("closed_parent", "test", null, Map.of(), false);
        DataSource parent = dataSource("s3_parent", Map.of());
        Dataset open = new Dataset("logs_a", new DataSourceReference("s3_parent"), "s3://a/", null, Map.of());
        Dataset underClosed = new Dataset("logs_b", new DataSourceReference("closed_parent"), "s3://b/", null, Map.of());
        ProjectMetadata project = projectWith(
            Map.of("s3_parent", parent, "closed_parent", closedParent),
            Map.of("logs_a", open, "logs_b", underClosed)
        );

        LogicalPlan rewritten = rewrite(relationOf("logs_*"), project);
        assertThat(rewritten, instanceOf(UnresolvedExternalRelation.class));
        assertThat(tablePathString((UnresolvedExternalRelation) rewritten), equalTo("s3://a/"));
    }

    public void testWildcardMatchingOnlyClosedDatasetsLeavesThePlanUnchanged() {
        // Nothing readable under the wildcard: the relation flows through untouched, so it fails the way a pattern that
        // matches nothing does, instead of failing with a closed-dataset error the query never named.
        DataSource parent = dataSource("s3_parent", Map.of());
        Dataset closed = new Dataset("logs_a", new DataSourceReference("s3_parent"), "s3://a/", null, Map.of(), null, false);
        ProjectMetadata project = projectWith(Map.of("s3_parent", parent), Map.of("logs_a", closed));

        UnresolvedRelation relation = relationOf("logs_*");
        assertSame(relation, rewrite(relation, project));
    }

    public void testNamingAClosedDatasetFailsEvenAlongsideAWildcardThatMatchesIt() {
        DataSource parent = dataSource("s3_parent", Map.of());
        Dataset open = new Dataset("logs_a", new DataSourceReference("s3_parent"), "s3://a/", null, Map.of());
        Dataset closed = new Dataset("logs_b", new DataSourceReference("s3_parent"), "s3://b/", null, Map.of(), null, false);
        ProjectMetadata project = projectWith(Map.of("s3_parent", parent), Map.of("logs_a", open, "logs_b", closed));

        DatasetClosedException ex = expectThrows(DatasetClosedException.class, () -> rewrite(relationOf("logs_*,logs_b"), project));
        assertThat(ex.getMessage(), equalTo("dataset [logs_b] is closed"));
    }

    public void testNonSecretSettingsArriveAsTheirOriginalValue() {
        // Non-secret settings are placed in the carrier as their underlying Object (String, Integer,
        // Boolean...). Asserts that mergeSettings does not transform them.
        DataSource parent = dataSource("s3_parent", Map.of("endpoint", new DataSourceSetting("https://s3.example.com", false)));
        Dataset dataset = new Dataset("logs", new DataSourceReference("s3_parent"), "s3://logs/", null, Map.of());
        ProjectMetadata project = projectWith(Map.of("s3_parent", parent), Map.of("logs", dataset));

        LogicalPlan rewritten = rewrite(relationOf("logs"), project);
        assertThat(datasourceParamValue((UnresolvedExternalRelation) rewritten, "endpoint"), equalTo("https://s3.example.com"));
    }

    public void testParentRegionIsNotContributedToMergedConfig() {
        // region is a dataset-level key; a value set on the parent data source must not appear
        // under _datasource after rewriting, so the storage provider cannot accidentally read it.
        DataSource parent = dataSource("s3_parent", Map.of("region", new DataSourceSetting("us-east-1", false)));
        Dataset dataset = new Dataset("logs", new DataSourceReference("s3_parent"), "s3://logs/", null, Map.of());
        ProjectMetadata project = projectWith(Map.of("s3_parent", parent), Map.of("logs", dataset));

        LogicalPlan rewritten = rewrite(relationOf("logs"), project);
        assertThat(datasourceParamValue((UnresolvedExternalRelation) rewritten, "region"), nullValue());
    }

    // ---- Pattern expansion (parity with FROM <index> patterns via IndexNameExpressionResolver) ----

    public void testWildcardMatchesDatasets() {
        // `FROM logs_*` expands through IndexNameExpressionResolver and picks up every dataset whose
        // name matches the glob — same machinery FROM <index> uses for indices and aliases.
        DataSource parent = dataSource("s3_parent", Map.of());
        Dataset a = new Dataset("logs_a", new DataSourceReference("s3_parent"), "s3://a/", null, Map.of());
        Dataset b = new Dataset("logs_b", new DataSourceReference("s3_parent"), "s3://b/", null, Map.of());
        ProjectMetadata project = projectWith(Map.of("s3_parent", parent), Map.of("logs_a", a, "logs_b", b));

        LogicalPlan rewritten = rewrite(relationOf("logs_*"), project);
        assertThat(rewritten, instanceOf(UnionAll.class));
        UnionAll union = (UnionAll) rewritten;
        assertThat(union.children(), hasSize(2));
        assertThat(union.children().get(0), instanceOf(UnresolvedExternalRelation.class));
        assertThat(union.children().get(1), instanceOf(UnresolvedExternalRelation.class));
    }

    public void testWildcardMatchingOnlyDatasetsExcludesThemWhenWildcardsMatchDatasetsOff() {
        // With wildcard-dataset matching off, FROM logs_* does not resolve any dataset: the relation is left untouched
        // and flows to normal index resolution, which excludes datasets; aliases and data streams resolve as
        // before, and views were already expanded upstream by ViewResolver.
        DataSource parent = dataSource("s3_parent", Map.of());
        Dataset a = new Dataset("logs_a", new DataSourceReference("s3_parent"), "s3://a/", null, Map.of());
        Dataset b = new Dataset("logs_b", new DataSourceReference("s3_parent"), "s3://b/", null, Map.of());
        ProjectMetadata project = projectWith(Map.of("s3_parent", parent), Map.of("logs_a", a, "logs_b", b));

        UnresolvedRelation relation = relationOf("logs_*");
        assertSame(relation, rewriteWildcardsDisabled(relation, project));
    }

    public void testWildcardSpanningIndexAndDatasetResolvesToIndexOnlyWhenWildcardsMatchDatasetsOff() {
        // FROM logs_* matching an index and a dataset resolves to the index only (dataset dropped) — not rejected. The
        // wildcard is left untouched for normal resolution, which excludes datasets.
        DataSource parent = dataSource("s3_parent", Map.of());
        Dataset dataset = new Dataset("logs_ds", new DataSourceReference("s3_parent"), "s3://logs/", null, Map.of());
        ProjectMetadata project = projectWithIndices(Map.of("s3_parent", parent), Map.of("logs_ds", dataset), Set.of("logs_idx"));

        UnresolvedRelation relation = relationOf("logs_*");
        assertSame(relation, rewriteWildcardsDisabled(relation, project));
    }

    public void testExactDatasetNameResolvesWhenWildcardsMatchDatasetsOff() {
        // A dataset named exactly still resolves with wildcards_match_datasets off — only wildcards are restricted.
        DataSource parent = dataSource("s3_parent", Map.of());
        Dataset dataset = new Dataset("logs_ds", new DataSourceReference("s3_parent"), "s3://logs/", null, Map.of());
        ProjectMetadata project = projectWith(Map.of("s3_parent", parent), Map.of("logs_ds", dataset));

        LogicalPlan rewritten = rewriteWildcardsDisabled(relationOf("logs_ds"), project);
        assertThat(rewritten, instanceOf(UnresolvedExternalRelation.class));
    }

    public void testPrefixWildcardDoesNotResolveDatasetWhenWildcardsMatchDatasetsOff() {
        // A prefix wildcard is still a wildcard: it does not reach a dataset with wildcards_match_datasets off (datasets need an exact
        // name), so the relation is untouched and reaches no dataset.
        DataSource parent = dataSource("s3_parent", Map.of());
        Dataset dataset = new Dataset("logs_ds", new DataSourceReference("s3_parent"), "s3://logs/", null, Map.of());
        ProjectMetadata project = projectWith(Map.of("s3_parent", parent), Map.of("logs_ds", dataset));

        UnresolvedRelation relation = relationOf("logs_d*");
        assertSame(relation, rewriteWildcardsDisabled(relation, project));
    }

    public void testExplicitDatasetAndIndexMixAllowedWhenWildcardsMatchDatasetsOff() {
        // An explicit dataset named alongside an index still produces the heterogeneous UnionAll with wildcards_match_datasets off —
        // only accidental wildcard mixing is prevented, not deliberate explicit mixing.
        DataSource parent = dataSource("s3_parent", Map.of());
        Dataset dataset = new Dataset("logs_ds", new DataSourceReference("s3_parent"), "s3://logs/", null, Map.of());
        ProjectMetadata project = projectWithIndices(Map.of("s3_parent", parent), Map.of("logs_ds", dataset), Set.of("some_idx"));

        LogicalPlan rewritten = rewriteWildcardsDisabled(relationOf("logs_ds,some_idx"), project);
        assertThat(rewritten, instanceOf(UnionAll.class));
        UnionAll union = (UnionAll) rewritten;
        assertThat(union.children(), hasSize(2));
        assertThat(union.children().get(0), instanceOf(UnresolvedExternalRelation.class));
        assertThat(union.children().get(1), instanceOf(UnresolvedRelation.class));
    }

    public void testWildcardDoesNotPullDatasetAlongsideExactDatasetWhenWildcardsMatchDatasetsOff() {
        // FROM logs_a, logs_* with BOTH logs_a and logs_b registered as datasets: the exact name resolves logs_a and
        // dispatches, but the wildcard must not pull in logs_b. This is the discriminating case for resolve()'s
        // exact-name filter — without it, resolve would return {logs_a, logs_b} and a wildcard would read a dataset.
        DataSource parent = dataSource("s3_parent", Map.of());
        Dataset a = new Dataset("logs_a", new DataSourceReference("s3_parent"), "s3://a/", null, Map.of());
        Dataset b = new Dataset("logs_b", new DataSourceReference("s3_parent"), "s3://b/", null, Map.of());
        ProjectMetadata project = projectWith(Map.of("s3_parent", parent), Map.of("logs_a", a, "logs_b", b));

        DatasetRewriter.DatasetResolution resolution = resolve("logs_a,logs_*", project, Set.of("logs_a", "logs_b"), false);
        assertThat(resolution.resolvedExternalDatasets(), containsInAnyOrder("logs_a"));

        // Rewrite-level twin: only logs_a becomes an external relation; logs_b is not pulled in by the wildcard.
        LogicalPlan rewritten = rewriteWildcardsDisabled(relationOf("logs_a,logs_*"), project);
        assertThat(rewritten, instanceOf(UnresolvedExternalRelation.class));
        assertThat(tablePathString((UnresolvedExternalRelation) rewritten), equalTo("s3://a/"));
    }

    public void testWildcardIndexAndExactDatasetUnionWhenWildcardsMatchDatasetsOff() {
        // FROM foo*, bar — a wildcard over indices plus an explicitly-named dataset — still unions: the wildcard
        // resolves to indices (datasets excluded), the exact name resolves the dataset.
        DataSource parent = dataSource("s3_parent", Map.of());
        Dataset bar = new Dataset("bar", new DataSourceReference("s3_parent"), "s3://bar/", null, Map.of());
        ProjectMetadata project = projectWithIndices(Map.of("s3_parent", parent), Map.of("bar", bar), Set.of("foo_1", "foo_2"));

        LogicalPlan rewritten = rewriteWildcardsDisabled(relationOf("foo*,bar"), project);
        assertThat(rewritten, instanceOf(UnionAll.class));
        UnionAll union = (UnionAll) rewritten;
        assertThat(union.children(), hasSize(2));
        // Dataset branch first (buildDatasetBranch loop), then the index branch for the wildcard.
        assertThat(union.children().get(0), instanceOf(UnresolvedExternalRelation.class));
        assertThat(union.children().get(1), instanceOf(UnresolvedRelation.class));
    }

    public void testAnyPatternCouldMatchDatasetRespectsWildcardsMatchDatasets() {
        // The cheap pre-check that gates dispatch: a wildcard could match a dataset only when wildcard-dataset matching
        // is on; an exact name always could; an exclusion never does; no registered datasets short-circuits.
        Set<String> datasets = Set.of("logs_ds");
        assertTrue(DatasetRewriter.anyPatternCouldMatchDataset(List.of("logs_*"), datasets, true));
        assertFalse(DatasetRewriter.anyPatternCouldMatchDataset(List.of("logs_*"), datasets, false));
        assertTrue(DatasetRewriter.anyPatternCouldMatchDataset(List.of("logs_ds"), datasets, true));
        assertTrue(DatasetRewriter.anyPatternCouldMatchDataset(List.of("logs_ds"), datasets, false));
        assertFalse(DatasetRewriter.anyPatternCouldMatchDataset(List.of("-logs_ds"), datasets, false));
        assertFalse(DatasetRewriter.anyPatternCouldMatchDataset(List.of("logs_ds"), Set.of(), false));
        // Date math: with the setting on, dispatch is conservative on the '<' prefix; with it off the pattern resolves
        // and a non-match is skipped.
        assertTrue(DatasetRewriter.anyPatternCouldMatchDataset(List.of("<metrics-{now/d}>"), datasets, true));
        assertFalse(DatasetRewriter.anyPatternCouldMatchDataset(List.of("<metrics-{now/d}>"), datasets, false));
    }

    public void testBareWildcardExcludesDatasetWhenWildcardsMatchDatasetsOff() {
        // FROM * with wildcards_match_datasets off reaches no dataset — the registered one is not swept in.
        DataSource parent = dataSource("s3_parent", Map.of());
        Dataset dataset = new Dataset("logs_ds", new DataSourceReference("s3_parent"), "s3://logs/", null, Map.of());
        ProjectMetadata project = projectWithIndices(Map.of("s3_parent", parent), Map.of("logs_ds", dataset), Set.of("some_idx"));

        UnresolvedRelation relation = relationOf("*");
        assertSame(relation, rewriteWildcardsDisabled(relation, project));
    }

    public void testMultipleExactDatasetsResolveWhenWildcardsMatchDatasetsOff() {
        // Several datasets named exactly still union with wildcards_match_datasets off — only wildcards are restricted.
        DataSource parent = dataSource("s3_parent", Map.of());
        Dataset ds1 = new Dataset("ds1", new DataSourceReference("s3_parent"), "s3://a/", null, Map.of());
        Dataset ds2 = new Dataset("ds2", new DataSourceReference("s3_parent"), "s3://b/", null, Map.of());
        ProjectMetadata project = projectWith(Map.of("s3_parent", parent), Map.of("ds1", ds1, "ds2", ds2));

        LogicalPlan rewritten = rewriteWildcardsDisabled(relationOf("ds1,ds2"), project);
        assertThat(rewritten, instanceOf(UnionAll.class));
        UnionAll union = (UnionAll) rewritten;
        assertThat(union.children(), hasSize(2));
        assertThat(union.children().get(0), instanceOf(UnresolvedExternalRelation.class));
        assertThat(union.children().get(1), instanceOf(UnresolvedExternalRelation.class));
    }

    public void testExclusionOfExactDatasetResolvesToNoDatasetWhenWildcardsMatchDatasetsOff() {
        // An exact dataset excluded by a trailing -pattern resolves to nothing — the exclusion removes it during
        // abstraction expansion, so no dataset survives (independent of the setting, but pinned here for the off path).
        DataSource parent = dataSource("s3_parent", Map.of());
        Dataset dataset = new Dataset("logs_ds", new DataSourceReference("s3_parent"), "s3://logs/", null, Map.of());
        ProjectMetadata project = projectWith(Map.of("s3_parent", parent), Map.of("logs_ds", dataset));

        UnresolvedRelation relation = relationOf("logs_ds,-logs_ds");
        assertSame(relation, rewriteWildcardsDisabled(relation, project));
    }

    public void testExplicitUnauthorizedDatasetSurfacedWhenWildcardsMatchDatasetsOff() {
        // An explicitly-named unauthorized dataset is still reported (→ Unknown index) with wildcards_match_datasets off — the exact
        // name reaches resolution and explicitUnauthorized is computed before the wildcard filter.
        DataSource parent = dataSource("s3_parent", Map.of());
        Dataset dataset = new Dataset("secret_ds", new DataSourceReference("s3_parent"), "s3://s/", null, Map.of());
        ProjectMetadata project = projectWith(Map.of("s3_parent", parent), Map.of("secret_ds", dataset));

        DatasetRewriter.DatasetResolution resolution = resolve("secret_ds", project, Set.of(), false);
        assertThat(resolution.explicitUnauthorized(), containsInAnyOrder("secret_ds"));
        assertThat(resolution.resolvedExternalDatasets(), hasSize(0));
    }

    public void testWildcardsMatchDatasetsFlipsBehaviourForSameQuery() {
        // The same FROM logs_* over a dataset: with wildcards_match_datasets ON it reads the dataset, with it OFF it does not (the
        // relation is untouched). Proves the setting actually controls wildcard-to-dataset resolution.
        DataSource parent = dataSource("s3_parent", Map.of());
        Dataset dataset = new Dataset("logs_ds", new DataSourceReference("s3_parent"), "s3://logs/", null, Map.of());
        ProjectMetadata project = projectWith(Map.of("s3_parent", parent), Map.of("logs_ds", dataset));

        // Setting on: the wildcard resolves the dataset.
        assertThat(rewrite(relationOf("logs_*"), project), instanceOf(UnresolvedExternalRelation.class));
        // Setting off: the wildcard is left untouched, so it reaches no dataset.
        UnresolvedRelation relation = relationOf("logs_*");
        assertSame(relation, rewriteWildcardsDisabled(relation, project));
    }

    public void testWildcardsMatchDatasetsStopsAtViewBranches() {
        // The caller's wildcard reaches the dataset, the same wildcard in a view body does not: the caller's SET stops at the
        // view boundary. The two relations are equal; only the view branch they sit in tells them apart.
        DataSource parent = dataSource("s3_parent", Map.of());
        Dataset dataset = new Dataset("logs_ds", new DataSourceReference("s3_parent"), "s3://logs/", null, Map.of());
        ProjectMetadata project = projectWith(Map.of("s3_parent", parent), Map.of("logs_ds", dataset));

        UnresolvedRelation callers = relationOf("logs_*");
        UnresolvedRelation inView = relationOf("logs_*");
        assertEquals(callers, inView);
        LinkedHashMap<String, LogicalPlan> branches = new LinkedHashMap<>();
        branches.put("main", callers);
        branches.put("logs_view", inView);
        BranchPlan plan = new BranchPlan(Source.EMPTY, branches, Map.of("logs_view", BranchIdentity.view("logs_view")), List.of());

        LogicalPlan rewritten = rewrite(plan, project);
        assertThat(rewritten.children().get(0), instanceOf(UnresolvedExternalRelation.class));
        assertSame(inView, rewritten.children().get(1));
    }

    public void testWildcardsMatchDatasetsAppliesToUserSubqueryBranches() {
        // A subquery the user wrote is not a view: its wildcard keeps the caller's setting, like the branch beside it.
        DataSource parent = dataSource("s3_parent", Map.of());
        Dataset dataset = new Dataset("logs_ds", new DataSourceReference("s3_parent"), "s3://logs/", null, Map.of());
        ProjectMetadata project = projectWith(Map.of("s3_parent", parent), Map.of("logs_ds", dataset));

        LinkedHashMap<String, LogicalPlan> branches = new LinkedHashMap<>();
        branches.put("main", relationOf("logs_*"));
        branches.put("unnamed_view_1", relationOf("logs_*"));
        BranchPlan plan = new BranchPlan(Source.EMPTY, branches, Map.of("unnamed_view_1", BranchIdentity.SUBQUERY), List.of());

        LogicalPlan rewritten = rewrite(plan, project);
        assertThat(rewritten.children().get(0), instanceOf(UnresolvedExternalRelation.class));
        assertThat(rewritten.children().get(1), instanceOf(UnresolvedExternalRelation.class));
    }

    public void testWildcardsMatchDatasetsStaysOffInsideNestedBranchesOfAViewBranch() {
        // Everything beneath a view branch belongs to the view, including the branches of a union nested in its body.
        DataSource parent = dataSource("s3_parent", Map.of());
        Dataset dataset = new Dataset("logs_ds", new DataSourceReference("s3_parent"), "s3://logs/", null, Map.of());
        ProjectMetadata project = projectWith(Map.of("s3_parent", parent), Map.of("logs_ds", dataset));

        UnresolvedRelation first = relationOf("logs_*");
        UnresolvedRelation second = relationOf("logs_*");
        LinkedHashMap<String, LogicalPlan> nested = new LinkedHashMap<>();
        nested.put("first", first);
        nested.put("second", second);
        BranchPlan body = new BranchPlan(Source.EMPTY, nested, Map.of(), List.of());
        LinkedHashMap<String, LogicalPlan> branches = new LinkedHashMap<>();
        branches.put("logs_view", body);
        BranchPlan plan = new BranchPlan(Source.EMPTY, branches, Map.of("logs_view", BranchIdentity.view("logs_view")), List.of());

        LogicalPlan rewritten = rewrite(plan, project);
        assertSame(first, rewritten.children().get(0).children().get(0));
        assertSame(second, rewritten.children().get(0).children().get(1));
    }

    public void testViewDefinitionEnablesWildcardsMatchDatasetsForItsOwnBodyOnly() {
        // The caller's setting is off. outer_view SET wildcards_match_datasets, so its own wildcard resolves the dataset.
        // nested_view did not, so the same wildcard inside it does not — a view's SET does not leak into a nested view,
        // and a nested view's SET is what turns the flag on for that body alone.
        DataSource parent = dataSource("s3_parent", Map.of());
        Dataset dataset = new Dataset("logs_ds", new DataSourceReference("s3_parent"), "s3://logs/", null, Map.of());
        ProjectMetadata project = projectWith(Map.of("s3_parent", parent), Map.of("logs_ds", dataset));

        UnresolvedRelation caller = relationOf("logs_*");
        UnresolvedRelation inOuter = relationOf("logs_*");
        UnresolvedRelation inNested = relationOf("logs_*");
        LinkedHashMap<String, LogicalPlan> outerBody = new LinkedHashMap<>();
        outerBody.put("own", inOuter);
        outerBody.put("nested_view", inNested);
        BranchPlan outer = new BranchPlan(Source.EMPTY, outerBody, Map.of("nested_view", BranchIdentity.view("nested_view")), List.of());
        LinkedHashMap<String, LogicalPlan> rootBranches = new LinkedHashMap<>();
        rootBranches.put("main", caller);
        rootBranches.put("outer_view", outer);
        BranchPlan plan = new BranchPlan(Source.EMPTY, rootBranches, Map.of("outer_view", BranchIdentity.view("outer_view")), List.of());

        ViewQuerySettings datasetsOn = new ViewQuerySettings(UnmappedResolution.DEFAULT, false, true, Set.of("wildcards_match_datasets"));
        LogicalPlan outerOn = rewriteDatasetsUnsecured(plan, project, RESOLVER, false, Map.of("outer_view", datasetsOn));
        assertSame(caller, outerOn.children().get(0));
        assertThat(outerOn.children().get(1).children().get(0), instanceOf(UnresolvedExternalRelation.class));
        assertSame(inNested, outerOn.children().get(1).children().get(1));

        LogicalPlan nestedOn = rewriteDatasetsUnsecured(plan, project, RESOLVER, false, Map.of("nested_view", datasetsOn));
        assertSame(caller, nestedOn.children().get(0));
        assertSame(inOuter, nestedOn.children().get(1).children().get(0));
        assertThat(nestedOn.children().get(1).children().get(1), instanceOf(UnresolvedExternalRelation.class));
    }

    public void testAliasAlongsideExactDatasetUnionsWhenWildcardsMatchDatasetsOff() {
        // An alias is index-like: FROM logs_ds, my_alias unions the exact dataset with the alias, wildcards_match_datasets off.
        LogicalPlan rewritten = rewriteWildcardsDisabled(relationOf("logs_ds,my_alias"), projectWithDatasetAliasAndDataStream());
        assertThat(rewritten, instanceOf(UnionAll.class));
        UnionAll union = (UnionAll) rewritten;
        assertThat(union.children(), hasSize(2));
        assertThat(union.children().get(0), instanceOf(UnresolvedExternalRelation.class));
        assertThat(union.children().get(1), instanceOf(UnresolvedRelation.class));
    }

    public void testDataStreamAlongsideExactDatasetUnionsWhenWildcardsMatchDatasetsOff() {
        // A data stream is index-like too: FROM logs_ds, my_ds unions the exact dataset with the data stream, setting off.
        LogicalPlan rewritten = rewriteWildcardsDisabled(relationOf("logs_ds,my_ds"), projectWithDatasetAliasAndDataStream());
        assertThat(rewritten, instanceOf(UnionAll.class));
        assertThat(((UnionAll) rewritten).children().get(0), instanceOf(UnresolvedExternalRelation.class));
    }

    public void testWildcardMatchingNoDatasetsLeavesPlanUnchanged() {
        // Pattern matching no datasets and no indices is left for the analyzer to handle (which will
        // error appropriately based on the request's IndicesOptions).
        DataSource parent = dataSource("s3_parent", Map.of());
        Dataset dataset = new Dataset("logs", new DataSourceReference("s3_parent"), "s3://logs/", null, Map.of());
        ProjectMetadata project = projectWith(Map.of("s3_parent", parent), Map.of("logs", dataset));

        UnresolvedRelation relation = relationOf("metrics_*");
        assertSame(relation, rewrite(relation, project));
    }

    public void testClosedIndexCountsAsNonDatasetInHeterogeneousUnionAll() {
        // The rewriter's IndicesOptions are based on IndexResolver.DEFAULT_OPTIONS so the gatekeeper
        // matches user-side semantics. allowClosedIndices=true means a closed index in the pattern
        // appears in the resolver's result and is bucketed as a non-dataset — preventing the
        // silent-drop where a closed index would disappear and the rewriter would produce a
        // dataset-only relation.
        DataSource parent = dataSource("s3_parent", Map.of());
        Dataset dataset = new Dataset("logs", new DataSourceReference("s3_parent"), "s3://logs/", null, Map.of());

        ProjectMetadata.Builder builder = ProjectMetadata.builder(ProjectId.DEFAULT)
            .putCustom(DataSourceMetadata.TYPE, new DataSourceMetadata(Map.of("s3_parent", parent)))
            .datasets(Map.of("logs", dataset));
        builder.put(
            IndexMetadata.builder("my_closed_index")
                .settings(
                    Settings.builder()
                        .put(IndexMetadata.SETTING_VERSION_CREATED, IndexVersion.current())
                        .put(IndexMetadata.SETTING_NUMBER_OF_SHARDS, 1)
                        .put(IndexMetadata.SETTING_NUMBER_OF_REPLICAS, 0)
                        .build()
                )
                .state(IndexMetadata.State.CLOSE)
                .build(),
            false
        );
        ProjectMetadata project = builder.build();

        LogicalPlan rewritten = rewrite(relationOf("my_closed_index,logs"), project);

        assertThat(rewritten, instanceOf(UnionAll.class));
        UnionAll union = (UnionAll) rewritten;
        assertThat(union.children(), hasSize(2));
        assertThat(union.children().get(0), instanceOf(UnresolvedExternalRelation.class));
        assertThat(union.children().get(1), instanceOf(UnresolvedRelation.class));
    }

    public void testWildcardSpanningIndicesAndDatasetsProducesUnionAll() {
        // `FROM logs_*` matching both real indices and datasets produces a heterogeneous
        // UnionAll instead of rejecting. The index branch is a single UnresolvedRelation whose
        // pattern holds the concrete resolved index name(s); each dataset becomes its own branch.
        DataSource parent = dataSource("s3_parent", Map.of());
        Dataset ds = new Dataset("logs_dataset", new DataSourceReference("s3_parent"), "s3://logs/", null, Map.of());
        ProjectMetadata project = projectWithIndices(Map.of("s3_parent", parent), Map.of("logs_dataset", ds), Set.of("logs_index"));

        LogicalPlan rewritten = rewrite(relationOf("logs_*"), project);

        assertThat(rewritten, instanceOf(UnionAll.class));
        UnionAll union = (UnionAll) rewritten;
        assertThat(union.children(), hasSize(2));
        assertThat(union.children().get(0), instanceOf(UnresolvedExternalRelation.class));
        assertThat(union.children().get(1), instanceOf(UnresolvedRelation.class));
    }

    public void testWildcardMatchingDatasetUnderCpsPreservesRemoteHalf() {
        // `FROM logs_*` matches a local dataset and no local index. With CPS on, the same wildcard may also match
        // indices in linked projects — mirror views: keep the dataset's external relation AND re-emit the original
        // wildcard as an UnresolvedRelation so the remote half resolves at field-caps (instead of dropping it).
        DataSource parent = dataSource("s3_parent", Map.of());
        Dataset ds = new Dataset("logs_dataset", new DataSourceReference("s3_parent"), "s3://logs/", null, Map.of());
        ProjectMetadata project = projectWith(Map.of("s3_parent", parent), Map.of("logs_dataset", ds));

        LogicalPlan rewritten = rewriteWithAuthorizedCps(relationOf("logs_*"), project, Set.of("logs_dataset"));

        assertThat(rewritten, instanceOf(UnionAll.class));
        List<LogicalPlan> children = rewritten.children();
        assertThat(children, hasSize(2));
        assertThat(children.get(0), instanceOf(UnresolvedExternalRelation.class));
        assertThat(children.get(1), instanceOf(UnresolvedRelation.class));
        assertThat(((UnresolvedRelation) children.get(1)).indexPattern().indexPattern(), equalTo("logs_*"));
    }

    public void testWildcardMatchingDatasetWithoutCpsNotPreserved() {
        // Same query, CPS off (the shipped config today): the dataset replaces the relation outright, no remote pass.
        DataSource parent = dataSource("s3_parent", Map.of());
        Dataset ds = new Dataset("logs_dataset", new DataSourceReference("s3_parent"), "s3://logs/", null, Map.of());
        ProjectMetadata project = projectWith(Map.of("s3_parent", parent), Map.of("logs_dataset", ds));

        LogicalPlan rewritten = rewriteWithAuthorized(relationOf("logs_*"), project, Set.of("logs_dataset"));

        assertThat(rewritten, instanceOf(UnresolvedExternalRelation.class));
    }

    public void testExplicitDatasetNameUnderCpsEmitsShadow() {
        // An exact (non-wildcard) dataset name has no wildcard to re-emit, so its remote half would never reach
        // field-caps. Under CPS the rewriter emits a DatasetShadowRelation sibling next to the dataset's external
        // relation (inside a plain UnionAll) so the lenient linked pass can federate a remote index of the same name —
        // the dataset analog of ViewResolver's OPTIONAL-shadow branch. The unmatched shadow is later stripped by the
        // analyzer, returning to the bare external shape; matched, it survives as a sibling EsRelation.
        DataSource parent = dataSource("s3_parent", Map.of());
        Dataset ds = new Dataset("logs_dataset", new DataSourceReference("s3_parent"), "s3://logs/", null, Map.of());
        ProjectMetadata project = projectWith(Map.of("s3_parent", parent), Map.of("logs_dataset", ds));

        LogicalPlan rewritten = rewriteWithAuthorizedCps(relationOf("logs_dataset"), project, Set.of("logs_dataset"));

        assertThat(rewritten, instanceOf(UnionAll.class));
        List<LogicalPlan> children = rewritten.children();
        assertThat(children, hasSize(2));
        assertThat(children.get(0), instanceOf(UnresolvedExternalRelation.class));
        assertThat(children.get(1), instanceOf(DatasetShadowRelation.class));
        DatasetShadowRelation shadow = (DatasetShadowRelation) children.get(1);
        assertThat(shadow.datasetName(), equalTo("logs_dataset"));
        assertThat(shadow.linkedIndexPattern().pattern().indexPattern(), equalTo("logs_dataset"));
    }

    public void testExplicitDatasetNameWithoutCpsEmitsNoShadow() {
        // Same query, CPS off (the shipped config today): the dataset replaces the relation outright, no shadow.
        DataSource parent = dataSource("s3_parent", Map.of());
        Dataset ds = new Dataset("logs_dataset", new DataSourceReference("s3_parent"), "s3://logs/", null, Map.of());
        ProjectMetadata project = projectWith(Map.of("s3_parent", parent), Map.of("logs_dataset", ds));

        LogicalPlan rewritten = rewriteWithAuthorized(relationOf("logs_dataset"), project, Set.of("logs_dataset"));

        assertThat(rewritten, instanceOf(UnresolvedExternalRelation.class));
    }

    public void testExplicitDatasetShadowCarriesTrailingExclusions() {
        // The shadow's pattern is the exact name plus the relation's trailing exclusions, so the remote half honors the
        // same exclusions the local FROM did — mirroring ViewResolver.collectExclusionsAfterPosition.
        DataSource parent = dataSource("s3_parent", Map.of());
        Dataset a = new Dataset("logs_a", new DataSourceReference("s3_parent"), "s3://a/", null, Map.of());
        Dataset b = new Dataset("logs_b", new DataSourceReference("s3_parent"), "s3://b/", null, Map.of());
        ProjectMetadata project = projectWith(Map.of("s3_parent", parent), Map.of("logs_a", a, "logs_b", b));

        LogicalPlan rewritten = rewriteWithAuthorizedCps(relationOf("logs_a,-stale-*"), project, Set.of("logs_a"));

        assertThat(rewritten, instanceOf(UnionAll.class));
        List<LogicalPlan> children = rewritten.children();
        // external(logs_a) + shadow(logs_a,-stale-*); the exclusion-only relation has no positive wildcard so no
        // UnresolvedRelation is preserved.
        assertThat(children, hasSize(2));
        assertThat(children.get(0), instanceOf(UnresolvedExternalRelation.class));
        DatasetShadowRelation shadow = (DatasetShadowRelation) children.get(1);
        assertThat(shadow.linkedIndexPattern().pattern().indexPattern(), equalTo("logs_a,-stale-*"));
    }

    public void testMultipleExactDatasetNamesUnderCpsEmitShadowEach() {
        // FROM ds1,ds2 (both exact) under CPS: two externals + two shadows in one UnionAll.
        DataSource parent = dataSource("s3_parent", Map.of());
        Dataset ds1 = new Dataset("ds1", new DataSourceReference("s3_parent"), "s3://a/", null, Map.of());
        Dataset ds2 = new Dataset("ds2", new DataSourceReference("s3_parent"), "s3://b/", null, Map.of());
        ProjectMetadata project = projectWith(Map.of("s3_parent", parent), Map.of("ds1", ds1, "ds2", ds2));

        LogicalPlan rewritten = rewriteWithAuthorizedCps(relationOf("ds1,ds2"), project, Set.of("ds1", "ds2"));

        assertThat(rewritten, instanceOf(UnionAll.class));
        List<LogicalPlan> children = rewritten.children();
        assertThat(children, hasSize(4));
        long externalCount = children.stream().filter(c -> c instanceof UnresolvedExternalRelation).count();
        long shadowCount = children.stream().filter(c -> c instanceof DatasetShadowRelation).count();
        assertThat(externalCount, equalTo(2L));
        assertThat(shadowCount, equalTo(2L));
    }

    public void testInterleavedExclusionAppliesPositionallyToShadows() {
        // FROM ds1,-x,ds2 — exclusions are positional (ES applies them left-to-right): -x precedes ds2, so only ds1's
        // shadow carries it. (A global sweep would wrongly narrow ds2's shadow with -x too.)
        DataSource parent = dataSource("s3_parent", Map.of());
        Dataset ds1 = new Dataset("ds1", new DataSourceReference("s3_parent"), "s3://a/", null, Map.of());
        Dataset ds2 = new Dataset("ds2", new DataSourceReference("s3_parent"), "s3://b/", null, Map.of());
        ProjectMetadata project = projectWith(Map.of("s3_parent", parent), Map.of("ds1", ds1, "ds2", ds2));

        LogicalPlan rewritten = rewriteWithAuthorizedCps(relationOf("ds1,-x,ds2"), project, Set.of("ds1", "ds2"));

        assertThat(rewritten, instanceOf(UnionAll.class));
        Set<String> shadowPatterns = rewritten.children()
            .stream()
            .filter(c -> c instanceof DatasetShadowRelation)
            .map(c -> ((DatasetShadowRelation) c).linkedIndexPattern().pattern().indexPattern())
            .collect(java.util.stream.Collectors.toSet());
        assertThat(shadowPatterns, equalTo(Set.of("ds1,-x", "ds2")));
    }

    public void testHeterogeneousFromUnderCpsEmitsShadowForDataset() {
        // A heterogeneous FROM (local index + local dataset) under CPS must run the same
        // non-remotable-abstraction rail as a dataset-only FROM. The dataset's exact name gets a DatasetShadowRelation
        // so a remote index of the same name reads both, a remote view of the same name is ignored, and a remote dataset of
        // the same name is invisible. Before the unification the heterogeneous path returned before the CPS rail,
        // silently skipping the dataset's remote half.
        DataSource parent = dataSource("s3_parent", Map.of());
        Dataset ds = new Dataset("logs_dataset", new DataSourceReference("s3_parent"), "s3://logs/", null, Map.of());
        ProjectMetadata project = projectWithIndices(Map.of("s3_parent", parent), Map.of("logs_dataset", ds), Set.of("some_idx"));

        LogicalPlan rewritten = rewriteWithAuthorizedCps(relationOf("some_idx,logs_dataset"), project, Set.of("logs_dataset"));

        assertThat(rewritten, instanceOf(UnionAll.class));
        List<LogicalPlan> children = rewritten.children();
        // external(logs_dataset) + index branch(some_idx) + shadow(logs_dataset)
        assertThat(children, hasSize(3));
        assertThat(children.get(0), instanceOf(UnresolvedExternalRelation.class));
        assertThat(children.get(1), instanceOf(UnresolvedRelation.class));
        assertThat(((UnresolvedRelation) children.get(1)).indexPattern().indexPattern(), equalTo("some_idx"));
        assertThat(children.get(2), instanceOf(DatasetShadowRelation.class));
        assertThat(((DatasetShadowRelation) children.get(2)).datasetName(), equalTo("logs_dataset"));
    }

    public void testExactDatasetShadowsDoNotConsumeTheRewriteCap() {
        // The rewrite-time cap counts real reads (datasets + index branch), not the speculative shadows. A shadow
        // strips when its exact name has no remote namesake (the common case), so it must not eat the per-FROM budget.
        // Five exact datasets under CPS = 5 externals + 5 shadows = 10 UnionAll children but only 5 real reads, so it
        // must NOT be rejected at rewrite -- otherwise the shadows would silently halve the dataset budget.
        DataSource parent = dataSource("s3_parent", Map.of());
        Map<String, Dataset> datasets = new HashMap<>();
        for (int i = 0; i < 5; i++) {
            datasets.put("ds" + i, new Dataset("ds" + i, new DataSourceReference("s3_parent"), "s3://" + i + "/", null, Map.of()));
        }
        ProjectMetadata project = projectWith(Map.of("s3_parent", parent), datasets);

        LogicalPlan rewritten = rewriteWithAuthorizedCps(relationOf("ds0,ds1,ds2,ds3,ds4"), project, datasets.keySet());

        assertThat(rewritten, instanceOf(UnionAll.class));
        UnionAll union = (UnionAll) rewritten;
        assertThat(union.children(), hasSize(10)); // 5 externals + 5 shadows
        assertThat(union.children().stream().filter(c -> c instanceof DatasetShadowRelation).count(), equalTo(5L));
    }

    public void testNonStringSettingsArePreservedThroughCarrier() {
        // Non-secret DataSourceSetting values can be Integer/Long/Boolean — the carrier (Map<String,
        // Object>) should preserve their type. Plugins that read these don't need to parse strings.
        DataSource parent = dataSource(
            "s3_parent",
            Map.of(
                "max_connections",
                new DataSourceSetting(50, false),
                "request_timeout_ms",
                new DataSourceSetting(30000L, false),
                "use_compression",
                new DataSourceSetting(Boolean.TRUE, false)
            )
        );
        Dataset dataset = new Dataset("logs", new DataSourceReference("s3_parent"), "s3://logs/", null, Map.of("format", "parquet"));
        ProjectMetadata project = projectWith(Map.of("s3_parent", parent), Map.of("logs", dataset));

        LogicalPlan rewritten = rewrite(relationOf("logs"), project);

        assertThat(rewritten, instanceOf(UnresolvedExternalRelation.class));
        UnresolvedExternalRelation out = (UnresolvedExternalRelation) rewritten;
        assertThat(datasourceParamValue(out, "max_connections"), equalTo(50));
        assertThat(datasourceParamValue(out, "request_timeout_ms"), equalTo(30000L));
        assertThat(datasourceParamValue(out, "use_compression"), equalTo(Boolean.TRUE));
        assertThat(out.config().get("format"), equalTo((Object) "parquet"));
    }

    public void testSecretSettingsForwardedAsPlaintextString() {
        // Plaintext-stored secrets (the no-encryption-service producer path) pass through mergeSettings
        // as their original String. The connector receives the String directly — no decrypt needed.
        DataSource parent = dataSource("s3_parent", Map.of("access_key", new DataSourceSetting("AKIAEXAMPLE_SECRET_VALUE", true)));
        Dataset dataset = new Dataset("logs", new DataSourceReference("s3_parent"), "s3://logs/", null, Map.of());
        ProjectMetadata project = projectWith(Map.of("s3_parent", parent), Map.of("logs", dataset));

        LogicalPlan rewritten = rewrite(relationOf("logs"), project);

        UnresolvedExternalRelation out = (UnresolvedExternalRelation) rewritten;
        Object accessKey = datasourceParamValue(out, "access_key");
        assertThat(accessKey, instanceOf(String.class));
        assertThat(accessKey, equalTo("AKIAEXAMPLE_SECRET_VALUE"));
    }

    public void testSecretSettingsForwardedAsEncryptedDataCarrier() {
        // Encrypted secrets (the master-side encryption step produced an EncryptedData carrier) pass
        // through mergeSettings by reference. The decryption step at the connector boundary
        // (DataSourceCredentials.decryptInPlace) recognizes the carrier by type and materialises
        // plaintext just before the SDK call.
        EncryptedData carrier = new EncryptedData("test-key", new byte[] { 1, 2, 3, 4, 5, 6, 7, 8 });
        DataSource parent = dataSource("s3_parent", Map.of("access_key", new DataSourceSetting(carrier, true)));
        Dataset dataset = new Dataset("logs", new DataSourceReference("s3_parent"), "s3://logs/", null, Map.of());
        ProjectMetadata project = projectWith(Map.of("s3_parent", parent), Map.of("logs", dataset));

        LogicalPlan rewritten = rewrite(relationOf("logs"), project);

        UnresolvedExternalRelation out = (UnresolvedExternalRelation) rewritten;
        Object accessKey = datasourceParamValue(out, "access_key");
        assertThat("encrypted secret stays an EncryptedData carrier on the live config map", accessKey, instanceOf(EncryptedData.class));
        assertSame("carrier is forwarded by reference", carrier, accessKey);
    }

    public void testFastPathSkipsResolverWhenNoPatternCouldMatchDataset() {
        // A pattern that doesn't match any registered dataset name (literal or wildcard) skips the
        // full resolver expansion. The relation is returned unchanged for the analyzer to handle
        // as today. Verified by `assertSame` — the relation reference is the same instance.
        DataSource parent = dataSource("s3_parent", Map.of());
        Dataset dataset = new Dataset("logs", new DataSourceReference("s3_parent"), "s3://logs/", null, Map.of());
        ProjectMetadata project = projectWith(Map.of("s3_parent", parent), Map.of("logs", dataset));

        UnresolvedRelation relation = relationOf("metrics_unrelated");
        assertSame(relation, rewrite(relation, project));
    }

    public void testWildcardWithExclusion() {
        // `FROM logs_*, -logs_test` picks up matching datasets minus the excluded one.
        DataSource parent = dataSource("s3_parent", Map.of());
        Dataset a = new Dataset("logs_a", new DataSourceReference("s3_parent"), "s3://a/", null, Map.of());
        Dataset test = new Dataset("logs_test", new DataSourceReference("s3_parent"), "s3://test/", null, Map.of());
        ProjectMetadata project = projectWith(Map.of("s3_parent", parent), Map.of("logs_a", a, "logs_test", test));

        LogicalPlan rewritten = rewrite(relationOf("logs_*,-logs_test"), project);
        assertThat(rewritten, instanceOf(UnresolvedExternalRelation.class));
        UnresolvedExternalRelation out = (UnresolvedExternalRelation) rewritten;
        assertThat(tablePathString(out), equalTo("s3://a/"));
    }

    public void testWildcardAtMaxBranchCountSucceeds() {
        int cap = 5;
        DataSource parent = dataSource("s3_parent", Map.of());
        Map<String, Dataset> datasets = new HashMap<>();
        for (int i = 0; i < cap; i++) {
            datasets.put(
                "logs_" + i,
                new Dataset("logs_" + i, new DataSourceReference("s3_parent"), "s3://logs/" + i + "/", null, Map.of())
            );
        }
        ProjectMetadata project = projectWith(Map.of("s3_parent", parent), datasets);

        EsqlFlags flags = EsqlFlags.withMaxBranchCountPerMerge(cap);
        LogicalPlan rewritten = DatasetRewriter.rewriteUnsecured(
            relationOf("logs_*"),
            project,
            RESOLVER,
            true,
            Map.of(),
            QueryPragmas.EMPTY,
            flags
        );

        assertThat(rewritten, instanceOf(UnionAll.class));
        UnionAll union = (UnionAll) rewritten;
        assertThat(union.children(), hasSize(cap));
    }

    public void testWildcardOverMaxBranchCountRejectsWithUserFacingMessage() {
        // A wildcard matching more datasets than the cap is rejected before the UnionAll is built. Uses a small constant
        // so the test stays cheap regardless of what the production default is.
        int cap = 5;
        DataSource parent = dataSource("s3_parent", Map.of());
        Map<String, Dataset> datasets = new HashMap<>();
        for (int i = 0; i < cap + 1; i++) {
            datasets.put(
                "logs_" + i,
                new Dataset("logs_" + i, new DataSourceReference("s3_parent"), "s3://logs/" + i + "/", null, Map.of())
            );
        }
        ProjectMetadata project = projectWith(Map.of("s3_parent", parent), datasets);

        EsqlFlags flags = EsqlFlags.withMaxBranchCountPerMerge(cap);
        VerificationException ex = expectThrows(
            VerificationException.class,
            () -> DatasetRewriter.rewriteUnsecured(relationOf("logs_*"), project, RESOLVER, true, Map.of(), QueryPragmas.EMPTY, flags)
        );
        assertThat(ex.getMessage(), containsString("FROM [logs_*]"));
        assertThat(ex.getMessage(), containsString("resolved to " + (cap + 1) + " branches"));
        assertThat(ex.getMessage(), containsString("the limit of " + cap));
        assertThat(ex.getMessage(), containsString("[" + EsqlFlags.ESQL_MAX_BRANCH_COUNT_PER_MERGE.getKey() + "] cluster setting"));
        assertThat(ex.getMessage(), containsString("Narrow the pattern"));
    }

    public void testWildcardOverMaxBranchCountPragmaRejectsWithPragmaMessage() {
        int cap = 2;
        DataSource parent = dataSource("s3_parent", Map.of());
        Map<String, Dataset> datasets = new HashMap<>();
        for (int i = 0; i < cap + 1; i++) {
            datasets.put(
                "logs_" + i,
                new Dataset("logs_" + i, new DataSourceReference("s3_parent"), "s3://logs/" + i + "/", null, Map.of())
            );
        }
        ProjectMetadata project = projectWith(Map.of("s3_parent", parent), datasets);

        VerificationException ex = expectThrows(
            VerificationException.class,
            () -> DatasetRewriter.rewriteUnsecured(
                relationOf("logs_*"),
                project,
                RESOLVER,
                true,
                Map.of(),
                new QueryPragmas(Settings.builder().put(QueryPragmas.MAX_BRANCH_COUNT_PER_MERGE.getKey(), cap).build()),
                EsqlFlags.DEFAULTS
            )
        );
        assertThat(ex.getMessage(), containsString("resolved to 3 branches"));
        assertThat(ex.getMessage(), containsString("the limit of 2"));
        assertThat(ex.getMessage(), containsString("[max_branch_count_per_merge] query pragma"));
    }

    public void testDateMathPatternReachesSlowPath() {
        // wildcards_match_datasets ON only: the fast-path predicate does not expand <...>, so it returns true conservatively
        // and the resolver runs. That conservative branch exists nowhere else -- with the setting off the pre-check
        // evaluates the date math itself (see the sibling below), so this case must pin the ON mode explicitly rather
        // than inherit it from the shared helper. Pins that no-match date math doesn't throw.
        DataSource parent = dataSource("s3_parent", Map.of());
        Dataset dataset = new Dataset("logs", new DataSourceReference("s3_parent"), "s3://logs/", null, Map.of());
        ProjectMetadata project = projectWith(Map.of("s3_parent", parent), Map.of("logs", dataset));

        UnresolvedRelation relation = relationOf("<metrics-{now/d}>");
        assertSame(relation, rewrite(relation, project));
        assertTrue(
            "the conservative slow-path dispatch is ON-mode behaviour",
            DatasetRewriter.anyPatternCouldMatchDataset(List.of("<metrics-{now/d}>"), Set.of("logs"), true)
        );
    }

    public void testDateMathPatternIsEvaluatedInThePreCheckWhenWildcardsMatchDatasetsOff() {
        // The default mode takes the other branch: exactNames() resolves the date math, finds no registered dataset of
        // that name, and skips the dispatch entirely. Same visible outcome -- relation untouched, no throw -- reached
        // for the opposite reason, which is exactly why the ON case above cannot stand in for it.
        DataSource parent = dataSource("s3_parent", Map.of());
        Dataset dataset = new Dataset("logs", new DataSourceReference("s3_parent"), "s3://logs/", null, Map.of());
        ProjectMetadata project = projectWith(Map.of("s3_parent", parent), Map.of("logs", dataset));

        UnresolvedRelation relation = relationOf("<metrics-{now/d}>");
        assertSame(relation, rewriteWildcardsDisabled(relation, project));
        assertFalse(
            "with the setting off the pre-check resolves the date math and finds no dataset",
            DatasetRewriter.anyPatternCouldMatchDataset(List.of("<metrics-{now/d}>"), Set.of("logs"), false)
        );
    }

    public void testDateMathPatternMatchingARegisteredDatasetIsReachedWhenWildcardsMatchDatasetsOff() {
        // Positive control for the sibling above. That test's assertFalse cannot tell "resolved the date math and
        // found no dataset of that name" from "never resolved it at all": if isWildcardOrExclusion treated <...> as a
        // wildcard, exactNames would skip it and the assertion would still pass. Registering a dataset under the name
        // the same static produces makes the two distinguishable -- this returns true only if the pre-check really
        // evaluates the expression. (Both resolutions read the clock microseconds apart, so they agree except across
        // a UTC midnight.)
        String resolved = IndexNameExpressionResolver.resolveDateMathExpression("<logs-{now/d}>");
        DataSource parent = dataSource("s3_parent", Map.of());
        Dataset dataset = new Dataset(resolved, new DataSourceReference("s3_parent"), "s3://logs/", null, Map.of());
        ProjectMetadata project = projectWith(Map.of("s3_parent", parent), Map.of(resolved, dataset));

        assertTrue(
            "the pre-check must evaluate the date math rather than skip it as a wildcard",
            DatasetRewriter.anyPatternCouldMatchDataset(List.of("<logs-{now/d}>"), Set.of(resolved), false)
        );
        assertThat(
            "and the relation must then be rewritten to reach that dataset",
            rewriteWildcardsDisabled(relationOf("<logs-{now/d}>"), project),
            instanceOf(UnresolvedExternalRelation.class)
        );
    }

    public void testLiteralPatternMatchingDatasetWithDateSuffixRewrites() {
        // A literal pattern that exactly matches a registered dataset whose name happens to contain
        // a date suffix should be rewritten to UnresolvedExternalRelation. This is the literal-match
        // case (no `<...>` expansion); the no-match date-math case is covered by
        // testDateMathPatternReachesSlowPath above, and the match case by the positive control directly above this.
        DataSource parent = dataSource("s3_parent", Map.of());
        Dataset dataset = new Dataset("logs-2026-05-05", new DataSourceReference("s3_parent"), "s3://logs/", null, Map.of());
        ProjectMetadata project = projectWith(Map.of("s3_parent", parent), Map.of("logs-2026-05-05", dataset));

        UnresolvedRelation relation = relationOf("logs-2026-05-05");
        LogicalPlan rewritten = rewrite(relation, project);
        assertThat(rewritten, instanceOf(UnresolvedExternalRelation.class));
    }

    public void testNonMatchingExclusionLeavesDatasetsAlone() {
        // `-logs_doesnotexist` is an exclusion that matches nothing; the positive `logs_*` should
        // still expand to the registered datasets unchanged.
        DataSource parent = dataSource("s3_parent", Map.of());
        Dataset a = new Dataset("logs_a", new DataSourceReference("s3_parent"), "s3://a/", null, Map.of());
        Dataset b = new Dataset("logs_b", new DataSourceReference("s3_parent"), "s3://b/", null, Map.of());
        ProjectMetadata project = projectWith(Map.of("s3_parent", parent), Map.of("logs_a", a, "logs_b", b));

        LogicalPlan rewritten = rewrite(relationOf("logs_*,-logs_doesnotexist"), project);
        assertThat(rewritten, instanceOf(UnionAll.class));
        UnionAll union = (UnionAll) rewritten;
        assertThat(union.children(), hasSize(2));
    }

    public void testMultiExclusion() {
        // `logs_*,-logs_a,-logs_b` excludes two registered datasets; only the rest should remain.
        DataSource parent = dataSource("s3_parent", Map.of());
        Dataset a = new Dataset("logs_a", new DataSourceReference("s3_parent"), "s3://a/", null, Map.of());
        Dataset b = new Dataset("logs_b", new DataSourceReference("s3_parent"), "s3://b/", null, Map.of());
        Dataset c = new Dataset("logs_c", new DataSourceReference("s3_parent"), "s3://c/", null, Map.of());
        ProjectMetadata project = projectWith(Map.of("s3_parent", parent), Map.of("logs_a", a, "logs_b", b, "logs_c", c));

        LogicalPlan rewritten = rewrite(relationOf("logs_*,-logs_a,-logs_b"), project);
        assertThat(rewritten, instanceOf(UnresolvedExternalRelation.class));
        UnresolvedExternalRelation out = (UnresolvedExternalRelation) rewritten;
        assertThat(tablePathString(out), equalTo("s3://c/"));
    }

    public void testRemoteClusterPatternBailsOutOfDatasetRewriting() {
        // Datasets are local-only for the MVP. A cluster-prefixed pattern means CCS — let the
        // original FROM (with all its parts) flow through to regular CCS resolution.
        DataSource parent = dataSource("s3_parent", Map.of());
        Dataset dataset = new Dataset("logs", new DataSourceReference("s3_parent"), "s3://logs/", null, Map.of());
        ProjectMetadata project = projectWith(Map.of("s3_parent", parent), Map.of("logs", dataset));

        UnresolvedRelation relation = relationOf("cluster-1:some_index");
        assertSame(relation, rewrite(relation, project));
    }

    public void testRemoteClusterPatternMatchingLocalDatasetNameBailsOut() {
        // A coincidental local-dataset name match on the local part of a remote-prefixed pattern
        // must not turn the query into a dataset query. The cluster prefix wins; downstream CCS
        // resolution handles `cluster-1:logs` as a remote name (and may fail naturally if absent).
        DataSource parent = dataSource("s3_parent", Map.of());
        Dataset dataset = new Dataset("logs", new DataSourceReference("s3_parent"), "s3://logs/", null, Map.of());
        ProjectMetadata project = projectWith(Map.of("s3_parent", parent), Map.of("logs", dataset));

        UnresolvedRelation relation = relationOf("cluster-1:logs");
        assertSame(relation, rewrite(relation, project));
    }

    public void testRemoteClusterPatternMixedWithLocalDatasetBailsOut() {
        // Mixing a cluster-prefixed pattern with a local dataset reference also bails — without the
        // bail, the slow path would silently drop the cluster-prefixed part and produce a
        // dataset-only rewrite. Bail out so downstream CCS resolution sees the full original FROM.
        DataSource parent = dataSource("s3_parent", Map.of());
        Dataset dataset = new Dataset("logs", new DataSourceReference("s3_parent"), "s3://logs/", null, Map.of());
        ProjectMetadata project = projectWith(Map.of("s3_parent", parent), Map.of("logs", dataset));

        UnresolvedRelation relation = relationOf("cluster-1:remote_idx,logs");
        assertSame(relation, rewrite(relation, project));
    }

    public void testCommaSeparatedDatasetsAndWildcardCombine() {
        // `FROM logs_a, metrics_*` mixes a literal dataset name with a wildcard that expands to
        // additional datasets — all dataset-side, so a UnionAll of all three children.
        DataSource parent = dataSource("s3_parent", Map.of());
        Dataset a = new Dataset("logs_a", new DataSourceReference("s3_parent"), "s3://a/", null, Map.of());
        Dataset m1 = new Dataset("metrics_1", new DataSourceReference("s3_parent"), "s3://m1/", null, Map.of());
        Dataset m2 = new Dataset("metrics_2", new DataSourceReference("s3_parent"), "s3://m2/", null, Map.of());
        ProjectMetadata project = projectWith(Map.of("s3_parent", parent), Map.of("logs_a", a, "metrics_1", m1, "metrics_2", m2));

        LogicalPlan rewritten = rewrite(relationOf("logs_a,metrics_*"), project);
        assertThat(rewritten, instanceOf(UnionAll.class));
        UnionAll union = (UnionAll) rewritten;
        assertThat(union.children(), hasSize(3));
        for (LogicalPlan child : union.children()) {
            assertThat(child, instanceOf(UnresolvedExternalRelation.class));
        }
    }

    public void testWildcardSkipsUnauthorizedDataset() {
        // A wildcard expands only to datasets in the authorized set — an unauthorized dataset is
        // invisible, like an unauthorized index under a wildcard.
        DataSource parent = dataSource("s3_parent", Map.of());
        Dataset a = new Dataset("logs_a", new DataSourceReference("s3_parent"), "s3://a/", null, Map.of());
        Dataset b = new Dataset("logs_b", new DataSourceReference("s3_parent"), "s3://b/", null, Map.of());
        ProjectMetadata project = projectWith(Map.of("s3_parent", parent), Map.of("logs_a", a, "logs_b", b));

        LogicalPlan rewritten = rewriteWithAuthorized(relationOf("logs_*"), project, Set.of("logs_a"));
        assertThat(rewritten, instanceOf(UnresolvedExternalRelation.class));
        assertThat(tablePathString((UnresolvedExternalRelation) rewritten), equalTo("s3://a/"));
    }

    public void testWildcardAllUnauthorizedLeavesPlanUnchanged() {
        // Nothing authorized under the wildcard: the relation flows through untouched, so the
        // analyzer fails it the same way it fails a pattern that matches nothing.
        DataSource parent = dataSource("s3_parent", Map.of());
        Dataset a = new Dataset("logs_a", new DataSourceReference("s3_parent"), "s3://a/", null, Map.of());
        ProjectMetadata project = projectWith(Map.of("s3_parent", parent), Map.of("logs_a", a));

        UnresolvedRelation relation = relationOf("logs_*");
        assertSame(relation, rewriteWithAuthorized(relation, project, Set.of()));
    }

    public void testExplicitUnauthorizedDatasetIsUnknownIndex() {
        // An explicitly named unauthorized dataset must produce the same error a missing index produces — Unknown index
        // (400) — so an unauthorized dataset is indistinguishable from a nonexistent name (no existence oracle).
        DataSource parent = dataSource("s3_parent", Map.of());
        Dataset dataset = new Dataset("logs", new DataSourceReference("s3_parent"), "s3://logs/", null, Map.of());
        ProjectMetadata project = projectWith(Map.of("s3_parent", parent), Map.of("logs", dataset));

        VerificationException ex = expectThrows(
            VerificationException.class,
            () -> rewriteWithAuthorized(relationOf("logs"), project, Set.of())
        );
        assertThat(ex.getMessage(), containsString("Unknown index [logs]"));
    }

    public void testExplicitUnauthorizedAmongAuthorizedThrows() {
        // Multi-target FROM with one authorized and one unauthorized dataset errors instead of silently returning
        // partial data for the authorized one — same Unknown index (400) error as above.
        DataSource parent = dataSource("s3_parent", Map.of());
        Dataset a = new Dataset("ds1", new DataSourceReference("s3_parent"), "s3://a/", null, Map.of());
        Dataset b = new Dataset("ds2", new DataSourceReference("s3_parent"), "s3://b/", null, Map.of());
        ProjectMetadata project = projectWith(Map.of("s3_parent", parent), Map.of("ds1", a, "ds2", b));

        VerificationException ex = expectThrows(
            VerificationException.class,
            () -> rewriteWithAuthorized(relationOf("ds1,ds2"), project, Set.of("ds1"))
        );
        assertThat(ex.getMessage(), containsString("Unknown index [ds2]"));
    }

    public void testHeterogeneousFromUnauthorizedDatasetDoesNotBleed() {
        // A readable index co-located in the FROM does not let an unauthorized dataset through: the explicit unauthorized
        // dataset still fails as Unknown index, exactly as it would alone (no existence oracle). Mirrors
        // testExplicitUnauthorizedAmongAuthorizedThrows with a plain index in place of the authorized dataset. The
        // per-target classification this relies on is asserted by testResolveClassifiesIndexAndUnauthorizedDatasetPerTarget
        // (below).
        DataSource parent = dataSource("s3_parent", Map.of());
        Dataset secret = new Dataset("secret_ds", new DataSourceReference("s3_parent"), "s3://secret/", null, Map.of());
        ProjectMetadata project = projectWithIndices(Map.of("s3_parent", parent), Map.of("secret_ds", secret), Set.of("some_idx"));

        VerificationException ex = expectThrows(
            VerificationException.class,
            () -> rewriteWithAuthorized(relationOf("some_idx,secret_ds"), project, Set.of("some_idx"))
        );
        assertThat(ex.getMessage(), containsString("Unknown index [secret_ds]"));
    }

    // ---- resolve(): the engine-side, per-relation expansion that the action body runs ----

    public void testResolveEmptyWithoutDatasets() {
        // No datasets registered: an explicit name resolves to no authorized datasets and no non-dataset targets.
        DatasetRewriter.DatasetResolution r = resolve("logs", projectWith(Map.of(), Map.of()), Set.of());
        assertThat(r.resolvedExternalDatasets(), equalTo(Set.of()));
        assertTrue(r.nonDatasetNames().isEmpty());
    }

    public void testResolveExpandsToAuthorizedDatasetNames() {
        DataSource parent = dataSource("s3_parent", Map.of());
        Dataset a = new Dataset("logs_a", new DataSourceReference("s3_parent"), "s3://a/", null, Map.of());
        Dataset b = new Dataset("logs_b", new DataSourceReference("s3_parent"), "s3://b/", null, Map.of());
        ProjectMetadata project = projectWith(Map.of("s3_parent", parent), Map.of("logs_a", a, "logs_b", b));

        // Explicit single dataset.
        assertThat(resolve("logs_a", project, Set.of("logs_a")).resolvedExternalDatasets(), equalTo(Set.of("logs_a")));
        // Wildcard, all authorized.
        assertThat(
            resolve("logs_*", project, Set.of("logs_a", "logs_b")).resolvedExternalDatasets(),
            containsInAnyOrder("logs_a", "logs_b")
        );
        // Wildcard with exclusion, applied within the relation.
        assertThat(resolve("logs_*,-logs_b", project, Set.of("logs_a", "logs_b")).resolvedExternalDatasets(), equalTo(Set.of("logs_a")));
        // No pattern can match a dataset name → empty.
        assertThat(resolve("metrics", project, Set.of("logs_a", "logs_b")).resolvedExternalDatasets(), equalTo(Set.of()));
    }

    public void testResolveExclusionStaysPerRelation() {
        // The exclusion in one relation must not shadow another relation's expansion — each relation is resolved on its
        // own raw patterns. Here the second relation excludes logs_a; resolving the first still yields it.
        DataSource parent = dataSource("s3_parent", Map.of());
        Dataset a = new Dataset("logs_a", new DataSourceReference("s3_parent"), "s3://a/", null, Map.of());
        Dataset b = new Dataset("logs_b", new DataSourceReference("s3_parent"), "s3://b/", null, Map.of());
        ProjectMetadata project = projectWith(Map.of("s3_parent", parent), Map.of("logs_a", a, "logs_b", b));

        assertThat(
            resolve("logs_*", project, Set.of("logs_a", "logs_b")).resolvedExternalDatasets(),
            containsInAnyOrder("logs_a", "logs_b")
        );
        assertThat(resolve("logs_*,-logs_a", project, Set.of("logs_a", "logs_b")).resolvedExternalDatasets(), equalTo(Set.of("logs_b")));
    }

    public void testResolveFlagsNonDatasetTargets() {
        // A wildcard spanning a dataset and a real index reports the non-dataset names, driving heterogeneous-FROM UnionAll.
        DataSource parent = dataSource("s3_parent", Map.of());
        Dataset ds = new Dataset("logs_dataset", new DataSourceReference("s3_parent"), "s3://logs/", null, Map.of());
        ProjectMetadata project = projectWithIndices(Map.of("s3_parent", parent), Map.of("logs_dataset", ds), Set.of("logs_index"));

        DatasetRewriter.DatasetResolution r = resolve("logs_*", project, Set.of("logs_dataset"));
        assertThat(r.resolvedExternalDatasets(), equalTo(Set.of("logs_dataset")));
        assertFalse(r.nonDatasetNames().isEmpty());
    }

    public void testResolveClassifiesIndexAndUnauthorizedDatasetPerTarget() {
        // Mixed FROM: the index and the unauthorized dataset are classified independently in one pass — the index is a
        // readable non-dataset target (drives the heterogeneous-FROM UnionAll index branch), the dataset is flagged
        // unauthorized. The enforcement of that flag is asserted by testHeterogeneousFromUnauthorizedDatasetDoesNotBleed
        // (above).
        DataSource parent = dataSource("s3_parent", Map.of());
        Dataset secret = new Dataset("secret_ds", new DataSourceReference("s3_parent"), "s3://secret/", null, Map.of());
        ProjectMetadata project = projectWithIndices(Map.of("s3_parent", parent), Map.of("secret_ds", secret), Set.of("some_idx"));

        DatasetRewriter.DatasetResolution r = resolve("some_idx,secret_ds", project, Set.of("some_idx"));
        assertThat(r.nonDatasetNames(), containsInAnyOrder("some_idx"));
        assertThat(r.explicitUnauthorized(), containsInAnyOrder("secret_ds"));
    }

    // --

    /**
     * Rewrite with every registered dataset authorized — the unsecured-cluster behavior. Wildcard-dataset matching is
     * forced on so the wildcard cases reach their datasets regardless of the production default, which is off.
     */
    public void testEveryGeneratorPatternShapeReachesADatasetOnlyByItsExactName() {
        // Replaces coverage the generative suite used to give at the shipping default. EsqlQueryGenerator.indexPattern
        // builds a target as either the exact name or name.substring(0, randomIntBetween(0, len)) + "*", so about half
        // its targets were wildcards over a dataset name. GenerativeIT test {feature:PARQUET_DATASET} is muted on main
        // (issue #156789, a pre-existing flake), which removed that fuzzing for the default mode. Walking every prefix
        // length covers the same shapes exhaustively rather than by chance, including the degenerate "*".
        DataSource parent = dataSource("s3_parent", Map.of());
        Dataset ds = new Dataset("logs_dataset", new DataSourceReference("s3_parent"), "s3://logs/", null, Map.of());
        ProjectMetadata project = projectWith(Map.of("s3_parent", parent), Map.of("logs_dataset", ds));
        Set<String> authorized = Set.of("logs_dataset");

        String name = "logs_dataset";
        for (int prefix = 0; prefix <= name.length(); prefix++) {
            String pattern = name.substring(0, prefix) + "*";
            assertThat(
                "wildcard [" + pattern + "] must not reach the dataset when wildcards_match_datasets is off",
                resolve(pattern, project, authorized, false).resolvedExternalDatasets(),
                equalTo(Set.of())
            );
            // Positive control: the same pattern does reach it with the setting on, so the assertion above is about the
            // setting rather than about the pattern never having matched.
            assertThat(
                "wildcard [" + pattern + "] must reach the dataset when wildcards_match_datasets is on",
                resolve(pattern, project, authorized, true).resolvedExternalDatasets(),
                equalTo(Set.of("logs_dataset"))
            );
        }

        // The other arm the generator produced: the exact name, which is how a dataset is reached at the default.
        assertThat(resolve(name, project, authorized, false).resolvedExternalDatasets(), equalTo(Set.of("logs_dataset")));
    }

    private static LogicalPlan rewrite(LogicalPlan parsed, ProjectMetadata project) {
        return rewriteDatasetsUnsecured(parsed, project, RESOLVER, true);
    }

    /** As {@link #rewrite}, but with wildcard-dataset matching off (the default: datasets by exact name). */
    private static LogicalPlan rewriteWildcardsDisabled(LogicalPlan parsed, ProjectMetadata project) {
        return rewriteDatasetsUnsecured(parsed, project, RESOLVER, false);
    }

    /**
     * Rewrite one relation with only {@code authorized} datasets readable — the secured-cluster behavior. Models the
     * security filter narrowing the request indices to the authorized subset by passing {@code authorized} as the
     * relation's (filter-narrowed) indices, while the raw FROM pattern stays the un-narrowed mixed-FROM signal.
     */
    private static LogicalPlan rewriteWithAuthorized(UnresolvedRelation relation, ProjectMetadata project, Set<String> authorized) {
        DatasetRewriter.DatasetResolution resolution = resolve(relation.indexPattern().indexPattern(), project, authorized);
        return DatasetRewriter.rewrite(relation, project, Map.of(relation, resolution), false, QueryPragmas.EMPTY, EsqlFlags.DEFAULTS);
    }

    /** As {@link #rewriteWithAuthorized}, but with cross-project search (CPS) enabled. */
    private static LogicalPlan rewriteWithAuthorizedCps(UnresolvedRelation relation, ProjectMetadata project, Set<String> authorized) {
        DatasetRewriter.DatasetResolution resolution = resolve(relation.indexPattern().indexPattern(), project, authorized);
        return DatasetRewriter.rewrite(relation, project, Map.of(relation, resolution), true, QueryPragmas.EMPTY, EsqlFlags.DEFAULTS);
    }

    /** Engine-side resolve of {@code rawPattern} with {@code authorized} as the (filter-narrowed) request indices. */
    private static DatasetRewriter.DatasetResolution resolve(String rawPattern, ProjectMetadata project, Set<String> authorized) {
        return resolve(rawPattern, project, authorized, true);
    }

    private static DatasetRewriter.DatasetResolution resolve(
        String rawPattern,
        ProjectMetadata project,
        Set<String> authorized,
        boolean wildcardsMatchDatasets
    ) {
        String[] raw = Strings.splitStringByCommaToArray(rawPattern);
        return DatasetRewriter.resolve(authorized.toArray(String[]::new), raw, project, RESOLVER, wildcardsMatchDatasets);
    }

    private static UnresolvedRelation relationOf(String pattern) {
        return relationOfWithMode(pattern, IndexMode.STANDARD);
    }

    private static UnresolvedRelation relationOfWithMode(String pattern, IndexMode indexMode) {
        return new UnresolvedRelation(Source.EMPTY, new IndexPattern(Source.EMPTY, pattern), false, List.of(), indexMode, null);
    }

    private static DataSource dataSource(String name, Map<String, DataSourceSetting> settings) {
        return new DataSource(name, "test", null, settings);
    }

    private static ProjectMetadata projectWith(Map<String, DataSource> dataSources, Map<String, Dataset> datasets) {
        return projectWithIndices(dataSources, datasets, Set.of());
    }

    private static ProjectMetadata projectWithIndices(
        Map<String, DataSource> dataSources,
        Map<String, Dataset> datasets,
        Set<String> indexNames
    ) {
        ProjectMetadata.Builder builder = ProjectMetadata.builder(ProjectId.DEFAULT)
            .putCustom(DataSourceMetadata.TYPE, new DataSourceMetadata(dataSources))
            .datasets(datasets);
        for (String name : indexNames) {
            builder.put(
                IndexMetadata.builder(name)
                    .settings(
                        Settings.builder()
                            .put(IndexMetadata.SETTING_VERSION_CREATED, IndexVersion.current())
                            .put(IndexMetadata.SETTING_NUMBER_OF_SHARDS, 1)
                            .put(IndexMetadata.SETTING_NUMBER_OF_REPLICAS, 0)
                            .build()
                    )
                    .build(),
                false
            );
        }
        return builder.build();
    }

    /** Project holding a dataset (logs_ds), an aliased index (my_alias), and a data stream (my_ds). */
    private static ProjectMetadata projectWithDatasetAliasAndDataStream() {
        DataSource parent = dataSource("s3_parent", Map.of());
        Dataset dataset = new Dataset("logs_ds", new DataSourceReference("s3_parent"), "s3://logs/", null, Map.of());
        Settings.Builder indexSettings = Settings.builder()
            .put(IndexMetadata.SETTING_VERSION_CREATED, IndexVersion.current())
            .put(IndexMetadata.SETTING_NUMBER_OF_SHARDS, 1)
            .put(IndexMetadata.SETTING_NUMBER_OF_REPLICAS, 0);
        IndexMetadata aliasedIndex = IndexMetadata.builder("aliased_index")
            .settings(indexSettings)
            .putAlias(AliasMetadata.builder("my_alias").build())
            .build();
        IndexMetadata backing = DataStreamTestHelper.createFirstBackingIndex("my_ds").build();
        DataStream dataStream = DataStreamTestHelper.newInstance("my_ds", List.of(backing.getIndex()));
        return ProjectMetadata.builder(ProjectId.DEFAULT)
            .putCustom(DataSourceMetadata.TYPE, new DataSourceMetadata(Map.of("s3_parent", parent)))
            .datasets(Map.of("logs_ds", dataset))
            .put(aliasedIndex, false)
            .put(backing, false)
            .put(dataStream)
            .build();
    }

    private static String tablePathString(UnresolvedExternalRelation relation) {
        Object value = ((Literal) relation.tablePath()).value();
        return value instanceof BytesRef br ? BytesRefs.toString(br) : value.toString();
    }

    private static String paramValue(UnresolvedExternalRelation relation, String key) {
        Object value = relation.config().get(key);
        return value instanceof BytesRef br ? BytesRefs.toString(br) : String.valueOf(value);
    }

    @SuppressWarnings("unchecked")
    private static Object datasourceParamValue(UnresolvedExternalRelation relation, String key) {
        Object sub = relation.config().get(ExternalSourceResolver.DATASOURCE_CONFIG_KEY);
        if (sub instanceof Map<?, ?> subMap) {
            return ((Map<String, Object>) subMap).get(key);
        }
        return null;
    }

}

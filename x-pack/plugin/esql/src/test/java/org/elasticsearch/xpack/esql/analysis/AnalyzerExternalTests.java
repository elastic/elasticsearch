/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.analysis;

import org.elasticsearch.TransportVersion;
import org.elasticsearch.cluster.metadata.DataSourceReference;
import org.elasticsearch.cluster.metadata.Dataset;
import org.elasticsearch.cluster.metadata.ProjectId;
import org.elasticsearch.cluster.metadata.ProjectMetadata;
import org.elasticsearch.common.util.CollectionUtils;
import org.elasticsearch.indices.TestIndexNameExpressionResolver;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.test.TransportVersionUtils;
import org.elasticsearch.xpack.esql.TestAnalyzer;
import org.elasticsearch.xpack.esql.VerificationException;
import org.elasticsearch.xpack.esql.action.EsqlCapabilities;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.DatasetNestedAttribute;
import org.elasticsearch.xpack.esql.core.expression.Expressions;
import org.elasticsearch.xpack.esql.core.expression.ExternalMetadataAttribute;
import org.elasticsearch.xpack.esql.core.expression.FoldContext;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.expression.MetadataAttribute;
import org.elasticsearch.xpack.esql.core.expression.NameId;
import org.elasticsearch.xpack.esql.core.expression.NamedExpression;
import org.elasticsearch.xpack.esql.core.expression.Nullability;
import org.elasticsearch.xpack.esql.core.expression.ReferenceAttribute;
import org.elasticsearch.xpack.esql.core.expression.UnresolvedMetadataAttributeExpression;
import org.elasticsearch.xpack.esql.core.expression.UnsupportedAttribute;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.type.EsField;
import org.elasticsearch.xpack.esql.core.type.UnsupportedEsField;
import org.elasticsearch.xpack.esql.datasources.ExternalMetadataColumns;
import org.elasticsearch.xpack.esql.datasources.ExternalSourceMetadata;
import org.elasticsearch.xpack.esql.datasources.ExternalSourceResolution;
import org.elasticsearch.xpack.esql.datasources.ExternalSourceResolver;
import org.elasticsearch.xpack.esql.datasources.ExternalSourceSpec;
import org.elasticsearch.xpack.esql.datasources.FileMetadataColumns;
import org.elasticsearch.xpack.esql.datasources.StorageEntry;
import org.elasticsearch.xpack.esql.datasources.glob.GlobExpander;
import org.elasticsearch.xpack.esql.datasources.metadata.DataSource;
import org.elasticsearch.xpack.esql.datasources.metadata.DataSourceMetadata;
import org.elasticsearch.xpack.esql.datasources.spi.ColumnExtractor;
import org.elasticsearch.xpack.esql.datasources.spi.DatasetField;
import org.elasticsearch.xpack.esql.datasources.spi.FileList;
import org.elasticsearch.xpack.esql.datasources.spi.StoragePath;
import org.elasticsearch.xpack.esql.expression.function.fulltext.Match;
import org.elasticsearch.xpack.esql.expression.function.fulltext.MatchPhrase;
import org.elasticsearch.xpack.esql.index.EsIndex;
import org.elasticsearch.xpack.esql.index.EsIndexGenerator;
import org.elasticsearch.xpack.esql.index.FieldSemantics;
import org.elasticsearch.xpack.esql.index.IndexResolution;
import org.elasticsearch.xpack.esql.optimizer.LogicalPlanOptimizer;
import org.elasticsearch.xpack.esql.plan.logical.Enrich;
import org.elasticsearch.xpack.esql.plan.logical.ExternalRelation;
import org.elasticsearch.xpack.esql.plan.logical.Filter;
import org.elasticsearch.xpack.esql.plan.logical.Into;
import org.elasticsearch.xpack.esql.plan.logical.Limit;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.Project;
import org.elasticsearch.xpack.esql.plan.logical.UnionAll;
import org.elasticsearch.xpack.esql.plan.logical.UnresolvedExternalRelation;
import org.elasticsearch.xpack.esql.plan.logical.UnresolvedRelation;
import org.hamcrest.Matcher;

import java.time.Instant;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.elasticsearch.xpack.esql.EsqlTestUtils.TEST_PARSER;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.analyzer;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.as;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.datasetColumn;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.referenceAttribute;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.rewriteDatasetsUnsecured;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.unboundLogicalOptimizerContext;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.withDefaultLimitWarning;
import static org.elasticsearch.xpack.esql.core.type.DataType.DATETIME;
import static org.elasticsearch.xpack.esql.core.type.DataType.DENSE_VECTOR;
import static org.elasticsearch.xpack.esql.core.type.DataType.INTEGER;
import static org.elasticsearch.xpack.esql.core.type.DataType.KEYWORD;
import static org.elasticsearch.xpack.esql.core.type.DataType.LONG;
import static org.elasticsearch.xpack.esql.core.type.DataType.UNSUPPORTED;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasItem;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.nullValue;

/**
 * Unit tests for analysis of external datasets reached via {@code FROM <dataset>}. All such analyzer tests belong
 * here; {@code AnalyzerTests} must contain no external-dataset tests.
 * <p>
 * The {@code Analyzer} itself never parses {@code FROM <dataset>} — that rewrite happens earlier, in
 * {@code DatasetRewriter}, which turns the {@code UnresolvedRelation} for a registered dataset into the same
 * {@code UnresolvedExternalRelation} the (internal-only, snapshot-gated) {@code EXTERNAL} command produces. These
 * tests drive that same production pipeline: parse the query, run {@code EsqlTestUtils.rewriteDatasetsUnsecured} against a
 * single-dataset {@code ProjectMetadata}, then analyze — {@code EXTERNAL} itself is no longer part of the surface
 * these tests exercise; it remains only as the internal rewrite target.
 */
// @TestLogging(value = "org.elasticsearch.xpack.esql.analysis:TRACE", reason = "debug")
public class AnalyzerExternalTests extends ESTestCase {

    public static final String S3_PATH = "s3://bucket/data.parquet";

    /** Dataset name registered by {@link #analyzeDataset}/{@link #datasetError} for every {@code FROM <dataset>} query below. */
    public static final String DATASET_NAME = "my_dataset";

    @Override
    protected List<String> filteredWarnings() {
        return withDefaultLimitWarning(super.filteredWarnings());
    }

    public void testResolveExternalRelationPassesGenericFileList() {
        assumeTrue("requires dataset-in-FROM support", EsqlCapabilities.Cap.DATASET_IN_FROM_COMMAND.isEnabled());
        var entries = List.of(
            new StorageEntry(StoragePath.of("s3://bucket/data/f1.parquet"), 100, Instant.EPOCH),
            new StorageEntry(StoragePath.of("s3://bucket/data/f2.parquet"), 200, Instant.EPOCH)
        );
        var fileList = GlobExpander.fileListOf(entries, "s3://bucket/data/*.parquet");

        List<Attribute> schema = List.of(referenceAttribute("id", LONG), referenceAttribute("name", KEYWORD));

        var testAnalyzer = analyzer().externalSourceResolution(
            datasetProject("s3://bucket/data/*.parquet"),
            "s3://bucket/data/*.parquet",
            schema,
            fileList
        );
        var analyzed = analyzeDataset(testAnalyzer, "s3://bucket/data/*.parquet", "FROM " + DATASET_NAME + " | STATS count = COUNT(*)");

        var externalRelations = new ArrayList<ExternalRelation>();
        analyzed.forEachDown(ExternalRelation.class, externalRelations::add);

        assertThat("Should have one ExternalRelation", externalRelations, hasSize(1));
        var externalRelation = externalRelations.get(0);

        assertSame(fileList, externalRelation.fileList());
        assertTrue(externalRelation.fileList().isResolved());
        assertEquals(2, externalRelation.fileList().fileCount());
        assertEquals("s3://bucket/data/*.parquet", externalRelation.fileList().originalPattern());
    }

    public void testIntoAcceptsAnExternalDataset() {
        assumeTrue("requires dataset-in-FROM support", EsqlCapabilities.Cap.DATASET_IN_FROM_COMMAND.isEnabled());
        assumeTrue("INTO command required", EsqlCapabilities.Cap.INTO_COMMAND.isEnabled());
        String pipe = randomFrom("", " | WHERE emp_no > 10", " | KEEP emp_no, first_name", " | STATS c = COUNT(*) BY emp_no");
        var plan = analyzeDataset(external(), S3_PATH, "FROM " + DATASET_NAME + pipe + " | INTO dst");
        Into into = as(plan, Into.class);
        assertTrue(into.child().anyMatch(ExternalRelation.class::isInstance));
    }

    public void testResolveExternalRelationUnresolvedGenericFileList() {
        assumeTrue("requires dataset-in-FROM support", EsqlCapabilities.Cap.DATASET_IN_FROM_COMMAND.isEnabled());
        var analyzed = analyzeDataset(external(), S3_PATH, "FROM " + DATASET_NAME + " | STATS count = COUNT(*)");

        var externalRelations = new ArrayList<ExternalRelation>();
        analyzed.forEachDown(ExternalRelation.class, externalRelations::add);

        assertThat("Should have one ExternalRelation", externalRelations, hasSize(1));
        var externalRelation = externalRelations.get(0);

        assertFalse(externalRelation.fileList().isResolved());
        assertSame(FileList.UNRESOLVED, externalRelation.fileList());
    }

    /**
     * METRICS_INFO requires TS source command; an external dataset is rejected.
     */
    public void testWithMetricsInfoRejected() {
        assumeTrue("requires dataset-in-FROM support", EsqlCapabilities.Cap.DATASET_IN_FROM_COMMAND.isEnabled());

        datasetError(
            external(),
            S3_PATH,
            "FROM " + DATASET_NAME + " | METRICS_INFO",
            containsString("METRICS_INFO can only be used with TS source command")
        );
    }

    /**
     * TS_INFO requires TS source command; an external dataset is rejected.
     */
    public void testWithTsInfoRejected() {
        assumeTrue("requires dataset-in-FROM support", EsqlCapabilities.Cap.DATASET_IN_FROM_COMMAND.isEnabled());

        datasetError(
            external(),
            S3_PATH,
            "FROM " + DATASET_NAME + " | TS_INFO",
            containsString("TS_INFO can only be used with TS source command")
        );
    }

    /**
     * A remote ENRICH after a dataset is rejected wherever its policy lives, so this error replaces a policy resolution
     * failure. The policy can fail to resolve even when it exists on the local cluster: a dataset does not register the
     * local cluster, so when only an IN subquery over a remote index registers a cluster, the policy is not looked up locally.
     */
    public void testRemoteEnrichWithUnresolvedPolicyAfterDatasetIsRejected() {
        assumeTrue("requires dataset-in-FROM support", EsqlCapabilities.Cap.DATASET_IN_FROM_COMMAND.isEnabled());

        datasetError(
            external().addIndex("remote:employees", "mapping-default.json")
                .addEnrichError("languages", Enrich.Mode.REMOTE, "cannot find enrich policy [languages]"),
            S3_PATH,
            """
                FROM my_dataset
                | ENRICH _remote:languages ON first_name
                | WHERE first_name IN (FROM remote:employees | KEEP first_name)""",
            containsString(
                "ENRICH with remote policy can't be executed after [FROM my_dataset]@1:1"
                    + "; federated data sources execute entirely on the coordinating node and are incompatible with remote ENRICH"
            )
        );
    }

    /**
     * MATCH function can operate on external (non-index) fields via runtime lexical search.
     */
    public void testWithMatchFunctionAccepted() {
        assumeTrue("requires dataset-in-FROM support", EsqlCapabilities.Cap.DATASET_IN_FROM_COMMAND.isEnabled());

        var plan = analyzeDataset(external(), S3_PATH, "FROM " + DATASET_NAME + " | WHERE MATCH(first_name, \"foo\")");
        Limit limit = as(plan, Limit.class);
        Filter filter = as(limit.child(), Filter.class);
        assertThat(filter.condition(), instanceOf(Match.class));
        assertThat(filter.child(), instanceOf(ExternalRelation.class));
    }

    /**
     * MATCH_PHRASE can operate on external (non-index) keyword fields via runtime search.
     */
    public void testWithMatchPhraseFunction() {
        assumeTrue("requires dataset-in-FROM support", EsqlCapabilities.Cap.DATASET_IN_FROM_COMMAND.isEnabled());

        var plan = analyzeDataset(external(), S3_PATH, "FROM " + DATASET_NAME + " | WHERE MATCH_PHRASE(first_name, \"foo\")");
        Limit limit = as(plan, Limit.class);
        Filter filter = as(limit.child(), Filter.class);
        assertThat(filter.condition(), instanceOf(MatchPhrase.class));
        assertThat(filter.child(), instanceOf(ExternalRelation.class));
    }

    public void testScoreAggregationWithFullTextFilterRejected() {
        assumeTrue("requires dataset-in-FROM support", EsqlCapabilities.Cap.DATASET_IN_FROM_COMMAND.isEnabled());

        String from = "FROM " + DATASET_NAME + " METADATA _score ";
        String message = "cannot use _score aggregations with a WHERE filter in a STATS command";
        datasetError(external(), S3_PATH, from + "| STATS c = MAX(_score) WHERE MATCH(first_name, \"foo\")", containsString(message));
        datasetError(
            external(),
            S3_PATH,
            from + "| STATS c = WEIGHTED_AVG(emp_no, _score) WHERE MATCH(first_name, \"foo\")",
            containsString(message)
        );
        // Filtering before the STATS is fine: the aggregation sees the score the match contributed.
        analyzeDataset(external(), S3_PATH, from + "| WHERE MATCH(first_name, \"foo\") | STATS c = MAX(_score)");
    }

    /**
     * KQL function requires a Lucene index; an external (federated) dataset is rejected with a message naming the
     * dataset and the limitation, and suggesting the MATCH(field, ...) alternative, rather than a generic positional
     * error.
     */
    public void testWithKqlFunctionRejected() {
        assumeTrue("requires dataset-in-FROM support", EsqlCapabilities.Cap.DATASET_IN_FROM_COMMAND.isEnabled());

        datasetError(
            external(),
            S3_PATH,
            "FROM " + DATASET_NAME + " | WHERE KQL(\"first_name: foo\")",
            containsString(
                "[KQL] function is not supported on federated data sources ["
                    + DATASET_NAME
                    + "]; it requires an index. Use MATCH(field, \"term\") for full-text search on non-indexed data."
            )
        );
    }

    /**
     * QSTR function requires a Lucene index; an external (federated) dataset is rejected with a message naming the
     * dataset and the limitation, and suggesting the MATCH(field, ...) alternative, rather than a generic positional
     * error.
     */
    public void testWithQstrFunctionRejected() {
        assumeTrue("requires dataset-in-FROM support", EsqlCapabilities.Cap.DATASET_IN_FROM_COMMAND.isEnabled());

        datasetError(
            external(),
            S3_PATH,
            "FROM " + DATASET_NAME + " | WHERE QSTR(\"first_name: foo\")",
            containsString(
                "[QSTR] function is not supported on federated data sources ["
                    + DATASET_NAME
                    + "]; it requires an index. Use MATCH(field, \"term\") for full-text search on non-indexed data."
            )
        );
    }

    /**
     * KNN function can operate on dense_vector fields in external dataset via runtime search
     */
    public void testWithKnnFunction() {
        assumeTrue("requires dataset-in-FROM support", EsqlCapabilities.Cap.DATASET_IN_FROM_COMMAND.isEnabled());
        List<Attribute> schema = List.of(referenceAttribute("id", LONG), referenceAttribute("vector", DENSE_VECTOR));
        var testAnalyzer = analyzer().externalSourceUnresolved(datasetProject(S3_PATH), S3_PATH, schema);

        analyzeDataset(testAnalyzer, S3_PATH, "FROM " + DATASET_NAME + " | WHERE KNN(vector, [3, 100, 0])");
    }

    /**
     * MATCH_PHRASE runtime search also accepts a renamed external field.
     */
    public void testWithMatchPhraseFunctionAfterRename() {
        assumeTrue("requires dataset-in-FROM support", EsqlCapabilities.Cap.DATASET_IN_FROM_COMMAND.isEnabled());

        analyzeDataset(external(), S3_PATH, "FROM " + DATASET_NAME + " | RENAME first_name AS fname | WHERE MATCH_PHRASE(fname, \"foo\")");
    }

    /**
     * MATCH_PHRASE runtime search accepts EVAL-derived keyword fields, even ones built from a federated field and
     * renamed afterwards.
     */
    public void testWithMatchPhraseFunctionOnEvalDerivedField() {
        assumeTrue("requires dataset-in-FROM support", EsqlCapabilities.Cap.DATASET_IN_FROM_COMMAND.isEnabled());

        analyzeDataset(
            external(),
            S3_PATH,
            "FROM "
                + DATASET_NAME
                + " | EVAL full_name = CONCAT(first_name, last_name) | RENAME full_name AS content "
                + "| WHERE MATCH_PHRASE(content, \"foo\")"
        );
    }

    /**
     * {@code _file.name} resolves to an {@link ExternalMetadataAttribute} with type KEYWORD when requested via
     * {@code METADATA}. External metadata columns are request-driven, not auto-attached. Verified via the
     * {@link ExternalRelation} leaf output.
     */
    public void testFileMetadataResolvesToExternalMetadataAttribute() {
        assumeTrue("requires dataset-in-FROM support", EsqlCapabilities.Cap.DATASET_IN_FROM_COMMAND.isEnabled());

        var plan = analyzeDataset(
            external(),
            S3_PATH,
            "FROM " + DATASET_NAME + " METADATA _file.name | STATS c = COUNT_DISTINCT(`_file.name`)"
        );

        var externalRelations = new ArrayList<ExternalRelation>();
        plan.forEachDown(ExternalRelation.class, externalRelations::add);
        assertThat(externalRelations, hasSize(1));

        Attribute fileNameAttr = externalRelations.get(0)
            .output()
            .stream()
            .filter(a -> a.name().equals("_file.name"))
            .findFirst()
            .orElseThrow(() -> new AssertionError("_file.name not found in ExternalRelation output"));

        assertThat(fileNameAttr, instanceOf(ExternalMetadataAttribute.class));
        assertEquals(KEYWORD, fileNameAttr.dataType());
    }

    /**
     * Multiple {@code _file.*} columns requested via {@code METADATA} resolve with correct types in the external
     * relation schema.
     */
    public void testFileMetadataMultiColumnProjection() {
        assumeTrue("requires dataset-in-FROM support", EsqlCapabilities.Cap.DATASET_IN_FROM_COMMAND.isEnabled());

        var plan = analyzeDataset(
            external(),
            S3_PATH,
            "FROM "
                + DATASET_NAME
                + " METADATA _file.name, _file.size, _file.modified"
                + " | STATS n = COUNT_DISTINCT(`_file.name`), s = MIN(`_file.size`), m = MAX(`_file.modified`)"
        );

        var externalRelations = new ArrayList<ExternalRelation>();
        plan.forEachDown(ExternalRelation.class, externalRelations::add);
        assertThat(externalRelations, hasSize(1));

        var output = externalRelations.get(0).output();
        Attribute nameAttr = output.stream().filter(a -> a.name().equals("_file.name")).findFirst().orElseThrow();
        Attribute sizeAttr = output.stream().filter(a -> a.name().equals("_file.size")).findFirst().orElseThrow();
        Attribute modifiedAttr = output.stream().filter(a -> a.name().equals("_file.modified")).findFirst().orElseThrow();

        assertThat(nameAttr, instanceOf(ExternalMetadataAttribute.class));
        assertEquals(KEYWORD, nameAttr.dataType());
        assertThat(sizeAttr, instanceOf(ExternalMetadataAttribute.class));
        assertEquals(LONG, sizeAttr.dataType());
        assertThat(modifiedAttr, instanceOf(ExternalMetadataAttribute.class));
        assertEquals(DATETIME, modifiedAttr.dataType());
    }

    /**
     * An unknown {@code _file.} column is rejected by the analyzer, with or without a {@code METADATA} clause.
     */
    public void testFileMetadataUnknownColumnRejected() {
        assumeTrue("requires dataset-in-FROM support", EsqlCapabilities.Cap.DATASET_IN_FROM_COMMAND.isEnabled());

        datasetError(
            external(),
            S3_PATH,
            "FROM " + DATASET_NAME + " | KEEP _file.nonexistent",
            containsString("Unknown column [_file.nonexistent]")
        );
    }

    public void testMatchOnFileMetadata() {
        assumeTrue("requires dataset-in-FROM support", EsqlCapabilities.Cap.DATASET_IN_FROM_COMMAND.isEnabled());

        var plan = analyzeDataset(
            external(),
            S3_PATH,
            "FROM " + DATASET_NAME + " METADATA _file.name | WHERE MATCH(`_file.name`, \"foo\")"
        );
        Limit limit = as(plan, Limit.class);
        Filter filter = as(limit.child(), Filter.class);
        Match match = as(filter.condition(), Match.class);
        assertThat(match.field(), instanceOf(ExternalMetadataAttribute.class));
        assertThat(filter.child(), instanceOf(ExternalRelation.class));

        // a _file.* column not named in METADATA is not in scope, so MATCH reports it like any other unknown column
        datasetError(
            external(),
            S3_PATH,
            "FROM " + DATASET_NAME + " | WHERE MATCH(`_file.name`, \"foo\")",
            containsString("Unknown column [_file.name]")
        );
    }

    public void testMetadataBoundColumnsSurviveKeepStar() {
        assumeTrue("requires dataset-in-FROM support", EsqlCapabilities.Cap.DATASET_IN_FROM_COMMAND.isEnabled());

        var plan = analyzeDataset(external(), S3_PATH, "FROM " + DATASET_NAME + " METADATA _id, _file.path | KEEP *");
        List<String> names = plan.output().stream().map(Attribute::name).toList();
        assertThat(names, hasItem("_id"));
        assertThat(names, hasItem("_file.path"));
        assertThat(names, hasItem("emp_no"));
        Attribute id = plan.output().stream().filter(a -> a.name().equals("_id")).findFirst().orElseThrow();
        Attribute path = plan.output().stream().filter(a -> a.name().equals("_file.path")).findFirst().orElseThrow();
        assertThat(id, instanceOf(ExternalMetadataAttribute.class));
        assertThat(path, instanceOf(ExternalMetadataAttribute.class));
    }

    public void testKeepStarDoesNotInventUnboundMetadata() {
        assumeTrue("requires dataset-in-FROM support", EsqlCapabilities.Cap.DATASET_IN_FROM_COMMAND.isEnabled());

        var plan = analyzeDataset(external(), S3_PATH, "FROM " + DATASET_NAME + " METADATA _file.size | KEEP *");
        List<String> names = plan.output().stream().map(Attribute::name).toList();
        assertThat(names, hasItem("_file.size"));
        assertThat(names, hasItem("emp_no"));
        assertThat(names, not(hasItem("_file.name")));
        assertThat(names, not(hasItem("_file.path")));
        Attribute size = plan.output().stream().filter(a -> a.name().equals("_file.size")).findFirst().orElseThrow();
        assertThat(size, instanceOf(ExternalMetadataAttribute.class));
    }

    public void testKeepStarWithoutMetadataOmitsFileColumns() {
        assumeTrue("requires dataset-in-FROM support", EsqlCapabilities.Cap.DATASET_IN_FROM_COMMAND.isEnabled());

        var plan = analyzeDataset(external(), S3_PATH, "FROM " + DATASET_NAME + " | KEEP *");
        List<String> names = plan.output().stream().map(Attribute::name).toList();
        for (String name : FileMetadataColumns.NAMES) {
            assertThat(names, not(hasItem(name)));
        }
        assertThat(names, hasItem("emp_no"));
    }

    public void testDatasetOutputOmitsSyntheticAttributes() {
        assumeTrue("requires dataset-in-FROM support", EsqlCapabilities.Cap.DATASET_IN_FROM_COMMAND.isEnabled());

        var plan = analyzeDataset(external(), S3_PATH, "FROM " + DATASET_NAME + " METADATA _file.record_ref | KEEP *");
        List<String> names = plan.output().stream().map(Attribute::name).toList();
        assertThat(names, hasItem(FileMetadataColumns.RECORD_REF));
        assertThat(names, not(hasItem(ColumnExtractor.ROW_POSITION_COLUMN)));
        assertThat(plan.output().stream().filter(Attribute::synthetic).toList(), hasSize(0));
    }

    public void testKeepFilePatternMatchesOnlyBoundMetadata() {
        assumeTrue("requires dataset-in-FROM support", EsqlCapabilities.Cap.DATASET_IN_FROM_COMMAND.isEnabled());

        var plan = analyzeDataset(external(), S3_PATH, "FROM " + DATASET_NAME + " METADATA _file.size | KEEP _file*");
        List<String> names = plan.output().stream().map(Attribute::name).toList();
        assertEquals(List.of("_file.size"), names);
        assertThat(plan.output().getFirst(), instanceOf(ExternalMetadataAttribute.class));
    }

    public void testMetadataIdSurfacesWithoutKeep() {
        assumeTrue("requires dataset-in-FROM support", EsqlCapabilities.Cap.DATASET_IN_FROM_COMMAND.isEnabled());

        var plan = analyzeDataset(external(), S3_PATH, "FROM " + DATASET_NAME + " METADATA _id");
        List<String> names = plan.output().stream().map(Attribute::name).toList();
        assertThat(names, hasItem("_id"));
        Attribute id = plan.output().stream().filter(a -> a.name().equals("_id")).findFirst().orElseThrow();
        assertThat(id, instanceOf(ExternalMetadataAttribute.class));
    }

    public void testKeepStarWithExplicitNameKeepsMetadata() {
        assumeTrue("requires dataset-in-FROM support", EsqlCapabilities.Cap.DATASET_IN_FROM_COMMAND.isEnabled());

        for (String keep : List.of("KEEP *, emp_no", "KEEP emp_no, *")) {
            var plan = analyzeDataset(external(), S3_PATH, "FROM " + DATASET_NAME + " METADATA _id | " + keep);
            List<String> names = plan.output().stream().map(Attribute::name).toList();
            assertThat(keep + " columns: " + names, names, hasItem("_id"));
            assertThat(keep + " columns: " + names, names, hasItem("emp_no"));
            Attribute id = plan.output().stream().filter(a -> a.name().equals("_id")).findFirst().orElseThrow();
            assertThat(keep + " _id type", id, instanceOf(ExternalMetadataAttribute.class));
        }
    }

    public void testKeepFileMetadataByNameSurfaces() {
        assumeTrue("requires dataset-in-FROM support", EsqlCapabilities.Cap.DATASET_IN_FROM_COMMAND.isEnabled());

        var plan = analyzeDataset(external(), S3_PATH, "FROM " + DATASET_NAME + " METADATA _file.path | KEEP `_file.path` | LIMIT 3");
        List<String> outputNames = plan.output().stream().map(Attribute::name).toList();
        assertEquals("explicit KEEP _file.path must surface it", List.of("_file.path"), outputNames);
    }

    /**
     * On the {@code FROM <dataset>} path, a {@code METADATA}-requested column surfaces
     * unconditionally, with no need for an explicit {@code KEEP} — unlike the (internal-only)
     * {@code EXTERNAL} command, whose shim auto-attaches the whole {@code _file.*} family and
     * therefore must hide it from default output until named. {@code DROP <unrelated column>}
     * resolves to a plain Project that carries every surviving column forward, and on the FROM
     * path that carry-forward legitimately reaches the final output.
     */
    public void testFileMetadataSurvivesDropOfUnrelatedColumn() {
        assumeTrue("requires dataset-in-FROM support", EsqlCapabilities.Cap.DATASET_IN_FROM_COMMAND.isEnabled());

        var plan = analyzeDataset(external(), S3_PATH, "FROM " + DATASET_NAME + " METADATA _file.path | DROP first_name | LIMIT 3");
        List<String> outputNames = plan.output().stream().map(Attribute::name).toList();
        assertThat("METADATA _file.path must survive DROP of an unrelated column", outputNames, hasItem("_file.path"));
    }

    /**
     * {@code KEEP _file*} pattern resolves every {@code _file.*} column requested via {@code METADATA}.
     */
    public void testFileMetadataExplicitPatternMatches() {
        assumeTrue("requires dataset-in-FROM support", EsqlCapabilities.Cap.DATASET_IN_FROM_COMMAND.isEnabled());

        var plan = analyzeDataset(
            external(),
            S3_PATH,
            "FROM " + DATASET_NAME + " " + ALL_FILE_METADATA_CLAUSE + " | KEEP _file* | STATS c = COUNT(*)"
        );

        var projects = new ArrayList<Project>();
        plan.forEachDown(Project.class, projects::add);

        // ALL_FILE_METADATA_CLAUSE requests every _file.* column EXCEPT _file.record_ref, which is a request-driven
        // column that must be named explicitly (it forces the reader's row-position channel), so
        // KEEP _file* matches NAMES minus record_ref.
        int expectedMetadataColumns = FileMetadataColumns.NAMES.size() - 1;
        boolean foundFileMetadataProject = false;
        for (Project project : projects) {
            var fileAttrs = project.output().stream().filter(a -> a instanceof ExternalMetadataAttribute).toList();
            if (fileAttrs.size() == expectedMetadataColumns) {
                foundFileMetadataProject = true;
                for (Attribute attr : fileAttrs) {
                    assertTrue("Expected _file.* column but got: " + attr.name(), FileMetadataColumns.NAMES.contains(attr.name()));
                    assertNotEquals("record_ref must be requested explicitly", FileMetadataColumns.RECORD_REF, attr.name());
                }
            }
        }
        assertTrue("No Project node found with the requested _file.* columns", foundFileMetadataProject);
    }

    /**
     * Universal-rule binding: every standard metadata name in
     * {@link MetadataAttribute#ATTRIBUTES_MAP} resolves to an {@link ExternalMetadataAttribute} of
     * the registered type when listed in {@code METADATA} on an external dataset. {@code _id},
     * {@code _version} and {@code _source} bind like the rest and answer SQL NULL at execution
     * (pinned in {@code AbstractExternalMetadataMatrixIT#testAllStandardMetadataColumnsPinned}).
     */
    public void testStandardMetadataBindsOnExternalDataset() {
        assumeTrue("requires dataset-in-FROM support", EsqlCapabilities.Cap.DATASET_IN_FROM_COMMAND.isEnabled());

        // Names taken from MetadataAttribute.ATTRIBUTES_MAP — kept literal so the test fails noisily
        // if a name is renamed in the registry (and the registry is the contract under test).
        List<String> names = List.of(
            "_id",
            MetadataAttribute.INDEX,
            "_version",
            MetadataAttribute.SCORE,
            "_source",
            "_ignored",
            "_index_mode",
            MetadataAttribute.TSID_FIELD,
            MetadataAttribute.SIZE
        );

        var leafOutput = externalLeafOutput(
            analyzeDataset(external(), S3_PATH, "FROM " + DATASET_NAME + " METADATA " + String.join(", ", names))
        );

        for (String name : names) {
            Attribute attr = leafOutput.stream().filter(a -> a.name().equals(name)).findFirst().orElse(null);
            assertNotNull("metadata column [" + name + "] should bind on the ExternalRelation leaf", attr);
            assertThat("[" + name + "] binds to ExternalMetadataAttribute", attr, instanceOf(ExternalMetadataAttribute.class));
            DataType expected = MetadataAttribute.dataType(name);
            assertEquals("[" + name + "] type matches MetadataAttribute.ATTRIBUTES_MAP", expected, attr.dataType());
        }
    }

    /**
     * {@code _tier} (canonical name {@code DataTierFieldMapper.NAME}) is snapshot-only in the
     * standard metadata registry. The binding rule must mirror that: in non-snapshot builds, the
     * name is unresolved, so requesting it via {@code METADATA _tier} fails verification with the
     * usual "Unknown metadata field" diagnostic; in snapshot builds it binds normally.
     */
    public void testStandardMetadataTierSnapshotOnly() {
        assumeTrue("requires dataset-in-FROM support", EsqlCapabilities.Cap.DATASET_IN_FROM_COMMAND.isEnabled());

        DataType registered = MetadataAttribute.dataType("_tier");
        boolean snapshotOnly = registered == null;
        String query = "FROM " + DATASET_NAME + " METADATA _tier";

        if (snapshotOnly) {
            datasetError(external(), S3_PATH, query, containsString("Unknown metadata field [_tier]"));
        } else {
            var leafOutput = externalLeafOutput(analyzeDataset(external(), S3_PATH, query));
            boolean bound = leafOutput.stream().anyMatch(a -> a.name().equals("_tier"));
            assertTrue("_tier must bind in snapshot builds", bound);
        }
    }

    /**
     * {@code _file.*} names continue to bind when requested via METADATA — the registry fallback
     * in {@code ResolveExternalRelations} looks up {@link FileMetadataColumns#COLUMNS} after the
     * standard-metadata map miss. Regression test for opt-in semantics.
     */
    public void testFileMetadataStillBindsViaMetadataClause() {
        assumeTrue("requires dataset-in-FROM support", EsqlCapabilities.Cap.DATASET_IN_FROM_COMMAND.isEnabled());

        var leafOutput = externalLeafOutput(
            analyzeDataset(external(), S3_PATH, "FROM " + DATASET_NAME + " METADATA _file.name, _file.path")
        );

        Attribute nameAttr = leafOutput.stream().filter(a -> a.name().equals("_file.name")).findFirst().orElseThrow();
        Attribute pathAttr = leafOutput.stream().filter(a -> a.name().equals("_file.path")).findFirst().orElseThrow();

        assertThat(nameAttr, instanceOf(ExternalMetadataAttribute.class));
        assertEquals(KEYWORD, nameAttr.dataType());
        assertThat(pathAttr, instanceOf(ExternalMetadataAttribute.class));
        assertEquals(KEYWORD, pathAttr.dataType());
    }

    /**
     * Unknown METADATA names on {@code FROM <dataset> METADATA …} fire the same verifier
     * diagnostic as indexed FROM. Mirrors the indexed precedent at
     * {@code VerifierTests.testUnsupportedMetadata}.
     */
    public void testUnknownMetadataNameFiresVerifier() {
        assumeTrue("requires dataset-in-FROM support", EsqlCapabilities.Cap.DATASET_IN_FROM_COMMAND.isEnabled());

        datasetError(
            external(),
            S3_PATH,
            "FROM " + DATASET_NAME + " METADATA _bogus",
            equalTo("Found 1 problem\nline 1:" + (DATASET_NAME.length() + 16) + ": Unknown metadata field [_bogus]")
        );
    }

    /**
     * A dataset answers {@code METADATA} names exactly: a pattern that would match a name on an index matches nothing here.
     */
    public void testMetadataPatternOnDatasetFiresVerifier() {
        assumeTrue("requires dataset-in-FROM support", EsqlCapabilities.Cap.DATASET_IN_FROM_COMMAND.isEnabled());

        datasetError(
            external(),
            S3_PATH,
            "FROM " + DATASET_NAME + " METADATA _ind*",
            equalTo("Found 1 problem\nline 1:" + (DATASET_NAME.length() + 16) + ": Unresolved metadata pattern [_ind*]")
        );
    }

    /**
     * A {@code _doc} the user writes is not a name a dataset answers, and it is still reported under an info command, which
     * requests {@code _doc} itself only when the user did not.
     */
    public void testUserDocMetadataOnDatasetUnderInfoCommandFiresVerifier() {
        assumeTrue("requires dataset-in-FROM support", EsqlCapabilities.Cap.DATASET_IN_FROM_COMMAND.isEnabled());

        for (String command : List.of("TS_INFO", "METRICS_INFO")) {
            datasetError(
                external(),
                S3_PATH,
                "FROM " + DATASET_NAME + " METADATA _doc | " + command,
                containsString("Unknown metadata field [_doc]")
            );
        }
    }

    /**
     * The relation's columns are the dataset's schema, untouched and in order, followed by the {@code METADATA} columns in
     * the order the clause names them, as an index relation's are.
     */
    public void testMetadataColumnsFollowTheSchemaInClauseOrder() {
        assumeTrue("requires dataset-in-FROM support", EsqlCapabilities.Cap.DATASET_IN_FROM_COMMAND.isEnabled());

        var leafOutput = externalLeafOutput(
            analyzeDataset(external(), S3_PATH, "FROM " + DATASET_NAME + " METADATA _file.path, _index, _id")
        );

        List<String> schema = employeesSchema().stream().map(Attribute::name).toList();
        List<String> metadata = List.of(FileMetadataColumns.PATH, MetadataAttribute.INDEX, "_id");
        assertThat(leafOutput.stream().map(Attribute::name).toList(), equalTo(CollectionUtils.concatLists(schema, metadata)));
        for (Attribute column : leafOutput) {
            assertThat(column.name(), column instanceof ExternalMetadataAttribute, equalTo(metadata.contains(column.name())));
        }
    }

    /**
     * Without a {@code METADATA} clause the relation's columns are exactly the dataset's schema, and nothing is shadowed.
     */
    public void testNoMetadataClauseLeavesTheSchemaAsIs() {
        assumeTrue("requires dataset-in-FROM support", EsqlCapabilities.Cap.DATASET_IN_FROM_COMMAND.isEnabled());

        var leafOutput = externalLeafOutput(analyzeDataset(externalCollision(), S3_PATH, "FROM " + DATASET_NAME));

        assertThat(leafOutput.stream().map(Attribute::name).toList(), equalTo(collisionSchema().stream().map(Attribute::name).toList()));
        assertThat(leafOutput.stream().filter(ExternalMetadataAttribute.class::isInstance).toList(), hasSize(0));
    }

    /**
     * A shadowed schema column leaves its place and the {@code METADATA} column of its name is appended after the schema,
     * so the other schema columns keep their order.
     */
    public void testShadowedColumnLeavesItsPlaceAndMetadataGoesLast() {
        assumeTrue("requires dataset-in-FROM support", EsqlCapabilities.Cap.DATASET_IN_FROM_COMMAND.isEnabled());

        var leafOutput = externalLeafOutput(analyzeDataset(externalCollision(), S3_PATH, "FROM " + DATASET_NAME + " METADATA _file.path"));

        assertThat(
            leafOutput.stream().map(Attribute::name).toList(),
            equalTo(List.of("emp_no", "_id", "first_name", FileMetadataColumns.PATH))
        );
        assertThat(leafOutput.get(3), instanceOf(ExternalMetadataAttribute.class));
        assertThat(leafOutput.get(1), not(instanceOf(ExternalMetadataAttribute.class)));
        assertWarnings(Analyzer.shadowedExternalColumnsWarning(DATASET_NAME, List.of(FileMetadataColumns.PATH)));
    }

    /**
     * In a clause mixing names a dataset answers with one it does not, only the unknown name is reported.
     */
    public void testOnlyTheUnknownNameInAMixedClauseIsReported() {
        assumeTrue("requires dataset-in-FROM support", EsqlCapabilities.Cap.DATASET_IN_FROM_COMMAND.isEnabled());

        String message = datasetError(
            external(),
            S3_PATH,
            "FROM " + DATASET_NAME + " METADATA _file.path, _bogus, _index",
            containsString("Unknown metadata field [_bogus]")
        );
        assertThat(message, not(containsString("[" + FileMetadataColumns.PATH + "]")));
        assertThat(message, not(containsString("[" + MetadataAttribute.INDEX + "]")));
    }

    /**
     * Every name a dataset answers, read from the two registries rather than listed here, binds to a column of its
     * registered type, so a name added to either registry is covered without touching this test.
     */
    public void testEveryRegisteredMetadataNameBindsWithItsType() {
        assumeTrue("requires dataset-in-FROM support", EsqlCapabilities.Cap.DATASET_IN_FROM_COMMAND.isEnabled());

        Map<String, DataType> expected = new LinkedHashMap<>();
        for (String name : ExternalMetadataColumns.STANDARD_NAMES) {
            expected.put(name, MetadataAttribute.dataType(name));
        }
        expected.putAll(FileMetadataColumns.COLUMNS);
        for (var entry : expected.entrySet()) {
            var leafOutput = externalLeafOutput(
                analyzeDataset(external(), S3_PATH, "FROM " + DATASET_NAME + " METADATA " + entry.getKey())
            );
            Attribute column = leafOutput.get(leafOutput.size() - 1);
            assertThat(entry.getKey(), column, instanceOf(ExternalMetadataAttribute.class));
            assertThat(entry.getKey(), column.name(), equalTo(entry.getKey()));
            assertThat(entry.getKey(), column.dataType(), equalTo(entry.getValue()));
        }
    }

    /**
     * Two reads of one dataset each get {@code METADATA} columns of their own, as two reads of an index do.
     */
    public void testEachReadGetsItsOwnMetadataColumns() {
        assumeTrue("requires dataset-in-FROM support", EsqlCapabilities.Cap.DATASET_IN_FROM_COMMAND.isEnabled());
        List<NamedExpression> metadata = List.of(MetadataAttribute.create(Source.EMPTY, FileMetadataColumns.PATH));
        Map<ExternalSourceSpec, ExternalSourceResolution.ResolvedSource> sources = new HashMap<>();
        List<DatasetField> schema = List.of(datasetColumn("id", LONG, false));
        List<LogicalPlan> reads = List.of(datasetRead(sources, "sales", schema, metadata), datasetRead(sources, "sales", schema, metadata));
        TestAnalyzer testAnalyzer = analyzer().externalSourceResolution(new ExternalSourceResolution(sources));

        var leaves = new ArrayList<ExternalRelation>();
        analyzeUnion(testAnalyzer, reads).forEachDown(ExternalRelation.class, leaves::add);

        assertThat(leaves, hasSize(2));
        Attribute first = leaves.get(0).output().get(1);
        Attribute second = leaves.get(1).output().get(1);
        assertThat(first, instanceOf(ExternalMetadataAttribute.class));
        assertThat(second, instanceOf(ExternalMetadataAttribute.class));
        assertThat(first.name(), equalTo(FileMetadataColumns.PATH));
        assertThat(second.name(), equalTo(FileMetadataColumns.PATH));
        assertNotEquals(first.id(), second.id());
    }

    /**
     * A read whose source did not resolve is left unresolved, so the error names the missing source.
     */
    public void testUnresolvedSourceIsReported() {
        assumeTrue("requires dataset-in-FROM support", EsqlCapabilities.Cap.DATASET_IN_FROM_COMMAND.isEnabled());
        List<NamedExpression> metadata = List.of(MetadataAttribute.create(Source.EMPTY, FileMetadataColumns.PATH));
        LogicalPlan read = datasetRead(new HashMap<>(), "sales", List.of(datasetColumn("id", LONG, false)), metadata);
        TestAnalyzer testAnalyzer = analyzer().externalSourceResolution(new ExternalSourceResolution(Map.of()));

        VerificationException e = expectThrows(VerificationException.class, () -> analyzeUnion(testAnalyzer, List.of(read)));
        assertThat(e.getMessage(), containsString("Unknown external table or Parquet file [" + S3_PATH + "]"));
    }

    public void testMetadataIdWinsOverPhysicalColumn() {
        assumeTrue("requires dataset-in-FROM support", EsqlCapabilities.Cap.DATASET_IN_FROM_COMMAND.isEnabled());

        var leafOutput = externalLeafOutput(analyzeDataset(externalCollision(), S3_PATH, "FROM " + DATASET_NAME + " METADATA _id"));

        List<Attribute> ids = leafOutput.stream().filter(a -> a.name().equals("_id")).toList();
        assertThat(ids, hasSize(1));
        assertThat(ids.get(0), instanceOf(ExternalMetadataAttribute.class));
        assertEquals(KEYWORD, ids.get(0).dataType());
        assertWarnings(Analyzer.shadowedExternalColumnsWarning(DATASET_NAME, List.of("_id")));
    }

    public void testMetadataFilePathWinsOverPhysicalColumn() {
        assumeTrue("requires dataset-in-FROM support", EsqlCapabilities.Cap.DATASET_IN_FROM_COMMAND.isEnabled());

        var leafOutput = externalLeafOutput(analyzeDataset(externalCollision(), S3_PATH, "FROM " + DATASET_NAME + " METADATA _file.path"));

        List<Attribute> paths = leafOutput.stream().filter(a -> a.name().equals(FileMetadataColumns.PATH)).toList();
        assertThat(paths, hasSize(1));
        assertThat(paths.get(0), instanceOf(ExternalMetadataAttribute.class));
        assertEquals(KEYWORD, paths.get(0).dataType());
        assertWarnings(Analyzer.shadowedExternalColumnsWarning(DATASET_NAME, List.of(FileMetadataColumns.PATH)));
    }

    public void testMetadataIdAndFilePathWinTogether() {
        assumeTrue("requires dataset-in-FROM support", EsqlCapabilities.Cap.DATASET_IN_FROM_COMMAND.isEnabled());

        var leafOutput = externalLeafOutput(
            analyzeDataset(externalCollision(), S3_PATH, "FROM " + DATASET_NAME + " METADATA _id, _file.path")
        );

        Attribute id = leafOutput.stream().filter(a -> a.name().equals("_id")).findFirst().orElseThrow();
        Attribute path = leafOutput.stream().filter(a -> a.name().equals(FileMetadataColumns.PATH)).findFirst().orElseThrow();
        assertThat(id, instanceOf(ExternalMetadataAttribute.class));
        assertEquals(KEYWORD, id.dataType());
        assertThat(path, instanceOf(ExternalMetadataAttribute.class));
        assertEquals(KEYWORD, path.dataType());
        assertWarnings(Analyzer.shadowedExternalColumnsWarning(DATASET_NAME, List.of("_id", FileMetadataColumns.PATH)));
    }

    public void testMetadataIndexBindsWithoutWarningWhenNoCollision() {
        assumeTrue("requires dataset-in-FROM support", EsqlCapabilities.Cap.DATASET_IN_FROM_COMMAND.isEnabled());

        var leafOutput = externalLeafOutput(analyzeDataset(external(), S3_PATH, "FROM " + DATASET_NAME + " METADATA _index"));

        Attribute index = leafOutput.stream().filter(a -> a.name().equals("_index")).findFirst().orElseThrow();
        assertThat(index, instanceOf(ExternalMetadataAttribute.class));
        assertEquals(KEYWORD, index.dataType());
    }

    public void testDuplicateMetadataClauseRejectedByParser() {
        assumeTrue("requires dataset-in-FROM support", EsqlCapabilities.Cap.DATASET_IN_FROM_COMMAND.isEnabled());

        Exception e = expectThrows(
            Exception.class,
            () -> analyzeDataset(external(), S3_PATH, "FROM " + DATASET_NAME + " METADATA _index, _index")
        );
        assertThat(e.getMessage(), containsString("already declared"));
    }

    public void testDuplicatePhysicalColumnsDroppedOnBind() {
        assumeTrue("requires dataset-in-FROM support", EsqlCapabilities.Cap.DATASET_IN_FROM_COMMAND.isEnabled());

        List<Attribute> schema = List.of(
            referenceAttribute("emp_no", LONG),
            referenceAttribute("_id", LONG),
            referenceAttribute("_id", KEYWORD),
            referenceAttribute("first_name", KEYWORD)
        );
        var leafOutput = externalLeafOutput(
            analyzeDataset(
                analyzer().externalSourceUnresolved(datasetProject(S3_PATH), S3_PATH, schema),
                S3_PATH,
                "FROM " + DATASET_NAME + " METADATA _id"
            )
        );

        List<Attribute> ids = leafOutput.stream().filter(a -> a.name().equals("_id")).toList();
        assertThat(ids, hasSize(1));
        assertThat(ids.get(0), instanceOf(ExternalMetadataAttribute.class));
        assertEquals(KEYWORD, ids.get(0).dataType());
        assertWarnings(Analyzer.shadowedExternalColumnsWarning(DATASET_NAME, List.of("_id")));
    }

    public void testMetadataOrdinaryColumnIsUnknownField() {
        assumeTrue("requires dataset-in-FROM support", EsqlCapabilities.Cap.DATASET_IN_FROM_COMMAND.isEnabled());

        datasetError(
            external(),
            S3_PATH,
            "FROM " + DATASET_NAME + " METADATA emp_no",
            equalTo("Found 1 problem\nline 1:" + (DATASET_NAME.length() + 16) + ": Unknown metadata field [emp_no]")
        );
    }

    public void testShadowWarningOmitsMappingAdviceWhenDatasetIsNull() {
        String warning = Analyzer.shadowedExternalColumnsWarning(null, List.of(FileMetadataColumns.SIZE));
        assertEquals(
            "Column [" + FileMetadataColumns.SIZE + "] in this source is shadowed by METADATA; the METADATA value is used",
            warning
        );
    }

    public void testShadowWarningIncludesMappingAdviceForDataset() {
        String warning = Analyzer.shadowedExternalColumnsWarning(DATASET_NAME, List.of("_id"));
        assertEquals(
            "Column [_id] in dataset ["
                + DATASET_NAME
                + "] is shadowed by METADATA; the METADATA value is used; rename it in the dataset mapping to read both",
            warning
        );
    }

    public void testShadowWarningPluralisesSeveralColumns() {
        String warning = Analyzer.shadowedExternalColumnsWarning(DATASET_NAME, List.of("_id", FileMetadataColumns.PATH));
        assertEquals(
            "Columns [_id], ["
                + FileMetadataColumns.PATH
                + "] in dataset ["
                + DATASET_NAME
                + "] are shadowed by METADATA; the METADATA value is used; rename them in the dataset mapping to read both",
            warning
        );
    }

    /**
     * Two relations on one resource, read under two configurations, each bind to <em>their own</em> resolution.
     * <p>
     * This is what the resolution key is for. The resolution holds both reads, under schemas that differ, and the
     * only thing that can tell {@code ResolveExternalRelations} which belongs to which relation is the relation's
     * configuration — so a lookup by resource alone binds both relations to whichever read it reaches first, and one
     * of them then reports a schema nobody asked for. The query that produces this shape in production is
     * {@code FROM sales_csv, sales_tsv} over two datasets sharing one resource.
     */
    public void testEachRelationOnOneResourceBindsToItsOwnResolution() {
        assumeTrue("requires dataset-in-FROM support", EsqlCapabilities.Cap.DATASET_IN_FROM_COMMAND.isEnabled());
        Map<String, Object> asCsv = Map.of("format", "csv", ExternalSourceResolver.DATASET_CONTEXT_KEY, Map.of("dataset", "sales_csv"));
        Map<String, Object> asTsv = Map.of("format", "tsv", ExternalSourceResolver.DATASET_CONTEXT_KEY, Map.of("dataset", "sales_tsv"));
        // One column apiece, named for the read, so each relation's own schema is visible in its output.
        List<DatasetField> csvSchema = List.of(datasetColumn("from_csv", INTEGER, false));
        List<DatasetField> tsvSchema = List.of(datasetColumn("from_tsv", KEYWORD, false));
        ExternalSourceResolution resolution = new ExternalSourceResolution(
            Map.of(
                new ExternalSourceSpec(S3_PATH, asCsv),
                resolvedSourceWith(csvSchema),
                new ExternalSourceSpec(S3_PATH, asTsv),
                resolvedSourceWith(tsvSchema)
            )
        );

        // A parsed FROM supplies the surrounding plan (the implicit LIMIT the verifier wants); its single relation is
        // replaced by the union of the two external reads DatasetRewriter would have produced.
        LogicalPlan parsed = TEST_PARSER.parseQuery("FROM sales");
        LogicalPlan plan = parsed.transformUp(
            UnresolvedRelation.class,
            r -> new UnionAll(
                r.source(),
                List.of(externalRelation(r.source(), asCsv, "sales_csv"), externalRelation(r.source(), asTsv, "sales_tsv")),
                List.of()
            )
        );

        LogicalPlan analyzed = analyzer().externalSourceResolution(resolution).buildAnalyzer().analyze(plan);

        Map<String, List<String>> columnsByDataset = new HashMap<>();
        analyzed.forEachDown(
            ExternalRelation.class,
            e -> columnsByDataset.put(e.datasetName(), e.output().stream().map(Attribute::name).toList())
        );
        assertThat("both relations must resolve", columnsByDataset.keySet(), equalTo(Set.of("sales_csv", "sales_tsv")));
        assertThat("the csv read must carry the csv schema", columnsByDataset.get("sales_csv"), equalTo(List.of("from_csv")));
        assertThat("the tsv read must carry the tsv schema", columnsByDataset.get("sales_tsv"), equalTo(List.of("from_tsv")));
    }

    /**
     * One dataset read twice in one query: each relation has attributes of its own, as each read of an index has.
     */
    public void testSameDatasetTwiceHasAttributesOfItsOwn() {
        LogicalPlan analyzed = analyzeUnionOf("sales");

        List<ExternalRelation> relations = new ArrayList<>();
        analyzed.forEachDown(ExternalRelation.class, relations::add);
        assertThat(relations, hasSize(2));
        assertThat(relations.get(0).output().stream().map(Attribute::name).toList(), equalTo(List.of("id", "name")));
        for (int i = 0; i < relations.get(0).output().size(); i++) {
            assertNotEquals(relations.get(0).output().get(i).id(), relations.get(1).output().get(i).id());
        }
        for (ExternalRelation relation : relations) {
            assertThat(relation.source(), not(equalTo(Source.EMPTY)));
            for (Attribute attribute : relation.output()) {
                assertThat("a dataset column points at its read in the query", attribute.source(), equalTo(relation.source()));
            }
        }
    }

    /**
     * DESCRIBE reports a column that both reads of one dataset have as that dataset's column, like a field both reads of
     * an index have.
     */
    public void testDescribeSameDatasetTwice() {
        Map<String, ColumnDescription> columns = describe(analyzeUnionOf("sales"), List.of());

        assertThat(columns.get("id").origin(), equalTo("dataset"));
        assertThat(columns.get("id").field(), equalTo("id"));
        assertThat(columns.get("id").role(), equalTo(FieldSemantics.Role.NUMERIC));
        assertThat(columns.get("name").role(), equalTo(FieldSemantics.Role.ATTRIBUTE));
    }

    /**
     * DESCRIBE reports a column that two datasets have as their column, like a field two indices have.
     */
    public void testDescribeTwoDatasetsWithOneColumn() {
        assumeTrue("requires dataset-in-FROM support", EsqlCapabilities.Cap.DATASET_IN_FROM_COMMAND.isEnabled());
        Map<ExternalSourceSpec, ExternalSourceResolution.ResolvedSource> sources = new HashMap<>();
        List<LogicalPlan> reads = new ArrayList<>();
        for (String dataset : List.of("sales", "returns")) {
            reads.add(
                datasetRead(sources, dataset, List.of(datasetColumn("id", LONG, false), datasetColumn("name", KEYWORD, false)), List.of())
            );
        }
        TestAnalyzer testAnalyzer = analyzer().externalSourceResolution(new ExternalSourceResolution(sources));

        Map<String, ColumnDescription> columns = describe(analyzeUnion(testAnalyzer, reads), List.of());

        assertThat(columns.get("id").origin(), equalTo("dataset"));
        assertThat(columns.get("id").field(), equalTo("id"));
        assertThat(columns.get("id").role(), equalTo(FieldSemantics.Role.NUMERIC));
        assertThat(columns.get("name").role(), equalTo(FieldSemantics.Role.ATTRIBUTE));
    }

    /**
     * A {@code METADATA} column is not a dataset column, so a branch that reads it and a branch that reads a data column
     * of the same name do not make a dataset column, in either order.
     */
    public void testDescribeDataColumnAndMetadataOfOneName() {
        assumeTrue("requires dataset-in-FROM support", EsqlCapabilities.Cap.DATASET_IN_FROM_COMMAND.isEnabled());
        List<NamedExpression> metadata = List.of(new UnresolvedMetadataAttributeExpression(Source.EMPTY, MetadataAttribute.INDEX));
        for (boolean metadataFirst : List.of(false, true)) {
            Map<ExternalSourceSpec, ExternalSourceResolution.ResolvedSource> sources = new HashMap<>();
            LogicalPlan data = datasetRead(sources, "sales", List.of(datasetColumn(MetadataAttribute.INDEX, KEYWORD, false)), List.of());
            LogicalPlan withMetadata = datasetRead(
                sources,
                "returns",
                List.of(datasetColumn("id", LONG, false), datasetColumn(MetadataAttribute.INDEX, KEYWORD, false)),
                metadata
            );
            TestAnalyzer testAnalyzer = analyzer().externalSourceResolution(new ExternalSourceResolution(sources));

            Map<String, ColumnDescription> columns = describe(
                analyzeUnion(testAnalyzer, metadataFirst ? List.of(withMetadata, data) : List.of(data, withMetadata)),
                List.of()
            );

            assertThat(columns.get(MetadataAttribute.INDEX).field(), nullValue());
            assertThat(columns.get(MetadataAttribute.INDEX).origin(), not(equalTo("dataset")));
            assertWarnings(Analyzer.shadowedExternalColumnsWarning("returns", List.of(MetadataAttribute.INDEX)));
        }
    }

    /**
     * A {@code METADATA} column that shadows a dataset column of the same name reads no dataset field, while the
     * dataset's other columns still do.
     */
    public void testDescribeMetadataColumnShadowingADatasetColumn() {
        assumeTrue("requires dataset-in-FROM support", EsqlCapabilities.Cap.DATASET_IN_FROM_COMMAND.isEnabled());
        List<NamedExpression> metadata = List.of(new UnresolvedMetadataAttributeExpression(Source.EMPTY, MetadataAttribute.INDEX));
        Map<ExternalSourceSpec, ExternalSourceResolution.ResolvedSource> sources = new HashMap<>();
        LogicalPlan read = datasetRead(
            sources,
            "sales",
            List.of(datasetColumn("id", LONG, false), datasetColumn(MetadataAttribute.INDEX, KEYWORD, false)),
            metadata
        );
        TestAnalyzer testAnalyzer = analyzer().externalSourceResolution(new ExternalSourceResolution(sources));

        Map<String, ColumnDescription> columns = describe(analyzeUnion(testAnalyzer, List.of(read)), List.of());

        assertThat(columns.get("id").origin(), equalTo("dataset"));
        assertThat(columns.get("id").field(), equalTo("id"));
        assertThat(columns.get("id").role(), equalTo(FieldSemantics.Role.NUMERIC));
        assertThat(columns.get(MetadataAttribute.INDEX).field(), nullValue());
        assertThat(columns.get(MetadataAttribute.INDEX).origin(), not(equalTo("dataset")));
        assertThat(columns.get(MetadataAttribute.INDEX).role(), equalTo(FieldSemantics.Role.METADATA));
        assertWarnings(Analyzer.shadowedExternalColumnsWarning("sales", List.of(MetadataAttribute.INDEX)));
    }

    /**
     * A {@code METADATA} name that reaches a dataset already resolved, though the dataset answers it, fails analysis rather than
     * being dropped from the relation's columns without a word.
     */
    public void testResolvedMetadataNameTheDatasetAnswersFails() {
        assumeTrue("requires dataset-in-FROM support", EsqlCapabilities.Cap.DATASET_IN_FROM_COMMAND.isEnabled());
        List<NamedExpression> metadata = List.of(MetadataAttribute.create(Source.EMPTY, MetadataAttribute.INDEX));
        Map<ExternalSourceSpec, ExternalSourceResolution.ResolvedSource> sources = new HashMap<>();
        LogicalPlan read = datasetRead(sources, "sales", List.of(datasetColumn("id", LONG, false)), metadata);
        TestAnalyzer testAnalyzer = analyzer().externalSourceResolution(new ExternalSourceResolution(sources));

        IllegalStateException e = expectThrows(IllegalStateException.class, () -> analyzeUnion(testAnalyzer, List.of(read)));
        assertThat(e.getMessage(), equalTo("Unexpected resolved metadata [_index] on a dataset: " + MetadataAttribute.class.getName()));
    }

    /**
     * Two branches that output one name while reading different columns of a dataset, {@code RENAME id AS x} beside the
     * dataset's own {@code x}, do not make a dataset column, in either order.
     */
    public void testDescribeOneNameFromDifferentDatasetColumns() {
        assumeTrue("requires dataset-in-FROM support", EsqlCapabilities.Cap.DATASET_IN_FROM_COMMAND.isEnabled());
        for (boolean renamedFirst : List.of(false, true)) {
            Map<ExternalSourceSpec, ExternalSourceResolution.ResolvedSource> sources = new HashMap<>();
            List<DatasetField> schema = List.of(datasetColumn("id", LONG, false), datasetColumn("x", LONG, false));
            LogicalPlan renamed = TEST_PARSER.parseQuery("FROM sales | DROP x | RENAME id AS x")
                .transformUp(UnresolvedRelation.class, r -> datasetRead(sources, "sales", schema, List.of()));
            LogicalPlan kept = TEST_PARSER.parseQuery("FROM sales | KEEP x")
                .transformUp(UnresolvedRelation.class, r -> datasetRead(sources, "sales", schema, List.of()));
            TestAnalyzer testAnalyzer = analyzer().externalSourceResolution(new ExternalSourceResolution(sources));

            Map<String, ColumnDescription> columns = describe(
                analyzeUnion(testAnalyzer, renamedFirst ? List.of(renamed, kept) : List.of(kept, renamed)),
                List.of()
            );

            assertThat(columns.get("x").field(), nullValue());
            assertThat(columns.get("x").origin(), equalTo("computed"));
            assertThat(columns.get("x").role(), nullValue());
        }
    }

    /**
     * DESCRIBE reports no field for a {@code METADATA} column of a dataset, as for one of an index, and gives each column
     * the role an index field of its type has.
     */
    public void testDescribeMetadataColumnHasNoField() {
        assumeTrue("requires dataset-in-FROM support", EsqlCapabilities.Cap.DATASET_IN_FROM_COMMAND.isEnabled());
        Map<String, ColumnDescription> columns = describe(
            analyzeDataset(external(), S3_PATH, "FROM " + DATASET_NAME + " METADATA _file.path | KEEP emp_no, `_file.path`"),
            List.of()
        );

        assertThat(columns.get(FileMetadataColumns.PATH).field(), nullValue());
        assertThat(columns.get(FileMetadataColumns.PATH).origin(), equalTo("metadata"));
        assertThat(columns.get(FileMetadataColumns.PATH).role(), equalTo(FieldSemantics.Role.METADATA));
        assertThat(columns.get("emp_no").field(), equalTo("emp_no"));
        assertThat(columns.get("emp_no").origin(), equalTo("dataset"));
        assertThat(columns.get("emp_no").role(), equalTo(FieldSemantics.Role.NUMERIC));
    }

    /**
     * DESCRIBE reports a column that an index and a dataset both have as computed: it is neither the index's field nor the
     * dataset's column.
     */
    public void testDescribeIndexAndDatasetWithOneColumn() {
        assumeTrue("requires dataset-in-FROM support", EsqlCapabilities.Cap.DATASET_IN_FROM_COMMAND.isEnabled());
        Map<ExternalSourceSpec, ExternalSourceResolution.ResolvedSource> sources = new HashMap<>();
        LogicalPlan dataset = datasetRead(sources, "sales", List.of(datasetColumn("emp_no", INTEGER, false)), List.of());
        LogicalPlan index = TEST_PARSER.parseQuery("FROM employees").collect(UnresolvedRelation.class).get(0);
        TestAnalyzer testAnalyzer = analyzer().addEmployees().externalSourceResolution(new ExternalSourceResolution(sources));

        Map<String, ColumnDescription> columns = describe(
            analyzeUnion(testAnalyzer, List.of(index, dataset)),
            employeesWithSemantics(testAnalyzer)
        );

        assertThat(columns.get("emp_no").field(), nullValue());
        assertThat(columns.get("emp_no").origin(), equalTo("computed"));
        assertThat(columns.get("emp_no").role(), nullValue());
    }

    /**
     * DESCRIBE reports a field that both reads of an index have as that index's field.
     */
    public void testDescribeSameIndexTwice() {
        assumeTrue("requires dataset-in-FROM support", EsqlCapabilities.Cap.DATASET_IN_FROM_COMMAND.isEnabled());
        TestAnalyzer testAnalyzer = analyzer().addEmployees();
        List<LogicalPlan> reads = new ArrayList<>();
        for (int i = 0; i < 2; i++) {
            reads.add(TEST_PARSER.parseQuery("FROM employees").collect(UnresolvedRelation.class).get(0));
        }

        Map<String, ColumnDescription> columns = describe(analyzeUnion(testAnalyzer, reads), employeesWithSemantics(testAnalyzer));

        assertThat(columns.get("emp_no").field(), equalTo("emp_no"));
        assertThat(columns.get("emp_no").origin(), equalTo("mapped"));
        assertThat(columns.get("emp_no").role(), equalTo(FieldSemantics.Role.NUMERIC));
    }

    /**
     * A {@code METADATA} column renamed or copied by {@code EVAL} is computed: it reads no field, and is no longer metadata.
     */
    public void testDescribeRenamedMetadataColumnIsComputed() {
        assumeTrue("requires dataset-in-FROM support", EsqlCapabilities.Cap.DATASET_IN_FROM_COMMAND.isEnabled());
        for (String rename : List.of("RENAME `_file.path` AS p", "EVAL p = `_file.path`")) {
            Map<String, ColumnDescription> columns = describe(
                analyzeDataset(external(), S3_PATH, "FROM " + DATASET_NAME + " METADATA _file.path | " + rename + " | KEEP emp_no, p"),
                List.of()
            );

            assertThat(rename, columns.get("p").field(), nullValue());
            assertThat(rename, columns.get("p").origin(), equalTo("computed"));
            assertThat(rename, columns.get("p").role(), nullValue());
            assertThat(rename, columns.get("emp_no").origin(), equalTo("dataset"));
        }
    }

    /**
     * A {@code _file.*} {@code METADATA} column that shadows a dataset column of the same name reads no dataset field.
     */
    public void testDescribeFileMetadataColumnShadowingADatasetColumn() {
        assumeTrue("requires dataset-in-FROM support", EsqlCapabilities.Cap.DATASET_IN_FROM_COMMAND.isEnabled());
        Map<String, ColumnDescription> columns = describe(
            analyzeDataset(externalCollision(), S3_PATH, "FROM " + DATASET_NAME + " METADATA _file.path | KEEP emp_no, `_file.path`"),
            List.of()
        );

        assertThat(columns.get(FileMetadataColumns.PATH).field(), nullValue());
        assertThat(columns.get(FileMetadataColumns.PATH).origin(), equalTo("metadata"));
        assertThat(columns.get(FileMetadataColumns.PATH).role(), equalTo(FieldSemantics.Role.METADATA));
        assertThat(columns.get("emp_no").field(), equalTo("emp_no"));
        assertWarnings(Analyzer.shadowedExternalColumnsWarning(DATASET_NAME, List.of(FileMetadataColumns.PATH)));
    }

    /**
     * A dataset's {@code @timestamp} date column holds time, as an index's does, and so do its renames and the columns
     * that round or convert it.
     */
    public void testDescribeDatasetTimeColumn() {
        Map<String, ColumnDescription> columns = describe(
            analyzeOverDataset(
                List.of(datasetColumn("@timestamp", DATETIME, false), datasetColumn("id", LONG, false)),
                "FROM sales | EVAL day = DATE_TRUNC(1 day, @timestamp), hour = TO_DATETIME(DATE_TRUNC(1 hour, @timestamp))"
                    + " | RENAME @timestamp AS ts"
            ),
            List.of()
        );

        assertThat(columns.get("ts").field(), equalTo("@timestamp"));
        assertThat(columns.get("ts").origin(), equalTo("renamed"));
        assertThat(columns.get("ts").role(), equalTo(FieldSemantics.Role.TIME));
        assertThat(columns.get("day").origin(), equalTo("computed"));
        assertThat(columns.get("day").role(), equalTo(FieldSemantics.Role.TIME));
        assertThat(columns.get("hour").role(), equalTo(FieldSemantics.Role.TIME));
        assertThat(columns.get("id").role(), equalTo(FieldSemantics.Role.NUMERIC));
    }

    /**
     * A dataset's {@code @timestamp} column holds no time unless it is a date.
     */
    public void testDescribeDatasetNonDateTimestamp() {
        Map<String, ColumnDescription> columns = describe(
            analyzeOverDataset(List.of(datasetColumn("@timestamp", LONG, false)), "FROM sales | EVAL t = @timestamp"),
            List.of()
        );

        assertThat(columns.get("@timestamp").field(), equalTo("@timestamp"));
        assertThat(columns.get("@timestamp").origin(), equalTo("dataset"));
        assertThat(columns.get("@timestamp").role(), equalTo(FieldSemantics.Role.NUMERIC));
        assertThat(columns.get("t").role(), equalTo(FieldSemantics.Role.NUMERIC));
    }

    /**
     * The branches of a {@code FORK} and of a subquery over a dataset keep its columns.
     */
    public void testDescribeDatasetThroughForkAndSubquery() {
        for (String query : List.of("FROM sales | FORK (WHERE id > 0) (WHERE id < 0)", "FROM sales, (FROM sales | WHERE id > 0)")) {
            Map<String, ColumnDescription> columns = describe(
                analyzeOverDataset(List.of(datasetColumn("id", LONG, false), datasetColumn("name", KEYWORD, false)), query),
                List.of()
            );

            assertThat(query, columns.get("id").field(), equalTo("id"));
            assertThat(query, columns.get("id").origin(), equalTo("dataset"));
            assertThat(query, columns.get("id").role(), equalTo(FieldSemantics.Role.NUMERIC));
            assertThat(query, columns.get("name").role(), equalTo(FieldSemantics.Role.ATTRIBUTE));
        }
    }

    /**
     * {@code query}, with every {@code FROM sales} read as a dataset over {@code schema}, analyzed for nodes that do not know the
     * nested type, where a list of structs is an unsupported column. {@link AnalyzerNestedExpandDatasetTests} covers it as a nested
     * column.
     */
    private LogicalPlan analyzeOverDataset(List<DatasetField> schema, String query) {
        assumeTrue("requires dataset-in-FROM support", EsqlCapabilities.Cap.DATASET_IN_FROM_COMMAND.isEnabled());
        Map<ExternalSourceSpec, ExternalSourceResolution.ResolvedSource> sources = new HashMap<>();
        LogicalPlan plan = TEST_PARSER.parseQuery(query)
            .transformUp(UnresolvedRelation.class, r -> datasetRead(sources, "sales", schema, List.of()));
        return withoutTheNestedType(analyzer()).externalSourceResolution(new ExternalSourceResolution(sources))
            .buildAnalyzer()
            .analyze(plan);
    }

    private static final TransportVersion NESTED_TYPE = TransportVersion.fromName("esql_nested_data_type");

    private static TestAnalyzer withoutTheNestedType(TestAnalyzer analyzer) {
        return analyzer.minimumTransportVersion(TransportVersionUtils.randomVersionNotSupporting(NESTED_TYPE));
    }

    /**
     * The resolutions of {@code testAnalyzer}, with {@code employees} giving its {@code emp_no} the semantics field caps
     * give a mapped integer.
     */
    private static List<IndexResolution> employeesWithSemantics(TestAnalyzer testAnalyzer) {
        List<IndexResolution> resolutions = new ArrayList<>();
        for (IndexResolution resolution : testAnalyzer.buildContext().indexResolution().values()) {
            EsIndex index = resolution.get();
            if (index.name().equals("employees")) {
                FieldSemantics empNo = new FieldSemantics(
                    "emp_no",
                    FieldSemantics.Role.NUMERIC,
                    null,
                    Collections.emptySortedSet(),
                    Collections.emptySortedSet(),
                    FieldSemantics.Origin.MAPPED
                );
                index = new EsIndex(
                    index.name(),
                    index.mapping(),
                    index.indexProperties(),
                    index.originalIndices(),
                    index.concreteIndices(),
                    Map.of("emp_no", empNo)
                );
                resolution = IndexResolution.valid(index);
            }
            resolutions.add(resolution);
        }
        return resolutions;
    }

    /**
     * Two reads of {@code dataset}, with columns {@code id} and {@code name}, under one {@link UnionAll}, analyzed.
     */
    private LogicalPlan analyzeUnionOf(String dataset) {
        assumeTrue("requires dataset-in-FROM support", EsqlCapabilities.Cap.DATASET_IN_FROM_COMMAND.isEnabled());
        Map<String, Object> config = Map.of("format", "csv", ExternalSourceResolver.DATASET_CONTEXT_KEY, Map.of("dataset", dataset));
        ExternalSourceResolution resolution = new ExternalSourceResolution(
            Map.of(
                new ExternalSourceSpec(S3_PATH, config),
                resolvedSourceWith(List.of(datasetColumn("id", LONG, false), datasetColumn("name", KEYWORD, false)))
            )
        );
        LogicalPlan plan = TEST_PARSER.parseQuery("FROM sales")
            .transformUp(
                UnresolvedRelation.class,
                r -> new UnionAll(
                    r.source(),
                    List.of(externalRelation(r.source(), config, dataset), externalRelation(r.source(), config, dataset)),
                    List.of()
                )
            );

        return analyzer().externalSourceResolution(resolution).buildAnalyzer().analyze(plan);
    }

    /**
     * A read of {@code dataset} over {@code schema} that requests {@code metadata}, with its resolution added to {@code sources}.
     */
    private static LogicalPlan datasetRead(
        Map<ExternalSourceSpec, ExternalSourceResolution.ResolvedSource> sources,
        String dataset,
        List<DatasetField> schema,
        List<NamedExpression> metadata
    ) {
        Map<String, Object> config = datasetConfig(dataset);
        sources.put(new ExternalSourceSpec(S3_PATH, config), resolvedSourceWith(schema));
        return new UnresolvedExternalRelation(Source.EMPTY, Literal.keyword(Source.EMPTY, S3_PATH), config, metadata, dataset);
    }

    /**
     * {@code reads} under one {@link UnionAll}, analyzed by {@code testAnalyzer}.
     */
    private static LogicalPlan analyzeUnion(TestAnalyzer testAnalyzer, List<LogicalPlan> reads) {
        LogicalPlan plan = TEST_PARSER.parseQuery("FROM sales")
            .transformUp(UnresolvedRelation.class, r -> new UnionAll(r.source(), reads, List.of()));
        return testAnalyzer.buildAnalyzer().analyze(plan);
    }

    /**
     * What DESCRIBE reports about each column of the analyzed {@code plan}, by column name.
     */
    private static Map<String, ColumnDescription> describe(LogicalPlan plan, Collection<IndexResolution> resolutions) {
        Map<NameId, ColumnDescription> descriptions = ColumnDescription.collect(plan, resolutions, FoldContext.small());
        Map<String, ColumnDescription> byName = new HashMap<>();
        for (Attribute column : plan.output()) {
            byName.put(column.name(), descriptions.get(column.id()));
        }
        return byName;
    }

    private static Map<String, Object> datasetConfig(String dataset) {
        return Map.of("format", "csv", ExternalSourceResolver.DATASET_CONTEXT_KEY, Map.of("dataset", dataset));
    }

    public void testDatasetFieldsAsAttributes() {
        List<DatasetField> fields = List.of(DatasetField.value("id", LONG, false), DatasetField.value("name", KEYWORD, true));

        List<Attribute> first = Analyzer.datasetFieldsAsAttributes(Source.EMPTY, fields);
        List<Attribute> second = Analyzer.datasetFieldsAsAttributes(Source.EMPTY, fields);

        assertThat(first.stream().map(Attribute::name).toList(), equalTo(List.of("id", "name")));
        assertThat(first.stream().map(Attribute::dataType).toList(), equalTo(List.of(LONG, KEYWORD)));
        assertThat(first.get(0).nullable(), equalTo(Nullability.FALSE));
        assertThat(first.get(1).nullable(), equalTo(Nullability.TRUE));
        for (int i = 0; i < first.size(); i++) {
            assertThat(first.get(i), instanceOf(ReferenceAttribute.class));
            assertFalse(first.get(i).synthetic());
            assertNotEquals("each call makes attributes with ids of their own", first.get(i).id(), second.get(i).id());
        }
    }

    /**
     * A value column is the plain reference, whatever its type: the kind decides, not the type.
     */
    public void testDatasetValueColumnIsAPlainReferenceAttribute() {
        Source source = new Source(1, 5, "id");
        for (DatasetField field : List.of(
            DatasetField.value("id", LONG, false),
            DatasetField.value("name", KEYWORD, true),
            DatasetField.value("odd", UNSUPPORTED, true)
        )) {
            ReferenceAttribute attribute = Analyzer.datasetFieldAsAttribute(source, field);
            Nullability nullability = DatasetNestedAttribute.nullability(field);
            assertThat(
                attribute,
                equalTo(new ReferenceAttribute(source, null, field.name(), field.dataType(), nullability, attribute.id(), false))
            );
        }
    }

    /**
     * A list column and a map column carry their fields, and are otherwise the column a value of their type is.
     */
    public void testDatasetListAndMapColumnsCarryTheirFields() {
        DatasetField required = DatasetField.list("required", false, DatasetField.value("e", LONG, true));
        for (DatasetField field : List.of(ANSWERS, TAGS, required)) {
            ReferenceAttribute attribute = Analyzer.datasetFieldAsAttribute(Source.EMPTY, field);
            assertThat(attribute, instanceOf(DatasetNestedAttribute.class));
            assertSame(field, ((DatasetNestedAttribute) attribute).field());
            ReferenceAttribute asValue = Analyzer.datasetFieldAsAttribute(
                Source.EMPTY,
                DatasetField.value(field.name(), UNSUPPORTED, field.nullable())
            );
            assertThat(attribute.name(), equalTo(asValue.name()));
            assertThat(attribute.dataType(), equalTo(asValue.dataType()));
            assertThat(attribute.nullable(), equalTo(asValue.nullable()));
            assertThat(attribute.qualifier(), equalTo(asValue.qualifier()));
            assertThat(attribute.synthetic(), equalTo(asValue.synthetic()));
            assertThat(attribute.toString(), equalTo(asValue.withId(attribute.id()).toString()));
        }
    }

    /**
     * The field is still on the column after the commands that pass a column through, before and after the logical optimizer.
     */
    public void testListColumnKeepsItsFieldThroughPlanning() {
        List<DatasetField> schema = List.of(DatasetField.value("id", LONG, false), ANSWERS, TAGS);
        for (String commands : List.of(
            "",
            " | WHERE id > 1",
            " | SORT id",
            " | LIMIT 5",
            " | KEEP answers",
            " | WHERE id > 1 | SORT id | LIMIT 5 | KEEP answers"
        )) {
            LogicalPlan analyzed = analyzeOverDataset(schema, "FROM sales" + commands);
            assertSame(commands, ANSWERS, fieldOf(analyzed, "answers"));
            assertSame(
                commands,
                ANSWERS,
                fieldOf(new LogicalPlanOptimizer(unboundLogicalOptimizerContext()).optimize(analyzed), "answers")
            );
        }
    }

    /**
     * A renamed column carries its field, which keeps its own name.
     */
    public void testRenamedListColumnKeepsItsField() {
        List<DatasetField> schema = List.of(DatasetField.value("id", LONG, false), ANSWERS);
        LogicalPlan analyzed = analyzeOverDataset(schema, "FROM sales | RENAME answers AS a");
        assertThat(Expressions.names(analyzed.output()), equalTo(List.of("id", "a")));
        assertThat(analyzed.output().get(1).dataType(), equalTo(UNSUPPORTED));
        assertSame(ANSWERS, fieldOf(analyzed, "a"));
        assertSame(ANSWERS, fieldOf(new LogicalPlanOptimizer(unboundLogicalOptimizerContext()).optimize(analyzed), "a"));
    }

    /**
     * {@code EVAL} does not copy a column of type {@code unsupported}, so {@code RENAME} is the only way to name a list anew.
     */
    public void testListColumnIsNotCopiedByEval() {
        VerificationException e = expectThrows(
            VerificationException.class,
            () -> analyzeOverDataset(List.of(ANSWERS), "FROM sales | EVAL a = answers")
        );
        assertThat(
            e.getMessage(),
            containsString("EVAL does not support type [unsupported] as the return data type of expression [answers]")
        );
    }

    /**
     * What {@code MV_EXPAND} outputs is a single element, which is not the list the field describes.
     */
    public void testMvExpandedListColumnDoesNotCarryAField() {
        LogicalPlan plan = analyzeOverDataset(List.of(ANSWERS), "FROM sales | MV_EXPAND answers");
        assertThat(Expressions.names(plan.output()), equalTo(List.of("answers")));
        assertThat(plan.output().get(0).getClass(), equalTo(ReferenceAttribute.class));
    }

    /**
     * A merge does not compare its branches' fields, so its column carries none even when they all read one dataset.
     */
    public void testForkOverOneDatasetDoesNotCarryAField() {
        LogicalPlan plan = analyzeOverDataset(
            List.of(DatasetField.value("id", LONG, false), ANSWERS),
            "FROM sales | FORK (WHERE id > 1) (WHERE id < 1) | KEEP answers"
        );
        assertThat(Expressions.names(plan.output()), equalTo(List.of("answers")));
        assertThat(plan.output().get(0).dataType(), equalTo(UNSUPPORTED));
        assertThat(plan.output().get(0).getClass(), equalTo(ReferenceAttribute.class));
    }

    /**
     * The column a union makes from two datasets carries no field: the two may hold different fields under one name. A list of
     * structs, a nested column where every node knows that type, beside a list of values is an unsupported column, as it is when
     * two files of one dataset disagree so.
     */
    public void testUnionOfDatasetsDoesNotCarryAField() {
        assumeTrue("requires dataset-in-FROM support", EsqlCapabilities.Cap.DATASET_IN_FROM_COMMAND.isEnabled());
        DatasetField otherAnswers = DatasetField.list("answers", true, DatasetField.value("e", LONG, true));
        for (boolean nestedType : new boolean[] { true, false }) {
            Map<ExternalSourceSpec, ExternalSourceResolution.ResolvedSource> sources = new HashMap<>();
            List<LogicalPlan> reads = List.of(
                datasetRead(sources, "sales", List.of(ANSWERS), List.of()),
                datasetRead(sources, "returns", List.of(otherAnswers), List.of())
            );
            TestAnalyzer analyzer = nestedType ? analyzer().minimumTransportVersion(NESTED_TYPE) : withoutTheNestedType(analyzer());
            LogicalPlan plan = analyzeUnion(analyzer.externalSourceResolution(new ExternalSourceResolution(sources)), reads);

            var leaves = new ArrayList<ExternalRelation>();
            plan.forEachDown(ExternalRelation.class, leaves::add);
            assertThat(leaves, hasSize(2));
            assertSame(ANSWERS, ((DatasetNestedAttribute) leaves.get(0).output().get(0)).field());
            boolean nested = nestedType && EsqlCapabilities.Cap.NESTED_EXPAND.isEnabled();
            assertThat(leaves.get(0).output().get(0).dataType(), equalTo(nested ? DataType.NESTED : UNSUPPORTED));
            assertSame(otherAnswers, ((DatasetNestedAttribute) leaves.get(1).output().get(0)).field());

            Attribute merged = plan.output().get(0);
            assertThat(merged.name(), equalTo("answers"));
            assertThat(merged.dataType(), equalTo(UNSUPPORTED));
            assertThat(merged.getClass(), equalTo(ReferenceAttribute.class));
        }
    }

    /** A list of structs beside a value of its name is a column of conflicting types, as it is where a node does not know the type. */
    public void testUnionOfAListOfStructsAndAValueConflicts() {
        assumeTrue("requires dataset-in-FROM support", EsqlCapabilities.Cap.DATASET_IN_FROM_COMMAND.isEnabled());
        for (boolean nestedType : new boolean[] { true, false }) {
            Map<ExternalSourceSpec, ExternalSourceResolution.ResolvedSource> sources = new HashMap<>();
            List<LogicalPlan> reads = List.of(
                datasetRead(sources, "sales", List.of(ANSWERS), List.of()),
                datasetRead(sources, "returns", List.of(DatasetField.value("answers", LONG, true)), List.of())
            );
            TestAnalyzer analyzer = nestedType ? analyzer().minimumTransportVersion(NESTED_TYPE) : withoutTheNestedType(analyzer());
            LogicalPlan plan = analyzeUnion(analyzer.externalSourceResolution(new ExternalSourceResolution(sources)), reads);

            UnsupportedAttribute merged = as(plan.output().get(0), UnsupportedAttribute.class);
            assertThat(merged.unresolvedMessage(), containsString("Column [answers] has conflicting data types in subqueries"));
        }
    }

    /**
     * Where a union has a list of structs beside a column of another type and of its name, the list merges as the unsupported column
     * it is where a node does not know the nested type, so every query reads the merged column as it does there: in the same place,
     * of the same type and, where the types conflict, with the same original types. The other column is a dataset's list of values,
     * map or value, or an index's field of an unsupported type, in either order; beside the index's field the merged column reads as
     * it does there with the list first, whichever comes first. The list is read directly, or as a column of a merge:
     * after a {@code FORK}, or of a union with a dataset without it that a {@code LIMIT} keeps apart.
     */
    public void testUnionOfAListOfStructsAndAnotherColumnIsAsWithoutTheNestedType() {
        assumeTrue("requires dataset-in-FROM support", EsqlCapabilities.Cap.DATASET_IN_FROM_COMMAND.isEnabled());
        for (String other : List.of("list", "map", "value", "index")) {
            for (boolean listFirst : new boolean[] { true, false }) {
                for (String merged : List.of("", "fork", "union")) {
                    for (String tail : List.of(
                        "",
                        "| KEEP id",
                        "| DROP answers",
                        "| WHERE answers IS NULL",
                        "| SORT answers",
                        "| MV_EXPAND answers",
                        "| RENAME answers AS a",
                        "| EVAL x = answers",
                        "| STATS c = COUNT(*) BY answers",
                        "| DEDUP"
                    )) {
                        String query = "FROM sales " + tail;
                        // Without the nested type, the merge takes the first of two unsupported columns, and the index's is unreadable
                        boolean asListFirst = listFirst || (other.equals("index") && EsqlCapabilities.Cap.NESTED_EXPAND.isEnabled());
                        assertThat(
                            other + " list first [" + listFirst + "] merged [" + merged + "] " + query,
                            unionOutcome(true, other, listFirst, merged, query),
                            equalTo(unionOutcome(false, other, asListFirst, merged, query))
                        );
                    }
                }
            }
        }
        assertThat(
            unionOutcome(true, "map", true, "", "FROM sales | WHERE answers IS NULL"),
            equalTo("output [id:ReferenceAttribute:LONG, answers:ReferenceAttribute:UNSUPPORTED, m:ReferenceAttribute:LONG]")
        );
    }

    /**
     * The output of {@code query} over a union of {@link #ANSWERS}, between {@code id} and {@code m}, and the {@code answers} of
     * {@code other}: a dataset's list of values, map or value, or the field of an unsupported type of the index {@code network}. Or
     * the error it fails with. The list is read directly, after a {@code FORK} if {@code merged} is {@code fork}, or in a union with a
     * dataset without it, under a {@code LIMIT}, if it is {@code union}.
     */
    private String unionOutcome(boolean nestedType, String other, boolean listFirst, String merged, String query) {
        Map<ExternalSourceSpec, ExternalSourceResolution.ResolvedSource> sources = new HashMap<>();
        DatasetField id = DatasetField.value("id", LONG, true);
        LogicalPlan read = datasetRead(sources, "sales", List.of(id, ANSWERS, DatasetField.value("m", LONG, true)), List.of());
        LogicalPlan lists = switch (merged) {
            case "" -> read;
            case "fork" -> TEST_PARSER.parseQuery("FROM sales | FORK (WHERE true) (WHERE true) | DROP _fork")
                .transformUp(UnresolvedRelation.class, r -> read);
            case "union" -> {
                LogicalPlan ids = datasetRead(sources, "ids", List.of(id), List.of());
                yield TEST_PARSER.parseQuery("FROM sales | LIMIT 1000")
                    .transformUp(UnresolvedRelation.class, r -> new UnionAll(r.source(), List.of(read, ids), List.of()));
            }
            default -> throw new IllegalArgumentException("unknown merge [" + merged + "]");
        };
        LogicalPlan otherRead = switch (other) {
            case "list" -> datasetRead(
                sources,
                "returns",
                List.of(id, DatasetField.list("answers", true, DatasetField.value("e", LONG, true))),
                List.of()
            );
            case "map" -> datasetRead(sources, "returns", List.of(id, TAGS.withName("answers")), List.of());
            case "value" -> datasetRead(sources, "returns", List.of(id, DatasetField.value("answers", LONG, true)), List.of());
            case "index" -> TEST_PARSER.parseQuery("FROM network | KEEP id, answers");
            default -> throw new IllegalArgumentException("unknown branch [" + other + "]");
        };
        List<LogicalPlan> reads = listFirst ? List.of(lists, otherRead) : List.of(otherRead, lists);
        TestAnalyzer analyzer = nestedType ? analyzer().minimumTransportVersion(NESTED_TYPE) : withoutTheNestedType(analyzer());
        Map<String, EsField> network = Map.of(
            "id",
            new EsField("id", LONG, Map.of(), true, EsField.TimeSeriesFieldType.NONE),
            "answers",
            new UnsupportedEsField("answers", List.of("ip_range"))
        );
        LogicalPlan plan = TEST_PARSER.parseQuery(query)
            .transformUp(UnresolvedRelation.class, r -> new UnionAll(r.source(), reads, List.of()));
        try {
            plan = analyzer.addIndex("network", IndexResolution.valid(EsIndexGenerator.esIndex("network", network)))
                .externalSourceResolution(new ExternalSourceResolution(sources))
                .buildAnalyzer()
                .analyze(plan);
        } catch (VerificationException e) {
            return "error " + e.getMessage();
        }
        return "output " + plan.output().stream().map(a -> {
            String column = a.name() + ":" + a.getClass().getSimpleName() + ":" + a.dataType();
            return a instanceof UnsupportedAttribute ua ? column + ua.originalTypes() : column;
        }).toList();
    }

    private static final DatasetField ANSWERS = DatasetField.list(
        "answers",
        true,
        DatasetField.struct("e", true, Map.of("type", DatasetField.value("type", KEYWORD, true)))
    );
    private static final DatasetField TAGS = DatasetField.map(
        "tags",
        true,
        DatasetField.value("k", KEYWORD, false),
        DatasetField.value("v", LONG, true)
    );

    /** The field carried by the column {@code name} of {@code plan}. */
    private static DatasetField fieldOf(LogicalPlan plan, String name) {
        for (Attribute attribute : plan.output()) {
            if (attribute.name().equals(name)) {
                assertThat(attribute, instanceOf(DatasetNestedAttribute.class));
                return ((DatasetNestedAttribute) attribute).field();
            }
        }
        throw new AssertionError("no column [" + name + "] in " + plan.output());
    }

    /**
     * The attributes carry the given source.
     */
    public void testDatasetFieldsAsAttributesKeepsSource() {
        Source source = new Source(1, 5, "id");

        List<Attribute> attributes = Analyzer.datasetFieldsAsAttributes(source, List.of(DatasetField.value("id", LONG, false)));

        assertThat(attributes, hasSize(1));
        assertThat(attributes.get(0).source(), equalTo(source));
    }

    public void testDatasetFieldsAsAttributesOfNoFields() {
        assertThat(Analyzer.datasetFieldsAsAttributes(Source.EMPTY, List.of()), equalTo(List.of()));
    }

    /** An {@link UnresolvedExternalRelation} on {@link #S3_PATH} under {@code config}, as DatasetRewriter builds one. */
    private static UnresolvedExternalRelation externalRelation(Source source, Map<String, Object> config, String datasetName) {
        return new UnresolvedExternalRelation(source, Literal.keyword(source, S3_PATH), config, List.of(), datasetName);
    }

    /** A resolved source over {@code schema}, with nothing listed: this case is about which schema binds where. */
    private static ExternalSourceResolution.ResolvedSource resolvedSourceWith(List<DatasetField> schema) {
        return new ExternalSourceResolution.ResolvedSource(new ExternalSourceMetadata() {
            @Override
            public String location() {
                return S3_PATH;
            }

            @Override
            public List<DatasetField> schema() {
                return schema;
            }

            @Override
            public String sourceType() {
                return "parquet";
            }
        }, FileList.UNRESOLVED, Map.of());
    }

    /**
     * Returns the {@link ExternalRelation} leaf's output from an analyzed plan. The leaf's output
     * carries every name bound by {@code ResolveExternalRelations}, which is the binding contract
     * under test.
     */
    private static List<Attribute> externalLeafOutput(LogicalPlan analyzed) {
        var leaves = new ArrayList<ExternalRelation>();
        analyzed.forEachDown(ExternalRelation.class, leaves::add);
        assertThat("analyzed plan must contain exactly one ExternalRelation", leaves, hasSize(1));
        return leaves.get(0).output();
    }

    /**
     * Registers a single dataset ({@link #DATASET_NAME} → {@code resource}) in a {@link ProjectMetadata}, parses
     * {@code query}, resolves its IN subqueries into joins as {@link TestAnalyzer#query} does, rewrites
     * {@code FROM <dataset>} into the {@code UnresolvedExternalRelation} that {@code DatasetRewriter} produces in
     * production, and analyzes the result with {@code testAnalyzer}.
     */
    private static LogicalPlan analyzeDataset(TestAnalyzer testAnalyzer, String resource, String query) {
        LogicalPlan rewritten = rewriteDatasetsUnsecured(
            InSubqueryResolver.resolve(TEST_PARSER.parseQuery(query)),
            datasetProject(resource),
            TestIndexNameExpressionResolver.newInstance(),
            // These cases name their datasets exactly, which reaches them at the wildcards_match_datasets default.
            false
        );
        return testAnalyzer.buildAnalyzer().analyze(rewritten);
    }

    /**
     * Like {@link #analyzeDataset} but for expected analysis errors — mirrors {@link TestAnalyzer#error}.
     */
    private static String datasetError(TestAnalyzer testAnalyzer, String resource, String query, Matcher<String> messageMatcher) {
        VerificationException e = expectThrows(VerificationException.class, () -> analyzeDataset(testAnalyzer, resource, query));
        assertThat(e.getMessage(), messageMatcher);
        return e.getMessage();
    }

    /** A single-dataset {@link ProjectMetadata}: {@link #DATASET_NAME} pointing at {@code resource}. */
    private static ProjectMetadata datasetProject(String resource) {
        DataSource dataSource = new DataSource("ds_source", "test", null, Map.of());
        Dataset dataset = new Dataset(DATASET_NAME, new DataSourceReference("ds_source"), resource, null, Map.of(), null);
        return ProjectMetadata.builder(ProjectId.DEFAULT)
            .putCustom(DataSourceMetadata.TYPE, new DataSourceMetadata(Map.of("ds_source", dataSource)))
            .datasets(Map.of(DATASET_NAME, dataset))
            .build();
    }

    /**
     * The analyzer for this class's {@code FROM <dataset>} cases: the resolution is keyed for the relations
     * {@link #datasetProject} rewrites to, which carry the dataset's config. For a relation with no dataset behind it,
     * whose relation carries no config, use {@link #externalCommand()}.
     */
    public static TestAnalyzer external() {
        return analyzer().externalSourceUnresolved(datasetProject(S3_PATH), S3_PATH, employeesSchema());
    }

    /** As {@link #external()}, keyed for the empty config a relation with no dataset behind it carries. */
    public static TestAnalyzer externalCommand() {
        return analyzer().externalSourceUnresolved(S3_PATH, employeesSchema());
    }

    private static TestAnalyzer externalCollision() {
        return analyzer().externalSourceUnresolved(datasetProject(S3_PATH), S3_PATH, collisionSchema());
    }

    private static List<Attribute> collisionSchema() {
        return List.of(
            referenceAttribute("emp_no", LONG),
            referenceAttribute("_id", LONG),
            referenceAttribute(FileMetadataColumns.PATH, KEYWORD),
            referenceAttribute("first_name", KEYWORD)
        );
    }

    private static List<Attribute> employeesSchema() {
        return List.of(
            referenceAttribute("emp_no", LONG),
            referenceAttribute("first_name", KEYWORD),
            referenceAttribute("last_name", KEYWORD),
            referenceAttribute("languages", INTEGER)
        );
    }

    /** Every {@code _file.*} name except {@code _file.record_ref}, which is request-driven and must be named explicitly. */
    private static final String ALL_FILE_METADATA_CLAUSE = "METADATA _file.path, _file.name, _file.directory, _file.size, "
        + "_file.modified";
}

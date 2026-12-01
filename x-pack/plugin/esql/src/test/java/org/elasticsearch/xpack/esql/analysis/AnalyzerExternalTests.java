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
import org.elasticsearch.indices.TestIndexNameExpressionResolver;
import org.elasticsearch.rest.RestStatus;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.TestAnalyzer;
import org.elasticsearch.xpack.esql.VerificationException;
import org.elasticsearch.xpack.esql.action.EsqlCapabilities;
import org.elasticsearch.xpack.esql.analysis.rules.NestedRowChecks;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.ExternalMetadataAttribute;
import org.elasticsearch.xpack.esql.core.expression.FieldAttribute;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.expression.MetadataAttribute;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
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
import org.elasticsearch.xpack.esql.datasources.spi.FileList;
import org.elasticsearch.xpack.esql.datasources.spi.NestedColumns;
import org.elasticsearch.xpack.esql.datasources.spi.NestedColumns.NestedColumn;
import org.elasticsearch.xpack.esql.datasources.spi.StoragePath;
import org.elasticsearch.xpack.esql.expression.function.fulltext.Match;
import org.elasticsearch.xpack.esql.expression.function.fulltext.MatchPhrase;
import org.elasticsearch.xpack.esql.plan.logical.ExternalRelation;
import org.elasticsearch.xpack.esql.plan.logical.Filter;
import org.elasticsearch.xpack.esql.plan.logical.Limit;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.NestedExpand;
import org.elasticsearch.xpack.esql.plan.logical.Project;
import org.elasticsearch.xpack.esql.plan.logical.UnionAll;
import org.elasticsearch.xpack.esql.plan.logical.UnresolvedExternalRelation;
import org.elasticsearch.xpack.esql.plan.logical.UnresolvedRelation;
import org.hamcrest.Matcher;

import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.elasticsearch.xpack.esql.EsqlTestUtils.TEST_PARSER;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.analyzer;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.as;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.externalResolutionFor;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.referenceAttribute;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.rewriteDatasetsUnsecured;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.withDefaultLimitWarning;
import static org.elasticsearch.xpack.esql.core.type.DataType.DATETIME;
import static org.elasticsearch.xpack.esql.core.type.DataType.DENSE_VECTOR;
import static org.elasticsearch.xpack.esql.core.type.DataType.INTEGER;
import static org.elasticsearch.xpack.esql.core.type.DataType.KEYWORD;
import static org.elasticsearch.xpack.esql.core.type.DataType.LONG;
import static org.elasticsearch.xpack.esql.core.type.DataType.UNSUPPORTED;
import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasItem;
import static org.hamcrest.Matchers.hasItems;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.not;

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
     * usual "Unresolved metadata pattern" diagnostic; in snapshot builds it binds normally.
     */
    public void testStandardMetadataTierSnapshotOnly() {
        assumeTrue("requires dataset-in-FROM support", EsqlCapabilities.Cap.DATASET_IN_FROM_COMMAND.isEnabled());

        DataType registered = MetadataAttribute.dataType("_tier");
        boolean snapshotOnly = registered == null;
        String query = "FROM " + DATASET_NAME + " METADATA _tier";

        if (snapshotOnly) {
            datasetError(external(), S3_PATH, query, containsString("Unresolved metadata pattern [_tier]"));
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
            containsString("Unresolved metadata pattern [_bogus]")
        );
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

    public void testMetadataOrdinaryColumnIsUnresolvedPattern() {
        assumeTrue("requires dataset-in-FROM support", EsqlCapabilities.Cap.DATASET_IN_FROM_COMMAND.isEnabled());

        datasetError(
            external(),
            S3_PATH,
            "FROM " + DATASET_NAME + " METADATA emp_no",
            containsString("Unresolved metadata pattern [emp_no]")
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
        List<Attribute> csvSchema = List.of(referenceAttribute("from_csv", INTEGER));
        List<Attribute> tsvSchema = List.of(referenceAttribute("from_tsv", KEYWORD));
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

    public void testNestedExpandBindsElementColumns() {
        assumeNestedExpand();
        NestedExpand expand = nestedExpand(analyzeItems(FROM_DS + " | NESTED_EXPAND items"));
        assertThat(expand.path(), equalTo("items"));
        assertThat(names(expand.expanded()), contains("items.qty", "items.sku"));
        assertThat(expand.expanded().stream().map(Attribute::dataType).toList(), contains(LONG, KEYWORD));
        assertThat(expand.paths(), contains("qty", "sku"));
        for (Attribute attribute : expand.expanded()) {
            assertThat(as(attribute, FieldAttribute.class).parentName(), equalTo("items"));
        }
    }

    public void testNestedExpandReplacesTheListColumn() {
        assumeNestedExpand();
        LogicalPlan plan = analyzeItems(FROM_DS + " | NESTED_EXPAND items");
        assertThat(names(plan.output()), contains("id", "language_code", "items.qty", "items.sku"));
        assertThat(names(externalLeafOutput(plan)), hasItem("items"));
    }

    /** The list stays one of the dataset's columns until it is expanded. */
    public void testListColumnStaysAColumnWithoutExpansion() {
        assumeNestedExpand();
        for (String query : List.of(FROM_DS, FROM_DS + " | KEEP id, items")) {
            Attribute items = analyzeItems(query).output().stream().filter(a -> a.name().equals("items")).findFirst().orElseThrow();
            assertThat(query, items.dataType(), equalTo(UNSUPPORTED));
        }
    }

    public void testUnreadableListRefusedWithItsReason() {
        assumeNestedExpand();
        String reason = "[items] holds a map at [items.tags] inside its elements, which cannot be read";
        TestAnalyzer analyzer = nestedDataset(
            List.of(new NestedColumn("items", Map.of(), reason), hops()),
            List.of(referenceAttribute("id", KEYWORD), referenceAttribute("items", UNSUPPORTED), referenceAttribute("hops", UNSUPPORTED))
        );
        datasetError(analyzer, S3_PATH, FROM_DS + " | NESTED_EXPAND items", containsString("NESTED_EXPAND cannot read [items]: " + reason));
        assertThat(nestedExpand(analyzeDataset(analyzer, S3_PATH, FROM_DS + " | NESTED_EXPAND hops")).path(), equalTo("hops"));
        assertThat(names(analyzeDataset(analyzer, S3_PATH, FROM_DS).output()), hasItem("items"));
    }

    /** Discovery never records a field it cannot read; a record that does is refused rather than read as a column of no type. */
    public void testUnsupportedElementFieldRefused() {
        assumeNestedExpand();
        TestAnalyzer analyzer = nestedDataset(
            List.of(new NestedColumn("items", Map.of("qty", LONG, "span", UNSUPPORTED), null)),
            itemsSchema()
        );
        datasetError(
            analyzer,
            S3_PATH,
            FROM_DS + " | NESTED_EXPAND items",
            containsString("NESTED_EXPAND cannot read [items.span]: its type is not supported")
        );
    }

    public void testListWithoutFieldsRefused() {
        assumeNestedExpand();
        TestAnalyzer analyzer = nestedDataset(List.of(new NestedColumn("items", Map.of(), null)), itemsSchema());
        datasetError(
            analyzer,
            S3_PATH,
            FROM_DS + " | NESTED_EXPAND items",
            containsString("NESTED_EXPAND cannot read [items]: it has no fields that can be read")
        );
    }

    /** A column named like an element field would be replaced by it without a word. */
    public void testColumnNamedLikeAnElementFieldRefused() {
        assumeNestedExpand();
        List<Attribute> schema = new ArrayList<>(itemsSchema());
        schema.add(referenceAttribute("items.qty", LONG));
        datasetError(
            nestedDataset(List.of(items()), schema),
            S3_PATH,
            FROM_DS + " | NESTED_EXPAND items",
            containsString("NESTED_EXPAND cannot use [items]: its field [items.qty] is also a column here")
        );
        datasetError(
            nestedItems(),
            S3_PATH,
            FROM_DS + " | EVAL items.sku = 1 | NESTED_EXPAND items",
            containsString("NESTED_EXPAND cannot use [items]: its field [items.sku] is also a column here")
        );
    }

    public void testUserColumnNamedLikeTheListRefused() {
        assumeNestedExpand();
        for (String query : List.of(
            FROM_DS + " | EVAL items = 1 | NESTED_EXPAND items",
            FROM_DS + " | RENAME id AS items | NESTED_EXPAND items"
        )) {
            datasetError(
                nestedItems(),
                S3_PATH,
                query,
                containsString("NESTED_EXPAND cannot use [items]: a column of that name replaces it here")
            );
        }
    }

    /** A METADATA field of the list's name replaces the list in the relation itself, so there is no list left to expand. */
    public void testMetadataNamedLikeTheListIsNotAList() {
        assumeNestedExpand();
        TestAnalyzer analyzer = nestedDataset(
            List.of(new NestedColumn("_id", Map.of("a", INTEGER), null)),
            List.of(referenceAttribute("id", KEYWORD), referenceAttribute("_id", UNSUPPORTED))
        );
        datasetError(
            analyzer,
            S3_PATH,
            FROM_DS + " METADATA _id | NESTED_EXPAND _id",
            containsString("NESTED_EXPAND requires a mapped nested field, not [_id]")
        );
    }

    public void testKeepOfTheListStillBinds() {
        assumeNestedExpand();
        for (String query : List.of(
            FROM_DS + " | KEEP items, id | NESTED_EXPAND items",
            FROM_DS + " | WHERE language_code > 1 | SORT id | NESTED_EXPAND items",
            FROM_DS + " | LOOKUP JOIN languages_lookup ON language_code | NESTED_EXPAND items"
        )) {
            List<String> output = names(analyzeItems(query).output());
            assertThat(query, output, hasItems("items.qty", "items.sku"));
            assertThat(query, output, not(hasItem("items")));
        }
    }

    /** As for MV_EXPAND, the list must be in the command's input. */
    public void testListDroppedOrRenamedAwayIsUnknown() {
        assumeNestedExpand();
        for (String query : List.of(
            FROM_DS + " | DROP items | NESTED_EXPAND items",
            FROM_DS + " | KEEP id | NESTED_EXPAND items",
            FROM_DS + " | RENAME items AS x | NESTED_EXPAND items"
        )) {
            datasetError(nestedItems(), S3_PATH, query, containsString("Unknown column [items]"));
        }
    }

    public void testRenamedListIsNotAList() {
        assumeNestedExpand();
        datasetError(
            nestedItems(),
            S3_PATH,
            FROM_DS + " | RENAME items AS x | NESTED_EXPAND x",
            containsString("NESTED_EXPAND requires a mapped nested field, not [x]")
        );
    }

    public void testCommandsAfterExpansion() {
        assumeNestedExpand();
        String expand = FROM_DS + " | NESTED_EXPAND items";
        assertThat(names(analyzeItems(expand + " | KEEP items.*").output()), contains("items.qty", "items.sku"));
        assertThat(names(analyzeItems(expand + " | DROP items.qty").output()), contains("id", "language_code", "items.sku"));
        assertThat(
            names(analyzeItems(expand + " | RENAME items.sku AS sku").output()),
            contains("id", "language_code", "items.qty", "sku")
        );
        Attribute items = analyzeItems(expand + " | EVAL items = 1").output()
            .stream()
            .filter(a -> a.name().equals("items"))
            .findFirst()
            .orElseThrow();
        assertThat(items.dataType(), equalTo(INTEGER));
    }

    public void testListIsGoneAfterExpansion() {
        assumeNestedExpand();
        datasetError(nestedItems(), S3_PATH, FROM_DS + " | NESTED_EXPAND items | KEEP items", containsString("Unknown column [items]"));
    }

    /** The same message an index gives. */
    public void testSameListExpandedTwice() {
        assumeNestedExpand();
        datasetError(
            nestedItems(),
            S3_PATH,
            FROM_DS + " | NESTED_EXPAND items | NESTED_EXPAND items",
            containsString("NESTED_EXPAND requires a mapped nested field, not [items]")
        );
    }

    public void testTwoListsExpandInTurn() {
        assumeNestedExpand();
        TestAnalyzer analyzer = nestedDataset(
            List.of(items(), hops()),
            List.of(referenceAttribute("id", KEYWORD), referenceAttribute("items", UNSUPPORTED), referenceAttribute("hops", UNSUPPORTED))
        );
        LogicalPlan plan = analyzeDataset(analyzer, S3_PATH, FROM_DS + " | NESTED_EXPAND items | NESTED_EXPAND hops");
        List<NestedExpand> expands = new ArrayList<>();
        plan.forEachDown(NestedExpand.class, expands::add);
        assertThat(expands.stream().map(NestedExpand::path).toList(), contains("hops", "items"));
        assertThat(names(plan.output()), contains("id", "items.qty", "items.sku", "hops.host"));
    }

    public void testInlineStatsBeforeExpansionRefused() {
        assumeNestedExpand();
        datasetError(
            nestedItems(),
            S3_PATH,
            FROM_DS + " | INLINE STATS m = MAX(language_code) BY id | NESTED_EXPAND items",
            containsString(
                "NESTED_EXPAND reads each row's nested documents, so it cannot follow [INLINE STATS m = MAX(language_code) BY id]"
            )
        );
    }

    public void testNestedAnyOverDatasetRefused() {
        assumeNestedExpand();
        for (String query : List.of(
            FROM_DS + " | WHERE NESTED_ANY(items.qty > 1)",
            FROM_DS + " | WHERE NESTED_ANY(items, items.qty > 1)",
            FROM_DS + " | EVAL b = NESTED_ANY(items.qty > 1)",
            FROM_DS + " | WHERE NESTED_ANY(items.qty > 1) | NESTED_EXPAND items"
        )) {
            datasetError(
                nestedItems(),
                S3_PATH,
                query,
                containsString("NESTED_ANY is not supported over datasets, so it cannot read [items]")
            );
        }
    }

    /** What the analyzer sees with the capability off, since the resolver then strips the record. */
    public void testNothingRecordedBehavesAsMain() {
        assumeNestedExpand();
        datasetError(
            nestedDataset(List.of(), itemsSchema()),
            S3_PATH,
            FROM_DS + " | NESTED_EXPAND items",
            containsString("NESTED_EXPAND requires a mapped nested field, not [items]")
        );
    }

    public void testRejectedAfterAnalysis() {
        assumeNestedExpand();
        for (String query : List.of(
            FROM_DS + " | NESTED_EXPAND items",
            FROM_DS + " | KEEP items, id | NESTED_EXPAND items",
            FROM_DS + " | LOOKUP JOIN languages_lookup ON language_code | NESTED_EXPAND items",
            FROM_DS + " | NESTED_EXPAND items | KEEP items.sku"
        )) {
            LogicalPlan analyzed = analyzeItems(query);
            VerificationException e = expectThrows(VerificationException.class, () -> NestedRowChecks.rejectOverDatasets(analyzed));
            assertThat(query, e.getMessage(), containsString("NESTED_EXPAND is not yet supported over datasets"));
            assertThat(e.status(), equalTo(RestStatus.BAD_REQUEST));
        }
        NestedRowChecks.rejectOverDatasets(analyzeItems(FROM_DS + " | KEEP id"));
    }

    /** DESCRIBE replaces its input with a table during analysis, so the expansion is refused before that. */
    public void testDescribeOfExpansionRefused() {
        assumeNestedExpand();
        datasetError(
            nestedItems(),
            S3_PATH,
            FROM_DS + " | NESTED_EXPAND items | DESCRIBE",
            containsString("NESTED_EXPAND is not yet supported over datasets")
        );
    }

    /** A fork's rows are no one source's, so after one the list is an ordinary column. */
    public void testExpansionAfterForkIsNotAList() {
        assumeNestedExpand();
        datasetError(
            nestedItems(),
            S3_PATH,
            FROM_DS + " | FORK (WHERE true) (WHERE true) | NESTED_EXPAND items",
            containsString("NESTED_EXPAND requires a mapped nested field, not [items]")
        );
    }

    public void testExpansionInsideForkBranchRejected() {
        assumeNestedExpand();
        LogicalPlan analyzed = analyzeItems(FROM_DS + " | FORK (NESTED_EXPAND items) (WHERE true)");
        VerificationException e = expectThrows(VerificationException.class, () -> NestedRowChecks.rejectOverDatasets(analyzed));
        assertThat(e.getMessage(), containsString("NESTED_EXPAND is not yet supported over datasets"));
    }

    public void testStatsBeforeExpansionRefused() {
        assumeNestedExpand();
        datasetError(
            nestedItems(),
            S3_PATH,
            FROM_DS + " | STATS items = COUNT(*) | NESTED_EXPAND items",
            containsString("NESTED_EXPAND reads each row's nested documents, so it cannot follow [STATS items = COUNT(*)]")
        );
    }

    /** A name the record does not hold is left to the index path. */
    public void testNestedAnyOverAnotherNameIsNotRefusedAsADatasetList() {
        assumeNestedExpand();
        String message = datasetError(nestedItems(), S3_PATH, FROM_DS + " | WHERE NESTED_ANY(other.x > 1)", containsString("other.x"));
        assertThat(message, not(containsString("NESTED_ANY is not supported over datasets")));
    }

    /** Only an expansion of a list the dataset records is refused. */
    public void testRejectionIsForTheExpandedListOnly() {
        assumeNestedExpand();
        LogicalPlan analyzed = analyzeItems(FROM_DS + " | KEEP id");
        LogicalPlan notAList = analyzed.transformUp(
            ExternalRelation.class,
            relation -> new NestedExpand(Source.EMPTY, relation, null, "id", List.of(referenceAttribute("id.x", LONG)), List.of("x"))
        );
        NestedRowChecks.rejectOverDatasets(notAList);
    }

    private static final String FROM_DS = "FROM " + DATASET_NAME;

    private static void assumeNestedExpand() {
        assumeTrue("NESTED_EXPAND is snapshot-only", EsqlCapabilities.Cap.NESTED_EXPAND.isEnabled());
    }

    /** Analyzes {@code query} over {@link #nestedItems()}. Public for the Mapper's tests. */
    public static LogicalPlan analyzeItems(String query) {
        return analyzeDataset(nestedItems(), S3_PATH, query);
    }

    /** A dataset of {@code id}, {@code language_code} and a list {@code items} of {@code qty} and {@code sku}. */
    private static TestAnalyzer nestedItems() {
        return nestedDataset(List.of(items()), itemsSchema());
    }

    private static NestedColumn items() {
        return new NestedColumn("items", Map.of("qty", LONG, "sku", KEYWORD), null);
    }

    private static NestedColumn hops() {
        return new NestedColumn("hops", Map.of("host", KEYWORD), null);
    }

    private static List<Attribute> itemsSchema() {
        return List.of(
            referenceAttribute("id", KEYWORD),
            referenceAttribute("language_code", INTEGER),
            referenceAttribute("items", UNSUPPORTED)
        );
    }

    /**
     * An analyzer over {@link #DATASET_NAME} whose resolved source records {@code columns} as its lists of structures, with the
     * languages lookup index, at a version every node of which runs the nested commands.
     */
    private static TestAnalyzer nestedDataset(List<NestedColumn> columns, List<Attribute> schema) {
        Map<String, Object> recorded = NestedColumns.of(columns).writeTo(Map.of());
        ExternalSourceMetadata metadata = new ExternalSourceMetadata() {
            @Override
            public String location() {
                return S3_PATH;
            }

            @Override
            public List<Attribute> schema() {
                return schema;
            }

            @Override
            public String sourceType() {
                return "parquet";
            }

            @Override
            public Map<String, Object> sourceMetadata() {
                return recorded;
            }
        };
        ExternalSourceResolution resolution = externalResolutionFor(
            datasetProject(S3_PATH),
            Map.of(S3_PATH, new ExternalSourceResolution.ResolvedSource(metadata, FileList.UNRESOLVED, Map.of()))
        );
        return analyzer().externalSourceResolution(resolution).addLanguagesLookup().minimumTransportVersion(TransportVersion.current());
    }

    private static NestedExpand nestedExpand(LogicalPlan plan) {
        List<NestedExpand> found = new ArrayList<>();
        plan.forEachDown(NestedExpand.class, found::add);
        assertThat(found, hasSize(1));
        return found.getFirst();
    }

    private static List<String> names(List<Attribute> attributes) {
        return attributes.stream().map(Attribute::name).toList();
    }

    /** An {@link UnresolvedExternalRelation} on {@link #S3_PATH} under {@code config}, as DatasetRewriter builds one. */
    private static UnresolvedExternalRelation externalRelation(Source source, Map<String, Object> config, String datasetName) {
        return new UnresolvedExternalRelation(source, Literal.keyword(source, S3_PATH), config, List.of(), datasetName);
    }

    /** A resolved source over {@code schema}, with nothing listed: this case is about which schema binds where. */
    private static ExternalSourceResolution.ResolvedSource resolvedSourceWith(List<Attribute> schema) {
        return new ExternalSourceResolution.ResolvedSource(new ExternalSourceMetadata() {
            @Override
            public String location() {
                return S3_PATH;
            }

            @Override
            public List<Attribute> schema() {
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
     * {@code query}, rewrites {@code FROM <dataset>} into the {@code UnresolvedExternalRelation} that
     * {@code DatasetRewriter} produces in production, and analyzes the result with {@code testAnalyzer}.
     */
    private static LogicalPlan analyzeDataset(TestAnalyzer testAnalyzer, String resource, String query) {
        LogicalPlan rewritten = rewriteDatasetsUnsecured(
            TEST_PARSER.parseQuery(query),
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

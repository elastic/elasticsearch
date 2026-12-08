/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources;

import org.elasticsearch.ElasticsearchStatusException;
import org.elasticsearch.cluster.metadata.DataSourceReference;
import org.elasticsearch.cluster.metadata.Dataset;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.rest.RestStatus;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.FieldAttribute;
import org.elasticsearch.xpack.esql.core.expression.FoldContext;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.type.EsField;
import org.elasticsearch.xpack.esql.datasources.metadata.DataSource;
import org.elasticsearch.xpack.esql.datasources.metadata.DataSourceSetting;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalSplit;
import org.elasticsearch.xpack.esql.datasources.spi.FileList;
import org.elasticsearch.xpack.esql.datasources.spi.SimpleSourceMetadata;
import org.elasticsearch.xpack.esql.datasources.spi.StoragePath;
import org.elasticsearch.xpack.esql.plan.logical.ExternalRelation;
import org.elasticsearch.xpack.esql.plan.physical.ExchangeSinkExec;
import org.elasticsearch.xpack.esql.plan.physical.ExternalSourceExec;
import org.elasticsearch.xpack.esql.plan.physical.FragmentExec;
import org.elasticsearch.xpack.esql.plan.physical.PhysicalPlan;
import org.elasticsearch.xpack.esql.planner.PlannerSettings;
import org.elasticsearch.xpack.esql.planner.PlannerUtils;
import org.elasticsearch.xpack.esql.plugin.EsqlFlags;

import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.elasticsearch.xpack.esql.EsqlTestUtils.TEST_CFG;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.TEST_SEARCH_STATS;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.nullValue;

/**
 * A node executes the read a plan carries without consulting its own cluster state; the one check it makes is that every
 * split lies within the read's resource. These tests cover that check, alone and through {@link PlannerUtils#localPlan}
 * for both plan shapes a data node receives.
 */
public class SplitContainmentTests extends ESTestCase {

    private static final Source SRC = Source.EMPTY;
    private static final String DATASET = "logs";
    private static final String PARENT = "s3_parent";
    private static final String RESOURCE = "s3://bucket/data/*.parquet";

    /** Splits travel beside the read; with its credentials in hand they may only name the read's own files. */
    public void testSplitOutsideResourceRefused() {
        Read read = read(RESOURCE);

        // Under the resource pattern: accepted, including through a coalesced group.
        List<ExternalSplit> inside = splits("s3://bucket/data/a.parquet", "s3://bucket/data/b.parquet");
        requireCovers(read, inside);
        requireCovers(read, List.of(new CoalescedSplit("parquet", inside)));

        // Outside the prefix: another key in the bucket, another bucket, another store.
        for (String outside : List.of("s3://bucket/secret/x.parquet", "s3://other/data/a.parquet", "gs://bucket/data/a.parquet")) {
            ElasticsearchStatusException e = expectThrows(
                ElasticsearchStatusException.class,
                () -> requireCovers(read, splits("s3://bucket/data/a.parquet", outside))
            );
            assertThat(e.status(), equalTo(RestStatus.BAD_REQUEST));
            assertThat(e.getMessage(), equalTo("external resource [" + RESOURCE + "] does not cover split [" + outside + "]"));
        }
        // Nested inside a coalesced group too.
        List<ExternalSplit> hidden = List.of(
            new CoalescedSplit("parquet", splits("s3://bucket/data/a.parquet", "s3://bucket/secret/x.parquet"))
        );
        ElasticsearchStatusException e = expectThrows(ElasticsearchStatusException.class, () -> requireCovers(read, hidden));
        assertThat(e.getMessage(), containsString("does not cover split [s3://bucket/secret/x.parquet]"));
    }

    /**
     * A resource may list several paths, comma-separated; a split under any one of them is covered. The list is cut the
     * way the listing cuts it, so the comma of a brace group stays inside its glob, and an HTTP resource is one path.
     */
    public void testCommaSeparatedResourceCoversEachSegment() {
        @SuppressWarnings("checkstyle:EmptyJavadoc") // the glob's '/**/' is misread as Javadoc
        String listed = "s3://bucket/a/**/*.parquet, s3://bucket/b/x.{parquet,orc}";
        Read read = read(listed);

        requireCovers(read, splits("s3://bucket/a/2024/f.parquet", "s3://bucket/b/x.parquet"));

        ElasticsearchStatusException e = expectThrows(
            ElasticsearchStatusException.class,
            () -> requireCovers(read, splits("s3://bucket/a/f.parquet", "s3://bucket/c/f.parquet"))
        );
        assertThat(e.getMessage(), containsString("does not cover split [s3://bucket/c/f.parquet]"));

        assertTrue(isWithin("http://host/a,b.csv", StoragePath.of("http://host/a,b.csv")));
    }

    /** Only file-backed splits carry a path to check; any other split shape is refused for a dataset read. */
    public void testNonFileSplitRefused() {
        ExternalSplit opaque = new ExternalSplit() {
            @Override
            public String sourceType() {
                return "parquet";
            }

            @Override
            public String getWriteableName() {
                return "opaque";
            }

            @Override
            public void writeTo(StreamOutput out) {}
        };

        ElasticsearchStatusException e = expectThrows(
            ElasticsearchStatusException.class,
            () -> requireCovers(read(RESOURCE), List.of(opaque))
        );
        assertThat(e.getMessage(), containsString("external resource [" + RESOURCE + "] does not cover split ["));
    }

    /** A source planned straight from a path, not from a dataset, carries no dataset context and reads its own splits. */
    public void testReadWithoutDatasetContextIsNotChecked() {
        SplitContainment.requireCovers(RESOURCE, Map.of("format", "parquet"), splits("s3://other/x.parquet"));
    }

    /** A resource the path parser rejects cannot cover anything. */
    public void testUnparsableResourceRefused() {
        ElasticsearchStatusException e = expectThrows(
            ElasticsearchStatusException.class,
            () -> requireCovers(read("no-scheme-here"), splits("s3://bucket/data/a.parquet"))
        );
        assertThat(e.status(), equalTo(RestStatus.BAD_REQUEST));
        assertThat(e.getMessage(), equalTo("external resource [no-scheme-here] cannot be parsed"));
        assertThat("the parser's message quotes the raw resource", e.getCause(), nullValue());
    }

    /** A refusal names the resource and split without the password or the presigned signature an HTTP URL can carry. */
    public void testRefusalRedactsHttpCredentials() {
        Read read = read("https://user:secret@host/export.csv?X-Amz-Signature=sig");
        ElasticsearchStatusException e = expectThrows(
            ElasticsearchStatusException.class,
            () -> requireCovers(read, splits("https://user:secret@host/other.csv?X-Amz-Signature=sig"))
        );
        assertThat(e.getMessage(), equalTo("external resource [https://host/export.csv] does not cover split [https://host/other.csv]"));
    }

    /** What "within the resource" admits, store by store. */
    public void testIsWithin() {
        // Azure's Hadoop form keeps the container in user-info: another container on the same account is another store.
        StoragePath azure = StoragePath.of("wasbs://logs@acct.blob.core.windows.net/data/*.parquet");
        assertTrue(isWithin("wasbs://logs@acct.blob.core.windows.net/data/x.parquet", azure));
        assertFalse(isWithin("wasbs://secrets@acct.blob.core.windows.net/data/x.parquet", azure));
        assertFalse(isWithin("wasbs://acct.blob.core.windows.net/data/x.parquet", azure));

        // A parent segment steps out of a directory while still starting with it. Against a glob the matcher already
        // refuses it, since `*` cannot cross `/`; against a directory resource only the parent-segment guard does.
        StoragePath local = StoragePath.of("file:///srv/data/*.csv");
        assertTrue(isWithin("file:///srv/data/a.csv", local));
        assertFalse(isWithin("file:///srv/data/../private/a.csv", local));
        assertFalse(isWithin("file:///srv/data/../private/a.csv", StoragePath.of("file:///srv/data/")));

        // A single object admits only itself; a directory admits everything under it.
        assertTrue(isWithin("s3://bucket/data/file.parquet", StoragePath.of("s3://bucket/data/file.parquet")));
        assertFalse(isWithin("s3://bucket/data/file.parquet.bak", StoragePath.of("s3://bucket/data/file.parquet")));
        assertTrue(isWithin("s3://bucket/data/2024/a.parquet", StoragePath.of("s3://bucket/data/")));
        assertFalse(isWithin("s3://bucket/other/a.parquet", StoragePath.of("s3://bucket/data/")));

        StoragePath http = StoragePath.of("https://host/export.csv?table=public");
        assertTrue(isWithin("https://host/export.csv?table=public", http));
        assertFalse(isWithin("https://host/export.csv?table=secrets", http));

        // A glob admits only paths that match its full pattern, including when the first segment contains a wildcard.
        assertTrue(isWithin("s3://bucket/data/2024/a.parquet", StoragePath.of("s3://bucket/data/*/*.parquet")));
        assertFalse(isWithin("s3://bucket/data/2024/a.csv", StoragePath.of("s3://bucket/data/*/*.parquet")));
        assertTrue(isWithin("s3://bucket/data-a.parquet", StoragePath.of("s3://bucket/data*.parquet")));
        assertFalse(isWithin("s3://bucket/secret/x.parquet", StoragePath.of("s3://bucket/data*.parquet")));
        assertFalse(isWithin("s3://bucket/data-a.csv", StoragePath.of("s3://bucket/data*.parquet")));
        assertFalse(isWithin("s3://bucket/dataset/a.parquet", StoragePath.of("s3://bucket/data*")));

        // Scheme and host compare case-insensitively; another port is another store.
        assertTrue(isWithin("S3://BUCKET/data/a.parquet", StoragePath.of("s3://bucket/data/*.parquet")));
        assertFalse(isWithin("http://host:9001/data/a.csv", StoragePath.of("http://host:9000/data/*.csv")));
    }

    /** The coordinator ships this shape when it distributes discovered splits: no fragment, the exec sits under the sink. */
    public void testLocalPlanChecksBareExec() {
        ExternalSourceExec exec = exec(read(RESOURCE)).withSplits(splits("s3://bucket/data/a.parquet"));
        ExchangeSinkExec sink = new ExchangeSinkExec(SRC, exec.output(), false, exec);

        ExternalSourceExec planned = findExec(localPlan(sink, List.of(), true));
        assertThat(planned.sourcePath(), equalTo(exec.sourcePath()));
        assertThat(planned.config(), equalTo(exec.config()));

        ExternalSourceExec outside = exec.withSplits(splits("s3://bucket/secret/x.parquet"));
        ExchangeSinkExec outsideSink = new ExchangeSinkExec(SRC, outside.output(), false, outside);
        expectThrows(ElasticsearchStatusException.class, () -> localPlan(outsideSink, List.of(), true));
        // Unchecked when the caller does not ask for it (tests that plan bare execs, the non-production entries).
        localPlan(outsideSink, List.of(), false);
    }

    /** The other shape: the logical relation inside a fragment, expanded by the local mapper on this node. */
    public void testLocalPlanChecksFragmentRelation() {
        Read read = read(RESOURCE);
        ExternalRelation relation = relation(read);
        ExchangeSinkExec sink = new ExchangeSinkExec(SRC, relation.output(), false, new FragmentExec(relation));

        List<ExternalSplit> inside = splits("s3://bucket/data/b.parquet");
        ExternalSourceExec planned = findExec(localPlan(sink, inside, true));
        assertThat(planned.sourcePath(), equalTo(read.resource()));
        assertThat(planned.config(), equalTo(read.config()));
        assertThat(planned.splits(), equalTo(inside));

        expectThrows(ElasticsearchStatusException.class, () -> localPlan(sink, splits("s3://bucket/secret/x.parquet"), true));
    }

    private static boolean isWithin(String path, StoragePath resource) {
        return SplitContainment.isWithin(StoragePath.of(path), resource);
    }

    private static PhysicalPlan localPlan(PhysicalPlan plan, List<ExternalSplit> nodeSplits, boolean checkSplitContainment) {
        return PlannerUtils.localPlan(
            PlannerSettings.DEFAULTS,
            new EsqlFlags(true),
            TEST_CFG,
            FoldContext.small(),
            plan,
            TEST_SEARCH_STATS,
            null,
            nodeSplits,
            null,
            checkSplitContainment
        );
    }

    private static ExternalSourceExec findExec(PhysicalPlan plan) {
        List<ExternalSourceExec> execs = plan.collect(ExternalSourceExec.class);
        assertThat(execs.size(), equalTo(1));
        return execs.get(0);
    }

    private static List<Attribute> output() {
        return List.of(new FieldAttribute(SRC, "a", new EsField("a", DataType.INTEGER, Map.of(), true, EsField.TimeSeriesFieldType.NONE)));
    }

    /** The resource and config of a dataset read of {@code resource}, as the coordinator plans it. */
    private record Read(String resource, Map<String, Object> config) {}

    private static Read read(String resource) {
        return new Read(resource, DatasetRewriter.datasetConfig(dataSource(Map.of("auth", "anonymous")), dataset(resource)));
    }

    private static void requireCovers(Read read, List<? extends ExternalSplit> splits) {
        SplitContainment.requireCovers(read.resource(), read.config(), splits);
    }

    private static ExternalSourceExec exec(Read read) {
        return new ExternalSourceExec(SRC, read.resource(), "parquet", output(), read.config(), Map.of(), null, 10).withDatasetName(
            DATASET
        );
    }

    private static ExternalRelation relation(Read read) {
        List<Attribute> output = output();
        SimpleSourceMetadata metadata = new SimpleSourceMetadata(output, "parquet", read.resource(), null, null, Map.of(), read.config());
        return new ExternalRelation(SRC, read.resource(), metadata, output, FileList.UNRESOLVED, Map.of(), DATASET);
    }

    private static List<ExternalSplit> splits(String... paths) {
        return Arrays.stream(paths)
            .map(p -> (ExternalSplit) new FileSplit("parquet", StoragePath.of(p), 0, 1024, "parquet", Map.of(), Map.of()))
            .toList();
    }

    private static DataSource dataSource(Map<String, String> settings) {
        Map<String, DataSourceSetting> typed = new HashMap<>();
        settings.forEach((k, v) -> typed.put(k, new DataSourceSetting(v, false)));
        return new DataSource(PARENT, "s3", null, typed);
    }

    private static Dataset dataset(String resource) {
        return new Dataset(DATASET, new DataSourceReference(PARENT), resource, null, Map.of("format", "parquet"));
    }
}

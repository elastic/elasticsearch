/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources;

import org.elasticsearch.ElasticsearchException;
import org.elasticsearch.ElasticsearchStatusException;
import org.elasticsearch.ExceptionsHelper;
import org.elasticsearch.TransportVersion;
import org.elasticsearch.action.support.PlainActionFuture;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.rest.RestStatus;
import org.elasticsearch.tasks.TaskCancelledException;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.FieldAttribute;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.type.EsField;
import org.elasticsearch.xpack.esql.datasources.cache.ExternalSourceCacheService;
import org.elasticsearch.xpack.esql.datasources.glob.GlobExpander;
import org.elasticsearch.xpack.esql.datasources.glob.PlanningMemory;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalClientException;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalException.Condition;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalSourceFactory;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalUnavailableException;
import org.elasticsearch.xpack.esql.datasources.spi.FileList;
import org.elasticsearch.xpack.esql.datasources.spi.SourceMetadata;
import org.elasticsearch.xpack.esql.datasources.spi.SplitDiscoveryResult;
import org.elasticsearch.xpack.esql.datasources.spi.SplitProvider;
import org.elasticsearch.xpack.esql.datasources.spi.StoragePath;
import org.elasticsearch.xpack.esql.datasources.spi.StorageProviderFactory;
import org.elasticsearch.xpack.esql.plan.physical.ExternalSourceExec;
import org.elasticsearch.xpack.esql.plan.physical.PhysicalPlan;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.not;

public class SplitDiscoveryPhaseErrorTests extends ESTestCase {

    private static final Source SRC = Source.EMPTY;

    public void testUncheckedIOExceptionIsClientErrorWithContext() {
        ExternalSourceExec exec = createExternalSourceExec("s3://bucket/data/*.parquet", "parquet");
        SplitProvider failingProvider = ctx -> { throw new UncheckedIOException(new IOException("connection reset by peer")); };

        ExternalClientException e = expectThrows(
            ExternalClientException.class,
            () -> SplitDiscoveryPhase.resolveExternalSplits(exec, Map.of("parquet", testFactory(failingProvider)))
        );

        assertEquals(RestStatus.BAD_REQUEST, e.status());
        assertThat(e.getMessage(), containsString("*.parquet"));
        assertThat(e.getMessage(), containsString("parquet"));
        assertNull("the storage failure must not be chained to prevent caused_by leaks", e.getCause());
        assertThat(e.getMessage(), containsString("connection reset by peer"));
        assertThat(e.getMessage(), not(containsString("bucket")));
    }

    public void testRuntimeExceptionWrappedWithContext() {
        ExternalSourceExec exec = createExternalSourceExec("gcs://bucket/files/*.csv", "csv");
        SplitProvider failingProvider = ctx -> { throw new RuntimeException("unexpected error"); };

        ElasticsearchException e = expectThrows(
            ElasticsearchException.class,
            () -> SplitDiscoveryPhase.resolveExternalSplits(exec, Map.of("csv", testFactory(failingProvider)))
        );

        assertThat(e.getMessage(), containsString("*.csv"));
        assertThat(e.getMessage(), containsString("csv"));
        assertThat(e.getMessage(), containsString("unexpected error"));
        assertNull("an unchecked failure may come from a storage client, so it must not reach caused_by", e.getCause());
    }

    /**
     * No {@code classify} runs after split discovery, so an unchecked failure whose message names the storage
     * location must be reduced here, or the location reaches the user.
     */
    public void testRuntimeExceptionNamingTheLocationIsReducedToItsType() {
        ExternalSourceExec exec = createExternalSourceExec("s3://bucket/files/*.csv", "csv");
        SplitProvider failingProvider = ctx -> { throw new IllegalStateException("Unable to list s3://bucket/files/"); };

        ElasticsearchException e = expectThrows(
            ElasticsearchException.class,
            () -> SplitDiscoveryPhase.resolveExternalSplits(exec, Map.of("csv", testFactory(failingProvider)))
        );

        assertThat(e.getMessage(), containsString("IllegalStateException"));
        assertThat(e.getMessage(), not(containsString("bucket")));
        assertNull(e.getCause());
    }

    public void testExternalExceptionIsDetachedFromItsCause() {
        ExternalSourceExec exec = createExternalSourceExec("s3://bucket/data/*.parquet", "parquet");
        ExternalClientException original = new ExternalClientException(
            Condition.OBJECT_NOT_FOUND,
            StoragePath.NONE,
            "a.parquet",
            "",
            new IOException("The specified key does not exist: s3://bucket/data/a.parquet")
        );
        SplitProvider failingProvider = ctx -> { throw original; };

        ExternalClientException e = expectThrows(
            ExternalClientException.class,
            () -> SplitDiscoveryPhase.resolveExternalSplits(exec, Map.of("parquet", testFactory(failingProvider)))
        );

        assertEquals(RestStatus.BAD_REQUEST, e.status());
        assertEquals(original.getMessage(), e.getMessage());
        assertNull("the storage client's cause names the bucket and key", e.getCause());
    }

    /**
     * A user-caused failure keeps its 400. Everything that is not an {@link ElasticsearchException} used to be
     * wrapped in a bare one, which maps to 500 -- so converting a config parser to {@link IllegalArgumentException}
     * bought nothing on the only query path that reaches it: the status was thrown away one frame up. The wrap now
     * preserves the type while still adding the source path and format, so the parser conversions are not cosmetic.
     */
    public void testIllegalArgumentExceptionKeepsClientStatusAndGainsContext() {
        ExternalSourceExec exec = createExternalSourceExec("s3://bucket/data/*.csv", "csv");
        IllegalArgumentException original = new IllegalArgumentException("Invalid value for [target_split_size]: [0b]; must be positive");
        SplitProvider failingProvider = ctx -> { throw original; };

        IllegalArgumentException e = expectThrows(
            IllegalArgumentException.class,
            () -> SplitDiscoveryPhase.resolveExternalSplits(exec, Map.of("csv", testFactory(failingProvider)))
        );

        assertEquals("a user-caused split-discovery failure is a client error", RestStatus.BAD_REQUEST, ExceptionsHelper.status(e));
        assertThat(e.getMessage(), containsString("*.csv"));
        assertThat(e.getMessage(), containsString("csv"));
        assertThat(e.getMessage(), containsString("[target_split_size]: [0b]; must be positive"));
        assertNull("the original failure is logged, not chained", e.getCause());
    }

    /**
     * The escape, not the throw. {@link #testIllegalArgumentExceptionKeepsClientStatusAndGainsContext} hands the
     * phase a hand-built {@link IllegalArgumentException}, so it pins the wrap and nothing more: it stays green no
     * matter what {@code FileSplitProvider} actually throws. This runs the real provider over a real one-file list
     * with a real bad {@code target_split_size}, so it fails the moment the parser goes back to throwing a
     * {@code QlIllegalArgumentException} -- which the {@code catch (ElasticsearchException)} arm above rethrows
     * untouched, losing both the 400 and the source-path context this asserts.
     */
    public void testRealSplitProviderRejectsTargetSplitSizeAsClientErrorThroughThePhase() {
        assertDatasetKeyRejectedAsClientError(FileSplitProvider.CONFIG_TARGET_SPLIT_SIZE, "0b");
    }

    public void testRealSplitProviderRejectsSplitProbeWindowAsClientErrorThroughThePhase() {
        assertDatasetKeyRejectedAsClientError(FileSplitProvider.CONFIG_SPLIT_PROBE_WINDOW, "0b");
    }

    /** A count takes no unit suffix, so a byte size is as invalid here as a non-number is. */
    public void testRealSplitProviderRejectsMaxSplitProbesAsClientErrorThroughThePhase() {
        assertDatasetKeyRejectedAsClientError(FileSplitProvider.CONFIG_MAX_SPLIT_PROBES, randomFrom("0", "-1", "1mb", "many"));
    }

    public void testRealSplitProviderRejectsMaxSplitProbesAboveItsCeiling() {
        assertDatasetKeyRejectedAsClientError(
            FileSplitProvider.CONFIG_MAX_SPLIT_PROBES,
            Integer.toString(FileSplitProvider.MAX_SPLIT_PROBES_CEILING + 1)
        );
    }

    /**
     * Two values that each pass their own parser and together ask for more reads than a query may spend. Neither
     * key can see the other, so this is what pins that the pair is checked at all rather than only the parts.
     */
    public void testRealSplitProviderRejectsAProbeBudgetOverTheCeiling() {
        long overTheBudget = 2 * FileSplitProvider.MAX_PROBE_BUDGET_BYTES;
        int probes = 2 * FileSplitProvider.DEFAULT_MAX_SPLIT_PROBES;
        assertDatasetKeysRejectedAsClientError(
            Map.of(
                FileSplitProvider.CONFIG_MAX_SPLIT_PROBES,
                Integer.toString(probes),
                FileSplitProvider.CONFIG_SPLIT_PROBE_WINDOW,
                (overTheBudget / probes) + "b"
            ),
            FileSplitProvider.CONFIG_SPLIT_PROBE_WINDOW
        );
    }

    private static void assertDatasetKeyRejectedAsClientError(String key, String value) {
        assertDatasetKeysRejectedAsClientError(Map.of(key, value), key);
    }

    /**
     * @param namedInMessage the key the rejection has to name, which for a whole-config failure is whichever of
     *                       them the message leads with
     */
    private static void assertDatasetKeysRejectedAsClientError(Map<String, Object> config, String namedInMessage) {
        StorageEntry file = new StorageEntry(StoragePath.of("s3://bucket/data/events.ndjson"), 3000, Instant.EPOCH);
        ExternalSourceExec exec = new ExternalSourceExec(
            SRC,
            "s3://bucket/data/*.ndjson",
            "ndjson",
            List.of(fieldAttr("id", DataType.LONG)),
            config,
            Map.of(),
            null,
            null
        ).withFileList(GlobExpander.fileListOf(List.of(file), "s3://bucket/data/*.ndjson"));

        IllegalArgumentException e = expectThrows(
            IllegalArgumentException.class,
            () -> SplitDiscoveryPhase.resolveExternalSplits(exec, Map.of("ndjson", testFactory(new FileSplitProvider())))
        );

        assertEquals(
            "an invalid [" + namedInMessage + "] is the user's mistake, not ours",
            RestStatus.BAD_REQUEST,
            ExceptionsHelper.status(e)
        );
        assertThat(e.getMessage(), containsString("*.ndjson"));
        assertThat(e.getMessage(), containsString(namedInMessage));
        assertNull(e.getCause());
    }

    public void testElasticsearchExceptionNotDoubleWrapped() {
        ExternalSourceExec exec = createExternalSourceExec("s3://bucket/data/*.parquet", "parquet");
        ElasticsearchException original = new ElasticsearchException("already wrapped");
        SplitProvider failingProvider = ctx -> { throw original; };

        ElasticsearchException e = expectThrows(
            ElasticsearchException.class,
            () -> SplitDiscoveryPhase.resolveExternalSplits(exec, Map.of("parquet", testFactory(failingProvider)))
        );

        assertSame(original, e);
    }

    public void testUnavailableExceptionKeepsServiceUnavailableStatus() {
        ExternalSourceExec exec = createExternalSourceExec("s3://bucket/data/*.parquet", "parquet");
        ExternalUnavailableException original = new ExternalUnavailableException(
            Condition.STORE_THROTTLED,
            StoragePath.NONE,
            "",
            "",
            true,
            0L
        );
        SplitProvider failingProvider = ctx -> { throw original; };

        ExternalUnavailableException e = expectThrows(
            ExternalUnavailableException.class,
            () -> SplitDiscoveryPhase.resolveExternalSplits(exec, Map.of("parquet", testFactory(failingProvider)))
        );

        assertEquals(RestStatus.SERVICE_UNAVAILABLE, e.status());
        assertTrue(e.throttling());
    }

    public void testPermissionErrorIncludesSourcePath() {
        ExternalSourceExec exec = createExternalSourceExec("s3://secure-bucket/private/*.parquet", "parquet");
        SplitProvider failingProvider = ctx -> { throw new SecurityException("Access Denied (403)"); };

        ElasticsearchException e = expectThrows(
            ElasticsearchException.class,
            () -> SplitDiscoveryPhase.resolveExternalSplits(exec, Map.of("parquet", testFactory(failingProvider)))
        );

        assertThat(e.getMessage(), containsString("*.parquet"));
        assertThat(e.getMessage(), containsString("Access Denied (403)"));
        assertNull(e.getCause());
    }

    public void testSuccessfulDiscoveryUnaffected() {
        ExternalSourceExec exec = createExternalSourceExec("s3://bucket/data/*.parquet", "parquet");
        SplitProvider okProvider = ctx -> SplitDiscoveryResult.EMPTY;

        PhysicalPlan result = SplitDiscoveryPhase.resolveExternalSplits(exec, Map.of("parquet", testFactory(okProvider)));

        assertTrue(result instanceof ExternalSourceExec);
        assertTrue(((ExternalSourceExec) result).splits().isEmpty());
    }

    /**
     * A storage client's message relays what the remote said: an IAM denial names the principal and the resource. It
     * names no URI or host, so only its origin can keep it out of the response.
     */
    public void testStorageClientMessageIsWithheldFromAnIllegalArgument() {
        ExternalSourceExec exec = createExternalSourceExec("s3://bucket/data/*.csv", "csv");
        IllegalArgumentException original = new IllegalArgumentException(
            "User: arn:aws:sts::123456789012:assumed-role/reader/session is not authorized to perform: s3:ListBucket"
        );
        original.setStackTrace(
            new StackTraceElement[] { new StackTraceElement("software.amazon.awssdk.core.exception.SdkClientException", "create", null, 1) }
        );
        SplitProvider failingProvider = ctx -> { throw original; };

        IllegalArgumentException e = expectThrows(
            IllegalArgumentException.class,
            () -> SplitDiscoveryPhase.resolveExternalSplits(exec, Map.of("csv", testFactory(failingProvider)))
        );

        assertEquals(RestStatus.BAD_REQUEST, ExceptionsHelper.status(e));
        assertThat(e.getMessage(), containsString("*.csv"));
        assertThat(e.getMessage(), not(containsString("arn:aws")));
        assertNull(e.getCause());
    }

    /** A format library's message describes the file, so it still reaches the user. */
    public void testFormatLibraryMessageIsForwarded() {
        ExternalSourceExec exec = createExternalSourceExec("s3://bucket/data/*.parquet", "parquet");
        String magic = "file is not a Parquet file. Expected magic number at tail, but found [1, 2, 3, 4]";
        IllegalArgumentException original = new IllegalArgumentException(magic);
        original.setStackTrace(
            new StackTraceElement[] { new StackTraceElement("org.apache.parquet.hadoop.ParquetFileReader", "readFooter", null, 1) }
        );
        SplitProvider failingProvider = ctx -> { throw original; };

        IllegalArgumentException e = expectThrows(
            IllegalArgumentException.class,
            () -> SplitDiscoveryPhase.resolveExternalSplits(exec, Map.of("parquet", testFactory(failingProvider)))
        );

        assertThat(e.getMessage(), containsString(magic));
    }

    /** An {@link ElasticsearchException} that is not an external one is rendered with its cause too, so it is detached. */
    public void testForeignElasticsearchExceptionIsDetachedFromItsCause() {
        ExternalSourceExec exec = createExternalSourceExec("s3://bucket/data/*.parquet", "parquet");
        ElasticsearchStatusException original = new ElasticsearchStatusException(
            "listing refused",
            RestStatus.FORBIDDEN,
            new IOException("GET s3://bucket/data/ failed")
        );
        SplitProvider failingProvider = ctx -> { throw original; };

        ElasticsearchException e = expectThrows(
            ElasticsearchException.class,
            () -> SplitDiscoveryPhase.resolveExternalSplits(exec, Map.of("parquet", testFactory(failingProvider)))
        );

        assertEquals(RestStatus.FORBIDDEN, e.status());
        assertEquals("listing refused", e.getMessage());
        assertNull(e.getCause());
    }

    /** The result carries no cause, so query failure ranking would not find a cancellation left wrapped. */
    public void testWrappedCancellationIsReportedAsTheCancellation() {
        ExternalSourceExec exec = createExternalSourceExec("s3://bucket/data/*.parquet", "parquet");
        SplitProvider failingProvider = ctx -> { throw new CompletionException(new TaskCancelledException("cancelled")); };

        TaskCancelledException e = expectThrows(
            TaskCancelledException.class,
            () -> SplitDiscoveryPhase.resolveExternalSplits(exec, Map.of("parquet", testFactory(failingProvider)))
        );

        assertNull(e.getCause());
    }

    /**
     * P3 pin: when the async paged-discovery cache probe fails while acquiring a storage provider, the
     * exception runs on the discovery executor and reaches {@link SplitDiscoveryPhase}'s source-specific
     * listener failure wrapper rather than escaping synchronously on the caller ({@code SEARCH}) thread.
     */
    public void testAsyncCacheProbeFailureReachesSourceSpecificWrapper() throws Exception {
        String path = "s3://secret-bucket/data/*.parquet";
        FileList truncated = GlobExpander.truncatedFileListOf(
            List.of(new StorageEntry(StoragePath.of("s3://secret-bucket/data/part-0.parquet"), 10, Instant.EPOCH)),
            path
        );
        ExternalSourceExec exec = new ExternalSourceExec(
            SRC,
            path,
            "parquet",
            List.of(fieldAttr("id", DataType.LONG)),
            Map.of("schema_resolution", "first_file_wins"),
            Map.of(),
            null,
            null
        ).withFileList(truncated);

        Settings cacheSettings = Settings.builder()
            .put("esql.external.cache.enabled", true)
            .put("esql.external.cache.size", "10mb")
            .put("esql.external.cache.listing.ttl", "5m")
            .build();
        Thread callerThread = Thread.currentThread();
        ExecutorService io = Executors.newSingleThreadExecutor();
        try (
            ExternalSourceCacheService cache = new ExternalSourceCacheService(cacheSettings);
            StorageProviderRegistry reg = new StorageProviderRegistry(Settings.EMPTY)
        ) {
            reg.registerFactory("s3", StorageProviderFactory.noConfigKeys(() -> {
                assertNotSame("provider probe must not run on caller thread", callerThread, Thread.currentThread());
                throw new IllegalStateException("Unable to build client for s3://secret-bucket/data/");
            }));
            DatasetListingService ls = new DatasetListingService(cacheSettings, cache, null, null, null);
            FileSplitProvider fsp = new FileSplitProvider(
                FileSplitProvider.DEFAULT_TARGET_SPLIT_SIZE,
                new DecompressionCodecRegistry(),
                reg,
                null,
                Settings.EMPTY,
                null,
                ls,
                null,
                null
            );

            PlainActionFuture<SplitDiscoveryPhase.Result> future = new PlainActionFuture<>();
            SplitDiscoveryPhase.resolveExternalSplitsWithStatsAsync(
                exec,
                Map.of("parquet", testFactory(fsp)),
                1024,
                () -> false,
                List.of(),
                5,
                PlanningMemory.NONE,
                1,
                TransportVersion.current(),
                true,
                true,
                io,
                future
            );

            ElasticsearchException e = expectThrows(ElasticsearchException.class, () -> future.actionGet(10, TimeUnit.SECONDS));
            assertThat(e.getMessage(), containsString("*.parquet"));
            assertThat(e.getMessage(), containsString("parquet"));
            assertThat(e.getMessage(), containsString("IllegalStateException"));
            assertThat(e.getMessage(), not(containsString("secret-bucket")));
            assertNull(e.getCause());
        } finally {
            terminate(io);
        }
    }

    // -- helpers --

    private static ExternalSourceExec createExternalSourceExec(String sourcePath, String sourceType) {
        List<Attribute> attrs = List.of(fieldAttr("id", DataType.LONG));
        return new ExternalSourceExec(SRC, sourcePath, sourceType, attrs, Map.of(), Map.of(), null, null).withFileList(FileList.UNRESOLVED);
    }

    private static Attribute fieldAttr(String name, DataType type) {
        return new FieldAttribute(SRC, name, new EsField(name, type, Map.of(), false, EsField.TimeSeriesFieldType.NONE));
    }

    private static ExternalSourceFactory testFactory(SplitProvider provider) {
        return new ExternalSourceFactory() {

            @Override
            public void validateConfig(String location, Map<String, Object> config) {
                throw new UnsupportedOperationException("test stub does not implement validation");
            }

            @Override
            public String type() {
                return "test";
            }

            @Override
            public boolean canHandle(String location) {
                return true;
            }

            @Override
            public SourceMetadata resolveMetadata(String location, Map<String, Object> config) {
                return null;
            }

            @Override
            public SplitProvider splitProvider() {
                return provider;
            }
        };
    }
}

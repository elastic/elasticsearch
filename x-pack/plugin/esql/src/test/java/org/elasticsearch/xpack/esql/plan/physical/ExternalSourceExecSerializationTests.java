/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.plan.physical;

import org.elasticsearch.TransportVersion;
import org.elasticsearch.test.TransportVersionUtils;
import org.elasticsearch.xpack.encryption.spi.EncryptedData;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.datasources.DeclaredReadSpec;
import org.elasticsearch.xpack.esql.datasources.ExternalSourceResolver;
import org.elasticsearch.xpack.esql.datasources.FileSplit;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalSplit;
import org.elasticsearch.xpack.esql.datasources.spi.FormatReader;
import org.elasticsearch.xpack.esql.datasources.spi.StoragePath;
import org.elasticsearch.xpack.esql.plan.PrunableSource;
import org.elasticsearch.xpack.esql.plan.PruningConditions;
import org.elasticsearch.xpack.esql.plan.PruningConditionsTests;

import java.io.IOException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.instanceOf;

public class ExternalSourceExecSerializationTests extends AbstractPhysicalPlanSerializationTests<ExternalSourceExec> {

    public static ExternalSourceExec randomExternalSourceExec() {
        return randomExternalSourceExec(null);
    }

    private static ExternalSourceExec randomExternalSourceExec(TransportVersion supportedOn) {
        Source source = randomSource();
        String sourcePath = "s3://bucket/" + randomAlphaOfLength(8) + ".parquet";
        String sourceType = randomFrom("parquet", "csv", "file");
        List<Attribute> attributes = randomFieldAttributes(1, 5, false, supportedOn);
        Map<String, Object> config = randomBoolean() ? Map.of() : Map.of("endpoint", "https://s3.example.com");
        Map<String, Object> sourceMetadata = randomBoolean() ? Map.of() : randomSourceMetadataWithStats();
        Integer estimatedRowSize = randomEstimatedRowSize();
        List<ExternalSplit> splits = randomSplits();
        return new ExternalSourceExec(
            source,
            sourcePath,
            sourceType,
            attributes,
            config,
            sourceMetadata,
            null,
            List.of(),
            FormatReader.NO_LIMIT,
            estimatedRowSize,
            null,
            Map.of(),
            splits
        );
    }

    private static Map<String, Object> randomSourceMetadataWithStats() {
        Map<String, Object> map = new HashMap<>();
        map.put("schema_version", 1);
        if (randomBoolean()) {
            map.put("_stats.row_count", randomLongBetween(0, 100_000));
            map.put("_stats.size_bytes", randomLongBetween(1000, 10_000_000));
            String intCol = randomAlphaOfLength(5);
            map.put("_stats.columns." + intCol + ".null_count", randomLongBetween(0, 1000));
            map.put("_stats.columns." + intCol + ".min", randomIntBetween(0, 100));
            map.put("_stats.columns." + intCol + ".max", randomIntBetween(100, 1000));
            String strCol = randomAlphaOfLength(5);
            map.put("_stats.columns." + strCol + ".null_count", randomLongBetween(0, 100));
            map.put("_stats.columns." + strCol + ".min", randomAlphaOfLength(5));
            map.put("_stats.columns." + strCol + ".max", randomAlphaOfLength(5));
        }
        return map;
    }

    static List<ExternalSplit> randomSplits() {
        int count = between(0, 4);
        List<ExternalSplit> splits = new ArrayList<>();
        for (int i = 0; i < count; i++) {
            splits.add(randomFileSplit());
        }
        return splits;
    }

    static FileSplit randomFileSplit() {
        StoragePath path = StoragePath.of("s3://bucket/data/" + randomAlphaOfLength(6) + ".parquet");
        Map<String, Object> statistics;
        if (randomBoolean()) {
            statistics = null;
        } else {
            Map<String, Object> stats = new HashMap<>();
            stats.put("_stats.row_count", randomLongBetween(100, 10000));
            stats.put("_stats.size_bytes", randomLongBetween(1000, 100000));
            if (randomBoolean()) {
                String colName = randomAlphaOfLength(4);
                stats.put("_stats.columns." + colName + ".null_count", randomLongBetween(0, 100));
                stats.put("_stats.columns." + colName + ".min", randomIntBetween(0, 50));
                stats.put("_stats.columns." + colName + ".max", randomIntBetween(50, 200));
            }
            if (randomBoolean()) {
                String strCol = randomAlphaOfLength(4);
                stats.put("_stats.columns." + strCol + ".null_count", randomLongBetween(0, 50));
                stats.put("_stats.columns." + strCol + ".min", randomAlphaOfLength(4));
                stats.put("_stats.columns." + strCol + ".max", randomAlphaOfLength(4));
            }
            statistics = Map.copyOf(stats);
        }
        return new FileSplit(
            "file",
            path,
            randomLongBetween(0, 1000),
            randomLongBetween(1, 10000),
            ".parquet",
            Map.of(),
            randomBoolean() ? Map.of() : Map.of("year", randomIntBetween(2020, 2026)),
            null,
            statistics
        );
    }

    @Override
    protected ExternalSourceExec createTestInstance() {
        return randomExternalSourceExec();
    }

    @Override
    protected ExternalSourceExec mutateInstance(ExternalSourceExec instance) throws IOException {
        String sourcePath = instance.sourcePath();
        String sourceType = instance.sourceType();
        List<Attribute> attributes = instance.output();
        Map<String, Object> config = instance.config();
        Map<String, Object> sourceMetadata = instance.sourceMetadata();
        Integer estimatedRowSize = instance.estimatedRowSize();
        List<ExternalSplit> splits = instance.splits();
        PruningConditions pruning = instance.pruningConditionsHolder();

        switch (between(0, 6)) {
            case 0 -> sourcePath = randomValueOtherThan(sourcePath, () -> "s3://bucket/" + randomAlphaOfLength(8) + ".parquet");
            case 1 -> sourceType = randomValueOtherThan(sourceType, () -> randomFrom("parquet", "csv", "file", "iceberg"));
            case 2 -> attributes = randomValueOtherThan(attributes, () -> randomFieldAttributes(1, 5, false));
            case 3 -> config = randomValueOtherThan(config, () -> Map.of("key", randomAlphaOfLength(5)));
            case 4 -> estimatedRowSize = randomValueOtherThan(
                estimatedRowSize,
                AbstractPhysicalPlanSerializationTests::randomEstimatedRowSize
            );
            case 5 -> splits = randomValueOtherThan(splits, ExternalSourceExecSerializationTests::randomSplits);
            case 6 -> {
                Attribute firstAttr = attributes.getFirst();
                pruning = randomValueOtherThan(
                    pruning,
                    () -> PruningConditions.of(List.of(PruningConditionsTests.eqCond(firstAttr, randomAlphaOfLength(5))))
                );
            }
            default -> throw new IllegalStateException();
        }
        return new ExternalSourceExec(
            instance.source(),
            sourcePath,
            sourceType,
            attributes,
            config,
            sourceMetadata,
            null,
            List.of(),
            FormatReader.NO_LIMIT,
            estimatedRowSize,
            null,
            Map.of(),
            splits
        ).withPruningConditions(pruning.conditions());
    }

    public void testPruningConditionsRoundTripAndDroppedOnOlderVersion() throws IOException {
        TransportVersion before = TransportVersionUtils.getPreviousVersion(PrunableSource.ESQL_SOURCE_PRUNING_CONDITIONS);
        List<Attribute> attrs = randomFieldAttributes(1, 3, false, before);
        ExternalSourceExec base = new ExternalSourceExec(Source.EMPTY, "s3://b/f.parquet", "parquet", attrs, Map.of(), Map.of(), null);
        ExternalSourceExec original = base.withPruningConditions(List.of(PruningConditionsTests.eqCond(attrs.getFirst(), "v1")));
        assertThat(copyInstance(original, TransportVersion.current()), equalTo(original));
        assertThat(copyInstance(original, before), equalTo(base));
    }

    @Override
    protected boolean alwaysEmptySource() {
        return true;
    }

    private static ExternalSourceExec externalSourceExecWithConfig(Map<String, Object> config) {
        return externalSourceExecWithConfig(config, null);
    }

    /**
     * Build an {@link ExternalSourceExec} whose attributes only use data types serializable on {@code supportedOn}.
     * Passing the target (older) transport version keeps release builds from generating types gated behind a later
     * version (e.g. FLATTENED), which would otherwise fail {@code DataType#writeTo} before the config assertions run.
     */
    private static ExternalSourceExec externalSourceExecWithConfig(Map<String, Object> config, TransportVersion supportedOn) {
        return new ExternalSourceExec(
            randomSource(),
            "teststore:///data.csv",
            "csv",
            randomFieldAttributes(1, 3, false, supportedOn),
            config,
            Map.of(),
            null,
            List.of(),
            FormatReader.NO_LIMIT,
            null,
            null,
            Map.of(),
            List.of()
        );
    }

    /**
     * A target node on a transport version that supports the encrypted carrier receives the secret still
     * encrypted in the plan config — it decrypts at the point of use, not over the wire.
     */
    public void testEncryptedDatasourceSecretSurvivesRoundTripWhenSupported() throws IOException {
        EncryptedData secret = new EncryptedData("test-key", new byte[] { 1, 2, 3, 4 });
        Map<String, Object> datasource = new HashMap<>();
        datasource.put("secret_token", secret);
        Map<String, Object> config = new HashMap<>();
        config.put("format", "csv");
        config.put(ExternalSourceResolver.DATASOURCE_CONFIG_KEY, datasource);

        ExternalSourceExec roundTripped = copyInstance(externalSourceExecWithConfig(config), TransportVersion.current());

        Object ds = roundTripped.config().get(ExternalSourceResolver.DATASOURCE_CONFIG_KEY);
        assertThat(ds, instanceOf(Map.class));
        assertThat(((Map<?, ?>) ds).get("secret_token"), equalTo(secret));
    }

    /**
     * A target node on a transport version that predates the carrier cannot deserialize it, so the
     * coordinator strips {@code _datasource} before serializing and the node reverts to prior behavior.
     */
    public void testEncryptedDatasourceSecretStrippedForOlderTransportVersion() throws IOException {
        EncryptedData secret = new EncryptedData("test-key", new byte[] { 1, 2, 3, 4 });
        Map<String, Object> datasource = new HashMap<>();
        datasource.put("secret_token", secret);
        Map<String, Object> config = new HashMap<>();
        config.put("format", "csv");
        config.put(ExternalSourceResolver.DATASOURCE_CONFIG_KEY, datasource);

        TransportVersion beforeCarrier = TransportVersionUtils.getPreviousVersion(TransportVersion.fromName("data_source_encrypted_data"));
        ExternalSourceExec roundTripped = copyInstance(externalSourceExecWithConfig(config, beforeCarrier), beforeCarrier);

        assertThat(roundTripped.config().containsKey(ExternalSourceResolver.DATASOURCE_CONFIG_KEY), equalTo(false));
        assertThat(roundTripped.config().get("format"), equalTo("csv"));
    }

    /**
     * The declared read-instructions (renames, per-column date formats) ride the wire on a node that supports the
     * {@code dataset_declared_schema} transport version.
     */
    public void testDeclaredReadSpecSurvivesRoundTripWhenSupported() throws IOException {
        DeclaredReadSpec spec = DeclaredReadSpec.of(Map.of("id", "emp_no"));
        ExternalSourceExec original = randomExternalSourceExec().withDeclaredReadSpec(spec);
        ExternalSourceExec roundTripped = copyInstance(original, TransportVersion.current());
        assertThat(roundTripped.declaredReadSpec(), equalTo(spec));
    }

    /**
     * A NON-empty spec toward a target node predating {@code dataset_declared_schema} is rejected loudly rather than
     * silently dropped — dropping it would return wrong rows (physical names, unparsed dates).
     */
    public void testDeclaredReadSpecRejectedForOlderTransportVersion() throws IOException {
        DeclaredReadSpec spec = DeclaredReadSpec.of(Map.of("id", "emp_no"));
        TransportVersion before = TransportVersionUtils.getPreviousVersion(TransportVersion.fromName("dataset_declared_schema"));
        ExternalSourceExec original = randomExternalSourceExec(before).withDeclaredReadSpec(spec);
        IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> copyInstance(original, before));
        assertThat(e.getMessage(), containsString("not supported on all nodes"));
    }

    /**
     * An EMPTY spec toward a node predating {@code dataset_declared_schema} must still serialize cleanly — only a
     * NON-empty spec is rejected. Guards the {@code else if (isEmpty() == false)} branch against an always-throw regression.
     */
    /**
     * The paged-listing flag survives a round trip; the continuation object does not. The receiver
     * sees flag-without-continuation and must fail closed.
     */
    public void testPagedListingFlagSurvivesRoundTripWithoutContinuation() throws IOException {
        ExternalSourceExec original = randomExternalSourceExec().withPagedListing(true);
        ExternalSourceExec roundTripped = copyInstance(original, TransportVersion.current());
        assertThat(roundTripped.pagedListing(), equalTo(true));
        assertThat(roundTripped.listingContinuation(), equalTo(null));
    }

    public void testPagedListingRejectedForOlderTransportVersion() throws IOException {
        TransportVersion before = TransportVersionUtils.getPreviousVersion(TransportVersion.fromName("esql_external_paged_listing"));
        ExternalSourceExec original = randomExternalSourceExec(before).withPagedListing(true);
        IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> copyInstance(original, before));
        assertThat(e.getMessage(), containsString("paged listing is not supported"));
    }

    public void testEmptyDeclaredReadSpecSerializesToOlderTransportVersion() throws IOException {
        TransportVersion before = TransportVersionUtils.getPreviousVersion(TransportVersion.fromName("dataset_declared_schema"));
        ExternalSourceExec original = externalSourceExecWithConfig(Map.of("format", "csv"), before); // default spec is NONE
        ExternalSourceExec roundTripped = copyInstance(original, before);
        assertThat(roundTripped.declaredReadSpec(), equalTo(DeclaredReadSpec.NONE));
    }
}

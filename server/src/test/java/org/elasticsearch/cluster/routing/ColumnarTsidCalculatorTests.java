/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.cluster.routing;

import org.apache.lucene.util.BytesRef;
import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.common.bytes.BytesArray;
import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.escf.EscfArrayColumns;
import org.elasticsearch.escf.EscfBatch;
import org.elasticsearch.escf.EscfColumnKind;
import org.elasticsearch.escf.EscfEncoder;
import org.elasticsearch.index.IndexMode;
import org.elasticsearch.index.IndexSettings;
import org.elasticsearch.index.IndexVersion;
import org.elasticsearch.index.IndexVersions;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.test.index.IndexVersionUtils;
import org.elasticsearch.transport.BytesRefRecycler;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.XContentFactory;
import org.elasticsearch.xcontent.XContentType;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.IntStream;

import static org.elasticsearch.cluster.metadata.IndexMetadata.SETTING_INDEX_VERSION_CREATED;
import static org.elasticsearch.sourcebatch.SliceTestUtils.slice;
import static org.hamcrest.Matchers.equalTo;

public class ColumnarTsidCalculatorTests extends ESTestCase {

    private static IndexRouting.ExtractFromSource.ForIndexDimensions forIndexDimensions(String dimensionPath) {
        Settings settings = Settings.builder()
            .put(SETTING_INDEX_VERSION_CREATED.getKey(), IndexVersion.current())
            .put(IndexMetadata.INDEX_DIMENSIONS.getKey(), dimensionPath)
            .put(IndexSettings.MODE.getKey(), IndexMode.TIME_SERIES)
            .build();
        IndexMetadata md = IndexMetadata.builder("test").settings(settings).numberOfShards(8).numberOfReplicas(0).build();
        IndexRouting routing = IndexRouting.fromIndexMetadata(md);
        return (IndexRouting.ExtractFromSource.ForIndexDimensions) routing;
    }

    private static BytesReference toJson(Map<String, Object> doc) throws IOException {
        try (XContentBuilder builder = XContentFactory.jsonBuilder()) {
            builder.map(doc);
            return BytesReference.bytes(builder);
        }
    }

    private static void assertColumnarMatchesSourceParser(
        List<BytesReference> sources,
        IndexRouting.ExtractFromSource.ForIndexDimensions strategy
    ) throws IOException {
        // Reference: per-doc source-parser path
        BytesRef[] expected = new BytesRef[sources.size()];
        for (int i = 0; i < sources.size(); i++) {
            expected[i] = strategy.buildTsid(XContentType.JSON, sources.get(i));
        }

        // Columnar path
        EscfBatch batch = EscfEncoder.encode(sources, XContentType.JSON);
        BytesRef[] actual = ColumnarTsidCalculator.computeTsids(batch, strategy::matchesField, strategy.tsidLayout);

        assertThat("result length", actual.length, equalTo(sources.size()));
        for (int i = 0; i < sources.size(); i++) {
            assertThat("tsid mismatch at row " + i, actual[i], equalTo(expected[i]));
        }
    }

    public void testFlatStringDimensions() throws IOException {
        var strategy = forIndexDimensions("dim.*");
        List<BytesReference> sources = List.of(
            toJson(Map.of("dim.host", "node-7", "dim.region", "us-west-2", "metric", "cpu")),
            toJson(Map.of("dim.host", "node-3", "dim.region", "eu-central-1", "metric", "mem"))
        );
        assertColumnarMatchesSourceParser(sources, strategy);
    }

    public void testNestedObjectDimensions() throws IOException {
        var strategy = forIndexDimensions("dim.*");
        // Nested object: EscfEncoder expands "dim.host" and "dim.region" from the nested structure.
        List<BytesReference> sources = List.of(
            toJson(Map.of("dim", Map.of("host", "alpha", "region", "us"), "value", 1)),
            toJson(Map.of("dim", Map.of("host", "beta", "region", "eu"), "value", 2))
        );
        assertColumnarMatchesSourceParser(sources, strategy);
    }

    public void testWildcardDimensionPaths() throws IOException {
        // "attributes.*" matches any field under attributes.
        var strategy = forIndexDimensions("attributes.*");
        List<BytesReference> sources = List.of(
            toJson(Map.of("attributes", Map.of("env", "prod", "service", "web"), "ts", 1)),
            toJson(Map.of("attributes", Map.of("env", "staging", "service", "api"), "ts", 2))
        );
        assertColumnarMatchesSourceParser(sources, strategy);
    }

    public void testIntegerAndLongDimensions() throws IOException {
        var strategy = forIndexDimensions("dim.*");
        List<BytesReference> sources = List.of(
            toJson(Map.of("dim.shard", 7, "dim.epoch", 1700000000L)),
            toJson(Map.of("dim.shard", 3, "dim.epoch", 1800000000L))
        );
        assertColumnarMatchesSourceParser(sources, strategy);
    }

    public void testFloatingPointDimensions() throws IOException {
        // 1.5 can be represented as float exactly — EscfEncoder narrows it to FLOAT; the calculator
        // must still produce the same tsid as the funnel which sees DOUBLE.
        // 0.1 cannot be exactly represented as float — EscfEncoder keeps it as DOUBLE.
        var strategy = forIndexDimensions("dim.*");
        List<BytesReference> sources = List.of(toJson(Map.of("dim.weight", 1.5, "dim.fraction", 0.1, "dim.ratio", 3.14)));
        assertColumnarMatchesSourceParser(sources, strategy);
    }

    public void testBooleanDimensions() throws IOException {
        var strategy = forIndexDimensions("dim.*");
        List<BytesReference> sources = List.of(
            toJson(Map.of("dim.active", true, "dim.archived", false)),
            toJson(Map.of("dim.active", false, "dim.archived", true))
        );
        assertColumnarMatchesSourceParser(sources, strategy);
    }

    public void testBooleanArrayDimensions() throws IOException {
        var strategy = forIndexDimensions("dim.*");
        List<BytesReference> sources = List.of(
            toJson(Map.of("dim.host", "a", "dim.flags", List.of(true, false, true))),
            toJson(Map.of("dim.host", "b")),
            toJson(Map.of("dim.host", "c", "dim.flags", List.of())),
            toJson(Map.of("dim.host", "d", "dim.flags", List.of(false, false)))
        );
        try (
            EscfEncoder encoder = new EscfEncoder(
                BytesRefRecycler.NON_RECYCLING_INSTANCE,
                true,
                Set.of(),
                new EscfArrayColumns(false, true)
            )
        ) {
            for (BytesReference source : sources) {
                encoder.addDocument(source, XContentType.JSON, 0);
            }
            try (EscfBatch batch = encoder.buildPartition(0)) {
                assertTrue(
                    IntStream.range(0, batch.schema().leafCount()).anyMatch(c -> batch.column(c).leafValueKind() == EscfColumnKind.BOOL)
                );
                BytesRef[] actual = ColumnarTsidCalculator.computeTsids(batch, strategy::matchesField, strategy.tsidLayout);
                for (int i = 0; i < sources.size(); i++) {
                    assertEquals(strategy.buildTsid(XContentType.JSON, sources.get(i)), actual[i]);
                }
                // The slice starts with a missing field and an empty array before the next run of bits.
                try (EscfBatch slice = (EscfBatch) slice(batch, 1, batch.docCount())) {
                    BytesRef[] sliced = ColumnarTsidCalculator.computeTsids(slice, strategy::matchesField, strategy.tsidLayout);
                    assertArrayEquals(Arrays.copyOfRange(actual, 1, actual.length), sliced);
                }
            }
        }
    }

    public void testExplicitNullsAreSkipped() throws IOException {
        // A null at a dimension field contributes no entry; the tsid is computed from the other dims.
        var strategy = forIndexDimensions("dim.*");
        // Build JSON with an explicit null manually so the null is preserved in the source bytes.
        BytesReference src0;
        try (XContentBuilder b = XContentFactory.jsonBuilder()) {
            b.startObject();
            b.field("dim.host", "h1");
            b.nullField("dim.note");
            b.endObject();
            src0 = BytesReference.bytes(b);
        }
        BytesReference src1;
        try (XContentBuilder b = XContentFactory.jsonBuilder()) {
            b.startObject();
            b.field("dim.host", "h2");
            b.nullField("dim.other");
            b.endObject();
            src1 = BytesReference.bytes(b);
        }
        assertColumnarMatchesSourceParser(List.of(src0, src1), strategy);
    }

    public void testArrayDimension() throws IOException {
        // Arrays at dimension fields: each element is a separate builder entry; order matters.
        var strategy = forIndexDimensions("dim.*");
        BytesReference src0;
        try (XContentBuilder b = XContentFactory.jsonBuilder()) {
            b.startObject().field("dim.host", "h1").array("dim.tags", "a", "b", "c").endObject();
            src0 = BytesReference.bytes(b);
        }
        BytesReference src1;
        try (XContentBuilder b = XContentFactory.jsonBuilder()) {
            b.startObject().field("dim.host", "h2").array("dim.tags", "x", "y").endObject();
            src1 = BytesReference.bytes(b);
        }
        assertColumnarMatchesSourceParser(List.of(src0, src1), strategy);
    }

    /** Numeric arrays: the LONG child takes the element cursor, the DOUBLE child the generic walk. */
    public void testNumericArrayDimensions() throws IOException {
        List<BytesReference> sources = new ArrayList<>();
        for (int row = 0; row < 3; row++) {
            try (XContentBuilder b = XContentFactory.jsonBuilder()) {
                b.startObject();
                b.array("dim.longs", 1_000_000_000L + row, 2_000_000_000L + row, -row);
                b.array("dim.dbls", 0.5 + row, -1.5 - row);
                b.field("dim.host", "n" + row);
                b.endObject();
                sources.add(BytesReference.bytes(b));
            }
        }
        assertParityForBothLayouts(sources, "dim.*");
    }

    /** Floating-point dimension values that are not spelled canonically hash as their double, as scalars and as array elements. */
    public void testSpelledFloatingPointDimensions() throws IOException {
        List<BytesReference> sources = List.of(
            new BytesArray("{\"dim.ratio\":3.140,\"dim.dbls\":[0.50,1e1,-1.5],\"dim.host\":\"n0\"}"),
            new BytesArray("{\"dim.ratio\":3.14,\"dim.dbls\":[0.5,10.0,-1.50],\"dim.host\":\"n1\"}")
        );
        assertParityForBothLayouts(sources, "dim.*");
    }

    /**
     * Arrays interleaved with absent and empty rows. The element cursors are driven by the element
     * offsets rather than the validity bitset, and both an absent row and an empty array are
     * zero-width there — so this pins that neither shifts a later row's elements onto the wrong row.
     */
    public void testSparseAndEmptyArrayDimensions() throws IOException {
        for (boolean stringElements : new boolean[] { true, false }) {
            List<BytesReference> sources = new ArrayList<>();
            for (int row = 0; row < 6; row++) {
                try (XContentBuilder b = XContentFactory.jsonBuilder()) {
                    b.startObject();
                    // row 0: two elements, row 1: absent, row 2: empty, row 3: one element, row 4: absent,
                    // row 5: three elements.
                    switch (row) {
                        case 0, 3, 5 -> {
                            b.startArray("dim.arr");
                            for (int i = 0; i <= row % 3; i++) {
                                if (stringElements) {
                                    b.value("r" + row + "e" + i);
                                } else {
                                    b.value(100L * row + i);
                                }
                            }
                            b.endArray();
                        }
                        case 2 -> b.startArray("dim.arr").endArray();
                        case 1, 4 -> {
                            // dim.arr absent on this row
                        }
                        default -> throw new AssertionError("unhandled row " + row);
                    }
                    b.field("dim.host", "n" + row); // anchor: every row needs at least one dimension value
                    b.endObject();
                    sources.add(BytesReference.bytes(b));
                }
            }
            assertParityForBothLayouts(sources, "dim.*");
        }
    }

    public void testArrayOrderSensitivity() throws IOException {
        // [a, b] must produce a different tsid from [b, a] at the same path.
        var strategy = forIndexDimensions("dim.*");
        BytesReference ab;
        BytesReference ba;
        try (XContentBuilder b = XContentFactory.jsonBuilder()) {
            b.startObject().array("dim.tags", "a", "b").endObject();
            ab = BytesReference.bytes(b);
        }
        try (XContentBuilder b = XContentFactory.jsonBuilder()) {
            b.startObject().array("dim.tags", "b", "a").endObject();
            ba = BytesReference.bytes(b);
        }
        EscfBatch batch = EscfEncoder.encode(List.of(ab, ba), XContentType.JSON);
        BytesRef[] tsids = ColumnarTsidCalculator.computeTsids(batch, strategy::matchesField, strategy.tsidLayout);
        assertThat("array order must affect tsid", tsids[0].equals(tsids[1]), equalTo(false));
        // And each individually matches the reference.
        assertThat(tsids[0], equalTo(strategy.buildTsid(XContentType.JSON, ab)));
        assertThat(tsids[1], equalTo(strategy.buildTsid(XContentType.JSON, ba)));
    }

    public void testSparseBatch() throws IOException {
        // Some rows lack a dimension that is present in others — exercises the validity bitset path.
        var strategy = forIndexDimensions("dim.*");
        List<BytesReference> sources = List.of(
            toJson(Map.of("dim.host", "a", "dim.region", "us")),
            toJson(Map.of("dim.host", "b")),                           // dim.region absent
            toJson(Map.of("dim.host", "c", "dim.region", "eu"))
        );
        assertColumnarMatchesSourceParser(sources, strategy);
    }

    public void testUnionColumn() throws IOException {
        // Same field path with different types across docs → EscfEncoder produces a UNION column.
        var strategy = forIndexDimensions("dim.*");
        List<BytesReference> sources = List.of(
            toJson(Map.of("dim.x", "hello", "dim.y", "anchor")),   // dim.x = STRING
            toJson(Map.of("dim.x", 42, "dim.y", "anchor")),        // dim.x = INT
            toJson(Map.of("dim.x", true, "dim.y", "anchor"))       // dim.x = BOOL
        );
        assertColumnarMatchesSourceParser(sources, strategy);
    }

    public void testUnionColumnWithExplicitNull() throws IOException {
        // A NULL entry in a UNION column is skipped (same as explicit null in source).
        var strategy = forIndexDimensions("dim.*");
        BytesReference withNull;
        try (XContentBuilder b = XContentFactory.jsonBuilder()) {
            b.startObject().field("dim.anchor", "a").nullField("dim.x").endObject();
            withNull = BytesReference.bytes(b);
        }
        BytesReference withValue;
        try (XContentBuilder b = XContentFactory.jsonBuilder()) {
            b.startObject().field("dim.anchor", "a").field("dim.x", "present").endObject();
            withValue = BytesReference.bytes(b);
        }
        // Mix null and value rows so dim.x becomes UNION with a NULL entry in one row.
        assertColumnarMatchesSourceParser(List.of(withNull, withValue), strategy);
    }

    /**
     * Computes the tsids of the rows of {@code sources} other than {@code invalidRow}, whose dimension value is one that no row can
     * route with, and checks them against the tsids of those rows alone. A row outside the requested subset must not influence the
     * result, even then: the rows of a pre-built batch whose items were dropped before routing are in that position, and the items
     * that remain must still be routed.
     */
    private static void assertRowOutsideSubsetIsNotValidated(List<BytesReference> sources, XContentType type, int invalidRow)
        throws IOException {
        var strategy = forIndexDimensions("dim.*");
        EscfBatch batch = EscfEncoder.encode(sources, type);

        int[] rows = IntStream.range(0, sources.size()).filter(row -> row != invalidRow).toArray();
        BytesRef[] actual = ColumnarTsidCalculator.computeTsids(batch, strategy::matchesField, strategy.tsidLayout, rows);

        assertThat(actual.length, equalTo(rows.length));
        for (int k = 0; k < rows.length; k++) {
            assertThat("tsid mismatch at row " + rows[k], actual[k], equalTo(strategy.buildTsid(type, sources.get(rows[k]))));
        }
    }

    public void testRowsOutsideSubsetAreNotValidated() throws IOException {
        // dim.x is a UNION column (string, empty object, long); an empty object is encoded as a KEY_VALUE, which is not a valid
        // dimension value.
        assertRowOutsideSubsetIsNotValidated(
            List.of(
                toJson(Map.of("dim.x", "hello", "dim.y", "anchor")),
                toJson(Map.of("dim.x", Map.of(), "dim.y", "anchor")),
                toJson(Map.of("dim.x", 42, "dim.y", "anchor"))
            ),
            XContentType.JSON,
            1
        );
    }

    public void testUnsupportedArrayElementOutsideSubsetIsNotValidated() throws IOException {
        // An empty object is not a valid dimension value as an element of an array either.
        assertRowOutsideSubsetIsNotValidated(
            List.of(
                toJson(Map.of("dim.x", List.of("a", "b"), "dim.y", "anchor")),
                toJson(Map.of("dim.x", List.of("a", Map.of()), "dim.y", "anchor")),
                toJson(Map.of("dim.x", 42, "dim.y", "anchor"))
            ),
            XContentType.JSON,
            1
        );
    }

    /**
     * Only the rows of the subset contribute, and the tsid of one is what it is when every row does: the subset only chooses which
     * rows are calculated, so a tsid does not depend on the rows around it, nor on how the rows are numbered in the result.
     */
    public void testSubsetTsidsMatchTheTsidsOfAllRows() throws IOException {
        var strategy = forIndexDimensions("dim.*");
        int numDocs = randomIntBetween(2, 30);
        List<BytesReference> sources = new ArrayList<>();
        for (int i = 0; i < numDocs; i++) {
            sources.add(
                toJson(Map.of("dim.host", "host-" + randomIntBetween(0, 5), "dim.n", randomLongBetween(0, 3), "dim.b", randomBoolean()))
            );
        }
        EscfBatch batch = EscfEncoder.encode(sources, XContentType.JSON);

        BytesRef[] all = ColumnarTsidCalculator.computeTsids(batch, strategy::matchesField, strategy.tsidLayout);
        int[] everyRow = IntStream.range(0, numDocs).toArray();
        BytesRef[] explicitAll = ColumnarTsidCalculator.computeTsids(batch, strategy::matchesField, strategy.tsidLayout, everyRow);
        assertThat(explicitAll, equalTo(all));

        int[] subset = IntStream.range(0, numDocs).filter(row -> randomBoolean()).toArray();
        if (subset.length == 0) {
            subset = new int[] { randomIntBetween(0, numDocs - 1) };
        }
        BytesRef[] actual = ColumnarTsidCalculator.computeTsids(batch, strategy::matchesField, strategy.tsidLayout, subset);
        assertThat(actual.length, equalTo(subset.length));
        for (int k = 0; k < subset.length; k++) {
            assertThat("tsid mismatch at row " + subset[k], actual[k], equalTo(all[subset[k]]));
        }
    }

    public void testSingleRowBatch() throws IOException {
        var strategy = forIndexDimensions("dim.*");
        List<BytesReference> sources = List.of(toJson(Map.of("dim.host", "solo", "dim.region", "ap")));
        assertColumnarMatchesSourceParser(sources, strategy);
    }

    public void testManyIdenticalRows() throws IOException {
        // When all rows have the same dimension values all tsids should be equal.
        var strategy = forIndexDimensions("dim.*");
        BytesReference src = toJson(Map.of("dim.host", "same", "dim.region", "us"));
        int n = randomIntBetween(5, 20);
        List<BytesReference> sources = new ArrayList<>(n);
        for (int i = 0; i < n; i++) {
            sources.add(src);
        }
        EscfBatch batch = EscfEncoder.encode(sources, XContentType.JSON);
        BytesRef[] tsids = ColumnarTsidCalculator.computeTsids(batch, strategy::matchesField, strategy.tsidLayout);
        BytesRef first = tsids[0];
        for (int i = 1; i < n; i++) {
            assertThat("all identical rows must have equal tsid", tsids[i], equalTo(first));
        }
    }

    public void testRowWithNoDimensionValuesThrows() throws IOException {
        // A doc with no matching dimension fields causes buildTsid to throw IAE.
        var strategy = forIndexDimensions("dim.*");
        List<BytesReference> sources = List.of(toJson(Map.of("metric", 42)));   // no "dim.*" field
        EscfBatch batch = EscfEncoder.encode(sources, XContentType.JSON);
        expectThrows(
            IllegalArgumentException.class,
            () -> ColumnarTsidCalculator.computeTsids(batch, strategy::matchesField, strategy.tsidLayout)
        );
    }

    public void testBothTsidLayouts() throws IOException {
        // The columnar tsid must match the reference for both the multi-byte-prefix (pre-feature-flag)
        // and single-byte-prefix (post-feature-flag) layouts.
        for (IndexVersion version : List.of(
            IndexVersionUtils.randomPreviousCompatibleVersion(IndexVersions.TSID_SINGLE_PREFIX_BYTE_FEATURE_FLAG),
            IndexVersionUtils.randomVersionOnOrAfter(IndexVersions.TSID_SINGLE_PREFIX_BYTE_FEATURE_FLAG),
            IndexVersionUtils.randomVersionOnOrAfter(IndexVersions.TSID_PREFIXED_DIMENSIONS_HASH)
        )) {
            Settings settings = Settings.builder()
                .put(SETTING_INDEX_VERSION_CREATED.getKey(), version)
                .put(IndexMetadata.INDEX_DIMENSIONS.getKey(), "dim.*")
                .put(IndexSettings.MODE.getKey(), IndexMode.TIME_SERIES)
                .build();
            // TSID_CREATED_DURING_ROUTING is required by ForIndexDimensions; skip older versions that don't satisfy it.
            if (version.before(IndexVersions.TSID_CREATED_DURING_ROUTING)) {
                continue;
            }
            IndexMetadata md = IndexMetadata.builder("test").settings(settings).numberOfShards(8).numberOfReplicas(0).build();
            IndexRouting.ExtractFromSource.ForIndexDimensions strategy = (IndexRouting.ExtractFromSource.ForIndexDimensions) IndexRouting
                .fromIndexMetadata(md);
            List<BytesReference> sources = List.of(
                toJson(Map.of("dim.host", "n1", "dim.region", "us")),
                toJson(Map.of("dim.host", "n2", "dim.region", "eu"))
            );
            assertColumnarMatchesSourceParser(sources, strategy);
        }
    }

    public void testComputesAllRows() throws IOException {
        // computeTsids processes every row — there is no skip mechanism.
        var strategy = forIndexDimensions("dim.*");
        List<BytesReference> sources = List.of(
            toJson(Map.of("dim.host", "a", "dim.region", "us")),
            toJson(Map.of("dim.host", "b", "dim.region", "eu")),
            toJson(Map.of("dim.host", "c", "dim.region", "ap"))
        );
        assertColumnarMatchesSourceParser(sources, strategy);
    }

    public void testRandomized() throws IOException {
        // Random docs of random dimension shapes, batch vs per-doc parity.
        var strategy = forIndexDimensions("dim.*");
        int docCount = randomIntBetween(1, 20);
        List<BytesReference> sources = new ArrayList<>(docCount);
        for (int i = 0; i < docCount; i++) {
            try (XContentBuilder b = XContentFactory.jsonBuilder()) {
                b.startObject();
                int dims = randomIntBetween(1, 5);
                // Random names can collide; a duplicate JSON key is rejected by the reference parser, so
                // skip repeats rather than emitting a document neither path accepts.
                Set<String> usedKeys = new HashSet<>();
                for (int d = 0; d < dims; d++) {
                    String key = "dim." + randomAlphaOfLengthBetween(1, 6);
                    if (usedKeys.add(key) == false) {
                        continue;
                    }
                    switch (randomInt(3)) {
                        case 0 -> b.field(key, randomAlphaOfLengthBetween(1, 16));
                        case 1 -> b.field(key, randomInt());
                        case 2 -> b.field(key, randomBoolean());
                        case 3 -> b.field(key, randomDoubleBetween(-1e6, 1e6, true));
                    }
                }
                b.field("ts", i);
                b.endObject();
                sources.add(BytesReference.bytes(b));
            }
        }
        assertColumnarMatchesSourceParser(sources, strategy);
    }

    private static IndexRouting.ExtractFromSource.ForIndexDimensions forIndexDimensions(IndexVersion version, String... dimensionPaths) {
        return forIndexDimensions(version, null, dimensionPaths);
    }

    /**
     * @param prefixedDimensions the {@link IndexSettings#TIME_SERIES_TSID_PREFIXED_DIMENSIONS} value, or null to leave the default
     */
    private static IndexRouting.ExtractFromSource.ForIndexDimensions forIndexDimensions(
        IndexVersion version,
        @Nullable List<String> prefixedDimensions,
        String... dimensionPaths
    ) {
        Settings.Builder settings = Settings.builder()
            .put(SETTING_INDEX_VERSION_CREATED.getKey(), version)
            .putList(IndexMetadata.INDEX_DIMENSIONS.getKey(), dimensionPaths)
            .put(IndexSettings.MODE.getKey(), IndexMode.TIME_SERIES);
        if (prefixedDimensions != null) {
            settings.putList(IndexSettings.TIME_SERIES_TSID_PREFIXED_DIMENSIONS.getKey(), prefixedDimensions);
        }
        IndexMetadata md = IndexMetadata.builder("test").settings(settings).numberOfShards(8).numberOfReplicas(0).build();
        return (IndexRouting.ExtractFromSource.ForIndexDimensions) IndexRouting.fromIndexMetadata(md);
    }

    /**
     * Parity under every layout: the legacy multi-byte prefix, the single prefix byte alone, and the single prefix byte with
     * the prefixed-dimensions hash disabled by the default empty setting, over the OTel pattern, over a custom pattern, and
     * over exact paths.
     */
    private static void assertParityForBothLayouts(List<BytesReference> sources, String... dimensionPaths) throws IOException {
        IndexVersion multiBytePrefixVersion = IndexVersionUtils.randomVersionBetween(
            IndexVersions.TSID_CREATED_DURING_ROUTING,
            IndexVersionUtils.getPreviousVersion(IndexVersions.TSID_SINGLE_PREFIX_BYTE_FEATURE_FLAG)
        );
        IndexVersion singleBytePrefixVersion = IndexVersionUtils.randomVersionBetween(
            IndexVersions.TSID_SINGLE_PREFIX_BYTE,
            IndexVersionUtils.getPreviousVersion(IndexVersions.TSID_PREFIXED_DIMENSIONS_HASH)
        );
        IndexVersion prefixedDimensionsHashVersion = IndexVersionUtils.randomVersionOnOrAfter(IndexVersions.TSID_PREFIXED_DIMENSIONS_HASH);
        List<IndexRouting.ExtractFromSource.ForIndexDimensions> strategies = List.of(
            forIndexDimensions(multiBytePrefixVersion, dimensionPaths),
            forIndexDimensions(singleBytePrefixVersion, dimensionPaths),
            forIndexDimensions(prefixedDimensionsHashVersion, dimensionPaths),
            forIndexDimensions(prefixedDimensionsHashVersion, OTEL_PREFIXED_DIMENSIONS, dimensionPaths),
            forIndexDimensions(prefixedDimensionsHashVersion, CUSTOM_PREFIXED_DIMENSIONS, dimensionPaths),
            forIndexDimensions(prefixedDimensionsHashVersion, EXACT_PREFIXED_DIMENSIONS, dimensionPaths)
        );
        assertFalse(strategies.get(0).tsidLayout.singleBytePrefix());
        assertTrue(strategies.get(1).tsidLayout.singleBytePrefix());
        assertNull(strategies.get(1).tsidLayout.prefixedDimensionMatcher());
        assertNull(strategies.get(2).tsidLayout.prefixedDimensionMatcher());
        assertThat(strategies.get(3).tsidLayout.prefixedDimensions(), equalTo(OTEL_PREFIXED_DIMENSIONS));
        assertThat(strategies.get(4).tsidLayout.prefixedDimensions(), equalTo(CUSTOM_PREFIXED_DIMENSIONS));
        assertThat(strategies.get(5).tsidLayout.prefixedDimensions(), equalTo(EXACT_PREFIXED_DIMENSIONS));
        for (IndexRouting.ExtractFromSource.ForIndexDimensions strategy : strategies) {
            assertColumnarMatchesSourceParser(sources, strategy);
        }
    }

    /** The value the OTel metrics templates use. */
    private static final List<String> OTEL_PREFIXED_DIMENSIONS = List.of("resource.attributes.*");

    /** A pattern that matches some of the {@code dim.*} paths these tests use, unlike the OTel one. */
    private static final List<String> CUSTOM_PREFIXED_DIMENSIONS = List.of("dim.resource.*");

    /** Exact paths, as the Prometheus templates use; they match some of the {@code dim.*} paths these tests use. */
    private static final List<String> EXACT_PREFIXED_DIMENSIONS = List.of("dim.resource.host", "dim.resource.str", "dim.host");

    /** Dimensions matching the OTel pattern, with and without the OTel metric field claiming the prefix byte. */
    public void testPrefixedDimensionsParity() throws IOException {
        List<BytesReference> sources = List.of(
            toJson(Map.of("resource.attributes.host.name", "h1", "resource.attributes.service.name", "s1", "dim.host", "n1")),
            toJson(Map.of(TsidBuilder.OTEL_METRIC_FIELD, "abc", "resource.attributes.host.name", "h2", "dim.host", "n2")),
            toJson(Map.of("resource", Map.of("attributes", Map.of("host.name", "h3")), "dim.host", "n3"))
        );
        assertParityForBothLayouts(sources, "resource.attributes.*", TsidBuilder.OTEL_METRIC_FIELD, "dim.*");
    }

    /** Dimensions matching the custom and exact patterns only, so the OTel layout leaves the full hash in place. */
    public void testCustomPrefixedDimensionsParity() throws IOException {
        List<BytesReference> sources = List.of(
            toJson(Map.of("dim.resource.host", "h1", "dim.resource.region", "us", "dim.host", "n1")),
            toJson(Map.of("dim.resource.host", "h2", "dim.host", "n2")),
            toJson(Map.of("dim.host", "n3"))
        );
        assertParityForBothLayouts(sources, "dim.*");
    }

    /** Array-valued and non-string prefixed dimensions fold every value, like the full hash. */
    public void testPrefixedDimensionsValueTypesParity() throws IOException {
        List<BytesReference> sources = new ArrayList<>();
        for (int row = 0; row < 3; row++) {
            try (XContentBuilder b = XContentFactory.jsonBuilder()) {
                b.startObject();
                b.field("dim.resource.str", "v" + row);
                b.field("dim.resource.long", 1_000_000_000L + row);
                b.field("dim.resource.dbl", 0.1 + row);
                b.field("dim.resource.bool", row % 2 == 0);
                b.array("dim.resource.arr", "a" + row, "b" + row);
                b.field("dim.host", "n" + row);
                b.endObject();
                sources.add(BytesReference.bytes(b));
            }
        }
        assertParityForBothLayouts(sources, "dim.*");
    }

    /** A sparse batch where only some rows carry prefixed dimensions, so both prefixed-bytes sources appear in one batch. */
    public void testPrefixedDimensionsOnSomeRowsParity() throws IOException {
        List<BytesReference> sources = List.of(
            toJson(Map.of("dim.resource.host", "h1", "dim.host", "n1")),
            toJson(Map.of("dim.host", "n2", "dim.region", "us")),
            toJson(Map.of("dim.resource.host", "h3", "dim.resource.region", "eu", "dim.host", "n3")),
            toJson(Map.of("dim.host", "n4"))
        );
        assertParityForBothLayouts(sources, "dim.*");
    }

    /**
     * The name-similarity stream carries 8 bytes per dimension, so it is block aligned only for even
     * dimension counts. Every count in the range is covered because a mishandled tail parity is
     * correct for exactly half of them.
     */
    public void testDimensionCountParity() throws IOException {
        for (int dims = 1; dims <= 7; dims++) {
            List<BytesReference> sources = new ArrayList<>();
            for (int row = 0; row < 3; row++) {
                try (XContentBuilder b = XContentFactory.jsonBuilder()) {
                    b.startObject();
                    for (int d = 0; d < dims; d++) {
                        b.field("dim.f" + d, "r" + row + "v" + d);
                    }
                    b.endObject();
                    sources.add(BytesReference.bytes(b));
                }
            }
            assertParityForBothLayouts(sources, "dim.*");
        }
    }

    /** An array longer than the value-similarity cap: all values fold, but only the first emits a byte. */
    public void testArrayLongerThanValueSimilarityCap() throws IOException {
        List<BytesReference> sources = new ArrayList<>();
        for (int row = 0; row < 2; row++) {
            try (XContentBuilder b = XContentFactory.jsonBuilder()) {
                b.startObject();
                b.startArray("dim.tags");
                for (int i = 0; i < 6; i++) {
                    b.value("r" + row + "t" + i);
                }
                b.endArray();
                b.field("dim.host", "n" + row);
                b.endObject();
                sources.add(BytesReference.bytes(b));
            }
        }
        assertParityForBothLayouts(sources, "dim.*");
    }

    public void testOtelMetricNamesHashParity() throws IOException {
        List<BytesReference> sources = List.of(
            toJson(Map.of(TsidBuilder.OTEL_METRIC_FIELD, "abc", "dim.host", "n1")),
            toJson(Map.of(TsidBuilder.OTEL_METRIC_FIELD, "def", "dim.host", "n2"))
        );
        assertParityForBothLayouts(sources, TsidBuilder.OTEL_METRIC_FIELD, "dim.*");
    }

    public void testPrometheusLabelParity() throws IOException {
        List<BytesReference> sources = List.of(
            toJson(Map.of("labels.__name__", "up", "dim.host", "n1")),
            toJson(Map.of("labels.__name__", "down", "dim.host", "n2"))
        );
        assertParityForBothLayouts(sources, "labels.*", "dim.*");
    }

    /** Both special fields present: OTel must win, and the losing rank must not leak into the prefix. */
    public void testOtelTakesPrecedenceOverPrometheusParity() throws IOException {
        List<BytesReference> sources = List.of(
            toJson(Map.of(TsidBuilder.OTEL_METRIC_FIELD, "abc", "labels.__name__", "up", "dim.host", "n1"))
        );
        assertParityForBothLayouts(sources, TsidBuilder.OTEL_METRIC_FIELD, "labels.*", "dim.*");
    }

    /**
     * A batch where only some rows carry a special dimension. Rows with one take the value-hash
     * prefix; rows without fall back to the name-similarity stream, which must still have been
     * accumulated for them.
     */
    public void testSpecialDimensionOnSomeRowsParity() throws IOException {
        List<BytesReference> sources = List.of(
            toJson(Map.of(TsidBuilder.OTEL_METRIC_FIELD, "abc", "dim.host", "n1")),
            toJson(Map.of("dim.host", "n2", "dim.region", "us")),
            toJson(Map.of("labels.__name__", "up", "dim.host", "n3")),
            toJson(Map.of("dim.host", "n4"))
        );
        assertParityForBothLayouts(sources, TsidBuilder.OTEL_METRIC_FIELD, "labels.*", "dim.*");
    }

    /** Every column kind in one batch, under both layouts, so kind dispatch is covered per layout. */
    public void testMixedValueTypesParity() throws IOException {
        List<BytesReference> sources = new ArrayList<>();
        for (int row = 0; row < 3; row++) {
            try (XContentBuilder b = XContentFactory.jsonBuilder()) {
                b.startObject();
                b.field("dim.str", "v" + row);
                b.field("dim.long", 1_000_000_000L + row);
                b.field("dim.int", row);
                b.field("dim.dbl", 0.1 + row);
                b.field("dim.bool", row % 2 == 0);
                b.array("dim.arr", "a" + row, "b" + row);
                b.endObject();
                sources.add(BytesReference.bytes(b));
            }
        }
        assertParityForBothLayouts(sources, "dim.*");
    }
}

/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.mapper;

import org.apache.lucene.codecs.lucene104.Lucene104Codec;
import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.index.DocValuesType;
import org.apache.lucene.index.IndexWriter;
import org.apache.lucene.index.IndexWriterConfig;
import org.apache.lucene.index.LogDocMergePolicy;
import org.apache.lucene.search.IndexSearcher;
import org.apache.lucene.search.PointInSetQuery;
import org.apache.lucene.search.Query;
import org.apache.lucene.search.ScoreDoc;
import org.apache.lucene.store.ByteBuffersDirectory;
import org.apache.lucene.store.Directory;
import org.apache.lucene.tests.store.MockDirectoryWrapper;
import org.apache.lucene.util.BytesRef;
import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.common.network.NetworkAddress;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.BigArrays;
import org.elasticsearch.core.CheckedConsumer;
import org.elasticsearch.index.IndexMode;
import org.elasticsearch.index.IndexSettings;
import org.elasticsearch.index.IndexVersion;
import org.elasticsearch.index.IndexVersions;
import org.elasticsearch.index.codec.ElasticsearchStoredFieldsFormat;
import org.elasticsearch.index.codec.PerFieldMapperCodec;
import org.elasticsearch.index.fielddata.FieldDataContext;
import org.elasticsearch.index.fielddata.IndexFieldData;
import org.elasticsearch.index.fielddata.IndexFieldDataCache;
import org.elasticsearch.index.fielddata.SortableBinaryDocValues;
import org.elasticsearch.index.query.SearchExecutionContext;
import org.elasticsearch.index.shard.IndexShard;
import org.elasticsearch.indices.breaker.NoneCircuitBreakerService;
import org.elasticsearch.search.DocValueFormat;
import org.elasticsearch.test.index.IndexVersionUtils;
import org.elasticsearch.xcontent.XContentBuilder;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;

import static org.hamcrest.Matchers.instanceOf;

public class IpFieldMapperColumnarCompatibilityTests extends AbstractColumnarMapperCompatibilityTestCase {

    private static final String FIELD = "f";

    /**
     * Extends the base equality check with:
     * <ul>
     *   <li>An explicit doc-values-type assertion for {@code FIELD}: when {@code expected} produces a
     *       non-NONE doc-values type, this asserts that {@code actual} matches it as a named assertion
     *       rather than buried in the full set diff.</li>
     *   <li>Exclusion of {@code _id} from comparison in TSDB scenarios (detected by the presence of
     *       {@code _tsid} in {@code expected}): the columnar path splits {@code _id} into a DV column
     *       and a separate TokenStreamColumn while the row path combines them — a known divergence
     *       covered by {@link TsidExtractingIdFieldMapperColumnarCompatibilityTests}.</li>
     * </ul>
     */
    @Override
    protected void assertFieldSetsEqual(List<FieldDescriptor> expected, List<FieldDescriptor> actual, String message) {
        for (FieldDescriptor fd : expected) {
            if (fd.name().equals(FIELD) && fd.fieldType().docValuesType() != DocValuesType.NONE) {
                final DocValuesType dvType = fd.fieldType().docValuesType();
                assertTrue(
                    message + ": field [" + FIELD + "] expected docValuesType=" + dvType + " but columnar path did not produce it",
                    actual.stream().anyMatch(a -> a.name().equals(FIELD) && a.fieldType().docValuesType() == dvType)
                );
            }
        }
        final boolean isTsdb = expected.stream().anyMatch(fd -> fd.name().equals("_tsid"));
        if (isTsdb) {
            expected = expected.stream().filter(fd -> fd.name().equals("_id") == false).toList();
            actual = actual.stream().filter(fd -> fd.name().equals("_id") == false).toList();
        }
        super.assertFieldSetsEqual(expected, actual, message);
    }

    private static Settings columnarSettings() {
        return Settings.builder().put(IndexSettings.MODE.getKey(), IndexMode.COLUMNAR.getName()).build();
    }

    public void testSingleValue() throws IOException {
        assertColumnarMatchesXContent(
            mapping(b -> b.startObject(FIELD).field("type", "ip").endObject()),
            columnarSettings(),
            batch("single value", 1L, doc("d1", 1L, "{\"f\":\"192.168.0.1\"}"))
        );
    }

    public void testSingleValueIpv6() throws IOException {
        assertColumnarMatchesXContent(
            mapping(b -> b.startObject(FIELD).field("type", "ip").endObject()),
            columnarSettings(),
            batch("single value ipv6", 1L, doc("d1", 1L, "{\"f\":\"2001:db8::1\"}"))
        );
    }

    public void testAbsentDoc() throws IOException {
        assertColumnarMatchesXContent(
            mapping(b -> b.startObject(FIELD).field("type", "ip").endObject()),
            columnarSettings(),
            batch("absent doc", 1L, doc("d1", 1L, "{}"))
        );
    }

    public void testMixedAbsentPresent() throws IOException {
        assertColumnarMatchesXContent(
            mapping(b -> b.startObject(FIELD).field("type", "ip").endObject()),
            columnarSettings(),
            batch(
                "mixed absent present",
                1L,
                doc("d1", 1L, "{\"f\":\"10.0.0.1\"}"),
                doc("d2", 2L, "{}"),
                doc("d3", 3L, "{\"f\":\"10.0.0.3\"}")
            )
        );
    }

    public void testMultiValueArray() throws IOException {
        assertColumnarMatchesXContent(
            mapping(b -> b.startObject(FIELD).field("type", "ip").endObject()),
            columnarSettings(),
            batch("multi-value array", 1L, doc("d1", 1L, "{\"f\":[\"10.0.0.1\",\"10.0.0.2\"]}"))
        );
    }

    public void testArrayValues() throws IOException {
        assertColumnarMatchesXContent(
            mapping(b -> b.startObject(FIELD).field("type", "ip").endObject()),
            columnarSettings(),
            batch(
                "array values",
                1L,
                doc("d1", 1L, "{\"f\":[\"10.0.0.1\"]}"),
                doc("d2", 2L, "{\"f\":[\"10.0.0.2\",\"10.0.0.3\",\"10.0.0.4\"]}"),
                doc("d3", 3L, "{\"f\":[]}"),
                doc("d4", 4L, "{}")
            )
        );
    }

    public void testExplicitNullNoNullValue() throws IOException {
        assertColumnarMatchesXContent(
            mapping(b -> b.startObject(FIELD).field("type", "ip").endObject()),
            columnarSettings(),
            batch("explicit null no null_value", 1L, doc("d1", 1L, "{\"f\":null}"), doc("d2", 2L, "{}"))
        );
    }

    public void testNullValueSubstitution() throws IOException {
        assertColumnarMatchesXContent(
            mapping(b -> b.startObject(FIELD).field("type", "ip").field("null_value", "0.0.0.0").endObject()),
            columnarSettings(),
            batch("null_value substitution", 1L, doc("d1", 1L, "{\"f\":null}"), doc("d2", 2L, "{\"f\":\"1.2.3.4\"}"), doc("d3", 3L, "{}"))
        );
    }

    public void testArrayContainingNull() throws IOException {
        assertColumnarMatchesXContent(
            mapping(b -> b.startObject(FIELD).field("type", "ip").endObject()),
            columnarSettings(),
            batch("array containing null", 1L, doc("d1", 1L, "{\"f\":[\"10.0.0.1\",null,\"10.0.0.2\"]}"), doc("d2", 2L, "{}"))
        );
    }

    /**
     * A bare null is the field being absent, and so is a null inside the field's own array, unless the index was created before
     * {@link IndexVersions#COLUMNAR_DROPS_NULL_ELEMENTS}, where it keeps its slot. Mixing the shapes in one batch, in random
     * order, checks that the columnar path tells them apart per document the way the row path does.
     */
    public void testBareNullsAndNullArraysInOneBatch() throws IOException {
        assertBareNullsAndNullArraysInOneBatch(IndexVersion.current());
    }

    public void testBareNullsAndNullArraysInOneBatchOnLegacyIndex() throws IOException {
        assertBareNullsAndNullArraysInOneBatch(IndexVersionUtils.getPreviousVersion(IndexVersions.COLUMNAR_DROPS_NULL_ELEMENTS));
    }

    private void assertBareNullsAndNullArraysInOneBatch(IndexVersion version) throws IOException {
        List<String> sources = new ArrayList<>(
            List.of(
                "{\"f\":null}",
                "{\"f\":null}",
                "{\"f\":[null]}",
                "{\"f\":[null,null]}",
                "{\"f\":\"" + NetworkAddress.format(randomIp(randomBoolean())) + "\"}",
                "{\"f\":[\"" + NetworkAddress.format(randomIp(randomBoolean())) + "\",null]}",
                "{}"
            )
        );
        Collections.shuffle(sources, random());
        Doc[] docs = new Doc[sources.size()];
        for (int i = 0; i < docs.length; i++) {
            docs[i] = doc("d" + i, i + 1, sources.get(i));
        }
        assertColumnarMatchesXContent(
            version,
            mapping(b -> b.startObject(FIELD).field("type", "ip").endObject()),
            columnarSettings(),
            batch("bare nulls and null arrays", 1L, docs)
        );
    }

    public void testMixedIpv4Ipv6() throws IOException {
        // IPv4 and IPv6 addresses in the same batch. An IPv4 address stored as IPv4-mapped IPv6 (e.g.
        // ::ffff:192.168.0.1) should encode identically to the plain IPv4 address 192.168.0.1.
        assertColumnarMatchesXContent(
            mapping(b -> b.startObject(FIELD).field("type", "ip").endObject()),
            columnarSettings(),
            batch(
                "mixed ipv4 ipv6",
                1L,
                doc("d1", 1L, "{\"f\":\"192.168.0.1\"}"),
                doc("d2", 2L, "{\"f\":\"2001:db8::1\"}"),
                doc("d3", 3L, "{\"f\":\"::ffff:192.168.0.1\"}")
            )
        );
    }

    public void testDuplicateValuesInArray() throws IOException {
        // Array-order path preserves duplicates (unlike SORTED_UNIQUE).
        assertColumnarMatchesXContent(
            mapping(b -> b.startObject(FIELD).field("type", "ip").endObject()),
            columnarSettings(),
            batch("duplicate values", 1L, doc("d1", 1L, "{\"f\":[\"10.0.0.1\",\"10.0.0.1\",\"10.0.0.2\"]}"))
        );
    }

    public void testNestedArrayFlattening() throws IOException {
        // Nested arrays are flattened, matching the row-path behaviour in DocumentParser.
        assertColumnarMatchesXContent(
            mapping(b -> b.startObject(FIELD).field("type", "ip").endObject()),
            columnarSettings(),
            batch("nested array flattening", 1L, doc("d1", 1L, "{\"f\":[[\"10.0.0.1\",\"10.0.0.2\"],[\"10.0.0.3\"]]}"), doc("d2", 2L, "{}"))
        );
    }

    public void testLargeMixedBatch() throws IOException {
        assertColumnarMatchesXContent(
            mapping(b -> b.startObject(FIELD).field("type", "ip").endObject()),
            columnarSettings(),
            batch(
                "large mixed batch",
                1L,
                doc("d1", 1L, "{\"f\":\"1.1.1.1\"}"),
                doc("d2", 2L, "{}"),
                doc("d3", 3L, "{\"f\":[\"2.2.2.2\",\"3.3.3.3\"]}"),
                doc("d4", 4L, "{\"f\":\"4.4.4.4\"}"),
                doc("d5", 5L, "{}"),
                doc("d6", 6L, "{\"f\":\"2001:db8::cafe\"}"),
                doc("d7", 7L, "{}")
            )
        );
    }

    public void testSingleValueMultiValueFalse() throws IOException {
        assertColumnarMatchesXContent(mapping(b -> {
            b.startObject(FIELD).field("type", "ip");
            b.field("multi_value", false);
            b.endObject();
        }),
            columnarSettings(),
            batch(
                "single value multi_value=false",
                1L,
                doc("d1", 1L, "{\"f\":\"10.0.0.1\"}"),
                doc("d2", 2L, "{}"),
                doc("d3", 3L, "{\"f\":\"10.0.0.3\"}")
            )
        );
    }

    public void testAbsentAndNullMultiValueFalse() throws IOException {
        // Present value, absent doc ({}), and explicit JSON null without null_value -> absent.
        assertColumnarMatchesXContent(mapping(b -> {
            b.startObject(FIELD).field("type", "ip");
            b.field("multi_value", false);
            b.endObject();
        }),
            columnarSettings(),
            batch(
                "absent and null multi_value=false",
                1L,
                doc("d1", 1L, "{\"f\":\"10.0.0.1\"}"),
                doc("d2", 2L, "{}"),
                doc("d3", 3L, "{\"f\":null}")
            )
        );
    }

    public void testNullValueSubstitutionMultiValueFalse() throws IOException {
        assertColumnarMatchesXContent(mapping(b -> {
            b.startObject(FIELD).field("type", "ip").field("null_value", "0.0.0.0");
            b.field("multi_value", false);
            b.endObject();
        }),
            columnarSettings(),
            batch(
                "null_value substitution multi_value=false",
                1L,
                doc("d1", 1L, "{\"f\":null}"),
                doc("d2", 2L, "{\"f\":\"1.2.3.4\"}"),
                doc("d3", 3L, "{}")
            )
        );
    }

    public void testSingleElementArrayMultiValueFalse() throws IOException {
        // A single-element array {"f":["1.1.1.1"]} is a legal value for a multi_value=false field.
        assertColumnarMatchesXContent(mapping(b -> {
            b.startObject(FIELD).field("type", "ip");
            b.field("multi_value", false);
            b.endObject();
        }),
            columnarSettings(),
            batch(
                "single element array multi_value=false",
                1L,
                doc("d1", 1L, "{\"f\":[\"1.1.1.1\"]}"),
                doc("d2", 2L, "{\"f\":[]}"),
                doc("d3", 3L, "{}")
            )
        );
    }

    public void testAllPresentDenseMultiValueFalse() throws IOException {
        // Every doc has an ip value; no absent docs. Exercises the dense (validity==null) wrap.
        assertColumnarMatchesXContent(mapping(b -> {
            b.startObject(FIELD).field("type", "ip");
            b.field("multi_value", false);
            b.endObject();
        }),
            columnarSettings(),
            batch(
                "all present dense multi_value=false",
                1L,
                doc("d1", 1L, "{\"f\":\"10.0.0.1\"}"),
                doc("d2", 2L, "{\"f\":\"10.0.0.2\"}"),
                doc("d3", 3L, "{\"f\":\"10.0.0.3\"}")
            )
        );
    }

    public void testManyMixedPresentAbsentMultiValueFalse() throws IOException {
        assertColumnarMatchesXContent(mapping(b -> {
            b.startObject(FIELD).field("type", "ip");
            b.field("multi_value", false);
            b.endObject();
        }),
            columnarSettings(),
            batch(
                "many mixed present absent multi_value=false",
                1L,
                doc("d1", 1L, "{\"f\":\"1.1.1.1\"}"),
                doc("d2", 2L, "{}"),
                doc("d3", 3L, "{\"f\":\"3.3.3.3\"}"),
                doc("d4", 4L, "{}"),
                doc("d5", 5L, "{\"f\":\"5.5.5.5\"}"),
                doc("d6", 6L, "{\"f\":\"6.6.6.6\"}"),
                doc("d7", 7L, "{}")
            )
        );
    }

    public void testIpv6MultiValueFalse() throws IOException {
        assertColumnarMatchesXContent(mapping(b -> {
            b.startObject(FIELD).field("type", "ip");
            b.field("multi_value", false);
            b.endObject();
        }), columnarSettings(), batch("ipv6 multi_value=false", 1L, doc("d1", 1L, "{\"f\":\"2001:db8::1\"}"), doc("d2", 2L, "{}")));
    }

    public void testIgnoreMalformed() throws IOException {
        assertColumnarMatchesXContent(
            mapping(b -> b.startObject(FIELD).field("type", "ip").field("ignore_malformed", true).endObject()),
            columnarSettings(),
            batch(
                "ignore_malformed",
                1L,
                doc("d1", 1L, "{\"f\":\"not-an-ip\"}"),
                doc("d2", 2L, "{\"f\":\"10.0.0.1\"}"),
                doc("d3", 3L, "{}"),
                doc("d4", 4L, "{\"f\":\"300.1.1.1\"}")
            )
        );
    }

    public void testColumnarDimensionSingleValue() throws IOException {
        assertColumnarMatchesXContent(
            mapping(b -> b.startObject(FIELD).field("type", "ip").field("time_series_dimension", true).endObject()),
            columnarSettings(),
            batch("columnar ip dimension single value", 1L, doc("d1", 1L, "{\"f\":\"10.0.0.1\"}"))
        );
    }

    public void testColumnarDimensionAbsentDoc() throws IOException {
        assertColumnarMatchesXContent(
            mapping(b -> b.startObject(FIELD).field("type", "ip").field("time_series_dimension", true).endObject()),
            columnarSettings(),
            batch(
                "columnar ip dimension absent doc",
                1L,
                doc("d1", 1L, "{\"f\":\"10.0.0.1\"}"),
                doc("d2", 2L, "{}"),
                doc("d3", 3L, "{\"f\":\"10.0.0.3\"}")
            )
        );
    }

    public void testColumnarDimensionIpv4Ipv6Mix() throws IOException {
        assertColumnarMatchesXContent(
            mapping(b -> b.startObject(FIELD).field("type", "ip").field("time_series_dimension", true).endObject()),
            columnarSettings(),
            batch(
                "columnar ip dimension ipv4/ipv6 mix",
                1L,
                doc("d1", 1L, "{\"f\":\"192.168.0.1\"}"),
                doc("d2", 2L, "{\"f\":\"2001:db8::1\"}"),
                doc("d3", 3L, "{\"f\":\"::ffff:192.168.0.1\"}")
            )
        );
    }

    public void testDimensionRoutingPathIsNotColumnar() throws IOException {
        // index.routing_path resolves to ForRoutingPath, whose extractDimensionsWhileMapping() is true, so
        // the row path writes the dimension to the routing fields and the columnar path must refuse.
        final MapperService mapperService = createMapperService(tsdbSettings(IndexMetadata.INDEX_ROUTING_PATH.getKey()), mapping(b -> {
            b.startObject("@timestamp").field("type", "date").endObject();
            b.startObject(FIELD).field("type", "ip").field("time_series_dimension", true).endObject();
        }));
        final FieldMapper mapper = (FieldMapper) mapperService.mappingLookup().getMapper(FIELD);
        assertFalse(
            "a dimension whose routing is extracted while mapping must not be columnar",
            mapper.supportsColumnarParse(mapperService.getIndexSettings(), Set.of())
        );
    }

    public void testTsdbDimensionIsColumnar() throws IOException {
        // TSDB ip dimensions resolve to IndexType.skippers() — SORTED_SET doc values with a RANGE skip
        // index. The columnar batch path now emits native SORTED_SET doc values, so these fields take
        // the columnar path. Routing-path dimensions are still excluded (testDimensionRoutingPathIsNotColumnar).
        final MapperService mapperService = createMapperService(tsdbSettings(IndexMetadata.INDEX_DIMENSIONS.getKey()), mapping(b -> {
            b.startObject("@timestamp").field("type", "date").endObject();
            b.startObject(FIELD).field("type", "ip").field("time_series_dimension", true).endObject();
        }));
        final FieldMapper mapper = (FieldMapper) mapperService.mappingLookup().getMapper(FIELD);
        assertTrue(
            "precondition: TSDB ip dimension must use a SORTED_SET doc-values skipper",
            mapper.fieldType().indexType().hasDocValuesSkipper()
        );
        assertTrue(
            "TSDB ip dimensions now take the columnar path via SORTED_SET emission",
            mapper.supportsColumnarParse(mapperService.getIndexSettings(), Set.of())
        );
    }

    /** A field-level keep mode does not propagate to the multi-field that would otherwise record offsets. */
    public void testTsdbFieldKeepArraysMultiFieldArrayBailsOut() throws IOException {
        assertTsdbKeepModeArrayBailsOut(tsdbKeepSettings(null), b -> {
            b.field("type", "ip").field("synthetic_source_keep", "arrays");
            b.startObject("fields").startObject("sub").field("type", "keyword").endObject().endObject();
        }, "[\"10.0.0.2\",\"10.0.0.1\",\"10.0.0.2\"]");
    }

    /** Under {@code synthetic_source_keep: all} the row path keeps every value of the field in {@code _ignored_source}. */
    public void testTsdbFieldKeepAllArrayBailsOut() throws IOException {
        assertTsdbKeepModeArrayBailsOut(
            tsdbKeepSettings(null),
            b -> b.field("type", "ip").field("synthetic_source_keep", "all"),
            "[\"10.0.0.2\",\"10.0.0.1\"]"
        );
    }

    /**
     * Under {@code synthetic_source_keep: all} the row path copies every value of the field, scalars included, into
     * {@code _ignored_source}, which the columnar path does not write, so the field is not eligible for the columnar path at all.
     * Without the setting the same field is.
     */
    public void testTsdbFieldKeepAllIsNotColumnar() throws IOException {
        for (boolean keepAll : new boolean[] { false, true }) {
            final var mapperService = createMapperService(tsdbKeepSettings(null), mapping(b -> {
                b.startObject("@timestamp").field("type", "date").endObject();
                b.startObject("dim").field("type", "keyword").field("time_series_dimension", true).endObject();
                b.startObject(FIELD).field("type", "ip");
                if (keepAll) {
                    b.field("synthetic_source_keep", "all");
                }
                b.endObject();
            }));
            final FieldMapper mapper = (FieldMapper) mapperService.mappingLookup().getMapper(FIELD);
            assertEquals(
                "keep all: " + keepAll,
                keepAll == false,
                mapper.supportsColumnarParse(mapperService.getIndexSettings(), Set.of())
            );
        }
    }

    /**
     * {@code f} is a plain {@code ip} field next to a keyword dimension, so its row-path handling of arrays is decided by
     * {@code synthetic_source_keep} rather than by being a dimension.
     */
    private static Settings tsdbKeepSettings(String indexKeep) {
        final Settings.Builder builder = Settings.builder()
            .put(IndexSettings.MODE.getKey(), IndexMode.TIME_SERIES.getName())
            .putList(IndexMetadata.INDEX_DIMENSIONS.getKey(), "dim")
            .put(IndexSettings.TIME_SERIES_START_TIME.getKey(), "-9999-01-01T00:00:00Z")
            .put(IndexSettings.TIME_SERIES_END_TIME.getKey(), "9999-01-01T00:00:00Z");
        if (indexKeep != null) {
            builder.put(Mapper.SYNTHETIC_SOURCE_KEEP_INDEX_SETTING.getKey(), indexKeep);
        }
        return builder.build();
    }

    /**
     * Maps one {@code f} array under a keep mode the row path honours by writing {@code _ignored_source} (or offsets), which the
     * columnar path does not, and asserts the batch is refused so it falls back to the row path.
     */
    private void assertTsdbKeepModeArrayBailsOut(
        Settings settings,
        CheckedConsumer<XContentBuilder, IOException> fieldMapping,
        String array
    ) throws IOException {
        final var mapperService = createMapperService(settings, mapping(b -> {
            b.startObject("@timestamp").field("type", "date").endObject();
            b.startObject("dim").field("type", "keyword").field("time_series_dimension", true).endObject();
            b.startObject(FIELD);
            fieldMapping.accept(b);
            b.endObject();
        }));
        final UnsupportedOperationException ex = expectThrows(
            UnsupportedOperationException.class,
            () -> mapColumnarLeaf(mapperService, FIELD, "{\"@timestamp\":1705320000000,\"f\":" + array + "}")
        );
        assertTrue(ex.getMessage(), ex.getMessage().contains("may keep array source outside a strict-columnar index mode"));
    }

    /** TIME_SERIES settings listing {@code f} under the given dimension-source setting. */
    private static Settings tsdbSettings(String dimensionSettingKey) {
        return Settings.builder()
            .put(IndexSettings.MODE.getKey(), IndexMode.TIME_SERIES.getName())
            .putList(dimensionSettingKey, FIELD)
            .put(IndexSettings.TIME_SERIES_START_TIME.getKey(), "-9999-01-01T00:00:00Z")
            .put(IndexSettings.TIME_SERIES_END_TIME.getKey(), "9999-01-01T00:00:00Z")
            .build();
    }

    public void testMultiValueViolationBailsOutOfColumnarPath() throws IOException {
        // Two values for a multi_value=false field: mapColumnBatch must throw so that
        // ShardBatchMapper falls back to the row path, which raises the correct
        // on_failure=FAIL document-level error instead.
        final var mapperService = createMapperService(columnarSettings(), mapping(b -> {
            b.startObject(FIELD).field("type", "ip");
            b.field("multi_value", false);
            b.endObject();
        }));
        expectThrows(UnsupportedOperationException.class, () -> mapColumnarLeaf(mapperService, FIELD, "{\"f\":[\"1.1.1.1\",\"2.2.2.2\"]}"));
    }

    public void testNullabilityViolationBailsOutOfColumnarPath() throws IOException {
        // A null value for a nullability=false field: mapColumnBatch must throw so that
        // ShardBatchMapper falls back to the row path, which raises the correct
        // on_failure=FAIL document-level error instead.
        final var mapperService = createMapperService(columnarSettings(), mapping(b -> {
            b.startObject(FIELD).field("type", "ip");
            b.field("nullability", false);
            b.endObject();
        }));
        expectThrows(
            UnsupportedOperationException.class,
            () -> mapColumnarLeaf(mapperService, FIELD, "{\"f\":\"1.1.1.1\"}", "{\"f\":null}")
        );
    }

    /** A nullability=false field that is missing, null, or an array with no non-null value goes in _ignored under on_failure=ignore. */
    public void testRequiredFieldWithoutValueIsIgnored() throws IOException {
        final String ips = "[\""
            + NetworkAddress.format(randomIp(randomBoolean()))
            + "\",\""
            + NetworkAddress.format(randomIp(randomBoolean()))
            + "\"]";
        assertColumnarMatchesXContent(
            mapping(b -> b.startObject(FIELD).field("type", "ip").field("nullability", false).endObject()),
            Settings.builder().put(columnarSettings()).put(FieldMapper.DOC_VALUES_ON_FAILURE_SETTING.getKey(), "ignore").build(),
            batch(
                "required field without a value",
                1L,
                doc("d1", 1L, "{\"f\":" + ips + "}"),
                doc("d2", 2L, "{\"f\":" + randomFrom("[]", "[[]]", "[null]", "[null,null]") + "}")
            ),
            batch("missing and null", 1L, doc("d1", 1L, "{\"f\":" + ips + "}"), doc("d2", 2L, "{}"), doc("d3", 3L, "{\"f\":null}"))
        );
    }

    public void testIpParentWithKeywordSubField() throws IOException {
        assertColumnarMatchesXContent(mapping(b -> {
            b.startObject(FIELD).field("type", "ip");
            b.startObject("fields").startObject("raw").field("type", "keyword").endObject().endObject();
            b.endObject();
        }),
            columnarSettings(),
            batch(
                "ip parent, keyword sub-field",
                1L,
                doc("d1", 1L, "{\"f\":\"192.168.0.1\"}"),
                doc("d2", 2L, "{\"f\":[\"10.0.0.1\",\"10.0.0.2\"]}"),
                doc("d3", 3L, "{}")
            )
        );
    }

    // =========================================================================
    // TSDB / SORTED_SET: ip fields in TIME_SERIES index mode
    //
    // TSDB ip dimensions resolve to IndexType.skippers() — SORTED_SET doc values with a RANGE skip
    // index. The columnar batch path now emits SORTED_SET directly via LuceneBinaryColumn.of with the
    // sentinel-derived SORTED_SET_DV_SKIPPER_FIELD_TYPE constant.
    // =========================================================================

    private static final BytesRef IP_TSID = new BytesRef(new byte[] { 0x20, 0x30, 0x40, 0x50, 0x60 });
    private static final int IP_ROUTING_HASH = 23;
    private static final String IP_ROUTING = TimeSeriesRoutingHashFieldMapper.encode(IP_ROUTING_HASH);
    // epoch millis: 2025-06-01T00:00:00.000Z
    private static final long IP_TS_A = 1748736000000L;

    /**
     * TIME_SERIES settings with {@code f} (ip) as the only dimension.
     */
    private static Settings tsdbIpSettings() {
        return Settings.builder()
            .put(IndexSettings.MODE.getKey(), IndexMode.TIME_SERIES.getName())
            .putList(IndexMetadata.INDEX_DIMENSIONS.getKey(), FIELD)
            .put(IndexSettings.TIME_SERIES_START_TIME.getKey(), "-9999-01-01T00:00:00Z")
            .put(IndexSettings.TIME_SERIES_END_TIME.getKey(), "9999-01-01T00:00:00Z")
            .build();
    }

    private static String ipTsdbId(long tsMillis) {
        return TsidExtractingIdFieldMapper.createSyntheticId(IP_TSID, tsMillis, IP_ROUTING_HASH);
    }

    public void testTsdbSingleValue() throws IOException {
        // One IP value per document: scalar STRING column, zero-copy applies, SORTED_SET field type.
        assertColumnarMatchesXContent(mapping(b -> {
            b.startObject("@timestamp").field("type", "date").endObject();
            b.startObject(FIELD).field("type", "ip").field("time_series_dimension", true).endObject();
        }),
            tsdbIpSettings(),
            batch(
                "TSDB ip single value",
                1L,
                doc(ipTsdbId(IP_TS_A), IP_ROUTING, IP_TSID, 1L, "{\"f\":\"192.168.0.1\",\"@timestamp\":" + IP_TS_A + "}"),
                doc(ipTsdbId(IP_TS_A + 1000L), IP_ROUTING, IP_TSID, 2L, "{\"f\":\"10.0.0.1\",\"@timestamp\":" + (IP_TS_A + 1000L) + "}"),
                doc(ipTsdbId(IP_TS_A + 2000L), IP_ROUTING, IP_TSID, 3L, "{\"@timestamp\":" + (IP_TS_A + 2000L) + "}")
            )
        );
    }

    public void testTsdbSingleValueIpv6() throws IOException {
        assertColumnarMatchesXContent(mapping(b -> {
            b.startObject("@timestamp").field("type", "date").endObject();
            b.startObject(FIELD).field("type", "ip").field("time_series_dimension", true).endObject();
        }),
            tsdbIpSettings(),
            batch(
                "TSDB ip single value IPv6",
                1L,
                doc(ipTsdbId(IP_TS_A), IP_ROUTING, IP_TSID, 1L, "{\"f\":\"2001:db8::1\",\"@timestamp\":" + IP_TS_A + "}"),
                doc(ipTsdbId(IP_TS_A + 1000L), IP_ROUTING, IP_TSID, 2L, "{\"f\":\"::1\",\"@timestamp\":" + (IP_TS_A + 1000L) + "}")
            )
        );
    }

    public void testTsdbArrayValues() throws IOException {
        // Multi-valued document: SORTED_SET receives one value per element, deduplicates per doc.
        assertColumnarMatchesXContent(mapping(b -> {
            b.startObject("@timestamp").field("type", "date").endObject();
            b.startObject(FIELD).field("type", "ip").field("time_series_dimension", true).endObject();
        }),
            tsdbIpSettings(),
            batch(
                "TSDB ip array values",
                1L,
                doc(ipTsdbId(IP_TS_A), IP_ROUTING, IP_TSID, 1L, "{\"f\":[\"192.168.0.1\",\"192.168.0.2\"],\"@timestamp\":" + IP_TS_A + "}"),
                doc(ipTsdbId(IP_TS_A + 1000L), IP_ROUTING, IP_TSID, 2L, "{\"f\":\"10.0.0.1\",\"@timestamp\":" + (IP_TS_A + 1000L) + "}"),
                doc(ipTsdbId(IP_TS_A + 2000L), IP_ROUTING, IP_TSID, 3L, "{\"@timestamp\":" + (IP_TS_A + 2000L) + "}")
            )
        );
    }

    public void testTsdbNullValue() throws IOException {
        // null_value substitution: explicit null becomes the configured null_value on both paths.
        assertColumnarMatchesXContent(mapping(b -> {
            b.startObject("@timestamp").field("type", "date").endObject();
            b.startObject(FIELD).field("type", "ip").field("time_series_dimension", true).field("null_value", "0.0.0.0").endObject();
        }),
            tsdbIpSettings(),
            batch(
                "TSDB ip null_value",
                1L,
                doc(ipTsdbId(IP_TS_A), IP_ROUTING, IP_TSID, 1L, "{\"f\":null,\"@timestamp\":" + IP_TS_A + "}"),
                doc(ipTsdbId(IP_TS_A + 1000L), IP_ROUTING, IP_TSID, 2L, "{\"f\":\"192.168.1.1\",\"@timestamp\":" + (IP_TS_A + 1000L) + "}")
            )
        );
    }

    public void testNullValueMultiValueFalseRejectsTwoValues() throws IOException {
        // Pins the pre-existing null_value bug fix: ["192.168.0.1", null] on a multi_value=false
        // ip field with a null_value configured used to write two values instead of bailing.
        // The multi-value check now runs before null_value substitution.
        final MapperService mapperService = createMapperService(columnarSettings(), mapping(b -> {
            b.startObject(FIELD).field("type", "ip").field("multi_value", false).field("null_value", "0.0.0.0").endObject();
        }));
        expectThrows(UnsupportedOperationException.class, () -> mapColumnarLeaf(mapperService, FIELD, "{\"f\":[\"192.168.0.1\",null]}"));
    }

    public void testNullValueMultiValueFalseNullFirstRejectsTwoValues() throws IOException {
        // Regression: [null, "192.168.0.1"] on a multi_value=false field with null_value must also
        // be rejected. The null element is substituted (first write), so the subsequent real IP is a
        // second value and must trigger the multi_value=false violation.
        final MapperService mapperService = createMapperService(columnarSettings(), mapping(b -> {
            b.startObject(FIELD).field("type", "ip").field("multi_value", false).field("null_value", "0.0.0.0").endObject();
        }));
        expectThrows(UnsupportedOperationException.class, () -> mapColumnarLeaf(mapperService, FIELD, "{\"f\":[null,\"192.168.0.1\"]}"));
    }

    private static XContentBuilder ignoreMalformedMapping(XContentBuilder b, boolean multiValue) throws IOException {
        return b.startObject(FIELD).field("type", "ip").field("ignore_malformed", true).field("multi_value", multiValue).endObject();
    }

    /** Malformed elements, including numbers and booleans, take no array-order slot. */
    public void testIgnoreMalformedInArrays() throws IOException {
        assertColumnarMatchesXContent(
            mapping(b -> ignoreMalformedMapping(b, true)),
            columnarSettings(),
            batch(
                "ignore_malformed arrays",
                1L,
                doc("d1", 1L, "{\"f\":[\"bad\",\"10.0.0.2\",\"10.0.0.1\"]}"),
                doc("d2", 2L, "{\"f\":[\"10.0.0.2\",\"bad\",\"10.0.0.2\"]}"),
                doc("d3", 3L, "{\"f\":[\"10.0.0.1\",\"2001:db8::1\",\"bad\"]}"),
                doc("d4", 4L, "{\"f\":[\"zzz\",\"aaa\",\"mmm\"]}"),
                doc("d5", 5L, "{\"f\":[\"bad\"]}"),
                doc("d6", 6L, "{\"f\":[\"10.0.0.9\",\"bad1\",\"10.0.0.8\",\"bad2\"]}"),
                doc("d7", 7L, "{}"),
                doc("d8", 8L, "{\"f\":[1,2,3]}"),
                doc("d9", 9L, "{\"f\":[1.5,2.5,\"10.0.0.1\"]}"),
                doc("d10", 10L, "{\"f\":[\"bad\",true,12345,\"10.0.0.2\"]}"),
                doc("d11", 11L, "{\"f\":[\"10.0.0.3\",null,5000000000]}"),
                doc("d12", 12L, "{\"f\":[false,null]}"),
                doc("d13", 13L, "{\"f\":[1.50,2e3,\"10.0.0.1\"]}")
            )
        );
    }

    // =========================================================================
    // Points indexing (index: true). The columnar path emits a points column next to the doc values.
    // =========================================================================

    public void testIndexedSingleAndArrayValues() throws IOException {
        // Default multi_value: the ordered path, which builds a separate points column.
        assertColumnarMatchesXContent(
            mapping(b -> b.startObject(FIELD).field("type", "ip").field("index", true).endObject()),
            columnarSettings(),
            batch(
                "indexed ip values",
                1L,
                doc("d1", 1L, "{\"f\":\"192.168.0.1\"}"),
                doc("d2", 2L, "{\"f\":[\"10.0.0.2\",\"10.0.0.1\",\"10.0.0.2\"]}"),
                doc("d3", 3L, "{\"f\":[]}"),
                doc("d4", 4L, "{}"),
                doc("d5", 5L, "{\"f\":[\"2001:db8::1\",\"10.0.0.1\"]}")
            )
        );
    }

    public void testIndexedNulls() throws IOException {
        assertIndexedNulls(IndexVersion.current());
    }

    /**
     * Before {@link IndexVersions#COLUMNAR_IP_FIELD} an indexed ip field keeps its values in the legacy array-order blob, with a null
     * element in its slot, and its counts in a column of their own; the points column has to sit next to both.
     */
    public void testIndexedNullsOnLegacyIndex() throws IOException {
        assertIndexedNulls(IndexVersionUtils.getPreviousVersion(IndexVersions.COLUMNAR_DROPS_NULL_ELEMENTS));
    }

    private void assertIndexedNulls(IndexVersion version) throws IOException {
        final XContentBuilder mapping = mapping(b -> b.startObject(FIELD).field("type", "ip").field("index", true).endObject());
        assertLegacyFormatIfBefore(version, mapping);
        assertColumnarMatchesXContent(
            version,
            mapping,
            columnarSettings(),
            batch(
                "indexed ip nulls",
                1L,
                doc("d1", 1L, "{\"f\":null}"),
                doc("d2", 2L, "{\"f\":[\"10.0.0.1\",null,\"10.0.0.2\"]}"),
                doc("d3", 3L, "{\"f\":[null]}"),
                doc("d4", 4L, "{}"),
                doc("d5", 5L, "{\"f\":[\"10.0.0.1\",null,\"10.0.0.1\"]}"),
                doc("d6", 6L, "{\"f\":[null,null]}")
            )
        );
    }

    public void testIndexedNullValueSubstitution() throws IOException {
        assertIndexedNullValueSubstitution(IndexVersion.current());
    }

    public void testIndexedNullValueSubstitutionOnLegacyIndex() throws IOException {
        assertIndexedNullValueSubstitution(IndexVersionUtils.getPreviousVersion(IndexVersions.COLUMNAR_DROPS_NULL_ELEMENTS));
    }

    private void assertIndexedNullValueSubstitution(IndexVersion version) throws IOException {
        final XContentBuilder mapping = mapping(
            b -> b.startObject(FIELD).field("type", "ip").field("index", true).field("null_value", "0.0.0.0").endObject()
        );
        assertLegacyFormatIfBefore(version, mapping);
        assertColumnarMatchesXContent(
            version,
            mapping,
            columnarSettings(),
            batch(
                "indexed ip null_value",
                1L,
                doc("d1", 1L, "{\"f\":null}"),
                doc("d2", 2L, "{\"f\":[\"1.2.3.4\",null]}"),
                doc("d3", 3L, "{\"f\":\"1.2.3.4\"}"),
                doc("d4", 4L, "{}"),
                doc("d5", 5L, "{\"f\":[\"1.2.3.4\",null,\"1.2.3.4\",null]}"),
                doc("d6", 6L, "{\"f\":[null,null]}")
            )
        );
    }

    /** Pins that a version before {@link IndexVersions#COLUMNAR_DROPS_NULL_ELEMENTS} really takes the legacy array-order format. */
    private void assertLegacyFormatIfBefore(IndexVersion version, XContentBuilder mapping) throws IOException {
        if (version.before(IndexVersions.COLUMNAR_DROPS_NULL_ELEMENTS) == false) {
            return;
        }
        final MapperService mapperService = createMapperService(version, columnarSettings(), mapping);
        final IpFieldMapper.IpFieldType fieldType = (IpFieldMapper.IpFieldType) mapperService.fieldType(FIELD);
        assertTrue("precondition: the field has points", fieldType.indexType().hasPoints());
        assertEquals(BinaryDocValuesFormat.ARRAY_ORDER_INLINE_NULL, fieldType.binaryFormat());
    }

    public void testIndexedMultiValueFalse() throws IOException {
        // multi_value=false: the unordered path, where the doc-values data also backs the points column.
        assertColumnarMatchesXContent(
            mapping(b -> b.startObject(FIELD).field("type", "ip").field("index", true).field("multi_value", false).endObject()),
            columnarSettings(),
            batch(
                "indexed ip multi_value=false",
                1L,
                doc("d1", 1L, "{\"f\":\"10.0.0.1\"}"),
                doc("d2", 2L, "{}"),
                doc("d3", 3L, "{\"f\":\"2001:db8::1\"}"),
                doc("d4", 4L, "{\"f\":null}")
            )
        );
    }

    public void testIndexedNullValueMultiValueFalse() throws IOException {
        assertColumnarMatchesXContent(
            mapping(
                b -> b.startObject(FIELD)
                    .field("type", "ip")
                    .field("index", true)
                    .field("multi_value", false)
                    .field("null_value", "0.0.0.0")
                    .endObject()
            ),
            columnarSettings(),
            batch("indexed ip null_value multi_value=false", 1L, doc("d1", 1L, "{\"f\":null}"), doc("d2", 2L, "{\"f\":\"1.2.3.4\"}"))
        );
    }

    public void testIndexedIgnoreMalformed() throws IOException {
        // A malformed element indexes neither a doc value nor a point.
        assertColumnarMatchesXContent(mapping(b -> {
            b.startObject(FIELD).field("type", "ip").field("index", true).field("ignore_malformed", true).endObject();
        }),
            columnarSettings(),
            batch(
                "indexed ip ignore_malformed",
                1L,
                doc("d1", 1L, "{\"f\":[\"bad\",\"10.0.0.2\",\"10.0.0.1\"]}"),
                doc("d2", 2L, "{\"f\":\"bad\"}"),
                doc("d3", 3L, "{\"f\":[\"zzz\",\"aaa\"]}"),
                doc("d4", 4L, "{\"f\":\"10.0.0.3\"}")
            )
        );
    }

    public void testIndexedTsdbNonDimension() throws IOException {
        // A plain ip in a TSDB index has SORTED_SET doc values with points: the unordered path.
        final Settings settings = Settings.builder()
            .put(IndexSettings.MODE.getKey(), IndexMode.TIME_SERIES.getName())
            .putList(IndexMetadata.INDEX_DIMENSIONS.getKey(), "dim")
            .put(IndexSettings.TIME_SERIES_START_TIME.getKey(), "-9999-01-01T00:00:00Z")
            .put(IndexSettings.TIME_SERIES_END_TIME.getKey(), "9999-01-01T00:00:00Z")
            .build();
        final MapperService mapperService = createMapperService(settings, mapping(b -> {
            b.startObject("@timestamp").field("type", "date").endObject();
            b.startObject("dim").field("type", "keyword").field("time_series_dimension", true).endObject();
            b.startObject(FIELD).field("type", "ip").field("index", true).endObject();
        }));
        final FieldMapper mapper = (FieldMapper) mapperService.mappingLookup().getMapper(FIELD);
        assertTrue("precondition: the field has points", mapper.fieldType().indexType().hasPoints());
        assertTrue(mapper.supportsColumnarParse(mapperService.getIndexSettings(), Set.of()));
    }

    public void testIndexedTsdbNonDimensionMatchesRowPath() throws IOException {
        // Same mapping as above, but compare output: SORTED_SET doc values plus points, including duplicates and null_value.
        final Settings settings = Settings.builder()
            .put(IndexSettings.MODE.getKey(), IndexMode.TIME_SERIES.getName())
            .putList(IndexMetadata.INDEX_DIMENSIONS.getKey(), "dim")
            .put(IndexSettings.TIME_SERIES_START_TIME.getKey(), "-9999-01-01T00:00:00Z")
            .put(IndexSettings.TIME_SERIES_END_TIME.getKey(), "9999-01-01T00:00:00Z")
            .build();
        assertColumnarMatchesXContent(mapping(b -> {
            b.startObject("@timestamp").field("type", "date").endObject();
            b.startObject("dim").field("type", "keyword").field("time_series_dimension", true).endObject();
            b.startObject(FIELD).field("type", "ip").field("index", true).field("null_value", "0.0.0.0").endObject();
        }),
            settings,
            batch(
                "TSDB indexed non-dimension ip",
                1L,
                doc(ipTsdbId(IP_TS_A), IP_ROUTING, IP_TSID, 1L, tsdbNonDimensionSource("\"10.0.0.1\"", IP_TS_A)),
                doc(
                    ipTsdbId(IP_TS_A + 1000L),
                    IP_ROUTING,
                    IP_TSID,
                    2L,
                    tsdbNonDimensionSource("[\"10.0.0.2\",\"10.0.0.1\",\"10.0.0.2\"]", IP_TS_A + 1000L)
                ),
                doc(ipTsdbId(IP_TS_A + 2000L), IP_ROUTING, IP_TSID, 3L, tsdbNonDimensionSource("\"2001:db8::1\"", IP_TS_A + 2000L)),
                doc(ipTsdbId(IP_TS_A + 3000L), IP_ROUTING, IP_TSID, 4L, tsdbNonDimensionSource("null", IP_TS_A + 3000L)),
                doc(ipTsdbId(IP_TS_A + 4000L), IP_ROUTING, IP_TSID, 5L, "{\"dim\":\"a\",\"@timestamp\":" + (IP_TS_A + 4000L) + "}")
            )
        );
    }

    private static String tsdbNonDimensionSource(String ipValue, long timestamp) {
        return "{\"dim\":\"a\",\"f\":" + ipValue + ",\"@timestamp\":" + timestamp + "}";
    }

    public void testIndexedTsdbDimension() throws IOException {
        // A dimension ip field with points: SORTED_SET plus skipper doc values, and a point per value.
        assertColumnarMatchesXContent(mapping(b -> {
            b.startObject("@timestamp").field("type", "date").endObject();
            b.startObject(FIELD).field("type", "ip").field("time_series_dimension", true).field("index", true).endObject();
        }),
            tsdbIpSettings(),
            batch(
                "TSDB indexed dimension ip",
                1L,
                doc(ipTsdbId(IP_TS_A), IP_ROUTING, IP_TSID, 1L, "{\"f\":\"192.168.0.1\",\"@timestamp\":" + IP_TS_A + "}"),
                doc(ipTsdbId(IP_TS_A + 1000L), IP_ROUTING, IP_TSID, 2L, "{\"f\":\"2001:db8::1\",\"@timestamp\":" + (IP_TS_A + 1000L) + "}"),
                doc(ipTsdbId(IP_TS_A + 2000L), IP_ROUTING, IP_TSID, 3L, "{\"@timestamp\":" + (IP_TS_A + 2000L) + "}")
            )
        );
    }

    public void testIndexedIgnoreMalformedWithNullValueInArrays() throws IOException {
        // Malformed elements add no point; null elements add the null_value point; duplicates keep one point per value.
        assertColumnarMatchesXContent(
            mapping(
                b -> b.startObject(FIELD)
                    .field("type", "ip")
                    .field("index", true)
                    .field("ignore_malformed", true)
                    .field("null_value", "0.0.0.0")
                    .endObject()
            ),
            columnarSettings(),
            batch(
                "indexed ip ignore_malformed and null_value arrays",
                1L,
                doc("d1", 1L, "{\"f\":[\"bad\",null,\"10.0.0.2\",null]}"),
                doc("d2", 2L, "{\"f\":[\"10.0.0.1\",\"bad\",\"10.0.0.1\"]}"),
                doc("d3", 3L, "{\"f\":\"bad\"}"),
                doc("d4", 4L, "{\"f\":null}"),
                doc("d5", 5L, "{}")
            )
        );
    }

    /** A document of the round-trip tests: its JSON source, and the distinct addresses it must index as points and doc values. */
    private record IpDoc(String json, Set<String> addresses) {}

    private static IpDoc ipDoc(String json, String... addresses) {
        return new IpDoc("{\"f\":" + json + "}", Set.of(addresses));
    }

    private static final List<IpDoc> ROUND_TRIP_DOCS = List.of(
        ipDoc("\"192.168.0.1\"", "192.168.0.1"),
        ipDoc("[\"10.0.0.2\",\"10.0.0.1\",\"10.0.0.2\"]", "10.0.0.1", "10.0.0.2"),
        ipDoc("[\"2001:db8::1\",\"10.0.0.1\"]", "2001:db8::1", "10.0.0.1"),
        ipDoc("[]"),
        new IpDoc("{}", Set.of()),
        ipDoc("\"2001:db8::2\"", "2001:db8::2")
    );

    private static final IpDoc NULL_DOC = ipDoc("null");

    private static final IpDoc NULL_ELEMENTS_DOC = ipDoc("[\"10.0.0.1\",null,\"10.0.0.1\",null]", "10.0.0.1");

    /** What one {@link IndexingStrategy} leaves in the index: the documents a point-only query matches, and the doc values of each. */
    private record IndexedIps(Map<String, List<Integer>> pointHits, List<List<String>> docValues) {}

    /** The writer configuration the engine builds: the per-field codec decides the doc values format of each field from the mapping. */
    private static IndexWriterConfig indexWriterConfig(MapperService mapperService) {
        return new IndexWriterConfig(IndexShard.buildIndexAnalyzer(mapperService)).setMergePolicy(new LogDocMergePolicy())
            .setCodec(
                new PerFieldMapperCodec(
                    Lucene104Codec.Mode.BEST_SPEED,
                    ElasticsearchStoredFieldsFormat.Mode.LUCENE,
                    ElasticsearchStoredFieldsFormat.Mode.LUCENE,
                    mapperService,
                    BigArrays.NON_RECYCLING_INSTANCE,
                    null
                )
            );
    }

    private IndexedIps indexAndRead(MapperService mapperService, IndexingStrategy strategy, List<IpDoc> docs, Set<String> probes)
        throws IOException {
        final IpFieldMapper.IpFieldType fieldType = (IpFieldMapper.IpFieldType) mapperService.fieldType(FIELD);
        // NOTE: newDirectory() keeps every directory referenced until the suite ends; a plain wrapper is released on close.
        try (
            Directory directory = new MockDirectoryWrapper(random(), new ByteBuffersDirectory());
            IndexWriter indexWriter = new IndexWriter(directory, indexWriterConfig(mapperService))
        ) {
            final IndexingStrategy.Outcome outcome = strategy.index(mapperService, indexWriter, docs.stream().map(IpDoc::json).toList(), 0);
            if (strategy == IndexingStrategy.BATCH) {
                assertTrue("the batch path must index these documents: " + outcome.fallbackReason(), outcome.batched());
            }
            indexWriter.commit();
            try (DirectoryReader reader = DirectoryReader.open(indexWriter)) {
                assertEquals("one segment, so a document id is its position", 1, reader.leaves().size());
                final IndexSearcher searcher = new IndexSearcher(reader);
                final SearchExecutionContext context = createSearchExecutionContext(mapperService);
                final Map<String, List<Integer>> pointHits = new TreeMap<>();
                for (String probe : probes) {
                    final Query query = fieldType.termsQuery(List.of(probe), context);
                    assertThat(
                        "a terms query on an indexed ip field is answered by the points alone",
                        query,
                        instanceOf(PointInSetQuery.class)
                    );
                    final List<Integer> hits = new ArrayList<>();
                    for (ScoreDoc hit : searcher.search(query, docs.size()).scoreDocs) {
                        hits.add(hit.doc);
                    }
                    Collections.sort(hits);
                    pointHits.put(probe, hits);
                }
                final List<List<String>> docValues = new ArrayList<>();
                final IndexFieldData<?> fieldData = fieldType.fielddataBuilder(FieldDataContext.noRuntimeFields("index", "test"))
                    .build(new IndexFieldDataCache.None(), new NoneCircuitBreakerService());
                final SortableBinaryDocValues values = fieldData.load(reader.leaves().getFirst()).getBytesValues();
                for (int doc = 0; doc < docs.size(); doc++) {
                    final List<String> formatted = new ArrayList<>();
                    if (values.advanceExact(doc)) {
                        for (int v = values.docValueCount(); v > 0; v--) {
                            formatted.add(DocValueFormat.IP.format(values.nextValue()));
                        }
                    }
                    Collections.sort(formatted);
                    docValues.add(formatted);
                }
                return new IndexedIps(pointHits, docValues);
            }
        }
    }

    /**
     * Indexes the documents as parsed documents and as a batch, flushes, and checks that the batch leaves the same index: a point-only
     * terms query matches the same documents for every address, and the doc values read back the same, including the arrays, the
     * missing fields and the nulls. The expected addresses also pin what both of them index, so that they cannot agree on a mistake.
     * The values of a document are compared as distinct addresses, because how a format keeps a duplicate is its own business.
     */
    private void assertIndexedRoundTrip(MapperService mapperService, List<IpDoc> docs) throws IOException {
        final Set<String> probes = new TreeSet<>(Set.of("192.0.2.99"));
        docs.forEach(doc -> probes.addAll(doc.addresses()));
        final IndexedIps rows = indexAndRead(mapperService, IndexingStrategy.DOCUMENT, docs, probes);
        final IndexedIps batch = indexAndRead(mapperService, IndexingStrategy.BATCH, docs, probes);
        assertEquals("point hits of the batch and of the parsed documents", rows.pointHits(), batch.pointHits());
        assertEquals("doc values of the batch and of the parsed documents", rows.docValues(), batch.docValues());
        for (String probe : probes) {
            final List<Integer> expected = new ArrayList<>();
            for (int i = 0; i < docs.size(); i++) {
                if (docs.get(i).addresses().contains(probe)) {
                    expected.add(i);
                }
            }
            assertEquals("documents with a point for [" + probe + "]", expected, batch.pointHits().get(probe));
        }
        for (int i = 0; i < docs.size(); i++) {
            assertEquals("distinct doc values of document " + i, docs.get(i).addresses(), new TreeSet<>(batch.docValues().get(i)));
        }
    }

    public void testIndexedRoundTripOrdered() throws IOException {
        // Default multi_value: the ordered path, which builds a separate points column.
        final MapperService mapperService = createMapperService(
            columnarSettings(),
            mapping(b -> b.startObject(FIELD).field("type", "ip").field("index", true).endObject())
        );
        assertEquals(BinaryDocValuesFormat.COLUMNAR_PAYLOAD, ((IpFieldMapper.IpFieldType) mapperService.fieldType(FIELD)).binaryFormat());
        final List<IpDoc> docs = new ArrayList<>(ROUND_TRIP_DOCS);
        docs.add(NULL_DOC);
        docs.add(NULL_ELEMENTS_DOC);
        assertIndexedRoundTrip(mapperService, docs);
    }

    public void testIndexedRoundTripOrderedWithNullValue() throws IOException {
        final MapperService mapperService = createMapperService(
            columnarSettings(),
            mapping(b -> b.startObject(FIELD).field("type", "ip").field("index", true).field("null_value", "0.0.0.0").endObject())
        );
        final List<IpDoc> docs = new ArrayList<>(ROUND_TRIP_DOCS);
        docs.add(ipDoc("null", "0.0.0.0"));
        docs.add(ipDoc("[\"10.0.0.1\",null,\"10.0.0.1\",null]", "10.0.0.1", "0.0.0.0"));
        assertIndexedRoundTrip(mapperService, docs);
    }

    public void testIndexedRoundTripOrderedOnLegacyIndex() throws IOException {
        // Legacy array-order blob with a slot for each null element, a counts column and the points column.
        final IndexVersion version = IndexVersionUtils.getPreviousVersion(IndexVersions.COLUMNAR_DROPS_NULL_ELEMENTS);
        final boolean withNullValue = randomBoolean();
        final MapperService mapperService = createMapperService(version, columnarSettings(), mapping(b -> {
            b.startObject(FIELD).field("type", "ip").field("index", true);
            if (withNullValue) {
                b.field("null_value", "0.0.0.0");
            }
            b.endObject();
        }));
        assertEquals(
            BinaryDocValuesFormat.ARRAY_ORDER_INLINE_NULL,
            ((IpFieldMapper.IpFieldType) mapperService.fieldType(FIELD)).binaryFormat()
        );
        final List<IpDoc> docs = new ArrayList<>(ROUND_TRIP_DOCS);
        if (withNullValue) {
            docs.add(ipDoc("null", "0.0.0.0"));
            docs.add(ipDoc("[\"10.0.0.1\",null,\"10.0.0.1\",null]", "10.0.0.1", "0.0.0.0"));
        } else {
            docs.add(NULL_DOC);
            docs.add(NULL_ELEMENTS_DOC);
        }
        assertIndexedRoundTrip(mapperService, docs);
    }

    public void testIndexedRoundTripMultiValueFalse() throws IOException {
        // multi_value=false: the unordered path, where the doc-values data also backs the points column.
        final MapperService mapperService = createMapperService(
            columnarSettings(),
            mapping(b -> b.startObject(FIELD).field("type", "ip").field("index", true).field("multi_value", false).endObject())
        );
        assertIndexedRoundTrip(
            mapperService,
            List.of(
                ipDoc("\"10.0.0.1\"", "10.0.0.1"),
                new IpDoc("{}", Set.of()),
                ipDoc("\"2001:db8::1\"", "2001:db8::1"),
                NULL_DOC,
                ipDoc("\"10.0.0.1\"", "10.0.0.1")
            )
        );
    }

    public void testIndexedWithoutDocValuesIsNotColumnar() throws IOException {
        // Points are emitted next to the doc values, so a points-only field keeps to the row path. Columnar index modes ignore
        // [doc_values: false], so this needs TSDB, where a plain ip field can opt out of doc values.
        final MapperService mapperService = createMapperService(tsdbKeepSettings(null), mapping(b -> {
            b.startObject("@timestamp").field("type", "date").endObject();
            b.startObject("dim").field("type", "keyword").field("time_series_dimension", true).endObject();
            b.startObject(FIELD).field("type", "ip").field("index", true).field("doc_values", false).endObject();
        }));
        final FieldMapper mapper = (FieldMapper) mapperService.mappingLookup().getMapper(FIELD);
        assertTrue("precondition: the field has points", mapper.fieldType().indexType().hasPoints());
        assertFalse("precondition: the field has no doc values", mapper.fieldType().hasDocValues());
        assertFalse(mapper.supportsColumnarParse(mapperService.getIndexSettings(), Set.of()));
    }

    public void testIgnoreMalformedWithNullValue() throws IOException {
        assertColumnarMatchesXContent(mapping(b -> {
            b.startObject(FIELD).field("type", "ip").field("ignore_malformed", true).field("null_value", "0.0.0.0").endObject();
        }),
            columnarSettings(),
            batch(
                "ignore_malformed with null_value",
                1L,
                doc("d1", 1L, "{\"f\":[\"bad\",null,\"10.0.0.1\"]}"),
                doc("d2", 2L, "{\"f\":[null,\"bad\"]}"),
                doc("d3", 3L, "{\"f\":null}")
            )
        );
    }

    /** In TSDB, malformed values go to the sorted ._ignore_malformed column. */
    public void testTsdbIgnoreMalformed() throws IOException {
        assertColumnarMatchesXContent(mapping(b -> {
            b.startObject("@timestamp").field("type", "date").endObject();
            b.startObject(FIELD).field("type", "ip").field("time_series_dimension", true).field("ignore_malformed", true).endObject();
        }),
            tsdbIpSettings(),
            batch(
                "TSDB ip ignore_malformed",
                1L,
                doc(ipTsdbId(IP_TS_A), IP_ROUTING, IP_TSID, 1L, "{\"f\":[\"zzz\",\"aaa\",\"10.0.0.1\"],\"@timestamp\":" + IP_TS_A + "}"),
                doc(ipTsdbId(IP_TS_A + 1000L), IP_ROUTING, IP_TSID, 2L, "{\"f\":\"bad\",\"@timestamp\":" + (IP_TS_A + 1000L) + "}"),
                doc(ipTsdbId(IP_TS_A + 2000L), IP_ROUTING, IP_TSID, 3L, "{\"f\":\"10.0.0.1\",\"@timestamp\":" + (IP_TS_A + 2000L) + "}"),
                doc(
                    ipTsdbId(IP_TS_A + 3000L),
                    IP_ROUTING,
                    IP_TSID,
                    4L,
                    "{\"f\":[true,12345,\"bad\"],\"@timestamp\":" + (IP_TS_A + 3000L) + "}"
                ),
                doc(
                    ipTsdbId(IP_TS_A + 4000L),
                    IP_ROUTING,
                    IP_TSID,
                    5L,
                    "{\"f\":[\"bad\",\"bad\",\"aaa\"],\"@timestamp\":" + (IP_TS_A + 4000L) + "}"
                )
            )
        );
    }

    /** Without ignore_malformed the row path raises the per-document error, so the batch falls back. */
    public void testMalformedWithoutIgnoreMalformedFallsBack() throws IOException {
        final MapperService mapperService = createMapperService(columnarSettings(), mapping(b -> {
            b.startObject(FIELD).field("type", "ip").endObject();
        }));
        expectThrows(
            UnsupportedOperationException.class,
            () -> mapColumnarLeaf(mapperService, FIELD, "{\"f\":[\"10.0.0.1\",\"not-an-ip\"]}")
        );
    }

    /** A number or boolean in an ip field is malformed and must be kept as the type it was written as, including int/long/double edges. */
    public void testIgnoreMalformedNonStringTokens() throws IOException {
        assertColumnarMatchesXContent(
            mapping(b -> ignoreMalformedMapping(b, false)),
            columnarSettings(),
            batch(
                "ignore_malformed numbers and booleans",
                1L,
                doc("d1", 1L, "{\"f\":12345}"),
                doc("d2", 2L, "{\"f\":9999999999}"),
                doc("d3", 3L, "{\"f\":1.5}"),
                doc("d4", 4L, "{\"f\":-7}"),
                doc("d5", 5L, "{\"f\":true}"),
                doc("d6", 6L, "{\"f\":false}"),
                doc("d7", 7L, "{\"f\":\"10.0.0.1\"}"),
                doc("d8", 8L, "{\"f\":9223372036854775807}"),
                doc("d9", 9L, "{\"f\":-9223372036854775808}"),
                doc("d10", 10L, "{\"f\":2147483647}"),
                doc("d11", 11L, "{\"f\":2147483648}"),
                doc("d12", 12L, "{\"f\":-2147483649}"),
                doc("d13", 13L, "{\"f\":1.0E300}"),
                doc("d14", 14L, "{\"f\":-4.9E-324}"),
                doc("d15", 15L, "{\"f\":0.30000000000000004}"),
                doc("d16", 16L, "{\"f\":1.50}"),
                doc("d17", 17L, "{\"f\":2e3}")
            )
        );
    }

    /** Duplicate malformed values are kept, in both the sorted and the ordered column. */
    public void testIgnoreMalformedDuplicateValues() throws IOException {
        assertColumnarMatchesXContent(
            mapping(b -> ignoreMalformedMapping(b, true)),
            columnarSettings(),
            batch(
                "ignore_malformed duplicates",
                1L,
                doc("d1", 1L, "{\"f\":[\"bad\",\"bad\",\"10.0.0.1\"]}"),
                doc("d2", 2L, "{\"f\":[\"zzz\",\"aaa\",\"zzz\",\"mmm\"]}")
            )
        );
    }

    /** Without a null_value, {@code [ip, null]} is one value on a multi_value=false field and stays on the batch path. */
    public void testMultiValueFalseNullWithoutNullValueIsNotASecondValue() throws IOException {
        assertColumnarMatchesXContent(
            mapping(b -> b.startObject(FIELD).field("type", "ip").field("multi_value", false).endObject()),
            columnarSettings(),
            batch(
                "multi_value=false null without null_value",
                1L,
                doc("d1", 1L, "{\"f\":[\"10.0.0.1\",null]}"),
                doc("d2", 2L, "{\"f\":[null,\"10.0.0.2\",null]}"),
                doc("d3", 3L, "{\"f\":[null,null]}")
            )
        );
        final MapperService mapperService = createMapperService(columnarSettings(), mapping(b -> {
            b.startObject(FIELD).field("type", "ip").field("multi_value", false).endObject();
        }));
        mapColumnarLeaf(mapperService, FIELD, "{\"f\":[\"10.0.0.1\",null]}");
        expectThrows(
            UnsupportedOperationException.class,
            () -> mapColumnarLeaf(mapperService, FIELD, "{\"f\":[\"10.0.0.1\",\"10.0.0.2\",null]}")
        );
    }

    /** An array with a null element is a union column; the multi_value=false check must still count its values. */
    public void testMultiValueFalseUnionArrayRejectsTwoValues() throws IOException {
        final MapperService mapperService = createMapperService(columnarSettings(), mapping(b -> {
            b.startObject(FIELD).field("type", "ip").field("multi_value", false).field("null_value", "0.0.0.0").endObject();
        }));
        expectThrows(UnsupportedOperationException.class, () -> mapColumnarLeaf(mapperService, FIELD, "{\"f\":[null,null]}"));
        expectThrows(
            UnsupportedOperationException.class,
            () -> mapColumnarLeaf(mapperService, FIELD, "{\"f\":[[\"10.0.0.1\"],\"10.0.0.2\",null]}")
        );
    }
}

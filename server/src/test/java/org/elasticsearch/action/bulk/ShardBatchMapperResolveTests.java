/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.action.bulk;

import org.apache.logging.log4j.Level;
import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.core.CheckedConsumer;
import org.elasticsearch.escf.EscfBatch;
import org.elasticsearch.index.IndexMode;
import org.elasticsearch.index.IndexSettings;
import org.elasticsearch.index.IndexVersion;
import org.elasticsearch.index.IndexVersions;
import org.elasticsearch.index.mapper.AbstractShardBatchMapperResolveTestCase;
import org.elasticsearch.index.mapper.BooleanFieldMapper;
import org.elasticsearch.index.mapper.ColumnGroupResolver;
import org.elasticsearch.index.mapper.ColumnGroupResolver.ColumnGroupLookup;
import org.elasticsearch.index.mapper.ColumnGroupResolver.ColumnGroupResolution;
import org.elasticsearch.index.mapper.DateFieldMapper;
import org.elasticsearch.index.mapper.DocumentParsingException;
import org.elasticsearch.index.mapper.GeoPointFieldMapper;
import org.elasticsearch.index.mapper.IgnoredSourceFieldMapper;
import org.elasticsearch.index.mapper.IpFieldMapper;
import org.elasticsearch.index.mapper.KeywordFieldMapper;
import org.elasticsearch.index.mapper.MapperParsingException;
import org.elasticsearch.index.mapper.MapperService;
import org.elasticsearch.index.mapper.Mapping;
import org.elasticsearch.index.mapper.MappingLookup;
import org.elasticsearch.index.mapper.NumberFieldMapper;
import org.elasticsearch.index.mapper.ParsedDocument;
import org.elasticsearch.index.mapper.ShardBatchMapper;
import org.elasticsearch.index.mapper.ShardBatchMapper.BatchMapperResolution;
import org.elasticsearch.index.mapper.SourceFieldMapper;
import org.elasticsearch.index.mapper.StrictDynamicMappingException;
import org.elasticsearch.index.mapper.SubFieldPath;
import org.elasticsearch.index.mapper.TextFieldMapper;
import org.elasticsearch.index.mapper.flattened.FlattenedFieldMapper;
import org.elasticsearch.sourcebatch.SourceSchema;
import org.elasticsearch.test.MockLog;
import org.elasticsearch.test.index.IndexVersionUtils;
import org.elasticsearch.test.junit.annotations.TestLogging;
import org.elasticsearch.xcontent.XContentBuilder;

import java.io.IOException;
import java.util.List;
import java.util.Set;

import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.instanceOf;

public class ShardBatchMapperResolveTests extends AbstractShardBatchMapperResolveTestCase {

    /** A strict columnar index created before {@code dynamic: false} was ignored there, for the batch path's handling of such indices. */
    private MapperService columnarMapperServiceAcceptingDynamicFalse(Settings extra, XContentBuilder mapping) throws IOException {
        return createMapperService(
            IndexVersionUtils.getPreviousVersion(IndexVersions.COLUMNAR_IGNORES_DYNAMIC_FALSE),
            Settings.builder().put(IndexSettings.MODE.getKey(), IndexMode.COLUMNAR.getName()).put(extra).build(),
            mapping
        );
    }

    /** A strict columnar index created before {@code enabled: false} was ignored there, so it can still hold a disabled object. */
    private MapperService columnarMapperServiceAcceptingEnabledFalse(Settings extra, XContentBuilder mapping) throws IOException {
        return columnarMapperServiceAcceptingDynamicFalse(extra, mapping);
    }

    /** A mapping whose root sets {@code dynamic: flattened}, so unmapped leaves are absorbed by the {@code _unmapped} sink. */
    private static XContentBuilder dynamicFlattened(CheckedConsumer<XContentBuilder, IOException> properties) throws IOException {
        return topMapping(b -> {
            b.field("dynamic", "flattened");
            b.startObject("properties");
            properties.accept(b);
            b.endObject();
        });
    }

    public void testHappyPath() throws IOException {
        MapperService ms = columnarMapperService(mapping(b -> {
            b.startObject("host").field("type", "keyword").endObject();
            b.startObject("value").field("type", "keyword").endObject();
        }));
        SourceSchema schema = schemaOf("host", "value");
        BatchMapperResolution resolution = ShardBatchMapper.resolveMappers(schema, ms.mappingLookup(), indexSettings);
        assertNotNull(resolution);
        assertEquals(2, resolution.columnMappers().length);
        assertTrue(resolution.columnMappers()[schema.findLeaf("host", 0)] instanceof KeywordFieldMapper);
        assertTrue(resolution.columnMappers()[schema.findLeaf("value", 0)] instanceof KeywordFieldMapper);
    }

    public void testKeywordIgnoreAboveIsSupported() throws IOException {
        MapperService ms = columnarMapperService(
            mapping(b -> b.startObject("host").field("type", "keyword").field("ignore_above", 32).endObject())
        );
        BatchMapperResolution resolution = ShardBatchMapper.resolveMappers(schemaOf("host"), ms.mappingLookup(), indexSettings);
        assertNotNull(resolution);
        assertTrue(resolution.columnMappers()[0] instanceof KeywordFieldMapper);
    }

    /** Settings of a {@code columnar_stored} index, optionally forcing the stored-field layout of {@code _ignored_source}. */
    private static Settings columnarStoredSettings(boolean docValuesFormat) {
        Settings.Builder builder = Settings.builder()
            .put(IndexSettings.INDEX_MAPPER_SOURCE_MODE_SETTING.getKey(), SourceFieldMapper.Mode.COLUMNAR_STORED.toString());
        if (docValuesFormat == false) {
            // Columnar indices always use the columnar doc values format and reject this setting on recent versions, so disabling it
            // requires an index created before it was rejected.
            builder.put(IndexSettings.USE_TIME_SERIES_DOC_VALUES_FORMAT_SETTING.getKey(), false)
                .put(
                    IndexMetadata.SETTING_VERSION_CREATED,
                    IndexVersionUtils.getPreviousVersion(IndexVersions.COLUMNAR_REJECTS_DOC_VALUES_FORMAT_SETTINGS)
                );
        }
        return builder.build();
    }

    public void testColumnarStoredSourceIsSupported() throws IOException {
        Settings settings = columnarStoredSettings(true);
        MapperService ms = columnarMapperService(settings, mapping(b -> b.startObject("host").field("type", "keyword").endObject()));
        BatchMapperResolution resolution = ShardBatchMapper.resolveMappers(
            schemaOf("host"),
            ms.mappingLookup(),
            columnarIndexSettings(settings)
        );
        assertNotNull(resolution);
        assertTrue(resolution.columnMappers()[0] instanceof KeywordFieldMapper);
    }

    /**
     * Without the time-series doc values format {@code _ignored_source} is a stored field, but the batch path writes the
     * {@code columnar_stored} blob as doc values. Batching it would make the blob unreadable, so the batch has to fall back.
     */
    public void testColumnarStoredSourceWithStoredIgnoredSourceFallsBack() throws IOException {
        Settings settings = columnarStoredSettings(false);
        // columnarMapperService creates the index at the current version, which rejects the disabled doc values format
        MapperService ms = createMapperService(
            IndexVersionUtils.getPreviousVersion(IndexVersions.COLUMNAR_REJECTS_DOC_VALUES_FORMAT_SETTINGS),
            Settings.builder().put(IndexSettings.MODE.getKey(), IndexMode.COLUMNAR.getName()).put(settings).build(),
            mapping(b -> b.startObject("host").field("type", "keyword").endObject())
        );
        assertNull(ShardBatchMapper.resolveMappers(schemaOf("host"), ms.mappingLookup(), columnarIndexSettings(settings)));
    }

    /**
     * An object with {@code synthetic_source_keep: all} is copied whole into {@code _ignored_source} by the sequential path, whatever
     * its leaves' own mappers do, so a leaf beneath it, however deep, has to fall back. A sibling object without it stays batched.
     */
    public void testLeafUnderKeepAllObjectFallsBack() throws IOException {
        final MapperService ms = tsdbMapperService(Settings.EMPTY, mapping(b -> {
            b.startObject("@timestamp").field("type", "date").endObject();
            b.startObject("dim").field("type", "keyword").field("time_series_dimension", true).endObject();
            b.startObject("kept").field("type", "object").field("synthetic_source_keep", "all");
            b.startObject("properties").startObject("f").field("type", "long").endObject();
            b.startObject("inner").field("type", "object").startObject("properties");
            b.startObject("g").field("type", "long").endObject();
            b.endObject().endObject().endObject().endObject();
            b.startObject("plain").field("type", "object").startObject("properties");
            b.startObject("f").field("type", "long").endObject();
            b.endObject().endObject();
        }));
        final IndexSettings tsdbSettings = ms.getIndexSettings();
        assertNull(ShardBatchMapper.resolveMappers(schemaOf("kept.f"), ms.mappingLookup(), tsdbSettings));
        assertNull(ShardBatchMapper.resolveMappers(schemaOf("kept.inner.g"), ms.mappingLookup(), tsdbSettings));
        assertNotNull(ShardBatchMapper.resolveMappers(schemaOf("plain.f"), ms.mappingLookup(), tsdbSettings));
    }

    public void testNumberMapperIsSupported() throws IOException {
        MapperService ms = columnarMapperService(mapping(b -> { b.startObject("v").field("type", "long").endObject(); }));
        BatchMapperResolution resolution = ShardBatchMapper.resolveMappers(schemaOf("v"), ms.mappingLookup(), indexSettings);
        assertNotNull(resolution);
        assertTrue(resolution.columnMappers()[0] instanceof NumberFieldMapper);
    }

    public void testNumberIgnoreMalformedIsSupported() throws IOException {
        MapperService ms = columnarMapperService(mapping(b -> {
            b.startObject("v").field("type", "long").field("ignore_malformed", true).endObject();
        }));
        BatchMapperResolution resolution = ShardBatchMapper.resolveMappers(schemaOf("v"), ms.mappingLookup(), indexSettings);
        assertNotNull(resolution);
        assertTrue(resolution.columnMappers()[0] instanceof NumberFieldMapper);
    }

    /**
     * Under {@code dynamic: false} an unmapped leaf makes the batch fall back rather than be dropped. The encoder packs an array of
     * objects into one column named after the array, so {@code {"obj":[{"field":1}]}} arrives as the unmapped leaf {@code obj} and a
     * mapped {@code obj.field} inside it would be lost with it. Each shape below lost such a value before.
     */
    @TestLogging(reason = "asserts the fallback reason", value = "org.elasticsearch.index.mapper.ShardBatchMapper:DEBUG")
    public void testUnmappedLeafUnderDynamicFalseFallsBack() throws IOException {
        final String value = Long.toString(randomLong());
        final MapperService rootFalse = columnarMapperServiceAcceptingDynamicFalse(Settings.EMPTY, topMapping(b -> {
            b.field("dynamic", "false");
            b.startObject("properties");
            b.startObject("obj").startObject("properties");
            b.startObject("field").field("type", "long").endObject();
            b.startObject("inner").startObject("properties").startObject("field").field("type", "long").endObject().endObject().endObject();
            b.endObject().endObject();
            b.startObject("flat").field("subobjects", false);
            b.startObject("properties").startObject("field").field("type", "long").endObject().endObject();
            b.endObject();
            b.startObject("dotted.field").field("type", "long").endObject();
            b.endObject();
        }));
        final List<String> shapes = List.of(
            "{\"obj\":[{\"field\":" + value + "}]}",
            "{\"obj\":[[{\"field\":" + value + "}]]}",
            "{\"obj\":[{\"inner\":{\"field\":" + value + "}}]}",
            "{\"obj\":{\"inner\":[{\"field\":" + value + "}]}}",
            "{\"flat\":[{\"field\":" + value + "}]}",
            "{\"dotted\":[{\"field\":" + value + "}]}",
            // Nothing is mapped under these, so dropping them would be correct, but the batch path does not tell the cases apart.
            "{\"unknown\":[{\"field\":" + value + "}]}",
            "{\"unknown\":" + value + "}"
        );
        for (String json : shapes) {
            assertFallsBackForUnmappedLeafUnderDynamicFalse(json, rootFalse);
        }
        // The fallback is for the unmapped leaf alone: the mapped leaves on their own still resolve.
        assertNotNull(
            ShardBatchMapper.resolveMappers(
                schemaOfJson("{\"obj\":{\"field\":" + value + ",\"inner\":{\"field\":" + value + "}}}"),
                rootFalse.mappingLookup(),
                indexSettings
            )
        );

        // dynamic: false on the object only, with the root left at its default.
        final MapperService objectFalse = columnarMapperServiceAcceptingDynamicFalse(Settings.EMPTY, mapping(b -> {
            b.startObject("obj").field("dynamic", "false");
            b.startObject("properties").startObject("field").field("type", "long").endObject().endObject();
            b.endObject();
        }));
        assertFallsBackForUnmappedLeafUnderDynamicFalse(shapes.get(0), objectFalse);
    }

    /** Asserts that the batch falls back because of an unmapped leaf under {@code dynamic: false}, not for some other reason. */
    private void assertFallsBackForUnmappedLeafUnderDynamicFalse(String json, MapperService ms) throws IOException {
        final SourceSchema schema = schemaOfJson(json);
        MockLog.assertThatLogger(
            () -> assertNull(json, ShardBatchMapper.resolveMappers(schema, ms.mappingLookup(), ms.getIndexSettings())),
            ShardBatchMapper.class,
            new MockLog.SeenEventExpectation(
                json,
                ShardBatchMapper.class.getCanonicalName(),
                Level.DEBUG,
                "batch indexing disabled: unmapped leaf [*] under dynamic=false"
            )
        );
    }

    /**
     * An {@code enabled: false} object resolves to {@code dynamic: false}, so its unmapped leaves fall back too, whatever their shape and
     * whatever the root {@code dynamic}: the sequential path can still map them through an object-matching dynamic template. Only
     * indices created before {@code enabled: false} was ignored in strict columnar modes can have one.
     */
    @TestLogging(reason = "asserts the fallback reason", value = "org.elasticsearch.index.mapper.ShardBatchMapper:DEBUG")
    public void testUnmappedLeafUnderEnabledFalseFallsBack() throws IOException {
        final boolean rootFalse = randomBoolean();
        final XContentBuilder mapping = topMapping(b -> {
            if (rootFalse) {
                b.field("dynamic", "false");
            }
            b.startObject("properties");
            b.startObject("known").field("type", "keyword").endObject();
            b.startObject("off").field("type", "object").field("enabled", false).endObject();
            b.endObject();
        });
        final MapperService ms = columnarMapperServiceAcceptingEnabledFalse(Settings.EMPTY, mapping);
        final String value = randomAlphanumericOfLength(5);
        for (String json : List.of(
            "{\"known\":\"" + value + "\",\"off\":{\"x\":\"" + value + "\",\"y\":{\"z\":\"" + value + "\"}}}",
            "{\"known\":\"" + value + "\",\"off\":[{\"x\":\"" + value + "\"}]}",
            "{\"known\":\"" + value + "\",\"off\":\"" + value + "\"}"
        )) {
            assertFallsBackForUnmappedLeafUnderDynamicFalse(json, ms);
        }
    }

    /**
     * A TSDB mapping with a mapped {@code known} leaf at the root and under {@code obj}. {@code rootDynamic} and {@code objDynamic}
     * set {@code dynamic} on the root and on {@code obj}, so a test can make exactly one of them {@code false}.
     */
    private static XContentBuilder tsdbMapping(String rootDynamic, String objDynamic) throws IOException {
        return topMapping(b -> {
            b.field("dynamic", rootDynamic);
            b.startObject("properties");
            b.startObject("@timestamp").field("type", "date").endObject();
            b.startObject("dim").field("type", "keyword").field("time_series_dimension", true).endObject();
            b.startObject("known").field("type", "long").endObject();
            b.startObject("obj").field("type", "object").field("dynamic", objDynamic);
            b.startObject("properties").startObject("known").field("type", "long").endObject().endObject();
            b.endObject();
            b.endObject();
        });
    }

    /**
     * With synthetic source the sequential path copies an unmapped value under {@code dynamic: false} into {@code _ignored_source}
     * so that it survives in the reconstructed {@code _source}. The batch path writes no such entry, so the batch must fall back.
     */
    public void testMissingLeafUnderDynamicFalseFallsBackWithSyntheticSource() throws IOException {
        final MapperService ms = tsdbMapperService(Settings.EMPTY, tsdbMapping("false", "false"));
        assertTrue(ms.mappingLookup().isSourceSynthetic());
        assertNull(ShardBatchMapper.resolveMappers(schemaOf("known", "unknown"), ms.mappingLookup(), ms.getIndexSettings()));
        // The same mapping resolves when every leaf is mapped, so the fallback above is for the unmapped leaf alone.
        assertNotNull(ShardBatchMapper.resolveMappers(schemaOf("known", "obj.known"), ms.mappingLookup(), ms.getIndexSettings()));
    }

    /**
     * When the sequential path does not write {@code _ignored_source} (here the escape-hatch setting that skips the write), nothing
     * is captured, so dropping an unmapped leaf under {@code dynamic: false} is correct and the batch stays on the batch path.
     */
    public void testMissingLeafUnderDynamicFalseIsIgnoredWhenIgnoredSourceIsNotWritten() throws IOException {
        final MapperService ms = tsdbMapperService(
            Settings.builder().put(IgnoredSourceFieldMapper.SKIP_IGNORED_SOURCE_WRITE_SETTING.getKey(), true).build(),
            tsdbMapping("false", "false")
        );
        final SourceSchema schema = schemaOf("known", "unknown");
        final BatchMapperResolution resolution = ShardBatchMapper.resolveMappers(schema, ms.mappingLookup(), ms.getIndexSettings());
        assertNotNull(resolution);
        assertNull(resolution.columnMappers()[schema.findLeaf("unknown", 0)]);
    }

    /** As above, when only a parent object sets {@code dynamic: false} and the root does not. */
    public void testMissingLeafUnderDynamicFalseParentObjectFallsBackWithSyntheticSource() throws IOException {
        final MapperService ms = tsdbMapperService(Settings.EMPTY, tsdbMapping("true", "false"));
        assertNull(ShardBatchMapper.resolveMappers(schemaOf("known", "obj.unknown"), ms.mappingLookup(), ms.getIndexSettings()));
        assertNotNull(ShardBatchMapper.resolveMappers(schemaOf("known", "obj.known"), ms.mappingLookup(), ms.getIndexSettings()));
    }

    public void testMissingLeafUnderDynamicTrueFallsBack() throws IOException {
        MapperService ms = columnarMapperService(mapping(b -> { b.startObject("known").field("type", "keyword").endObject(); }));
        BatchMapperResolution resolution = ShardBatchMapper.resolveMappers(schemaOf("known", "unknown"), ms.mappingLookup(), indexSettings);
        assertNull(resolution);
    }

    // TODO: not relevant at the moment because we are columnar only which does not support runtime fields
    // public void testRuntimeFieldInMappingFallsBack() throws IOException {
    // MapperService ms = columnarMapperService(topMapping(b -> {
    // b.startObject("runtime");
    // b.startObject("rt").field("type", "keyword").endObject();
    // b.endObject();
    // b.startObject("properties");
    // b.startObject("known").field("type", "keyword").endObject();
    // b.endObject();
    // }));
    // BatchMapperResolution resolution = ShardBatchMapper.resolveMappers(schemaOf("known"), ms.mappingLookup(), indexSettings);
    // assertNull(resolution);
    // }

    public void testIndexTimeScriptFallsBack() throws IOException {
        // A long field with a script is a standard example of an index-time script. Registering one
        // populates MappingLookup.indexTimeScriptMappers() which resolveMappers short-circuits on.
        // We can't easily register a real script in a unit test without wiring a ScriptService, but
        // we can verify that any mapper marked hasScript=true via the `script` parameter trips the
        // supportsBatchIndexing() guard. That path is covered by testUnsupportedMapperType below
        // (the short-circuit in resolveMappers on indexTimeScriptMappers is a superset check and
        // redundant with the per-mapper guard, so this test is intentionally narrow).
    }

    public void testTextMapperIsSupported() throws IOException {
        MapperService ms = columnarMapperService(mapping(b -> { b.startObject("t").field("type", "text").endObject(); }));
        BatchMapperResolution resolution = ShardBatchMapper.resolveMappers(schemaOf("t"), ms.mappingLookup(), indexSettings);
        assertNotNull(resolution);
        assertThat(resolution.columnMappers()[0], instanceOf(TextFieldMapper.class));
    }

    public void testTextMapperWithIndexPhrasesFallsBack() throws IOException {
        MapperService ms = columnarMapperService(
            mapping(b -> { b.startObject("t").field("type", "text").field("index_phrases", true).endObject(); })
        );
        BatchMapperResolution resolution = ShardBatchMapper.resolveMappers(schemaOf("t"), ms.mappingLookup(), indexSettings);
        assertNull(resolution);
    }

    public void testBooleanMapperIsSupported() throws IOException {
        MapperService ms = columnarMapperService(mapping(b -> { b.startObject("b").field("type", "boolean").endObject(); }));
        BatchMapperResolution resolution = ShardBatchMapper.resolveMappers(schemaOf("b"), ms.mappingLookup(), indexSettings);
        assertNotNull(resolution);
        assertTrue(resolution.columnMappers()[0] instanceof BooleanFieldMapper);
    }

    public void testDateMapperIsSupported() throws IOException {
        MapperService ms = columnarMapperService(mapping(b -> { b.startObject("ts").field("type", "date").endObject(); }));
        BatchMapperResolution resolution = ShardBatchMapper.resolveMappers(schemaOf("ts"), ms.mappingLookup(), indexSettings);
        assertNotNull(resolution);
        assertTrue(resolution.columnMappers()[0] instanceof DateFieldMapper);
    }

    public void testIpMapperIsSupported() throws IOException {
        MapperService ms = columnarMapperService(mapping(b -> { b.startObject("ip").field("type", "ip").endObject(); }));
        BatchMapperResolution resolution = ShardBatchMapper.resolveMappers(schemaOf("ip"), ms.mappingLookup(), indexSettings);
        assertNotNull(resolution);
        assertThat(resolution.columnMappers()[0], instanceOf(IpFieldMapper.class));
    }

    /**
     * A multi-field whose sub-mappers are all columnar-capable resolves to the parent mapper; the driver fans the parent's column
     * out to each sub-mapper via {@link org.elasticsearch.index.mapper.FieldMapper#mapColumnBatch}.
     */
    public void testKeywordWithMultiFieldsIsSupported() throws IOException {
        MapperService ms = columnarMapperService(mapping(b -> {
            b.startObject("host");
            b.field("type", "keyword");
            b.startObject("fields");
            b.startObject("lower").field("type", "keyword").endObject();
            b.endObject();
            b.endObject();
        }));
        SourceSchema schema = schemaOf("host");
        BatchMapperResolution resolution = ShardBatchMapper.resolveMappers(schema, ms.mappingLookup(), indexSettings);
        assertNotNull(resolution);
        assertEquals(1, resolution.columnMappers().length);
        assertThat(resolution.columnMappers()[schema.findLeaf("host", 0)], instanceOf(KeywordFieldMapper.class));
    }

    public void testKeywordWithTextMultiFieldIsSupported() throws IOException {
        MapperService ms = columnarMapperService(mapping(b -> {
            b.startObject("host");
            b.field("type", "keyword");
            b.startObject("fields");
            b.startObject("lower").field("type", "keyword").endObject();
            b.startObject("txt").field("type", "text").endObject();
            b.endObject();
            b.endObject();
        }));
        SourceSchema schema = schemaOf("host");
        BatchMapperResolution resolution = ShardBatchMapper.resolveMappers(schema, ms.mappingLookup(), indexSettings);
        assertNotNull(resolution);
        assertEquals(1, resolution.columnMappers().length);
        assertThat(resolution.columnMappers()[schema.findLeaf("host", 0)], instanceOf(KeywordFieldMapper.class));
    }

    /** One sub-mapper without columnar support disqualifies the whole leaf, and therefore the whole batch. */
    public void testMultiFieldWithUnsupportedSubMapperFallsBack() throws IOException {
        MapperService ms = columnarMapperService(mapping(b -> {
            b.startObject("host");
            b.field("type", "keyword");
            b.startObject("fields");
            b.startObject("lower").field("type", "keyword").endObject();
            // binary has no columnar support: it disqualifies the keyword parent.
            b.startObject("raw").field("type", "binary").endObject();
            b.endObject();
            b.endObject();
        }));
        assertNull(ShardBatchMapper.resolveMappers(schemaOf("host"), ms.mappingLookup(), indexSettings));
    }

    /**
     * A group mapper used as a multi-field sub-mapper is rejected: {@code FieldMapper#supportsColumnarParse}
     * requires {@code builderParams.multiFields.mappers.length == 0} for any mapper whose
     * {@link org.elasticsearch.index.mapper.FieldMapper#resolvesColumnGroup} is not {@code NONE}. This pin
     * covers the geo_point case now that it is a group mapper.
     */
    public void testGroupMapperMultiFieldSubMapperFallsBack() throws IOException {
        MapperService ms = columnarMapperService(mapping(b -> {
            b.startObject("host");
            b.field("type", "keyword");
            b.startObject("fields");
            b.startObject("geo").field("type", "geo_point").endObject();
            b.endObject();
            b.endObject();
        }));
        assertNull(ShardBatchMapper.resolveMappers(schemaOf("host"), ms.mappingLookup(), indexSettings));
    }

    /**
     * A sub-mapper that resolves a column group (here {@code flattened}) is refused: a group mapper expects a whole subtree of
     * schema leaves, and a multi-field has no leaf of its own to give it.
     */
    public void testGroupMapperAsSubFieldFallsBack() throws IOException {
        MapperService ms = columnarMapperService(mapping(b -> {
            b.startObject("host");
            b.field("type", "keyword");
            b.startObject("fields");
            b.startObject("flat").field("type", "flattened").endObject();
            b.endObject();
            b.endObject();
        }));
        assertNull(ShardBatchMapper.resolveMappers(schemaOf("host"), ms.mappingLookup(), indexSettings));
    }

    /**
     * Pins the assumption behind the group-mapper branch of {@code FieldMapper#supportsColumnarParse}: a group mapper cannot carry
     * multi-fields, because {@code mapColumnGroupBatch} covers a whole subtree of leaves and never fans out to sub-mappers, so their
     * values would be silently dropped. Today that branch is unreachable — {@code flattened}, the only group mapper, rejects
     * {@code fields} at mapping-parse time — and it stays as a guard for any future group mapper that does not.
     */
    public void testGroupMapperCannotDeclareMultiFields() {
        Exception e = expectThrows(MapperParsingException.class, () -> columnarMapperService(mapping(b -> {
            b.startObject("flat");
            b.field("type", "flattened");
            b.startObject("fields");
            b.startObject("raw").field("type", "keyword").endObject();
            b.endObject();
            b.endObject();
        })));
        assertThat(e.getMessage(), containsString("flattened field [flat] does not support [fields]"));
    }

    /** A sub-field configuration its own mapper cannot do columnar (no doc values) disqualifies the leaf. */
    public void testSubFieldWithoutDocValuesFallsBack() throws IOException {
        MapperService ms = createMapperService(
            randomVersionBeforeDocValuesNoOp(),
            Settings.builder().put(IndexSettings.MODE.getKey(), IndexMode.COLUMNAR.getName()).build(),
            mapping(b -> {
                b.startObject("host");
                b.field("type", "keyword");
                b.startObject("fields");
                b.startObject("nd").field("type", "keyword").field("doc_values", false).endObject();
                b.endObject();
                b.endObject();
            })
        );
        assertNull(ShardBatchMapper.resolveMappers(schemaOf("host"), ms.mappingLookup(), indexSettings));
    }

    /** A multi-field with that is a dimension must still resolve. */
    public void testDimensionSubFieldFallsBack() throws IOException {
        MapperService ms = columnarMapperService(mapping(b -> {
            b.startObject("host");
            b.field("type", "keyword");
            b.startObject("fields");
            b.startObject("dim").field("type", "keyword").field("time_series_dimension", true).endObject();
            b.endObject();
            b.endObject();
        }));
        BatchMapperResolution resolution = ShardBatchMapper.resolveMappers(schemaOf("host"), ms.mappingLookup(), indexSettings);
        assertNotNull(resolution);
        assertSame(resolution.columnMappers()[0], ms.mappingLookup().getMapper("host"));
    }

    /** A multi-field on a leaf that itself sits under an object path must still resolve. */
    public void testMultiFieldUnderObjectStillResolves() throws IOException {
        MapperService ms = columnarMapperService(mapping(b -> {
            b.startObject("outer").startObject("properties");
            b.startObject("inner");
            b.field("type", "keyword");
            b.startObject("fields").startObject("raw").field("type", "keyword").endObject().endObject();
            b.endObject();
            b.endObject().endObject();
        }));
        SourceSchema schema = schemaOfNested("outer.inner");
        BatchMapperResolution resolution = ShardBatchMapper.resolveMappers(schema, ms.mappingLookup(), indexSettings);
        assertNotNull("a multi-field on a leaf inside an object must still resolve", resolution);
        assertThat(resolution.columnMappers()[0], instanceOf(KeywordFieldMapper.class));
    }

    /**
     * Regression guard for the multi-field sub-field check: it must not fire on a separately declared dotted field name. Strict
     * columnar disables {@code subobjects}, so a mapping may declare both {@code a} and a field literally named {@code a.b}. The
     * sequential path resolves and indexes {@code a.b} normally, so treating the mapped-ancestor {@code a} as a conflict would
     * disable the fast path for a fully supported mapping.
     */
    public void testSeparatelyDeclaredDottedFieldStillResolves() throws IOException {
        MapperService ms = columnarMapperService(mapping(b -> {
            b.startObject("a").field("type", "keyword").endObject();
            b.startObject("a.b").field("type", "keyword").endObject();
        }));
        SourceSchema schema = schemaOfJson("{\"a.b\":\"x\"}");
        BatchMapperResolution resolution = ShardBatchMapper.resolveMappers(schema, ms.mappingLookup(), indexSettings);
        assertNotNull("a separately declared dotted field must not be mistaken for a multi-field sub-field", resolution);
        assertThat(resolution.columnMappers()[0], instanceOf(KeywordFieldMapper.class));
        // The ancestor walk used for unmapped leaves does report a conflict here, which is why the mapped-leaf check cannot
        // reuse it: "a" is a field mapper, but it does not declare "a.b" under [fields].
        assertThat(ColumnGroupResolver.findColumnGroup("a.b", ms.mappingLookup()), instanceOf(ColumnGroupLookup.Conflict.class));
    }

    /**
     * A multi-field sub-mapper is registered in {@code MappingLookup} under its own dotted path, so a document that spells the
     * sub-field directly resolves to it here. The sequential path cannot reach it — {@code DocumentParser#getLeafMapper} resolves
     * through the object tree, whose children never include multi-fields, and no-ops a path that has a field type but no such
     * mapper — so binding the leaf here would index a value the sequential path drops. The batch must fall back instead.
     */
    public void testMultiFieldSubFieldSpelledDirectlyFallsBack() throws IOException {
        MapperService ms = columnarMapperService(mapping(b -> {
            b.startObject("host");
            b.field("type", "keyword");
            b.startObject("fields");
            b.startObject("lower").field("type", "keyword").endObject();
            b.endObject();
            b.endObject();
        }));
        SourceSchema schema = schemaOfJson("{\"host.lower\":\"x\"}");
        assertNull(
            "a multi-field sub-field spelled directly in the source must fall back",
            ShardBatchMapper.resolveMappers(schema, ms.mappingLookup(), indexSettings)
        );
    }

    public void testNestedLeafHappyPath() throws IOException {
        MapperService ms = columnarMapperService(mapping(b -> {
            b.startObject("outer");
            b.startObject("properties");
            b.startObject("inner").field("type", "keyword").endObject();
            b.endObject();
            b.endObject();
        }));
        SourceSchema schema = schemaOfNested("outer.inner");
        BatchMapperResolution resolution = ShardBatchMapper.resolveMappers(schema, ms.mappingLookup(), indexSettings);
        assertNotNull(resolution);
        assertTrue(resolution.columnMappers()[0] instanceof KeywordFieldMapper);
    }

    public void testNestedLeafUnderNestedDynamicFalseFallsBack() throws IOException {
        MapperService ms = columnarMapperServiceAcceptingDynamicFalse(Settings.EMPTY, mapping(b -> {
            b.startObject("outer");
            b.field("dynamic", "false");
            b.startObject("properties");
            b.startObject("known").field("type", "keyword").endObject();
            b.endObject();
            b.endObject();
        }));
        assertNull(ShardBatchMapper.resolveMappers(schemaOfNested("outer.known", "outer.unknown"), ms.mappingLookup(), indexSettings));
        SourceSchema schema = schemaOfNested("outer.known");
        BatchMapperResolution resolution = ShardBatchMapper.resolveMappers(schema, ms.mappingLookup(), indexSettings);
        assertNotNull(resolution);
        assertNotNull(resolution.columnMappers()[schema.findLeaf("known", schema.findNonLeaf("outer", 0))]);
    }

    /**
     * Core regression: flattened sub-keys resolve to a group, not individual leaf mappers, and not
     * a runtime-field shadow (which would cause a fallback).
     */
    public void testFlattenedGroupHappyPath() throws IOException {
        MapperService ms = columnarMapperService(mapping(b -> b.startObject("flat").field("type", "flattened").endObject()));
        SourceSchema schema = schemaOfJson("{\"flat\":{\"key1\":\"a\",\"key2\":\"b\"}}");
        BatchMapperResolution resolution = ShardBatchMapper.resolveMappers(schema, ms.mappingLookup(), indexSettings);
        assertNotNull("expected columnar path to succeed for a basic flattened field", resolution);

        // Both sub-key leaves must be null in columnMappers (owned by the group, not as leaf mappers).
        final int key1 = schema.findLeaf("key1", schema.findNonLeaf("flat", 0));
        final int key2 = schema.findLeaf("key2", schema.findNonLeaf("flat", 0));
        assertNull("flat.key1 should be owned by the group, not a leaf mapper", resolution.columnMappers()[key1]);
        assertNull("flat.key2 should be owned by the group, not a leaf mapper", resolution.columnMappers()[key2]);

        // One group, two leaves.
        final ColumnGroupResolution[] groups = resolution.columnGroups();
        assertEquals(1, groups.length);
        assertThat(groups[0].mapper(), instanceOf(FlattenedFieldMapper.class));
        assertArrayEquals(new int[] { key1, key2 }, groups[0].leafIndexes());
        assertArrayEquals(new SubFieldPath[] { SubFieldPath.of("key1"), SubFieldPath.of("key2") }, groups[0].relativePaths());
    }

    /** A plain keyword leaf coexists with a flattened group without either affecting the other. */
    public void testFlattenedGroupCoexistsWithPlainLeaf() throws IOException {
        MapperService ms = columnarMapperService(mapping(b -> {
            b.startObject("host").field("type", "keyword").endObject();
            b.startObject("attrs").field("type", "flattened").endObject();
        }));
        SourceSchema schema = schemaOfJson("{\"host\":\"srv\",\"attrs\":{\"env\":\"prod\"}}");
        BatchMapperResolution resolution = ShardBatchMapper.resolveMappers(schema, ms.mappingLookup(), indexSettings);
        assertNotNull(resolution);

        assertThat(resolution.columnMappers()[schema.findLeaf("host", 0)], instanceOf(KeywordFieldMapper.class));
        assertEquals(1, resolution.columnGroups().length);
        assertEquals("attrs", resolution.columnGroups()[0].mapper().fullPath());
    }

    /** A leaf at the flattened field's own path (null or empty object) uses the leaf mapper, not the group. */
    public void testFlattenedLeafAtOwnPathUsesLeafMapper() throws IOException {
        MapperService ms = columnarMapperService(mapping(b -> b.startObject("flat").field("type", "flattened").endObject()));
        // {"flat":null} produces a leaf at "flat" directly under root.
        SourceSchema schema = schemaOfJson("{\"flat\":null}");
        BatchMapperResolution resolution = ShardBatchMapper.resolveMappers(schema, ms.mappingLookup(), indexSettings);
        assertNotNull(resolution);
        assertThat(resolution.columnMappers()[schema.findLeaf("flat", 0)], instanceOf(FlattenedFieldMapper.class));
        assertEquals(0, resolution.columnGroups().length);
    }

    /** A batch mixing a null leaf and group sub-keys produces both a leaf mapper and a group. */
    public void testFlattenedOwnPathLeafAndGroupCoexist() throws IOException {
        MapperService ms = columnarMapperService(mapping(b -> b.startObject("flat").field("type", "flattened").endObject()));
        // Two docs: one null, one with a sub-key. Schema has both the own-path leaf and the group leaves.
        SourceSchema schema = schemaOfJson("{\"flat\":null}", "{\"flat\":{\"k\":\"v\"}}");
        BatchMapperResolution resolution = ShardBatchMapper.resolveMappers(schema, ms.mappingLookup(), indexSettings);
        assertNotNull(resolution);
        // The own-path leaf "flat" gets a leaf mapper.
        assertThat(resolution.columnMappers()[schema.findLeaf("flat", 0)], instanceOf(FlattenedFieldMapper.class));
        // The sub-key leaf "k" belongs to the group.
        assertEquals(1, resolution.columnGroups().length);
        assertArrayEquals(new SubFieldPath[] { SubFieldPath.of("k") }, resolution.columnGroups()[0].relativePaths());
    }

    /** Two independent flattened fields produce two separate groups, ordered by first appearance. */
    public void testTwoFlattenedFieldsProduceTwoGroups() throws IOException {
        MapperService ms = columnarMapperService(mapping(b -> {
            b.startObject("tags").field("type", "flattened").endObject();
            b.startObject("meta").field("type", "flattened").endObject();
        }));
        SourceSchema schema = schemaOfJson("{\"tags\":{\"color\":\"red\"},\"meta\":{\"region\":\"us\"}}");
        BatchMapperResolution resolution = ShardBatchMapper.resolveMappers(schema, ms.mappingLookup(), indexSettings);
        assertNotNull(resolution);
        assertEquals(2, resolution.columnGroups().length);
        assertEquals("tags", resolution.columnGroups()[0].mapper().fullPath());
        assertEquals("meta", resolution.columnGroups()[1].mapper().fullPath());
    }

    /** A nested object inside the flattened value yields one path name per object, which join to the flattened key. */
    public void testNestedKeyProducesCompoundRelativeKey() throws IOException {
        MapperService ms = columnarMapperService(mapping(b -> b.startObject("flat").field("type", "flattened").endObject()));
        SourceSchema schema = schemaOfJson("{\"flat\":{\"outer\":{\"inner\":\"v\"}}}");
        BatchMapperResolution resolution = ShardBatchMapper.resolveMappers(schema, ms.mappingLookup(), indexSettings);
        assertNotNull(resolution);
        assertEquals(1, resolution.columnGroups().length);
        final SubFieldPath path = resolution.columnGroups()[0].relativePaths()[0];
        assertEquals(SubFieldPath.of("outer", "inner"), path);
        assertEquals("outer.inner", path.joined());
    }

    /** A flattened field with {@code "index": true} is unsupported; the whole batch falls back. */
    public void testUnsupportedFlattenedConfigFallsBack() throws IOException {
        MapperService ms = columnarMapperService(
            mapping(b -> b.startObject("flat").field("type", "flattened").field("index", true).endObject())
        );
        SourceSchema schema = schemaOfJson("{\"flat\":{\"k\":\"v\"}}");
        BatchMapperResolution resolution = ShardBatchMapper.resolveMappers(schema, ms.mappingLookup(), indexSettings);
        assertNull("flattened with index=true should cause fallback", resolution);
    }

    /**
     * A non-group FieldMapper at an ancestor path stops the walk and is reported as
     * {@link ColumnGroupLookup.Conflict}: the document nests values beneath a leaf field, which the
     * sequential path rejects as a document parsing error.
     */
    public void testNonGroupFieldMapperAncestorFallsBack() throws IOException {
        // Mapping: "a" is a keyword (not a group mapper). Leaf "a.b" has no mapper.
        MapperService ms = columnarMapperService(mapping(b -> b.startObject("a").field("type", "keyword").endObject()));
        SourceSchema schema = schemaOfJson("{\"a\":{\"b\":\"v\"}}");
        BatchMapperResolution resolution = ShardBatchMapper.resolveMappers(schema, ms.mappingLookup(), indexSettings);
        assertNull("a leaf under a non-group FieldMapper ancestor should cause fallback", resolution);

        assertThat(ColumnGroupResolver.findColumnGroup("a.b", ms.mappingLookup()), instanceOf(ColumnGroupLookup.Conflict.class));
    }

    /**
     * Regression: the conflict must be detected <em>before</em> the empty-object skip. Both outcomes leave the leaf without a mapper,
     * but on a conflict the sequential path rejects the document or, with subobjects disabled, flattens the object into dotted fields,
     * and the batch path reproduces neither, so it falls back rather than skip the leaf.
     */
    public void testNonGroupFieldMapperAncestorFallsBackForEmptyObject() throws IOException {
        MapperService ms = columnarMapperService(mapping(b -> b.startObject("a").field("type", "keyword").endObject()));
        try (EscfBatch batch = batchOfJson("{\"a\":{\"b\":{}}}")) {
            assertNull(
                "a leaf conflicting with a field mapper must fall back, not be skipped",
                ShardBatchMapper.resolveMappers(batch, ms.mappingLookup(), indexSettings)
            );
        }
    }

    /** A leaf whose dotted ancestors have no mapper at all is {@link ColumnGroupLookup.NotOwned}, not a conflict. */
    public void testLeafWithNoMappedAncestorIsNotOwned() throws IOException {
        MapperService ms = columnarMapperService(mapping(b -> b.startObject("a").field("type", "keyword").endObject()));
        assertThat(ColumnGroupResolver.findColumnGroup("x.y", ms.mappingLookup()), instanceOf(ColumnGroupLookup.NotOwned.class));
        // A leaf with no dots has no ancestors to walk at all.
        assertThat(ColumnGroupResolver.findColumnGroup("x", ms.mappingLookup()), instanceOf(ColumnGroupLookup.NotOwned.class));
    }

    /**
     * {@link ColumnGroupResolver#locate} keeps the source spelling of every name below the owner path, cuts a name that
     * crosses the owner path down to its remainder, and only reports an owner object when no name crosses it.
     */
    public void testLocateKeepsPathNamesBelowOwnerPath() throws IOException {
        assertLocated("{\"h\":{\"a\":{\"b\":1}}}", "h", SubFieldPath.of("a", "b"), true);
        assertLocated("{\"h\":{\"a.b\":1}}", "h", SubFieldPath.of("a.b"), true);
        assertLocated("{\"h\":{\"a.b\":{\"c\":1}}}", "h", SubFieldPath.of("a.b", "c"), true);
        assertLocated("{\"h.a\":{\"b\":1}}", "h", SubFieldPath.of("a", "b"), false);
        assertLocated("{\"h.a.b\":1}", "h", SubFieldPath.of("a.b"), false);
        assertLocated("{\"x.y\":{\"h\":{\"a\":1}}}", "x.y.h", SubFieldPath.of("a"), true);
        assertLocated("{\"x\":{\"y.z\":1}}", "", SubFieldPath.of("x", "y.z"), true);
    }

    private static void assertLocated(String json, String ownerPath, SubFieldPath expectedPath, boolean expectOwnerObject)
        throws IOException {
        final SourceSchema schema = schemaOfJson(json);
        assertEquals(1, schema.leafCount());
        final ColumnGroupResolver.GroupLeaf groupLeaf = ColumnGroupResolver.locate(schema, 0, schema.getFullPath(0).length(), ownerPath);
        assertEquals(json, expectedPath, groupLeaf.relativePath());
        if (expectOwnerObject == false) {
            assertEquals(json, -1, groupLeaf.ownerObject());
        } else if (ownerPath.isEmpty()) {
            assertEquals(json, 0, groupLeaf.ownerObject());
        } else {
            assertEquals(json, ownerPath.substring(ownerPath.lastIndexOf('.') + 1), schema.getNonLeafName(groupLeaf.ownerObject()));
        }
    }

    /**
     * A source name that spans a flattened field's path, like {@code {"flat.a.b":"v"}} or {@code {"flat.a":{"b":"v"}}}, stays one
     * field name below the root when subobjects are disabled there, as in strict columnar modes. The row path never hands it to the
     * flattened field and rejects the document, so the batch path must fall back rather than index it as the key {@code a.b}.
     */
    public void testDottedNameSpanningFlattenedPathFallsBack() throws IOException {
        MapperService ms = columnarMapperService(mapping(b -> b.startObject("flat").field("type", "flattened").endObject()));
        for (String json : List.of("{\"flat.k\":\"v\"}", "{\"flat.a.b\":\"v\"}", "{\"flat.a\":{\"b\":\"v\"}}")) {
            DocumentParsingException e = expectThrows(DocumentParsingException.class, () -> ms.documentMapper().parse(source(json)));
            assertThat(json, e.getMessage(), containsString("it is mapped as part of a nested or flattened object"));
            assertNull(
                "batch path accepts " + json + " which the row path rejects",
                ShardBatchMapper.resolveMappers(schemaOfJson(json), ms.mappingLookup(), indexSettings)
            );
        }
    }

    /**
     * A literal dotted key inside the flattened object ({@code {"flat":{"a.b":"v"}}}) and the
     * equivalent nested object ({@code {"flat":{"a":{"b":"v"}}}}) keep their path names apart, but both join to {@code a.b}.
     */
    public void testLiteralDottedKeyAndNestedObjectYieldSameRelativeKey() throws IOException {
        MapperService ms = columnarMapperService(mapping(b -> b.startObject("flat").field("type", "flattened").endObject()));

        // Shape 1: literal dotted key inside flat value → ESCF leaf "flat.a.b" under non-leaf "flat"
        SourceSchema schemaDotted = schemaOfJson("{\"flat\":{\"a.b\":\"v\"}}");
        BatchMapperResolution resDotted = ShardBatchMapper.resolveMappers(schemaDotted, ms.mappingLookup(), indexSettings);
        assertNotNull(resDotted);
        assertArrayEquals(new SubFieldPath[] { SubFieldPath.of("a.b") }, resDotted.columnGroups()[0].relativePaths());

        // Shape 2: nested object → ESCF leaf "flat.a.b" via non-leaf "a" under non-leaf "flat"
        SourceSchema schemaObj = schemaOfJson("{\"flat\":{\"a\":{\"b\":\"v\"}}}");
        BatchMapperResolution resObj = ShardBatchMapper.resolveMappers(schemaObj, ms.mappingLookup(), indexSettings);
        assertNotNull(resObj);
        assertArrayEquals(new SubFieldPath[] { SubFieldPath.of("a", "b") }, resObj.columnGroups()[0].relativePaths());

        assertEquals(resDotted.columnGroups()[0].relativePaths()[0].joined(), resObj.columnGroups()[0].relativePaths()[0].joined());
    }

    /**
     * Both aliasing shapes in one batch produce two columns in the same group, whose relative paths both join to
     * {@code a.b}. This is safe for a group mapper: every column of the group is handed to
     * {@code mapColumnGroupBatch} in one call and merged into a single per-document output, so this holds even
     * when one document carries both spellings (see {@code FlattenedFieldMapperColumnarCompatibilityTests}).
     */
    public void testAliasedKeysProduceTwoColumnsInOneGroup() throws IOException {
        MapperService ms = columnarMapperService(mapping(b -> b.startObject("flat").field("type", "flattened").endObject()));
        // Two docs in the batch: one uses the dotted shape, one uses the nested-object shape.
        SourceSchema schema = schemaOfJson("{\"flat\":{\"a.b\":1}}", "{\"flat\":{\"a\":{\"b\":2}}}");
        BatchMapperResolution resolution = ShardBatchMapper.resolveMappers(schema, ms.mappingLookup(), indexSettings);
        assertNotNull(resolution);
        assertEquals(1, resolution.columnGroups().length);
        // Two leaf indexes, with the paths [a.b] and [a, b], which both join to "a.b".
        assertEquals(2, resolution.columnGroups()[0].leafIndexes().length);
        assertArrayEquals(
            new SubFieldPath[] { SubFieldPath.of("a.b"), SubFieldPath.of("a", "b") },
            resolution.columnGroups()[0].relativePaths()
        );

        // Both spellings inside one document is the same story: still one group, still two columns.
        SourceSchema oneDoc = schemaOfJson("{\"flat\":{\"a.b\":1,\"a\":{\"b\":2}}}");
        BatchMapperResolution single = ShardBatchMapper.resolveMappers(oneDoc, ms.mappingLookup(), indexSettings);
        assertNotNull(single);
        assertArrayEquals(
            new SubFieldPath[] { SubFieldPath.of("a.b"), SubFieldPath.of("a", "b") },
            single.columnGroups()[0].relativePaths()
        );
    }

    /**
     * A per-leaf mapper gets one {@code mapColumnBatch} call per column, so a document spelling the same field both
     * ways ({@code {"a":{"b":1},"a.b":3}}) would emit two independent outputs where the sequential path emits one
     * merged multi-valued field — for a keyword, two doc-value blobs and two count entries instead of one of each.
     * The batch must fall back.
     */
    public void testAliasedPerLeafColumnsFallBack() throws IOException {
        MapperService ms = columnarMapperService(mapping(b -> {
            b.startObject("a");
            b.startObject("properties");
            b.startObject("b").field("type", "keyword").endObject();
            b.endObject();
            b.endObject();
        }));
        SourceSchema schema = schemaOfJson("{\"a\":{\"b\":\"x\"},\"a.b\":\"y\"}");
        assertEquals("both spellings should survive encoding as separate columns", 2, schema.leafCount());
        assertEquals("a.b", schema.getFullPath(0));
        assertEquals("a.b", schema.getFullPath(1));

        assertNull(ShardBatchMapper.resolveMappers(schema, ms.mappingLookup(), indexSettings));
    }

    /**
     * The aliasing check is batch-wide rather than per-document, so it also trips when the two spellings come from
     * different documents. That case would in fact be safe — neither document carries both columns — but detecting it
     * needs per-row inspection, and {@code resolveMappers} runs once per batch. Falling back costs a slow path on a
     * rare input.
     */
    public void testAliasedPerLeafColumnsAcrossDocumentsAlsoFallBack() throws IOException {
        MapperService ms = columnarMapperService(mapping(b -> {
            b.startObject("a");
            b.startObject("properties");
            b.startObject("b").field("type", "keyword").endObject();
            b.endObject();
            b.endObject();
        }));
        SourceSchema schema = schemaOfJson("{\"a\":{\"b\":\"x\"}}", "{\"a.b\":\"y\"}");
        assertNull(ShardBatchMapper.resolveMappers(schema, ms.mappingLookup(), indexSettings));
    }

    /** Control: a single spelling repeated across documents is one column and must not trip the aliasing check. */
    public void testSameSpellingAcrossDocumentsIsOneColumn() throws IOException {
        MapperService ms = columnarMapperService(mapping(b -> {
            b.startObject("a");
            b.startObject("properties");
            b.startObject("b").field("type", "keyword").endObject();
            b.endObject();
            b.endObject();
        }));
        SourceSchema schema = schemaOfJson("{\"a\":{\"b\":\"x\"}}", "{\"a\":{\"b\":\"y\"}}");
        assertEquals(1, schema.leafCount());
        assertNotNull(ShardBatchMapper.resolveMappers(schema, ms.mappingLookup(), indexSettings));
    }

    /** A root keyword {@code host} and a nested {@code comments} with a keyword {@code text}. */
    private static CheckedConsumer<XContentBuilder, IOException> hostAndComments() {
        return b -> {
            b.startObject("host").field("type", "keyword").endObject();
            b.startObject("comments").field("type", "nested").startObject("properties");
            b.startObject("text").field("type", "keyword").endObject();
            b.endObject().endObject();
        };
    }

    /**
     * The leaf under the nested object resolves to an ordinary keyword mapper in {@code MappingLookup}, so nothing else would stop
     * the value from landing in the root document. The object spelling leaf must be claimed by the nested mapper instead.
     */
    public void testNestedObjectSpellingLeafIsClaimed() throws IOException {
        MapperService ms = columnarMapperService(mapping(hostAndComments()));
        assertThat(ms.mappingLookup().getMapper("comments.text"), instanceOf(KeywordFieldMapper.class));

        SourceSchema schema = schemaOfJson("{\"host\":\"srv\",\"comments\":{\"text\":\"a\"}}");
        BatchMapperResolution resolution = ShardBatchMapper.resolveMappers(schema, ms.mappingLookup(), indexSettings);
        assertNotNull(resolution);
        final int host = schema.findLeaf("host", 0);
        final int text = schema.findLeaf("text", schema.findNonLeaf("comments", 0));
        assertThat(resolution.columnMappers()[host], instanceOf(KeywordFieldMapper.class));
        assertNull("the nested leaf is not mapped to a root column", resolution.columnMappers()[text]);
        assertEquals(1, resolution.nestedGroups().length);
        final ShardBatchMapper.NestedGroupResolution group = resolution.nestedGroups()[0];
        assertEquals("comments", group.mapper().fullPath());
        assertEquals(0, group.valueLeaves().length);
        assertArrayEquals(new int[] { text }, group.objectSpellingLeaves());
        assertArrayEquals(new String[] { "text" }, group.relativeKeys());
    }

    /** The array spelling is one leaf at the nested path. */
    public void testNestedValueLeafIsClaimed() throws IOException {
        MapperService ms = columnarMapperService(mapping(hostAndComments()));
        SourceSchema schema = schemaOfJson("{\"host\":\"srv\",\"comments\":[{\"text\":\"a\"}]}");
        BatchMapperResolution resolution = ShardBatchMapper.resolveMappers(schema, ms.mappingLookup(), indexSettings);
        assertNotNull(resolution);
        final int comments = schema.findLeaf("comments", 0);
        assertNull(resolution.columnMappers()[comments]);
        assertEquals(1, resolution.nestedGroups().length);
        assertArrayEquals(new int[] { comments }, resolution.nestedGroups()[0].valueLeaves());
        assertEquals(0, resolution.nestedGroups()[0].objectSpellingLeaves().length);
    }

    /** Both spellings in one batch resolve: only a row that uses both is a problem, and the shredder checks rows. */
    public void testNestedBothSpellingsInOneBatchAreClaimed() throws IOException {
        MapperService ms = columnarMapperService(mapping(hostAndComments()));
        SourceSchema schema = schemaOfJson("{\"comments\":[{\"text\":\"a\"}]}", "{\"comments\":{\"text\":\"b\"}}");
        BatchMapperResolution resolution = ShardBatchMapper.resolveMappers(schema, ms.mappingLookup(), indexSettings);
        assertNotNull(resolution);
        assertEquals(1, resolution.nestedGroups().length);
        assertEquals(1, resolution.nestedGroups()[0].valueLeaves().length);
        assertEquals(1, resolution.nestedGroups()[0].objectSpellingLeaves().length);
    }

    /** A nested mapping resolves for a batch that never touches it, so such a batch keeps the batch path. */
    public void testNestedMappingResolvesWhenBatchDoesNotUseIt() throws IOException {
        MapperService ms = columnarMapperService(mapping(hostAndComments()));
        BatchMapperResolution resolution = ShardBatchMapper.resolveMappers(schemaOf("host"), ms.mappingLookup(), indexSettings);
        assertNotNull(resolution);
        assertThat(resolution.columnMappers()[0], instanceOf(KeywordFieldMapper.class));
        assertEquals(0, resolution.nestedGroups().length);
    }

    /** A nested field under a plain object has the full path {@code meta.comments}, in both the object and the dotted spelling. */
    public void testNestedUnderPlainObjectIsClaimed() throws IOException {
        MapperService ms = columnarMapperService(mapping(b -> {
            b.startObject("meta").startObject("properties");
            b.startObject("comments").field("type", "nested").startObject("properties");
            b.startObject("text").field("type", "keyword").endObject();
            b.endObject().endObject();
            b.endObject().endObject();
        }));
        for (String json : List.of(
            "{\"meta\":{\"comments\":[{\"text\":\"a\"}]}}",
            "{\"meta.comments\":[{\"text\":\"a\"}]}",
            "{\"meta\":{\"comments\":{\"text\":\"a\"}}}"
        )) {
            BatchMapperResolution resolution = ShardBatchMapper.resolveMappers(schemaOfJson(json), ms.mappingLookup(), indexSettings);
            assertNotNull(json, resolution);
            assertEquals(json, 1, resolution.nestedGroups().length);
            assertEquals(json, "meta.comments", resolution.nestedGroups()[0].mapper().fullPath());
        }
    }

    /** The groups are ordered by nested path, so that every node resolves a batch alike whatever its source order. */
    public void testNestedGroupsAreOrderedByPath() throws IOException {
        MapperService ms = columnarMapperService(mapping(b -> {
            b.startObject("b").field("type", "nested").startObject("properties");
            b.startObject("x").field("type", "keyword").endObject();
            b.endObject().endObject();
            b.startObject("a").field("type", "nested").startObject("properties");
            b.startObject("y").field("type", "keyword").endObject();
            b.endObject().endObject();
        }));
        BatchMapperResolution resolution = ShardBatchMapper.resolveMappers(
            schemaOfJson("{\"b\":[{\"x\":\"1\"}],\"a\":[{\"y\":\"2\"}]}"),
            ms.mappingLookup(),
            indexSettings
        );
        assertNotNull(resolution);
        assertEquals(2, resolution.nestedGroups().length);
        assertEquals("a", resolution.nestedGroups()[0].mapper().fullPath());
        assertEquals("b", resolution.nestedGroups()[1].mapper().fullPath());
    }

    /**
     * A dotted key across the nested boundary trips an assertion on the sequential path, and an object inside the nested object makes
     * an extra level of child documents. Both fall back.
     */
    public void testNestedLeafThatCrossesTheBoundaryFallsBack() throws IOException {
        MapperService ms = columnarMapperService(mapping(b -> {
            b.startObject("comments").field("type", "nested").startObject("properties");
            b.startObject("text").field("type", "keyword").endObject();
            b.startObject("o").startObject("properties").startObject("x").field("type", "long").endObject().endObject().endObject();
            b.endObject().endObject();
        }));
        for (String json : List.of("{\"comments.text\":\"a\"}", "{\"comments\":{\"o\":{\"x\":1}}}")) {
            assertNull(json, ShardBatchMapper.resolveMappers(schemaOfJson(json), ms.mappingLookup(), indexSettings));
        }
    }

    /** Only the strict columnar modes nest one level and reject copy_to, so a nested mapping in another mode falls back. */
    public void testNestedInNonColumnarModeFallsBack() throws IOException {
        MapperService ms = tsdbMapperService(Settings.EMPTY, mapping(b -> {
            b.startObject("@timestamp").field("type", "date").endObject();
            b.startObject("dim").field("type", "keyword").field("time_series_dimension", true).endObject();
            b.startObject("comments").field("type", "nested").startObject("properties");
            b.startObject("text").field("type", "keyword").endObject();
            b.endObject().endObject();
        }));
        assertNull(ShardBatchMapper.resolveMappers(schemaOf("dim"), ms.mappingLookup(), ms.getIndexSettings()));
    }

    /** An index created before strict columnar rejected include_in_parent and include_in_root can still have them, so it falls back. */
    public void testNestedInIndexBeforeIncludeInParentRejectionFallsBack() throws IOException {
        final IndexVersion olderVersion = IndexVersionUtils.getPreviousVersion(IndexVersions.COLUMNAR_REJECTS_NESTED_INCLUDE_IN_PARENT);
        MapperService ms = createMapperService(
            olderVersion,
            Settings.builder().put(IndexSettings.MODE.getKey(), IndexMode.COLUMNAR.getName()).build(),
            mapping(b -> {
                b.startObject("host").field("type", "keyword").endObject();
                b.startObject("comments").field("type", "nested").field("include_in_parent", true).startObject("properties");
                b.startObject("text").field("type", "keyword").endObject();
                b.endObject().endObject();
            })
        );
        assertNull(ShardBatchMapper.resolveMappers(schemaOf("host"), ms.mappingLookup(), ms.getIndexSettings()));
    }

    private static void assumeUnmappedSinkAvailable() {
        assumeTrue("flattened_unmapped_fields is enabled", FlattenedFieldMapper.UNMAPPED_FIELDS_FEATURE_FLAG.isEnabled());
    }

    /**
     * With root {@code dynamic: flattened}, an unmapped leaf is absorbed by the {@code _unmapped} sink instead of forcing a fallback.
     */
    public void testUnmappedLeafIsAbsorbedByTheSink() throws IOException {
        assumeUnmappedSinkAvailable();
        MapperService ms = columnarMapperService(dynamicFlattened(b -> b.startObject("host").field("type", "keyword").endObject()));
        SourceSchema schema = schemaOfJson("{\"host\":\"srv\",\"unknown\":\"x\"}");
        BatchMapperResolution resolution = ShardBatchMapper.resolveMappers(schema, ms.mappingLookup(), indexSettings);
        assertNotNull("an unmapped leaf should be sunk, not force a fallback", resolution);

        assertThat(resolution.columnMappers()[schema.findLeaf("host", 0)], instanceOf(KeywordFieldMapper.class));
        assertNull(resolution.columnMappers()[schema.findLeaf("unknown", 0)]);

        assertEquals(1, resolution.columnGroups().length);
        assertEquals(FlattenedFieldMapper.UNMAPPED_SINK_NAME, resolution.columnGroups()[0].mapper().fullPath());
        assertArrayEquals(new SubFieldPath[] { SubFieldPath.of("unknown") }, resolution.columnGroups()[0].relativePaths());
    }

    /**
     * The sink is keyed by the leaf's <em>full</em> dotted path, matching {@code UnmappedSinkFieldMapper.absorb},
     * which calls {@code indexValueAtPath(context, context.path().pathAsText(name))}. This differs from a real
     * flattened field, whose relative keys have the owner prefix stripped.
     */
    public void testSinkKeysUnmappedLeafByFullDottedPath() throws IOException {
        assumeUnmappedSinkAvailable();
        MapperService ms = columnarMapperService(dynamicFlattened(b -> b.startObject("host").field("type", "keyword").endObject()));
        SourceSchema schema = schemaOfJson("{\"a\":{\"b\":\"x\"}}");
        BatchMapperResolution resolution = ShardBatchMapper.resolveMappers(schema, ms.mappingLookup(), indexSettings);
        assertNotNull(resolution);
        assertEquals(1, resolution.columnGroups().length);
        assertArrayEquals(new SubFieldPath[] { SubFieldPath.of("a", "b") }, resolution.columnGroups()[0].relativePaths());
    }

    /**
     * The sink is a metadata field, so a document key under {@code _unmapped} must reach the sequential parser, which rejects it. Both
     * {@code {"_unmapped":{"a":..}}} and the dotted {@code {"_unmapped.a":..}} become the batch leaf {@code _unmapped.a}, and neither may
     * be silently written into the sink as key {@code a}.
     */
    public void testLeafUnderSinkNameFallsBack() throws IOException {
        assumeUnmappedSinkAvailable();
        MapperService ms = columnarMapperService(dynamicFlattened(b -> {}));
        String key = randomAlphaOfLength(5);
        String json = randomBoolean() ? "{\"_unmapped\":{\"" + key + "\":\"x\"}}" : "{\"_unmapped." + key + "\":\"x\"}";
        assertNull(ShardBatchMapper.resolveMappers(schemaOfJson(json), ms.mappingLookup(), indexSettings));
    }

    /**
     * A document key {@code _unmapped} holding a value resolves to the sink itself rather than to a leaf under it. The sink never maps a
     * column of its own, so the batch must fall back at resolve time and let the sequential parser reject the key, instead of assigning the
     * sink to the column and failing later inside {@code mapColumnBatch}.
     */
    public void testSinkNameAsLeafFallsBack() throws IOException {
        assumeUnmappedSinkAvailable();
        MapperService ms = columnarMapperService(dynamicFlattened(b -> {}));
        String value = randomAlphaOfLength(5);
        String json = randomBoolean() ? "{\"_unmapped\":\"" + value + "\"}" : "{\"_unmapped\":[\"" + value + "\"]}";
        assertNull(ShardBatchMapper.resolveMappers(schemaOfJson(json), ms.mappingLookup(), indexSettings));
    }

    /**
     * Dynamic templates are tried before the sink on the sequential path, and a match creates a concrete field rather
     * than absorbing the value. The batch path cannot evaluate templates, so it must fall back instead of guessing.
     */
    public void testDynamicTemplatesPreEmptTheSink() throws IOException {
        assumeUnmappedSinkAvailable();
        MapperService ms = columnarMapperService(topMapping(b -> {
            b.field("dynamic", "flattened");
            b.startArray("dynamic_templates");
            b.startObject();
            b.startObject("strings_as_keyword");
            b.field("match_mapping_type", "string");
            b.startObject("mapping").field("type", "keyword").endObject();
            b.endObject();
            b.endObject();
            b.endArray();
            b.startObject("properties");
            b.startObject("host").field("type", "keyword").endObject();
            b.endObject();
        }));
        SourceSchema schema = schemaOfJson("{\"host\":\"srv\",\"unknown\":\"x\"}");
        assertNull(
            "a dynamic template may claim the leaf before the sink does",
            ShardBatchMapper.resolveMappers(schema, ms.mappingLookup(), indexSettings)
        );
    }

    /** The sink exists on every new strict columnar index, but a root {@code dynamic: false} falls back rather than absorbing the leaf. */
    public void testRootDynamicFalseDoesNotAbsorb() throws IOException {
        assumeUnmappedSinkAvailable();
        MapperService ms = columnarMapperServiceAcceptingDynamicFalse(Settings.EMPTY, topMapping(b -> {
            b.field("dynamic", "false");
            b.startObject("properties");
            b.startObject("host").field("type", "keyword").endObject();
            b.endObject();
        }));
        assertNull(
            "an explicitly disabled dynamic must not sink",
            ShardBatchMapper.resolveMappers(schemaOfJson("{\"host\":\"srv\",\"unknown\":\"x\"}"), ms.mappingLookup(), indexSettings)
        );
    }

    /**
     * The sink is on every new strict columnar index, so a sink whose wrapped flattened mapper cannot batch (here because
     * {@code index.mapping.flattened.store_root_doc_values: true} adds root doc values) must not turn off the batch path for the whole
     * index: a batch with no unmapped leaf still batches, and only a batch that would absorb a leaf falls back.
     */
    public void testSinkThatCannotBatchFallsBackOnlyWhenAbsorbing() throws IOException {
        assumeUnmappedSinkAvailable();
        Settings rootDocValues = Settings.builder().put(IndexSettings.STORE_FLATTENED_ROOT_DOC_VALUES.getKey(), true).build();
        MapperService ms = columnarMapperService(
            rootDocValues,
            dynamicFlattened(b -> b.startObject("host").field("type", "keyword").endObject())
        );
        IndexSettings settings = columnarIndexSettings(rootDocValues);
        assertNotNull(ShardBatchMapper.resolveMappers(schemaOfJson("{\"host\":\"srv\"}"), ms.mappingLookup(), settings));
        assertNull(ShardBatchMapper.resolveMappers(schemaOfJson("{\"host\":\"srv\",\"unknown\":\"x\"}"), ms.mappingLookup(), settings));
    }

    /**
     * With subobjects disabled the sequential path still applies object-matching dynamic templates to an unmapped object under
     * {@code dynamic: false} or an {@code enabled: false} prefix ({@code DocumentParser#parseObjectDynamic}), so a template can map and
     * index a value there.
     * The batch path cannot evaluate templates, and falls back for every unmapped leaf under {@code dynamic: false}.
     */
    @TestLogging(reason = "asserts the fallback reason", value = "org.elasticsearch.index.mapper.ShardBatchMapper:DEBUG")
    public void testUnmappedObjectMatchingDynamicTemplateFallsBack() throws IOException {
        for (boolean disabledObject : new boolean[] { true, false }) {
            final Settings logsdbColumnar = Settings.builder()
                .put(IndexSettings.MODE.getKey(), IndexMode.LOGSDB_COLUMNAR.getName())
                .build();
            final XContentBuilder mapping = topMapping(b -> {
                if (disabledObject == false) {
                    b.field("dynamic", "false");
                }
                b.startArray("dynamic_templates").startObject().startObject("objects_under_off_as_flattened");
                b.field("path_match", "off.*").field("match_mapping_type", "object");
                b.startObject("mapping").field("type", "flattened").endObject();
                b.endObject().endObject().endArray();
                b.startObject("properties");
                if (disabledObject) {
                    b.startObject("off").field("type", "object").field("enabled", false).endObject();
                }
                b.endObject();
            });
            final MapperService ms = columnarMapperServiceAcceptingEnabledFalse(logsdbColumnar, mapping);
            assertTrue(ms.getIndexSettings().getMode().isStrictColumnar());
            final String object = randomAlphaOfLength(5);
            final String json = "{\"@timestamp\":"
                + randomNonNegativeLong() % 4_000_000_000_000L
                + ",\"off\":{\""
                + object
                + "\":{\""
                + randomAlphaOfLength(5)
                + "\":\""
                + randomAlphanumericOfLength(8)
                + "\"}}}";

            // The premise: the sequential path maps off.<object> as flattened through the template and indexes the value.
            final ParsedDocument doc = ms.documentMapper().parse(source(json));
            assertNotNull("the template must add a mapping", doc.dynamicMappingsUpdate());
            final Mapping update = ms.parseMapping("_doc", MapperService.MergeReason.MAPPING_UPDATE, doc.dynamicMappingsUpdate());
            assertThat(update.getRoot().getMapper("off." + object), instanceOf(FlattenedFieldMapper.class));
            assertTrue(
                "the value must be indexed under off." + object,
                doc.rootDoc().getFields().stream().anyMatch(f -> f.name().startsWith("off." + object))
            );

            assertFallsBackForUnmappedLeafUnderDynamicFalse(json, ms);
        }
    }

    /**
     * Outside strict-columnar modes an unmapped leaf under {@code dynamic: false} is dropped where the sequential path keeps nothing, but
     * the sequential path rejects one that matches {@code routing_path} ({@code DocumentParser#failIfMatchesRoutingPath}) rather than
     * dropping it, so the batch must fall back and let it raise the error.
     */
    public void testUnmappedLeafMatchingRoutingPathFallsBack() throws IOException {
        final MapperService ms = tsdbMapperService(
            Settings.builder()
                .put(IgnoredSourceFieldMapper.SKIP_IGNORED_SOURCE_WRITE_SETTING.getKey(), true)
                .putList(IndexMetadata.INDEX_ROUTING_PATH.getKey(), "labels.*")
                .build(),
            tsdbMapping("false", "false")
        );
        assertFalse(ms.getIndexSettings().getMode().isStrictColumnar());
        assertNotNull(ShardBatchMapper.resolveMappers(schemaOf("known", "unknown"), ms.mappingLookup(), ms.getIndexSettings()));
        assertNull(
            "an unmapped leaf matching routing_path must fall back, not be dropped",
            ShardBatchMapper.resolveMappers(
                schemaOfJson("{\"known\":" + randomLong() + ",\"labels\":{\"host\":\"" + randomAlphanumericOfLength(5) + "\"}}"),
                ms.mappingLookup(),
                ms.getIndexSettings()
            )
        );
    }

    /**
     * {@code DotExpandingXContentParser} rejects dotted names with blank segments, but the columnar encoder keeps them
     * verbatim. As empty objects they would otherwise be skipped like any other empty-object column while the sequential path rejects them.
     */
    public void testMalformedDottedFieldNameFallsBack() throws IOException {
        MapperService ms = columnarMapperService(mapping(b -> b.startObject("known").field("type", "keyword").endObject()));
        // Empty segments and all-whitespace segments. Note "a. b" and "a .b" are NOT malformed: their segments
        // are " b" and "a ", which are not blank, and the sequential path accepts them too.
        for (String json : List.of("{\"a..b\":{}}", "{\".a\":{}}", "{\"a. .b\":{}}", "{\"a.\\t.b\":{}}")) {
            try (EscfBatch batch = batchOfJson(json)) {
                assertNull("expected fallback for " + json, ShardBatchMapper.resolveMappers(batch, ms.mappingLookup(), indexSettings));
            }
        }
    }

    /** Names the sequential path tolerates around blank segments must not trigger the malformed-name fallback. */
    public void testDottedNameWithNonBlankSegmentsIsNotMalformed() throws IOException {
        MapperService ms = columnarMapperService(mapping(b -> b.startObject("known").field("type", "keyword").endObject()));
        for (String json : List.of("{\"a. b\":{}}", "{\"a .b\":{}}")) {
            try (EscfBatch batch = batchOfJson(json)) {
                assertNotNull(
                    "expected no fallback for " + json,
                    ShardBatchMapper.resolveMappers(batch, ms.mappingLookup(), indexSettings)
                );
            }
        }
    }

    /**
     * A trailing dot is the one case where the check is deliberately over-eager: {@code DotExpandingXContentParser}
     * trims it and treats {@code "a."} as plain {@code "a"}, while this falls back. That costs a slow path, not
     * correctness, and keeps the check a simple blank-segment scan.
     */
    public void testTrailingDotFallsBackEvenThoughRowPathTrimsIt() throws IOException {
        // "a" is deliberately left unmapped: a mapper there would make "a." a ColumnGroupLookup.Conflict and the
        // batch would fall back for that reason instead, leaving the blank-segment check untested.
        MapperService ms = columnarMapperService(mapping(b -> b.startObject("known").field("type", "keyword").endObject()));
        try (EscfBatch batch = batchOfJson("{\"a.\":{}}")) {
            assertNull(ShardBatchMapper.resolveMappers(batch, ms.mappingLookup(), indexSettings));
        }
    }

    /**
     * A name without dots is never expanded, so the sequential path does not validate it either — it must not be
     * treated as malformed here, otherwise the batch would fall back where the sequential path indexes normally.
     */
    public void testDotlessBlankFieldNameIsNotMalformed() throws IOException {
        MapperService ms = columnarMapperService(mapping(b -> b.startObject("known").field("type", "keyword").endObject()));
        try (EscfBatch batch = batchOfJson("{\"known\":\"" + randomAlphanumericOfLength(5) + "\",\" \":{}}")) {
            BatchMapperResolution resolution = ShardBatchMapper.resolveMappers(batch, ms.mappingLookup(), indexSettings);
            assertNotNull("a dotless blank name is not malformed; it is simply unmapped", resolution);
            assertNull(resolution.columnMappers()[batch.schema().findLeaf(" ", 0)]);
        }
    }

    /** Control for the two tests above: the same mapping without the nested object resolves normally. */
    public void testPlainObjectWithSameShapeResolves() throws IOException {
        MapperService ms = columnarMapperService(mapping(b -> {
            b.startObject("host").field("type", "keyword").endObject();
            b.startObject("comments");
            b.startObject("properties");
            b.startObject("text").field("type", "keyword").endObject();
            b.endObject();
            b.endObject();
        }));
        SourceSchema schema = schemaOfJson("{\"host\":\"srv\",\"comments\":{\"text\":\"a\"}}");
        BatchMapperResolution resolution = ShardBatchMapper.resolveMappers(schema, ms.mappingLookup(), indexSettings);
        assertNotNull(resolution);
        assertThat(resolution.columnMappers()[schema.findLeaf("host", 0)], instanceOf(KeywordFieldMapper.class));
        assertThat(
            resolution.columnMappers()[schema.findLeaf("text", schema.findNonLeaf("comments", 0))],
            instanceOf(KeywordFieldMapper.class)
        );
    }

    /**
     * An unmapped empty-object leaf (every row is {@code {}}) should not abort batch indexing: the sequential path
     * produces nothing for that field regardless of the {@code dynamic} setting, so skipping it is safe.
     *
     * <p>The test uses a real {@link EscfBatch} so that {@link EscfBatch#isEmptyObjectColumn} is exercised end-to-end,
     * unlike the schema-only overload which always returns {@code false} for every column.
     */
    public void testEmptyObjectColumnDoesNotAbortBatch() throws IOException {
        MapperService ms = columnarMapperService(mapping(b -> b.startObject("host").field("type", "keyword").endObject()));

        // Batch where "pipeline_artifact" resolves to an empty-object leaf in every row — should succeed.
        try (EscfBatch batch = batchOfJson("{\"host\":\"srv\",\"pipeline_artifact\":{}}")) {
            BatchMapperResolution resolution = ShardBatchMapper.resolveMappers(batch, ms.mappingLookup(), indexSettings);
            assertNotNull("empty-object column must not abort batch indexing", resolution);
            int emptyCol = batch.schema().findLeaf("pipeline_artifact", 0);
            assertNull("empty-object column should map to null, not a real mapper", resolution.columnMappers()[emptyCol]);
            int hostCol = batch.schema().findLeaf("host", 0);
            assertThat(resolution.columnMappers()[hostCol], instanceOf(KeywordFieldMapper.class));
        }

        // Batch where "pipeline_artifact" carries a real value — must still fall back.
        try (EscfBatch batch = batchOfJson("{\"host\":\"srv\",\"pipeline_artifact\":\"real_value\"}")) {
            assertNull(
                "a column with real values must still abort under dynamic=TRUE",
                ShardBatchMapper.resolveMappers(batch, ms.mappingLookup(), indexSettings)
            );
        }

        // The skip is gated on strict-columnar mode: a standard-mode index must still fall back.
        IndexSettings standardSettings = new IndexSettings(
            new IndexMetadata.Builder("index").settings(
                indexSettings(IndexVersion.current(), 1, 0).put(IndexSettings.MODE.getKey(), IndexMode.STANDARD.getName()).build()
            ).build(),
            Settings.EMPTY
        );
        try (EscfBatch batch = batchOfJson("{\"host\":\"srv\",\"pipeline_artifact\":{}}")) {
            assertNull(
                "empty-object skip must not apply outside strict-columnar mode",
                ShardBatchMapper.resolveMappers(batch, ms.mappingLookup(), standardSettings)
            );
        }
    }

    /**
     * Under {@code dynamic: strict} the sequential path rejects an unmapped empty object or null, so the empty-object skip must not
     * apply: the batch falls back and the sequential path raises the error. Covers a root {@code dynamic: strict} and a strict object
     * prefix, which strict columnar modes keep in {@code prefix_properties}.
     */
    public void testEmptyObjectColumnUnderDynamicStrictFallsBack() throws IOException {
        MapperService rootStrict = columnarMapperService(topMapping(b -> {
            b.field("dynamic", "strict");
            b.startObject("properties");
            b.startObject("host").field("type", "keyword").endObject();
            b.endObject();
        }));
        MapperService objectStrict = columnarMapperService(mapping(b -> {
            b.startObject("host").field("type", "keyword").endObject();
            b.startObject("obj").field("dynamic", "strict");
            b.startObject("properties").startObject("field").field("type", "long").endObject().endObject();
            b.endObject();
        }));
        assertStrictEmptyValueFallsBack(rootStrict, "{\"host\":\"srv\",\"sibling\":{}}");
        assertStrictEmptyValueFallsBack(rootStrict, "{\"host\":\"srv\",\"sibling\":null}");
        assertStrictEmptyValueFallsBack(objectStrict, "{\"host\":\"srv\",\"obj\":{\"sibling\":{}}}");
        assertStrictEmptyValueFallsBack(objectStrict, "{\"host\":\"srv\",\"obj\":{\"sibling\":null}}");
    }

    private void assertStrictEmptyValueFallsBack(MapperService ms, String json) throws IOException {
        expectThrows(StrictDynamicMappingException.class, () -> ms.documentMapper().parse(source(json)));
        try (EscfBatch batch = batchOfJson(json)) {
            assertNull(json, ShardBatchMapper.resolveMappers(batch, ms.mappingLookup(), ms.getIndexSettings()));
        }
    }

    /**
     * Object-form geo_points produce two dotted sub-leaves ({@code loc.lat}, {@code loc.lon}) that
     * resolve to the {@code geo_point} group mapper rather than causing a Conflict.
     */
    public void testGeoPointObjectFormatIsSupported() throws IOException {
        MapperService ms = columnarMapperService(mapping(b -> b.startObject("loc").field("type", "geo_point").endObject()));
        SourceSchema schema = schemaOfJson("{\"loc\":{\"lat\":51.5,\"lon\":-0.1}}");
        BatchMapperResolution resolution = ShardBatchMapper.resolveMappers(schema, ms.mappingLookup(), indexSettings);
        assertNotNull("geo_point object-form should resolve on the columnar path", resolution);
        int latLeaf = schema.findLeaf("lat", schema.findNonLeaf("loc", 0));
        int lonLeaf = schema.findLeaf("lon", schema.findNonLeaf("loc", 0));
        assertNull("loc.lat should be owned by the group", resolution.columnMappers()[latLeaf]);
        assertNull("loc.lon should be owned by the group", resolution.columnMappers()[lonLeaf]);
        assertEquals(1, resolution.columnGroups().length);
        assertThat(resolution.columnGroups()[0].mapper().fullPath(), equalTo("loc"));
    }

    /**
     * The dotted spelling {@code {"loc.lat":…,"loc.lon":…}} gives the row path no object at {@code loc} for the
     * {@code geo_point} mapper to parse, so the batch falls back.
     */
    public void testGeoPointDottedSpellingFallsBack() throws IOException {
        MapperService ms = columnarMapperService(mapping(b -> b.startObject("loc").field("type", "geo_point").endObject()));
        SourceSchema schema = schemaOfJson("{\"loc.lat\":51.5,\"loc.lon\":-0.1}");
        assertNull(ShardBatchMapper.resolveMappers(schema, ms.mappingLookup(), indexSettings));
    }

    /** One dotted document is enough to send a batch that otherwise spells the geo_point as an object to the row path. */
    public void testGeoPointDottedAndObjectSpellingsInOneBatchFallBack() throws IOException {
        MapperService ms = columnarMapperService(mapping(b -> b.startObject("loc").field("type", "geo_point").endObject()));
        SourceSchema schema = schemaOfJson("{\"loc\":{\"lat\":51.5,\"lon\":-0.1}}", "{\"loc.lat\":52.0,\"loc.lon\":0.1}");
        assertNull(ShardBatchMapper.resolveMappers(schema, ms.mappingLookup(), indexSettings));
    }

    /** A dotted key below an object still runs through the geo_point's path when the field itself is nested. */
    public void testGeoPointDottedSpellingUnderObjectFallsBack() throws IOException {
        MapperService ms = columnarMapperService(mapping(b -> b.startObject("a.loc").field("type", "geo_point").endObject()));
        SourceSchema schema = schemaOfJson("{\"a\":{\"loc.lat\":51.5,\"loc.lon\":-0.1}}");
        assertNull(ShardBatchMapper.resolveMappers(schema, ms.mappingLookup(), indexSettings));
    }

    /** Dots above the geo_point's path leave its object intact, so either spelling on its own resolves to the group. */
    public void testGeoPointDottedKeyAbovePathResolvesToGroup() throws IOException {
        MapperService ms = columnarMapperService(mapping(b -> b.startObject("a.loc").field("type", "geo_point").endObject()));
        for (String source : List.of("{\"a.loc\":{\"lat\":51.5,\"lon\":-0.1}}", "{\"a\":{\"loc\":{\"lat\":51.5,\"lon\":-0.1}}}")) {
            BatchMapperResolution resolution = ShardBatchMapper.resolveMappers(schemaOfJson(source), ms.mappingLookup(), indexSettings);
            assertNotNull(source, resolution);
            assertEquals(source, 1, resolution.columnGroups().length);
            assertEquals(source, "a.loc", resolution.columnGroups()[0].mapper().fullPath());
        }
    }

    /**
     * Two objects at the geo_point's path, each holding half of the point. The row path parses each object on its own and
     * rejects both halves, so the batch must not combine them into one point.
     */
    public void testGeoPointSplitAcrossTwoObjectsFallsBack() throws IOException {
        MapperService ms = columnarMapperService(mapping(b -> b.startObject("a.loc").field("type", "geo_point").endObject()));
        SourceSchema schema = schemaOfJson("{\"a.loc\":{\"lat\":51.5},\"a\":{\"loc\":{\"lon\":-0.1}}}");
        assertNull(ShardBatchMapper.resolveMappers(schema, ms.mappingLookup(), indexSettings));
    }

    /** The single-object check covers the whole batch, so two documents spelling the path differently fall back too. */
    public void testGeoPointObjectsSpelledDifferentlyAcrossDocumentsFallBack() throws IOException {
        MapperService ms = columnarMapperService(mapping(b -> b.startObject("a.loc").field("type", "geo_point").endObject()));
        SourceSchema schema = schemaOfJson("{\"a.loc\":{\"lat\":51.5,\"lon\":-0.1}}", "{\"a\":{\"loc\":{\"lat\":52.0,\"lon\":0.1}}}");
        assertNull(ShardBatchMapper.resolveMappers(schema, ms.mappingLookup(), indexSettings));
    }

    /** A geo_point with multi-fields cannot use the columnar path (group mapper requires no multi-fields). */
    public void testGeoPointWithMultiFieldFallsBack() throws IOException {
        MapperService ms = columnarMapperService(mapping(b -> {
            b.startObject("loc");
            b.field("type", "geo_point");
            b.startObject("fields").startObject("hash").field("type", "keyword").endObject().endObject();
            b.endObject();
        }));
        SourceSchema schema = schemaOfJson("{\"loc\":{\"lat\":51.5,\"lon\":-0.1}}");
        assertNull(
            "geo_point with multi-fields cannot use the columnar fast path",
            ShardBatchMapper.resolveMappers(schema, ms.mappingLookup(), indexSettings)
        );
    }

    /** A geo_point with {@code index: true} has BKD points enabled; the columnar path falls back. */
    public void testGeoPointWithIndexTrueFallsBack() throws IOException {
        MapperService ms = columnarMapperService(
            mapping(b -> { b.startObject("loc").field("type", "geo_point").field("index", true).endObject(); })
        );
        SourceSchema schema = schemaOfJson("{\"loc\":{\"lat\":51.5,\"lon\":-0.1}}");
        assertNull(
            "geo_point with index=true (BKD points) cannot use the columnar fast path",
            ShardBatchMapper.resolveMappers(schema, ms.mappingLookup(), indexSettings)
        );
    }

    /** A geo_point with {@code store: true} falls back because no stored-field column is emitted. */
    public void testGeoPointWithStoreTrueFallsBack() throws IOException {
        MapperService ms = createMapperService(
            mapping(b -> { b.startObject("loc").field("type", "geo_point").field("store", true).endObject(); })
        );
        var mapper = (GeoPointFieldMapper) ms.mappingLookup().getMapper("loc");
        assertFalse(
            "geo_point with store=true must not support the columnar fast path",
            mapper.supportsColumnarParse(indexSettings, Set.of())
        );
    }

    /** A geo_point with a configured {@code null_value} falls back (silence would drop the point). */
    public void testGeoPointWithNullValueFallsBack() throws IOException {
        MapperService ms = columnarMapperService(mapping(b -> {
            b.startObject("loc").field("type", "geo_point").field("null_value", "0,0").endObject();
        }));
        SourceSchema schema = schemaOfJson("{\"loc\":{\"lat\":51.5,\"lon\":-0.1}}");
        assertNull(
            "geo_point with null_value falls back (null rows must index the configured point)",
            ShardBatchMapper.resolveMappers(schema, ms.mappingLookup(), indexSettings)
        );
    }

    /**
     * A geo_point declared as a TSDB {@code time_series_metric: position} is supported: its
     * {@code index} parameter defaults to {@code false} and {@code doc_values} is required.
     * <p>
     * We verify {@link GeoPointFieldMapper#supportsColumnarParse} directly rather than going through
     * {@link ShardBatchMapper#resolveMappers} because TSDB metadata mappers (e.g. {@code _tsid}) may
     * not support the columnar path, which would cause {@code resolveMappers} to return {@code null}
     * for reasons unrelated to the geo_point mapper itself.
     */
    public void testGeoPointPositionMetricIsSupported() throws IOException {
        Settings tsdbSettings = Settings.builder()
            .put(IndexSettings.MODE.getKey(), IndexMode.TIME_SERIES.getName())
            .put(IndexMetadata.INDEX_ROUTING_PATH.getKey(), "dim")
            .build();
        MapperService ms = createMapperService(tsdbSettings, mapping(b -> {
            b.startObject("dim").field("type", "keyword").field("time_series_dimension", true).endObject();
            b.startObject("loc").field("type", "geo_point").field("time_series_metric", "position").endObject();
        }));
        var mapper = (GeoPointFieldMapper) ms.mappingLookup().getMapper("loc");
        assertTrue(
            "geo_point with time_series_metric=position should support the columnar path in TSDB mode",
            mapper.supportsColumnarParse(ms.getIndexSettings(), Set.of())
        );
    }

    /** A null leaf at the field's own path (e.g. {@code {"loc":null}}) uses the leaf mapper, not the group. */
    public void testGeoPointLeafAtOwnPathUsesLeafMapper() throws IOException {
        MapperService ms = columnarMapperService(mapping(b -> b.startObject("loc").field("type", "geo_point").endObject()));
        SourceSchema schema = schemaOfJson("{\"loc\":null}");
        BatchMapperResolution resolution = ShardBatchMapper.resolveMappers(schema, ms.mappingLookup(), indexSettings);
        assertNotNull(resolution);
        assertThat(
            "a null leaf at geo_point's own path should use the leaf mapper",
            resolution.columnMappers()[schema.findLeaf("loc", 0)],
            instanceOf(GeoPointFieldMapper.class)
        );
        assertEquals("no group should be created for an own-path leaf", 0, resolution.columnGroups().length);
    }

    /** A batch mixing a null own-path leaf and object-form sub-leaves produces both a leaf mapper and a group. */
    public void testGeoPointOwnPathLeafAndGroupCoexist() throws IOException {
        MapperService ms = columnarMapperService(mapping(b -> b.startObject("loc").field("type", "geo_point").endObject()));
        SourceSchema schema = schemaOfJson("{\"loc\":null}", "{\"loc\":{\"lat\":51.5,\"lon\":-0.1}}");
        BatchMapperResolution resolution = ShardBatchMapper.resolveMappers(schema, ms.mappingLookup(), indexSettings);
        assertNotNull(resolution);
        assertThat(resolution.columnMappers()[schema.findLeaf("loc", 0)], instanceOf(GeoPointFieldMapper.class));
        assertEquals(1, resolution.columnGroups().length);
        assertThat(resolution.columnGroups()[0].mapper().fullPath(), equalTo("loc"));
    }

    /** Two independently declared geo_point fields produce two separate groups. */
    public void testTwoGeoPointFieldsProduceTwoGroups() throws IOException {
        MapperService ms = columnarMapperService(mapping(b -> {
            b.startObject("src").field("type", "geo_point").endObject();
            b.startObject("dst").field("type", "geo_point").endObject();
        }));
        SourceSchema schema = schemaOfJson("{\"src\":{\"lat\":51.5,\"lon\":-0.1},\"dst\":{\"lat\":48.9,\"lon\":2.3}}");
        BatchMapperResolution resolution = ShardBatchMapper.resolveMappers(schema, ms.mappingLookup(), indexSettings);
        assertNotNull(resolution);
        assertEquals(2, resolution.columnGroups().length);
        assertEquals("src", resolution.columnGroups()[0].mapper().fullPath());
        assertEquals("dst", resolution.columnGroups()[1].mapper().fullPath());
    }

    /**
     * When a shard has not yet received its first mapping update the {@link MapperService} returns
     * {@link MappingLookup#EMPTY}, whose {@code getSortedMetadataMappers()} is an empty array.
     * Before the fix, the per-metadata-mapper loop was vacuously true, letting an empty {@code {}}
     * document slip through to the batch path.  The batch created a columnar segment (no {@code _id}
     * terms), and the next document going to the same shard via the sequential fallback threw
     * {@code IllegalArgumentException: reader does not have _uid terms but not a no-op segment}.
     */
    public void testEmptyMappingFallsBackToSequential() throws IOException {
        // MappingLookup.EMPTY has no metadata mappers — simulates a shard whose mapping has not
        // been established yet (MapperService.mapper == null).
        SourceSchema emptyDocSchema = schemaOfJson("{}");
        assertNull(
            "batch path must not run when mapping has not been established",
            ShardBatchMapper.resolveMappers(emptyDocSchema, MappingLookup.EMPTY, indexSettings)
        );
    }

    /**
     * Aliasing ({@code {"loc":{"lat":1,"lon":2},"loc.lat":3}}) would produce a duplicate {@code lat} relative key in the
     * group. The dotted {@code loc.lat} is not in an object at {@code loc}, so resolution already refuses the batch.
     */
    public void testGeoPointAliasedKeysFallBack() throws IOException {
        MapperService ms = columnarMapperService(mapping(b -> b.startObject("loc").field("type", "geo_point").endObject()));
        SourceSchema schema = schemaOfJson("{\"loc\":{\"lat\":51.5,\"lon\":-0.1},\"loc.lat\":52.0}");
        assertNull(ShardBatchMapper.resolveMappers(schema, ms.mappingLookup(), indexSettings));
    }

    /**
     * The row path rejects a key other than those of a geo_point form as malformed. Refusing it at resolution keeps the batch from
     * failing only once a chunk is mapped, even when just one document in the batch carries it.
     */
    public void testGeoPointUnknownKeyFallsBack() throws IOException {
        MapperService ms = columnarMapperService(mapping(b -> b.startObject("loc").field("type", "geo_point").endObject()));
        SourceSchema schema = schemaOfJson("{\"loc\":{\"lat\":51.5,\"lon\":-0.1}}", "{\"loc\":{\"lat\":51.5,\"lon\":-0.1,\"alt\":3}}");
        assertNull(ShardBatchMapper.resolveMappers(schema, ms.mappingLookup(), indexSettings));
    }

    /** The GeoJSON object form is valid on the row path, but the batch path only maps {@code lat} and {@code lon}. */
    public void testGeoPointGeoJsonFormFallsBack() throws IOException {
        MapperService ms = columnarMapperService(mapping(b -> b.startObject("loc").field("type", "geo_point").endObject()));
        SourceSchema schema = schemaOfJson("{\"loc\":{\"type\":\"Point\",\"coordinates\":[-0.1,51.5]}}");
        assertNull(ShardBatchMapper.resolveMappers(schema, ms.mappingLookup(), indexSettings));
    }

    /** With no {@code lon} anywhere in the batch, every point is malformed on the row path, so the batch falls back. */
    public void testGeoPointMissingKeyFallsBack() throws IOException {
        MapperService ms = columnarMapperService(mapping(b -> b.startObject("loc").field("type", "geo_point").endObject()));
        SourceSchema schema = schemaOfJson("{\"loc\":{\"lat\":51.5}}");
        assertNull(ShardBatchMapper.resolveMappers(schema, ms.mappingLookup(), indexSettings));
    }

    /** Each group mapper gets only its own keys: a valid geo_point next to one with an unknown key still falls back. */
    public void testGeoPointKeysCheckedPerField() throws IOException {
        MapperService ms = columnarMapperService(mapping(b -> {
            b.startObject("src").field("type", "geo_point").endObject();
            b.startObject("dst").field("type", "geo_point").endObject();
        }));
        IndexSettings settings = ms.getIndexSettings();
        var src = (GeoPointFieldMapper) ms.mappingLookup().getMapper("src");
        assertTrue(src.supportsColumnarParse(settings, Set.of(SubFieldPath.of("lat"), SubFieldPath.of("lon"))));
        assertFalse(src.supportsColumnarParse(settings, Set.of(SubFieldPath.of("lat"), SubFieldPath.of("lon"), SubFieldPath.of("z"))));
        SourceSchema schema = schemaOfJson("{\"src\":{\"lat\":51.5,\"lon\":-0.1},\"dst\":{\"lat\":48.9,\"lon\":2.3,\"z\":1}}");
        assertNull(ShardBatchMapper.resolveMappers(schema, ms.mappingLookup(), indexSettings));
    }
}

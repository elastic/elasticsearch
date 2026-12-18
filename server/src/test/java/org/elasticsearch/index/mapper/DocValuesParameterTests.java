/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.mapper;

import org.apache.lucene.analysis.standard.StandardAnalyzer;
<<<<<<< HEAD
import org.apache.lucene.document.SortedNumericDocValuesField;
=======
import org.apache.lucene.index.DocValuesType;
>>>>>>> 53847fa48b61 (Add updatable doc-values fields (#157749))
import org.apache.lucene.index.IndexableField;
import org.apache.lucene.util.BytesRef;
import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.cluster.node.DiscoveryNode;
import org.elasticsearch.common.bytes.BytesArray;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.core.CheckedConsumer;
import org.elasticsearch.index.Index;
import org.elasticsearch.index.IndexMode;
import org.elasticsearch.index.IndexSettings;
import org.elasticsearch.index.IndexSortConfig;
import org.elasticsearch.index.IndexVersion;
import org.elasticsearch.index.IndexVersions;
import org.elasticsearch.index.analysis.AnalyzerScope;
import org.elasticsearch.index.analysis.IndexAnalyzers;
import org.elasticsearch.index.analysis.LowercaseNormalizer;
import org.elasticsearch.index.analysis.NamedAnalyzer;
import org.elasticsearch.script.Script;
import org.elasticsearch.script.ScriptContext;
import org.elasticsearch.script.StringFieldScript;
import org.elasticsearch.test.IndexSettingsModule;
import org.elasticsearch.test.index.IndexVersionUtils;
import org.elasticsearch.test.rest.ObjectPath;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.json.JsonXContent;

import java.io.IOException;
import java.util.List;
import java.util.Map;

import static org.hamcrest.Matchers.containsInAnyOrder;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasItem;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.notNullValue;

public class DocValuesParameterTests extends MapperServiceTestCase {

    @Override
    protected IndexAnalyzers createIndexAnalyzers(IndexSettings indexSettings) {
        return IndexAnalyzers.of(
            Map.of("default", new NamedAnalyzer("default", AnalyzerScope.INDEX, new StandardAnalyzer())),
            Map.of("lowercase", new NamedAnalyzer("lowercase", AnalyzerScope.INDEX, new LowercaseNormalizer())),
            Map.of()
        );
    }

    // -----------------------------------------------------------------------
    // Columnar invariant: every field's _source must be reconstructable from doc-value columns, since columnar rebuilds
    // _source purely from them and keeps no generic source fallback. A field whose synthetic source is FALLBACK (no doc
    // values, like doc_values:false, or a type whose doc-value encoding can't rebuild its own source) is rejected on a
    // root field; multi-fields (never in _source) are exempt.
    // -----------------------------------------------------------------------

    public void testColumnarEnabledFalseObjectIsForciblyPersisted() throws IOException {
        Settings settings = Settings.builder().put(IndexSettings.MODE.getKey(), IndexMode.COLUMNAR.getName()).build();
        DocumentMapper mapper = createMapperService(settings, mapping(b -> {
            b.startObject("meta");
            b.field("type", "object");
            b.field("enabled", false);
            b.endObject();
        })).documentMapper();
        ParsedDocument doc = mapper.parse(source(b -> {
            b.startObject("meta");
            b.field("a", "x");
            b.field("b", 1);
            b.endObject();
        }));
        // The disabled subtree is not dropped in columnar: it is given
        // doc values, so columnar never needs the generic source fallback for it.
        assertEquals(
            "disable is ignored, the [meta.a] field is stored in doc value",
            ColumnarBinaryDocValuesField.class,
            doc.rootDoc().getField("meta.a").getClass()
        );
        assertEquals(
            "disable is ignored, the [meta.b] field is stored in doc value",
            SortedNumericDocValuesField.class,
            doc.rootDoc().getField("meta.b").getClass()
        );
        assertWarnings(
            "[enabled: false] is not supported on object [meta] in [columnar] index mode and is ignored; the setting is removed"
                + " from the mapping"
        );
    }

    public void testColumnarRejectsDocValuesFalseOnRootFieldBeforeNoOpGate() {
        Settings settings = Settings.builder().put(IndexSettings.MODE.getKey(), IndexMode.COLUMNAR.getName()).build();
        IllegalArgumentException e = expectThrows(
            IllegalArgumentException.class,
            () -> createMapperService(
                randomVersionBeforeDocValuesNoOp(),
                settings,
                fieldMapping(b -> b.field("type", "keyword").field("doc_values", false))
            )
        );
        assertThat(
            e.getMessage(),
            containsString(
                "field [field] cannot reconstruct _source from doc values; "
                    + "every field must be reconstructable from doc values in index using [columnar]"
            )
        );
    }

    public void testColumnarAllowsDocValuesFalseOnMultiFieldBeforeNoOpGate() throws IOException {
        Settings settings = Settings.builder().put(IndexSettings.MODE.getKey(), IndexMode.COLUMNAR.getName()).build();
        // Before the no-op gate, a search-only multi-field could opt out of doc values: it never appears in _source, so it needs
        // no columnar representation.
        MapperService mapperService = createMapperService(randomVersionBeforeDocValuesNoOp(), settings, mapping(b -> {
            b.startObject("field");
            {
                b.field("type", "keyword");
                b.startObject("fields");
                b.startObject("raw").field("type", "keyword").field("doc_values", false).endObject();
                b.endObject();
            }
            b.endObject();
        }));
        assertTrue(mapperService.fieldType("field").hasDocValues());
        assertFalse(mapperService.fieldType("field.raw").hasDocValues());
    }

    public void testColumnarAllowsSparseVectorByDefault() throws IOException {
        Settings settings = Settings.builder().put(IndexSettings.MODE.getKey(), IndexMode.COLUMNAR.getName()).build();
        // sparse_vector reconstructs _source from a stored field; store defaults to true, so it is reconstructable and
        // allowed in columnar.
        MapperService mapperService = createMapperService(settings, fieldMapping(b -> b.field("type", "sparse_vector")));
        assertTrue("store should default to true for sparse_vector", mapperService.fieldType("field").isStored());
    }

    public void testColumnarRejectsSparseVectorWithoutStore() {
        Settings settings = Settings.builder().put(IndexSettings.MODE.getKey(), IndexMode.COLUMNAR.getName()).build();
        // With store:false sparse_vector has no native synthetic source, so its _source cannot be reconstructed and it
        // is rejected.
        IllegalArgumentException e = expectThrows(
            IllegalArgumentException.class,
            () -> createMapperService(settings, fieldMapping(b -> b.field("type", "sparse_vector").field("store", false)))
        );
        assertThat(e.getMessage(), containsString("field [field] cannot reconstruct _source from doc values"));
    }

    public void testColumnarAllowsDocValuesEmptyMap() throws IOException {
        Settings settings = Settings.builder().put(IndexSettings.MODE.getKey(), IndexMode.COLUMNAR.getName()).build();
        // The map form of doc_values (even empty) means "doc values enabled", so doc_values:{} resolves to enabled and
        // the field is accepted in columnar rather than treated as disabled.
        MapperService mapperService = createMapperService(settings, fieldMapping(b -> {
            b.field("type", "keyword");
            b.startObject("doc_values").endObject();
        }));
        assertTrue(mapperService.fieldType("field").hasDocValues());
    }

    // -----------------------------------------------------------------------
    // Null-fallback: omitting one sub-parameter falls back to the field-type default
    // -----------------------------------------------------------------------

    public void testMultiValueWithoutCardinalityUsesDefault() throws Exception {
        Settings settings = Settings.builder().put(IndexSettings.MODE.getKey(), IndexMode.COLUMNAR.getName()).build();
        MapperService mapperService = createMapperService(
            settings,
            fieldMapping(b -> b.field("type", "keyword").field("multi_value", false))
        );
        KeywordFieldMapper mapper = (KeywordFieldMapper) mapperService.documentMapper().mappers().getMapper("field");
        assertThat(
            mapper.docValuesParameters(),
            equalTo(
                new FieldMapper.DocValuesParameter.Values(
                    true,
                    FieldMapper.DocValuesParameter.Values.Cardinality.HIGH,
                    false,
                    true,
                    FieldMapper.DocValuesParameter.Values.OnFailure.FAIL
                )
            )
        );
    }

    // -----------------------------------------------------------------------
    // Boolean shorthand: doc_values: true / false still works alongside map form
    // -----------------------------------------------------------------------

    public void testDocValuesTrueShorthand() throws Exception {
        MapperService mapperService = createMapperService(fieldMapping(b -> b.field("type", "keyword").field("doc_values", true)));
        KeywordFieldMapper mapper = (KeywordFieldMapper) mapperService.documentMapper().mappers().getMapper("field");
        assertThat(mapper.docValuesParameters().enabled(), equalTo(true));
    }

    public void testDocValuesFalseShorthand() throws Exception {
        MapperService mapperService = createMapperService(fieldMapping(b -> b.field("type", "keyword").field("doc_values", false)));
        KeywordFieldMapper mapper = (KeywordFieldMapper) mapperService.documentMapper().mappers().getMapper("field");
        assertThat(mapper.docValuesParameters().enabled(), equalTo(false));
    }

    // -----------------------------------------------------------------------
    // Index-level setting: index.mapping.doc_values.multi_value
    // -----------------------------------------------------------------------

    /**
     * When the index setting is {@code false} and the field does not set its own {@code doc_values.multi_value}, the field resolves to
     * single-valued.
     */
    public void testIndexSettingFalseDefaultsKeywordToSingleValued() throws Exception {
        Settings settings = Settings.builder()
            .put(IndexSettings.MODE.getKey(), IndexMode.COLUMNAR.getName())
            .put(FieldMapper.DOC_VALUES_MULTI_VALUE_SETTING.getKey(), false)
            .build();
        MapperService mapperService = createMapperService(settings, fieldMapping(b -> b.field("type", "keyword")));
        KeywordFieldMapper mapper = (KeywordFieldMapper) mapperService.documentMapper().mappers().getMapper("field");
        assertThat(
            mapper.docValuesParameters(),
            equalTo(
                new FieldMapper.DocValuesParameter.Values(
                    true,
                    FieldMapper.DocValuesParameter.Values.Cardinality.HIGH,
                    false,
                    true,
                    FieldMapper.DocValuesParameter.Values.OnFailure.FAIL
                )
            )
        );
    }

    /**
     * 9_111_0_xx index versions were backported to 9.5 without the change that made all mappers honor the index-level
     * {@code doc_values} settings, so on stateful those indices keep ignoring them, while stateless honors them from the original gate.
     */
    public void testDocValuesDefaultsGateForBackportedVersionsDependsOnStateless() {
        Settings statelessNode = Settings.builder().put(DiscoveryNode.STATELESS_ENABLED_SETTING_NAME, true).build();
        Settings indexSettings = Settings.builder()
            .put(IndexSettings.MODE.getKey(), IndexMode.COLUMNAR.getName())
            .put(FieldMapper.DOC_VALUES_MULTI_VALUE_SETTING.getKey(), false)
            .build();
        for (IndexVersion backported : List.of(
            IndexVersions.UPGRADE_TO_LUCENE_10_5_1,
            IndexVersions.UPGRADE_TO_LUCENE_10_5_2_BACKPORT_9_5
        )) {
            assertThat(
                "stateful ignores the setting for " + backported,
                scaledFloatLikeDefaults(indexSettings, backported, Settings.EMPTY).multiValue(),
                equalTo(true)
            );
        }
        assertThat(
            "stateless honors the setting from the original gate",
            scaledFloatLikeDefaults(indexSettings, IndexVersions.DOC_VALUES_DEFAULTS_FOR_ALL_MAPPERS, statelessNode).multiValue(),
            equalTo(false)
        );
        assertThat(
            "stateless ignores the setting before the original gate",
            scaledFloatLikeDefaults(
                indexSettings,
                IndexVersionUtils.getPreviousVersion(IndexVersions.DOC_VALUES_DEFAULTS_FOR_ALL_MAPPERS),
                statelessNode
            ).multiValue(),
            equalTo(true)
        );
        assertThat(
            "stateful honors the setting from the first non-backported version",
            scaledFloatLikeDefaults(indexSettings, IndexVersions.COLUMNAR_DOC_VALUES_CODEC_FEATURE_FLAG, Settings.EMPTY).multiValue(),
            equalTo(false)
        );
    }

    private static FieldMapper.DocValuesParameter.Values scaledFloatLikeDefaults(
        Settings indexSettings,
        IndexVersion version,
        Settings nodeSettings
    ) {
        IndexSettings settings = IndexSettingsModule.newIndexSettings(
            new Index("index", IndexMetadata.INDEX_UUID_NA_VALUE),
            Settings.builder().put(IndexMetadata.SETTING_VERSION_CREATED, version).put(indexSettings).build(),
            nodeSettings
        );
        return FieldMapper.DocValuesParameter.defaultValues(
            settings,
            FieldMapper.DocValuesParameter.Values.ENABLED_LOW_CARDINALITY,
            FieldMapper.DocValuesParameter.Values.Cardinality.LOW,
            IndexVersions.DOC_VALUES_DEFAULTS_FOR_ALL_MAPPERS
        );
    }

    /**
     * The core mappers (keyword, number, date, boolean, ip, text) have always honored the index-level {@code doc_values} settings, so
     * the {@link IndexVersions#DOC_VALUES_DEFAULTS_FOR_ALL_MAPPERS} gate (which only applies to the mappers that historically ignored
     * them) must not affect them: an index created before that version still resolves the setting.
     */
    public void testCoreMapperHonorsIndexSettingForOlderCreatedVersions() throws Exception {
        Settings settings = Settings.builder()
            .put(IndexSettings.MODE.getKey(), IndexMode.COLUMNAR.getName())
            .put(FieldMapper.DOC_VALUES_MULTI_VALUE_SETTING.getKey(), false)
            .build();
        MapperService mapperService = createMapperService(
            IndexVersionUtils.getPreviousVersion(IndexVersions.DOC_VALUES_DEFAULTS_FOR_ALL_MAPPERS),
            settings,
            fieldMapping(b -> b.field("type", "keyword"))
        );
        KeywordFieldMapper mapper = (KeywordFieldMapper) mapperService.documentMapper().mappers().getMapper("field");
        assertThat(mapper.docValuesParameters().multiValue(), equalTo(false));
    }

    /**
     * When the index setting is {@code false} and the field does not set its own {@code doc_values.multi_value}, the field resolves to
     * single-valued.
     */
    public void testIndexSettingFalseDefaultsNumberToSingleValued() throws Exception {
        Settings settings = Settings.builder()
            .put(IndexSettings.MODE.getKey(), IndexMode.COLUMNAR.getName())
            .put(FieldMapper.DOC_VALUES_MULTI_VALUE_SETTING.getKey(), false)
            .build();
        MapperService mapperService = createMapperService(settings, fieldMapping(b -> b.field("type", "long")));
        NumberFieldMapper mapper = (NumberFieldMapper) mapperService.documentMapper().mappers().getMapper("field");
        assertThat(
            mapper.docValuesParameters(),
            equalTo(
                new FieldMapper.DocValuesParameter.Values(
                    true,
                    FieldMapper.DocValuesParameter.Values.Cardinality.LOW,
                    false,
                    true,
                    FieldMapper.DocValuesParameter.Values.OnFailure.FAIL
                )
            )
        );
    }

    /**
     * The {@code index.mapping.doc_values.multi_value} and {@code index.mapping.doc_values.nullability} index-level settings are
     * only honoured in strict-columnar index modes, just like the per-field {@code doc_values} object form. Outside strict-columnar
     * mode, fields default to multi-valued and nullable regardless of these settings.
     */
    public void testIndexSettingsIgnoredOutsideColumnarMode() throws Exception {
        Settings settings = Settings.builder()
            .put(FieldMapper.DOC_VALUES_MULTI_VALUE_SETTING.getKey(), false)
            .put(FieldMapper.DOC_VALUES_NULLABILITY_SETTING.getKey(), false)
            .build();
        MapperService mapperService = createMapperService(settings, fieldMapping(b -> b.field("type", "keyword")));
        KeywordFieldMapper mapper = (KeywordFieldMapper) mapperService.documentMapper().mappers().getMapper("field");
        assertThat(
            mapper.docValuesParameters(),
            equalTo(
                new FieldMapper.DocValuesParameter.Values(
                    true,
                    FieldMapper.DocValuesParameter.Values.Cardinality.LOW,
                    true,
                    true,
                    FieldMapper.DocValuesParameter.Values.OnFailure.FAIL
                )
            )
        );
        // a multi-valued document is accepted, and a missing/null value is accepted, despite both index settings being false
        mapperService.documentMapper().parse(source(b -> b.array("field", "a", "b")));
        mapperService.documentMapper().parse(source(b -> {}));
    }

    /**
     * A field-level {@code multi_value: true} overrides the index setting of {@code false}, keeping the field multi-valued.
     */
    public void testFieldLevelTrueOverridesIndexSettingFalse() throws Exception {
        Settings settings = Settings.builder()
            .put(IndexSettings.MODE.getKey(), IndexMode.COLUMNAR.getName())
            .put(FieldMapper.DOC_VALUES_MULTI_VALUE_SETTING.getKey(), false)
            .build();
        MapperService mapperService = createMapperService(
            settings,
            fieldMapping(b -> b.field("type", "keyword").field("multi_value", true))
        );
        KeywordFieldMapper mapper = (KeywordFieldMapper) mapperService.documentMapper().mappers().getMapper("field");
        assertThat(mapper.docValuesParameters().multiValue(), equalTo(true));
    }

    /**
     * A field-level {@code multi_value: false} overrides the index setting of {@code true} (the default), making the field
     * single-valued even though the index-wide default would allow multiple values.
     */
    public void testFieldLevelFalseOverridesIndexSettingTrue() throws Exception {
        Settings settings = Settings.builder()
            .put(IndexSettings.MODE.getKey(), IndexMode.COLUMNAR.getName())
            .put(FieldMapper.DOC_VALUES_MULTI_VALUE_SETTING.getKey(), true)
            .build();
        MapperService mapperService = createMapperService(
            settings,
            fieldMapping(b -> b.field("type", "keyword").field("multi_value", false))
        );
        KeywordFieldMapper mapper = (KeywordFieldMapper) mapperService.documentMapper().mappers().getMapper("field");
        assertThat(mapper.docValuesParameters().multiValue(), equalTo(false));
    }

    /**
     * Index setting {@code false} causes enforcement: a document carrying two values for a keyword field that did not override the setting
     * is rejected with an {@link IllegalArgumentException} wrapped in {@link DocumentParsingException}.
     */
    public void testIndexSettingFalseEnforcesRejectionOfMultipleValues() throws Exception {
        Settings settings = Settings.builder()
            .put(IndexSettings.MODE.getKey(), IndexMode.COLUMNAR.getName())
            .put(FieldMapper.DOC_VALUES_MULTI_VALUE_SETTING.getKey(), false)
            .build();
        DocumentMapper mapper = createMapperService(settings, fieldMapping(b -> b.field("type", "keyword"))).documentMapper();
        DocumentParsingException e = expectThrows(
            DocumentParsingException.class,
            () -> mapper.parse(source(b -> b.array("field", randomAlphanumericOfLength(4), randomAlphanumericOfLength(4))))
        );
        assertThat(
            e.getCause().getMessage(),
            containsString("configured with [multi_value=false] but encountered multiple values in the same document")
        );
    }

    /**
     * With index setting {@code false} but the field overriding with {@code multi_value: true}, a document with two values is
     * accepted normally.
     */
    public void testFieldOverrideAllowsMultipleValuesWhenIndexSettingIsFalse() throws Exception {
        Settings settings = Settings.builder()
            .put(IndexSettings.MODE.getKey(), IndexMode.COLUMNAR.getName())
            .put(FieldMapper.DOC_VALUES_MULTI_VALUE_SETTING.getKey(), false)
            .build();
        DocumentMapper mapper = createMapperService(settings, fieldMapping(b -> b.field("type", "keyword").field("multi_value", true)))
            .documentMapper();
        // must not throw
        mapper.parse(source(b -> b.array("field", randomAlphanumericOfLength(4), randomAlphanumericOfLength(4))));
    }

    public void testMultiValueRejectedInNonColumnarMode() throws Exception {
        for (boolean multiValue : new boolean[] { false, true }) {
            Exception e = expectThrows(
                MapperParsingException.class,
                () -> createDocumentMapper(fieldMapping(b -> b.field("type", "keyword").field("multi_value", multiValue)))
            );
            assertThat(e.getMessage(), containsString("can only be used in columnar index modes"));
        }
    }

    // -----------------------------------------------------------------------
    // nullability
    // -----------------------------------------------------------------------

    public void testNullabilityRejectedInNonColumnarMode() throws Exception {
        for (boolean nullability : new boolean[] { false, true }) {
            Exception e = expectThrows(
                MapperParsingException.class,
                () -> createDocumentMapper(fieldMapping(b -> b.field("type", "keyword").field("nullability", nullability)))
            );
            assertThat(e.getMessage(), containsString("can only be used in columnar index modes"));
        }
    }

    private static final String NESTED_ATTRIBUTES_DEPRECATION = "Specifying [multi_value], [nullability] or [on_failure] inside "
        + "[doc_values] for field [field] is deprecated, set them at the top level of the field mapping instead";

    public void testNestedAndTopLevelFormsCannotBeCombined() {
        Settings settings = Settings.builder().put(IndexSettings.MODE.getKey(), IndexMode.COLUMNAR.getName()).build();
        for (boolean nestedFirst : new boolean[] { true, false }) {
            Exception e = expectThrows(MapperParsingException.class, () -> createMapperService(settings, fieldMapping(b -> {
                b.field("type", "keyword");
                if (nestedFirst) {
                    b.startObject("doc_values").field("multi_value", false).endObject();
                    b.field("nullability", true);
                } else {
                    b.field("nullability", true);
                    b.startObject("doc_values").field("multi_value", false).endObject();
                }
            })));
            assertThat(e.getMessage(), containsString("top level"));
        }
        assertWarnings(NESTED_ATTRIBUTES_DEPRECATION);
    }

    public void testLegacyNullabilityFalseNestedFormStillParses() throws Exception {
        Settings settings = Settings.builder().put(IndexSettings.MODE.getKey(), IndexMode.COLUMNAR.getName()).build();
        MapperService mapperService = createMapperService(
            settings,
            fieldMapping(b -> b.field("type", "keyword").startObject("doc_values").field("nullability", false).endObject())
        );
        KeywordFieldMapper mapper = (KeywordFieldMapper) mapperService.documentMapper().mappers().getMapper("field");
        assertThat(mapper.docValuesParameters().nullability(), equalTo(false));
        assertThat(mapper.isNullable(), equalTo(false));
        assertWarnings(NESTED_ATTRIBUTES_DEPRECATION);
    }

    public void testIndexSettingNullabilityFalseRequiresValue() throws Exception {
        Settings settings = Settings.builder()
            .put(IndexSettings.MODE.getKey(), IndexMode.COLUMNAR.getName())
            .put(FieldMapper.DOC_VALUES_NULLABILITY_SETTING.getKey(), false)
            .build();
        DocumentMapper mapper = createMapperService(settings, fieldMapping(b -> b.field("type", "keyword"))).documentMapper();
        DocumentParsingException e = expectThrows(DocumentParsingException.class, () -> mapper.parse(source(b -> {})));
        assertThat(e.getMessage(), containsString("configured with [nullability=false] but no value was provided"));
    }

    public void testDynamicFieldDoesNotMaskMissingRequiredField() throws Exception {
        // With the index-level setting, a dynamically-mapped field inherits nullability=false and marks itself satisfied. It must not
        // count toward the statically-required "field": a document supplying only the dynamic field is still rejected for missing "field".
        Settings settings = Settings.builder()
            .put(IndexSettings.MODE.getKey(), IndexMode.COLUMNAR.getName())
            .put(FieldMapper.DOC_VALUES_NULLABILITY_SETTING.getKey(), false)
            .build();
        DocumentMapper mapper = createMapperService(settings, fieldMapping(b -> b.field("type", "keyword"))).documentMapper();
        DocumentParsingException e = expectThrows(
            DocumentParsingException.class,
            () -> mapper.parse(source(b -> b.field("other", randomAlphanumericOfLength(5))))
        );
        assertThat(e.getMessage(), containsString("[field]"));
        assertThat(e.getMessage(), containsString("nullability=false"));
    }

    public void testFastPathSizeCheckRejectsAndAcceptsWithoutDynamicMappers() throws Exception {
        Settings settings = Settings.builder().put(IndexSettings.MODE.getKey(), IndexMode.COLUMNAR.getName()).build();
        // No dynamic fields are created here, so enforcement takes the O(1) size-check fast path. Two static required fields.
        DocumentMapper mapper = createMapperService(settings, mapping(b -> {
            b.startObject("a").field("type", "keyword").field("nullability", false).endObject();
            b.startObject("b").field("type", "keyword").field("nullability", false).endObject();
        })).documentMapper();
        // both present => sizes match => accepted
        mapper.parse(source(b -> b.field("a", randomAlphanumericOfLength(5)).field("b", randomAlphanumericOfLength(5))));
        // one missing => size mismatch on the fast path => rejected, naming the missing field
        DocumentParsingException e = expectThrows(
            DocumentParsingException.class,
            () -> mapper.parse(source(b -> b.field("a", randomAlphanumericOfLength(5))))
        );
        assertThat(e.getMessage(), containsString("[b]"));
        assertThat(e.getMessage(), containsString("nullability=false"));
    }

    public void testDynamicIntroductionUsesContainmentThenFastPathOnLaterDocuments() throws Exception {
        Settings settings = Settings.builder()
            .put(IndexSettings.MODE.getKey(), IndexMode.COLUMNAR.getName())
            .put(FieldMapper.DOC_VALUES_NULLABILITY_SETTING.getKey(), false)
            .build();
        MapperService mapperService = createMapperService(settings, fieldMapping(b -> b.field("type", "keyword")));
        // doc1 introduces dynamic numeric "dyn": hasDynamicMappers() is true, so enforcement uses containment. "field" is present so the
        // doc
        // is accepted, and the stray dynamic "dyn" (absent from the pre-doc required set) does not trigger a false rejection on that path.
        int dynValue = randomInt();
        var doc1 = mapperService.documentMapper().parse(source(b -> b.field("field", "a").field("dyn", dynValue)));
        assertThat(doc1.dynamicMappingsUpdate(), notNullValue());
        mergeDynamicUpdate(mapperService, doc1.dynamicMappingsUpdate());
        // "dyn" is now a static required field. A later doc that omits it creates no dynamic mapper, so the size-check fast path runs and,
        // because "dyn" is now in the required set, correctly rejects the document.
        DocumentParsingException e = expectThrows(
            DocumentParsingException.class,
            () -> mapperService.documentMapper().parse(source(b -> b.field("field", "b")))
        );
        assertThat(e.getMessage(), containsString("[dyn]"));
        // a later doc carrying both required fields is accepted on the fast path
        mapperService.documentMapper().parse(source(b -> b.field("field", "c").field("dyn", randomInt())));
    }

    public void testFieldLevelNullabilityTrueOverridesIndexSettingFalse() throws Exception {
        Settings settings = Settings.builder()
            .put(IndexSettings.MODE.getKey(), IndexMode.COLUMNAR.getName())
            .put(FieldMapper.DOC_VALUES_NULLABILITY_SETTING.getKey(), false)
            .build();
        DocumentMapper mapper = createMapperService(settings, fieldMapping(b -> b.field("type", "keyword").field("nullability", true)))
            .documentMapper();
        // must not throw: the field opts back into accepting missing values
        mapper.parse(source(b -> {}));
    }

    public void testNullabilityIsSealedAgainstUpdate() throws Exception {
        Settings settings = Settings.builder().put(IndexSettings.MODE.getKey(), IndexMode.COLUMNAR.getName()).build();
        // false -> true is rejected
        MapperService sealedFalse = createMapperService(
            settings,
            fieldMapping(b -> b.field("type", "keyword").field("nullability", false))
        );
        IllegalArgumentException e1 = expectThrows(
            IllegalArgumentException.class,
            () -> merge(sealedFalse, fieldMapping(b -> b.field("type", "keyword").field("nullability", true)))
        );
        assertThat(e1.getMessage(), containsString("Cannot update parameter [nullability]"));
        // true -> false is also rejected
        MapperService startTrue = createMapperService(settings, fieldMapping(b -> b.field("type", "keyword").field("nullability", true)));
        IllegalArgumentException e2 = expectThrows(
            IllegalArgumentException.class,
            () -> merge(startTrue, fieldMapping(b -> b.field("type", "keyword").field("nullability", false)))
        );
        assertThat(e2.getMessage(), containsString("Cannot update parameter [nullability]"));
    }

    /**
     * The per-mapper test harness ignores the columnar sub-parameters (they need a columnar index), so exercise sealing,
     * no-op merges and serialization of the top-level form here for every mapper that registers them.
     */
    public void testTopLevelSubParametersMergeAndSerializeForEveryMapper() throws Exception {
        Settings settings = Settings.builder().put(IndexSettings.MODE.getKey(), IndexMode.COLUMNAR.getName()).build();
        for (String type : List.of("keyword", "long", "date", "boolean", "ip")) {
            for (Map.Entry<String, Object[]> param : Map.of(
                "multi_value",
                new Object[] { false, true },
                "nullability",
                new Object[] { false, true },
                "on_failure",
                new Object[] { "ignore", "fail" }
            ).entrySet()) {
                String name = param.getKey();
                Object original = param.getValue()[0];
                Object changed = param.getValue()[1];
                MapperService mapperService = createMapperService(settings, fieldMapping(b -> b.field("type", type).field(name, original)));
                // serialized at top level, not nested in doc_values
                String quote = original instanceof String ? "\"" : "";
                assertThat(
                    mapperService.documentMapper().mappingSource().string(),
                    containsString("\"" + name + "\":" + quote + original + quote)
                );
                // re-sending the same value is a no-op
                merge(mapperService, fieldMapping(b -> b.field("type", type).field(name, original)));
                // changing it is a conflict reported under the sub-parameter's own name
                IllegalArgumentException e = expectThrows(
                    IllegalArgumentException.class,
                    () -> merge(mapperService, fieldMapping(b -> b.field("type", type).field(name, changed)))
                );
                assertThat(type + "/" + name, e.getMessage(), containsString("Cannot update parameter [" + name + "]"));
            }
        }
    }

    public void testNullabilityFalseExemptedByNullValue() throws Exception {
        Settings settings = Settings.builder().put(IndexSettings.MODE.getKey(), IndexMode.COLUMNAR.getName()).build();
        DocumentMapper mapper = createMapperService(
            settings,
            fieldMapping(b -> b.field("type", "keyword").field("null_value", "NA").field("nullability", false))
        ).documentMapper();
        // null_value defined => field is never required: both missing and explicit null are accepted.
        mapper.parse(source(b -> {}));
        mapper.parse(source(b -> b.nullField("field")));
    }

    public void testNullabilityFalseNestedEnforcedPerInstance() throws Exception {
        Settings settings = Settings.builder().put(IndexSettings.MODE.getKey(), IndexMode.COLUMNAR.getName()).build();
        DocumentMapper mapper = createMapperService(settings, mapping(b -> {
            b.startObject("a");
            b.field("type", "nested");
            b.startObject("properties");
            b.startObject("b").field("type", "integer").field("nullability", false).endObject();
            b.endObject();
            b.endObject();
        })).documentMapper();

        // every instance carries b => accepted
        mapper.parse(
            source(b -> b.startArray("a").startObject().field("b", 1).endObject().startObject().field("b", 2).endObject().endArray())
        );
        // one instance missing b => rejected (per-instance, not satisfied by the sibling)
        DocumentParsingException e = expectThrows(
            DocumentParsingException.class,
            () -> mapper.parse(source(b -> b.startArray("a").startObject().field("b", 1).endObject().startObject().endObject().endArray()))
        );
        assertThat(e.getMessage(), containsString("[a.b]"));
        assertThat(e.getMessage(), containsString("nullability=false"));
        // absent nested array => zero Lucene docs => vacuously satisfied
        mapper.parse(source(b -> {}));
        // empty nested array => zero instances => accepted
        mapper.parse(source(b -> b.startArray("a").endArray()));
        // a single empty nested object => one instance with no b => rejected
        expectThrows(DocumentParsingException.class, () -> mapper.parse(source(b -> b.startObject("a").endObject())));
    }

    /**
     * A scalar {@code [nullability=false]} field gets checked on the single root Lucene doc, so arrays that yield no value are rejected: an
     * empty array and an all-null array both mark nothing, while any array carrying at least one non-null value satisfies that requirement.
     */
    public void testNullabilityFalseRejectsEmptyAndAllNullArraysButAcceptsValueArray() throws Exception {
        Settings settings = Settings.builder().put(IndexSettings.MODE.getKey(), IndexMode.COLUMNAR.getName()).build();
        DocumentMapper mapper = createMapperService(settings, fieldMapping(b -> b.field("type", "keyword").field("nullability", false)))
            .documentMapper();
        // empty array => loop body never runs => nothing marked => rejected, same as a missing field
        DocumentParsingException empty = expectThrows(
            DocumentParsingException.class,
            () -> mapper.parse(source(b -> b.startArray("field").endArray()))
        );
        assertThat(empty.getMessage(), containsString("[field]"));
        assertThat(empty.getMessage(), containsString("nullability=false"));
        // array of only nulls => each null routes past the value mark => still rejected
        DocumentParsingException nulls = expectThrows(
            DocumentParsingException.class,
            () -> mapper.parse(source(b -> b.array("field", new Object[] { null, null })))
        );
        assertThat(nulls.getMessage(), containsString("[field]"));
        // at least one non-null value marks the field satisfied => accepted
        mapper.parse(source(b -> b.array("field", new Object[] { null, randomAlphanumericOfLength(5) })));
    }

    // -----------------------------------------------------------------------
    // on_failure
    // -----------------------------------------------------------------------

    public void testOnFailureRejectedInNonColumnarMode() throws Exception {
        for (String onFailure : new String[] { "fail", "ignore" }) {
            Exception e = expectThrows(
                MapperParsingException.class,
                () -> createDocumentMapper(fieldMapping(b -> b.field("type", "keyword").field("on_failure", onFailure)))
            );
            assertThat(e.getMessage(), containsString("can only be used in columnar index modes"));
        }
    }

    public void testOnFailureRejectsUnknownValue() throws Exception {
        Settings settings = Settings.builder().put(IndexSettings.MODE.getKey(), IndexMode.COLUMNAR.getName()).build();
        MapperParsingException e = expectThrows(
            MapperParsingException.class,
            () -> createMapperService(settings, fieldMapping(b -> b.field("type", "keyword").field("on_failure", "foo")))
        );
        assertThat(e.getMessage(), containsString("on_failure"));
        assertThat(e.getMessage(), containsString("accepted values"));
    }

    public void testOnFailureDefaultsToFail() throws Exception {
        Settings settings = Settings.builder().put(IndexSettings.MODE.getKey(), IndexMode.COLUMNAR.getName()).build();
        MapperService mapperService = createMapperService(settings, fieldMapping(b -> b.field("type", "keyword")));
        KeywordFieldMapper mapper = (KeywordFieldMapper) mapperService.documentMapper().mappers().getMapper("field");
        assertThat(mapper.docValuesParameters().onFailure(), equalTo(FieldMapper.DocValuesParameter.Values.OnFailure.FAIL));
    }

    public void testLegacyOnFailureIgnoreNestedFormStillParses() throws Exception {
        Settings settings = Settings.builder().put(IndexSettings.MODE.getKey(), IndexMode.COLUMNAR.getName()).build();
        MapperService mapperService = createMapperService(
            settings,
            fieldMapping(b -> b.field("type", "keyword").startObject("doc_values").field("on_failure", "ignore").endObject())
        );
        KeywordFieldMapper mapper = (KeywordFieldMapper) mapperService.documentMapper().mappers().getMapper("field");
        assertThat(mapper.docValuesParameters().onFailure(), equalTo(FieldMapper.DocValuesParameter.Values.OnFailure.IGNORE));
        assertWarnings(NESTED_ATTRIBUTES_DEPRECATION);
    }

    /**
     * {@code doc_values.on_failure=ignore} is deliberately not gated on an index version, so an index created before the parameter
     * existed still parses it. The lower bound is {@link IndexVersions#USE_SYNTHETIC_SOURCE_FOR_RECOVERY_BY_DEFAULT} because a
     * columnar index cannot exist before it: {@code index.recovery.use_synthetic_source} defaults to false for older created
     * versions, which {@link IndexSettings#RECOVERY_USE_SYNTHETIC_SOURCE_SETTING} rejects for strictly columnar index modes.
     */
    public void testOnFailureIgnoreParsesSuccessfullyForOlderCreatedVersions() throws Exception {
        IndexVersion oldVersion = IndexVersionUtils.randomVersionBetween(
            IndexVersions.USE_SYNTHETIC_SOURCE_FOR_RECOVERY_BY_DEFAULT,
            IndexVersionUtils.getPreviousVersion(IndexVersions.DOC_VALUES_TOP_LEVEL_ATTRIBUTES)
        );
        Settings settings = Settings.builder().put(IndexSettings.MODE.getKey(), IndexMode.COLUMNAR.getName()).build();
        MapperService mapperService = createMapperService(
            oldVersion,
            settings,
            fieldMapping(b -> b.field("type", "keyword").startObject("doc_values").field("on_failure", "ignore").endObject())
        );
        KeywordFieldMapper mapper = (KeywordFieldMapper) mapperService.documentMapper().mappers().getMapper("field");
        assertThat(mapper.docValuesParameters().onFailure(), equalTo(FieldMapper.DocValuesParameter.Values.OnFailure.IGNORE));
    }

    /**
     * When the index setting is {@code ignore} and the field does not set its own {@code doc_values.on_failure}, the field resolves to
     * {@code ignore}.
     */
    public void testIndexSettingIgnoreDefaultsFieldToIgnore() throws Exception {
        Settings settings = Settings.builder()
            .put(IndexSettings.MODE.getKey(), IndexMode.COLUMNAR.getName())
            .put(FieldMapper.DOC_VALUES_ON_FAILURE_SETTING.getKey(), "ignore")
            .build();
        MapperService mapperService = createMapperService(settings, fieldMapping(b -> b.field("type", "keyword")));
        KeywordFieldMapper mapper = (KeywordFieldMapper) mapperService.documentMapper().mappers().getMapper("field");
        assertThat(mapper.docValuesParameters().onFailure(), equalTo(FieldMapper.DocValuesParameter.Values.OnFailure.IGNORE));
    }

    /**
     * A field-level {@code on_failure: fail} overrides the index setting of {@code ignore}, resolving to {@code fail}.
     */
    public void testFieldLevelOnFailureOverridesIndexSettingIgnore() throws Exception {
        Settings settings = Settings.builder()
            .put(IndexSettings.MODE.getKey(), IndexMode.COLUMNAR.getName())
            .put(FieldMapper.DOC_VALUES_ON_FAILURE_SETTING.getKey(), "ignore")
            .build();
        MapperService mapperService = createMapperService(
            settings,
            fieldMapping(b -> b.field("type", "keyword").field("on_failure", "fail"))
        );
        KeywordFieldMapper mapper = (KeywordFieldMapper) mapperService.documentMapper().mappers().getMapper("field");
        assertThat(mapper.docValuesParameters().onFailure(), equalTo(FieldMapper.DocValuesParameter.Values.OnFailure.FAIL));
    }

    /**
     * The index-level {@code on_failure=ignore} combined with index-level {@code nullability=false} accepts a document that omits the
     * field, marking it ignored, for fields that do not configure {@code doc_values} themselves. Guards against the index-level setting
     * being resolved differently from an equivalent field-level configuration (#157829).
     */
    public void testIndexSettingIgnoreAppliesToNullabilityViolation() throws Exception {
        Settings settings = Settings.builder()
            .put(IndexSettings.MODE.getKey(), IndexMode.COLUMNAR.getName())
            .put(FieldMapper.DOC_VALUES_NULLABILITY_SETTING.getKey(), false)
            .put(FieldMapper.DOC_VALUES_ON_FAILURE_SETTING.getKey(), "ignore")
            .build();
        DocumentMapper mapper = createMapperService(settings, fieldMapping(b -> b.field("type", "keyword"))).documentMapper();

        ParsedDocument doc = mapper.parse(source(b -> {}));
        assertTrue(doc.rootDoc().getFields("_ignored").stream().anyMatch(f -> "field".equals(f.stringValue())));
    }

    /**
     * Setting {@code on_failure} alone (without {@code multi_value} or {@code nullability}) is emitted at top level rather than nested
     * in a {@code doc_values} object, and the value survives a serialize/re-parse round trip.
     */
    public void testOnFailureRoundTripsThroughToXContent() throws Exception {
        Settings settings = Settings.builder().put(IndexSettings.MODE.getKey(), IndexMode.COLUMNAR.getName()).build();
        MapperService mapperService = createMapperService(
            settings,
            fieldMapping(b -> b.field("type", "keyword").field("on_failure", "ignore"))
        );
        String mapping = mapperService.documentMapper().mappingSource().toString();
        // New indices emit on_failure at top level, not nested inside doc_values:{...}
        assertThat(mapping, not(containsString("\"doc_values\":{")));
        assertThat(mapping, containsString("\"on_failure\":\"ignore\""));

        MapperService roundTripped = createMapperService(settings, mapping);
        KeywordFieldMapper mapper = (KeywordFieldMapper) roundTripped.documentMapper().mappers().getMapper("field");
        assertThat(mapper.docValuesParameters().onFailure(), equalTo(FieldMapper.DocValuesParameter.Values.OnFailure.IGNORE));
    }

    /**
     * With {@code on_failure: ignore}, a document that violates {@code multi_value=false} is accepted instead of rejected: the second
     * value is redirected to the field's failure column and the field is recorded in {@code _ignored}, rather than the whole document
     * being thrown out.
     */
    public void testOnFailureIgnoreAcceptsDocumentInsteadOfThrowing() throws Exception {
        Settings settings = Settings.builder().put(IndexSettings.MODE.getKey(), IndexMode.COLUMNAR.getName()).build();
        // Created before the ColumNAR codec, so the field writes its doc values without the codec's payload framing.
        DocumentMapper mapper = createMapperService(
            IndexVersionUtils.getPreviousVersion(IndexVersions.COLUMNAR_CODEC_NO_FEATURE_FLAG),
            settings,
            fieldMapping(b -> b.field("type", "keyword").field("multi_value", false).field("on_failure", "ignore"))
        ).documentMapper();

        // must not throw, unlike the on_failure=fail (default) case covered by testIndexSettingFalseEnforcesRejectionOfMultipleValues
        ParsedDocument doc = mapper.parse(source(b -> b.array("field", "a", "b")));

        // the first value ("a") is indexed normally; the second ("b") must not also land in the main field
        List<IndexableField> mainField = doc.rootDoc().getFields("field");
        assertThat(mainField, hasSize(1));
        assertThat(mainField.get(0).binaryValue().utf8ToString(), equalTo("a"));

        // the second (offending) value is redirected to the failure column instead
        List<IndexableField> failureColumn = doc.rootDoc().getFields("field" + OnFailureStoredValues.ON_FAILURE_FIELD_NAME_SUFFIX);
        assertThat(failureColumn.isEmpty(), equalTo(false));

        // the field is recorded as ignored on this document
        assertTrue(doc.rootDoc().getFields("_ignored").stream().anyMatch(f -> "field".equals(f.stringValue())));
    }

    /**
     * <p>NOTE: the test uses {@code keyword} as a representative field type. The storage-routing logic under test lives in
     * {@link FieldMapper#parse} and {@code DocumentParserContext.enforceSingleValue}, not in {@link KeywordFieldMapper}. Any other
     * {@code FieldMapper} subclass would exercise the same code path.
     */
    public void testOnFailureIgnoreViolatedValueStoredOnlyInFailureColumn() throws Exception {
        Settings settings = Settings.builder().put(IndexSettings.MODE.getKey(), IndexMode.COLUMNAR.getName()).build();
        DocumentMapper mapper = createMapperService(
            settings,
            fieldMapping(b -> b.field("type", "keyword").field("multi_value", false).field("on_failure", "ignore"))
        ).documentMapper();

        ParsedDocument doc = mapper.parse(source(b -> b.array("field", "a", "b")));

        // "a" is indexed normally (doc values); "b" is redirected to ._on_failure — nowhere else
        FieldStorageVerifier.forField("field", doc.rootDoc()).expectDocValues().expectOnFailure().verify();
        assertThat(
            "field must be marked ignored",
            doc.rootDoc().getFields("_ignored").stream().anyMatch(f -> "field".equals(f.stringValue())),
            equalTo(true)
        );
    }

    public void testFallbackMultiValueViolationDoesNotWriteIgnoredSourceInColumnarMode() throws Exception {
        Settings settings = Settings.builder().put(IndexSettings.MODE.getKey(), IndexMode.COLUMNAR.getName()).build();
        DocumentMapper mapper = createMapperService(
            settings,
            fieldMapping(
                b -> b.field("type", "keyword").field("normalizer", "lowercase").field("multi_value", false).field("on_failure", "ignore")
            )
        ).documentMapper();

        // "HELLO" is the valid value (normalised to "hello" in doc values); "WORLD" violates multi_value=false.
        // In columnar non-synthetic mode the whole-document blob handles source reconstruction, so FALLBACK
        // pre-capture to _ignored_source is skipped. "WORLD" lands exclusively in ._on_failure.
        ParsedDocument doc = mapper.parse(source(b -> b.array("field", "HELLO", "WORLD")));

        FieldStorageVerifier.forField("field", doc.rootDoc()).expectDocValues().expectOnFailure().verify();
        assertThat(
            "field must be marked ignored",
            doc.rootDoc().getFields("_ignored").stream().anyMatch(f -> "field".equals(f.stringValue())),
            equalTo(true)
        );
    }

    public void testFallbackFieldIndexedNormallyCommitsPrecaptureToIgnoredSource() throws Exception {
        DocumentMapper mapper = createSytheticSourceMapperService(
            fieldMapping(
                b -> b.field("type", "keyword").field("normalizer", "lowercase").field("normalizer_skip_store_original_value", false)
            )
        ).documentMapper();

        ParsedDocument doc = mapper.parse(source(b -> b.field("field", "Hello")));

        FieldStorageVerifier.forField("field", doc.rootDoc()).expectDocValues().expectIgnoredSource().verify();
    }

    /**
     * A {@code source_keep: all} field with {@code ignore_malformed: true} that receives a malformed
     * value must commit the pre-capture to {@code _ignored_source} (so the all-or-nothing invariant
     * is satisfied across a document's values) and also write to {@code ._ignore_malformed}.
     * The synthetic source must reconstruct the original malformed value via {@code _ignored_source}.
     */
    public void testSourceKeepAllMalformedValueCommittedToIgnoredSource() throws Exception {
        DocumentMapper mapper = createSytheticSourceMapperService(
            fieldMapping(b -> b.field("type", "integer").field("synthetic_source_keep", "all").field("ignore_malformed", true))
        ).documentMapper();

        ParsedDocument doc = mapper.parse(source(b -> b.field("field", "not-a-number")));

        FieldStorageVerifier.forField("field", doc.rootDoc()).expectIgnoredSource().expectIgnoreMalformed().verify();
        assertEquals("{\"field\":\"not-a-number\"}", syntheticSource(mapper, b -> b.field("field", "not-a-number")));
    }

    /**
     * With {@code ignore_malformed=true}, a malformed integer value must land in {@code ._ignore_malformed} and not in
     * {@code _ignored_source}. Exercises the parser-position write variant used by {@link NumberFieldMapper},
     * {@link BooleanFieldMapper}, {@link DateFieldMapper}, and {@link IpFieldMapper}.
     */
    public void testIgnoreMalformedWritesToIgnoreMalformedColumn() throws Exception {
        DocumentMapper mapper = createSytheticSourceMapperService(
            fieldMapping(b -> b.field("type", "integer").field("ignore_malformed", true))
        ).documentMapper();

        ParsedDocument doc = mapper.parse(source(b -> b.field("field", "not-a-number")));

        FieldStorageVerifier.forField("field", doc.rootDoc()).expectIgnoreMalformed().verify();
    }

    /**
     * {@link GeoPointFieldMapper} uses a pre-built {@code XContentBuilder} when writing malformed values, exercising the
     * builder-argument overload of {@link FallbackPostMapper#capture}. Verify malformed geo values also land in
     * {@code ._ignore_malformed}, not {@code _ignored_source}.
     */
    public void testIgnoreMalformedGeoPointWritesToIgnoreMalformedColumn() throws Exception {
        DocumentMapper mapper = createSytheticSourceMapperService(
            fieldMapping(b -> b.field("type", "geo_point").field("ignore_malformed", true))
        ).documentMapper();

        ParsedDocument doc = mapper.parse(source(b -> b.field("field", "not-a-geopoint")));

        FieldStorageVerifier.forField("field", doc.rootDoc()).expectIgnoreMalformed().verify();
    }

    /**
     * A strict-columnar index whose {@code created-version} predates {@link IndexVersions#MALFORMED_VALUES_IN_ON_FAILURE_COLUMN}
     * must still write malformed values to the {@code ._ignore_malformed} column on the write path — the same column the old read
     * path expects. This is the write-path BWC counterpart to
     * {@code CompositeSyntheticFieldLoaderTests#testAddFallbackLayersUsesIgnoreMalformedColumnForPreMergeStrictColumnarIndex}.
     */
    public void testIgnoreMalformedInPreMergeColumnarIndexWritesToIgnoreMalformedColumn() throws Exception {
        IndexVersion preMerge = IndexVersions.COLUMNAR_DOC_VALUES_CODEC_FEATURE_FLAG;
        Settings settings = Settings.builder().put(IndexSettings.MODE.getKey(), IndexMode.COLUMNAR.getName()).build();
        DocumentMapper mapper = createMapperService(
            preMerge,
            settings,
            () -> true,
            fieldMapping(b -> b.field("type", "integer").field("ignore_malformed", true))
        ).documentMapper();

        ParsedDocument doc = mapper.parse(source(b -> b.field("field", "not-a-number")));

        FieldStorageVerifier.forField("field", doc.rootDoc()).expectIgnoreMalformed().verify();
    }

    public void testOnFailureIgnoreNullabilityViolationStorageUniqueness() throws Exception {
        Settings settings = Settings.builder().put(IndexSettings.MODE.getKey(), IndexMode.COLUMNAR.getName()).build();
        DocumentMapper mapper = createMapperService(
            settings,
            fieldMapping(b -> b.field("type", "keyword").field("nullability", false).field("on_failure", "ignore"))
        ).documentMapper();

        ParsedDocument doc = mapper.parse(source(b -> {}));

        assertThat(
            "field must be marked ignored",
            doc.rootDoc().getFields("_ignored").stream().anyMatch(f -> "field".equals(f.stringValue())),
            equalTo(true)
        );
        assertThat(
            "failure column must be empty: nullability violation has no value to redirect",
            doc.rootDoc().getFields("field" + OnFailureStoredValues.ON_FAILURE_FIELD_NAME_SUFFIX).isEmpty(),
            equalTo(true)
        );
        assertThat(
            "violated field must not be pre-captured in _ignored_source",
            doc.rootDoc().getFields(IgnoredSourceFieldMapper.NAME).isEmpty(),
            equalTo(true)
        );
    }

    /**
     * A document with only a single value never trips the constraint, so nothing is written to the failure column and the field is not
     * marked ignored, regardless of {@code on_failure}.
     */
    public void testOnFailureIgnoreDoesNotAffectSingleValuedDocuments() throws Exception {
        Settings settings = Settings.builder().put(IndexSettings.MODE.getKey(), IndexMode.COLUMNAR.getName()).build();
        DocumentMapper mapper = createMapperService(
            settings,
            fieldMapping(b -> b.field("type", "keyword").field("multi_value", false).field("on_failure", "ignore"))
        ).documentMapper();

        ParsedDocument doc = mapper.parse(source(b -> b.field("field", "a")));
        assertThat(doc.rootDoc().getFields("field" + OnFailureStoredValues.ON_FAILURE_FIELD_NAME_SUFFIX).isEmpty(), equalTo(true));
        assertThat(doc.rootDoc().getFields("_ignored").stream().anyMatch(f -> "field".equals(f.stringValue())), equalTo(false));
    }

    /**
     * {@code on_failure} only kicks in once {@code multi_value=false} is actually violated; with the default {@code multi_value=true} a
     * multi-valued document is accepted normally and nothing is redirected, regardless of {@code on_failure}.
     */
    public void testOnFailureIgnoreIsNoOpWhenMultiValueIsAllowed() throws Exception {
        Settings settings = Settings.builder().put(IndexSettings.MODE.getKey(), IndexMode.COLUMNAR.getName()).build();
        DocumentMapper mapper = createMapperService(settings, fieldMapping(b -> b.field("type", "keyword").field("on_failure", "ignore")))
            .documentMapper();

        ParsedDocument doc = mapper.parse(source(b -> b.array("field", "a", "b")));
        assertThat(doc.rootDoc().getFields("field" + OnFailureStoredValues.ON_FAILURE_FIELD_NAME_SUFFIX).isEmpty(), equalTo(true));
        assertThat(doc.rootDoc().getFields("_ignored").stream().anyMatch(f -> "field".equals(f.stringValue())), equalTo(false));
    }

    /**
     * With {@code on_failure: ignore}, a document missing a {@code nullability=false} field is accepted instead of rejected: the field is
     * just marked ignored.
     */
    public void testOnFailureIgnoreAcceptsMissingRequiredFieldInsteadOfThrowing() throws Exception {
        Settings settings = Settings.builder().put(IndexSettings.MODE.getKey(), IndexMode.COLUMNAR.getName()).build();
        DocumentMapper mapper = createMapperService(
            settings,
            fieldMapping(b -> b.field("type", "keyword").field("nullability", false).field("on_failure", "ignore"))
        ).documentMapper();

        ParsedDocument doc = mapper.parse(source(b -> {}));
        assertTrue(doc.rootDoc().getFields("_ignored").stream().anyMatch(f -> "field".equals(f.stringValue())));
    }

    /**
     * on_failure is resolved per required field: with two missing {@code nullability=false} fields, only the one configured with
     * {@code fail} aborts the document; the other, configured with {@code ignore}, is merely marked ignored.
     */
    public void testOnFailureMixedPerFieldOnlyFailsForFailField() throws Exception {
        Settings settings = Settings.builder().put(IndexSettings.MODE.getKey(), IndexMode.COLUMNAR.getName()).build();
        DocumentMapper mapper = createMapperService(settings, mapping(b -> {
            b.startObject("ignored").field("type", "keyword").field("nullability", false).field("on_failure", "ignore").endObject();
            b.startObject("failed").field("type", "keyword").field("nullability", false).endObject();
        })).documentMapper();

        DocumentParsingException e = expectThrows(DocumentParsingException.class, () -> mapper.parse(source(b -> {})));
        assertThat(e.getCause().getMessage(), containsString("[failed]"));
        assertThat(e.getCause().getMessage(), not(containsString("[ignored]")));
    }

    /**
     * In {@code columnar_stored} mode the failure column only exists to let the whole-document source blob (materialized in
     * {@link SourceFieldMapper#postParse}) reconstruct the offending value; once that blob is written, the column itself is
     * redundant and must be pruned from the Lucene document, just like the other per-field synthetic-source-only sidecar fields.
     */
    public void testOnFailureIgnoreFailureColumnPrunedInColumnarStoredSource() throws Exception {
        Settings settings = Settings.builder()
            .put(IndexSettings.MODE.getKey(), IndexMode.COLUMNAR.getName())
            .put(IndexSettings.INDEX_MAPPER_SOURCE_MODE_SETTING.getKey(), SourceFieldMapper.Mode.COLUMNAR_STORED.toString())
            .put(IndexSettings.SEQ_NO_INDEX_OPTIONS_SETTING.getKey(), SeqNoFieldMapper.SeqNoIndexOptions.DOC_VALUES_ONLY)
            .build();
        DocumentMapper mapper = createMapperService(
            settings,
            fieldMapping(b -> b.field("type", "keyword").field("multi_value", false).field("on_failure", "ignore"))
        ).documentMapper();

        ParsedDocument doc = mapper.parse(source(b -> b.array("field", "a", "b")));
        assertThat(doc.rootDoc().getFields("field" + OnFailureStoredValues.ON_FAILURE_FIELD_NAME_SUFFIX).isEmpty(), equalTo(true));
    }

    public void testOnFailureIgnoreMultiFieldStillReceivesRejectedValue() throws Exception {
        Settings settings = Settings.builder().put(IndexSettings.MODE.getKey(), IndexMode.COLUMNAR.getName()).build();
        DocumentMapper mapper = createMapperService(settings, mapping(b -> {
            b.startObject("field");
            {
                b.field("type", "keyword");
                b.field("multi_value", false);
                b.field("on_failure", "ignore");
                b.startObject("fields");
                b.startObject("raw").field("type", "keyword").endObject();
                b.endObject();
            }
            b.endObject();
        })).documentMapper();

        ParsedDocument doc = mapper.parse(source(b -> b.array("field", "first", "second")));

        // Parent: first value in doc values, second redirected to the failure column.
        FieldStorageVerifier.forField("field", doc.rootDoc()).expectDocValues().expectOnFailure().verify();
        assertThat(
            "parent field must be recorded as ignored when a violation is redirected",
            doc.rootDoc().getFields("_ignored").stream().anyMatch(f -> "field".equals(f.stringValue())),
            equalTo(true)
        );

        // In columnar mode the keyword encoder packs multiple values into one binary doc-values field, so
        // getFields("field.raw").size() == 1 even for a two-element array — assert storage routing instead.
        FieldStorageVerifier.forField("field.raw", doc.rootDoc()).expectDocValues().verify();
        assertThat(
            "multi-field must not be recorded as ignored — it applied no constraint",
            doc.rootDoc().getFields("_ignored").stream().anyMatch(f -> "field.raw".equals(f.stringValue())),
            equalTo(false)
        );
    }

    /**
     * A sub-field explicitly configured with {@code multi_value: true} keeps that setting; the
     * parent's {@code multi_value: false} does not override it.
     */
    public void testOnFailureIgnoreMultiFieldWithExplicitMultiValueTrueKeepsBothValues() throws Exception {
        Settings settings = Settings.builder().put(IndexSettings.MODE.getKey(), IndexMode.COLUMNAR.getName()).build();
        DocumentMapper mapper = createMapperService(settings, mapping(b -> {
            b.startObject("field");
            {
                b.field("type", "keyword");
                b.field("multi_value", false);
                b.field("on_failure", "ignore");
                b.startObject("fields");
                {
                    b.startObject("txt");
                    {
                        b.field("type", "text");
                        b.field("multi_value", true);
                    }
                    b.endObject();
                }
                b.endObject();
            }
            b.endObject();
        })).documentMapper();

        ParsedDocument doc = mapper.parse(source(b -> b.array("field", "first", "second")));

        FieldStorageVerifier.forField("field", doc.rootDoc()).expectDocValues().expectOnFailure().verify();

        FieldStorageVerifier.forField("field.txt", doc.rootDoc()).expectDocValues().verify();
        assertThat(
            "explicitly multi_value:true sub-field must not produce a failure-column entry",
            doc.rootDoc().getFields("field.txt" + OnFailureStoredValues.ON_FAILURE_FIELD_NAME_SUFFIX).isEmpty(),
            equalTo(true)
        );
        assertThat(
            "explicitly multi_value:true sub-field must not be marked ignored",
            doc.rootDoc().getFields("_ignored").stream().anyMatch(f -> "field.txt".equals(f.stringValue())),
            equalTo(false)
        );
    }

    /**
     * When the sub-field also carries {@code multi_value: false, on_failure: ignore}, it enforces the constraint
     * independently, redirecting its own duplicate to its own {@code ._on_failure} column. Both the parent and
     * sub-field are recorded in {@code _ignored}.
     */
    public void testOnFailureIgnoreMultiFieldWithOwnConstraintRedirectsIndependently() throws Exception {
        Settings settings = Settings.builder().put(IndexSettings.MODE.getKey(), IndexMode.COLUMNAR.getName()).build();
        DocumentMapper mapper = createMapperService(settings, mapping(b -> {
            b.startObject("field");
            {
                b.field("type", "keyword");
                b.field("multi_value", false);
                b.field("on_failure", "ignore");
                b.startObject("fields");
                {
                    b.startObject("raw");
                    {
                        b.field("type", "keyword");
                        b.field("multi_value", false);
                        b.field("on_failure", "ignore");
                    }
                    b.endObject();
                }
                b.endObject();
            }
            b.endObject();
        })).documentMapper();

        ParsedDocument doc = mapper.parse(source(b -> b.array("field", "first", "second")));

        FieldStorageVerifier.forField("field", doc.rootDoc()).expectDocValues().expectOnFailure().verify();
        assertThat(
            "parent must be recorded as ignored",
            doc.rootDoc().getFields("_ignored").stream().anyMatch(f -> "field".equals(f.stringValue())),
            equalTo(true)
        );

        FieldStorageVerifier.forField("field.raw", doc.rootDoc()).expectDocValues().expectOnFailure().verify();
        assertThat(
            "sub-field with its own constraint must also be recorded as ignored",
            doc.rootDoc().getFields("_ignored").stream().anyMatch(f -> "field.raw".equals(f.stringValue())),
            equalTo(true)
        );
    }

    /**
     * A sub-field with {@code multi_value: false} at the default {@code on_failure: fail} rejects the whole
     * document even when the parent is configured to {@code ignore} the violation. Each field's {@code on_failure}
     * setting is evaluated independently.
     */
    public void testMultiFieldOnFailureFailRejectsDocumentEvenWhenParentIgnores() throws Exception {
        Settings settings = Settings.builder().put(IndexSettings.MODE.getKey(), IndexMode.COLUMNAR.getName()).build();
        DocumentMapper mapper = createMapperService(settings, mapping(b -> {
            b.startObject("field");
            {
                b.field("type", "keyword");
                b.field("multi_value", false);
                b.field("on_failure", "ignore");
                b.startObject("fields");
                {
                    b.startObject("raw");
                    {
                        b.field("type", "keyword");
                        b.field("multi_value", false);
                        // on_failure defaults to "fail"
                    }
                    b.endObject();
                }
                b.endObject();
            }
            b.endObject();
        })).documentMapper();

        DocumentParsingException e = expectThrows(
            DocumentParsingException.class,
            () -> mapper.parse(source(b -> b.array("field", "first", "second")))
        );
        assertThat(
            e.getCause().getMessage(),
            containsString("configured with [multi_value=false] but encountered multiple values in the same document")
        );
    }

    /**
     * The legacy {@code doc_values: { multi_value: false }} form is still accepted and resolves identically to the top-level form.
     * A new index (created at or after {@link IndexVersions#DOC_VALUES_TOP_LEVEL_ATTRIBUTES}) emits the top-level key on serialization.
     */
    public void testLegacyNestedFormEquivalentToTopLevelOnNewIndex() throws Exception {
        Settings settings = Settings.builder().put(IndexSettings.MODE.getKey(), IndexMode.COLUMNAR.getName()).build();
        // nested form
        MapperService nested = createMapperService(
            settings,
            fieldMapping(b -> b.field("type", "keyword").startObject("doc_values").field("multi_value", false).endObject())
        );
        // top-level form
        MapperService topLevel = createMapperService(settings, fieldMapping(b -> b.field("type", "keyword").field("multi_value", false)));
        KeywordFieldMapper nm = (KeywordFieldMapper) nested.documentMapper().mappers().getMapper("field");
        KeywordFieldMapper tm = (KeywordFieldMapper) topLevel.documentMapper().mappers().getMapper("field");
        assertThat(nm.docValuesParameters(), equalTo(tm.docValuesParameters()));
        // both serialize to top-level on a new index
        assertThat(nested.documentMapper().mappingSource().string(), containsString("\"multi_value\":false"));
        assertThat(nested.documentMapper().mappingSource().string(), not(containsString("\"doc_values\":{")));
        assertWarnings(NESTED_ATTRIBUTES_DEPRECATION);
    }

    /**
     * Parse → serialize → re-parse must be a fixed point: the serialized form must parse back to the same mapping.
     * This guards against cluster-state churn caused by a non-idempotent serialization.
     */
    public void testTopLevelFormIsFixedPointOnNewIndex() throws Exception {
        Settings settings = Settings.builder().put(IndexSettings.MODE.getKey(), IndexMode.COLUMNAR.getName()).build();
        MapperService first = createMapperService(
            settings,
            fieldMapping(
                b -> b.field("type", "keyword").field("multi_value", false).field("nullability", false).field("on_failure", "ignore")
            )
        );
        String serialized1 = first.documentMapper().mappingSource().toString();
        MapperService second = createMapperService(settings, serialized1);
        String serialized2 = second.documentMapper().mappingSource().toString();
        assertThat("serialize → re-parse must be a fixed point", serialized2, equalTo(serialized1));
    }

    /**
     * A columnar index created before {@link IndexVersions#DOC_VALUES_TOP_LEVEL_ATTRIBUTES} accepts the top-level form as input
     * but serializes it in the legacy nested {@code doc_values: {...}} form, and that serialization is a fixed point.
     */
    public void testTopLevelFormOnPreGateIndexSerializesNestedAndIsFixedPoint() throws Exception {
        IndexVersion preGate = IndexVersionUtils.randomVersionBetween(
            IndexVersions.USE_SYNTHETIC_SOURCE_FOR_RECOVERY_BY_DEFAULT,
            IndexVersionUtils.getPreviousVersion(IndexVersions.DOC_VALUES_TOP_LEVEL_ATTRIBUTES)
        );
        Settings settings = Settings.builder().put(IndexSettings.MODE.getKey(), IndexMode.COLUMNAR.getName()).build();
        MapperService topLevel = createMapperService(
            preGate,
            settings,
            fieldMapping(
                b -> b.field("type", "keyword").field("multi_value", false).field("nullability", false).field("on_failure", "ignore")
            )
        );
        MapperService nested = createMapperService(
            preGate,
            settings,
            fieldMapping(
                b -> b.field("type", "keyword")
                    .startObject("doc_values")
                    .field("multi_value", false)
                    .field("nullability", false)
                    .field("on_failure", "ignore")
                    .endObject()
            )
        );
        String serialized = topLevel.documentMapper().mappingSource().toString();
        assertThat(serialized, containsString("\"doc_values\":{"));
        assertThat(nested.documentMapper().mappingSource().toString(), equalTo(serialized));

        MapperService reparsed = createMapperService(preGate, settings, mapping(b -> {}));
        merge(reparsed, serialized);
        assertThat(reparsed.documentMapper().mappingSource().toString(), equalTo(serialized));

        KeywordFieldMapper mapper = (KeywordFieldMapper) topLevel.documentMapper().mappers().getMapper("field");
        assertThat(mapper.docValuesParameters().onFailure(), equalTo(FieldMapper.DocValuesParameter.Values.OnFailure.IGNORE));
        assertThat(
            ((KeywordFieldMapper) reparsed.documentMapper().mappers().getMapper("field")).docValuesParameters(),
            equalTo(mapper.docValuesParameters())
        );
    }

    /**
     * The index-level settings {@code index.mapping.doc_values.multi_value=false} and
     * {@code index.mapping.doc_values.on_failure=ignore} apply to every field in the index, multi-fields
     * included. This is the one path where a sub-field picks up the constraint without explicitly naming it.
     */
    public void testIndexLevelMultiValueAndOnFailureSettingsApplyToMultiFields() throws Exception {
        Settings settings = Settings.builder()
            .put(IndexSettings.MODE.getKey(), IndexMode.COLUMNAR.getName())
            .put(FieldMapper.DOC_VALUES_MULTI_VALUE_SETTING.getKey(), false)
            .put(FieldMapper.DOC_VALUES_ON_FAILURE_SETTING.getKey(), "ignore")
            .build();
        DocumentMapper mapper = createMapperService(settings, mapping(b -> {
            b.startObject("field");
            {
                b.field("type", "keyword");
                b.startObject("fields");
                b.startObject("raw").field("type", "keyword").endObject();
                b.endObject();
            }
            b.endObject();
        })).documentMapper();

        ParsedDocument doc = mapper.parse(source(b -> b.array("field", "first", "second")));

        FieldStorageVerifier.forField("field", doc.rootDoc()).expectDocValues().expectOnFailure().verify();
        assertThat(
            "parent must be recorded as ignored",
            doc.rootDoc().getFields("_ignored").stream().anyMatch(f -> "field".equals(f.stringValue())),
            equalTo(true)
        );

        FieldStorageVerifier.forField("field.raw", doc.rootDoc()).expectDocValues().expectOnFailure().verify();
        assertThat(
            "sub-field must also be recorded as ignored when it inherits the index-level constraint",
            doc.rootDoc().getFields("_ignored").stream().anyMatch(f -> "field.raw".equals(f.stringValue())),
            equalTo(true)
        );
    }

    // -----------------------------------------------------------------------
    // updatable
    // -----------------------------------------------------------------------

    private static Settings columnar() {
        // updatable fields require sequence numbers, which columnar disables by default
        return Settings.builder()
            .put(IndexSettings.MODE.getKey(), IndexMode.COLUMNAR.getName())
            .put("index.disable_sequence_numbers", false)
            .build();
    }

    private static void assumeUpdatableEnabled() {
        assumeTrue("doc_values updatable feature flag must be enabled", FieldMapper.DOC_VALUES_UPDATABLE_FEATURE_FLAG.isEnabled());
    }

    @Override
    @SuppressWarnings("unchecked")
    protected <T> T compileScript(Script script, ScriptContext<T> context) {
        // A trivial keyword script so that a field carrying one builds far enough for the updatable validation to run (and reject it).
        return (T) (StringFieldScript.Factory) (fieldName, params, searchLookup, onScriptError) -> ctx -> new StringFieldScript(
            fieldName,
            params,
            searchLookup,
            OnScriptError.FAIL,
            ctx
        ) {
            @Override
            public void execute() {}
        };
    }

    /**
     * With the feature flag off, {@code doc_values.updatable: true} must be rejected when the mapping is parsed. Snapshot builds enable the
     * flag, so this only runs with {@code -Dtests.jvm.argline="-Des.doc_values_updatable_feature_flag_enabled=false"}.
     */
    public void testUpdatableRejectedWhenFeatureFlagDisabled() {
        assumeFalse(
            "only meaningful when the doc_values updatable feature flag is disabled",
            FieldMapper.DOC_VALUES_UPDATABLE_FEATURE_FLAG.isEnabled()
        );
        MapperParsingException e = expectThrows(
            MapperParsingException.class,
            () -> createMapperService(
                columnar(),
                fieldMapping(
                    b -> b.field("type", "keyword").field("index", false).startObject("doc_values").field("updatable", true).endObject()
                )
            )
        );
        assertThat(e.getMessage(), containsString("[doc_values.updatable=true] is not yet supported"));
    }

    /**
     * A high-cardinality keyword marked updatable is written as a plain single-valued {@link DocValuesType#BINARY} column — the only
     * bytes doc-values type Lucene's {@code updateBinaryDocValue} accepts (it rejects SORTED_SET).
     */
    public void testUpdatableKeywordWritesPlainBinaryDocValues() throws Exception {
        assumeUpdatableEnabled();
        DocumentMapper mapper = createMapperService(
            columnar(),
            fieldMapping(
                b -> b.field("type", "keyword").field("index", false).startObject("doc_values").field("updatable", true).endObject()
            )
        ).documentMapper();
        assertThat(((KeywordFieldMapper) mapper.mappers().getMapper("field")).docValuesParameters().updatable(), equalTo(true));

        ParsedDocument doc = mapper.parse(source(b -> b.field("field", "a")));
        List<IndexableField> fields = doc.rootDoc().getFields("field");
        assertThat(fields, hasSize(1));
        assertThat(fields.get(0).fieldType().docValuesType(), equalTo(DocValuesType.BINARY));
    }

    /**
     * An updatable numeric is written as a single-valued {@link DocValuesType#SORTED_NUMERIC} column, the same type a non-updatable
     * numeric uses. Lucene updates the single value in place via {@code IndexWriter#updateDocValues}.
     */
    public void testUpdatableNumberWritesSortedNumericDocValues() throws Exception {
        assumeUpdatableEnabled();
        DocumentMapper mapper = createMapperService(
            columnar(),
            fieldMapping(b -> b.field("type", "long").field("index", false).startObject("doc_values").field("updatable", true).endObject())
        ).documentMapper();

        ParsedDocument doc = mapper.parse(source(b -> b.field("field", 9)));
        List<IndexableField> fields = doc.rootDoc().getFields("field");
        assertThat(fields, hasSize(1));
        assertThat(fields.get(0).fieldType().docValuesType(), equalTo(DocValuesType.SORTED_NUMERIC));
    }

    /**
     * An updatable date is written as a single-valued {@link DocValuesType#SORTED_NUMERIC} column, the same type a non-updatable date
     * uses. Lucene updates the single value in place via {@code IndexWriter#updateDocValues}.
     */
    public void testUpdatableDateWritesSortedNumericDocValues() throws Exception {
        assumeUpdatableEnabled();
        DocumentMapper mapper = createMapperService(
            columnar(),
            fieldMapping(b -> b.field("type", "date").field("index", false).startObject("doc_values").field("updatable", true).endObject())
        ).documentMapper();

        ParsedDocument doc = mapper.parse(source(b -> b.field("field", "2021-01-01T00:00:00Z")));
        List<IndexableField> fields = doc.rootDoc().getFields("field");
        assertThat(fields, hasSize(1));
        assertThat(fields.get(0).fieldType().docValuesType(), equalTo(DocValuesType.SORTED_NUMERIC));
    }

    /**
     * A single-valued updatable keyword still enforces single-valuedness: the enforcement machinery rejects a document carrying two
     * values just as it would for any {@code multi_value=false} field.
     */
    public void testUpdatableIsSingleValued() throws Exception {
        assumeUpdatableEnabled();
        DocumentMapper mapper = createMapperService(
            columnar(),
            fieldMapping(
                b -> b.field("type", "keyword").field("index", false).startObject("doc_values").field("updatable", true).endObject()
            )
        ).documentMapper();
        assertThat(((KeywordFieldMapper) mapper.mappers().getMapper("field")).docValuesParameters().multiValue(), equalTo(false));
        DocumentParsingException e = expectThrows(
            DocumentParsingException.class,
            () -> mapper.parse(source(b -> b.array("field", "a", "b")))
        );
        assertThat(e.getCause().getMessage(), containsString("multi_value=false"));
    }

    public void testUpdatableRoundTripsThroughToXContent() throws Exception {
        assumeUpdatableEnabled();
        MapperService mapperService = createMapperService(
            columnar(),
            fieldMapping(
                b -> b.field("type", "keyword").field("index", false).startObject("doc_values").field("updatable", true).endObject()
            )
        );
        String mapping = mapperService.documentMapper().mappingSource().toString();
        assertThat(mapping, containsString("\"updatable\":true"));

        MapperService roundTripped = createMapperService(columnar(), mapping);
        assertThat(
            ((KeywordFieldMapper) roundTripped.documentMapper().mappers().getMapper("field")).docValuesParameters().updatable(),
            equalTo(true)
        );
    }

    public void testUpdatableRejectedInNonColumnarMode() {
        assumeUpdatableEnabled();
        MapperParsingException e = expectThrows(
            MapperParsingException.class,
            () -> createMapperService(
                fieldMapping(
                    b -> b.field("type", "keyword").field("index", false).startObject("doc_values").field("updatable", true).endObject()
                )
            )
        );
        // the object form of doc_values is rejected wholesale outside columnar, before the updatable sub-parameter is even considered
        assertThat(e.getMessage(), containsString("unsupported doc_values configuration"));
    }

    public void testUpdatableRejectedForUnsupportedFieldType() {
        assumeUpdatableEnabled();
        MapperParsingException e = expectThrows(
            MapperParsingException.class,
            () -> createMapperService(
                columnar(),
                fieldMapping(
                    b -> b.field("type", "ip").field("index", false).startObject("doc_values").field("updatable", true).endObject()
                )
            )
        );
        assertThat(e.getMessage(), containsString("[doc_values.updatable] is not supported for field [field]"));
    }

    public void testUpdatableRejectedWhenIndexed() {
        assumeUpdatableEnabled();
        MapperParsingException e = expectThrows(
            MapperParsingException.class,
            () -> createMapperService(
                columnar(),
                fieldMapping(
                    b -> b.field("type", "keyword").field("index", true).startObject("doc_values").field("updatable", true).endObject()
                )
            )
        );
        assertThat(e.getMessage(), containsString("[doc_values.updatable] requires [index:false]"));
    }

    /**
     * A multi-valued keyword may be updatable: its binary column carries its slot count inline, so Lucene can replace the whole value
     * with several slots in one update. The field reports that it accepts a multi-valued update.
     */
    public void testUpdatableAllowedWhenMultiValueTrueForKeyword() throws Exception {
        assumeUpdatableEnabled();
        DocumentMapper mapper = createMapperService(
            columnar(),
            fieldMapping(
                b -> b.field("type", "keyword")
                    .field("index", false)
                    .startObject("doc_values")
                    .field("updatable", true)
                    .field("multi_value", true)
                    .endObject()
            )
        ).documentMapper();
        FieldMapper fieldMapper = (FieldMapper) mapper.mappers().getMapper("field");
        assertThat(fieldMapper.isDocValuesUpdatable(), equalTo(true));
        assertThat(fieldMapper.supportsMultiValueDocValuesUpdate(), equalTo(true));
    }

    /**
     * A numeric column updates a single value at a time, so a multi-valued numeric cannot be updatable and the conflict is rejected at
     * mapping time.
     */
    public void testUpdatableRejectedWhenMultiValueTrueForNumeric() {
        assumeUpdatableEnabled();
        MapperParsingException e = expectThrows(
            MapperParsingException.class,
            () -> createMapperService(
                columnar(),
                fieldMapping(
                    b -> b.field("type", "long")
                        .field("index", false)
                        .startObject("doc_values")
                        .field("updatable", true)
                        .field("multi_value", true)
                        .endObject()
                )
            )
        );
        assertThat(e.getMessage(), containsString("[doc_values.updatable] requires [doc_values.multi_value:false]"));
    }

    /**
     * An in-place update rewrites only the field's own doc-values column, so sub-fields would go stale; a field with multi-fields
     * cannot be updatable.
     */
    public void testUpdatableRejectedWithMultiFields() {
        assumeUpdatableEnabled();
        MapperParsingException e = expectThrows(
            MapperParsingException.class,
            () -> createMapperService(
                columnar(),
                fieldMapping(
                    b -> b.field("type", "keyword")
                        .field("index", false)
                        .startObject("doc_values")
                        .field("updatable", true)
                        .endObject()
                        .startObject("fields")
                        .startObject("raw")
                        .field("type", "keyword")
                        .endObject()
                        .endObject()
                )
            )
        );
        assertThat(e.getMessage(), containsString("because it has multi-fields"));
    }

    public void testUpdatableRejectedWithIgnoreMalformed() {
        assumeUpdatableEnabled();
        MapperParsingException e = expectThrows(
            MapperParsingException.class,
            () -> createMapperService(
                columnar(),
                fieldMapping(
                    b -> b.field("type", "long")
                        .field("index", false)
                        .field("ignore_malformed", true)
                        .startObject("doc_values")
                        .field("updatable", true)
                        .endObject()
                )
            )
        );
        assertThat(e.getMessage(), containsString("cannot be combined with [ignore_malformed]"));
    }

    public void testUpdatableRejectedWithOnFailureIgnore() {
        assumeUpdatableEnabled();
        MapperParsingException e = expectThrows(
            MapperParsingException.class,
            () -> createMapperService(
                columnar(),
                fieldMapping(
                    b -> b.field("type", "keyword")
                        .field("index", false)
                        .startObject("doc_values")
                        .field("updatable", true)
                        .field("multi_value", false)
                        .field("on_failure", "ignore")
                        .endObject()
                )
            )
        );
        assertThat(e.getMessage(), containsString("[doc_values.on_failure:ignore]"));
    }

    public void testUpdatableRejectedWithScript() {
        assumeUpdatableEnabled();
        MapperParsingException e = expectThrows(
            MapperParsingException.class,
            () -> createMapperService(
                columnar(),
                fieldMapping(
                    b -> b.field("type", "keyword")
                        .field("index", false)
                        .field("script", "dummy")
                        .startObject("doc_values")
                        .field("updatable", true)
                        .endObject()
                )
            )
        );
        assertThat(e.getMessage(), containsString("because it has a script"));
    }

    public void testUpdatableRejectedWithNestedFields() {
        assumeUpdatableEnabled();
        IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> createMapperService(columnar(), mapping(b -> {
            b.startObject("count")
                .field("type", "long")
                .field("index", false)
                .startObject("doc_values")
                .field("updatable", true)
                .endObject()
                .endObject();
            b.startObject("items")
                .field("type", "nested")
                .startObject("properties")
                .startObject("sku")
                .field("type", "keyword")
                .endObject()
                .endObject()
                .endObject();
        })));
        assertThat(e.getMessage(), containsString("cannot be used in a mapping with nested fields"));
    }

    public void testUpdatableRejectedWhenUsedInIndexSort() {
        assumeUpdatableEnabled();
        Settings settings = Settings.builder()
            .put(IndexSettings.MODE.getKey(), IndexMode.COLUMNAR.getName())
            .put(IndexSortConfig.INDEX_SORT_FIELD_SETTING.getKey(), "field")
            .build();
        MapperParsingException e = expectThrows(
            MapperParsingException.class,
            () -> createMapperService(
                settings,
                fieldMapping(
                    b -> b.field("type", "keyword").field("index", false).startObject("doc_values").field("updatable", true).endObject()
                )
            )
        );
        assertThat(e.getMessage(), containsString("because it is used in the index sort"));
    }

    /**
     * An updatable keyword with a {@code normalizer} that keeps the original value outside the field's column is rejected: the doc-values
     * column holds only the normalized value, so an in-place update that rewrites just that column would leave {@code _source} and GET
     * stale relative to search and aggregations.
     */
    public void testUpdatableRejectedWithNormalizerThatStoresOriginal() {
        assumeUpdatableEnabled();
        MapperParsingException e = expectThrows(
            MapperParsingException.class,
            () -> createMapperService(
                columnar(),
                fieldMapping(
                    b -> b.field("type", "keyword")
                        .field("index", false)
                        .field("normalizer", "lowercase")
                        .field("normalizer_skip_store_original_value", false)
                        .startObject("doc_values")
                        .field("updatable", true)
                        .endObject()
                )
            )
        );
        assertThat(e.getMessage(), containsString("is not supported for keyword field [field] with a [normalizer]"));
    }

    /**
     * The lowercase normalizer that skips storing the original value is exempt from the normalizer rejection: its {@code _source} is
     * rebuilt from the same column an in-place update rewrites, so they stay consistent.
     */
    public void testUpdatableAllowedWithLowercaseNormalizerSkippingOriginal() throws Exception {
        assumeUpdatableEnabled();
        // normalizer_skip_store_original_value defaults to true for the lowercase normalizer, so the original is never kept outside the
        // column and the field is accepted.
        MapperService mapperService = createMapperService(
            columnar(),
            fieldMapping(
                b -> b.field("type", "keyword")
                    .field("index", false)
                    .field("normalizer", "lowercase")
                    .startObject("doc_values")
                    .field("updatable", true)
                    .endObject()
            )
        );
        assertThat(mapperService.mappingLookup().updatableFields(), containsInAnyOrder("field"));
    }

    public void testUpdatableRejectedWhenSequenceNumbersDisabled() {
        assumeUpdatableEnabled();
        // The update path requires sequence numbers, so updatable must be rejected when they are disabled.
        Settings settings = Settings.builder()
            .put(IndexSettings.MODE.getKey(), IndexMode.COLUMNAR.getName())
            .put("index.disable_sequence_numbers", true)
            .build();
        MapperParsingException e = expectThrows(
            MapperParsingException.class,
            () -> createMapperService(
                settings,
                fieldMapping(
                    b -> b.field("type", "keyword").field("index", false).startObject("doc_values").field("updatable", true).endObject()
                )
            )
        );
        assertThat(e.getMessage(), containsString("requires sequence numbers"));
    }

    public void testUpdatableRejectedOnOldIndexVersion() {
        assumeUpdatableEnabled();
        Settings settings = Settings.builder().put(IndexSettings.MODE.getKey(), IndexMode.COLUMNAR.getName()).build();
        MapperParsingException e = expectThrows(
            MapperParsingException.class,
            () -> createMapperService(
                IndexVersions.UPGRADE_TO_LUCENE_10_5_1,
                settings,
                fieldMapping(
                    b -> b.field("type", "keyword").field("index", false).startObject("doc_values").field("updatable", true).endObject()
                )
            )
        );
        assertThat(e.getMessage(), containsString("indices created before"));
    }

    public void testUpdatableCannotBeToggledOnMappingMerge() throws IOException {
        assumeUpdatableEnabled();
        MapperService mapperService = createMapperService(
            columnar(),
            fieldMapping(
                b -> b.field("type", "keyword").field("index", false).startObject("doc_values").field("updatable", true).endObject()
            )
        );
        // Flipping updatable would change the field's on-disk doc-values type, so the mapping merge must reject it.
        IllegalArgumentException e = expectThrows(
            IllegalArgumentException.class,
            () -> merge(
                mapperService,
                fieldMapping(
                    b -> b.field("type", "keyword").field("index", false).startObject("doc_values").field("updatable", false).endObject()
                )
            )
        );
        assertThat(e.getMessage(), containsString("Cannot update parameter [doc_values]"));
    }

    public void testUpdatableAllowedWithColumnarStoredSource() throws IOException {
        assumeUpdatableEnabled();
        // columnar_stored source is a whole-document blob that an update does not rewrite, but the source loader overlays the updated
        // fields' current doc values on read, so the combination is allowed rather than rejected at mapping time.
        Settings settings = Settings.builder()
            .put(IndexSettings.MODE.getKey(), IndexMode.COLUMNAR.getName())
            .put("index.disable_sequence_numbers", false)
            .put(IndexSettings.INDEX_MAPPER_SOURCE_MODE_SETTING.getKey(), SourceFieldMapper.Mode.COLUMNAR_STORED.toString())
            .build();
        MapperService mapperService = createMapperService(
            settings,
            fieldMapping(
                b -> b.field("type", "keyword").field("index", false).startObject("doc_values").field("updatable", true).endObject()
            )
        );
        assertThat(mapperService.mappingLookup().updatableFields(), containsInAnyOrder("field"));
        assertTrue(mapperService.documentMapper().sourceMapper().isColumnarStored());
    }

    public void testUpdatableFieldsRegistry() throws IOException {
        assumeUpdatableEnabled();
        MapperService mapperService = createMapperService(columnar(), mapping(b -> {
            b.startObject("status");
            b.field("type", "keyword").field("index", false).startObject("doc_values").field("updatable", true).endObject();
            b.endObject();
            b.startObject("count");
            b.field("type", "long").field("index", false).startObject("doc_values").field("updatable", true).endObject();
            b.endObject();
            b.startObject("plain").field("type", "keyword").endObject();
        }));
        assertThat(mapperService.mappingLookup().updatableFields(), containsInAnyOrder("status", "count"));
    }

    /**
     * The encoder must produce exactly the doc-values value that indexing the same source value writes, otherwise an in-place update
     * would diverge from a reindex.
     */
    public void testEncodeDocValuesUpdateMatchesIndexingForKeyword() throws IOException {
        assumeUpdatableEnabled();
        DocumentMapper mapper = createMapperService(
            columnar(),
            fieldMapping(
                b -> b.field("type", "keyword").field("index", false).startObject("doc_values").field("updatable", true).endObject()
            )
        ).documentMapper();
        BytesRef indexed = mapper.parse(source(b -> b.field("field", "Active"))).rootDoc().getField("field").binaryValue();

        FieldMapper fieldMapper = (FieldMapper) mapper.mappers().getMapper("field");
        BytesRef[] captured = new BytesRef[1];
        fieldMapper.encodeDocValuesUpdate(List.of("Active"), new FieldMapper.DocValuesUpdateSink() {
            @Override
            public void numeric(String field, long value) {
                throw new AssertionError("keyword should encode to binary");
            }

            @Override
            public void binary(String field, BytesRef value) {
                assertThat(field, equalTo("field"));
                captured[0] = value;
            }
        });
        assertThat(captured[0], equalTo(indexed));
    }

    public void testEncodeDocValuesUpdateMatchesIndexingForLong() throws IOException {
        assumeUpdatableEnabled();
        DocumentMapper mapper = createMapperService(
            columnar(),
            fieldMapping(b -> b.field("type", "long").field("index", false).startObject("doc_values").field("updatable", true).endObject())
        ).documentMapper();
        long indexed = mapper.parse(source(b -> b.field("field", 42))).rootDoc().getField("field").numericValue().longValue();

        FieldMapper fieldMapper = (FieldMapper) mapper.mappers().getMapper("field");
        long[] captured = new long[1];
        fieldMapper.encodeDocValuesUpdate(List.of(42), new FieldMapper.DocValuesUpdateSink() {
            @Override
            public void numeric(String field, long value) {
                assertThat(field, equalTo("field"));
                captured[0] = value;
            }

            @Override
            public void binary(String field, BytesRef value) {
                throw new AssertionError("long should encode to numeric");
            }
        });
        assertThat(captured[0], equalTo(indexed));
    }

    /**
     * A date update must encode to the same millis-since-epoch that indexing the value writes, for both a formatted-string value and an
     * epoch-millis number, so an in-place update is indistinguishable from a reindex.
     */
    public void testEncodeDocValuesUpdateMatchesIndexingForDate() throws IOException {
        assumeUpdatableEnabled();
        DocumentMapper mapper = createMapperService(
            columnar(),
            fieldMapping(b -> b.field("type", "date").field("index", false).startObject("doc_values").field("updatable", true).endObject())
        ).documentMapper();
        FieldMapper fieldMapper = (FieldMapper) mapper.mappers().getMapper("field");

        for (Object value : List.of("2021-01-01T00:00:00.000Z", 1609459200000L)) {
            long indexed = mapper.parse(source(b -> b.field("field", value))).rootDoc().getField("field").numericValue().longValue();
            long[] captured = new long[1];
            fieldMapper.encodeDocValuesUpdate(List.of(value), new FieldMapper.DocValuesUpdateSink() {
                @Override
                public void numeric(String field, long v) {
                    assertThat(field, equalTo("field"));
                    captured[0] = v;
                }

                @Override
                public void binary(String field, BytesRef v) {
                    throw new AssertionError("date should encode to numeric");
                }
            });
            assertThat("value [" + value + "]", captured[0], equalTo(indexed));
        }
    }

    // -----------------------------------------------------------------------
    // doc_values attribute is a no-op in strict-columnar modes
    // -----------------------------------------------------------------------

    /**
     * An ECS-style {@code event.original}: a non-indexed keyword with {@code doc_values: false}. In strict-columnar modes the attribute
     * is ignored, so the field keeps its doc values and the attribute is not persisted.
     */
    private static String docValuesIgnoredWarning(String field) {
        return "The [doc_values] parameter of field ["
            + field
            + "] is ignored in columnar index modes, because doc values are always enabled. Remove the parameter.";
    }

    public void testColumnarIgnoresDocValuesFalse() throws Exception {
        for (IndexMode mode : List.of(IndexMode.COLUMNAR, IndexMode.LOGSDB_COLUMNAR)) {
            Settings settings = Settings.builder().put(IndexSettings.MODE.getKey(), mode.getName()).build();
            MapperService mapperService = createMapperService(settings, mapping(b -> {
                b.startObject("event.original");
                b.field("type", "keyword").field("index", false).field("doc_values", false).field("ignore_above", 1024);
                b.endObject();
                b.startObject("count").field("type", "long").field("doc_values", false).endObject();
            }));
            assertWarnings(docValuesIgnoredWarning("event.original"), docValuesIgnoredWarning("count"));
            assertTrue(mapperService.fieldType("event.original").hasDocValues());
            assertTrue(mapperService.fieldType("count").hasDocValues());
            assertThat(mapperService.documentMapper().mappingSource().string(), not(containsString("doc_values")));
        }
    }

    public void testColumnarIgnoresDocValuesTrue() throws Exception {
        Settings settings = Settings.builder().put(IndexSettings.MODE.getKey(), IndexMode.COLUMNAR.getName()).build();
        MapperService mapperService = createMapperService(
            settings,
            fieldMapping(b -> b.field("type", "keyword").field("doc_values", true))
        );
        // doc_values: true is accepted silently: only an explicit false is worth warning about.
        ensureNoWarnings();
        assertTrue(mapperService.fieldType("field").hasDocValues());
        assertThat(mapperService.documentMapper().mappingSource().string(), not(containsString("doc_values")));
    }

    public void testColumnarDocValuesFalseWithMultiValueFalse() throws Exception {
        Settings settings = Settings.builder().put(IndexSettings.MODE.getKey(), IndexMode.COLUMNAR.getName()).build();
        MapperService mapperService = createMapperService(
            settings,
            fieldMapping(b -> b.field("type", "keyword").field("doc_values", false).field("multi_value", false))
        );
        assertWarnings(docValuesIgnoredWarning("field"));
        KeywordFieldMapper mapper = (KeywordFieldMapper) mapperService.documentMapper().mappers().getMapper("field");
        assertThat(mapper.docValuesParameters().enabled(), equalTo(true));
        assertThat(mapper.docValuesParameters().multiValue(), equalTo(false));
        String serialized = mapperService.documentMapper().mappingSource().string();
        assertThat(serialized, containsString("\"multi_value\":false"));
        assertThat(serialized, not(containsString("\"doc_values\"")));
    }

    public void testColumnarDocValuesFalseMergesWithOmittedDocValues() throws Exception {
        Settings settings = Settings.builder().put(IndexSettings.MODE.getKey(), IndexMode.COLUMNAR.getName()).build();
        MapperService mapperService = createMapperService(settings, fieldMapping(b -> b.field("type", "keyword")));
        merge(mapperService, fieldMapping(b -> b.field("type", "keyword").field("doc_values", false)));
        assertWarnings(docValuesIgnoredWarning("field"));
        assertTrue(mapperService.fieldType("field").hasDocValues());
    }

    public void testColumnarDocValuesFalseInDynamicTemplate() throws Exception {
        Settings settings = Settings.builder().put(IndexSettings.MODE.getKey(), IndexMode.COLUMNAR.getName()).build();
        MapperService mapperService = createMapperService(settings, topMapping(b -> {
            b.startArray("dynamic_templates");
            b.startObject().startObject("no_dv");
            b.field("match", "tmpl_*");
            b.startObject("mapping").field("type", "keyword").field("index", false).field("doc_values", false).endObject();
            b.endObject().endObject();
            b.endArray();
        }));
        ParsedDocument doc = mapperService.documentMapper().parse(source(b -> b.field("tmpl_a", "value")));
        assertNotNull(doc.dynamicMappingsUpdate());
        mergeDynamicUpdate(mapperService, doc.dynamicMappingsUpdate());
        assertWarnings(docValuesIgnoredWarning("__dynamic__no_dv"), docValuesIgnoredWarning("tmpl_a"));
        assertTrue(mapperService.fieldType("tmpl_a").hasDocValues());
        // The field mapped from the template does not persist doc_values.
        // The dynamic template itself still carries doc_values, so inspect only the mapped field.
        ObjectPath mapping = ObjectPath.createFromXContent(
            JsonXContent.jsonXContent,
            new BytesArray(mapperService.documentMapper().mappingSource().string())
        );
        Map<String, Object> tmplA = mapping.evaluate("_doc.properties.tmpl_a");
        assertThat(tmplA.keySet(), not(hasItem("doc_values")));
    }

    public void testColumnarDocValuesNonBooleanStillRejected() {
        Settings settings = Settings.builder().put(IndexSettings.MODE.getKey(), IndexMode.COLUMNAR.getName()).build();
        MapperParsingException e = expectThrows(
            MapperParsingException.class,
            () -> createMapperService(settings, fieldMapping(b -> b.field("type", "keyword").field("doc_values", "not-a-boolean")))
        );
        assertThat(e.getMessage(), containsString("Could not convert [doc_values] to boolean"));
    }

    public void testNonColumnarDocValuesFalseStillHonoured() throws Exception {
        for (IndexMode mode : List.of(IndexMode.STANDARD, IndexMode.LOGSDB)) {
            Settings settings = Settings.builder().put(IndexSettings.MODE.getKey(), mode.getName()).build();
            MapperService mapperService = createMapperService(
                settings,
                fieldMapping(b -> b.field("type", "keyword").field("doc_values", false))
            );
            assertFalse(mapperService.fieldType("field").hasDocValues());
        }
    }

    /** Mappers in {@code server} that use the plain {@code Parameter.docValuesParam} rather than {@link FieldMapper.DocValuesParameter}. */
    private static final List<String> PLAIN_DOC_VALUES_TYPES = List.of(
        "geo_point",
        "flattened",
        "integer_range",
        "float_range",
        "long_range",
        "double_range",
        "date_range",
        "ip_range"
    );

    private static Settings columnarSettings(IndexMode mode) {
        return Settings.builder().put(IndexSettings.MODE.getKey(), mode.getName()).build();
    }

    public void testColumnarIgnoresDocValuesFalseOnPlainParamTypes() throws Exception {
        for (IndexMode mode : List.of(IndexMode.COLUMNAR, IndexMode.LOGSDB_COLUMNAR)) {
            for (String type : PLAIN_DOC_VALUES_TYPES) {
                MapperService mapperService = createMapperService(
                    columnarSettings(mode),
                    fieldMapping(b -> b.field("type", type).field("doc_values", false))
                );
                assertWarnings(docValuesIgnoredWarning("field"));
                assertTrue(type, mapperService.fieldType("field").hasDocValues());
                assertThat(type, mapperService.documentMapper().mappingSource().string(), not(containsString("doc_values")));
            }
        }
    }

    public void testColumnarIgnoresDocValuesTrueOnPlainParamTypes() throws Exception {
        for (String type : PLAIN_DOC_VALUES_TYPES) {
            MapperService mapperService = createMapperService(
                columnarSettings(IndexMode.COLUMNAR),
                fieldMapping(b -> b.field("type", type).field("doc_values", true))
            );
            ensureNoWarnings();
            assertTrue(type, mapperService.fieldType("field").hasDocValues());
            assertThat(type, mapperService.documentMapper().mappingSource().string(), not(containsString("doc_values")));
        }
    }

    public void testColumnarPlainParamDocValuesFalseMergesWithOmittedDocValues() throws Exception {
        for (String type : PLAIN_DOC_VALUES_TYPES) {
            MapperService mapperService = createMapperService(
                columnarSettings(IndexMode.COLUMNAR),
                fieldMapping(b -> b.field("type", type))
            );
            merge(mapperService, fieldMapping(b -> b.field("type", type).field("doc_values", false)));
            assertWarnings(docValuesIgnoredWarning("field"));
            assertTrue(type, mapperService.fieldType("field").hasDocValues());
        }
    }

    public void testColumnarPlainParamDocValuesNonBooleanStillRejected() {
        for (String type : PLAIN_DOC_VALUES_TYPES) {
            MapperParsingException e = expectThrows(
                MapperParsingException.class,
                () -> createMapperService(
                    columnarSettings(IndexMode.COLUMNAR),
                    fieldMapping(b -> b.field("type", type).field("doc_values", "not-a-boolean"))
                )
            );
            assertThat(e.getMessage(), containsString("Could not convert [doc_values] to boolean"));
        }
    }

    public void testColumnarBeforeAllMappersGateStillRejectsPlainParamDocValuesFalse() {
        IndexVersion version = IndexVersionUtils.randomVersionBetween(
            IndexVersions.DOC_VALUES_TOP_LEVEL_ATTRIBUTES,
            IndexVersionUtils.getPreviousVersion(IndexVersions.DOC_VALUES_NO_OP_IN_COLUMNAR_ALL_MAPPERS)
        );
        for (String type : PLAIN_DOC_VALUES_TYPES) {
            // Older columnar indices keep their original behavior: doc_values: false is honored, which columnar mapping validation rejects.
            IllegalArgumentException e = expectThrows(
                IllegalArgumentException.class,
                () -> createMapperService(
                    version,
                    columnarSettings(IndexMode.COLUMNAR),
                    fieldMapping(b -> b.field("type", type).field("doc_values", false))
                )
            );
            assertThat(type, e.getMessage(), containsString("cannot reconstruct _source from doc values"));
        }
    }

    public void testColumnarPlainParamDocValuesFalseOnMultiFieldAcrossAllMappersGate() throws IOException {
        CheckedConsumer<XContentBuilder, IOException> fields = b -> {
            b.startObject("field");
            {
                b.field("type", "keyword");
                b.startObject("fields");
                b.startObject("point").field("type", "geo_point").field("doc_values", false).endObject();
                b.endObject();
            }
            b.endObject();
        };

        // Before the gate: multi-fields are exempt from the reconstructability check, so doc_values: false is applied.
        IndexVersion before = IndexVersionUtils.randomVersionBetween(
            IndexVersions.DOC_VALUES_TOP_LEVEL_ATTRIBUTES,
            IndexVersionUtils.getPreviousVersion(IndexVersions.DOC_VALUES_NO_OP_IN_COLUMNAR_ALL_MAPPERS)
        );
        MapperService old = createMapperService(before, columnarSettings(IndexMode.COLUMNAR), mapping(fields));
        assertFalse(old.fieldType("field.point").hasDocValues());

        // On or after the gate: the parameter is ignored and a warning is logged.
        MapperService current = createMapperService(columnarSettings(IndexMode.COLUMNAR), mapping(fields));
        assertWarnings(docValuesIgnoredWarning("point"));
        assertTrue(current.fieldType("field.point").hasDocValues());
        assertThat(current.documentMapper().mappingSource().string(), not(containsString("doc_values")));
    }

    public void testColumnarPlainParamDocValuesFalseInDynamicTemplate() throws Exception {
        // geo_point is used because it can be mapped from a scalar (string) value, which is what a name-only template matches.
        MapperService mapperService = createMapperService(columnarSettings(IndexMode.COLUMNAR), topMapping(b -> {
            b.startArray("dynamic_templates");
            b.startObject().startObject("no_dv");
            b.field("match", "tmpl_*");
            b.startObject("mapping").field("type", "geo_point").field("doc_values", false).endObject();
            b.endObject().endObject();
            b.endArray();
        }));
        ParsedDocument doc = mapperService.documentMapper().parse(source(b -> b.field("tmpl_a", "41.12,-71.34")));
        assertNotNull(doc.dynamicMappingsUpdate());
        mergeDynamicUpdate(mapperService, doc.dynamicMappingsUpdate());
        assertWarnings(docValuesIgnoredWarning("__dynamic__no_dv"), docValuesIgnoredWarning("tmpl_a"));
        assertTrue(mapperService.fieldType("tmpl_a").hasDocValues());
        ObjectPath mapping = ObjectPath.createFromXContent(
            JsonXContent.jsonXContent,
            new BytesArray(mapperService.documentMapper().mappingSource().string())
        );
        Map<String, Object> tmplA = mapping.evaluate("_doc.properties.tmpl_a");
        assertThat(tmplA.keySet(), not(hasItem("doc_values")));
    }

    public void testNonColumnarPlainParamDocValuesFalseStillHonoured() throws Exception {
        for (IndexMode mode : List.of(IndexMode.STANDARD, IndexMode.LOGSDB)) {
            for (String type : PLAIN_DOC_VALUES_TYPES) {
                MapperService mapperService = createMapperService(
                    columnarSettings(mode),
                    fieldMapping(b -> b.field("type", type).field("doc_values", false))
                );
                assertFalse(type, mapperService.fieldType("field").hasDocValues());
            }
        }
    }
}

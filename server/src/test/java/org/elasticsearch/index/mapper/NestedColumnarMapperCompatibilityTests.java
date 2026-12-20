/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.mapper;

import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.common.bytes.BytesArray;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.core.CheckedConsumer;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.index.IndexMode;
import org.elasticsearch.index.IndexSettings;
import org.elasticsearch.index.IndexVersion;
import org.elasticsearch.index.IndexVersions;
import org.elasticsearch.test.index.IndexVersionUtils;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.XContentType;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.function.Function;

import static org.hamcrest.Matchers.containsString;

/**
 * Tests for nested fields on the columnar batch path (Phase 0 of elastic/elasticsearch#167077).
 * <p>
 * The tests are in three groups:
 * <ul>
 *   <li>Parity scenarios: they check the child counts on the sequential path, and compare the blocks that the batch path maps, the
 *       children and then the root, with x-content (see {@link #assertNestedParity}).</li>
 *   <li>Fallback pins: shapes that the batch path must refuse. They must still pass when the refusal moves into the nested shredder.</li>
 *   <li>Row path probes: what the sequential path does with shapes that are not decided yet.</li>
 * </ul>
 * There is no fallback pin for runtime fields, because the strict columnar modes reject them at mapping time.
 */
public class NestedColumnarMapperCompatibilityTests extends AbstractColumnarMapperCompatibilityTestCase {

    private static final List<IndexMode> STRICT_COLUMNAR_MODES = List.of(
        IndexMode.COLUMNAR,
        IndexMode.LOGSDB_COLUMNAR,
        IndexMode.VECTORDB_COLUMNAR
    );

    private static final String DOTTED_KEY_ERROR = "it is mapped as part of a nested or flattened object";

    /** What the sequential path does with the sources of a fallback pin. */
    private enum RowPath {
        /** It indexes them, so the sources are valid. */
        ACCEPTS,
        /** It fails with a document error, which only the sequential path can report. */
        REJECTS
    }

    /** The number of children for each nested path. */
    private record ExpectedChildren(Map<String, Integer> countByPath) {}

    /** An input document and the children that the sequential path indexes for it. */
    private record NestedDoc(Doc doc, ExpectedChildren children) {}

    private record NestedScenario(String name, List<NestedDoc> docs) {

        Batch batch() {
            return new Batch(name, 1L, docs.stream().map(NestedDoc::doc).toList());
        }
    }

    /** A document without routing. {@code pathsAndCounts} alternates a nested path and its number of children, like {@code "n", 2}. */
    private static NestedDoc nd(String id, long seqNo, String source, Object... pathsAndCounts) {
        final Map<String, Integer> counts = new TreeMap<>();
        for (int i = 0; i < pathsAndCounts.length; i += 2) {
            counts.put((String) pathsAndCounts[i], (Integer) pathsAndCounts[i + 1]);
        }
        return new NestedDoc(doc(id, seqNo, source), new ExpectedChildren(counts));
    }

    private static NestedScenario scenario(String name, NestedDoc... docs) {
        return new NestedScenario(name, List.of(docs));
    }

    private static Settings settings(IndexMode mode) {
        return Settings.builder().put(IndexSettings.MODE.getKey(), mode.getName()).build();
    }

    private static boolean needsTimestamp(IndexMode mode) {
        return mode == IndexMode.LOGSDB_COLUMNAR;
    }

    /** A mapping of {@code fields}, plus {@code @timestamp} where the mode needs it. */
    private static XContentBuilder mappingFor(IndexMode mode, CheckedConsumer<XContentBuilder, IOException> fields) throws IOException {
        return mapping(b -> {
            if (needsTimestamp(mode)) {
                b.startObject("@timestamp").field("type", "date").endObject();
            }
            fields.accept(b);
        });
    }

    /** A JSON object of {@code members}, plus {@code @timestamp} where the mode needs it. */
    private static String src(IndexMode mode, String members) {
        final List<String> all = new ArrayList<>();
        if (needsTimestamp(mode)) {
            all.add("\"@timestamp\":\"2025-01-01T00:00:00Z\"");
        }
        if (members.isEmpty() == false) {
            all.add(members);
        }
        return "{" + String.join(",", all) + "}";
    }

    /** A root {@code host}, and a nested {@code n} with a keyword {@code k} and a long {@code v}. */
    private static CheckedConsumer<XContentBuilder, IOException> hostAndN() {
        return b -> {
            b.startObject("host").field("type", "keyword").endObject();
            b.startObject("n").field("type", "nested").startObject("properties");
            b.startObject("k").field("type", "keyword").endObject();
            b.startObject("v").field("type", "long").endObject();
            b.endObject().endObject();
        };
    }

    /**
     * Runs {@code scenarios} in every strict columnar mode, with {@code columnar_stored} source where the mode supports it. The
     * scenarios depend on the mode, because only some modes need {@code @timestamp}. It pins the number of children that the sequential
     * path indexes, and then compares the blocks of the batch path with those of x-content, for both encoders.
     */
    private void assertNestedParity(
        CheckedConsumer<XContentBuilder, IOException> fields,
        Map<String, String> extraSettings,
        Function<IndexMode, List<NestedScenario>> scenarios
    ) throws IOException {
        for (IndexMode mode : STRICT_COLUMNAR_MODES) {
            final Settings.Builder base = Settings.builder().put(settings(mode));
            extraSettings.forEach(base::put);
            final Settings settings = base.build();
            final MapperService mapperService = createMapperService(settings, mappingFor(mode, fields));
            final List<NestedScenario> modeScenarios = scenarios.apply(mode);
            for (NestedScenario scenario : modeScenarios) {
                for (NestedDoc nestedDoc : scenario.docs()) {
                    assertEquals(
                        "mode [" + mode + "] scenario [" + scenario.name() + "] doc [" + nestedDoc.doc().id() + "]: children per path",
                        nestedDoc.children().countByPath(),
                        childCounts(mapperService, nestedDoc.doc())
                    );
                }
            }
            final Batch[] batches = modeScenarios.stream().map(NestedScenario::batch).toArray(Batch[]::new);
            for (SourceEncoder encoder : SourceEncoder.available()) {
                assertColumnarMatchesXContent(mappingFor(mode, fields), settings, encoder, batches);
            }
        }
    }

    /** The number of children that the sequential path indexes for {@code doc}, by {@code _nested_path}. */
    private static Map<String, Integer> childCounts(MapperService mapperService, Doc doc) throws IOException {
        final ParsedDocument parsed = mapperService.documentMapper()
            .parse(
                new SourceToParse(doc.id(), new BytesArray(doc.source().getBytes(StandardCharsets.UTF_8)), XContentType.JSON, doc.routing())
            );
        final String nestedPathField = NestedPathFieldMapper.name(mapperService.getIndexSettings().getIndexVersionCreated());
        final Map<String, Integer> counts = new TreeMap<>();
        final List<LuceneDocument> documents = parsed.docs();
        for (LuceneDocument child : documents.subList(0, documents.size() - 1)) {
            counts.merge(child.getField(nestedPathField).stringValue(), 1, Integer::sum);
        }
        return counts;
    }

    // ---------------------------------------------------------------------------------------------------------------------------
    // Parity scenarios
    // ---------------------------------------------------------------------------------------------------------------------------

    /** The array spelling and the object spelling of one nested element, in separate batches and mixed in one batch. */
    public void testArrayAndObjectSpellings() throws IOException {
        assertNestedParity(
            hostAndN(),
            Map.of(),
            mode -> List.of(
                scenario(
                    "array spelling",
                    nd("a1", 1L, src(mode, "\"host\":\"h1\",\"n\":[{\"k\":\"x\",\"v\":1},{\"k\":\"y\",\"v\":2}]"), "n", 2),
                    nd("a2", 2L, src(mode, "\"host\":\"h2\",\"n\":[{\"k\":\"z\",\"v\":3}]"), "n", 1)
                ),
                scenario("object spelling", nd("o1", 1L, src(mode, "\"host\":\"h1\",\"n\":{\"k\":\"x\",\"v\":1}"), "n", 1)),
                scenario(
                    "both spellings in one batch",
                    nd("m1", 1L, src(mode, "\"host\":\"h1\",\"n\":[{\"k\":\"x\",\"v\":1},{\"k\":\"y\",\"v\":2}]"), "n", 2),
                    nd("m2", 2L, src(mode, "\"host\":\"h2\",\"n\":{\"k\":\"z\",\"v\":3}"), "n", 1),
                    nd("m3", 3L, src(mode, "\"host\":\"h3\"")),
                    nd("m4", 4L, src(mode, "\"host\":\"h4\",\"n\":[{\"k\":\"w\"},{\"v\":4}]"), "n", 2)
                )
            )
        );
    }

    /** Empty values of the nested field: {@code []}, {@code null}, {@code {}} and {@code [{}]}. */
    public void testEmptyValues() throws IOException {
        assertNestedParity(
            hostAndN(),
            Map.of(),
            mode -> List.of(
                scenario(
                    "empty values",
                    nd("e1", 1L, src(mode, "\"host\":\"h1\",\"n\":[]")),
                    nd("e2", 2L, src(mode, "\"host\":\"h2\",\"n\":null")),
                    nd("e3", 3L, src(mode, "\"host\":\"h3\",\"n\":{}"), "n", 1),
                    nd("e4", 4L, src(mode, "\"host\":\"h4\",\"n\":[{}]"), "n", 1),
                    nd("e5", 5L, src(mode, "\"host\":\"h5\",\"n\":[{},{\"k\":\"x\"}]"), "n", 2)
                )
            )
        );
    }

    /**
     * Scalar arrays inside the elements: a multi-valued keyword and a multi-valued long. A numeric field is only mapped when its column
     * is not a mix of arrays and scalars, see {@link #testMixedArrayAndScalarOnNumericChildFallsBack}.
     */
    public void testScalarArraysInElements() throws IOException {
        assertNestedParity(b -> {
            b.startObject("n").field("type", "nested").startObject("properties");
            b.startObject("tags").field("type", "keyword").endObject();
            b.startObject("nums").field("type", "long").endObject();
            b.endObject().endObject();
        },
            Map.of(),
            mode -> List.of(
                scenario(
                    "scalar arrays",
                    nd("s1", 1L, src(mode, "\"n\":[{\"tags\":[\"a\",\"b\"],\"nums\":[1,2,3]},{\"tags\":\"c\",\"nums\":[4]}]"), "n", 2),
                    nd("s2", 2L, src(mode, "\"n\":[{\"tags\":[],\"nums\":[]}]"), "n", 1),
                    nd("s3", 3L, src(mode, "\"n\":[{\"tags\":[\"d\"]},{\"nums\":[5]}]"), "n", 2)
                )
            )
        );
    }

    /**
     * Arrays of doubles inside the elements, with all, some and none of their numbers spelled otherwise than a double prints as. The
     * array is the value of a field in the element's row, so it makes a column of doubles there, as it does at the root.
     */
    public void testSpelledDoubleArraysInElements() throws IOException {
        assertNestedParity(b -> {
            b.startObject("n").field("type", "nested").startObject("properties");
            b.startObject("nums").field("type", "double").endObject();
            b.endObject().endObject();
        },
            Map.of(),
            mode -> List.of(
                scenario("some spelled", nd("m1", 1L, src(mode, "\"n\":[{\"nums\":[0.5,1.50]}]"), "n", 1)),
                scenario("all spelled", nd("a1", 1L, src(mode, "\"n\":[{\"nums\":[1.50,2.50]},{\"nums\":[3.0e0]}]"), "n", 2)),
                scenario("none spelled", nd("c1", 1L, src(mode, "\"n\":[{\"nums\":[0.5,1.5]}]"), "n", 1)),
                scenario(
                    "across elements",
                    nd("x1", 1L, src(mode, "\"n\":[{\"nums\":[0.5,1.50]},{\"nums\":[2.5]},{\"nums\":[1e1,7.25]}]"), "n", 3),
                    nd("x2", 2L, src(mode, "\"n\":[{\"nums\":[]},{\"nums\":[4.0,4.50]}]"), "n", 2)
                )
            )
        );
    }

    /**
     * A float child whose number is spelled with more digits than a double holds, and whose double is exactly halfway between two
     * floats: the float is the one that the text rounds to, as on the sequential path, as a value and as an element of an array.
     */
    public void testSpelledFloatMidpointsInElements() throws IOException {
        assertNestedParity(b -> {
            b.startObject("n").field("type", "nested").startObject("properties");
            b.startObject("f").field("type", "float").endObject();
            b.endObject().endObject();
        },
            Map.of(),
            mode -> List.of(
                scenario(
                    "values",
                    nd("v1", 1L, src(mode, "\"n\":[{\"f\":1.0000001788139343261718751},{\"f\":1.0000001788139343261718749}]"), "n", 2)
                ),
                scenario(
                    "elements",
                    nd("e1", 1L, src(mode, "\"n\":[{\"f\":[1.0000001788139343261718751,2.5]},{\"f\":[0.5,1.50]}]"), "n", 2)
                )
            )
        );
    }

    /** Child types: keyword, long, double, date, ip and a keyword with a multi-field. */
    public void testChildTypes() throws IOException {
        assertNestedParity(b -> {
            b.startObject("n").field("type", "nested").startObject("properties");
            b.startObject("kw").field("type", "keyword").endObject();
            b.startObject("lg").field("type", "long").endObject();
            b.startObject("db").field("type", "double").endObject();
            b.startObject("dt").field("type", "date").endObject();
            b.startObject("ip").field("type", "ip").endObject();
            b.startObject("mf").field("type", "keyword");
            b.startObject("fields").startObject("raw").field("type", "keyword").endObject().endObject();
            b.endObject();
            b.endObject().endObject();
        },
            Map.of(),
            mode -> List.of(
                scenario(
                    "child types",
                    nd(
                        "t1",
                        1L,
                        src(
                            mode,
                            "\"n\":[{\"kw\":\"a\",\"lg\":1,\"db\":1.5,\"dt\":\"2025-03-01T00:00:00Z\",\"ip\":\"10.0.0.1\",\"mf\":\"m\"},"
                                + "{\"kw\":\"b\",\"lg\":2,\"db\":2.5,\"dt\":\"2025-03-02T00:00:00Z\",\"ip\":\"::1\",\"mf\":\"n\"}]"
                        ),
                        "n",
                        2
                    ),
                    nd(
                        "t2",
                        2L,
                        src(
                            mode,
                            "\"n\":[{\"kw\":\"c\"},{\"lg\":3},{\"db\":4.5},{\"dt\":\"2025-04-01T00:00:00Z\"},{\"ip\":\"192.168.1.1\"}]"
                        ),
                        "n",
                        5
                    )
                )
            )
        );
    }

    /** Provided {@code _id}s on the children, with the columnar id mode on and off. */
    public void testChildIds() throws IOException {
        for (boolean columnarId : new boolean[] { true, false }) {
            assertNestedParity(
                hostAndN(),
                Map.of(IndexSettings.USE_COLUMNAR_ID_BY_DEFAULT.getKey(), Boolean.toString(columnarId)),
                mode -> List.of(
                    scenario(
                        "child ids, columnar id mode [" + columnarId + "]",
                        nd("id-1", 1L, src(mode, "\"host\":\"h1\",\"n\":[{\"k\":\"x\"},{\"k\":\"y\"}]"), "n", 2),
                        nd("id-2", 2L, src(mode, "\"host\":\"h2\",\"n\":[{\"k\":\"z\"}]"), "n", 1),
                        nd("id-3", 3L, src(mode, "\"host\":\"h3\""))
                    )
                )
            );
        }
    }

    /** A child value above {@code ignore_above} is recorded in {@code _ignored} of the root document. */
    public void testIgnoreAboveOnChild() throws IOException {
        assertNestedParity(b -> {
            b.startObject("n").field("type", "nested").startObject("properties");
            b.startObject("kw").field("type", "keyword").field("ignore_above", 3).endObject();
            b.endObject().endObject();
        },
            Map.of(),
            mode -> List.of(
                scenario(
                    "ignore_above",
                    nd("i1", 1L, src(mode, "\"n\":[{\"kw\":\"ok\"},{\"kw\":\"much too long\"}]"), "n", 2),
                    nd("i2", 2L, src(mode, "\"n\":[{\"kw\":\"also too long\"}]"), "n", 1)
                )
            )
        );
    }

    /** Several elements of one document that miss the same required field record it in {@code _ignored} of the root document once. */
    public void testRequiredChildFieldMissingIsIgnoredOnceForSeveralChildren() throws IOException {
        assertNestedParity(b -> {
            b.startObject("n").field("type", "nested").startObject("properties");
            b.startObject("flag").field("type", "boolean").field("nullability", false).endObject();
            b.startObject("v").field("type", "long").endObject();
            b.endObject().endObject();
        },
            Map.of(FieldMapper.DOC_VALUES_ON_FAILURE_SETTING.getKey(), "ignore"),
            mode -> List.of(
                scenario(
                    "required child field missing under on_failure ignore",
                    nd("m1", 1L, src(mode, "\"n\":[{\"v\":1},{\"v\":2},{\"v\":3}]"), "n", 3),
                    nd("m2", 2L, src(mode, "\"n\":[{\"v\":4}]"), "n", 1)
                )
            )
        );
    }

    /** A child field with {@code nullability: false} on elements that all have a value. */
    public void testNullabilityFalseOnChild() throws IOException {
        assertNestedParity(b -> {
            b.startObject("n").field("type", "nested").startObject("properties");
            b.startObject("k").field("type", "keyword").field("nullability", false).endObject();
            b.endObject().endObject();
        },
            Map.of(),
            mode -> List.of(
                scenario(
                    "nullability false",
                    nd("r1", 1L, src(mode, "\"n\":[{\"k\":\"x\"},{\"k\":\"y\"}]"), "n", 2),
                    nd("r2", 2L, src(mode, "\"n\":{\"k\":\"z\"}"), "n", 1)
                )
            )
        );
    }

    /** Two nested paths in one mapping, with values for both, for one only, and for neither. */
    public void testTwoNestedPaths() throws IOException {
        assertNestedParity(b -> {
            b.startObject("host").field("type", "keyword").endObject();
            b.startObject("n").field("type", "nested").startObject("properties");
            b.startObject("k").field("type", "keyword").endObject();
            b.endObject().endObject();
            b.startObject("m").field("type", "nested").startObject("properties");
            b.startObject("v").field("type", "long").endObject();
            b.endObject().endObject();
        },
            Map.of(),
            mode -> List.of(
                scenario(
                    "two nested paths",
                    nd("p1", 1L, src(mode, "\"host\":\"h1\",\"n\":[{\"k\":\"x\"},{\"k\":\"y\"}],\"m\":[{\"v\":1}]"), "n", 2, "m", 1),
                    nd("p2", 2L, src(mode, "\"host\":\"h2\",\"m\":[{\"v\":2},{\"v\":3},{\"v\":4}]"), "m", 3),
                    nd("p3", 3L, src(mode, "\"host\":\"h3\",\"n\":{\"k\":\"z\"}"), "n", 1),
                    nd("p4", 4L, src(mode, "\"host\":\"h4\""))
                )
            )
        );
    }

    /** A nested field under a plain object has the full path {@code meta.comments}. */
    public void testNestedUnderPlainObject() throws IOException {
        assertNestedParity(b -> {
            b.startObject("meta").startObject("properties");
            b.startObject("owner").field("type", "keyword").endObject();
            b.startObject("comments").field("type", "nested").startObject("properties");
            b.startObject("text").field("type", "keyword").endObject();
            b.endObject().endObject();
            b.endObject().endObject();
        },
            Map.of(),
            mode -> List.of(
                scenario(
                    "meta.comments",
                    nd(
                        "c1",
                        1L,
                        src(mode, "\"meta\":{\"owner\":\"o1\",\"comments\":[{\"text\":\"a\"},{\"text\":\"b\"}]}"),
                        "meta.comments",
                        2
                    ),
                    nd("c2", 2L, src(mode, "\"meta\":{\"owner\":\"o2\",\"comments\":{\"text\":\"c\"}}"), "meta.comments", 1),
                    nd("c3", 3L, src(mode, "\"meta\":{\"owner\":\"o3\"}"))
                )
            )
        );
    }

    /**
     * A nested mapping where no document has a value for the nested field: the batch path takes these documents, and the root
     * documents must match x-content.
     */
    public void testNestedMappingWithoutNestedValues() throws IOException {
        for (IndexMode mode : STRICT_COLUMNAR_MODES) {
            assertColumnarMatchesXContent(
                mappingFor(mode, hostAndN()),
                settings(mode),
                batch(
                    "root only",
                    1L,
                    doc("r1", 1L, src(mode, "\"host\":\"h1\"")),
                    doc("r2", 2L, src(mode, "\"host\":\"h2\"")),
                    doc("r3", 3L, src(mode, ""))
                )
            );
        }
    }

    /** The dotted value spelling {@code {"meta.comments":[...]}} is indexed like the object spelling on the sequential path. */
    public void testDottedValueSpelling() throws IOException {
        assertNestedParity(b -> {
            b.startObject("meta").startObject("properties");
            b.startObject("comments").field("type", "nested").startObject("properties");
            b.startObject("text").field("type", "keyword").endObject();
            b.endObject().endObject();
            b.endObject().endObject();
        },
            Map.of(),
            mode -> List.of(
                scenario(
                    "dotted value spelling",
                    nd("v1", 1L, src(mode, "\"meta.comments\":[{\"text\":\"a\"},{\"text\":\"b\"}]"), "meta.comments", 2),
                    nd("v2", 2L, src(mode, "\"meta\":{\"comments\":[{\"text\":\"c\"}]}"), "meta.comments", 1),
                    nd("v3", 3L, src(mode, "\"meta.comments\":{\"text\":\"d\"}"), "meta.comments", 1)
                )
            )
        );
    }

    /** A dotted key inside an element is a field of the element: strict columnar does not expand it into objects. */
    public void testDottedKeyInsideElement() throws IOException {
        assertNestedParity(b -> {
            b.startObject("n").field("type", "nested").startObject("properties");
            b.startObject("a.b").field("type", "keyword").endObject();
            b.startObject("c").field("type", "long").endObject();
            b.endObject().endObject();
        },
            Map.of(),
            mode -> List.of(
                scenario(
                    "dotted key inside an element",
                    nd("k1", 1L, src(mode, "\"n\":[{\"a.b\":\"x\",\"c\":1},{\"a.b\":\"y\"}]"), "n", 2),
                    nd("k2", 2L, src(mode, "\"n\":{\"a.b\":\"z\"}"), "n", 1)
                )
            )
        );
    }

    /**
     * An explicit {@code null} in an element, and in the object spelling, which is an element with a null field. Only a keyword takes
     * them: a numeric field with a null is a column of a mix of types, which its mapper does not take, as at the root.
     */
    public void testNullValuesInElements() throws IOException {
        assertNestedParity(
            hostAndN(),
            Map.of(),
            mode -> List.of(
                scenario(
                    "null values",
                    nd("z1", 1L, src(mode, "\"n\":[{\"k\":null,\"v\":1},{\"k\":\"a\",\"v\":2}]"), "n", 2),
                    nd("z2", 2L, src(mode, "\"n\":{\"k\":null}"), "n", 1),
                    nd("z3", 3L, src(mode, "\"n\":{\"k\":\"b\",\"v\":2}"), "n", 1)
                )
            )
        );
    }

    /** Boolean and date fields in elements, the types that go through other column kinds than the ones above. */
    public void testBooleanAndDateChildren() throws IOException {
        assertNestedParity(b -> {
            b.startObject("n").field("type", "nested").startObject("properties");
            b.startObject("flag").field("type", "boolean").endObject();
            b.startObject("at").field("type", "date").endObject();
            b.endObject().endObject();
        },
            Map.of(),
            mode -> List.of(
                scenario(
                    "boolean and date",
                    nd(
                        "b1",
                        1L,
                        src(
                            mode,
                            "\"n\":[{\"flag\":true,\"at\":\"2025-05-01T00:00:00Z\"},{\"flag\":false,\"at\":\"2025-05-02T00:00:00Z\"}]"
                        ),
                        "n",
                        2
                    ),
                    nd("b2", 2L, src(mode, "\"n\":{\"flag\":true}"), "n", 1)
                )
            )
        );
    }

    // ---------------------------------------------------------------------------------------------------------------------------
    // Fallback pins
    // ---------------------------------------------------------------------------------------------------------------------------

    /**
     * Asserts that the batch path refuses {@code sources} in every strict columnar mode, with both source modes where the mode supports
     * them. {@code rowPath} says what the sequential path does with the sources.
     */
    private void assertRefusedInAllModes(
        CheckedConsumer<XContentBuilder, IOException> fields,
        Map<String, String> extraSettings,
        RowPath rowPath,
        Function<IndexMode, String[]> sources
    ) throws IOException {
        assertRefusedInAllModes(fields, extraSettings, rowPath, null, sources);
    }

    /** Like above, and with {@link RowPath#REJECTS} the error of the sequential path must also contain {@code rowPathError}. */
    private void assertRefusedInAllModes(
        CheckedConsumer<XContentBuilder, IOException> fields,
        Map<String, String> extraSettings,
        RowPath rowPath,
        @Nullable String rowPathError,
        Function<IndexMode, String[]> sources
    ) throws IOException {
        for (IndexMode mode : STRICT_COLUMNAR_MODES) {
            final Settings.Builder base = Settings.builder().put(settings(mode));
            extraSettings.forEach(base::put);
            final List<Settings> variants = new ArrayList<>(List.of(base.build()));
            if (mode.supportedSourceModes().contains(SourceFieldMapper.Mode.COLUMNAR_STORED)) {
                variants.add(
                    Settings.builder()
                        .put(base.build())
                        .put(IndexSettings.INDEX_MAPPER_SOURCE_MODE_SETTING.getKey(), SourceFieldMapper.Mode.COLUMNAR_STORED.toString())
                        .build()
                );
            }
            for (Settings variant : variants) {
                final MapperService mapperService = createMapperService(variant, mappingFor(mode, fields));
                final String[] documents = sources.apply(mode);
                for (int i = 0; i < documents.length; i++) {
                    final Doc doc = doc("p" + i, i, documents[i]);
                    switch (rowPath) {
                        case ACCEPTS -> childCounts(mapperService, doc);
                        case REJECTS -> {
                            final DocumentParsingException e = expectThrows(
                                DocumentParsingException.class,
                                () -> childCounts(mapperService, doc)
                            );
                            if (rowPathError != null) {
                                assertThat(e.getMessage(), containsString(rowPathError));
                            }
                        }
                    }
                }
                for (SourceEncoder encoder : SourceEncoder.available()) {
                    assertBatchPathRefuses(mapperService, encoder, documents);
                }
            }
        }
    }

    /**
     * {@code include_in_parent} and {@code include_in_root} copy the child fields to another document. Strict columnar rejects them at
     * mapping time on new indices, so the batch path never sees them there. Older indices still accept the parameters so their mappings
     * parse on recovery, and the batch path must refuse their documents.
     */
    public void testIncludeInParentAndRootFallBack() throws IOException {
        final IndexVersion olderVersion = IndexVersionUtils.getPreviousVersion(IndexVersions.COLUMNAR_REJECTS_NESTED_INCLUDE_IN_PARENT);
        for (String include : List.of("include_in_parent", "include_in_root")) {
            final CheckedConsumer<XContentBuilder, IOException> fields = b -> {
                b.startObject("n").field("type", "nested").field(include, true).startObject("properties");
                b.startObject("k").field("type", "keyword").endObject();
                b.endObject().endObject();
            };
            for (IndexMode mode : STRICT_COLUMNAR_MODES) {
                final MapperParsingException e = expectThrows(
                    MapperParsingException.class,
                    () -> createMapperService(settings(mode), mappingFor(mode, fields))
                );
                assertThat(e.getMessage(), containsString("[include_in_parent] and [include_in_root] are not supported for nested field"));

                final MapperService mapperService = createMapperService(olderVersion, settings(mode), mappingFor(mode, fields));
                final String[] documents = new String[] { src(mode, "\"n\":[{\"k\":\"x\"},{\"k\":\"y\"}]") };
                childCounts(mapperService, doc("p0", 0, documents[0]));
                for (SourceEncoder encoder : SourceEncoder.available()) {
                    assertBatchPathRefuses(mapperService, encoder, documents);
                }
            }
        }
    }

    /** A nested field in a {@code time_series} index, which is not strict columnar, with {@code index.batch_indexing} enabled. */
    public void testNestedInNonColumnarModeFallsBack() throws IOException {
        final Settings settings = Settings.builder()
            .put(IndexSettings.MODE.getKey(), IndexMode.TIME_SERIES.getName())
            .putList(IndexMetadata.INDEX_DIMENSIONS.getKey(), "dim")
            .put(IndexSettings.TIME_SERIES_START_TIME.getKey(), "-9999-01-01T00:00:00Z")
            .put(IndexSettings.TIME_SERIES_END_TIME.getKey(), "9999-01-01T00:00:00Z")
            .put(IndexSettings.BATCH_INDEXING.getKey(), true)
            .build();
        final MapperService mapperService = createMapperService(settings, mapping(b -> {
            b.startObject("@timestamp").field("type", "date").endObject();
            b.startObject("dim").field("type", "keyword").field("time_series_dimension", true).endObject();
            b.startObject("n").field("type", "nested").startObject("properties");
            b.startObject("k").field("type", "keyword").endObject();
            b.endObject().endObject();
        }));
        for (SourceEncoder encoder : SourceEncoder.available()) {
            assertBatchPathRefuses(mapperService, encoder, "{\"@timestamp\":\"2025-01-01T00:00:00Z\",\"dim\":\"d\",\"n\":[{\"k\":\"x\"}]}");
        }
    }

    /**
     * An object inside a nested element makes an extra level of child documents, see
     * {@code SyntheticVersusColumnarStoredSourceIT#testNestedWithObjectArraySubfield}.
     */
    public void testObjectArrayInsideElementFallsBack() throws IOException {
        assertRefusedInAllModes(b -> {
            b.startObject("n").field("type", "nested").startObject("properties");
            b.startObject("obj").startObject("properties").startObject("val").field("type", "long").endObject().endObject().endObject();
            b.endObject().endObject();
        }, Map.of(), RowPath.ACCEPTS, mode -> new String[] { src(mode, "\"n\":[{\"obj\":[{\"val\":1},{\"val\":2}]}]") });
    }

    /** An element that is not an object. */
    public void testNonObjectElementFallsBack() throws IOException {
        assertRefusedInAllModes(
            hostAndN(),
            Map.of(),
            RowPath.REJECTS,
            mode -> new String[] { src(mode, "\"n\":[\"a\"]"), src(mode, "\"n\":[1]"), src(mode, "\"n\":\"a\"") }
        );
    }

    /** An object inside an element arrives as a {@code KEY_VALUE} blob. */
    public void testObjectInsideElementFallsBack() throws IOException {
        assertRefusedInAllModes(b -> {
            b.startObject("n").field("type", "nested").startObject("properties");
            b.startObject("o").startObject("properties").startObject("x").field("type", "long").endObject().endObject().endObject();
            b.endObject().endObject();
        }, Map.of(), RowPath.ACCEPTS, mode -> new String[] { src(mode, "\"n\":[{\"o\":{\"x\":1}}]") });
    }

    /** An array inside an element that holds an object. */
    public void testArrayOfObjectsInsideElementFallsBack() throws IOException {
        assertRefusedInAllModes(b -> {
            b.startObject("n").field("type", "nested").startObject("properties");
            b.startObject("a").startObject("properties").startObject("x").field("type", "long").endObject().endObject().endObject();
            b.endObject().endObject();
        }, Map.of(), RowPath.ACCEPTS, mode -> new String[] { src(mode, "\"n\":[{\"a\":[{\"x\":1},{\"x\":2}]}]") });
    }

    /** More children in one row than {@code index.mapping.nested_objects.limit} allows. */
    public void testTooManyChildrenFallBack() throws IOException {
        assertRefusedInAllModes(
            hostAndN(),
            Map.of("index.mapping.nested_objects.limit", "2"),
            RowPath.REJECTS,
            mode -> new String[] { src(mode, "\"n\":[{\"k\":\"a\"},{\"k\":\"b\"},{\"k\":\"c\"}]") }
        );
    }

    /** A dotted key that crosses the nested boundary; see {@link #testProbeDottedKeysIntoNested} for the sequential path. */
    public void testDottedKeyAcrossBoundaryFallsBack() throws IOException {
        assertRefusedInAllModes(
            hostAndN(),
            Map.of(),
            RowPath.REJECTS,
            DOTTED_KEY_ERROR,
            mode -> new String[] { src(mode, "\"n.k\":\"a\"") }
        );
    }

    /** A dotted key across the boundary of a nested field under a plain object: {@code comments.text} in {@code meta}. */
    public void testDottedKeyUnderObjectAcrossBoundaryFallsBack() throws IOException {
        assertRefusedInAllModes(b -> {
            b.startObject("meta").startObject("properties");
            b.startObject("comments").field("type", "nested").startObject("properties");
            b.startObject("text").field("type", "keyword").endObject();
            b.endObject().endObject();
            b.endObject().endObject();
        }, Map.of(), RowPath.REJECTS, DOTTED_KEY_ERROR, mode -> new String[] { src(mode, "\"meta\":{\"comments.text\":\"a\"}") });
    }

    /**
     * An object and an array with the same name in one row can only be written as a duplicate key. The sequential path rejects the
     * raw JSON, but both ESCF encoders accept the row, so the batch indexing path must refuse it when implemented.
     */
    public void testObjectAndArrayFieldWithTheSameName() throws IOException {
        assertRefusedInAllModes(
            hostAndN(),
            Map.of(),
            RowPath.REJECTS,
            "Duplicate field 'n'",
            mode -> new String[] {
                src(mode, "\"n\":[{\"k\":\"a\"}],\"n\":{\"k\":\"b\"}"),
                src(mode, "\"n\":{\"k\":\"b\"},\"n\":[{\"k\":\"a\"}]") }
        );
    }

    /** The object spelling with a deeper object: the leaf {@code n.o.x} sits under the non-leaf {@code o}, not directly under {@code n}. */
    public void testDeeperObjectUnderObjectSpellingFallsBack() throws IOException {
        assertRefusedInAllModes(b -> {
            b.startObject("n").field("type", "nested").startObject("properties");
            b.startObject("o").startObject("properties").startObject("x").field("type", "long").endObject().endObject().endObject();
            b.endObject().endObject();
        }, Map.of(), RowPath.ACCEPTS, mode -> new String[] { src(mode, "\"n\":{\"o\":{\"x\":1}}") });
    }

    /** A child leaf that the mapping does not know, under {@code dynamic: strict}. */
    public void testUnmappedChildLeafFallsBack() throws IOException {
        assertRefusedInAllModes(b -> {
            b.startObject("n").field("type", "nested").field("dynamic", "strict").startObject("properties");
            b.startObject("k").field("type", "keyword").endObject();
            b.endObject().endObject();
        }, Map.of(), RowPath.REJECTS, mode -> new String[] { src(mode, "\"n\":[{\"k\":\"a\",\"unknown\":\"b\"}]") });
    }

    /**
     * A child leaf that the mapping does not know, under {@code dynamic: false}. Strict columnar ignores {@code dynamic: false} on new
     * indices, so the batch path never sees it there. Older indices still honor it, and the batch path must refuse their documents.
     */
    public void testUnmappedChildLeafUnderDynamicFalseFallsBack() throws IOException {
        final IndexVersion olderVersion = IndexVersionUtils.getPreviousVersion(IndexVersions.COLUMNAR_IGNORES_DYNAMIC_FALSE);
        final CheckedConsumer<XContentBuilder, IOException> fields = b -> {
            b.startObject("n").field("type", "nested").field("dynamic", "false").startObject("properties");
            b.startObject("k").field("type", "keyword").endObject();
            b.endObject().endObject();
        };
        for (IndexMode mode : STRICT_COLUMNAR_MODES) {
            final MapperService mapperService = createMapperService(olderVersion, settings(mode), mappingFor(mode, fields));
            final String[] documents = new String[] { src(mode, "\"n\":[{\"k\":\"a\",\"unknown\":\"" + randomAlphaOfLength(5) + "\"}]") };
            childCounts(mapperService, doc("p0", 0, documents[0]));
            for (SourceEncoder encoder : SourceEncoder.available()) {
                assertBatchPathRefuses(mapperService, encoder, documents);
            }
        }
    }

    /** A floating-point number in the blob does not keep its lexical form, so it cannot go to a keyword child. */
    public void testFloatingPointValueOnKeywordChildFallsBack() throws IOException {
        assertRefusedInAllModes(
            hostAndN(),
            Map.of(),
            RowPath.ACCEPTS,
            mode -> new String[] { src(mode, "\"n\":[{\"k\":1.5}]"), src(mode, "\"n\":[{\"k\":2.50}]") }
        );
    }

    /** The keyword multi-field of a numeric child takes the same column, so it needs the lexical form of the number too. */
    public void testFloatingPointValueOnKeywordMultiFieldOfNumericChildFallsBack() throws IOException {
        assertRefusedInAllModes(b -> {
            b.startObject("n").field("type", "nested").startObject("properties");
            b.startObject("v").field("type", "double");
            b.startObject("fields").startObject("raw").field("type", "keyword").endObject().endObject();
            b.endObject();
            b.endObject().endObject();
        }, Map.of(), RowPath.ACCEPTS, mode -> new String[] { src(mode, "\"n\":[{\"v\":1.50}]") });
    }

    /**
     * A numeric field in which the elements of one batch have both arrays and scalars is a column that its mapper does not take, as at
     * the root.
     */
    public void testMixedArrayAndScalarOnNumericChildFallsBack() throws IOException {
        assertRefusedInAllModes(b -> {
            b.startObject("n").field("type", "nested").startObject("properties");
            b.startObject("nums").field("type", "long").endObject();
            b.endObject().endObject();
        }, Map.of(), RowPath.ACCEPTS, mode -> new String[] { src(mode, "\"n\":[{\"nums\":[1,2]},{\"nums\":3}]") });
    }

    /** A null element: the sequential path skips it, and the batch path leaves such documents to it. */
    public void testNullElementFallsBack() throws IOException {
        assertRefusedInAllModes(
            hostAndN(),
            Map.of(),
            RowPath.ACCEPTS,
            mode -> new String[] { src(mode, "\"n\":[null,{\"k\":\"a\"}]"), src(mode, "\"n\":[null]") }
        );
    }

    /** A child field with {@code nullability: false} that no element of the batch has. */
    public void testRequiredChildFieldMissingFromAllElementsFallsBack() throws IOException {
        assertRefusedInAllModes(b -> {
            b.startObject("n").field("type", "nested").startObject("properties");
            b.startObject("k").field("type", "keyword").field("nullability", false).endObject();
            b.startObject("v").field("type", "long").endObject();
            b.endObject().endObject();
        }, Map.of(), RowPath.REJECTS, mode -> new String[] { src(mode, "\"n\":[{\"v\":1},{\"v\":2}]") });
    }

    /** A missing child value with {@code nullability: false} is a document error, which only the sequential path reports. */
    public void testNullabilityViolationOnChildFallsBack() throws IOException {
        assertRefusedInAllModes(b -> {
            b.startObject("n").field("type", "nested").startObject("properties");
            b.startObject("k").field("type", "keyword").field("nullability", false).endObject();
            b.endObject().endObject();
        }, Map.of(), RowPath.REJECTS, mode -> new String[] { src(mode, "\"n\":[{\"k\":\"x\"},{}]") });
    }

    // ---------------------------------------------------------------------------------------------------------------------------
    // Row-path probes
    // ---------------------------------------------------------------------------------------------------------------------------

    /**
     * A dotted key across the nested boundary, like {@code {"n.k":"a"}} or {@code {"meta":{"comments.text":"a"}}}, is rejected by
     * {@code DocumentParser#getLeafMapper} in the strict columnar modes. Otherwise the value would be dropped silently.
     * <p>
     * Phase 1 must refuse these shapes. This probe fails when the sequential path starts to handle them.
     */
    public void testProbeDottedKeysIntoNested() throws IOException {
        for (IndexMode mode : STRICT_COLUMNAR_MODES) {
            final MapperService rootNested = createMapperService(settings(mode), mappingFor(mode, hostAndN()));
            expectThrows(DocumentParsingException.class, () -> childCounts(rootNested, doc("d1", 1L, src(mode, "\"n.k\":\"a\""))));
            final MapperService underObject = createMapperService(settings(mode), mappingFor(mode, b -> {
                b.startObject("meta").startObject("properties");
                b.startObject("comments").field("type", "nested").startObject("properties");
                b.startObject("text").field("type", "keyword").endObject();
                b.endObject().endObject();
                b.endObject().endObject();
            }));
            final String dottedChild = src(mode, "\"meta\":{\"comments.text\":\"a\"}");
            expectThrows(DocumentParsingException.class, () -> childCounts(underObject, doc("d2", 2L, dottedChild)));
        }
    }

    /** The dotted value spelling {@code {"meta.comments":[...]}} is indexed like the object spelling. */
    public void testProbeDottedValueSpelling() throws IOException {
        for (IndexMode mode : STRICT_COLUMNAR_MODES) {
            final MapperService mapperService = createMapperService(settings(mode), mappingFor(mode, b -> {
                b.startObject("meta").startObject("properties");
                b.startObject("comments").field("type", "nested").startObject("properties");
                b.startObject("text").field("type", "keyword").endObject();
                b.endObject().endObject();
                b.endObject().endObject();
            }));
            assertEquals(
                "mode [" + mode + "]",
                Map.of("meta.comments", 2),
                childCounts(mapperService, doc("d1", 1L, src(mode, "\"meta.comments\":[{\"text\":\"a\"},{\"text\":\"b\"}]")))
            );
        }
    }

    /** Null and scalar elements: the sequential path skips a null element and rejects a scalar one. */
    public void testProbeNullAndScalarElements() throws IOException {
        for (IndexMode mode : STRICT_COLUMNAR_MODES) {
            final MapperService mapperService = createMapperService(settings(mode), mappingFor(mode, hostAndN()));
            assertEquals(
                "mode [" + mode + "]: null element",
                Map.of("n", 1),
                childCounts(mapperService, doc("d1", 1L, src(mode, "\"n\":[null,{\"k\":\"a\"}]")))
            );
            assertEquals(
                "mode [" + mode + "]: only a null element",
                Map.of(),
                childCounts(mapperService, doc("d2", 2L, src(mode, "\"n\":[null]")))
            );
            expectThrows(DocumentParsingException.class, () -> childCounts(mapperService, doc("d3", 3L, src(mode, "\"n\":[\"a\"]"))));
            expectThrows(DocumentParsingException.class, () -> childCounts(mapperService, doc("d4", 4L, src(mode, "\"n\":[1]"))));
        }
    }
}

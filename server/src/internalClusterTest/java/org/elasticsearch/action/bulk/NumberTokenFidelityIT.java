/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.action.bulk;

import com.carrotsearch.randomizedtesting.annotations.Name;
import com.carrotsearch.randomizedtesting.annotations.ParametersFactory;

import org.elasticsearch.action.index.IndexRequest;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.bytes.BytesArray;
import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.xcontent.XContentHelper;
import org.elasticsearch.search.aggregations.AggregationBuilders;
import org.elasticsearch.search.aggregations.bucket.terms.Terms;
import org.elasticsearch.test.ESIntegTestCase;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.XContentType;
import org.elasticsearch.xcontent.json.JsonXContent;
import org.junit.Before;

import java.io.IOException;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeSet;

import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertAcked;
import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertNoFailures;
import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertResponse;
import static org.hamcrest.Matchers.equalTo;

/**
 * Sends numbers to Elasticsearch in a variety of spellings and checks that they come back the way the client wrote them.
 *
 * <p>Each combination of scenario, {@link SourceMode} and {@link Check} is its own test, so the test report lists exactly which ones
 * pass and which fail. A scenario indexes one document whose only content is a single number (or an array of them), written exactly as
 * the client would write it, or a few such documents in one bulk request. The number is mapped both as a number and as a
 * {@code keyword} multi-field, so the spelling is visible to {@code term} queries and aggregations as well as in {@code _source}.
 *
 * <p>There are three groups of scenarios:
 * <ul>
 *   <li>JSON numbers in spellings other than the one a double prints as, such as {@code 12.40} or {@code 1e3}.
 *   <li>float32 tokens, which only exist in the binary formats (SMILE and CBOR). JSON can't express them: every JSON decimal is a
 *       double, even one that happens to be exact as a float32.
 *   <li>Numbers in the shapes that the batch path stores inline, one value with its own type: an array whose elements differ in
 *       type, an array in an array, an object in an array, and a field whose values differ in type across the documents of one bulk
 *       request, such as a number in one document and an array or a string in the next.
 * </ul>
 *
 * <p>Synthetic source is covered because a batch can't be rendered back to the client's bytes there either, and because it exercises
 * different code than stored source does. Which checks make sense depends on the {@link SourceMode}, because some differences are
 * expected even without batch indexing: synthetic source rebuilds {@code _source} from doc values, and a field kept in ignored source
 * ({@code synthetic_source_keep: all}) has its keyword sub-field indexed from the parsed value, not from the client's spelling.
 *
 * <p>Every combination runs on both indexing paths: {@code batch=false} indexes into a plain index, which parses documents
 * sequentially, and {@code batch=true} sets {@code index.batch_indexing} so the documents go through the ESCF batch path (skipped
 * when the {@code batch_indexing} feature flag is off). On the batch path a dense DOUBLE column keeps a scalar floating-point
 * number's spelling next to its value whenever the spelling is not the canonical {@code Double.toString} rendering, so the keyword
 * terms match the sequential path, and a rebuilt JSON source keeps it too. Known limitations of the batch path are skipped rather
 * than failed: a binary-format source is rebuilt from the value, so a float32 comes back at double width, and an integer larger
 * than a long comes back as a string.
 */
@ESIntegTestCase.ClusterScope(scope = ESIntegTestCase.Scope.SUITE, numDataNodes = 1)
public class NumberTokenFidelityIT extends ESIntegTestCase {

    private static final String INDEX = "numbers";

    /** The test cluster switches batch indexing off at random; with it off, the {@code batch=true} cases would index sequentially. */
    @Override
    protected Settings nodeSettings(int nodeOrdinal, Settings otherSettings) {
        return Settings.builder()
            .put(super.nodeSettings(nodeOrdinal, otherSettings))
            .put(BatchIndexingEnabled.BATCH_INDEXING.getKey(), BatchIndexingEnabled.FEATURE_FLAG.isEnabled())
            .build();
    }

    private enum SourceMode {
        /** The default: {@code _source} is stored as the client sent it. */
        STORED(Check.SOURCE, Check.KEYWORD_TERMS),
        /** {@code _source} is rebuilt from doc values, so its spelling is not expected to match what was sent. */
        SYNTHETIC(Check.KEYWORD_TERMS),
        /** {@code _source} is synthetic, but the number is kept in ignored source as it was parsed. */
        SYNTHETIC_KEEP_ALL(Check.SOURCE);

        private final List<Check> checks;

        SourceMode(Check... checks) {
            this.checks = List.of(checks);
        }
    }

    private enum Check {
        /** {@code _source} still says what the client sent. */
        SOURCE,
        /** The keyword multi-field was indexed from the token the client sent. */
        KEYWORD_TERMS
    }

    /**
     * The documents to index in one bulk request, and what should be true of them afterwards.
     *
     * @param field         the mapped field the numbers are written to: {@code n} (a double), {@code f} (a float) or {@code o.n} (a
     *                      double in an object)
     * @param contentType   the format of {@code sources}
     * @param sources       the bytes the client sends, one document each
     * @param expectedTerms the terms the field's {@code keyword} multi-field should end up with
     */
    private record Scenario(String field, XContentType contentType, List<BytesReference> sources, List<String> expectedTerms) {

        /** A JSON document whose only content is {@code token}, written exactly as given, to the double field {@code n}. */
        static Scenario json(String token) {
            return new Scenario("n", XContentType.JSON, List.of(new BytesArray("{\"n\":" + token + "}")), List.of(token));
        }

        /**
         * JSON documents, each written exactly as given, indexed in one bulk request so that their values for {@code field} end up
         * in one column.
         */
        static Scenario jsonDocs(String field, List<String> docs, List<String> expectedTerms) {
            List<BytesReference> sources = new ArrayList<>();
            for (String doc : docs) {
                sources.add(new BytesArray(doc));
            }
            return new Scenario(field, XContentType.JSON, sources, expectedTerms);
        }

        /** A document in a binary format with float32 tokens in the float field {@code f}: one value, or an array of several. */
        static Scenario float32(XContentType contentType, float... values) {
            try (XContentBuilder builder = XContentBuilder.builder(contentType.xContent())) {
                builder.startObject();
                if (values.length == 1) {
                    builder.field("f", values[0]);
                } else {
                    builder.array("f", values);
                }
                builder.endObject();
                List<String> expectedTerms = new ArrayList<>();
                for (float value : values) {
                    expectedTerms.add(Float.toString(value));
                }
                return new Scenario("f", contentType, List.of(BytesReference.bytes(builder)), expectedTerms);
            } catch (IOException e) {
                throw new AssertionError(e);
            }
        }

        /**
         * A document in a binary format with a float32 and a float64 in one array of the float field {@code f}, or in an array
         * nested in it.
         */
        static Scenario float32AndDouble(XContentType contentType, boolean nested) {
            try (XContentBuilder builder = XContentBuilder.builder(contentType.xContent())) {
                builder.startObject().startArray("f");
                if (nested) {
                    builder.startArray();
                }
                builder.value(1.1f).value(2.5d);
                if (nested) {
                    builder.endArray();
                }
                builder.endArray().endObject();
                return new Scenario("f", contentType, List.of(BytesReference.bytes(builder)), List.of("1.1", "2.5"));
            } catch (IOException e) {
                throw new AssertionError(e);
            }
        }

        /**
         * Two documents in a binary format in one bulk request: a string in the float field {@code f}, then an array of float32
         * tokens, which arrives at a column that already holds something other than numbers.
         */
        static Scenario float32ArrayAfterString(XContentType contentType) {
            try (
                XContentBuilder string = XContentBuilder.builder(contentType.xContent());
                XContentBuilder array = XContentBuilder.builder(contentType.xContent())
            ) {
                string.startObject().field("f", "1.5").endObject();
                array.startObject().array("f", 1.1f, 2.2f).endObject();
                List<BytesReference> sources = List.of(BytesReference.bytes(string), BytesReference.bytes(array));
                return new Scenario("f", contentType, sources, List.of("1.5", "1.1", "2.2"));
            } catch (IOException e) {
                throw new AssertionError(e);
            }
        }
    }

    private static final Map<String, Scenario> SCENARIOS = new LinkedHashMap<>();
    static {
        // Controls: these already have a canonical spelling, so they should survive on any path.
        SCENARIOS.put("json_canonical_fraction", Scenario.json("123.42"));
        SCENARIOS.put("json_canonical_whole_double", Scenario.json("100.0"));
        SCENARIOS.put("json_canonical_long", Scenario.json("9223372036854775807"));
        // A double that is also exact as a float32, but is not written the way a float32 is.
        SCENARIOS.put("json_double_that_fits_in_a_float", Scenario.json("123.41999816894531"));
        // The spelling is not the one a double prints as.
        SCENARIOS.put("json_trailing_zero", Scenario.json("12.40"));
        SCENARIOS.put("json_lowercase_exponent", Scenario.json("1e3"));
        SCENARIOS.put("json_uppercase_exponent", Scenario.json("1E5"));
        SCENARIOS.put("json_more_digits_than_a_double_holds", Scenario.json("0.1000000000000000055511151231257827"));
        // Larger than a long: the number should stay a number.
        SCENARIOS.put("json_integer_larger_than_a_long", Scenario.json("12345678901234567890"));
        // A float32 token should stay a float32, not turn into the double with the same value.
        SCENARIOS.put("smile_float32", Scenario.float32(XContentType.SMILE, 123.42f));
        SCENARIOS.put("cbor_float32", Scenario.float32(XContentType.CBOR, 123.42f));
        SCENARIOS.put("smile_float32_array", Scenario.float32(XContentType.SMILE, 1.1f, 2.2f));
        SCENARIOS.put("cbor_float32_array", Scenario.float32(XContentType.CBOR, 1.1f, 2.2f));
        // A float32 next to a float64 in one array, at the top level and nested: the float32 should keep its own text.
        SCENARIOS.put("smile_float32_and_double_array", Scenario.float32AndDouble(XContentType.SMILE, false));
        SCENARIOS.put("cbor_float32_and_double_array", Scenario.float32AndDouble(XContentType.CBOR, false));
        SCENARIOS.put("smile_nested_float32_and_double_array", Scenario.float32AndDouble(XContentType.SMILE, true));
        SCENARIOS.put("cbor_nested_float32_and_double_array", Scenario.float32AndDouble(XContentType.CBOR, true));
        // One document whose array the batch path stores inline, because its elements differ in type or it holds an array or an
        // object. Each number carries its own spelling there.
        SCENARIOS.put("json_array_of_long_and_double", Scenario.jsonDocs("n", List.of("{\"n\":[1,2.50]}"), List.of("1", "2.50")));
        SCENARIOS.put(
            "json_array_of_double_and_string",
            Scenario.jsonDocs("n", List.of("{\"n\":[2.50,\"3.10\"]}"), List.of("2.50", "3.10"))
        );
        SCENARIOS.put("json_array_of_null_and_double", Scenario.jsonDocs("n", List.of("{\"n\":[null,1.0e2]}"), List.of("1.0e2")));
        SCENARIOS.put("json_nested_array", Scenario.jsonDocs("n", List.of("{\"n\":[[1.5,2.50],[3],[]]}"), List.of("1.5", "2.50", "3")));
        SCENARIOS.put(
            "json_object_in_array",
            Scenario.jsonDocs("o.n", List.of("{\"o\":[{\"n\":7.50},{\"n\":2.5}]}"), List.of("7.50", "2.5"))
        );
        SCENARIOS.put(
            "json_array_in_object_in_array",
            Scenario.jsonDocs("o.n", List.of("{\"o\":[{\"n\":[0.5,1.0e2]}]}"), List.of("0.5", "1.0e2"))
        );
        // Several documents in one bulk request whose values for the field differ in type, so that its column holds a type for each
        // row. The first document decides what the column starts as, and a later one changes it.
        SCENARIOS.put(
            "json_bulk_double_then_string",
            Scenario.jsonDocs("n", List.of("{\"n\":1.30}", "{\"n\":\"2.50\"}"), List.of("1.30", "2.50"))
        );
        SCENARIOS.put(
            "json_bulk_long_then_doubles",
            Scenario.jsonDocs("n", List.of("{\"n\":5}", "{\"n\":1.50}", "{\"n\":2e0}"), List.of("5", "1.50", "2e0"))
        );
        SCENARIOS.put("json_bulk_double_then_null", Scenario.jsonDocs("n", List.of("{\"n\":1.30}", "{\"n\":null}"), List.of("1.30")));
        SCENARIOS.put(
            "json_bulk_double_then_arrays_then_double",
            Scenario.jsonDocs(
                "n",
                List.of("{\"n\":1.190}", "{\"n\":[-7.23,11.17]}", "{\"n\":[14.25,12.40]}", "{\"n\":-3.90}"),
                List.of("1.190", "-7.23", "11.17", "14.25", "12.40", "-3.90")
            )
        );
        SCENARIOS.put(
            "json_bulk_arrays_then_double",
            Scenario.jsonDocs(
                "n",
                List.of("{\"n\":[14.25,12.40]}", "{\"n\":[2.5,3.5]}", "{\"n\":1.190}"),
                List.of("14.25", "12.40", "2.5", "3.5", "1.190")
            )
        );
        SCENARIOS.put(
            "json_bulk_array_of_doubles_then_array_of_longs",
            Scenario.jsonDocs("n", List.of("{\"n\":[1.20,1.34]}", "{\"n\":[1,2]}"), List.of("1.20", "1.34", "1", "2"))
        );
        SCENARIOS.put(
            "json_bulk_array_of_doubles_then_array_of_long_and_double",
            Scenario.jsonDocs("n", List.of("{\"n\":[1.20,1.34]}", "{\"n\":[1,2.50]}"), List.of("1.20", "1.34", "1", "2.50"))
        );
        // An array of float32 tokens that arrives at a column which is no longer an array of numbers.
        SCENARIOS.put("smile_float32_array_after_string", Scenario.float32ArrayAfterString(XContentType.SMILE));
        SCENARIOS.put("cbor_float32_array_after_string", Scenario.float32ArrayAfterString(XContentType.CBOR));
    }

    @ParametersFactory
    public static Iterable<Object[]> parameters() {
        List<Object[]> parameters = new ArrayList<>();
        for (boolean batch : new boolean[] { false, true }) {
            for (SourceMode sourceMode : SourceMode.values()) {
                for (Check check : sourceMode.checks) {
                    for (String scenarioName : SCENARIOS.keySet()) {
                        parameters.add(new Object[] { scenarioName, sourceMode, check, batch });
                    }
                }
            }
        }
        return parameters;
    }

    private final String scenarioName;
    private final Scenario scenario;
    private final SourceMode sourceMode;
    private final Check check;
    private final boolean batch;

    public NumberTokenFidelityIT(
        @Name("scenario") String scenarioName,
        @Name("sourceMode") SourceMode sourceMode,
        @Name("check") Check check,
        @Name("batch") boolean batch
    ) {
        this.scenarioName = scenarioName;
        this.scenario = SCENARIOS.get(scenarioName);
        this.sourceMode = sourceMode;
        this.check = check;
        this.batch = batch;
    }

    @Before
    public void indexTheScenario() {
        Settings.Builder settings = indexSettings(1, 0);
        if (batch) {
            assumeTrue("batch indexing needs its feature flag", BatchIndexingEnabled.FEATURE_FLAG.isEnabled());
            // Known limitations of the batch path, skipped so that the rest of the matrix has to pass on it.
            // TODO 1: a binary-format float32 is stored as a double and rebuilt as one, so the stored _source of a CBOR or SMILE
            // document is widened. The batch needs to record the token width so that SourceRowToXContent writes a float32 again.

            // TODO 2: an integer larger than a long is stored as a STRING and rebuilt with quotes. The batch needs a big-integer
            // value type that the row parser and SourceRowToXContent present as a number token.
            assumeFalse(
                "batch indexing rebuilds a binary-format source from the value, and an integer larger than a long as a string",
                check == Check.SOURCE
                    && (scenario.contentType() != XContentType.JSON || scenarioName.equals("json_integer_larger_than_a_long"))
            );
            settings.put("index.batch_indexing", true);
        }
        if (sourceMode != SourceMode.STORED) {
            settings.put("index.mapping.source.mode", "synthetic");
        }
        String keep = sourceMode == SourceMode.SYNTHETIC_KEEP_ALL ? ", \"synthetic_source_keep\": \"all\"" : "";
        assertAcked(prepareCreate(INDEX).setSettings(settings).setMapping(Strings.format("""
            {
              "properties": {
                "n": { "type": "double", "fields": { "k": { "type": "keyword" } }%s },
                "f": { "type": "float", "fields": { "k": { "type": "keyword" } }%s },
                "o": { "properties": { "n": { "type": "double", "fields": { "k": { "type": "keyword" } }%s } }%s }
              }
            }
            """, keep, keep, keep, keep)));
        BulkRequestBuilder bulk = client().prepareBulk();
        for (int i = 0; i < scenario.sources().size(); i++) {
            bulk.add(new IndexRequest(INDEX).id(docId(i)).source(scenario.sources().get(i), scenario.contentType()));
        }
        assertNoFailures(bulk.get());
        refresh(INDEX);
    }

    private String docId(int doc) {
        return scenarioName + "-" + doc;
    }

    public void test() throws IOException {
        switch (check) {
            case SOURCE -> assertSourceKeepsTheNumber();
            case KEYWORD_TERMS -> assertKeywordTermsKeepTheSpelling();
        }
    }

    /**
     * {@code _source} should say what the client sent: its spelling in stored source, its parsed value in ignored source. Both sides are
     * shown as JSON so that a failure is readable, and so that a float32 token ({@code 123.42}) is distinguishable from the double with
     * the same value ({@code 123.41999816894531}).
     */
    private void assertSourceKeepsTheNumber() throws IOException {
        for (int i = 0; i < scenario.sources().size(); i++) {
            BytesReference sent = scenario.sources().get(i);
            BytesReference actual = client().prepareGet(INDEX, docId(i)).get().getSourceAsBytesRef();
            String expected = switch (sourceMode) {
                case STORED -> toJson(sent, scenario.contentType());
                case SYNTHETIC_KEEP_ALL -> parsedValuesAsJson(sent, scenario.contentType());
                case SYNTHETIC -> throw new AssertionError("synthetic source is not expected to keep the spelling");
            };
            assertThat(toJson(actual, XContentHelper.xContentType(actual)), equalTo(expected));
        }
    }

    /** The keyword multi-field should be indexed from the token the client sent, so that is the term it should end up with. */
    private void assertKeywordTermsKeepTheSpelling() {
        var terms = AggregationBuilders.terms("terms").field(scenario.field() + ".k").size(10);
        assertResponse(prepareSearch(INDEX).setSize(0).addAggregation(terms), response -> {
            TreeSet<String> actualTerms = new TreeSet<>();
            for (Terms.Bucket bucket : ((Terms) response.getAggregations().get("terms")).getBuckets()) {
                actualTerms.add(bucket.getKeyAsString());
            }
            assertThat(actualTerms, equalTo(new TreeSet<>(scenario.expectedTerms())));
        });
    }

    private static String toJson(BytesReference source, XContentType contentType) throws IOException {
        return XContentHelper.convertToJson(source, false, contentType);
    }

    /** The source as JSON after each number has been parsed to a Java value, which is how ignored source holds it. */
    private static String parsedValuesAsJson(BytesReference source, XContentType contentType) throws IOException {
        Map<String, Object> parsed = XContentHelper.convertToMap(source, false, contentType).v2();
        try (XContentBuilder builder = JsonXContent.contentBuilder()) {
            return BytesReference.bytes(builder.map(parsed)).utf8ToString();
        }
    }
}

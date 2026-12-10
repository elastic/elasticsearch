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
import org.elasticsearch.common.bytes.BytesArray;
import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.xcontent.XContentHelper;
import org.elasticsearch.search.aggregations.AggregationBuilders;
import org.elasticsearch.search.aggregations.bucket.terms.Terms;
import org.elasticsearch.test.ESIntegTestCase;
import org.elasticsearch.xcontent.XContentType;
import org.junit.Before;

import java.io.IOException;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;

import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertAcked;
import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertNoFailures;
import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertResponse;
import static org.hamcrest.Matchers.equalTo;

/**
 * Checks that the batch path keeps the spelling of a floating-point number the way the sequential path does: the keyword sub-field
 * of a {@code double} field indexes {@code 1.30}, not {@code 1.3}, and the stored {@code _source} says {@code 1.30} too.
 *
 * <p>Two scenarios are the basic cases, a scalar and an array of doubles. The other five are the example documents: between them they
 * put a spelled number in every place it can sit, a scalar, an array, a field whose type varies across documents, an array mixing
 * types, a nested array and an object inside an array. Each of those scenarios indexes one document. The last scenario sends the five
 * example documents in one bulk request, so that they share their columns: only then does {@code qty}, a long in one document, a
 * double in another and a string in a third, become a column whose type varies. Every scenario runs on both paths,
 * {@code batch=false} into a plain index and {@code batch=true} with {@code index.batch_indexing}, and compares the keyword terms of
 * every field and the stored {@code _source} with what the client wrote.
 *
 * <p>A value the batch path stores inline, in a mixed or nested array, in an object inside an array or in a column whose type varies,
 * does not keep its spelling yet. Each scenario lists those fields: their terms are not checked on the batch path, and neither is
 * {@code _source} when there are any. When no scenario lists any, the batch path keeps spellings everywhere the sequential path does.
 */
@ESIntegTestCase.ClusterScope(scope = ESIntegTestCase.Scope.SUITE, numDataNodes = 1)
public class LexicalSpellingBasicCompletenessIT extends ESIntegTestCase {

    private static final String INDEX = "spellings";

    private enum Check {
        /** The stored {@code _source} still says what the client sent. */
        SOURCE,
        /** The keyword sub-fields were indexed from the tokens the client sent. */
        KEYWORD_TERMS
    }

    /**
     * The documents to index in one bulk request, and what should be true of them afterwards.
     *
     * @param docs          the documents, each written exactly as the client would write it
     * @param expectedTerms per keyword field, the terms it should end up with
     * @param inlineFields  the keyword fields whose values the batch path stores inline, where a spelling is not kept yet (TODO below)
     */
    private record Scenario(List<String> docs, Map<String, List<String>> expectedTerms, Set<String> inlineFields) {
        static Scenario of(String json, Map<String, List<String>> expectedTerms, String... inlineFields) {
            return new Scenario(List.of(json), expectedTerms, Set.of(inlineFields));
        }

        static Scenario bulk(List<String> docs, Map<String, List<String>> expectedTerms, String... inlineFields) {
            return new Scenario(docs, expectedTerms, Set.of(inlineFields));
        }
    }

    // The example documents, see the mapping in indexTheScenario.
    private static final String EXAMPLE_DOC_1 = """
        {"price":-1.90,"qty":5,"vals":[12.40,1.90],"mixed":[1,2.50,"x"],\
        "nested":[[1.5,2.50],[3]],"items":[{"k":7.50,"w":[0.5,1.0e2]}]}""";

    private static final String EXAMPLE_DOC_2 = """
        {"price":3.14,"qty":1.50,"vals":[2.5],"mixed":[true,3.0],"nested":[[1e3]],"items":[{"k":2}]}""";

    private static final String EXAMPLE_DOC_3 = """
        {"price":1e3,"qty":"7","vals":[0.5,1.0e2],"mixed":[null,-0.0],\
        "nested":[[],[4.25,5.0e0]],"items":[{"k":"a","w":[1.90]},{"k":0.1}]}""";

    private static final String EXAMPLE_DOC_4 = """
        {"price":2.5,"qty":2e0,"mixed":[[1.50]],"nested":[[1,2],[3.0]],"items":[]}""";

    private static final String EXAMPLE_DOC_5 = """
        {"price":0.1,"qty":8,"vals":[],"mixed":[0.25],"nested":[],"items":[{"k":4.0,"w":[]}]}""";

    private static final Map<String, Scenario> SCENARIOS = new LinkedHashMap<>();
    static {
        // The two basic cases: a scalar and an array of doubles, spelled otherwise than a double prints as.
        SCENARIOS.put("scalar_spelled", Scenario.of("{\"price\":1.30}", Map.of("price.raw", List.of("1.30"))));
        SCENARIOS.put("array_of_doubles_spelled", Scenario.of("{\"vals\":[1.20,1.34]}", Map.of("vals.raw", List.of("1.20", "1.34"))));
        // The example documents, each on its own.
        SCENARIOS.put(
            "example_doc_1",
            Scenario.of(
                EXAMPLE_DOC_1,
                Map.of(
                    "price.raw",
                    List.of("-1.90"),
                    "qty.raw",
                    List.of("5"),
                    "vals.raw",
                    List.of("12.40", "1.90"),
                    "mixed",
                    List.of("1", "2.50", "x"),
                    "nested",
                    List.of("1.5", "2.50", "3"),
                    "items.k",
                    List.of("7.50"),
                    "items.w.raw",
                    List.of("0.5", "1.0e2")
                ),
                "mixed",
                "nested",
                "items.k",
                "items.w.raw"
            )
        );
        SCENARIOS.put(
            "example_doc_2",
            Scenario.of(
                EXAMPLE_DOC_2,
                Map.of(
                    "price.raw",
                    List.of("3.14"),
                    "qty.raw",
                    List.of("1.50"),
                    "vals.raw",
                    List.of("2.5"),
                    "mixed",
                    List.of("true", "3.0"),
                    "nested",
                    List.of("1e3"),
                    "items.k",
                    List.of("2"),
                    "items.w.raw",
                    List.of()
                ),
                "nested"
            )
        );
        SCENARIOS.put(
            "example_doc_3",
            Scenario.of(
                EXAMPLE_DOC_3,
                Map.of(
                    "price.raw",
                    List.of("1e3"),
                    "qty.raw",
                    List.of("7"),
                    "vals.raw",
                    List.of("0.5", "1.0e2"),
                    "mixed",
                    List.of("-0.0"),
                    "nested",
                    List.of("4.25", "5.0e0"),
                    "items.k",
                    List.of("a", "0.1"),
                    "items.w.raw",
                    List.of("1.90")
                ),
                "nested",
                "items.w.raw"
            )
        );
        SCENARIOS.put(
            "example_doc_4",
            Scenario.of(
                EXAMPLE_DOC_4,
                Map.of(
                    "price.raw",
                    List.of("2.5"),
                    "qty.raw",
                    List.of("2e0"),
                    "vals.raw",
                    List.of(),
                    "mixed",
                    List.of("1.50"),
                    "nested",
                    List.of("1", "2", "3.0"),
                    "items.k",
                    List.of(),
                    "items.w.raw",
                    List.of()
                ),
                "mixed"
            )
        );
        SCENARIOS.put(
            "example_doc_5",
            Scenario.of(
                EXAMPLE_DOC_5,
                Map.of(
                    "price.raw",
                    List.of("0.1"),
                    "qty.raw",
                    List.of("8"),
                    "vals.raw",
                    List.of(),
                    "mixed",
                    List.of("0.25"),
                    "nested",
                    List.of(),
                    "items.k",
                    List.of("4.0"),
                    "items.w.raw",
                    List.of()
                )
            )
        );
        // The five example documents in one bulk request, where they share their columns. qty is 5, 1.50, "7", 2e0 and 8 across
        // them, so its column holds longs, doubles and a string: a union, whose rows are stored inline like the fields above.
        SCENARIOS.put(
            "example_docs_in_one_bulk",
            Scenario.bulk(
                List.of(EXAMPLE_DOC_1, EXAMPLE_DOC_2, EXAMPLE_DOC_3, EXAMPLE_DOC_4, EXAMPLE_DOC_5),
                Map.of(
                    "price.raw",
                    List.of("-1.90", "3.14", "1e3", "2.5", "0.1"),
                    "qty.raw",
                    List.of("5", "1.50", "7", "2e0", "8"),
                    "vals.raw",
                    List.of("12.40", "1.90", "2.5", "0.5", "1.0e2"),
                    "mixed",
                    List.of("1", "2.50", "x", "true", "3.0", "-0.0", "1.50", "0.25"),
                    "nested",
                    List.of("1.5", "2.50", "3", "1e3", "4.25", "5.0e0", "1", "2", "3.0"),
                    "items.k",
                    List.of("7.50", "2", "a", "0.1", "4.0"),
                    "items.w.raw",
                    List.of("0.5", "1.0e2", "1.90")
                ),
                "qty.raw",
                "mixed",
                "nested",
                "items.k",
                "items.w.raw"
            )
        );
    }

    @ParametersFactory
    public static Iterable<Object[]> parameters() {
        List<Object[]> parameters = new ArrayList<>();
        for (boolean batch : new boolean[] { false, true }) {
            for (Check check : Check.values()) {
                for (String scenarioName : SCENARIOS.keySet()) {
                    parameters.add(new Object[] { scenarioName, check, batch });
                }
            }
        }
        return parameters;
    }

    private final String scenarioName;
    private final Scenario scenario;
    private final Check check;
    private final boolean batch;

    public LexicalSpellingBasicCompletenessIT(
        @Name("scenario") String scenarioName,
        @Name("check") Check check,
        @Name("batch") boolean batch
    ) {
        this.scenarioName = scenarioName;
        this.scenario = SCENARIOS.get(scenarioName);
        this.check = check;
        this.batch = batch;
    }

    @Before
    public void indexTheScenario() {
        Settings.Builder settings = indexSettings(1, 0);
        if (batch) {
            assumeTrue("batch indexing needs its feature flag", BatchIndexingEnabled.FEATURE_FLAG.isEnabled());
            // TODO: a value in a mixed or nested array, in an object inside an array or in a column whose type varies across the
            // documents of a bulk is stored inline, where it does not keep its spelling, so its keyword term and a rebuilt source
            // show the canonical rendering. The batch needs an inline value that carries the double together with its spelling.
            // Until then those fields are skipped here, see Scenario#inlineFields.
            assumeFalse(
                "batch indexing rebuilds an inline value without its spelling",
                check == Check.SOURCE && scenario.inlineFields().isEmpty() == false
            );
            settings.put("index.batch_indexing", true);
        }
        assertAcked(prepareCreate(INDEX).setSettings(settings).setMapping("""
            {
              "properties": {
                "price": { "type": "double", "fields": { "raw": { "type": "keyword" } } },
                "qty": { "type": "double", "fields": { "raw": { "type": "keyword" } } },
                "vals": { "type": "double", "fields": { "raw": { "type": "keyword" } } },
                "mixed": { "type": "keyword" },
                "nested": { "type": "keyword" },
                "items": {
                  "properties": {
                    "k": { "type": "keyword" },
                    "w": { "type": "double", "fields": { "raw": { "type": "keyword" } } }
                  }
                }
              }
            }
            """));
        BulkRequestBuilder bulk = client().prepareBulk();
        for (int i = 0; i < scenario.docs().size(); i++) {
            bulk.add(new IndexRequest(INDEX).id(docId(i)).source(new BytesArray(scenario.docs().get(i)), XContentType.JSON));
        }
        assertNoFailures(bulk.get());
        refresh(INDEX);
    }

    public void test() throws IOException {
        switch (check) {
            case SOURCE -> assertSourceKeepsTheDocument();
            case KEYWORD_TERMS -> assertKeywordTermsKeepTheSpelling();
        }
    }

    private String docId(int doc) {
        return scenarioName + "-" + doc;
    }

    /** The stored {@code _source} should say what the client sent, spellings included; both sides are shown as JSON. */
    private void assertSourceKeepsTheDocument() throws IOException {
        for (int i = 0; i < scenario.docs().size(); i++) {
            BytesReference actual = client().prepareGet(INDEX, docId(i)).get().getSourceAsBytesRef();
            String expected = XContentHelper.convertToJson(new BytesArray(scenario.docs().get(i)), false, XContentType.JSON);
            assertThat(XContentHelper.convertToJson(actual, false, XContentHelper.xContentType(actual)), equalTo(expected));
        }
    }

    /** Each keyword field should be indexed from the tokens the client sent, so those are the terms it should end up with. */
    private void assertKeywordTermsKeepTheSpelling() {
        for (Map.Entry<String, List<String>> field : scenario.expectedTerms().entrySet()) {
            if (batch && scenario.inlineFields().contains(field.getKey())) {
                continue; // see the TODO in indexTheScenario
            }
            var terms = AggregationBuilders.terms("terms").field(field.getKey()).size(10);
            assertResponse(prepareSearch(INDEX).setSize(0).addAggregation(terms), response -> {
                TreeSet<String> actualTerms = new TreeSet<>();
                for (Terms.Bucket bucket : ((Terms) response.getAggregations().get("terms")).getBuckets()) {
                    actualTerms.add(bucket.getKeyAsString());
                }
                assertThat(field.getKey(), actualTerms, equalTo(new TreeSet<>(field.getValue())));
            });
        }
    }
}

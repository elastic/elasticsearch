/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.search.aggregations.metrics;

import org.apache.lucene.document.BinaryDocValuesField;
import org.apache.lucene.document.Field;
import org.apache.lucene.document.InetAddressPoint;
import org.apache.lucene.document.IntPoint;
import org.apache.lucene.document.NumericDocValuesField;
import org.apache.lucene.document.SortedDocValuesField;
import org.apache.lucene.document.SortedNumericDocValuesField;
import org.apache.lucene.document.SortedSetDocValuesField;
import org.apache.lucene.document.StringField;
import org.apache.lucene.index.IndexReader;
import org.apache.lucene.index.Term;
import org.apache.lucene.search.Collector;
import org.apache.lucene.search.CollectorManager;
import org.apache.lucene.search.FieldExistsQuery;
import org.apache.lucene.search.Query;
import org.apache.lucene.search.TermQuery;
import org.apache.lucene.tests.index.RandomIndexWriter;
import org.apache.lucene.util.BytesRef;
import org.elasticsearch.cluster.project.TestProjectResolvers;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.breaker.NoopCircuitBreaker;
import org.elasticsearch.common.geo.GeoPoint;
import org.elasticsearch.common.hash.MurmurHash3;
import org.elasticsearch.common.lucene.search.Queries;
import org.elasticsearch.common.network.InetAddresses;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.BigArrays;
import org.elasticsearch.core.CheckedConsumer;
import org.elasticsearch.core.Releasables;
import org.elasticsearch.index.IndexVersion;
import org.elasticsearch.index.fielddata.ScriptDocValues;
import org.elasticsearch.index.mapper.IndexType;
import org.elasticsearch.index.mapper.IpFieldMapper;
import org.elasticsearch.index.mapper.KeywordFieldMapper;
import org.elasticsearch.index.mapper.MappedFieldType;
import org.elasticsearch.index.mapper.MappingParserContext;
import org.elasticsearch.index.mapper.NumberFieldMapper;
import org.elasticsearch.index.mapper.RangeFieldMapper;
import org.elasticsearch.index.mapper.RangeType;
import org.elasticsearch.index.mapper.vectors.DenseVectorFieldMapper;
import org.elasticsearch.index.mapper.vectors.SparseVectorFieldMapper;
import org.elasticsearch.index.query.MatchAllQueryBuilder;
import org.elasticsearch.indices.breaker.AllCircuitBreakerStats;
import org.elasticsearch.indices.breaker.CircuitBreakerService;
import org.elasticsearch.indices.breaker.CircuitBreakerStats;
import org.elasticsearch.script.MockScriptEngine;
import org.elasticsearch.script.Script;
import org.elasticsearch.script.ScriptEngine;
import org.elasticsearch.script.ScriptModule;
import org.elasticsearch.script.ScriptService;
import org.elasticsearch.script.ScriptType;
import org.elasticsearch.search.aggregations.AggregationBuilder;
import org.elasticsearch.search.aggregations.AggregationBuilders;
import org.elasticsearch.search.aggregations.Aggregator;
import org.elasticsearch.search.aggregations.AggregatorTestCase;
import org.elasticsearch.search.aggregations.InternalAggregation;
import org.elasticsearch.search.aggregations.bucket.SingleBucketAggregation;
import org.elasticsearch.search.aggregations.bucket.filter.FilterAggregationBuilder;
import org.elasticsearch.search.aggregations.bucket.filter.InternalFilter;
import org.elasticsearch.search.aggregations.bucket.terms.StringTerms;
import org.elasticsearch.search.aggregations.bucket.terms.Terms;
import org.elasticsearch.search.aggregations.bucket.terms.TermsAggregationBuilder;
import org.elasticsearch.search.aggregations.support.AggregationContext;
import org.elasticsearch.search.aggregations.support.AggregationInspectionHelper;
import org.elasticsearch.search.aggregations.support.CoreValuesSourceType;
import org.elasticsearch.search.aggregations.support.ValuesSourceType;

import java.io.IOException;
import java.net.InetAddress;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Consumer;
import java.util.function.Function;

import static java.util.Collections.emptyMap;
import static java.util.Collections.singleton;
import static org.elasticsearch.test.InternalAggregationTestCase.DEFAULT_MAX_BUCKETS;
import static org.elasticsearch.test.MapMatcher.assertMap;
import static org.elasticsearch.test.MapMatcher.matchesMap;
import static org.hamcrest.Matchers.greaterThanOrEqualTo;
import static org.hamcrest.Matchers.lessThan;

public class CardinalityAggregatorTests extends AggregatorTestCase {

    /** Script to extract the value from any field **/
    public static final String VALUE_SCRIPT = "_value";

    /** Script that always returns null regardless of the input value **/
    public static final String NULL_RETURNING_VALUE_SCRIPT = "null_returning_value_script";

    /** Script that returns null for the value "skip", otherwise passes the value through **/
    public static final String PARTIAL_NULL_RETURNING_VALUE_SCRIPT = "partial_null_returning_value_script";

    /** Script to extract the single string value of the 'str_value' field **/
    public static final String STRING_VALUE_SCRIPT = "doc['str_value'].value";

    /** Script to extract a collection of string values from the 'str_values' field **/
    public static final String STRING_VALUES_SCRIPT = "doc['str_values']";

    /** Script to extract a single numeric value from the 'number' field **/
    public static final String NUMERIC_VALUE_SCRIPT = "doc['number'].value";

    /** Script to extract a collection of numeric values from the 'numbers' field **/
    public static final String NUMERIC_VALUES_SCRIPT = "doc['numbers']";

    @Override
    protected ScriptService getMockScriptService() {
        final Map<String, Function<Map<String, Object>, Object>> scripts = new HashMap<>();

        scripts.put(VALUE_SCRIPT, vars -> vars.get("_value"));

        scripts.put(NULL_RETURNING_VALUE_SCRIPT, vars -> null);

        scripts.put(PARTIAL_NULL_RETURNING_VALUE_SCRIPT, vars -> {
            final Object value = vars.get("_value");
            return "skip".equals(value) ? null : value;
        });

        scripts.put(STRING_VALUE_SCRIPT, vars -> {
            final Map<?, ?> doc = (Map<?, ?>) vars.get("doc");
            return doc.get("str_value");
        });

        scripts.put(STRING_VALUES_SCRIPT, vars -> {
            final Map<?, ?> doc = (Map<?, ?>) vars.get("doc");
            final ScriptDocValues.Strings strValues = (ScriptDocValues.Strings) doc.get("str_values");
            return strValues;
        });

        scripts.put(NUMERIC_VALUE_SCRIPT, vars -> {
            final Map<?, ?> doc = (Map<?, ?>) vars.get("doc");
            return doc.get("number");
        });

        scripts.put(NUMERIC_VALUES_SCRIPT, vars -> {
            final Map<?, ?> doc = (Map<?, ?>) vars.get("doc");
            return (ScriptDocValues<?>) doc.get("numbers");
        });

        MockScriptEngine scriptEngine = new MockScriptEngine(
            MockScriptEngine.NAME,
            scripts,
            Collections.emptyMap(),
            Collections.emptyMap()
        );
        Map<String, ScriptEngine> engines = Collections.singletonMap(scriptEngine.getType(), scriptEngine);

        return new ScriptService(
            Settings.EMPTY,
            engines,
            ScriptModule.CORE_CONTEXTS,
            () -> 1L,
            TestProjectResolvers.singleProject(randomProjectIdOrDefault())
        );
    }

    @Override
    protected List<ValuesSourceType> getSupportedValuesSourceTypes() {
        return CoreValuesSourceType.ALL_CORE;
    }

    @Override
    protected AggregationBuilder createAggBuilderForTypeTest(MappedFieldType fieldType, String fieldName) {
        return new CardinalityAggregationBuilder("cardinality").field(fieldName);
    }

    public void testNoDocs() throws IOException {
        testAggregation(Queries.ALL_DOCS_INSTANCE, iw -> {
            // Intentionally not writing any docs
        }, card -> {
            assertEquals(0.0, card.getValue(), 0);
            assertFalse(AggregationInspectionHelper.hasValue(card));
        });
    }

    public void testRangeFieldValues() throws IOException {
        RangeType rangeType = RangeType.DOUBLE;
        final RangeFieldMapper.Range range1 = new RangeFieldMapper.Range(rangeType, 1.0D, 5.0D, true, true);
        final RangeFieldMapper.Range range2 = new RangeFieldMapper.Range(rangeType, 6.0D, 10.0D, true, true);
        final String fieldName = "rangeField";
        MappedFieldType fieldType = new RangeFieldMapper.RangeFieldType(fieldName, rangeType);
        final CardinalityAggregationBuilder aggregationBuilder = new CardinalityAggregationBuilder("_name").field(fieldName);
        testAggregation(aggregationBuilder, Queries.ALL_DOCS_INSTANCE, iw -> {
            iw.addDocument(singleton(new BinaryDocValuesField(fieldName, rangeType.encodeRanges(singleton(range1)))));
            iw.addDocument(singleton(new BinaryDocValuesField(fieldName, rangeType.encodeRanges(singleton(range1)))));
            iw.addDocument(singleton(new BinaryDocValuesField(fieldName, rangeType.encodeRanges(singleton(range2)))));
            iw.addDocument(singleton(new BinaryDocValuesField(fieldName, rangeType.encodeRanges(Set.of(range1, range2)))));
        }, card -> {
            assertEquals(3.0, card.getValue(), 0);
            assertTrue(AggregationInspectionHelper.hasValue(card));
        }, fieldType);
    }

    public void testLongRangeCardinalityIgnoresArrayOrder() throws IOException {
        assertRangeCardinalityIgnoresArrayOrder(RangeType.LONG, 1L, 5L, 10L, 20L);
    }

    public void testIntegerRangeCardinalityIgnoresArrayOrder() throws IOException {
        assertRangeCardinalityIgnoresArrayOrder(RangeType.INTEGER, 1, 5, 10, 20);
    }

    public void testFloatRangeCardinalityIgnoresArrayOrder() throws IOException {
        assertRangeCardinalityIgnoresArrayOrder(RangeType.FLOAT, 1.5f, 5f, 10f, 20.5f);
    }

    public void testDoubleRangeCardinalityIgnoresArrayOrder() throws IOException {
        assertRangeCardinalityIgnoresArrayOrder(RangeType.DOUBLE, 1.5d, 5d, 10d, 20.5d);
    }

    public void testDateRangeCardinalityIgnoresArrayOrder() throws IOException {
        assertRangeCardinalityIgnoresArrayOrder(RangeType.DATE, 1_000L, 5_000L, 10_000L, 20_000L);
    }

    public void testIpRangeCardinalityIgnoresArrayOrder() throws IOException {
        assertRangeCardinalityIgnoresArrayOrder(
            RangeType.IP,
            InetAddresses.forString("192.168.0.1"),
            InetAddresses.forString("192.168.0.5"),
            InetAddresses.forString("10.0.0.1"),
            InetAddresses.forString("10.0.0.20")
        );
    }

    /**
     * Indices that sort and deduplicate ranges still store {@code ip_range} ranges in hash set order, which can differ between
     * documents, and between indices, holding the same ranges.
     */
    public void testIpRangeCardinalityIgnoresHashSetOrder() throws IOException {
        final String fieldName = "rangeField";
        RangeType rangeType = RangeType.IP;
        RangeFieldMapper.Range a = new RangeFieldMapper.Range(
            rangeType,
            InetAddresses.forString("192.168.0.1"),
            InetAddresses.forString("192.168.0.5"),
            true,
            true
        );
        RangeFieldMapper.Range b = new RangeFieldMapper.Range(
            rangeType,
            InetAddresses.forString("10.0.0.1"),
            InetAddresses.forString("10.0.0.20"),
            true,
            true
        );
        CardinalityAggregationBuilder aggregationBuilder = new CardinalityAggregationBuilder("_name").field(fieldName);
        testAggregation(aggregationBuilder, Queries.ALL_DOCS_INSTANCE, iw -> {
            iw.addDocument(singleton(new BinaryDocValuesField(fieldName, rangeType.encodeRangesInOrder(List.of(a, b)))));
            iw.addDocument(singleton(new BinaryDocValuesField(fieldName, rangeType.encodeRangesInOrder(List.of(b, a)))));
        }, card -> assertEquals(1.0, card.getValue(), 0), rangeFieldType(fieldName, rangeType, false));
    }

    /**
     * A strict columnar index stores each document's ranges in source order with duplicates, and other indices sort and deduplicate
     * them. {@code [a, b]}, {@code [b, a]}, {@code [a, a]} and {@code [a]} hold two distinct sets of ranges either way.
     */
    private void assertRangeCardinalityIgnoresArrayOrder(RangeType rangeType, Object aFrom, Object aTo, Object bFrom, Object bTo)
        throws IOException {
        final String fieldName = "rangeField";
        RangeFieldMapper.Range a = new RangeFieldMapper.Range(rangeType, aFrom, aTo, true, true);
        RangeFieldMapper.Range b = new RangeFieldMapper.Range(rangeType, bFrom, bTo, true, true);
        List<List<RangeFieldMapper.Range>> docs = List.of(List.of(a, b), List.of(b, a), List.of(a, a), List.of(a));
        CardinalityAggregationBuilder aggregationBuilder = new CardinalityAggregationBuilder("_name").field(fieldName);

        // An index created before strict columnar indices kept array order.
        testAggregation(aggregationBuilder, Queries.ALL_DOCS_INSTANCE, iw -> {
            for (List<RangeFieldMapper.Range> doc : docs) {
                iw.addDocument(singleton(new BinaryDocValuesField(fieldName, rangeType.encodeRanges(new HashSet<>(doc)))));
            }
        }, card -> assertEquals(2.0, card.getValue(), 0), rangeFieldType(fieldName, rangeType, false));

        testAggregation(aggregationBuilder, Queries.ALL_DOCS_INSTANCE, iw -> {
            for (List<RangeFieldMapper.Range> doc : docs) {
                iw.addDocument(singleton(new BinaryDocValuesField(fieldName, rangeType.encodeRangesInOrder(doc))));
            }
        }, card -> assertEquals(2.0, card.getValue(), 0), rangeFieldType(fieldName, rangeType, true));
    }

    private static MappedFieldType rangeFieldType(String fieldName, RangeType rangeType, boolean keepArrayOrder) {
        IndexType indexType = IndexType.points(true, true);
        if (rangeType == RangeType.DATE) {
            return new RangeFieldMapper.RangeFieldType(
                fieldName,
                indexType,
                false,
                RangeFieldMapper.Defaults.DATE_FORMATTER,
                false,
                keepArrayOrder,
                Map.of()
            );
        }
        return new RangeFieldMapper.RangeFieldType(fieldName, rangeType, indexType, false, false, keepArrayOrder, Map.of());
    }

    public void testNoMatchingField() throws IOException {
        testAggregation(Queries.ALL_DOCS_INSTANCE, iw -> {
            iw.addDocument(singleton(new SortedNumericDocValuesField("wrong_number", 7)));
            iw.addDocument(singleton(new SortedNumericDocValuesField("wrong_number", 1)));
        }, card -> {
            assertEquals(0.0, card.getValue(), 0);
            assertFalse(AggregationInspectionHelper.hasValue(card));
        });
    }

    public void testSomeMatchesSortedNumericDocValues() throws IOException {
        testAggregation(new FieldExistsQuery("number"), iw -> {
            iw.addDocument(singleton(new SortedNumericDocValuesField("number", 7)));
            iw.addDocument(singleton(new SortedNumericDocValuesField("number", 1)));
        }, card -> {
            assertEquals(2, card.getValue(), 0);
            assertTrue(AggregationInspectionHelper.hasValue(card));
        });
    }

    public void testSomeMatchesNumericDocValues() throws IOException {
        testAggregation(new FieldExistsQuery("number"), iw -> {
            iw.addDocument(singleton(new NumericDocValuesField("number", 7)));
            iw.addDocument(singleton(new NumericDocValuesField("number", 1)));
        }, card -> {
            assertEquals(2, card.getValue(), 0);
            assertTrue(AggregationInspectionHelper.hasValue(card));
        });
    }

    public void testQueryFiltering() throws IOException {
        testAggregation(IntPoint.newRangeQuery("number", 0, 5), iw -> {
            iw.addDocument(List.of(new IntPoint("number", 7), new SortedNumericDocValuesField("number", 7)));
            iw.addDocument(List.of(new IntPoint("number", 1), new SortedNumericDocValuesField("number", 1)));
        }, card -> {
            assertEquals(1, card.getValue(), 0);
            assertTrue(AggregationInspectionHelper.hasValue(card));
        });
    }

    public void testQueryFiltersAll() throws IOException {
        testAggregation(IntPoint.newRangeQuery("number", -1, 0), iw -> {
            iw.addDocument(List.of(new IntPoint("number", 7), new SortedNumericDocValuesField("number", 7)));
            iw.addDocument(List.of(new IntPoint("number", 1), new SortedNumericDocValuesField("number", 1)));
        }, card -> {
            assertEquals(0.0, card.getValue(), 0);
            assertFalse(AggregationInspectionHelper.hasValue(card));
        });
    }

    public void testVectorValueThrows() {
        final CardinalityAggregationBuilder aggregationBuilder = new CardinalityAggregationBuilder("card_agg_name").field("vector_value");
        final MappedFieldType mappedFieldTypes;
        final MappingParserContext mappingParserContext = createMappingParserContext(createIndexSettings());

        boolean isDense = randomBoolean();
        if (isDense) {
            mappedFieldTypes = new DenseVectorFieldMapper.DenseVectorFieldType(
                "vector_value",
                IndexVersion.current(),
                DenseVectorFieldMapper.ElementType.FLOAT,
                64,
                true,
                DenseVectorFieldMapper.VectorSimilarity.COSINE,
                DenseVectorFieldMapper.VectorIndexType.FLAT.parseIndexOptions("vector_value", new HashMap<>(), mappingParserContext, false),
                new HashMap<>(),
                false
            );
        } else {
            mappedFieldTypes = new SparseVectorFieldMapper.SparseVectorFieldType(
                IndexVersion.current(),
                "vector_value",
                false,
                new HashMap<>()
            );
        }

        IllegalArgumentException exception = assertThrows(
            IllegalArgumentException.class,
            () -> testAggregation(aggregationBuilder, Queries.ALL_DOCS_INSTANCE, iw -> {
                iw.addDocument(singleton(new SortedDocValuesField("vector_value", new BytesRef("one"))));
                iw.addDocument(singleton(new SortedDocValuesField("unrelatedField", new BytesRef("two"))));
                iw.addDocument(singleton(new SortedDocValuesField("str_value", new BytesRef("three"))));
                iw.addDocument(singleton(new SortedDocValuesField("str_value", new BytesRef("one"))));
            }, card -> {
                assertEquals(2, card.getValue(), 0);
                assertTrue(AggregationInspectionHelper.hasValue(card));
            }, mappedFieldTypes)
        );

        if (isDense) {
            assertEquals("Cardinality aggregation [card_agg_name] does not support vector fields", exception.getMessage());
        } else {
            assertEquals("[sparse_vector] fields do not support sorting, scripting or aggregating", exception.getMessage());
        }
    }

    public void testSingleValuedString() throws IOException {
        final CardinalityAggregationBuilder aggregationBuilder = new CardinalityAggregationBuilder("name").field("str_value");
        final MappedFieldType mappedFieldTypes = new KeywordFieldMapper.KeywordFieldType("str_value");

        testAggregation(aggregationBuilder, Queries.ALL_DOCS_INSTANCE, iw -> {
            iw.addDocument(singleton(new SortedDocValuesField("str_value", new BytesRef("one"))));
            iw.addDocument(singleton(new SortedDocValuesField("unrelatedField", new BytesRef("two"))));
            iw.addDocument(singleton(new SortedDocValuesField("str_value", new BytesRef("three"))));
            iw.addDocument(singleton(new SortedDocValuesField("str_value", new BytesRef("one"))));
        }, card -> {
            assertEquals(2, card.getValue(), 0);
            assertTrue(AggregationInspectionHelper.hasValue(card));
        }, mappedFieldTypes);
    }

    public void testIndexedSingleValuedString() throws IOException {
        // Indexing enables dynamic pruning optimizations
        final CardinalityAggregationBuilder aggregationBuilder = new CardinalityAggregationBuilder("name").field("str_value");
        final MappedFieldType mappedFieldTypes = new KeywordFieldMapper.KeywordFieldType("str_value");

        CheckedConsumer<RandomIndexWriter, IOException> buildIndex = iw -> {
            iw.addDocument(
                Arrays.asList(
                    new StringField("str_value", "one", Field.Store.NO),
                    new SortedDocValuesField("str_value", new BytesRef("one"))
                )
            );
            iw.addDocument(
                Arrays.asList(
                    new StringField("unrelatedField", "two", Field.Store.NO),
                    new SortedDocValuesField("unrelatedField", new BytesRef("two"))
                )
            );
            iw.addDocument(
                Arrays.asList(
                    new StringField("str_value", "three", Field.Store.NO),
                    new SortedDocValuesField("str_value", new BytesRef("three"))
                )
            );
            iw.addDocument(
                Arrays.asList(
                    new StringField("str_value", "one", Field.Store.NO),
                    new SortedDocValuesField("str_value", new BytesRef("one"))
                )
            );
        };

        testAggregation(aggregationBuilder, Queries.ALL_DOCS_INSTANCE, buildIndex, card -> {
            assertEquals(2, card.getValue(), 0);
            assertTrue(AggregationInspectionHelper.hasValue(card));
        }, mappedFieldTypes);

        // Enforce auto-detection of the execution mode
        aggregationBuilder.executionHint(null);
        debugTestCase(
            aggregationBuilder,
            Queries.ALL_DOCS_INSTANCE,
            buildIndex,
            (InternalCardinality card, Class<? extends Aggregator> impl, Map<String, Map<String, Object>> debug) -> {
                assertEquals(2, card.getValue(), 0);
                assertEquals(GlobalOrdCardinalityAggregator.class, impl);
                assertMap(
                    debug,
                    matchesMap().entry(
                        "name",
                        matchesMap().entry("dynamic_pruning_used", greaterThanOrEqualTo(1))
                            .entry("dynamic_pruning_attempted", greaterThanOrEqualTo(1))
                            .entry("skipped_due_to_no_data", 0)
                            .entry("brute_force_used", 0)
                    )
                );
            },
            mappedFieldTypes
        );
    }

    public void testGlobalOrdinals() throws IOException {
        // aggregation with minimum precision so we don't need to generate too many distinct values
        final CardinalityAggregationBuilder aggregationBuilder = new CardinalityAggregationBuilder("name").field("str_value")
            .precisionThreshold(1);
        final MappedFieldType mappedFieldTypes = new KeywordFieldMapper.KeywordFieldType("str_value");

        // range big enough that will force force promotion to HHL the time to time
        final BytesRef[] differentValues = new BytesRef[randomIntBetween(10, 30)];
        for (int i = 0; i < differentValues.length; i++) {
            differentValues[i] = new BytesRef(randomAlphaOfLength(8));
        }
        // large number of documents to force global ordinals
        final int numDocs = randomIntBetween(1000, 10000);
        final HyperLogLogPlusPlus hll = new HyperLogLogPlusPlus(HyperLogLogPlusPlus.MIN_PRECISION, BigArrays.NON_RECYCLING_INSTANCE, 1);
        final MurmurHash3.Hash128 hash = new MurmurHash3.Hash128();
        final CheckedConsumer<RandomIndexWriter, IOException> buildIndex = iw -> {
            for (int i = 0; i < numDocs; i++) {
                final BytesRef value = differentValues[i % differentValues.length];
                MurmurHash3.hash128(value.bytes, value.offset, value.length, 0, hash);
                hll.collect(0, hash.h1);
                iw.addDocument(List.of(new SortedDocValuesField("str_value", value)));
            }
        };

        testAggregation(aggregationBuilder, Queries.ALL_DOCS_INSTANCE, buildIndex, card -> {
            assertEquals(hll.cardinality(0), card.getValue(), 0);
            assertTrue(AggregationInspectionHelper.hasValue(card));
        }, mappedFieldTypes);
    }

    public void testIndexedSingleValuedIP() throws IOException {
        // IP addresses are interesting to test because they use sorted doc values like keywords, but index data using points rather than an
        // inverted index, so this triggers a different code path to disable dynamic pruning
        final CardinalityAggregationBuilder aggregationBuilder = new CardinalityAggregationBuilder("name").field("ip_value");
        final MappedFieldType mappedFieldTypes = new IpFieldMapper.IpFieldType("ip_value");

        CheckedConsumer<RandomIndexWriter, IOException> buildIndex = iw -> {
            InetAddress value = InetAddresses.forString("::1");
            byte[] encodedValue = InetAddressPoint.encode(value);
            iw.addDocument(
                Arrays.asList(new InetAddressPoint("ip_value", value), new SortedDocValuesField("ip_value", new BytesRef(encodedValue)))
            );
            value = InetAddresses.forString("192.168.0.1");
            encodedValue = InetAddressPoint.encode(value);
            iw.addDocument(
                Arrays.asList(new InetAddressPoint("ip_value", value), new SortedDocValuesField("ip_value", new BytesRef(encodedValue)))
            );
            value = InetAddresses.forString("::1");
            encodedValue = InetAddressPoint.encode(value);
            iw.addDocument(
                Arrays.asList(new InetAddressPoint("ip_value", value), new SortedDocValuesField("ip_value", new BytesRef(encodedValue)))
            );
        };

        testAggregation(aggregationBuilder, Queries.ALL_DOCS_INSTANCE, buildIndex, card -> {
            assertEquals(2, card.getValue(), 0);
            assertTrue(AggregationInspectionHelper.hasValue(card));
        }, mappedFieldTypes);

        // Enforce auto-detection of the execution mode
        aggregationBuilder.executionHint(null);
        debugTestCase(
            aggregationBuilder,
            Queries.ALL_DOCS_INSTANCE,
            buildIndex,
            (InternalCardinality card, Class<? extends Aggregator> impl, Map<String, Map<String, Object>> debug) -> {
                assertEquals(2, card.getValue(), 0);
                assertEquals(GlobalOrdCardinalityAggregator.class, impl);
                assertMap(
                    debug,
                    matchesMap().entry(
                        "name",
                        matchesMap().entry("dynamic_pruning_used", 0)
                            .entry("dynamic_pruning_attempted", 0)
                            .entry("skipped_due_to_no_data", 0)
                            .entry("brute_force_used", greaterThanOrEqualTo(1))
                    )
                );
            },
            mappedFieldTypes
        );
    }

    public void testSingleValuedStringValueScript() throws IOException {
        final CardinalityAggregationBuilder aggregationBuilder = new CardinalityAggregationBuilder("name").field("str_value")
            .script(new Script(ScriptType.INLINE, MockScriptEngine.NAME, "_value", emptyMap()));
        final MappedFieldType mappedFieldTypes = new KeywordFieldMapper.KeywordFieldType("str_value");

        testAggregation(aggregationBuilder, Queries.ALL_DOCS_INSTANCE, iw -> {
            iw.addDocument(singleton(new SortedDocValuesField("str_value", new BytesRef("one"))));
            iw.addDocument(singleton(new SortedDocValuesField("unrelatedField", new BytesRef("two"))));
            iw.addDocument(singleton(new SortedDocValuesField("str_value", new BytesRef("three"))));
            iw.addDocument(singleton(new SortedDocValuesField("str_value", new BytesRef("one"))));
        }, card -> {
            assertEquals(2, card.getValue(), 0);
            assertTrue(AggregationInspectionHelper.hasValue(card));
        }, mappedFieldTypes);
    }

    public void testSingleValuedStringValueScriptReturningNull() throws IOException {
        // Regression test: value script returning null must not cause NPE (GitHub #136639).
        // Null results are skipped regardless of what the field value is.
        final CardinalityAggregationBuilder aggregationBuilder = new CardinalityAggregationBuilder("name").field("str_value")
            .script(new Script(ScriptType.INLINE, MockScriptEngine.NAME, NULL_RETURNING_VALUE_SCRIPT, emptyMap()));
        final MappedFieldType mappedFieldTypes = new KeywordFieldMapper.KeywordFieldType("str_value");

        testAggregation(aggregationBuilder, Queries.ALL_DOCS_INSTANCE, iw -> {
            iw.addDocument(singleton(new SortedDocValuesField("str_value", new BytesRef("one"))));
            iw.addDocument(singleton(new SortedDocValuesField("str_value", new BytesRef("two"))));
            iw.addDocument(singleton(new SortedDocValuesField("str_value", new BytesRef("three"))));
        }, card -> {
            assertEquals(0, card.getValue(), 0); // all null → all skipped
            assertFalse(AggregationInspectionHelper.hasValue(card));
        }, mappedFieldTypes);
    }

    public void testMultiValuedStringValueScriptSomeNullValues() throws IOException {
        // Regression test for GitHub #136639: within a single multi-valued document, the value
        // script can return null for some values and non-null for others. This exercises the
        // compaction logic in ValuesSource.Bytes.WithScript.BytesValues#advanceExact, where the
        // number of retained (non-null) values is smaller than the number of raw doc values.
        final CardinalityAggregationBuilder aggregationBuilder = new CardinalityAggregationBuilder("name").field("str_values")
            .script(new Script(ScriptType.INLINE, MockScriptEngine.NAME, PARTIAL_NULL_RETURNING_VALUE_SCRIPT, emptyMap()));
        final MappedFieldType mappedFieldTypes = new KeywordFieldMapper.KeywordFieldType("str_values");

        testAggregation(aggregationBuilder, Queries.ALL_DOCS_INSTANCE, iw -> {
            // Mixed doc: "skip" -> null, "one" and "two" survive (partial compaction, j < i)
            iw.addDocument(
                List.of(
                    new SortedSetDocValuesField("str_values", new BytesRef("one")),
                    new SortedSetDocValuesField("str_values", new BytesRef("skip")),
                    new SortedSetDocValuesField("str_values", new BytesRef("two"))
                )
            );
            // Mixed doc: "skip" -> null, "three" survives
            iw.addDocument(
                List.of(
                    new SortedSetDocValuesField("str_values", new BytesRef("skip")),
                    new SortedSetDocValuesField("str_values", new BytesRef("three"))
                )
            );
            // All null doc: every value maps to null, count becomes 0
            iw.addDocument(
                List.of(
                    new SortedSetDocValuesField("str_values", new BytesRef("skip")),
                    new SortedSetDocValuesField("str_values", new BytesRef("skip"))
                )
            );
            // No nulls doc: full compaction is a no-op (j == i)
            iw.addDocument(
                List.of(
                    new SortedSetDocValuesField("str_values", new BytesRef("one")),
                    new SortedSetDocValuesField("str_values", new BytesRef("four"))
                )
            );
        }, card -> {
            assertEquals(4, card.getValue(), 0); // "one", "two", "three", "four"
            assertTrue(AggregationInspectionHelper.hasValue(card));
        }, mappedFieldTypes);
    }

    public void testSingleValuedStringScript() throws IOException {
        final CardinalityAggregationBuilder aggregationBuilder = new CardinalityAggregationBuilder("name").script(
            new Script(ScriptType.INLINE, MockScriptEngine.NAME, "doc['str_value'].value", emptyMap())
        );
        final MappedFieldType mappedFieldTypes = new KeywordFieldMapper.KeywordFieldType("str_value");

        testAggregation(aggregationBuilder, Queries.ALL_DOCS_INSTANCE, iw -> {
            iw.addDocument(singleton(new SortedDocValuesField("str_value", new BytesRef("one"))));
            iw.addDocument(singleton(new SortedDocValuesField("unrelatedField", new BytesRef("two"))));
            iw.addDocument(singleton(new SortedDocValuesField("str_value", new BytesRef("three"))));
            iw.addDocument(singleton(new SortedDocValuesField("str_value", new BytesRef("one"))));
        }, card -> {
            assertEquals(2, card.getValue(), 0);
            assertTrue(AggregationInspectionHelper.hasValue(card));
        }, mappedFieldTypes);
    }

    public void testMultiValuedStringScript() throws IOException {
        final CardinalityAggregationBuilder aggregationBuilder = new CardinalityAggregationBuilder("name").script(
            new Script(ScriptType.INLINE, MockScriptEngine.NAME, "doc['str_values']", emptyMap())
        );
        final MappedFieldType mappedFieldTypes = new KeywordFieldMapper.KeywordFieldType("str_values");

        testAggregation(aggregationBuilder, Queries.ALL_DOCS_INSTANCE, iw -> {
            iw.addDocument(
                List.of(
                    new SortedSetDocValuesField("str_values", new BytesRef("one")),
                    new SortedSetDocValuesField("str_values", new BytesRef("two"))
                )
            );
            iw.addDocument(
                List.of(
                    new SortedSetDocValuesField("unrelatedField", new BytesRef("two")),
                    new SortedSetDocValuesField("unrelatedField", new BytesRef("three"))
                )
            );
            iw.addDocument(
                List.of(
                    new SortedSetDocValuesField("str_values", new BytesRef("two")),
                    new SortedSetDocValuesField("str_values", new BytesRef("three"))
                )
            );
            iw.addDocument(
                List.of(
                    new SortedSetDocValuesField("str_values", new BytesRef("one")),
                    new SortedSetDocValuesField("str_values", new BytesRef("three"))
                )
            );
            iw.addDocument(
                List.of(
                    new SortedSetDocValuesField("str_values", new BytesRef("one")),
                    new SortedSetDocValuesField("str_values", new BytesRef("three"))
                )
            );
        }, card -> {
            assertEquals(3, card.getValue(), 0);
            assertTrue(AggregationInspectionHelper.hasValue(card));
        }, mappedFieldTypes);
    }

    public void testMultiValuedStringValueScript() throws IOException {
        final CardinalityAggregationBuilder aggregationBuilder = new CardinalityAggregationBuilder("name").field("str_values")
            .script(new Script(ScriptType.INLINE, MockScriptEngine.NAME, "_value", emptyMap()));
        final MappedFieldType mappedFieldTypes = new KeywordFieldMapper.KeywordFieldType("str_values");

        testAggregation(aggregationBuilder, Queries.ALL_DOCS_INSTANCE, iw -> {
            iw.addDocument(
                List.of(
                    new SortedSetDocValuesField("str_values", new BytesRef("one")),
                    new SortedSetDocValuesField("str_values", new BytesRef("two"))
                )
            );
            iw.addDocument(
                List.of(
                    new SortedSetDocValuesField("unrelatedField", new BytesRef("two")),
                    new SortedSetDocValuesField("unrelatedField", new BytesRef("three"))
                )
            );
            iw.addDocument(
                List.of(
                    new SortedSetDocValuesField("str_values", new BytesRef("two")),
                    new SortedSetDocValuesField("str_values", new BytesRef("three"))
                )
            );
            iw.addDocument(
                List.of(
                    new SortedSetDocValuesField("str_values", new BytesRef("one")),
                    new SortedSetDocValuesField("str_values", new BytesRef("three"))
                )
            );
            iw.addDocument(
                List.of(
                    new SortedSetDocValuesField("str_values", new BytesRef("one")),
                    new SortedSetDocValuesField("str_values", new BytesRef("three"))
                )
            );
        }, card -> {
            assertEquals(3, card.getValue(), 0);
            assertTrue(AggregationInspectionHelper.hasValue(card));
        }, mappedFieldTypes);
    }

    public void testMultiValuedString() throws IOException {
        final CardinalityAggregationBuilder aggregationBuilder = new CardinalityAggregationBuilder("name").field("str_values");
        final MappedFieldType mappedFieldTypes = new KeywordFieldMapper.KeywordFieldType("str_values");

        testAggregation(aggregationBuilder, Queries.ALL_DOCS_INSTANCE, iw -> {
            iw.addDocument(
                List.of(
                    new SortedSetDocValuesField("str_values", new BytesRef("one")),
                    new SortedSetDocValuesField("str_values", new BytesRef("two"))
                )
            );
            iw.addDocument(
                List.of(
                    new SortedSetDocValuesField("str_values", new BytesRef("one")),
                    new SortedSetDocValuesField("str_values", new BytesRef("three"))
                )
            );
            iw.addDocument(
                List.of(
                    new SortedSetDocValuesField("str_values", new BytesRef("three")),
                    new SortedSetDocValuesField("str_values", new BytesRef("two"))
                )
            );
            iw.addDocument(
                List.of(
                    new SortedSetDocValuesField("str_values", new BytesRef("three")),
                    new SortedSetDocValuesField("str_values", new BytesRef("two"))
                )
            );
            iw.addDocument(
                List.of(
                    new SortedSetDocValuesField("str_values", new BytesRef("two")),
                    new SortedSetDocValuesField("str_values", new BytesRef("three"))
                )
            );
        }, card -> {
            assertEquals(3, card.getValue(), 0);
            assertTrue(AggregationInspectionHelper.hasValue(card));
        }, mappedFieldTypes);
    }

    public void testIndexedMultiValuedString() throws IOException {
        // Indexing enables dynamic pruning optimizations
        final CardinalityAggregationBuilder aggregationBuilder = new CardinalityAggregationBuilder("name").field("str_values");
        final MappedFieldType mappedFieldTypes = new KeywordFieldMapper.KeywordFieldType("str_values");

        CheckedConsumer<RandomIndexWriter, IOException> buildIndex = iw -> {
            iw.addDocument(
                List.of(
                    new StringField("str_values", "one", Field.Store.NO),
                    new SortedSetDocValuesField("str_values", new BytesRef("one")),
                    new StringField("str_values", "two", Field.Store.NO),
                    new SortedSetDocValuesField("str_values", new BytesRef("two"))
                )
            );
            iw.addDocument(
                List.of(
                    new StringField("str_values", "one", Field.Store.NO),
                    new SortedSetDocValuesField("str_values", new BytesRef("one")),
                    new StringField("str_values", "three", Field.Store.NO),
                    new SortedSetDocValuesField("str_values", new BytesRef("three"))
                )
            );
            iw.addDocument(
                List.of(
                    new StringField("str_values", "three", Field.Store.NO),
                    new SortedSetDocValuesField("str_values", new BytesRef("three")),
                    new StringField("str_values", "two", Field.Store.NO),
                    new SortedSetDocValuesField("str_values", new BytesRef("two"))
                )
            );
            iw.addDocument(
                List.of(
                    new StringField("str_values", "three", Field.Store.NO),
                    new SortedSetDocValuesField("str_values", new BytesRef("three")),
                    new StringField("str_values", "two", Field.Store.NO),
                    new SortedSetDocValuesField("str_values", new BytesRef("two"))
                )
            );
            iw.addDocument(
                List.of(
                    new StringField("str_values", "two", Field.Store.NO),
                    new SortedSetDocValuesField("str_values", new BytesRef("two")),
                    new StringField("str_values", "three", Field.Store.NO),
                    new SortedSetDocValuesField("str_values", new BytesRef("three"))
                )
            );
        };

        testAggregation(aggregationBuilder, Queries.ALL_DOCS_INSTANCE, buildIndex, card -> {
            assertEquals(3, card.getValue(), 0);
            assertTrue(AggregationInspectionHelper.hasValue(card));
        }, mappedFieldTypes);

        // Enforce auto-detection of the execution mode
        aggregationBuilder.executionHint(null);
        debugTestCase(
            aggregationBuilder,
            Queries.ALL_DOCS_INSTANCE,
            buildIndex,
            (InternalCardinality card, Class<? extends Aggregator> impl, Map<String, Map<String, Object>> debug) -> {
                assertEquals(3, card.getValue(), 0);
                assertEquals(GlobalOrdCardinalityAggregator.class, impl);
                assertMap(
                    debug,
                    matchesMap().entry(
                        "name",
                        matchesMap().entry("dynamic_pruning_used", greaterThanOrEqualTo(1))
                            .entry("dynamic_pruning_attempted", greaterThanOrEqualTo(1))
                            .entry("skipped_due_to_no_data", 0)
                            .entry("brute_force_used", 0)
                    )
                );
            },
            mappedFieldTypes
        );
    }

    public void testIndexedAllDifferentValues() throws IOException {
        // Indexing enables testing of ordinal values
        final CardinalityAggregationBuilder aggregationBuilder = new CardinalityAggregationBuilder("name").field("str_values");
        final MappedFieldType mappedFieldTypes = new KeywordFieldMapper.KeywordFieldType("str_values");
        int docs = randomIntBetween(50, 100);
        CheckedConsumer<RandomIndexWriter, IOException> buildIndex = iw -> {

            for (int i = 0; i < docs; i++) {
                iw.addDocument(
                    List.of(
                        new StringField("str_values", "" + i, Field.Store.NO),
                        new SortedSetDocValuesField("str_values", new BytesRef("" + i))
                    )
                );
                if (rarely()) {
                    iw.commit();
                }
            }
        };

        testAggregation(aggregationBuilder, Queries.ALL_DOCS_INSTANCE, buildIndex, card -> {
            assertEquals(docs, card.getValue());
            assertTrue(AggregationInspectionHelper.hasValue(card));
        }, mappedFieldTypes);
    }

    public void testUnmappedMissingString() throws IOException {
        CardinalityAggregationBuilder aggregationBuilder = new CardinalityAggregationBuilder("name").field("number").missing("🍌🍌🍌");

        testAggregation(aggregationBuilder, Queries.ALL_DOCS_INSTANCE, iw -> {
            iw.addDocument(singleton(new NumericDocValuesField("unrelatedField", 7)));
            iw.addDocument(singleton(new NumericDocValuesField("unrelatedField", 8)));
            iw.addDocument(singleton(new NumericDocValuesField("unrelatedField", 9)));
        }, card -> {
            assertEquals(1, card.getValue(), 0);
            assertTrue(AggregationInspectionHelper.hasValue(card));
        });
    }

    public void testUnmappedMissingNumber() throws IOException {
        CardinalityAggregationBuilder aggregationBuilder = new CardinalityAggregationBuilder("name").field("number").missing(1234);

        testAggregation(aggregationBuilder, Queries.ALL_DOCS_INSTANCE, iw -> {
            iw.addDocument(singleton(new NumericDocValuesField("unrelatedField", 7)));
            iw.addDocument(singleton(new NumericDocValuesField("unrelatedField", 8)));
            iw.addDocument(singleton(new NumericDocValuesField("unrelatedField", 9)));
        }, card -> {
            assertEquals(1, card.getValue(), 0);
            assertTrue(AggregationInspectionHelper.hasValue(card));
        });
    }

    public void testSingleValuedNumericValueScript() throws IOException {
        final CardinalityAggregationBuilder aggregationBuilder = new CardinalityAggregationBuilder("name").field("number")
            .script(new Script(ScriptType.INLINE, MockScriptEngine.NAME, "_value", emptyMap()));
        final MappedFieldType mappedFieldTypes = new NumberFieldMapper.NumberFieldType("number", NumberFieldMapper.NumberType.INTEGER);

        testAggregation(aggregationBuilder, Queries.ALL_DOCS_INSTANCE, iw -> {
            iw.addDocument(singleton(new SortedNumericDocValuesField("number", 10)));
            iw.addDocument(singleton(new SortedNumericDocValuesField("unrelatedField", 11)));
            iw.addDocument(singleton(new SortedNumericDocValuesField("number", 12)));
            iw.addDocument(singleton(new SortedNumericDocValuesField("number", 12)));
        }, card -> {
            assertEquals(2, card.getValue(), 0);
            assertTrue(AggregationInspectionHelper.hasValue(card));
        }, mappedFieldTypes);
    }

    public void testSingleValuedNumericScript() throws IOException {
        final CardinalityAggregationBuilder aggregationBuilder = new CardinalityAggregationBuilder("name").script(
            new Script(ScriptType.INLINE, MockScriptEngine.NAME, "doc['number'].value", emptyMap())
        );
        final MappedFieldType mappedFieldTypes = new NumberFieldMapper.NumberFieldType("number", NumberFieldMapper.NumberType.INTEGER);

        testAggregation(aggregationBuilder, Queries.ALL_DOCS_INSTANCE, iw -> {
            iw.addDocument(singleton(new SortedNumericDocValuesField("number", 10)));
            iw.addDocument(singleton(new SortedNumericDocValuesField("unrelatedField", 11)));
            iw.addDocument(singleton(new SortedNumericDocValuesField("number", 12)));
            iw.addDocument(singleton(new SortedNumericDocValuesField("number", 12)));
        }, card -> {
            assertEquals(2, card.getValue(), 0);
            assertTrue(AggregationInspectionHelper.hasValue(card));
        }, mappedFieldTypes);
    }

    public void testMultiValuedNumericValueScript() throws IOException {
        final CardinalityAggregationBuilder aggregationBuilder = new CardinalityAggregationBuilder("name").field("numbers")
            .script(new Script(ScriptType.INLINE, MockScriptEngine.NAME, "_value", emptyMap()));
        final MappedFieldType mappedFieldTypes = new NumberFieldMapper.NumberFieldType("numbers", NumberFieldMapper.NumberType.INTEGER);

        testAggregation(aggregationBuilder, Queries.ALL_DOCS_INSTANCE, iw -> {
            iw.addDocument(List.of(new SortedNumericDocValuesField("numbers", 10), new SortedNumericDocValuesField("numbers", 12)));
            iw.addDocument(
                List.of(new SortedNumericDocValuesField("unrelatedField", 11), new SortedNumericDocValuesField("unrelatedField", 12))
            );
            iw.addDocument(List.of(new SortedNumericDocValuesField("numbers", 11), new SortedNumericDocValuesField("numbers", 12)));
            iw.addDocument(List.of(new SortedNumericDocValuesField("numbers", 12), new SortedNumericDocValuesField("numbers", 13)));
            iw.addDocument(List.of(new SortedNumericDocValuesField("numbers", 12), new SortedNumericDocValuesField("numbers", 13)));
        }, card -> {
            assertEquals(4, card.getValue(), 0);
            assertTrue(AggregationInspectionHelper.hasValue(card));
        }, mappedFieldTypes);
    }

    public void testMultiValuedNumericScript() throws IOException {
        final CardinalityAggregationBuilder aggregationBuilder = new CardinalityAggregationBuilder("name").script(
            new Script(ScriptType.INLINE, MockScriptEngine.NAME, "doc['numbers']", emptyMap())
        );
        final MappedFieldType mappedFieldTypes = new NumberFieldMapper.NumberFieldType("numbers", NumberFieldMapper.NumberType.INTEGER);

        testAggregation(aggregationBuilder, Queries.ALL_DOCS_INSTANCE, iw -> {
            iw.addDocument(List.of(new SortedNumericDocValuesField("numbers", 10), new SortedNumericDocValuesField("numbers", 12)));
            iw.addDocument(
                List.of(new SortedNumericDocValuesField("unrelatedField", 11), new SortedNumericDocValuesField("unrelatedField", 12))
            );
            iw.addDocument(List.of(new SortedNumericDocValuesField("numbers", 11), new SortedNumericDocValuesField("numbers", 12)));
            iw.addDocument(List.of(new SortedNumericDocValuesField("numbers", 12), new SortedNumericDocValuesField("numbers", 13)));
            iw.addDocument(List.of(new SortedNumericDocValuesField("numbers", 12), new SortedNumericDocValuesField("numbers", 13)));
        }, card -> {
            assertEquals(4, card.getValue(), 0);
            assertTrue(AggregationInspectionHelper.hasValue(card));
        }, mappedFieldTypes);
    }

    public void testMultiValuedNumeric() throws IOException {
        final CardinalityAggregationBuilder aggregationBuilder = new CardinalityAggregationBuilder("name").field("number");
        final MappedFieldType mappedFieldTypes = new NumberFieldMapper.NumberFieldType("number", NumberFieldMapper.NumberType.INTEGER);

        testAggregation(aggregationBuilder, Queries.ALL_DOCS_INSTANCE, iw -> {
            iw.addDocument(List.of(new SortedNumericDocValuesField("number", 7), new SortedNumericDocValuesField("number", 8)));
            iw.addDocument(List.of(new SortedNumericDocValuesField("number", 7), new SortedNumericDocValuesField("number", 9)));
            iw.addDocument(List.of(new SortedNumericDocValuesField("number", 9), new SortedNumericDocValuesField("number", 8)));
            iw.addDocument(List.of(new SortedNumericDocValuesField("number", 8), new SortedNumericDocValuesField("number", 7)));
        }, card -> {
            assertEquals(3, card.getValue(), 0);
            assertTrue(AggregationInspectionHelper.hasValue(card));
        }, mappedFieldTypes);
    }

    public void testSingleValuedFieldGlobalAggregation() throws IOException {
        final MappedFieldType fieldType = new NumberFieldMapper.NumberFieldType("number", NumberFieldMapper.NumberType.LONG);

        final AggregationBuilder aggregationBuilder = AggregationBuilders.global("global")
            .subAggregation(AggregationBuilders.cardinality("cardinality").field("number"));

        final int numDocs = 10;
        testCase(iw -> {
            for (int i = 0; i < numDocs; i++) {
                iw.addDocument(singleton(new NumericDocValuesField("number", (i + 1))));
                iw.addDocument(singleton(new NumericDocValuesField("number", (i + 1))));
            }
        }, topLevelAgg -> {
            final SingleBucketAggregation global = (SingleBucketAggregation) topLevelAgg;
            assertNotNull(global);
            assertEquals("global", global.getName());
            assertEquals(numDocs * 2, global.getDocCount());
            assertNotNull(global.getAggregations());
            assertEquals(1, global.getAggregations().asList().size());

            final Cardinality cardinality = global.getAggregations().get("cardinality");
            assertNotNull(cardinality);
            assertEquals("cardinality", cardinality.getName());
            assertEquals(numDocs, cardinality.getValue(), 0);
            assertEquals(cardinality, ((InternalAggregation) global).getProperty("cardinality"));
            assertEquals(numDocs, (double) ((InternalAggregation) global).getProperty("cardinality.value"), 0);
            assertEquals(numDocs, (double) ((InternalAggregation) cardinality).getProperty("value"), 0);
        }, new AggTestConfig(aggregationBuilder, fieldType));
    }

    public void testUnmappedMissingGeoPoint() throws IOException {
        CardinalityAggregationBuilder aggregationBuilder = new CardinalityAggregationBuilder("name").field("number")
            .missing(new GeoPoint(42.39561, -71.13051));

        testAggregation(aggregationBuilder, Queries.ALL_DOCS_INSTANCE, iw -> {
            iw.addDocument(singleton(new NumericDocValuesField("unrelatedField", 7)));
            iw.addDocument(singleton(new NumericDocValuesField("unrelatedField", 8)));
            iw.addDocument(singleton(new NumericDocValuesField("unrelatedField", 9)));
        }, card -> {
            assertEquals(1, card.getValue(), 0);
            assertTrue(AggregationInspectionHelper.hasValue(card));
        });
    }

    public void testAsSubAggregation() throws IOException {
        final MappedFieldType mappedFieldTypes[] = {
            new KeywordFieldMapper.KeywordFieldType("str_value"),
            new NumberFieldMapper.NumberFieldType("number", NumberFieldMapper.NumberType.LONG) };

        final AggregationBuilder aggregationBuilder = new TermsAggregationBuilder("terms").field("str_value")
            .missing("unknown")
            .subAggregation(AggregationBuilders.cardinality("cardinality").field("number"));

        // ("even", "odd")
        testCase(iw -> {
            final int numDocs = 10;
            for (int i = 0; i < numDocs; i++) {
                iw.addDocument(
                    List.of(
                        new SortedDocValuesField("str_value", new BytesRef((((i + 1) % 2 == 0) ? "even" : "odd"))),
                        new NumericDocValuesField("number", i + 1)
                    )
                );
            }
        }, topLevelAgg -> {
            int expectedTermBucketsCount = 2; // ("even", "odd")
            final Terms terms = (StringTerms) topLevelAgg;
            assertNotNull(terms);
            List<? extends Terms.Bucket> buckets = terms.getBuckets();
            assertNotNull(buckets);
            assertEquals(expectedTermBucketsCount, buckets.size());

            for (int i1 = 0; i1 < expectedTermBucketsCount; i1++) {
                final Terms.Bucket bucket = buckets.get(i1);
                assertNotNull(bucket);
                assertEquals(((i1 + 1) % 2 == 0) ? "odd" : "even", bucket.getKey());
                assertEquals(5L, bucket.getDocCount());

                final InternalCardinality cardinality = bucket.getAggregations().get("cardinality");
                assertNotNull(cardinality);
                assertEquals("cardinality", cardinality.getName());
                assertEquals(5, cardinality.getValue());
            }
        }, new AggTestConfig(aggregationBuilder, mappedFieldTypes));
    }

    public void testIndexedWithMissingValues() throws IOException {
        // Indexing enables dynamic pruning optimizations
        final CardinalityAggregationBuilder aggregationBuilder = new CardinalityAggregationBuilder("name").field("str_value");
        final MappedFieldType mappedFieldTypes = new KeywordFieldMapper.KeywordFieldType("str_value");

        testAggregation(aggregationBuilder, Queries.ALL_DOCS_INSTANCE, iw -> {
            iw.addDocument(Collections.emptySet());
            iw.addDocument(Collections.emptySet());
            iw.addDocument(
                Arrays.asList(
                    new StringField("str_value", "one", Field.Store.NO),
                    new SortedDocValuesField("str_value", new BytesRef("one"))
                )
            );
            iw.addDocument(Collections.emptySet());
            iw.addDocument(
                Arrays.asList(
                    new StringField("unrelatedField", "two", Field.Store.NO),
                    new SortedDocValuesField("unrelatedField", new BytesRef("two"))
                )
            );
            iw.addDocument(Collections.emptySet());
            iw.addDocument(Collections.emptySet());
            iw.addDocument(
                Arrays.asList(
                    new StringField("str_value", "three", Field.Store.NO),
                    new SortedDocValuesField("str_value", new BytesRef("three"))
                )
            );
            iw.addDocument(Collections.emptySet());
            iw.addDocument(Collections.emptySet());
            iw.addDocument(Collections.emptySet());
            iw.addDocument(
                Arrays.asList(
                    new StringField("str_value", "one", Field.Store.NO),
                    new SortedDocValuesField("str_value", new BytesRef("one"))
                )
            );
        }, card -> {
            assertEquals(2, card.getValue(), 0);
            assertTrue(AggregationInspectionHelper.hasValue(card));
        }, mappedFieldTypes);
    }

    public void testMoreThan128UniqueStringValues() throws IOException {
        // Indexing enables dynamic pruning optimizations
        // Fields with more than 128 unique values exercise slightly different code paths
        final CardinalityAggregationBuilder aggregationBuilder = new CardinalityAggregationBuilder("name").field("str_value");
        final MappedFieldType mappedFieldTypes = new KeywordFieldMapper.KeywordFieldType("str_value");

        CheckedConsumer<RandomIndexWriter, IOException> buildIndex = iw -> {
            for (int i = 0; i < 200; ++i) {
                final String value = Integer.toString(i);
                iw.addDocument(
                    Arrays.asList(
                        new StringField("keyword1", Integer.toString(i % 2), Field.Store.NO),
                        new StringField("keyword2", Integer.toString(i % 5), Field.Store.NO),
                        new StringField("str_value", value, Field.Store.NO),
                        new SortedDocValuesField("str_value", new BytesRef(value))
                    )
                );
            }
        };

        debugTestCase(
            aggregationBuilder,
            new TermQuery(new Term("keyword1", "0")),
            buildIndex,
            (InternalCardinality card, Class<? extends Aggregator> impl, Map<String, Map<String, Object>> debug) -> {
                assertEquals(100, card.getValue(), 0);
                assertEquals(GlobalOrdCardinalityAggregator.class, impl);
                assertMap(
                    debug,
                    matchesMap().entry(
                        "name",
                        matchesMap().entry("dynamic_pruning_used", greaterThanOrEqualTo(1))
                            .entry("dynamic_pruning_attempted", greaterThanOrEqualTo(1))
                            .entry("skipped_due_to_no_data", 0)
                            .entry("brute_force_used", 0)
                    )
                );
            },
            mappedFieldTypes
        );

        debugTestCase(
            aggregationBuilder,
            new TermQuery(new Term("keyword2", "0")),
            buildIndex,
            (InternalCardinality card, Class<? extends Aggregator> impl, Map<String, Map<String, Object>> debug) -> {
                assertEquals(40, card.getValue(), 0);
                assertEquals(GlobalOrdCardinalityAggregator.class, impl);
                assertMap(
                    debug,
                    matchesMap().entry(
                        "name",
                        matchesMap().entry("dynamic_pruning_used", 0)
                            .entry("dynamic_pruning_attempted", greaterThanOrEqualTo(1))
                            .entry("skipped_due_to_no_data", 0)
                            .entry("brute_force_used", 0)
                    )
                );
            },
            mappedFieldTypes
        );
    }

    /**
     * A query that matches no documents on a high-cardinality keyword field. Each execution mode must report a
     * cardinality of zero, and the memory the aggregator takes from the request breaker while the query runs must
     * not grow with the number of ordinals in the segment.
     */
    public void testQueryMatchesNoDocsHighCardinalityKeyword() throws IOException {
        final int numValues = 50_000;
        final MappedFieldType fieldType = new KeywordFieldMapper.KeywordFieldType("str_value");
        final Query query = new TermQuery(new Term("other", "missing"));
        final CheckedConsumer<RandomIndexWriter, IOException> buildIndex = iw -> {
            for (int i = 0; i < numValues; i++) {
                final String value = Integer.toString(i);
                iw.addDocument(
                    List.of(
                        new StringField("other", "present", Field.Store.NO),
                        new StringField("str_value", value, Field.Store.NO),
                        new SortedDocValuesField("str_value", new BytesRef(value))
                    )
                );
            }
            iw.forceMerge(1);
        };
        withIndex(buildIndex, reader -> {
            assertEquals(1, reader.leaves().size());
            // The default execution mode picks segment ordinals for a field with this many distinct values.
            assertNoOrdinalSizedAllocation(
                new CardinalityAggregationBuilder("name").field("str_value"),
                query,
                reader,
                numValues,
                CardinalityAggregator.class,
                debug -> assertMap(
                    debug,
                    matchesMap().entry("ordinals_collectors_used", 1)
                        .entry("empty_collectors_used", 0)
                        .entry("string_hashing_collectors_used", 0)
                        .entry("ordinals_collectors_overhead_too_high", 0)
                        .entry("numeric_collectors_used", 0)
                ),
                fieldType
            );
            final CardinalityAggregationBuilder segmentOrdinals = new CardinalityAggregationBuilder("name").field("str_value");
            segmentOrdinals.executionHint("segment_ordinals");
            assertNoOrdinalSizedAllocation(
                segmentOrdinals,
                query,
                reader,
                numValues,
                CardinalityAggregator.class,
                debug -> assertMap(debug, matchesMap().extraOk().entry("ordinals_collectors_used", 1)),
                fieldType
            );
            final CardinalityAggregationBuilder globalOrdinals = new CardinalityAggregationBuilder("name").field("str_value");
            globalOrdinals.executionHint("global_ordinals");
            assertNoOrdinalSizedAllocation(
                globalOrdinals,
                query,
                reader,
                numValues,
                GlobalOrdCardinalityAggregator.class,
                debug -> assertMap(
                    debug,
                    matchesMap().entry("dynamic_pruning_attempted", 0)
                        .entry("dynamic_pruning_used", 0)
                        .entry("brute_force_used", 1)
                        .entry("skipped_due_to_no_data", 0)
                ),
                fieldType
            );
        });
        testAggregation(new CardinalityAggregationBuilder("name").field("str_value"), query, buildIndex, card -> {
            assertEquals(0, card.getValue(), 0);
            assertFalse(AggregationInspectionHelper.hasValue(card));
        }, fieldType);
    }

    /**
     * A query that matches no documents on a low-cardinality indexed keyword field. Global ordinals with dynamic
     * pruning are used, which creates the bitset for the top-level bucket when the leaf collector is built.
     */
    public void testQueryMatchesNoDocsLowCardinalityKeyword() throws IOException {
        final CardinalityAggregationBuilder aggregationBuilder = new CardinalityAggregationBuilder("name").field("str_value");
        final MappedFieldType fieldType = new KeywordFieldMapper.KeywordFieldType("str_value");
        final Query query = new TermQuery(new Term("other", "missing"));
        final CheckedConsumer<RandomIndexWriter, IOException> buildIndex = iw -> {
            for (int i = 0; i < 500; i++) {
                final String value = Integer.toString(i);
                iw.addDocument(
                    List.of(
                        new StringField("other", "present", Field.Store.NO),
                        new StringField("str_value", value, Field.Store.NO),
                        new SortedDocValuesField("str_value", new BytesRef(value))
                    )
                );
            }
        };

        testAggregation(aggregationBuilder, query, buildIndex, card -> {
            assertEquals(0, card.getValue(), 0);
            assertFalse(AggregationInspectionHelper.hasValue(card));
        }, fieldType);

        aggregationBuilder.executionHint(null);
        debugTestCase(
            aggregationBuilder,
            query,
            buildIndex,
            (InternalCardinality card, Class<? extends Aggregator> impl, Map<String, Map<String, Object>> debug) -> {
                assertEquals(0, card.getValue(), 0);
                assertEquals(GlobalOrdCardinalityAggregator.class, impl);
                assertMap(
                    debug,
                    matchesMap().entry(
                        "name",
                        matchesMap().entry("dynamic_pruning_used", greaterThanOrEqualTo(0))
                            .entry("dynamic_pruning_attempted", greaterThanOrEqualTo(1))
                            .entry("skipped_due_to_no_data", 0)
                            .entry("brute_force_used", 0)
                    )
                );
            },
            fieldType
        );
    }

    /**
     * A cardinality aggregation below a {@code filter} aggregation, with a top-level query that matches no
     * documents, in every execution mode.
     */
    public void testQueryMatchesNoDocsAsSubAggregation() throws IOException {
        final MappedFieldType fieldType = new KeywordFieldMapper.KeywordFieldType("str_value");
        final Query query = new TermQuery(new Term("other", "missing"));
        final CheckedConsumer<RandomIndexWriter, IOException> buildIndex = iw -> {
            for (int i = 0; i < 200; i++) {
                final String value = Integer.toString(i);
                iw.addDocument(
                    List.of(
                        new StringField("other", "present", Field.Store.NO),
                        new StringField("str_value", value, Field.Store.NO),
                        new SortedDocValuesField("str_value", new BytesRef(value))
                    )
                );
            }
        };
        final List<String> executionHints = new ArrayList<>();
        executionHints.add(null);
        for (CardinalityAggregatorFactory.ExecutionMode mode : CardinalityAggregatorFactory.ExecutionMode.values()) {
            executionHints.add(mode.toString().toLowerCase(Locale.ROOT));
        }
        for (String executionHint : executionHints) {
            final CardinalityAggregationBuilder cardinalityBuilder = new CardinalityAggregationBuilder("cardinality").field("str_value");
            cardinalityBuilder.executionHint(executionHint);
            final AggregationBuilder aggregationBuilder = new FilterAggregationBuilder("filter", new MatchAllQueryBuilder()).subAggregation(
                cardinalityBuilder
            );
            testCase(buildIndex, (InternalFilter filter) -> {
                assertEquals(0, filter.getDocCount());
                final InternalCardinality cardinality = filter.getAggregations().get("cardinality");
                assertEquals(0, cardinality.getValue());
                assertFalse(AggregationInspectionHelper.hasValue(cardinality));
            }, new AggTestConfig(aggregationBuilder, fieldType).withQuery(query));
        }
    }

    /**
     * Runs {@code aggregationBuilder} as a single aggregator over {@code reader} and checks that the bytes it takes
     * from the request breaker while the query runs stay well below one {@code long} per ordinal.
     */
    private void assertNoOrdinalSizedAllocation(
        CardinalityAggregationBuilder aggregationBuilder,
        Query query,
        IndexReader reader,
        int maxOrd,
        Class<? extends Aggregator> expectedImpl,
        Consumer<Map<String, Object>> verifyDebug,
        MappedFieldType... fieldTypes
    ) throws IOException {
        final PeakTrackingBreaker breaker = new PeakTrackingBreaker();
        final AggregationContext context = createAggregationContext(
            reader,
            createIndexSettings(),
            query,
            breaker.service(),
            aggregationBuilder.bytesToPreallocate(),
            DEFAULT_MAX_BUCKETS,
            false,
            false,
            fieldTypes
        );
        try {
            final Aggregator aggregator = createAggregator(aggregationBuilder, context);
            assertEquals(expectedImpl, aggregator.getClass());
            aggregator.preCollection();
            final long usedBeforeSearch = breaker.resetPeak();
            context.searcher().search(context.query(), new CollectorManager<Collector, Void>() {
                @Override
                public Collector newCollector() {
                    return aggregator.asCollector();
                }

                @Override
                public Void reduce(Collection<Collector> collectors) {
                    return null;
                }
            });
            assertThat(breaker.peak() - usedBeforeSearch, lessThan((long) maxOrd * Long.BYTES / 4));
            final InternalCardinality result = (InternalCardinality) aggregator.buildTopLevel();
            assertEquals(0, result.getValue());
            final Map<String, Object> debug = new HashMap<>();
            aggregator.collectDebugInfo(debug::put);
            verifyDebug.accept(debug);
        } finally {
            Releasables.close(context);
        }
    }

    /**
     * A request breaker that never trips and records the highest number of bytes it held at once.
     */
    private static class PeakTrackingBreaker extends NoopCircuitBreaker {
        private final AtomicLong used = new AtomicLong();
        private final AtomicLong peak = new AtomicLong();

        PeakTrackingBreaker() {
            super(CircuitBreaker.REQUEST);
        }

        @Override
        public void addEstimateBytesAndMaybeBreak(long bytes, String label) {
            addWithoutBreaking(bytes);
        }

        @Override
        public void addWithoutBreaking(long bytes) {
            final long total = used.addAndGet(bytes);
            peak.accumulateAndGet(total, Math::max);
        }

        @Override
        public long getUsed() {
            return used.get();
        }

        /**
         * Sets the peak to the current usage and returns that usage.
         */
        long resetPeak() {
            final long current = used.get();
            peak.set(current);
            return current;
        }

        long peak() {
            return peak.get();
        }

        CircuitBreakerService service() {
            return new CircuitBreakerService() {
                @Override
                public CircuitBreaker getBreaker(String name) {
                    return CircuitBreaker.REQUEST.equals(name) ? PeakTrackingBreaker.this : NoopCircuitBreaker.INSTANCE;
                }

                @Override
                public AllCircuitBreakerStats stats() {
                    return null;
                }

                @Override
                public CircuitBreakerStats stats(String name) {
                    return null;
                }
            };
        }
    }

    private void testAggregation(
        Query query,
        CheckedConsumer<RandomIndexWriter, IOException> buildIndex,
        Consumer<InternalCardinality> verify
    ) throws IOException {
        MappedFieldType fieldType = new NumberFieldMapper.NumberFieldType("number", NumberFieldMapper.NumberType.LONG);
        final CardinalityAggregationBuilder aggregationBuilder = new CardinalityAggregationBuilder("_name").field("number");
        testAggregation(aggregationBuilder, query, buildIndex, verify, fieldType);
    }

    private void testAggregation(
        CardinalityAggregationBuilder aggregationBuilder,
        Query query,
        CheckedConsumer<RandomIndexWriter, IOException> buildIndex,
        Consumer<InternalCardinality> verify,
        MappedFieldType... fieldTypes
    ) throws IOException {
        testCase(buildIndex, verify, new AggTestConfig(aggregationBuilder, fieldTypes).withQuery(query));
        for (CardinalityAggregatorFactory.ExecutionMode mode : CardinalityAggregatorFactory.ExecutionMode.values()) {
            aggregationBuilder.executionHint(mode.toString().toLowerCase(Locale.ROOT));
            testCase(buildIndex, verify, new AggTestConfig(aggregationBuilder, fieldTypes).withQuery(query));
        }
    }
}

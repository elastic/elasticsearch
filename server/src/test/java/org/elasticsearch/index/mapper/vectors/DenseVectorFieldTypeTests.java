/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.mapper.vectors;

import org.apache.lucene.index.Term;
import org.apache.lucene.search.KnnByteVectorQuery;
import org.apache.lucene.search.KnnFloatVectorQuery;
import org.apache.lucene.search.Query;
import org.apache.lucene.search.TermQuery;
import org.apache.lucene.search.join.BitSetProducer;
import org.apache.lucene.search.join.DiversifyingChildrenByteKnnVectorQuery;
import org.apache.lucene.search.join.DiversifyingChildrenFloatKnnVectorQuery;
import org.apache.lucene.search.knn.KnnSearchStrategy;
import org.elasticsearch.action.search.SearchSliceMissingException;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.core.Tuple;
import org.elasticsearch.index.IndexSettings;
import org.elasticsearch.index.IndexVersion;
import org.elasticsearch.index.SliceIndexing;
import org.elasticsearch.index.SliceSelection;
import org.elasticsearch.index.fielddata.FieldDataContext;
import org.elasticsearch.index.mapper.FieldTypeTestCase;
import org.elasticsearch.index.mapper.MappedFieldType;
import org.elasticsearch.index.mapper.blockloader.BlockLoaderFunctionConfig;
import org.elasticsearch.index.mapper.vectors.DenseVectorFieldMapper.DenseVectorFieldType;
import org.elasticsearch.index.mapper.vectors.DenseVectorFieldMapper.VectorSimilarity;
import org.elasticsearch.index.query.SearchExecutionContext;
import org.elasticsearch.search.DocValueFormat;
import org.elasticsearch.search.vectors.DenseVectorQuery;
import org.elasticsearch.search.vectors.DiversifyingChildrenIVFKnnFloatSlicedVectorQuery;
import org.elasticsearch.search.vectors.DiversifyingChildrenIVFKnnFloatVectorQuery;
import org.elasticsearch.search.vectors.DiversifyingParentBlockQuery;
import org.elasticsearch.search.vectors.ESKnnByteVectorQuery;
import org.elasticsearch.search.vectors.ESKnnFloatVectorQuery;
import org.elasticsearch.search.vectors.IVFKnnFloatSlicedVectorQuery;
import org.elasticsearch.search.vectors.IVFKnnFloatVectorQuery;
import org.elasticsearch.search.vectors.RescoreKnnVectorQuery;
import org.elasticsearch.search.vectors.VectorData;
import org.elasticsearch.search.vectors.VectorSimilarityQuery;
import org.elasticsearch.test.IndexSettingsModule;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Set;
import java.util.function.Function;

import static org.elasticsearch.index.codec.vectors.diskbbq.ES920DiskBBQVectorsFormat.MAX_VECTORS_PER_CLUSTER;
import static org.elasticsearch.index.codec.vectors.diskbbq.ES920DiskBBQVectorsFormat.MIN_VECTORS_PER_CLUSTER;
import static org.elasticsearch.index.mapper.vectors.DenseVectorFieldMapper.BBQ_MIN_DIMS;
import static org.elasticsearch.index.mapper.vectors.DenseVectorFieldMapper.ElementType.BFLOAT16;
import static org.elasticsearch.index.mapper.vectors.DenseVectorFieldMapper.ElementType.BIT;
import static org.elasticsearch.index.mapper.vectors.DenseVectorFieldMapper.ElementType.BYTE;
import static org.elasticsearch.index.mapper.vectors.DenseVectorFieldMapper.ElementType.FLOAT;
import static org.elasticsearch.index.mapper.vectors.DenseVectorFieldMapper.OVERSAMPLE_LIMIT;
import static org.hamcrest.Matchers.anyOf;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.not;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

public class DenseVectorFieldTypeTests extends FieldTypeTestCase {
    private final boolean indexed;

    public DenseVectorFieldTypeTests() {
        this.indexed = randomBoolean();
    }

    private static DenseVectorFieldMapper.RescoreVector randomRescoreVector() {
        return new DenseVectorFieldMapper.RescoreVector(randomBoolean() ? 0 : randomFloatBetween(1.0F, 10.0F, false));
    }

    private static DenseVectorFieldMapper.DenseVectorIndexOptions randomIndexOptionsNonQuantized() {
        return randomFrom(
            new DenseVectorFieldMapper.HnswIndexOptions(randomIntBetween(1, 100), randomIntBetween(1, 10_000), -1, randomBoolean()),
            new DenseVectorFieldMapper.FlatIndexOptions(randomBoolean())
        );
    }

    public static DenseVectorFieldMapper.DenseVectorIndexOptions randomFlatIndexOptions() {
        return randomFrom(
            new DenseVectorFieldMapper.FlatIndexOptions(randomBoolean()),
            new DenseVectorFieldMapper.Int8FlatIndexOptions(
                randomFrom((DenseVectorFieldMapper.RescoreVector) null, randomRescoreVector()),
                randomBoolean()
            ),
            new DenseVectorFieldMapper.Int4FlatIndexOptions(
                randomFrom((DenseVectorFieldMapper.RescoreVector) null, randomRescoreVector()),
                randomBoolean()
            )
        );
    }

    public static DenseVectorFieldMapper.DenseVectorIndexOptions randomGpuSupportedIndexOptions() {
        return randomFrom(
            new DenseVectorFieldMapper.HnswIndexOptions(randomIntBetween(1, 100), randomIntBetween(1, 3199), -1, randomBoolean()),
            new DenseVectorFieldMapper.Int8HnswIndexOptions(
                randomIntBetween(1, 100),
                randomIntBetween(1, 3199),
                randomBoolean(),
                randomFrom((DenseVectorFieldMapper.RescoreVector) null, randomRescoreVector()),
                -1,
                randomBoolean()
            ),
            new DenseVectorFieldMapper.BBQHnswIndexOptions(
                randomIntBetween(1, 100),
                randomIntBetween(1, 3199),
                randomBoolean(),
                randomFrom((DenseVectorFieldMapper.RescoreVector) null, randomRescoreVector()),
                -1,
                randomBoolean()
            )
        );
    }

    public static DenseVectorFieldMapper.DenseVectorIndexOptions randomIndexOptionsAll() {
        List<DenseVectorFieldMapper.DenseVectorIndexOptions> options = new ArrayList<>(
            Arrays.asList(
                new DenseVectorFieldMapper.HnswIndexOptions(randomIntBetween(1, 100), randomIntBetween(1, 10_000), -1, randomBoolean()),
                new DenseVectorFieldMapper.Int8HnswIndexOptions(
                    randomIntBetween(1, 100),
                    randomIntBetween(1, 10_000),
                    randomBoolean(),
                    randomFrom((DenseVectorFieldMapper.RescoreVector) null, randomRescoreVector()),
                    -1,
                    randomBoolean()
                ),
                new DenseVectorFieldMapper.Int4HnswIndexOptions(
                    randomIntBetween(1, 100),
                    randomIntBetween(1, 10_000),
                    randomBoolean(),
                    randomFrom((DenseVectorFieldMapper.RescoreVector) null, randomRescoreVector()),
                    -1,
                    randomBoolean()
                ),
                new DenseVectorFieldMapper.FlatIndexOptions(randomBoolean()),
                new DenseVectorFieldMapper.Int8FlatIndexOptions(
                    randomFrom((DenseVectorFieldMapper.RescoreVector) null, randomRescoreVector()),
                    randomBoolean()
                ),
                new DenseVectorFieldMapper.Int4FlatIndexOptions(
                    randomFrom((DenseVectorFieldMapper.RescoreVector) null, randomRescoreVector()),
                    randomBoolean()
                ),
                new DenseVectorFieldMapper.BBQHnswIndexOptions(
                    randomIntBetween(1, 100),
                    randomIntBetween(1, 10_000),
                    randomBoolean(),
                    randomFrom((DenseVectorFieldMapper.RescoreVector) null, randomRescoreVector()),
                    -1,
                    randomBoolean()
                ),
                new DenseVectorFieldMapper.BBQFlatIndexOptions(
                    randomFrom((DenseVectorFieldMapper.RescoreVector) null, randomRescoreVector()),
                    randomBoolean()
                )
            )
        );

        options.add(
            new DenseVectorFieldMapper.BBQIVFIndexOptions(
                randomIntBetween(MIN_VECTORS_PER_CLUSTER, MAX_VECTORS_PER_CLUSTER),
                randomFrom(-1, randomIntBetween(0, MAX_VECTORS_PER_CLUSTER * 3)),
                randomFloatBetween(0.0f, 100.0f, true),
                randomBoolean(),
                randomFrom((DenseVectorFieldMapper.RescoreVector) null, randomRescoreVector()),
                IndexVersion.current(),
                randomBoolean(),
                randomFrom(1, 2, 4),
                randomBoolean(),
                null,
                DenseVectorFieldMapper.BBQIVFIndexOptions.QuantizationType.OSQ,
                randomBoolean()
            )
        );

        return randomFrom(options);
    }

    private DenseVectorFieldMapper.DenseVectorIndexOptions randomIndexOptionsHnswQuantized() {
        return randomIndexOptionsHnswQuantized(randomBoolean() ? null : randomRescoreVector());
    }

    private DenseVectorFieldMapper.DenseVectorIndexOptions randomIndexOptionsHnswQuantized(
        DenseVectorFieldMapper.RescoreVector rescoreVector
    ) {
        return randomFrom(
            new DenseVectorFieldMapper.Int8HnswIndexOptions(
                randomIntBetween(1, 100),
                randomIntBetween(1, 10_000),
                randomBoolean(),
                rescoreVector,
                -1,
                randomBoolean()
            ),
            new DenseVectorFieldMapper.Int4HnswIndexOptions(
                randomIntBetween(1, 100),
                randomIntBetween(1, 10_000),
                randomBoolean(),
                rescoreVector,
                -1,
                randomBoolean()
            ),
            new DenseVectorFieldMapper.BBQHnswIndexOptions(
                randomIntBetween(1, 100),
                randomIntBetween(1, 10_000),
                randomBoolean(),
                rescoreVector,
                -1,
                randomBoolean()
            )
        );
    }

    private DenseVectorFieldType createFloatFieldType() {
        return new DenseVectorFieldType(
            "f",
            IndexVersion.current(),
            FLOAT,
            BBQ_MIN_DIMS,
            indexed,
            VectorSimilarity.COSINE,
            indexed ? randomIndexOptionsAll() : null,
            Collections.emptyMap(),
            false
        );
    }

    private DenseVectorFieldType createByteFieldType() {
        return new DenseVectorFieldType(
            "f",
            IndexVersion.current(),
            BYTE,
            5,
            true,
            VectorSimilarity.COSINE,
            randomIndexOptionsNonQuantized(),
            Collections.emptyMap(),
            false
        );
    }

    public void testHasDocValues() {
        DenseVectorFieldType fft = createFloatFieldType();
        assertNotEquals(indexed, fft.hasDocValues());
        DenseVectorFieldType bft = createByteFieldType();
        assertFalse(bft.hasDocValues());
    }

    public void testIndexType() {
        DenseVectorFieldType fft = createFloatFieldType();
        assertEquals(indexed, fft.indexType().hasVectors());
        DenseVectorFieldType bft = createByteFieldType();
        assertTrue(bft.indexType().hasVectors());
    }

    public void testIsSearchable() {
        DenseVectorFieldType fft = createFloatFieldType();
        assertEquals(indexed, fft.isSearchable());
        DenseVectorFieldType bft = createByteFieldType();
        assertTrue(bft.isSearchable());
    }

    public void testIsAggregatable() {
        DenseVectorFieldType fft = createFloatFieldType();
        assertFalse(fft.isAggregatable());
        DenseVectorFieldType bft = createByteFieldType();
        assertFalse(bft.isAggregatable());
    }

    public void testFielddataBuilder() {
        DenseVectorFieldType fft = createFloatFieldType();
        FieldDataContext fdc = new FieldDataContext(
            "test",
            null,
            () -> null,
            Set::of,
            () -> false,
            MappedFieldType.FielddataOperation.SCRIPT
        );
        assertNotNull(fft.fielddataBuilder(fdc));

        DenseVectorFieldType bft = createByteFieldType();
        FieldDataContext bdc = new FieldDataContext(
            "test",
            null,
            () -> null,
            Set::of,
            () -> false,
            MappedFieldType.FielddataOperation.SCRIPT
        );
        assertNotNull(bft.fielddataBuilder(bdc));
    }

    public void testDocValueFormat() {
        DenseVectorFieldType fft = createFloatFieldType();
        assertEquals(DocValueFormat.DENSE_VECTOR, fft.docValueFormat(null, null));
        assertEquals(DocValueFormat.DENSE_VECTOR, fft.docValueFormat("array", null));
        assertEquals(DocValueFormat.BINARY, fft.docValueFormat("binary", null));
        expectThrows(IllegalArgumentException.class, () -> fft.docValueFormat("base64", null));
        expectThrows(IllegalArgumentException.class, () -> fft.docValueFormat("bogus", null));

        DenseVectorFieldType bft = createByteFieldType();
        assertEquals(DocValueFormat.DENSE_VECTOR, bft.docValueFormat(null, null));
        assertEquals(DocValueFormat.DENSE_VECTOR, bft.docValueFormat("array", null));
        assertEquals(DocValueFormat.BINARY, bft.docValueFormat("binary", null));
        expectThrows(IllegalArgumentException.class, () -> bft.docValueFormat("base64", null));
        expectThrows(IllegalArgumentException.class, () -> bft.docValueFormat("bogus", null));

        DenseVectorFieldType bitFt = new DenseVectorFieldType(
            "f",
            IndexVersion.current(),
            BIT,
            BBQ_MIN_DIMS,
            indexed,
            VectorSimilarity.COSINE,
            indexed ? randomIndexOptionsAll() : null,
            Collections.emptyMap(),
            false
        );
        assertEquals(DocValueFormat.DENSE_VECTOR, bitFt.docValueFormat(null, null));
        assertEquals(DocValueFormat.DENSE_VECTOR, bitFt.docValueFormat("array", null));
        assertEquals(DocValueFormat.BINARY, bitFt.docValueFormat("binary", null));
        expectThrows(IllegalArgumentException.class, () -> bitFt.docValueFormat("base64", null));
        expectThrows(IllegalArgumentException.class, () -> bitFt.docValueFormat("bogus", null));

        DenseVectorFieldType bfloat16Ft = new DenseVectorFieldType(
            "f",
            IndexVersion.current(),
            BFLOAT16,
            BBQ_MIN_DIMS,
            indexed,
            VectorSimilarity.COSINE,
            indexed ? randomIndexOptionsAll() : null,
            Collections.emptyMap(),
            false
        );
        assertEquals(DocValueFormat.DENSE_VECTOR, bfloat16Ft.docValueFormat(null, null));
        assertEquals(DocValueFormat.DENSE_VECTOR, bfloat16Ft.docValueFormat("array", null));
        assertEquals(DocValueFormat.BINARY, bfloat16Ft.docValueFormat("binary", null));
        expectThrows(IllegalArgumentException.class, () -> bfloat16Ft.docValueFormat("base64", null));
        expectThrows(IllegalArgumentException.class, () -> bfloat16Ft.docValueFormat("bogus", null));
    }

    public void testCreateNestedKnnQuery() {
        BitSetProducer producer = context -> null;

        int dims = randomIntBetween(BBQ_MIN_DIMS, 2048);
        if (dims % 2 != 0) {
            dims++;
        }
        {
            DenseVectorFieldType field = new DenseVectorFieldType(
                "f",
                IndexVersion.current(),
                FLOAT,
                dims,
                true,
                VectorSimilarity.COSINE,
                randomIndexOptionsAll(),
                Collections.emptyMap(),
                false
            );
            float[] queryVector = new float[dims];
            for (int i = 0; i < dims; i++) {
                queryVector[i] = randomFloat();
            }
            Query query = field.createKnnQuery(
                VectorData.fromFloats(queryVector),
                10,
                10,
                10f,
                null,
                null,
                null,
                producer,
                randomFrom(DenseVectorFieldMapper.FilterHeuristic.values()),
                randomBoolean()
            );
            if (query instanceof RescoreKnnVectorQuery rescoreKnnVectorQuery) {
                query = rescoreKnnVectorQuery.innerQuery();
            }
            if (field.getIndexOptions().isFlat()) {
                assertThat(query, instanceOf(DiversifyingParentBlockQuery.class));
            } else {
                assertThat(
                    query,
                    anyOf(
                        instanceOf(DiversifyingChildrenFloatKnnVectorQuery.class),
                        instanceOf(DiversifyingChildrenIVFKnnFloatVectorQuery.class)
                    )
                );
            }
        }
        {
            DenseVectorFieldType field = new DenseVectorFieldType(
                "f",
                IndexVersion.current(),
                BYTE,
                dims,
                true,
                VectorSimilarity.COSINE,
                randomIndexOptionsNonQuantized(),
                Collections.emptyMap(),
                false
            );
            byte[] queryVector = new byte[dims];
            float[] floatQueryVector = new float[dims];
            for (int i = 0; i < dims; i++) {
                queryVector[i] = randomByte();
                floatQueryVector[i] = queryVector[i];
            }
            VectorData vectorData = VectorData.fromBytes(queryVector);
            Query query = field.createKnnQuery(
                vectorData,
                10,
                10,
                10f,
                null,
                null,
                null,
                producer,
                randomFrom(DenseVectorFieldMapper.FilterHeuristic.values()),
                randomBoolean()
            );
            if (field.getIndexOptions().isFlat()) {
                assertThat(query, instanceOf(DiversifyingParentBlockQuery.class));
            } else {
                assertThat(query, instanceOf(DiversifyingChildrenByteKnnVectorQuery.class));
            }

            vectorData = VectorData.fromFloats(floatQueryVector);
            query = field.createKnnQuery(
                vectorData,
                10,
                10,
                10f,
                null,
                null,
                null,
                producer,
                randomFrom(DenseVectorFieldMapper.FilterHeuristic.values()),
                randomBoolean()
            );
            if (field.getIndexOptions().isFlat()) {
                assertThat(query, instanceOf(DiversifyingParentBlockQuery.class));
            } else {
                assertThat(query, instanceOf(DiversifyingChildrenByteKnnVectorQuery.class));
            }
        }
    }

    public void testExactKnnQuery() {
        int dims = randomIntBetween(BBQ_MIN_DIMS, 2048);
        if (dims % 2 != 0) {
            dims++;
        }
        {
            DenseVectorFieldType field = new DenseVectorFieldType(
                "f",
                IndexVersion.current(),
                FLOAT,
                dims,
                true,
                VectorSimilarity.COSINE,
                randomIndexOptionsAll(),
                Collections.emptyMap(),
                false
            );
            float[] queryVector = new float[dims];
            for (int i = 0; i < dims; i++) {
                queryVector[i] = randomFloat();
            }
            Query query = field.createIndexedExactKnnQuery(VectorData.fromFloats(queryVector), null, null);
            assertThat(query, instanceOf(DenseVectorQuery.Floats.class));
        }
        {
            DenseVectorFieldType field = new DenseVectorFieldType(
                "f",
                IndexVersion.current(),
                BYTE,
                dims,
                true,
                VectorSimilarity.COSINE,
                randomIndexOptionsNonQuantized(),
                Collections.emptyMap(),
                false
            );
            byte[] queryVector = new byte[dims];
            for (int i = 0; i < dims; i++) {
                queryVector[i] = randomByte();
            }
            Query query = field.createIndexedExactKnnQuery(VectorData.fromBytes(queryVector), null, null);
            assertThat(query, instanceOf(DenseVectorQuery.Bytes.class));
        }
    }

    public void testExactKnnQueryOnNonIndexedField() {
        // rounded down to a multiple of Byte.SIZE so it can double as bitDims below
        int dims = randomIntBetween(BBQ_MIN_DIMS, 2048) & ~(Byte.SIZE - 1);
        // A non-indexed field has no configured similarity, mirroring real mappings (similarity cannot be set
        // when index:false).
        DenseVectorFieldType field = new DenseVectorFieldType(
            "f",
            IndexVersion.current(),
            FLOAT,
            dims,
            false,
            null,
            null,
            Collections.emptyMap(),
            false
        );
        float[] queryVector = new float[dims];
        for (int i = 0; i < dims; i++) {
            queryVector[i] = randomFloat();
        }

        // A non-indexed field has no mapped similarity; without an override it defaults to cosine and produces a
        // doc-values-backed query (no codec/KNN values for a non-indexed field).
        Query defaulted = field.createExactKnnQuery(VectorData.fromFloats(queryVector), null, null, false);
        assertThat(defaulted, instanceOf(DenseVectorQuery.DocValuesFloats.class));

        // An explicit similarity_function override is also honored.
        Query overridden = field.createExactKnnQuery(VectorData.fromFloats(queryVector), null, VectorSimilarity.COSINE, false);
        assertThat(overridden, instanceOf(DenseVectorQuery.DocValuesFloats.class));

        // The exact-knn entry point used by ExactKnnQueryBuilder/inner-hits still requires an indexed field.
        IllegalArgumentException requiresIndexed = expectThrows(
            IllegalArgumentException.class,
            () -> field.createIndexedExactKnnQuery(VectorData.fromFloats(queryVector), null, null)
        );
        assertThat(requiresIndexed.getMessage(), containsString("its mapping must have [index] set to [true]"));

        // A non-indexed bit field is scored by Hamming distance from doc values (it defaults to l2_norm).
        DenseVectorFieldType bitField = new DenseVectorFieldType(
            "f",
            IndexVersion.current(),
            BIT,
            dims,
            false,
            null,
            null,
            Collections.emptyMap(),
            false
        );
        byte[] bitQuery = new byte[dims / Byte.SIZE];
        random().nextBytes(bitQuery);
        Query bitQueryResult = bitField.createExactKnnQuery(VectorData.fromBytes(bitQuery), null, null, false);
        assertThat(bitQueryResult, instanceOf(DenseVectorQuery.DocValuesBytes.class));
    }

    public void testFloatCreateKnnQuery() {
        DenseVectorFieldType unindexedField = new DenseVectorFieldType(
            "f",
            IndexVersion.current(),
            FLOAT,
            4,
            false,
            VectorSimilarity.COSINE,
            null,
            Collections.emptyMap(),
            false
        );
        IllegalArgumentException e = expectThrows(
            IllegalArgumentException.class,
            () -> unindexedField.createKnnQuery(
                VectorData.fromFloats(new float[] { 0.3f, 0.1f, 1.0f, 0.0f }),
                10,
                10,
                10f,
                null,
                null,
                null,
                null,
                randomFrom(DenseVectorFieldMapper.FilterHeuristic.values()),
                randomBoolean()
            )
        );
        assertThat(e.getMessage(), containsString("to perform knn search on field [f], its mapping must have [index] set to [true]"));

        DenseVectorFieldType dotProductField = new DenseVectorFieldType(
            "f",
            IndexVersion.current(),
            FLOAT,
            BBQ_MIN_DIMS,
            true,
            VectorSimilarity.DOT_PRODUCT,
            randomIndexOptionsAll(),
            Collections.emptyMap(),
            false
        );
        float[] queryVector = new float[BBQ_MIN_DIMS];
        for (int i = 0; i < BBQ_MIN_DIMS; i++) {
            queryVector[i] = i;
        }
        e = expectThrows(
            IllegalArgumentException.class,
            () -> dotProductField.createKnnQuery(
                VectorData.fromFloats(queryVector),
                10,
                10,
                10f,
                null,
                null,
                null,
                null,
                randomFrom(DenseVectorFieldMapper.FilterHeuristic.values()),
                randomBoolean()
            )
        );
        assertThat(e.getMessage(), containsString("The [dot_product] similarity can only be used with unit-length vectors."));

        DenseVectorFieldType cosineField = new DenseVectorFieldType(
            "f",
            IndexVersion.current(),
            FLOAT,
            BBQ_MIN_DIMS,
            true,
            VectorSimilarity.COSINE,
            randomIndexOptionsAll(),
            Collections.emptyMap(),
            false
        );
        e = expectThrows(
            IllegalArgumentException.class,
            () -> cosineField.createKnnQuery(
                VectorData.fromFloats(new float[BBQ_MIN_DIMS]),
                10,
                10,
                10f,
                null,
                null,
                null,
                null,
                randomFrom(DenseVectorFieldMapper.FilterHeuristic.values()),
                randomBoolean()
            )
        );
        assertThat(e.getMessage(), containsString("The [cosine] similarity does not support vectors with zero magnitude."));
    }

    public void testCosineKnnQueryNormalizesNearUnitVectors() {
        DenseVectorFieldType field = new DenseVectorFieldType(
            "f",
            IndexVersion.current(),
            FLOAT,
            2,
            true,
            VectorSimilarity.COSINE,
            new DenseVectorFieldMapper.HnswIndexOptions(16, 100, -1, false),
            Collections.emptyMap(),
            false
        );
        for (float scale : new float[] { 0.9996f, 1.0f, 1.0004f }) {
            float[] queryVector = { scale, 0.0f };
            Query query = field.createKnnQuery(
                VectorData.fromFloats(queryVector),
                2,
                64,
                null,
                null,
                null,
                scale > 1.0f ? 0.80016f : 0.79984f,
                null,
                randomFrom(DenseVectorFieldMapper.FilterHeuristic.values()),
                false
            );
            var similarityQuery = asInstanceOf(VectorSimilarityQuery.class, query);
            var innerQuery = asInstanceOf(KnnFloatVectorQuery.class, similarityQuery.getInnerKnnQuery());
            assertArrayEquals(new float[] { 1.0f, 0.0f }, innerQuery.getTargetCopy(), 0.0f);
            assertEquals(scale, queryVector[0], 0.0f);
        }
    }

    public void testCreateKnnQueryMaxDims() {
        {   // float type with 4096 dims
            DenseVectorFieldType fieldWith4096dims = new DenseVectorFieldType(
                "f",
                IndexVersion.current(),
                FLOAT,
                4096,
                true,
                VectorSimilarity.COSINE,
                randomIndexOptionsAll(),
                Collections.emptyMap(),
                false
            );
            float[] queryVector = new float[4096];
            for (int i = 0; i < 4096; i++) {
                queryVector[i] = randomFloat();
            }
            Query query = fieldWith4096dims.createKnnQuery(
                VectorData.fromFloats(queryVector),
                10,
                10,
                10f,
                null,
                null,
                null,
                null,
                randomFrom(DenseVectorFieldMapper.FilterHeuristic.values()),
                randomBoolean()
            );
            if (query instanceof RescoreKnnVectorQuery rescoreKnnVectorQuery) {
                query = rescoreKnnVectorQuery.innerQuery();
            }
            if (fieldWith4096dims.getIndexOptions().isFlat()) {
                assertThat(query, instanceOf(DenseVectorQuery.Floats.class));
            } else {
                assertThat(query, anyOf(instanceOf(KnnFloatVectorQuery.class), instanceOf(IVFKnnFloatVectorQuery.class)));
            }
        }

        {   // byte type with 4096 dims
            DenseVectorFieldType fieldWith4096dims = new DenseVectorFieldType(
                "f",
                IndexVersion.current(),
                BYTE,
                4096,
                true,
                VectorSimilarity.COSINE,
                randomIndexOptionsNonQuantized(),
                Collections.emptyMap(),
                false
            );
            byte[] queryVector = new byte[4096];
            for (int i = 0; i < 4096; i++) {
                queryVector[i] = randomByte();
            }
            VectorData vectorData = VectorData.fromBytes(queryVector);
            Query query = fieldWith4096dims.createKnnQuery(
                vectorData,
                10,
                10,
                10f,
                null,
                null,
                null,
                null,
                randomFrom(DenseVectorFieldMapper.FilterHeuristic.values()),
                randomBoolean()
            );
            if (fieldWith4096dims.getIndexOptions().isFlat()) {
                assertThat(query, instanceOf(DenseVectorQuery.Bytes.class));
            } else {
                assertThat(query, instanceOf(ESKnnByteVectorQuery.class));
            }
        }
    }

    public void testByteCreateKnnQuery() {
        DenseVectorFieldType unindexedField = new DenseVectorFieldType(
            "f",
            IndexVersion.current(),
            BYTE,
            3,
            false,
            VectorSimilarity.COSINE,
            randomIndexOptionsNonQuantized(),
            Collections.emptyMap(),
            false
        );
        IllegalArgumentException e = expectThrows(
            IllegalArgumentException.class,
            () -> unindexedField.createKnnQuery(
                VectorData.fromFloats(new float[] { 0.3f, 0.1f, 1.0f }),
                10,
                10,
                10f,
                null,
                null,
                null,
                null,
                randomFrom(DenseVectorFieldMapper.FilterHeuristic.values()),
                randomBoolean()
            )
        );
        assertThat(e.getMessage(), containsString("to perform knn search on field [f], its mapping must have [index] set to [true]"));

        DenseVectorFieldType cosineField = new DenseVectorFieldType(
            "f",
            IndexVersion.current(),
            BYTE,
            3,
            true,
            VectorSimilarity.COSINE,
            randomIndexOptionsNonQuantized(),
            Collections.emptyMap(),
            false
        );
        e = expectThrows(
            IllegalArgumentException.class,
            () -> cosineField.createKnnQuery(
                VectorData.fromFloats(new float[] { 0.0f, 0.0f, 0.0f }),
                10,
                10,
                10f,
                null,
                null,
                null,
                null,
                randomFrom(DenseVectorFieldMapper.FilterHeuristic.values()),
                randomBoolean()
            )
        );
        assertThat(e.getMessage(), containsString("The [cosine] similarity does not support vectors with zero magnitude."));

        e = expectThrows(
            IllegalArgumentException.class,
            () -> cosineField.createKnnQuery(
                VectorData.fromBytes(new byte[] { 0, 0, 0 }),
                10,
                10,
                10f,
                null,
                null,
                null,
                null,
                randomFrom(DenseVectorFieldMapper.FilterHeuristic.values()),
                randomBoolean()
            )
        );
        assertThat(e.getMessage(), containsString("The [cosine] similarity does not support vectors with zero magnitude."));
    }

    public void testRescoreOversampleUsedWithoutQuantization() {
        DenseVectorFieldMapper.ElementType elementType = randomFrom(FLOAT, BYTE);
        DenseVectorFieldType nonQuantizedField = new DenseVectorFieldType(
            "f",
            IndexVersion.current(),
            elementType,
            3,
            true,
            VectorSimilarity.COSINE,
            randomIndexOptionsNonQuantized(),
            Collections.emptyMap(),
            false
        );

        Query knnQuery = nonQuantizedField.createKnnQuery(
            VectorData.fromBytes(new byte[] { 1, 4, 10 }),
            10,
            100,
            10f,
            randomFloatBetween(1.0F, 10.0F, false),
            null,
            null,
            null,
            randomFrom(DenseVectorFieldMapper.FilterHeuristic.values()),
            randomBoolean()
        );

        if (elementType == BYTE) {
            if (nonQuantizedField.getIndexOptions().isFlat()) {
                assertThat(knnQuery, instanceOf(DenseVectorQuery.Bytes.class));
            } else {
                ESKnnByteVectorQuery knnByteVectorQuery = (ESKnnByteVectorQuery) knnQuery;
                assertThat(knnByteVectorQuery.getK(), is(100));
                assertThat(knnByteVectorQuery.kParam(), is(10));
            }
        } else {
            if (nonQuantizedField.getIndexOptions().isFlat()) {
                assertThat(knnQuery, instanceOf(DenseVectorQuery.Floats.class));
            } else {
                ESKnnFloatVectorQuery knnFloatVectorQuery = (ESKnnFloatVectorQuery) knnQuery;
                assertThat(knnFloatVectorQuery.getK(), is(100));
                assertThat(knnFloatVectorQuery.k(), is(10));
            }
        }
    }

    public void testRescoreOversampleModifiesNumCandidates() {
        DenseVectorFieldType fieldType = new DenseVectorFieldType(
            "f",
            IndexVersion.current(),
            FLOAT,
            3,
            true,
            VectorSimilarity.COSINE,
            randomIndexOptionsHnswQuantized(),
            Collections.emptyMap(),
            false
        );

        // Total results is k, internal k is multiplied by oversample
        checkRescoreQueryParameters(fieldType, 10, 200, 10f, 2.5F, 25, 200, 10);
        // If numCands < k, update numCands to k
        checkRescoreQueryParameters(fieldType, 10, 20, 10f, 2.5F, 25, 25, 10);
        // Oversampling limits for k
        checkRescoreQueryParameters(fieldType, 1000, 1000, 10f, 11.0F, OVERSAMPLE_LIMIT, OVERSAMPLE_LIMIT, 1000);
    }

    public void testRescoreOversampleQueryOverrides() {
        // verify we can override to `0`
        DenseVectorFieldType fieldType = new DenseVectorFieldType(
            "f",
            IndexVersion.current(),
            FLOAT,
            3,
            true,
            VectorSimilarity.COSINE,
            randomIndexOptionsHnswQuantized(new DenseVectorFieldMapper.RescoreVector(randomFloatBetween(1.1f, 9.9f, false))),
            Collections.emptyMap(),
            false
        );
        Query query = fieldType.createKnnQuery(
            VectorData.fromFloats(new float[] { 1, 4, 10 }),
            10,
            100,
            10f,
            0f,
            null,
            null,
            null,
            randomFrom(DenseVectorFieldMapper.FilterHeuristic.values()),
            randomBoolean()
        );
        if (fieldType.getIndexOptions().isFlat()) {
            assertThat(query, instanceOf(DenseVectorQuery.Floats.class));
        } else {
            assertThat(query, instanceOf(ESKnnFloatVectorQuery.class));
        }

        // verify we can override a `0` to a positive number
        fieldType = new DenseVectorFieldType(
            "f",
            IndexVersion.current(),
            FLOAT,
            3,
            true,
            VectorSimilarity.COSINE,
            randomIndexOptionsHnswQuantized(new DenseVectorFieldMapper.RescoreVector(0)),
            Collections.emptyMap(),
            false
        );
        query = fieldType.createKnnQuery(
            VectorData.fromFloats(new float[] { 1, 4, 10 }),
            10,
            100,
            10f,
            2f,
            null,
            null,
            null,
            randomFrom(DenseVectorFieldMapper.FilterHeuristic.values()),
            randomBoolean()
        );
        assertThat(query, instanceOf(RescoreKnnVectorQuery.class));
        RescoreKnnVectorQuery rescoreKnnVectorQuery = (RescoreKnnVectorQuery) query;
        assertThat(rescoreKnnVectorQuery.k(), equalTo(10));
        Query innerQuery = rescoreKnnVectorQuery.innerQuery();
        if (innerQuery instanceof ESKnnFloatVectorQuery esKnnFloatVectorQuery) {
            assertThat(esKnnFloatVectorQuery.k(), equalTo(20));
        }
    }

    public void testFilterSearchThreshold() {
        List<Tuple<DenseVectorFieldMapper.ElementType, Function<Query, KnnSearchStrategy>>> cases = List.of(
            Tuple.tuple(FLOAT, q -> ((ESKnnFloatVectorQuery) q).getStrategy()),
            Tuple.tuple(BFLOAT16, q -> ((ESKnnFloatVectorQuery) q).getStrategy()),
            Tuple.tuple(BYTE, q -> ((ESKnnByteVectorQuery) q).getStrategy()),
            Tuple.tuple(BIT, q -> ((ESKnnByteVectorQuery) q).getStrategy())
        );
        for (var tuple : cases) {
            DenseVectorFieldType fieldType = new DenseVectorFieldType(
                "f",
                IndexVersion.current(),
                tuple.v1(),
                tuple.v1() == BIT ? 3 * 8 : 3,
                true,
                VectorSimilarity.COSINE,
                randomIndexOptionsHnswQuantized(),
                Collections.emptyMap(),
                false
            );

            // Test with a filter search threshold
            Query query = fieldType.createKnnQuery(
                VectorData.fromFloats(new float[] { 1, 4, 10 }),
                10,
                100,
                10f,
                0f,
                null,
                null,
                null,
                DenseVectorFieldMapper.FilterHeuristic.FANOUT,
                randomBoolean()
            );
            KnnSearchStrategy strategy = tuple.v2().apply(query);
            if (strategy != null) {
                assertThat(strategy, instanceOf(KnnSearchStrategy.Hnsw.class));
                assertThat(((KnnSearchStrategy.Hnsw) strategy).filteredSearchThreshold(), equalTo(0));

                query = fieldType.createKnnQuery(
                    VectorData.fromFloats(new float[] { 1, 4, 10 }),
                    10,
                    100,
                    10f,
                    0f,
                    null,
                    null,
                    null,
                    DenseVectorFieldMapper.FilterHeuristic.ACORN,
                    randomBoolean()
                );
                strategy = tuple.v2().apply(query);
                if (strategy != null) {
                    assertThat(strategy, instanceOf(KnnSearchStrategy.Hnsw.class));
                    assertThat(((KnnSearchStrategy.Hnsw) strategy).filteredSearchThreshold(), equalTo(60));
                }
            }
        }
    }

    private static void checkRescoreQueryParameters(
        DenseVectorFieldType fieldType,
        int k,
        int candidates,
        Float visitPercentage,
        float oversample,
        int expectedK,
        int expectedCandidates,
        int expectedResults
    ) {
        Query query = fieldType.createKnnQuery(
            VectorData.fromFloats(new float[] { 1, 4, 10 }),
            k,
            candidates,
            visitPercentage,
            oversample,
            null,
            null,
            null,
            randomFrom(DenseVectorFieldMapper.FilterHeuristic.values()),
            randomBoolean()
        );
        RescoreKnnVectorQuery rescoreQuery = (RescoreKnnVectorQuery) query;
        Query innerQuery = rescoreQuery.innerQuery();
        ESKnnFloatVectorQuery knnQuery = (ESKnnFloatVectorQuery) innerQuery;
        assertThat("Unexpected total results", rescoreQuery.k(), equalTo(expectedResults));
        assertThat("Unexpected candidates", knnQuery.getK(), equalTo(expectedCandidates));
        assertThat("Unexpected k parameter", knnQuery.k(), equalTo(expectedK));
    }

    public void testBBQIVFSearchesSelectedSlices() {
        BitSetProducer parentFilter = random().nextBoolean() ? null : context -> null;
        Query query = createSliceAwareKnnQuery(createBBQIVFFloatFieldType(), null, parentFilter, true, SliceSelection.of(List.of("s1")));
        assertThat(query, instanceOf(parentFilter == null ? IVFKnnFloatSlicedVectorQuery.class : SLICED_NESTED_QUERY));
        assertThat(query.toString("ignored"), containsString(SliceIndexing.SLICE_KEY_FIELD_NAME + "=[s1]"));

        query = createSliceAwareKnnQuery(createBBQIVFFloatFieldType(), null, parentFilter, true, SliceSelection.of(List.of("s1", "s2")));
        assertThat(query, instanceOf(parentFilter == null ? IVFKnnFloatSlicedVectorQuery.class : SLICED_NESTED_QUERY));
        assertThat(query.toString("ignored"), containsString(SliceIndexing.SLICE_KEY_FIELD_NAME + "=[s1,s2]"));
    }

    /**
     * The vector format of an index without slices is not partitioned, whatever the request selects.
     */
    public void testBBQIVFIgnoresSlicesWhenIndexHasNone() {
        BitSetProducer parentFilter = random().nextBoolean() ? null : context -> null;
        SliceSelection slices = randomFrom(SliceSelection.UNSPECIFIED, SliceSelection.of(List.of("s1")));
        Query query = createSliceAwareKnnQuery(createBBQIVFFloatFieldType(), null, parentFilter, false, slices);
        assertThat(query, not(instanceOf(IVFKnnFloatSlicedVectorQuery.class)));
        assertThat(query, not(instanceOf(SLICED_NESTED_QUERY)));
        assertThat(
            query,
            instanceOf(parentFilter == null ? IVFKnnFloatVectorQuery.class : DiversifyingChildrenIVFKnnFloatVectorQuery.class)
        );
    }

    /**
     * A vector format that does not partition the vectors by slice restricts the search through the filter of the query, so
     * that the nearest neighbours are selected among the documents of the requested slices.
     */
    public void testNonPartitionedFormatFiltersBySlice() {
        SliceSelection slices = SliceSelection.of(List.of("s1"));

        KnnFloatVectorQuery floatQuery = (KnnFloatVectorQuery) createSliceAwareKnnQuery(
            createHnswFieldType(FLOAT),
            null,
            null,
            true,
            slices
        );
        assertThat(floatQuery.getFilter().toString(), equalTo(SliceIndexing.SLICE_KEY_FIELD_NAME + ":s1"));

        Query userFilter = new TermQuery(new Term("color", "red"));
        floatQuery = (KnnFloatVectorQuery) createSliceAwareKnnQuery(createHnswFieldType(FLOAT), userFilter, null, true, slices);
        assertThat(floatQuery.getFilter().toString(), equalTo("#color:red #" + SliceIndexing.SLICE_KEY_FIELD_NAME + ":s1"));

        KnnByteVectorQuery byteQuery = (KnnByteVectorQuery) createSliceAwareKnnQuery(createHnswFieldType(BYTE), null, null, true, slices);
        assertThat(byteQuery.getFilter().toString(), equalTo(SliceIndexing.SLICE_KEY_FIELD_NAME + ":s1"));

        KnnByteVectorQuery bitQuery = (KnnByteVectorQuery) createSliceAwareKnnQuery(
            createHnswFieldType(BIT),
            userFilter,
            null,
            true,
            slices
        );
        assertThat(bitQuery.getFilter().toString(), equalTo("#color:red #" + SliceIndexing.SLICE_KEY_FIELD_NAME + ":s1"));
    }

    /**
     * On a slice-enabled index the search needs the names of the slices to visit, whatever the vector format. Selecting
     * every slice does not name them.
     */
    public void testRequiresSlicesToBeSelected() {
        for (DenseVectorFieldType fieldType : List.of(
            createBBQIVFFloatFieldType(),
            createHnswFieldType(FLOAT),
            createHnswFieldType(BYTE)
        )) {
            SearchSliceMissingException e = expectThrows(
                SearchSliceMissingException.class,
                () -> createSliceAwareKnnQuery(fieldType, null, null, true, SliceSelection.UNSPECIFIED)
            );
            assertThat(
                e.getMessage(),
                equalTo(
                    "[_slice] is required when [index.slice.enabled] is true for knn search on field [f]: "
                        + "at least one targeted index is slice-enabled"
                )
            );
        }
    }

    public void testNonPartitionedFormatIgnoresSlicesWhenIndexHasNone() {
        KnnFloatVectorQuery query = (KnnFloatVectorQuery) createSliceAwareKnnQuery(
            createHnswFieldType(FLOAT),
            null,
            null,
            false,
            SliceSelection.of(List.of("s1"))
        );
        assertNull(query.getFilter());
    }

    private static final Class<? extends Query> SLICED_NESTED_QUERY = DiversifyingChildrenIVFKnnFloatSlicedVectorQuery.class;

    /**
     * Builds the query with post-filtering turned off: the slice tests inspect the bare kNN query and the filter it carries,
     * which post-filtering would wrap in a {@code PostFilterKnnQuery}.
     */
    private static Query createSliceAwareKnnQuery(
        DenseVectorFieldType fieldType,
        Query filter,
        BitSetProducer parentFilter,
        boolean sliceEnabled,
        SliceSelection slices
    ) {
        int dims = fieldType.getVectorDimensions();
        final VectorData queryVector;
        if (fieldType.getElementType() == FLOAT) {
            queryVector = VectorData.fromFloats(testQueryVector(dims));
        } else {
            byte[] bytes = new byte[fieldType.getElementType() == BIT ? dims / Byte.SIZE : dims];
            bytes[0] = 1;
            queryVector = VectorData.fromBytes(bytes);
        }
        return fieldType.createKnnQuery(
            queryVector,
            5,
            10,
            10f,
            null,
            filter,
            null,
            parentFilter,
            randomFrom(DenseVectorFieldMapper.FilterHeuristic.values()),
            randomBoolean(),
            1.0f,
            sliceContext(sliceEnabled, slices)
        );
    }

    /**
     * The field type only reads the index settings, the slice selection and the slice filter of the context. A mock stands in
     * for the real context because building one requires a mapper service and a shard; the slice filter it would build is
     * covered by the tests of the context itself.
     */
    private static SearchExecutionContext sliceContext(boolean sliceEnabled, SliceSelection slices) {
        if (sliceEnabled) {
        }
        SearchExecutionContext context = mock(SearchExecutionContext.class);
        Settings settings = Settings.builder().put(IndexSettings.SLICE_ENABLED.getKey(), sliceEnabled).build();
        when(context.getIndexSettings()).thenReturn(IndexSettingsModule.newIndexSettings("test", settings));
        when(context.sliceSelection()).thenReturn(slices);
        if (slices.isRestricted()) {
            when(context.sliceFilter()).thenReturn(
                new TermQuery(new Term(SliceIndexing.SLICE_KEY_FIELD_NAME, String.join(",", slices.names())))
            );
        }
        return context;
    }

    private static DenseVectorFieldType createHnswFieldType(DenseVectorFieldMapper.ElementType elementType) {
        return new DenseVectorFieldType(
            "f",
            IndexVersion.current(),
            elementType,
            64,
            true,
            elementType == BIT ? VectorSimilarity.L2_NORM : VectorSimilarity.COSINE,
            null,
            Collections.emptyMap(),
            false
        );
    }

    private static DenseVectorFieldType createBBQIVFFloatFieldType() {
        DenseVectorFieldMapper.BBQIVFIndexOptions indexOptions = new DenseVectorFieldMapper.BBQIVFIndexOptions(
            MIN_VECTORS_PER_CLUSTER,
            -1,
            10.0d,
            false,
            null,
            IndexVersion.current(),
            false,
            1,
            true,
            null,
            DenseVectorFieldMapper.BBQIVFIndexOptions.QuantizationType.OSQ,
            false
        );
        return new DenseVectorFieldType(
            "f",
            IndexVersion.current(),
            FLOAT,
            64,
            true,
            VectorSimilarity.COSINE,
            indexOptions,
            Collections.emptyMap(),
            false
        );
    }

    /**
     * Before any vector is indexed the field loads as all nulls. That is the right answer for a similarity, but not for
     * presence, which must be false rather than null.
     */
    public void testLoaderConfigSupportWithNoVectorsIndexed() {
        DenseVectorFieldType ft = new DenseVectorFieldType(
            "f",
            IndexVersion.current(),
            FLOAT,
            null,
            indexed,
            VectorSimilarity.COSINE,
            indexed ? randomIndexOptionsAll() : null,
            Collections.emptyMap(),
            false
        );
        MappedFieldType.FieldExtractPreference preference = MappedFieldType.FieldExtractPreference.NONE;
        assertTrue(ft.supportsBlockLoaderConfig(cosineConfig(), preference));
        assertFalse(
            ft.supportsBlockLoaderConfig(
                new BlockLoaderFunctionConfig.JustFunction(BlockLoaderFunctionConfig.Function.IS_NOT_NULL),
                preference
            )
        );
    }

    /** A field of bytes can only compare a query vector of bytes, a field of floats compares any. */
    public void testLoaderConfigSupportDependsOnTheElementType() {
        MappedFieldType.FieldExtractPreference preference = MappedFieldType.FieldExtractPreference.NONE;
        DenseVectorFieldMapper.VectorSimilarityFunctionConfig withBytes = cosineConfig(new byte[] { 1, 2, 3 });
        DenseVectorFieldMapper.VectorSimilarityFunctionConfig withoutBytes = cosineConfig(null);
        for (var elementType : List.of(BYTE, BIT)) {
            DenseVectorFieldType ft = indexedField(elementType);
            assertTrue(ft.supportsBlockLoaderConfig(withBytes, preference));
            assertFalse(ft.supportsBlockLoaderConfig(withoutBytes, preference));
        }
        for (var elementType : List.of(FLOAT, BFLOAT16)) {
            DenseVectorFieldType ft = indexedField(elementType);
            assertTrue(ft.supportsBlockLoaderConfig(withBytes, preference));
            assertTrue(ft.supportsBlockLoaderConfig(withoutBytes, preference));
        }
    }

    private static DenseVectorFieldType indexedField(DenseVectorFieldMapper.ElementType elementType) {
        return new DenseVectorFieldType(
            "f",
            IndexVersion.current(),
            elementType,
            elementType == BIT ? 24 : 3,
            true,
            VectorSimilarity.COSINE,
            new DenseVectorFieldMapper.FlatIndexOptions(false),
            Collections.emptyMap(),
            false
        );
    }

    /** A similarity config for a loader. The stub stands in for the similarity functions of ES|QL, which are not on this classpath. */
    private static DenseVectorFieldMapper.VectorSimilarityFunctionConfig cosineConfig() {
        return cosineConfig(null);
    }

    private static DenseVectorFieldMapper.VectorSimilarityFunctionConfig cosineConfig(byte[] vectorAsBytes) {
        DenseVectorFieldMapper.SimilarityFunction cosine = new DenseVectorFieldMapper.SimilarityFunction() {
            @Override
            public float calculateSimilarity(float[] leftVector, float[] rightVector) {
                throw new UnsupportedOperationException();
            }

            @Override
            public float calculateSimilarity(byte[] leftVector, byte[] rightVector) {
                throw new UnsupportedOperationException();
            }

            @Override
            public BlockLoaderFunctionConfig.Function function() {
                return BlockLoaderFunctionConfig.Function.V_COSINE;
            }
        };
        return new DenseVectorFieldMapper.VectorSimilarityFunctionConfig(cosine, new float[] { 1, 2, 3 }, vectorAsBytes);
    }

    private static float[] testQueryVector(int dims) {
        float[] vector = new float[dims];
        vector[0] = 1.0f;
        return vector;
    }
}

/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.codec.vectors;

<<<<<<< HEAD
import org.apache.lucene.index.VectorEncoding;
=======
import com.carrotsearch.randomizedtesting.annotations.Listeners;

>>>>>>> aa576674c5af7cf307ead7173cbfd14b93ac67c0
import org.apache.lucene.tests.index.BaseKnnVectorsFormatTestCase;
import org.apache.lucene.tests.util.LuceneTestCase;
import org.elasticsearch.common.logging.LogConfigurator;
import org.elasticsearch.test.junit.listener.ReproduceInfoPrinter;
import org.elasticsearch.test.junit.runner.ESRandomizedRunner;
import org.junit.runner.RunWith;

/**
 * Common superclass for every Elasticsearch {@code KnnVectorsFormat} test, sitting between our
 * {@code getCodec()}-implementing test classes and Lucene's {@link BaseKnnVectorsFormatTestCase}.
 *
 * <p>Anything Elasticsearch-specific that every vector format test should get "for free" belongs here,
 * rather than being duplicated (or, worse, forgotten) in individual {@code *FormatTests} classes: it
 * runs for every format under test simply because the class extends this one, with no per-format
 * opt-in required.
 */
@Listeners(ReproduceInfoPrinter.class)
@LuceneTestCase.SuppressReproduceLine
@RunWith(ESRandomizedRunner.class)
public abstract class ESBaseKnnVectorsFormatTestCase extends BaseKnnVectorsFormatTestCase {

    static {
        LogConfigurator.configureESLogging(); // native access requires logging to be initialized
    }

    /**
     * Elasticsearch knn formats store float32, byte, or ES bfloat16 (as {@link VectorEncoding#FLOAT32}).
     * Lucene 11's default hook also picks IEEE {@link VectorEncoding#FLOAT16}, which no ES format
     * implements.
     */
    // TODO: LUCENE11 (https://github.com/elastic/elasticsearch/issues/163176):
    // drop this override once dense_vector has an IEEE FLOAT16 element type and
    // knn formats implement Float16VectorValues / short[] search. Until then Lucene's default
    // randomVectorEncoding() writes FLOAT16 fields that our codecs reject with UOE.
    @Override
    protected VectorEncoding randomVectorEncoding() {
        VectorEncoding encoding;
        do {
            encoding = super.randomVectorEncoding();
        } while (encoding == VectorEncoding.FLOAT16);
        return encoding;
    }
}

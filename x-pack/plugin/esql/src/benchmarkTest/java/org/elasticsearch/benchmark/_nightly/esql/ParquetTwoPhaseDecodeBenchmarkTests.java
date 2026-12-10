/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.benchmark._nightly.esql;

import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.elasticsearch.common.logging.Loggers;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.test.MockLog;

public class ParquetTwoPhaseDecodeBenchmarkTests extends ESTestCase {

    private static final String ITERATOR = "org.elasticsearch.xpack.esql.datasource.parquet.OptimizedParquetColumnIterator";

    public void test() {
        Logger log = LogManager.getLogger(ITERATOR);
        Level previous = log.getLevel();
        Loggers.setLevel(log, Level.DEBUG);
        try {
            // Shuffled cells, and clustered at 90%, fetch every projection page. Clustered at 75% and
            // below page-filters. The self-test fixture is one row group, so the counter in the log is 1.
            MockLog.assertThatLogger(
                ParquetTwoPhaseDecodeBenchmark::selfTest,
                ITERATOR,
                new MockLog.SeenEventExpectation("full projection fetch", ITERATOR, Level.DEBUG, "full-projection-fetch [1]"),
                new MockLog.SeenEventExpectation("page skipping", ITERATOR, Level.DEBUG, "page-skipping [1]")
            );
        } finally {
            Loggers.setLevel(log, previous);
        }
    }
}

/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources;

import org.elasticsearch.xpack.esql.datasources.spi.FormatReader;
import org.elasticsearch.xpack.esql.datasources.spi.ListExpansionContractTestCase;
import org.elasticsearch.xpack.esql.datasources.spi.StorageObject;

import java.util.List;

/** The shared expansion cases against the reader the planning side's tests read with. */
public class InMemoryExpandingFormatReaderContractTests extends ListExpansionContractTestCase {

    @Override
    protected FormatReader newReader() {
        return new InMemoryExpandingFormatReader(blockFactory());
    }

    @Override
    protected StorageObject writeFile(List<Row> rows, ItemsShape shape) {
        return new InMemoryExpandingFormatReader.RowsObject(rows, shape);
    }
}

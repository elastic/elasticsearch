/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */
package org.elasticsearch.xpack.esql.datasources;

import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.ReferenceAttribute;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.datasource.gzip.GzipDecompressionCodec;
import org.elasticsearch.xpack.esql.datasources.spi.ErrorPolicy;
import org.elasticsearch.xpack.esql.datasources.spi.FormatReader;
import org.elasticsearch.xpack.esql.datasources.spi.NestedRead;
import org.elasticsearch.xpack.esql.datasources.spi.SourceOperatorContext;
import org.elasticsearch.xpack.esql.datasources.spi.StoragePath;
import org.elasticsearch.xpack.esql.datasources.spi.StorageProvider;

import java.util.List;
import java.util.Map;

import static org.hamcrest.Matchers.equalTo;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/** Where a dataset's nested reads are refused before any file is opened: by a reader, or a source, that cannot honour them. */
public class AsyncExternalSourceOperatorFactoryNestedReadTests extends ESTestCase {

    private static final List<NestedRead> ITEMS = List.of(new NestedRead("items", List.of(new NestedRead.Leaf("sku", DataType.KEYWORD))));

    /** A reader that does not say it honours nested reads would return pages without their blocks, so it is refused. */
    public void testReaderWithoutNestedReadsRefused() {
        FormatReader reader = reader("csv", false);
        IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> builder(reader).nestedReads(ITEMS).build());
        assertThat(e.getMessage(), equalTo("NESTED_EXPAND over a dataset is not supported for the [csv] format"));
        // The same reader serves a read without them
        builder(reader).build();
        builder(reader("parquet", true)).nestedReads(ITEMS).build();
    }

    /**
     * The compression wrapper hands the read context to the reader it wraps unchanged, so it honours nested reads exactly
     * when that reader does.
     */
    public void testCompressionWrapperAnswersAsItsReader() {
        for (boolean supports : new boolean[] { true, false }) {
            FormatReader wrapped = new CompressionDelegatingFormatReader(reader("inner", supports), new GzipDecompressionCodec());
            assertThat(wrapped.supportsNestedRead(), equalTo(supports));
        }
    }

    /** Only the file source hands nested reads to a format reader; any other source is refused them. */
    public void testNonFileSourceRefused() {
        OperatorFactoryRegistry registry = new OperatorFactoryRegistry(Map.of(), Map.of("legacy", context -> null), Runnable::run);
        SourceOperatorContext context = SourceOperatorContext.builder()
            .sourceType("legacy")
            .path(StoragePath.of("s3://bucket/data.parquet"))
            .batchSize(10)
            .executor(Runnable::run)
            .nestedReads(ITEMS)
            .build();
        IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> registry.factory(context));
        assertThat(e.getMessage(), equalTo("NESTED_EXPAND over a dataset cannot be read through the [legacy] source"));
    }

    private static FormatReader reader(String name, boolean supportsNestedRead) {
        FormatReader reader = mock(FormatReader.class);
        when(reader.formatName()).thenReturn(name);
        when(reader.defaultErrorPolicy()).thenReturn(ErrorPolicy.STRICT);
        when(reader.supportsNestedRead()).thenReturn(supportsNestedRead);
        return reader;
    }

    private static AsyncExternalSourceOperatorFactory.Builder builder(FormatReader reader) {
        List<Attribute> attributes = List.of(new ReferenceAttribute(Source.EMPTY, "id", DataType.LONG));
        return AsyncExternalSourceOperatorFactory.builder(
            mock(StorageProvider.class),
            reader,
            StoragePath.of("s3://bucket/data.parquet"),
            attributes,
            100,
            10,
            Runnable::run
        );
    }
}

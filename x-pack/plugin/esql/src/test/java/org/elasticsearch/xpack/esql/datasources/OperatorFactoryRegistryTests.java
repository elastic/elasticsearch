/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources;

import org.elasticsearch.compute.operator.SourceOperator;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.datasources.spi.DatasetField;
import org.elasticsearch.xpack.esql.datasources.spi.ElementRead;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalSourceFactory;
import org.elasticsearch.xpack.esql.datasources.spi.SourceMetadata;
import org.elasticsearch.xpack.esql.datasources.spi.SourceOperatorContext;
import org.elasticsearch.xpack.esql.datasources.spi.SourceOperatorFactoryProvider;
import org.elasticsearch.xpack.esql.datasources.spi.StoragePath;

import java.util.List;
import java.util.Map;

import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.sameInstance;
import static org.mockito.Mockito.mock;

/**
 * Only the file source packs a list column's elements into its channel, so a request for them is refused for any other source:
 * the operator it builds would read the column's values or nulls, which read as rows without elements.
 */
public class OperatorFactoryRegistryTests extends ESTestCase {

    private static final ElementRead ITEMS = new ElementRead("items", List.of(DatasetField.value("sku", DataType.KEYWORD, true)));

    public void testSourceWithItsOwnOperatorFactoryIsRefusedAnElementRequest() {
        SourceOperator.SourceOperatorFactory built = mock(SourceOperator.SourceOperatorFactory.class);
        OperatorFactoryRegistry registry = new OperatorFactoryRegistry(
            Map.of("table", new OwnOperatorSource(c -> built)),
            Map.of(),
            r -> r.run()
        );

        assertThat(registry.factory(context("table", List.of())), sameInstance(built));
        IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> registry.factory(context("table", List.of(ITEMS))));
        assertThat(e.getMessage(), equalTo("source type [table] cannot read the elements of [items]"));
    }

    public void testPluginOperatorFactoryIsRefusedAnElementRequest() {
        SourceOperator.SourceOperatorFactory built = mock(SourceOperator.SourceOperatorFactory.class);
        OperatorFactoryRegistry registry = new OperatorFactoryRegistry(Map.of(), Map.of("plugin", c -> built), r -> r.run());

        assertThat(registry.factory(context("plugin", List.of())), sameInstance(built));
        IllegalArgumentException e = expectThrows(
            IllegalArgumentException.class,
            () -> registry.factory(context("plugin", List.of(ITEMS)))
        );
        assertThat(e.getMessage(), equalTo("source type [plugin] cannot read the elements of [items]"));
    }

    private static SourceOperatorContext context(String sourceType, List<ElementRead> elementReads) {
        return SourceOperatorContext.builder()
            .sourceType(sourceType)
            .path(StoragePath.of("s3://bucket/data.parquet"))
            .executor(r -> r.run())
            .elementReads(elementReads)
            .build();
    }

    /** A source that builds its own operators, as a table catalog may, rather than through the file source. */
    private record OwnOperatorSource(SourceOperatorFactoryProvider provider) implements ExternalSourceFactory {
        @Override
        public String type() {
            return "table";
        }

        @Override
        public boolean canHandle(String location) {
            return true;
        }

        @Override
        public SourceMetadata resolveMetadata(String location, Map<String, Object> config) {
            throw new UnsupportedOperationException();
        }

        @Override
        public void validateConfig(String location, Map<String, Object> config) {}

        @Override
        public SourceOperatorFactoryProvider operatorFactory() {
            return provider;
        }
    }
}

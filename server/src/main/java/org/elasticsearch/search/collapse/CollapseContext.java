/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */
package org.elasticsearch.search.collapse;

import org.apache.lucene.search.FieldDoc;
import org.apache.lucene.search.Sort;
import org.elasticsearch.index.mapper.MappedFieldType;
import org.elasticsearch.lucene.grouping.SinglePassGroupingCollector;

/**
 * Context used for field collapsing
 */
public class CollapseContext {
    /**
     * Creates the collector for one collapse. The field's mapping decides how its doc values are read, so
     * {@link CollapseBuilder} binds that decision into the factory and the context carries no per-type state.
     */
    @FunctionalInterface
    public interface CollectorFactory {
        SinglePassGroupingCollector<?> create(Sort sort, int topN, FieldDoc after);
    }

    private final String fieldName;
    private final MappedFieldType fieldType;
    private final CollectorFactory collectorFactory;

    public CollapseContext(String fieldName, MappedFieldType fieldType, CollectorFactory collectorFactory) {
        this.fieldName = fieldName;
        this.fieldType = fieldType;
        this.collectorFactory = collectorFactory;
    }

    /**
     * The requested field name to collapse on.
     */
    public String getFieldName() {
        return fieldName;
    }

    /** The field type used for collapsing **/
    public MappedFieldType getFieldType() {
        return fieldType;
    }

    public SinglePassGroupingCollector<?> createTopDocs(Sort sort, int topN, FieldDoc after) {
        return collectorFactory.create(sort, topN, after);
    }
}

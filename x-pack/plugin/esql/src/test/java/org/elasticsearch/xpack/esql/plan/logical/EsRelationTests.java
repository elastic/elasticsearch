/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.plan.logical;

import org.elasticsearch.index.IndexMode;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.index.IndexProperties;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;

public class EsRelationTests extends ESTestCase {

    private static EsRelation relation(IndexMode relationMode, IndexMode... indexModes) {
        Map<String, IndexProperties> properties = new LinkedHashMap<>();
        for (int i = 0; i < indexModes.length; i++) {
            properties.put("index-" + i, new IndexProperties(indexModes[i], 1));
        }
        return new EsRelation(Source.EMPTY, "index-*", relationMode, Map.of(), Map.of(), properties, List.of());
    }

    public void testIndexModesComeFromTheIndicesAndNotFromTheRelation() {
        EsRelation relation = relation(IndexMode.STANDARD, IndexMode.LOGSDB, IndexMode.LOGSDB, IndexMode.TIME_SERIES);
        assertThat(relation.resolvedIndexModes(), equalTo(Set.of(IndexMode.LOGSDB, IndexMode.TIME_SERIES)));
    }

    public void testNoIndexModesWithoutIndices() {
        assertThat(relation(IndexMode.STANDARD).resolvedIndexModes(), empty());
    }
}

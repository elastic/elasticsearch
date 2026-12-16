/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.columnar;

import org.elasticsearch.action.support.WriteRequest;
import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.index.IndexMode;
import org.elasticsearch.index.IndexSettings;
import org.elasticsearch.index.IndexVersions;
import org.elasticsearch.test.index.IndexVersionUtils;
import org.elasticsearch.xcontent.XContentType;
import org.elasticsearch.xpack.esql.action.AbstractEsqlIntegTestCase;
import org.elasticsearch.xpack.esql.action.EsqlQueryResponse;
import org.elasticsearch.xpack.esql.plugin.QueryPragmas;

import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.Random;

import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertAcked;

/**
 * ES|QL reads the ranges of a {@code date_range} or {@code double_range} field of a strict columnar index in source order, with
 * duplicates, and the ranges of an older index sorted and deduplicated.
 */
public class ColumnarRangeEsqlIT extends AbstractEsqlIntegTestCase {

    private static final String MAPPING = """
        {"properties":{"dr":{"type":"date_range"},"xr":{"type":"double_range"}}}""";

    // b sorts after a, and the document lists b first.
    private static final String SOURCE = """
        {
          "dr": [
            {"gte": "2000-01-01", "lte": "2010-01-01"},
            {"gte": "1995-01-01", "lte": "2005-01-01"},
            {"gte": "2000-01-01", "lte": "2010-01-01"},
            {"gte": "1995-01-01", "lte": "2005-01-01"}
          ],
          "xr": [
            {"gte": 3.5, "lte": 4.5},
            {"gte": 1.5, "lte": 2.5},
            {"gte": 3.5, "lte": 4.5},
            {"gte": 1.5, "lte": 2.5}
          ]
        }""";

    private static final String QUERY = """
        | EVAL df = RANGE_MIN(MV_FIRST(dr)), dl = RANGE_MIN(MV_LAST(dr)), dc = MV_COUNT(dr),
               xf = RANGE_MIN(MV_FIRST(xr)), xl = RANGE_MIN(MV_LAST(xr)), xc = MV_COUNT(xr)
        | KEEP df, dl, dc, xf, xl, xc
        | LIMIT 1""";

    @Override
    protected boolean forbidPrivateIndexSettings() {
        // The older index is created at an older IndexVersion.
        return false;
    }

    @Override
    protected Settings.Builder setRandomIndexSettings(Random random, Settings.Builder builder) {
        return super.setRandomIndexSettings(random, builder).remove(IndexSettings.SEQ_NO_INDEX_OPTIONS_SETTING.getKey());
    }

    @Override
    protected QueryPragmas getPragmas() {
        return QueryPragmas.EMPTY;
    }

    public void testSourceOrder() {
        createIndex("columnar", false);
        assertEquals(List.of(List.of("2000-01-01T00:00:00.000Z", "1995-01-01T00:00:00.000Z", 4, 3.5, 1.5, 4)), rows("columnar"));
    }

    public void testSortedBeforeArrayOrder() {
        createIndex("older_columnar", true);
        assertEquals(List.of(List.of("1995-01-01T00:00:00.000Z", "2000-01-01T00:00:00.000Z", 2, 1.5, 3.5, 2)), rows("older_columnar"));
    }

    private void createIndex(String index, boolean beforeArrayOrder) {
        Settings.Builder settings = Settings.builder()
            .put(IndexSettings.MODE.getKey(), randomFrom(IndexMode.COLUMNAR, IndexMode.VECTORDB_COLUMNAR).getName())
            .put("index.number_of_shards", 1)
            .put("index.number_of_replicas", 0);
        if (beforeArrayOrder) {
            settings.put(
                IndexMetadata.SETTING_VERSION_CREATED,
                IndexVersionUtils.getPreviousVersion(IndexVersions.COLUMNAR_RANGE_ARRAY_ORDER)
            );
        }
        assertAcked(prepareCreate(index).setSettings(settings).setMapping(MAPPING));
        prepareIndex(index).setSource(SOURCE, XContentType.JSON).setRefreshPolicy(WriteRequest.RefreshPolicy.IMMEDIATE).get();
    }

    private List<List<Object>> rows(String index) {
        List<List<Object>> rows = new ArrayList<>();
        try (EsqlQueryResponse response = run("FROM " + index + "\n" + QUERY)) {
            for (Iterator<Iterator<Object>> it = response.values(); it.hasNext();) {
                List<Object> row = new ArrayList<>();
                it.next().forEachRemaining(row::add);
                rows.add(row);
            }
        }
        return rows;
    }
}

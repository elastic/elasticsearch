/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources.dataset;

import org.elasticsearch.cluster.metadata.DataSourceReference;
import org.elasticsearch.cluster.metadata.Dataset;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.common.xcontent.XContentHelper;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xcontent.ToXContent;
import org.elasticsearch.xcontent.XContentType;
import org.elasticsearch.xcontent.json.JsonXContent;

import java.io.IOException;
import java.util.List;
import java.util.Map;

import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.not;

/** How the dataset GET shows a dataset's own state next to the {@code effective_state} that queries see. */
public class GetDatasetActionResponseTests extends ESTestCase {

    public void testShowsTheStateAndTheEffectiveStateOfEachDataset() throws IOException {
        Dataset open = dataset("open_one");
        // Open itself, but its data source is closed: the state does not change, the effective state does.
        Dataset underClosedSource = dataset("under_closed_source");
        Dataset closed = dataset("closed_one").withEnabled(false);
        GetDatasetAction.Response response = new GetDatasetAction.Response(
            List.of(open, underClosedSource, closed),
            Map.of("open_one", "open", "under_closed_source", "closed", "closed_one", "closed")
        );

        List<Map<String, Object>> datasets = datasetsOf(response);

        assertThat(datasets, hasSize(3));
        assertStates(datasets.get(0), "open_one", "open", "open");
        assertStates(datasets.get(1), "under_closed_source", "open", "closed");
        assertStates(datasets.get(2), "closed_one", "closed", "closed");
    }

    /** The effective state is computed for the answer. It must not become part of the dataset kept in the cluster state. */
    public void testTheEffectiveStateIsNotPartOfTheDataset() {
        String persisted = Strings.toString(dataset("open_one"));

        assertThat(persisted, containsString("\"state\":\"open\""));
        assertThat(persisted, not(containsString("effective_state")));
    }

    public void testExposesTheEffectiveStateByName() {
        GetDatasetAction.Response response = new GetDatasetAction.Response(List.of(dataset("a")), Map.of("a", "closed"));

        assertThat(response.getEffectiveState("a"), equalTo("closed"));
    }

    public void testEqualityCountsTheEffectiveState() {
        Dataset dataset = dataset("a");

        assertEquals(
            new GetDatasetAction.Response(List.of(dataset), Map.of("a", "open")),
            new GetDatasetAction.Response(List.of(dataset), Map.of("a", "open"))
        );
        assertNotEquals(
            new GetDatasetAction.Response(List.of(dataset), Map.of("a", "open")),
            new GetDatasetAction.Response(List.of(dataset), Map.of("a", "closed"))
        );
    }

    private static void assertStates(Map<String, Object> dataset, String name, String state, String effectiveState) {
        assertThat(dataset.get("name"), equalTo(name));
        assertThat(dataset.get("state"), equalTo(state));
        assertThat(dataset.get("effective_state"), equalTo(effectiveState));
    }

    @SuppressWarnings("unchecked")
    private static List<Map<String, Object>> datasetsOf(GetDatasetAction.Response response) throws IOException {
        Map<String, Object> body = XContentHelper.convertToMap(
            BytesReference.bytes(response.toXContent(JsonXContent.contentBuilder(), ToXContent.EMPTY_PARAMS)),
            false,
            XContentType.JSON
        ).v2();
        return (List<Map<String, Object>>) body.get("datasets");
    }

    private static Dataset dataset(String name) {
        return new Dataset(name, new DataSourceReference("ds"), "s3://bucket/" + name + "/*.parquet", null, Map.of());
    }
}

/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */
package org.elasticsearch.http;

import org.apache.http.HttpHeaders;
import org.apache.http.client.entity.GzipDecompressingEntity;
import org.elasticsearch.client.Request;
import org.elasticsearch.client.RequestOptions;
import org.elasticsearch.client.Response;
import org.elasticsearch.test.cluster.ElasticsearchCluster;
import org.elasticsearch.test.rest.ESRestTestCase;
import org.junit.ClassRule;

import java.io.IOException;

import static org.hamcrest.CoreMatchers.instanceOf;

public class HttpCompressionMinSizeIT extends ESRestTestCase {

    @ClassRule
    public static ElasticsearchCluster cluster = ElasticsearchCluster.local()
        .module("rest-root")
        .setting("http.compression_min_size", "0")
        .build();

    @Override
    protected String getTestRestCluster() {
        return cluster.getHttpAddresses();
    }

    /**
     * The body of this response is smaller than the default of {@code http.compression_min_size}, so a node that does not get the
     * setting sends it uncompressed.
     */
    public void testCompressesSmallResponseIfMinSizeIsZero() throws IOException {
        Request request = new Request("GET", "/");
        request.setOptions(RequestOptions.DEFAULT.toBuilder().addHeader(HttpHeaders.ACCEPT_ENCODING, "gzip"));
        Response response = client().performRequest(request);
        assertEquals(200, response.getStatusLine().getStatusCode());
        assertThat(response.getEntity(), instanceOf(GzipDecompressingEntity.class));
    }
}

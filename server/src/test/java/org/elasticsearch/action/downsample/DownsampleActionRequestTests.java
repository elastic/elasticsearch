/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.action.downsample;

import org.elasticsearch.action.ActionRequestValidationException;
import org.elasticsearch.search.aggregations.bucket.histogram.DateHistogramInterval;
import org.elasticsearch.test.ESTestCase;

import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.notNullValue;
import static org.hamcrest.Matchers.nullValue;

public class DownsampleActionRequestTests extends ESTestCase {

    public void testValidateAcceptsDifferentSourceAndTarget() {
        assertThat(request("source", "target").validate(), nullValue());
    }

    public void testValidateRejectsTargetEqualToSource() {
        // For example, an index that was already downsampled with an interval generates its own name as the target for that interval.
        String index = "downsample-5m-" + randomAlphaOfLength(10);
        ActionRequestValidationException e = request(index, index).validate();
        assertThat(e, notNullValue());
        assertThat(e.validationErrors(), contains("target index [" + index + "] must be different from the source index"));
    }

    private static DownsampleAction.Request request(String source, String target) {
        return new DownsampleAction.Request(
            TEST_REQUEST_TIMEOUT,
            source,
            target,
            DownsampleAction.DEFAULT_WAIT_TIMEOUT,
            new DownsampleConfig(new DateHistogramInterval(randomIntBetween(1, 1000) + randomFrom("m", "h", "d")))
        );
    }
}

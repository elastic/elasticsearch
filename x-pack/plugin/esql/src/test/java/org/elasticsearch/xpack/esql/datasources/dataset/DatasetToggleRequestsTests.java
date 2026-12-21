/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources.dataset;

import org.elasticsearch.action.ActionRequest;
import org.elasticsearch.action.IndicesRequest;
import org.elasticsearch.common.io.stream.BytesStreamOutput;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.io.stream.Writeable;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.core.security.audit.SecurityConfigChangeRequest;

import java.io.IOException;
import java.util.List;
import java.util.function.Function;

import static org.hamcrest.Matchers.arrayContaining;
import static org.hamcrest.Matchers.equalTo;

/**
 * Close, open and delete of datasets share how they carry their target names. Security replaces the names of the request with the
 * datasets and regular indices it expanded them to, and the request is then sent to the master, which authorizes it and expands
 * it again. What must travel, and be audited, is what the caller wrote.
 */
public class DatasetToggleRequestsTests extends ESTestCase {

    private static final TimeValue TIMEOUT = TimeValue.timeValueSeconds(30);

    public void testCloseKeepsWhatTheCallerSentWhenSecurityRewritesTheNames() throws IOException {
        assertKeepsWhatTheCallerSent(
            new CloseDatasetAction.Request(TIMEOUT, TIMEOUT, new String[] { "logs_*" }),
            CloseDatasetAction.Request::new,
            CloseDatasetAction.Request::names,
            CloseDatasetAction.Request::requestedNames
        );
    }

    public void testOpenKeepsWhatTheCallerSentWhenSecurityRewritesTheNames() throws IOException {
        assertKeepsWhatTheCallerSent(
            new OpenDatasetAction.Request(TIMEOUT, TIMEOUT, new String[] { "logs_*" }),
            OpenDatasetAction.Request::new,
            OpenDatasetAction.Request::names,
            OpenDatasetAction.Request::requestedNames
        );
    }

    public void testDeleteKeepsWhatTheCallerSentWhenSecurityRewritesTheNames() throws IOException {
        assertKeepsWhatTheCallerSent(
            new DeleteDatasetAction.Request(TIMEOUT, TIMEOUT, new String[] { "logs_*" }),
            DeleteDatasetAction.Request::new,
            DeleteDatasetAction.Request::names,
            DeleteDatasetAction.Request::requestedNames
        );
    }

    private static <R extends ActionRequest & IndicesRequest.Replaceable & SecurityConfigChangeRequest> void assertKeepsWhatTheCallerSent(
        R request,
        Writeable.Reader<R> reader,
        Function<R, String[]> names,
        Function<R, String[]> requestedNames
    ) throws IOException {
        // What security does on the node that receives the request: a wildcard becomes the names it matched, here a dataset and a
        // regular index that the role also covers
        request.indices("logs_a", "logs_regular_index");
        assertThat(names.apply(request), arrayContaining("logs_a", "logs_regular_index"));
        assertThat(requestedNames.apply(request), arrayContaining("logs_*"));

        // The audit event lists the request as it was submitted
        assertThat(request.auditFields().get("names"), equalTo(List.of("logs_*")));

        // The master gets the wildcard, not the expansion, so that its own security pass expands it again. Names that came
        // out of the first expansion would make the regular index an explicit target there, which is not a dataset.
        BytesStreamOutput out = new BytesStreamOutput();
        request.writeTo(out);
        try (StreamInput in = out.bytes().streamInput()) {
            R received = reader.read(in);
            assertThat(names.apply(received), arrayContaining("logs_*"));
            assertThat(requestedNames.apply(received), arrayContaining("logs_*"));
        }
    }
}

/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.transform;

import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.core.transform.transforms.TransformTaskState;
import org.elasticsearch.xpack.transform.transforms.TransformContext;
import org.elasticsearch.xpack.transform.transforms.TransformTask;

import java.util.List;

import static org.hamcrest.Matchers.equalTo;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

public class TransformUsageTransportActionTests extends ESTestCase {

    public void testCountMissingCredentials() {
        var tasks = List.of(task(true), task(false), task(true));
        assertThat(TransformUsageTransportAction.countMissingCredentials(tasks), equalTo(2L));
    }

    public void testCountMissingCredentialsWithNoTasks() {
        assertThat(TransformUsageTransportAction.countMissingCredentials(List.of()), equalTo(0L));
    }

    private static TransformTask task(boolean missingCredentials) {
        var context = new TransformContext(TransformTaskState.STARTED, "", 0, mock(TransformContext.Listener.class));
        context.setMissingCredentials(missingCredentials);
        var task = mock(TransformTask.class);
        when(task.getContext()).thenReturn(context);
        return task;
    }
}

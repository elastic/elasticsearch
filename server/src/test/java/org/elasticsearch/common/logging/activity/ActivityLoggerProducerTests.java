/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.common.logging.activity;

import org.elasticsearch.common.logging.ESLogMessage;
import org.elasticsearch.index.ActionLoggingFields;
import org.elasticsearch.tasks.CancellableTask;
import org.elasticsearch.tasks.Task;
import org.elasticsearch.tasks.TaskCancelHelper;
import org.elasticsearch.tasks.TaskCancelledException;
import org.elasticsearch.tasks.TaskId;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xcontent.ToXContent;
import org.junit.Before;

import java.util.Map;
import java.util.Optional;
import java.util.concurrent.TimeUnit;

import static org.elasticsearch.common.logging.activity.ActivityLogProducer.EVENT_ACTION_FIELD;
import static org.elasticsearch.common.logging.activity.ActivityLogProducer.EVENT_DURATION_FIELD;
import static org.elasticsearch.common.logging.activity.ActivityLogProducer.EVENT_OUTCOME_FIELD;
import static org.elasticsearch.common.logging.activity.ActivityLogProducer.KIBANA_ID_FIELD;
import static org.elasticsearch.common.logging.activity.ActivityLogProducer.KIBANA_LEAF_ID_FIELD;
import static org.elasticsearch.common.logging.activity.ActivityLogProducer.KIBANA_LEAF_NAME_FIELD;
import static org.elasticsearch.common.logging.activity.ActivityLogProducer.KIBANA_LEAF_TYPE_FIELD;
import static org.elasticsearch.common.logging.activity.ActivityLogProducer.KIBANA_NAME_FIELD;
import static org.elasticsearch.common.logging.activity.ActivityLogProducer.KIBANA_OBJECT_ID_FIELD;
import static org.elasticsearch.common.logging.activity.ActivityLogProducer.KIBANA_OBJECT_TYPE_FIELD;
import static org.elasticsearch.common.logging.activity.ActivityLogProducer.KIBANA_TYPE_FIELD;
import static org.elasticsearch.common.logging.activity.ActivityLogProducer.PARENT_NODE_ID_FIELD;
import static org.elasticsearch.common.logging.activity.ActivityLogProducer.PARENT_TASK_ID_FIELD;
import static org.elasticsearch.common.logging.activity.ActivityLogProducer.TASK_ID_FIELD;
import static org.elasticsearch.common.logging.activity.ActivityLogProducer.TRACE_ID_FIELD;
import static org.elasticsearch.common.logging.activity.ActivityLogProducer.X_OPAQUE_ID_FIELD;
import static org.elasticsearch.common.logging.activity.QueryLogging.ES_QUERY_FIELDS_PREFIX;
import static org.hamcrest.Matchers.equalTo;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

public class ActivityLoggerProducerTests extends ESTestCase {

    ActivityLogProducer<QueryCaptureContext> producer;

    @Before
    public void setup() {
        producer = new ActivityLogProducer<>() {
            @Override
            public Optional<ESLogMessage> produce(
                QueryCaptureContext ctx,
                ActionLoggingFields additionalFields,
                ToXContent.Params formatParams
            ) {
                return Optional.of(produceCommon(ctx, QueryLogging.ES_QUERY_FIELDS_PREFIX, additionalFields));
            }

            @Override
            public String loggerName() {
                return "testLogger";
            }
        };
    }

    private static QueryCaptureContext makeSuccessContext() {
        QueryCaptureContext context = mock(QueryCaptureContext.class);
        when(context.getType()).thenReturn("testType");
        when(context.getAction()).thenReturn("testType-query");
        when(context.getOpaqueId()).thenReturn("test_task");
        when(context.getTraceId()).thenReturn("test_trace_id");
        when(context.getTookInNanos()).thenReturn(1_000_000L);
        when(context.isSuccess()).thenReturn(true);
        when(context.getTaskId()).thenReturn(1234L);
        when(context.getParentTaskId()).thenReturn(Optional.of(new TaskId("test_node", 5678)));
        return context;
    }

    private static QueryCaptureContext makeFailContext() {
        QueryCaptureContext context = mock(QueryCaptureContext.class);
        when(context.getType()).thenReturn("failType");
        when(context.getAction()).thenReturn("failType-query");
        when(context.getOpaqueId()).thenReturn("test_task2");
        when(context.getTraceId()).thenReturn("test_trace_id2");
        when(context.getTookInNanos()).thenReturn(1_000L);
        when(context.isSuccess()).thenReturn(false);
        when(context.getErrorType()).thenReturn("SomeError");
        when(context.getErrorMessage()).thenReturn("Something went wrong");
        when(context.getTaskId()).thenReturn(45678L);
        when(context.getParentTaskId()).thenReturn(Optional.empty());
        return context;
    }

    private static ActionLoggingFields makeFields() {
        ActionLoggingFields fields = mock(ActionLoggingFields.class);
        when(fields.logFields()).thenReturn(Map.of("foo", "bar"));
        return fields;
    }

    public void testSuccess() {
        ESLogMessage message = producer.produce(makeSuccessContext(), makeFields(), ToXContent.EMPTY_PARAMS).get();

        assertThat(message.get(X_OPAQUE_ID_FIELD), equalTo("test_task"));
        assertThat(message.get(TRACE_ID_FIELD), equalTo("test_trace_id"));
        assertThat(message.get(EVENT_OUTCOME_FIELD), equalTo("success"));
        assertThat(message.get(EVENT_DURATION_FIELD), equalTo("1000000"));
        assertThat(message.get(ES_QUERY_FIELDS_PREFIX + "took"), equalTo("1000000"));
        assertThat(message.get(ES_QUERY_FIELDS_PREFIX + "took_millis"), equalTo(String.valueOf(TimeUnit.NANOSECONDS.toMillis(1_000_000L))));
        assertThat(message.get(ES_QUERY_FIELDS_PREFIX + "type"), equalTo("testType"));
        assertThat(message.get(EVENT_ACTION_FIELD), equalTo("testType-query"));
        assertThat(message.get("foo"), equalTo("bar"));
        assertNull(message.get("error.type"));
        assertNull(message.get("error.message"));
        assertThat(message.get(TASK_ID_FIELD), equalTo("1234"));
        assertThat(message.get(PARENT_TASK_ID_FIELD), equalTo("5678"));
        assertThat(message.get(PARENT_NODE_ID_FIELD), equalTo("test_node"));
    }

    public void testProduceCommonFailure() {
        ESLogMessage message = producer.produce(makeFailContext(), makeFields(), ToXContent.EMPTY_PARAMS).get();

        assertThat(message.get(X_OPAQUE_ID_FIELD), equalTo("test_task2"));
        assertThat(message.get(TRACE_ID_FIELD), equalTo("test_trace_id2"));
        assertThat(message.get(EVENT_OUTCOME_FIELD), equalTo("failure"));
        assertThat(message.get(EVENT_DURATION_FIELD), equalTo("1000"));
        assertThat(message.get(ES_QUERY_FIELDS_PREFIX + "took"), equalTo("1000"));
        assertThat(message.get(ES_QUERY_FIELDS_PREFIX + "took_millis"), equalTo(String.valueOf(TimeUnit.NANOSECONDS.toMillis(1_000L))));
        assertThat(message.get(ES_QUERY_FIELDS_PREFIX + "type"), equalTo("failType"));
        assertThat(message.get(EVENT_ACTION_FIELD), equalTo("failType-query"));
        assertThat(message.get("error.type"), equalTo("SomeError"));
        assertThat(message.get("error.message"), equalTo("Something went wrong"));
        assertThat(message.get("foo"), equalTo("bar"));
        assertThat(message.get(TASK_ID_FIELD), equalTo("45678"));
        assertNull(message.get(PARENT_TASK_ID_FIELD));
        assertNull(message.get(PARENT_NODE_ID_FIELD));
        assertNull(message.get(ES_QUERY_FIELDS_PREFIX + "cancelled"));
    }

    public void testProduceCommonCancelled() {
        QueryCaptureContext context = makeFailContext();
        when(context.isCancelled()).thenReturn(true);
        ESLogMessage message = producer.produce(context, makeFields(), ToXContent.EMPTY_PARAMS).get();

        assertThat(message.get(EVENT_OUTCOME_FIELD), equalTo("failure"));
        assertThat(message.get(ES_QUERY_FIELDS_PREFIX + "cancelled"), equalTo("true"));
    }

    public void testIsCancelled() {
        CancellableTask task = new CancellableTask(1, "test", "test-action", "", TaskId.EMPTY_TASK_ID, Map.of());
        assertFalse(captureContext(task, new IllegalStateException("failed")).isCancelled());
        TaskCancelHelper.cancel(task, "client closed the connection");
        assertTrue(captureContext(task, new TaskCancelledException("cancelled")).isCancelled());
        assertTrue(captureContext(task, null).isCancelled());
    }

    private static QueryCaptureContext captureContext(Task task, Exception error) {
        return new QueryCaptureContext(task, "test", 1_000L, error) {
            @Override
            public String getQuery(ToXContent.Params params) {
                return "";
            }

            @Override
            public int getResultCount() {
                return 0;
            }

            @Override
            public String[] getIndices() {
                return new String[0];
            }
        };
    }

    public void testKibanaContext() {
        QueryCaptureContext context = makeSuccessContext();
        when(context.getOpaqueId()).thenReturn("req;kibana:dashboard:dashboards:d;control:optionsList:c");
        when(context.getKibanaContext()).thenCallRealMethod();
        ESLogMessage message = producer.produce(context, makeFields(), ToXContent.EMPTY_PARAMS).get();

        assertThat(message.get(X_OPAQUE_ID_FIELD), equalTo("req;kibana:dashboard:dashboards:d;control:optionsList:c"));
        assertThat(message.get(KIBANA_TYPE_FIELD), equalTo("dashboard"));
        assertThat(message.get(KIBANA_NAME_FIELD), equalTo("dashboards"));
        assertThat(message.get(KIBANA_ID_FIELD), equalTo("d"));
        assertThat(message.get(KIBANA_LEAF_TYPE_FIELD), equalTo("control"));
        assertThat(message.get(KIBANA_LEAF_NAME_FIELD), equalTo("optionsList"));
        assertThat(message.get(KIBANA_LEAF_ID_FIELD), equalTo("c"));
        assertThat(message.get(KIBANA_OBJECT_TYPE_FIELD), equalTo("dashboard"));
        assertThat(message.get(KIBANA_OBJECT_ID_FIELD), equalTo("d"));
    }

    public void testNoKibanaContext() {
        for (String opaqueId : new String[] { "test_task", "my-app;job:42", "req;kibana:" }) {
            QueryCaptureContext context = makeSuccessContext();
            when(context.getOpaqueId()).thenReturn(opaqueId);
            when(context.getKibanaContext()).thenCallRealMethod();
            ESLogMessage message = producer.produce(context, makeFields(), ToXContent.EMPTY_PARAMS).get();
            assertThat(message.get(X_OPAQUE_ID_FIELD), equalTo(opaqueId));
            assertNull(message.get(KIBANA_TYPE_FIELD));
            assertNull(message.get(KIBANA_NAME_FIELD));
            assertNull(message.get(KIBANA_ID_FIELD));
            assertNull(message.get(KIBANA_LEAF_TYPE_FIELD));
            assertNull(message.get(KIBANA_LEAF_NAME_FIELD));
            assertNull(message.get(KIBANA_LEAF_ID_FIELD));
            assertNull(message.get(KIBANA_OBJECT_TYPE_FIELD));
            assertNull(message.get(KIBANA_OBJECT_ID_FIELD));
        }
    }
}

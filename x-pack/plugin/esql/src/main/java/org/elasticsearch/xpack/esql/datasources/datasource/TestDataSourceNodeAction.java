/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */
package org.elasticsearch.xpack.esql.datasources.datasource;

import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.ActionRequestValidationException;
import org.elasticsearch.action.ActionResponse;
import org.elasticsearch.action.ActionType;
import org.elasticsearch.action.UntypedActionRequest;
import org.elasticsearch.action.support.ActionFilters;
import org.elasticsearch.action.support.HandledTransportAction;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.injection.guice.Inject;
import org.elasticsearch.logging.LogManager;
import org.elasticsearch.logging.Logger;
import org.elasticsearch.tasks.Task;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.transport.TransportService;
import org.elasticsearch.xpack.esql.datasources.DataSourceModule;

import java.io.IOException;
import java.util.Map;

/**
 * Internal node-level action for {@link TransportTestDataSourceConnectionAction}'s fan-out.
 * Runs the test-connection probe on the local node and returns success or the failure message.
 * The coordinator sends this to every eligible node in parallel and aggregates the results.
 */
public class TestDataSourceNodeAction {

    private static final Logger logger = LogManager.getLogger(TestDataSourceNodeAction.class);

    static final String NAME = "internal:xpack/esql/datasource/test_connection/node";
    public static final ActionType<NodeResponse> TYPE = new ActionType<>(NAME);

    private TestDataSourceNodeAction() {}

    static class NodeRequest extends UntypedActionRequest {

        final String type;
        final Map<String, Object> rawSettings;

        NodeRequest(String type, Map<String, Object> rawSettings) {
            this.type = type;
            this.rawSettings = rawSettings;
        }

        @SuppressWarnings("unchecked")
        NodeRequest(StreamInput in) throws IOException {
            super(in);
            this.type = in.readString();
            this.rawSettings = (Map<String, Object>) in.readGenericValue();
        }

        @Override
        public void writeTo(StreamOutput out) throws IOException {
            super.writeTo(out);
            out.writeString(type);
            out.writeGenericValue(rawSettings);
        }

        @Override
        public ActionRequestValidationException validate() {
            return null;
        }
    }

    /**
     * Outcome of the probe on one node: {@code null} failure for success, otherwise the failure message.
     * Wire format: byte 0 = success, byte 1 = failure followed by the message. Byte 2, the former "untestable" that an older
     * node may still send, is read in full and reported as a failure
     * ({@link TransportTestDataSourceConnectionAction#NODE_DID_NOT_RESPOND}): it must be consumed rather than rejected,
     * because a read error makes the transport layer assert in tests before the failure handler runs. Any other byte is
     * rejected.
     */
    static class NodeResponse extends ActionResponse {

        @Nullable
        final String failure;

        NodeResponse(@Nullable String failure) {
            this.failure = failure;
        }

        NodeResponse(StreamInput in) throws IOException {
            byte status = in.readByte();
            this.failure = switch (status) {
                case 0 -> null;
                case 1 -> in.readString();
                case 2 -> {
                    in.readOptionalString();
                    yield TransportTestDataSourceConnectionAction.NODE_DID_NOT_RESPOND;
                }
                default -> throw new IOException("Unknown test connection status byte: " + status);
            };
        }

        @Override
        public void writeTo(StreamOutput out) throws IOException {
            if (failure == null) {
                out.writeByte((byte) 0);
            } else {
                out.writeByte((byte) 1);
                out.writeString(failure);
            }
        }
    }

    public static class TransportAction extends HandledTransportAction<NodeRequest, NodeResponse> {

        private final DataSourceModule dataSourceModule;

        @Inject
        public TransportAction(
            TransportService transportService,
            ActionFilters actionFilters,
            ThreadPool threadPool,
            DataSourceModule dataSourceModule
        ) {
            super(NAME, transportService, actionFilters, NodeRequest::new, threadPool.executor(ThreadPool.Names.GENERIC));
            this.dataSourceModule = dataSourceModule;
        }

        @Override
        protected void doExecute(Task task, NodeRequest request, ActionListener<NodeResponse> listener) {
            String failure = null;
            try {
                dataSourceModule.testConnection(request.type, request.rawSettings);
            } catch (IOException | RuntimeException e) {
                // The message is the storage library's (e.g. "The AWS Access Key Id you provided does not exist in our
                // records") and is meant for the API caller. Transport-level failures never come through here.
                logger.debug("test-connection probe failed on this node", e);
                failure = Strings.hasText(e.getMessage()) ? e.getMessage() : "connection test failed";
            }
            // Completed outside the try so a failure inside the listener cannot complete it a second time.
            listener.onResponse(new NodeResponse(failure));
        }
    }
}

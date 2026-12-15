/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.operator.exchange;

import org.elasticsearch.action.ActionListener;
import org.elasticsearch.compute.data.Page;

public interface RemoteSink {

    void fetchPageAsync(boolean allSourcesFinished, ActionListener<ExchangeResponse> listener);

    /**
     * Asks the node of the sink to stop what feeds it, without closing it, so that the sink still takes what the drivers that
     * fill it finish with. Only drivers with a stop hook can do that.
     *
     * @param listener told whether a driver was still running and has been stopped. If not, the sink goes on as before and the
     *                 caller should {@link #close} it to end its drivers.
     */
    default void stopInputs(ActionListener<Boolean> listener) {
        listener.onResponse(false);
    }

    default void close(ActionListener<Void> listener) {
        fetchPageAsync(true, listener.delegateFailure((l, r) -> {
            final Page page = r.takePage();
            if (page != null) {
                page.releaseBlocks();
            }
            l.onResponse(null);
        }));
    }
}

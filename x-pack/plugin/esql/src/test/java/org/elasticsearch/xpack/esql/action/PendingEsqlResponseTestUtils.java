/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.action;

import org.elasticsearch.action.ActionFuture;
import org.elasticsearch.action.support.PlainActionFuture;

import java.util.List;
import java.util.concurrent.TimeUnit;

final class PendingEsqlResponseTestUtils {

    private PendingEsqlResponseTestUtils() {}

    static void closePendingResponses(List<ActionFuture<EsqlQueryResponse>> pending) {
        boolean interrupted = false;
        try {
            for (ActionFuture<EsqlQueryResponse> future : pending) {
                // Cancel incomplete futures so RefCountedFuture#onResponse releases any late response immediately.
                if (future.cancel(true) == false) {
                    EsqlQueryResponse response = null;
                    if (future instanceof PlainActionFuture<EsqlQueryResponse> plain) {
                        try {
                            response = plain.result();
                        } catch (Exception ignored) {
                            // already failed, cancelled, or timed out
                        }
                    } else {
                        while (true) {
                            try {
                                response = future.get(0, TimeUnit.MILLISECONDS);
                                break;
                            } catch (InterruptedException e) {
                                interrupted = true;
                                Thread.interrupted();
                            } catch (Exception ignored) {
                                // already failed, cancelled, or timed out
                                break;
                            }
                        }
                    }
                    if (response != null) {
                        response.close();
                    }
                }
            }
            pending.clear();
        } finally {
            if (interrupted) {
                Thread.currentThread().interrupt();
            }
        }
    }
}

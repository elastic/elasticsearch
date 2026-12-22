/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.action;

import org.elasticsearch.ElasticsearchTimeoutException;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.client.internal.Client;
import org.elasticsearch.common.util.CollectionUtils;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.xpack.core.async.GetAsyncResultRequest;

import java.util.Collection;
import java.util.concurrent.TimeUnit;

/** The tests of {@link IntoIT} with the queries run as async ones: started, then asked for their result once they are done. */
public class IntoAsyncIT extends IntoIT {

    @Override
    protected Collection<Class<? extends Plugin>> nodePlugins() {
        return CollectionUtils.appendToCopy(super.nodePlugins(), EsqlAsyncActionIT.LocalStateEsqlAsync.class);
    }

    @Override
    public EsqlQueryResponse run(EsqlQueryRequest original, TimeValue timeout) {
        EsqlQueryResponse response = super.run(async(original), timeout);
        if (response.asyncExecutionId().isEmpty() || response.isRunning() == false) {
            return response;
        }
        String id = response.asyncExecutionId().get();
        response.close();
        try {
            GetAsyncResultRequest get = new GetAsyncResultRequest(id).setWaitForCompletionTimeout(timeout);
            return client().execute(EsqlAsyncGetResultAction.INSTANCE, get).actionGet(timeout.millis() + 30_000, TimeUnit.MILLISECONDS);
        } catch (ElasticsearchTimeoutException e) {
            throw new AssertionError("timeout", e);
        }
    }

    /** The warnings of a query that was still running when it was started are those of the request that asks for its result. */
    @Override
    protected void execute(Client client, EsqlQueryRequest original, ActionListener<EsqlQueryResponse> listener) {
        client.execute(EsqlQueryAction.INSTANCE, async(original), listener.delegateFailureAndWrap((l, response) -> {
            if (response.asyncExecutionId().isEmpty() || response.isRunning() == false) {
                l.onResponse(response);
                return;
            }
            GetAsyncResultRequest get = new GetAsyncResultRequest(response.asyncExecutionId().get()).setWaitForCompletionTimeout(
                TimeValue.timeValueSeconds(30)
            );
            client.execute(EsqlAsyncGetResultAction.INSTANCE, get, l);
        }));
    }

    private static EsqlQueryRequest async(EsqlQueryRequest original) {
        EsqlQueryRequest request = EsqlQueryRequest.asyncEsqlQueryRequest(original.query());
        request.pragmas(original.pragmas());
        request.acceptedPragmaRisks(true);
        request.profile(original.profile());
        if (original.allowPartialResults() != null) {
            request.allowPartialResults(original.allowPartialResults());
        }
        // So short that the write usually outlives it, and the result has to be asked for
        request.waitForCompletionTimeout(TimeValue.timeValueNanos(1));
        request.keepOnCompletion(false);
        return request;
    }
}

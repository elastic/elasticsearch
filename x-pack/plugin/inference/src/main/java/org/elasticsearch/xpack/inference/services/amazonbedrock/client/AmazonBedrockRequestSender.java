/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.inference.services.amazonbedrock.client;

import org.elasticsearch.ElasticsearchException;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.inference.InferenceServiceResults;
import org.elasticsearch.logging.Logger;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.xpack.inference.external.http.HttpSettings;
import org.elasticsearch.xpack.inference.external.http.retry.ResponseHandler;
import org.elasticsearch.xpack.inference.external.http.sender.InferenceInputs;
import org.elasticsearch.xpack.inference.external.http.sender.RequestExecutorServiceSettings;
import org.elasticsearch.xpack.inference.external.http.sender.RequestManager;
import org.elasticsearch.xpack.inference.external.http.sender.Sender;
import org.elasticsearch.xpack.inference.external.request.OutboundRequest;
import org.elasticsearch.xpack.inference.services.ServiceComponents;
import org.elasticsearch.xpack.inference.services.amazonbedrock.AmazonBedrockRequestExecutorService;
import org.elasticsearch.xpack.inference.services.amazonbedrock.AmazonBedrockRequestManager;

import java.io.IOException;
import java.time.Clock;
import java.util.Objects;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.elasticsearch.xpack.inference.InferencePlugin.UTILITY_THREAD_POOL_NAME;

public class AmazonBedrockRequestSender implements Sender {

    public static class Factory {
        private final ServiceComponents serviceComponents;
        private final AmazonBedrockRequestExecutorService executorService;
        private final CountDownLatch startCompleted = new CountDownLatch(1);
        private final AmazonBedrockRequestSender bedrockRequestSender;

        public Factory(ServiceComponents serviceComponents, ClusterService clusterService) {
            this(
                serviceComponents,
                clusterService,
                new AmazonBedrockExecuteOnlyRequestSender(createClientCache(serviceComponents), serviceComponents.throttlerManager())
            );
        }

        private static AmazonBedrockInferenceClientCache createClientCache(ServiceComponents serviceComponents) {
            // the proxy settings are static, so read them once instead of every time a client is created
            var proxySettings = HttpSettings.ProxySettings.fromSettings(serviceComponents.settings());
            return new AmazonBedrockInferenceClientCache(
                (model, timeout) -> AmazonBedrockInferenceClient.create(model, timeout, serviceComponents.threadPool(), proxySettings),
                Clock.systemUTC()
            );
        }

        public Factory(
            ServiceComponents serviceComponents,
            ClusterService clusterService,
            AmazonBedrockExecuteOnlyRequestSender requestSender
        ) {
            this.serviceComponents = Objects.requireNonNull(serviceComponents);
            Objects.requireNonNull(clusterService);

            var executorServiceSettings = new RequestExecutorServiceSettings(serviceComponents.settings());
            executorServiceSettings.init(clusterService);

            executorService = new AmazonBedrockRequestExecutorService(
                serviceComponents.threadPool(),
                startCompleted,
                executorServiceSettings,
                requestSender,
                serviceComponents.circuitBreaker()
            );

            bedrockRequestSender = new AmazonBedrockRequestSender(serviceComponents.threadPool(), executorService, startCompleted);
        }

        public Sender createSender() {
            // ensure this is started
            bedrockRequestSender.startSynchronously();
            return bedrockRequestSender;
        }
    }

    private static final TimeValue START_COMPLETED_WAIT_TIME = TimeValue.timeValueSeconds(5);

    private final ThreadPool threadPool;
    private final AmazonBedrockRequestExecutorService executorService;
    private final AtomicBoolean started = new AtomicBoolean(false);
    private final CountDownLatch startCompleted;

    protected AmazonBedrockRequestSender(
        ThreadPool threadPool,
        AmazonBedrockRequestExecutorService executorService,
        CountDownLatch startCompleted
    ) {
        this.threadPool = Objects.requireNonNull(threadPool);
        this.executorService = Objects.requireNonNull(executorService);
        this.startCompleted = Objects.requireNonNull(startCompleted);
    }

    // default for testing
    void startSynchronously() {
        if (started.compareAndSet(false, true)) {
            // The manager must be started before the executor service. That way we guarantee that the http client
            // is ready prior to the service attempting to use the http client to send a request
            threadPool.executor(UTILITY_THREAD_POOL_NAME).execute(executorService::start);
            waitForStartToComplete();
        }
    }

    private void waitForStartToComplete() {
        try {
            if (startCompleted.await(START_COMPLETED_WAIT_TIME.getSeconds(), TimeUnit.SECONDS) == false) {
                throw new IllegalStateException("Amazon Bedrock sender startup did not complete in time");
            }
        } catch (InterruptedException e) {
            throw new IllegalStateException("Amazon Bedrock sender interrupted while waiting for startup to complete");
        }
    }

    @Override
    public void send(
        RequestManager requestCreator,
        InferenceInputs inferenceInputs,
        TimeValue timeout,
        ActionListener<InferenceServiceResults> listener
    ) {
        assert started.get() : "Amazon Bedrock request sender: call start() before sending a request";
        waitForStartToComplete();

        if (requestCreator instanceof AmazonBedrockRequestManager amazonBedrockRequestManager) {
            executorService.execute(amazonBedrockRequestManager, inferenceInputs, timeout, listener);
            return;
        }

        listener.onFailure(new ElasticsearchException("Amazon Bedrock request sender did not receive a valid request request manager"));
    }

    @Override
    public void sendWithoutQueuing(
        Logger logger,
        OutboundRequest outboundRequest,
        ResponseHandler responseHandler,
        TimeValue timeout,
        ActionListener<InferenceServiceResults> listener
    ) {
        throw new UnsupportedOperationException("not implemented");
    }

    @Override
    public void close() throws IOException {
        executorService.shutdown();
    }
}

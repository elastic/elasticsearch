/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.action;

import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.operator.StreamFooter;
import org.elasticsearch.core.Nullable;

import java.util.concurrent.Flow;

public interface EsqlStreamListener {

    void onStart(StreamHeader header, Flow.Subscription subscription);

    /**
     * The listener owns the page and must release it with {@link Page#releaseBlocks()}.
     */
    void onNext(Page page);

    void onComplete(StreamFooter footer);

    void onError(@Nullable StreamFooter footer, Throwable throwable);
}

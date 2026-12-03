/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.contextengine.aiindex.action;

import org.elasticsearch.TransportVersion;
import org.elasticsearch.common.io.stream.Writeable;
import org.elasticsearch.xpack.contextengine.aiindex.AiIndex;
import org.elasticsearch.xpack.contextengine.aiindex.AiIndexTests;
import org.elasticsearch.xpack.core.ml.AbstractBWCWireSerializationTestCase;

public class GetAiIndexActionResponseTests extends AbstractBWCWireSerializationTestCase<GetAiIndexAction.Response> {

    @Override
    protected Writeable.Reader<GetAiIndexAction.Response> instanceReader() {
        return GetAiIndexAction.Response::new;
    }

    @Override
    protected GetAiIndexAction.Response createTestInstance() {
        return new GetAiIndexAction.Response(AiIndexTests.randomAiIndex());
    }

    @Override
    protected GetAiIndexAction.Response mutateInstance(GetAiIndexAction.Response instance) {
        AiIndex aiIndex = instance.aiIndex();
        return new GetAiIndexAction.Response(
            new AiIndex(aiIndex.id() + "_", aiIndex.space(), aiIndex.properties(), aiIndex.dateCreated(), aiIndex.dateModified())
        );
    }

    @Override
    protected GetAiIndexAction.Response mutateInstanceForVersion(GetAiIndexAction.Response instance, TransportVersion version) {
        return instance;
    }
}

/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */
package org.elasticsearch.xpack.ccr.action;

import org.elasticsearch.common.io.stream.Writeable;
import org.elasticsearch.test.AbstractWireSerializingTestCase;
import org.elasticsearch.xpack.core.ccr.action.FollowInfoAction;

public class FollowInfoRequestTests extends AbstractWireSerializingTestCase<FollowInfoAction.Request> {

    @Override
    protected Writeable.Reader<FollowInfoAction.Request> instanceReader() {
        return FollowInfoAction.Request::new;
    }

    @Override
    protected FollowInfoAction.Request createTestInstance() {
        FollowInfoAction.Request request = new FollowInfoAction.Request(TEST_REQUEST_TIMEOUT);
        request.setFollowerIndices(generateRandomStringArray(4, 4, true, false));
        return request;
    }

    @Override
    protected FollowInfoAction.Request mutateInstance(FollowInfoAction.Request instance) {
        FollowInfoAction.Request mutated = new FollowInfoAction.Request(instance.masterNodeTimeout());
        String[] followerIndices = instance.getFollowerIndices();
        String[] mutatedIndices;
        if (followerIndices == null) {
            mutatedIndices = new String[] { randomAlphaOfLengthBetween(1, 4) };
        } else if (followerIndices.length == 0) {
            mutatedIndices = randomBoolean() ? null : new String[] { randomAlphaOfLengthBetween(1, 4) };
        } else if (randomBoolean()) {
            mutatedIndices = null;
        } else {
            mutatedIndices = followerIndices.clone();
            int index = randomIntBetween(0, mutatedIndices.length - 1);
            mutatedIndices[index] = randomValueOtherThan(mutatedIndices[index], () -> randomAlphaOfLengthBetween(1, 4));
        }
        mutated.setFollowerIndices(mutatedIndices);
        return mutated;
    }
}

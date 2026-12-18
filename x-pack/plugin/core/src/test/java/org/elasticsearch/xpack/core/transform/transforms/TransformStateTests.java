/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.core.transform.transforms;

import org.elasticsearch.common.Strings;
import org.elasticsearch.common.io.stream.Writeable.Reader;
import org.elasticsearch.test.AbstractXContentSerializingTestCase;
import org.elasticsearch.test.TransportVersionUtils;
import org.elasticsearch.xcontent.XContentParser;
import org.elasticsearch.xpack.core.indexing.IndexerState;

import java.io.IOException;
import java.util.function.Predicate;

import static org.elasticsearch.xpack.core.transform.transforms.NodeAttributeTests.randomNodeAttributes;
import static org.elasticsearch.xpack.core.transform.transforms.TransformProgressTests.randomTransformProgress;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.not;

public class TransformStateTests extends AbstractXContentSerializingTestCase<TransformState> {

    public static TransformState randomTransformState() {
        return new TransformState(
            randomFrom(TransformTaskState.values()),
            randomFrom(IndexerState.values()),
            TransformIndexerPositionTests.randomTransformIndexerPosition(),
            randomLongBetween(0, 10),
            randomBoolean() ? null : randomAlphaOfLength(10),
            randomBoolean() ? null : randomTransformProgress(),
            randomBoolean() ? null : randomNodeAttributes(),
            randomBoolean(),
            randomBoolean() ? null : AuthorizationStateTests.randomAuthorizationState(),
            randomBoolean()
        );
    }

    public void testMissingCredentialsOnlyInXContentWhenTrue() throws IOException {
        assertThat(Strings.toString(stateWithMissingCredentials(false)), not(containsString("missing_user_credentials")));
        assertThat(Strings.toString(stateWithMissingCredentials(true)), containsString("\"missing_user_credentials\":true"));
    }

    public void testMissingCredentialsDroppedWhenWireVersionTooOld() throws IOException {
        var olderVersion = TransportVersionUtils.randomVersionNotSupporting(TransformState.MISSING_CREDENTIALS_STATE);
        var copy = copyWriteable(stateWithMissingCredentials(true), getNamedWriteableRegistry(), instanceReader(), olderVersion);
        assertFalse(copy.isMissingCredentials());
    }

    private static TransformState stateWithMissingCredentials(boolean missingCredentials) {
        return new TransformState(
            TransformTaskState.STARTED,
            IndexerState.STARTED,
            null,
            0,
            null,
            null,
            null,
            false,
            null,
            missingCredentials
        );
    }

    @Override
    protected TransformState doParseInstance(XContentParser parser) throws IOException {
        return TransformState.fromXContent(parser);
    }

    @Override
    protected TransformState createTestInstance() {
        return randomTransformState();
    }

    @Override
    protected TransformState mutateInstance(TransformState instance) {
        return null;// TODO implement https://github.com/elastic/elasticsearch/issues/25929
    }

    @Override
    protected Reader<TransformState> instanceReader() {
        return TransformState::new;
    }

    @Override
    protected boolean supportsUnknownFields() {
        return true;
    }

    @Override
    protected Predicate<String> getRandomFieldsExcludeFilter() {
        return field -> field.isEmpty() == false;
    }
}

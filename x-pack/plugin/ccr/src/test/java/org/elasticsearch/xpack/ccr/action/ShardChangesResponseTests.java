/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */
package org.elasticsearch.xpack.ccr.action;

import org.elasticsearch.common.io.stream.Writeable;
import org.elasticsearch.index.translog.Translog;
import org.elasticsearch.test.AbstractWireSerializingTestCase;
import org.elasticsearch.test.ESTestCase;

import java.util.Arrays;

public class ShardChangesResponseTests extends AbstractWireSerializingTestCase<ShardChangesAction.Response> {

    @Override
    protected ShardChangesAction.Response createTestInstance() {
        final long mappingVersion = randomNonNegativeLong();
        final long settingsVersion = randomNonNegativeLong();
        final long aliasesVersion = randomNonNegativeLong();
        final long leaderGlobalCheckpoint = randomNonNegativeLong();
        final long leaderMaxSeqNo = randomLongBetween(leaderGlobalCheckpoint, Long.MAX_VALUE);
        final long maxSeqNoOfUpdatesOrDeletes = randomLongBetween(-1, Long.MAX_VALUE);
        final int numOps = randomInt(8);
        final Translog.Operation[] operations = new Translog.Operation[numOps];
        for (int i = 0; i < numOps; i++) {
            operations[i] = new Translog.NoOp(i, 0, "test");
        }
        return new ShardChangesAction.Response(
            mappingVersion,
            settingsVersion,
            aliasesVersion,
            leaderGlobalCheckpoint,
            leaderMaxSeqNo,
            maxSeqNoOfUpdatesOrDeletes,
            operations,
            randomNonNegativeLong()
        );
    }

    @Override
    protected ShardChangesAction.Response mutateInstance(ShardChangesAction.Response instance) {
        long mappingVersion = instance.getMappingVersion();
        long settingsVersion = instance.getSettingsVersion();
        long aliasesVersion = instance.getAliasesVersion();
        long globalCheckpoint = instance.getGlobalCheckpoint();
        long maxSeqNo = instance.getMaxSeqNo();
        long maxSeqNoOfUpdatesOrDeletes = instance.getMaxSeqNoOfUpdatesOrDeletes();
        Translog.Operation[] operations = instance.getOperations();
        long tookInMillis = instance.getTookInMillis();

        switch (between(0, 7)) {
            case 0 -> mappingVersion = randomValueOtherThan(mappingVersion, ESTestCase::randomNonNegativeLong);
            case 1 -> settingsVersion = randomValueOtherThan(settingsVersion, ESTestCase::randomNonNegativeLong);
            case 2 -> aliasesVersion = randomValueOtherThan(aliasesVersion, ESTestCase::randomNonNegativeLong);
            case 3 -> globalCheckpoint = randomValueOtherThan(globalCheckpoint, ESTestCase::randomNonNegativeLong);
            case 4 -> {
                long currentGlobalCheckpoint = globalCheckpoint;
                if (currentGlobalCheckpoint == Long.MAX_VALUE && maxSeqNo == Long.MAX_VALUE) {
                    globalCheckpoint = randomValueOtherThan(globalCheckpoint, ESTestCase::randomNonNegativeLong);
                } else {
                    maxSeqNo = randomValueOtherThan(maxSeqNo, () -> randomLongBetween(currentGlobalCheckpoint, Long.MAX_VALUE));
                }
            }
            case 5 -> maxSeqNoOfUpdatesOrDeletes = randomValueOtherThan(
                maxSeqNoOfUpdatesOrDeletes,
                () -> randomLongBetween(-1, Long.MAX_VALUE)
            );
            case 6 -> {
                if (operations.length == 0 || randomBoolean()) {
                    operations = Arrays.copyOf(operations, operations.length + 1);
                    operations[operations.length - 1] = new Translog.NoOp(operations.length - 1, 0, "test");
                } else {
                    operations = Arrays.copyOf(operations, operations.length - 1);
                }
            }
            case 7 -> tookInMillis = randomValueOtherThan(tookInMillis, ESTestCase::randomNonNegativeLong);
            default -> throw new AssertionError("Illegal randomisation branch");
        }

        return new ShardChangesAction.Response(
            mappingVersion,
            settingsVersion,
            aliasesVersion,
            globalCheckpoint,
            maxSeqNo,
            maxSeqNoOfUpdatesOrDeletes,
            operations,
            tookInMillis
        );
    }

    @Override
    protected Writeable.Reader<ShardChangesAction.Response> instanceReader() {
        return ShardChangesAction.Response::new;
    }
}

/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.expression.function.scalar.timeseries;

import org.elasticsearch.TransportVersion;
import org.elasticsearch.test.TransportVersionUtils;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.expression.AbstractExpressionSerializationTests;

import java.io.IOException;
import java.util.List;

import static org.hamcrest.Matchers.containsString;

public class TimeSeriesMetadataFilterSerializationTests extends AbstractExpressionSerializationTests<TimeSeriesMetadataFilter> {
    @Override
    protected TimeSeriesMetadataFilter createTestInstance() {
        return new TimeSeriesMetadataFilter(
            randomSource(),
            randomChild(),
            randomList(0, 10, AbstractExpressionSerializationTests::randomChild),
            randomBoolean(),
            randomBoolean(),
            TimeSeriesMetadataPathSerializationTests.randomRoots()
        );
    }

    @Override
    protected TimeSeriesMetadataFilter mutateInstance(TimeSeriesMetadataFilter instance) throws IOException {
        Source source = instance.source();
        Expression metadata = instance.children().getFirst();
        List<Expression> keys = instance.keys();
        boolean exclude = instance.exclude();
        boolean labelSet = instance.labelSet();
        List<String> roots = instance.roots();
        switch (between(0, 4)) {
            case 0 -> metadata = randomValueOtherThan(metadata, AbstractExpressionSerializationTests::randomChild);
            case 1 -> keys = randomValueOtherThan(keys, () -> randomList(0, 10, AbstractExpressionSerializationTests::randomChild));
            case 2 -> exclude = exclude == false;
            case 3 -> labelSet = labelSet == false;
            case 4 -> roots = randomValueOtherThan(roots, TimeSeriesMetadataPathSerializationTests::randomRoots);
            default -> throw new AssertionError();
        }
        return new TimeSeriesMetadataFilter(source, metadata, keys, exclude, labelSet, roots);
    }

    /** A node that does not know the label set form reads the metadata form, and is never sent the label set form. */
    public void testLabelSetRequiresTransportVersion() throws IOException {
        TransportVersion before = TransportVersionUtils.getPreviousVersion(TimeSeriesMetadataFilter.TS_METADATA_LABEL_SET);
        TimeSeriesMetadataFilter instance = createTestInstance();
        TimeSeriesMetadataFilter metadataForm = new TimeSeriesMetadataFilter(
            instance.source(),
            instance.children().getFirst(),
            instance.keys(),
            instance.exclude(),
            false,
            instance.roots()
        );
        assertEquals(metadataForm, copyInstance(metadataForm, before));

        TimeSeriesMetadataFilter labelSetForm = new TimeSeriesMetadataFilter(
            instance.source(),
            instance.children().getFirst(),
            instance.keys(),
            instance.exclude(),
            true,
            instance.roots()
        );
        var e = expectThrows(IllegalStateException.class, () -> copyInstance(labelSetForm, before));
        assertThat(e.getMessage(), containsString("label set"));
    }
}

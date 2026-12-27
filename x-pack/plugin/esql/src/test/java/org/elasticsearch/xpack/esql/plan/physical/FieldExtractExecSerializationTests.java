/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.plan.physical;

import org.elasticsearch.common.io.stream.BytesStreamOutput;
import org.elasticsearch.index.mapper.MappedFieldType;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.FieldAttribute;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.type.EsField;
import org.elasticsearch.xpack.esql.io.stream.PlanStreamOutput;

import java.io.IOException;
import java.util.List;
import java.util.Map;

import static org.hamcrest.Matchers.containsString;

public class FieldExtractExecSerializationTests extends AbstractPhysicalPlanSerializationTests<FieldExtractExec> {
    public static FieldExtractExec randomFieldExtractExec(int depth) {
        Source source = randomSource();
        PhysicalPlan child = randomChild(depth);
        List<Attribute> attributesToExtract = randomFieldAttributes(1, 4, false);
        return new FieldExtractExec(source, child, attributesToExtract, MappedFieldType.FieldExtractPreference.NONE);
    }

    @Override
    protected FieldExtractExec createTestInstance() {
        return randomFieldExtractExec(0);
    }

    @Override
    protected FieldExtractExec mutateInstance(FieldExtractExec instance) throws IOException {
        PhysicalPlan child = instance.child();
        List<Attribute> attributesToExtract = instance.attributesToExtract();
        if (randomBoolean()) {
            child = randomValueOtherThan(child, () -> randomChild(0));
        } else {
            attributesToExtract = randomValueOtherThan(attributesToExtract, () -> randomFieldAttributes(1, 4, false));
        }
        return new FieldExtractExec(instance.source(), child, attributesToExtract, MappedFieldType.FieldExtractPreference.NONE);
    }

    @Override
    protected boolean alwaysEmptySource() {
        return true;
    }

    public void testExplicitSourceAttributeCannotBeSerialized() throws IOException {
        PhysicalPlan child = randomChild(0);
        Attribute explicitDoc = new FieldAttribute(
            Source.EMPTY,
            null,
            null,
            "_doc",
            new EsField("_doc", DataType.DOC_DATA_TYPE, Map.of(), false, EsField.TimeSeriesFieldType.UNKNOWN),
            true
        );
        FieldExtractExec exec = new FieldExtractExec(
            Source.EMPTY,
            child,
            randomFieldAttributes(1, 2, false),
            explicitDoc,
            MappedFieldType.FieldExtractPreference.NONE
        );
        try (BytesStreamOutput out = new BytesStreamOutput(); PlanStreamOutput planOut = new PlanStreamOutput(out, configuration())) {
            UnsupportedOperationException e = expectThrows(UnsupportedOperationException.class, () -> exec.writeTo(planOut));
            assertThat(e.getMessage(), containsString("explicit sourceAttribute"));
        }
    }
}

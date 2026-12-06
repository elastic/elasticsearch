/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.expression.function.scalar.string;

import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.expression.function.ErrorsForCasesWithoutExamplesTestCase;
import org.elasticsearch.xpack.esql.expression.function.TestCaseSupplier;
import org.hamcrest.Matcher;

import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.stream.Stream;

import static org.elasticsearch.common.logging.LoggerMessageFormat.format;
import static org.hamcrest.Matchers.equalTo;

public class TopSemanticChunksErrorTests extends ErrorsForCasesWithoutExamplesTestCase {

    @Override
    protected List<TestCaseSupplier> cases() {
        return paramsToSuppliers(TopSemanticChunksTests.parameters());
    }

    @Override
    protected Stream<List<DataType>> testCandidates(List<TestCaseSupplier> cases, Set<List<DataType>> valid) {
        // The query accepts every string type, but the test cases only list keyword and text.
        Set<List<DataType>> validWithAcceptedTypes = new HashSet<>(valid);
        for (DataType queryDataType : DataType.stringTypes()) {
            if (DataType.UNDER_CONSTRUCTION.contains(queryDataType)) {
                continue;
            }
            validWithAcceptedTypes.add(List.of(DataType.TEXT, queryDataType));
            validWithAcceptedTypes.add(List.of(DataType.TEXT, queryDataType, DataType.UNSUPPORTED));
        }
        return super.testCandidates(cases, validWithAcceptedTypes).filter(sig -> false == sig.contains(DataType.NULL));
    }

    @Override
    protected Expression build(Source source, List<Expression> args) {
        return new TopSemanticChunks(source, args.get(0), args.get(1), args.size() > 2 ? args.get(2) : null);
    }

    @Override
    protected Matcher<String> expectedTypeErrorMatcher(List<Set<DataType>> validPerPosition, List<DataType> signature) {
        return equalTo(errorMessage(validPerPosition, signature));
    }

    private static String errorMessage(List<Set<DataType>> validPerPosition, List<DataType> signature) {
        if (signature.size() > 2 && signature.get(0) == DataType.TEXT && DataType.isString(signature.get(1))) {
            // Map expressions have different error messages.
            return format(null, "third argument of [{}] must be a map expression, received []", sourceForSignature(signature));
        }
        return typeErrorMessage(true, validPerPosition, signature, (v, p) -> p == 0 ? "text" : "string");
    }
}

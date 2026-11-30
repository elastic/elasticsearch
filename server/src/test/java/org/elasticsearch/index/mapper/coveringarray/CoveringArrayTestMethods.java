/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.mapper.coveringarray;

import com.carrotsearch.randomizedtesting.ClassModel;
import com.carrotsearch.randomizedtesting.TestMethodProvider;

import org.apache.lucene.tests.util.LuceneJUnit3MethodProvider;
import org.elasticsearch.index.mapper.FieldTypeTestCase;

import java.lang.reflect.Method;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;

/**
 * The test methods of a covering-array class, without the ones every mapper test class inherits from {@link FieldTypeTestCase}. They are
 * not needed and only add to the overall runtime.
 */
public class CoveringArrayTestMethods implements TestMethodProvider {
    @Override
    public Collection<Method> getTestMethods(Class<?> suiteClass, ClassModel classModel) {
        List<Method> methods = new ArrayList<>(new LuceneJUnit3MethodProvider().getTestMethods(suiteClass, classModel));
        methods.removeIf(method -> method.getDeclaringClass() == FieldTypeTestCase.class);
        return methods;
    }
}

/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.analysis;

import org.elasticsearch.index.IndexMode;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.core.expression.Alias;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.NameId;
import org.elasticsearch.xpack.esql.core.expression.Nullability;
import org.elasticsearch.xpack.esql.core.expression.ReferenceAttribute;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.plan.logical.EsRelation;
import org.elasticsearch.xpack.esql.plan.logical.Eval;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.Project;
import org.elasticsearch.xpack.esql.plan.logical.UnionAll;

import java.util.AbstractList;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;

import static org.elasticsearch.xpack.esql.analysis.Analyzer.ResolveUnionTypesInUnionAll.outputToPlans;
import static org.hamcrest.Matchers.lessThanOrEqualTo;

public class UnionAllOutputReferencesTests extends ESTestCase {

    public void testWideUnionOutputIsNotScannedForEveryBranchAttribute() {
        int width = randomIntBetween(1_000, 2_000);
        CountingList output = new CountingList(attributes(width));
        UnionAll union = new UnionAll(Source.EMPTY, List.of(relation("a", attributes(width)), relation("b", attributes(width))), output);
        output.reads = 0;

        assertEquals(Map.of(), outputToPlans(union, union, Collections.nCopies(width, null)));
        assertThat(output.reads, lessThanOrEqualTo(2 * width));
    }

    public void testCompatibleColumnsDoNotCollectReferences() {
        Attribute attribute = attribute("field", new NameId());
        CountingList output = new CountingList(List.of(attribute));
        UnionAll union = new UnionAll(Source.EMPTY, List.of(relation("a", output), relation("b", output)), output);
        LogicalPlan plan = new Eval(Source.EMPTY, union, List.of(new Alias(Source.EMPTY, "used", attribute)));
        output.reads = 0;

        assertEquals(Map.of(), outputToPlans(union, plan, List.of(DataType.KEYWORD)));
        assertEquals(0, output.reads);
    }

    public void testReferencesPreserveNamesIdentityAndProjectDescendants() {
        NameId first = new NameId();
        NameId second = new NameId();
        Attribute outputAttribute = attribute("same", first);
        Attribute sameNameOtherId = attribute("same", second);
        Attribute renamed = attribute("renamed", first);
        Attribute encountered = attribute("same", first);
        UnionAll union = new UnionAll(
            Source.EMPTY,
            List.of(relation("a", List.of()), relation("b", List.of())),
            List.of(outputAttribute, sameNameOtherId, renamed)
        );
        Eval eval = new Eval(
            Source.EMPTY,
            union,
            List.of(
                new Alias(Source.EMPTY, "first", encountered),
                new Alias(Source.EMPTY, "second", sameNameOtherId),
                new Alias(Source.EMPTY, "renamed", renamed),
                new Alias(Source.EMPTY, "repeat", encountered),
                new Alias(Source.EMPTY, "wrong_name", attribute("absent", first)),
                new Alias(Source.EMPTY, "wrong_id", attribute("same", new NameId())),
                new Alias(Source.EMPTY, "equal_id_value", attribute("same", new NameId(Long.parseLong(first.toString()))))
            )
        );
        Project project = new Project(Source.EMPTY, eval, List.of(new Alias(Source.EMPTY, "project_only", outputAttribute)));

        Map<Attribute, List<LogicalPlan>> references = outputToPlans(
            union,
            project,
            Arrays.asList(DataType.KEYWORD, null, DataType.KEYWORD)
        );
        assertEquals(Map.of(encountered, List.of(eval, eval), sameNameOtherId, List.of(eval), renamed, List.of(eval)), references);
        assertSame(encountered, references.keySet().stream().filter(a -> a.equals(encountered)).findFirst().orElseThrow());
    }

    private static Attribute attribute(String name, NameId id) {
        return new ReferenceAttribute(Source.EMPTY, null, name, DataType.KEYWORD, Nullability.FALSE, id, false);
    }

    private static List<Attribute> attributes(int width) {
        List<Attribute> attributes = new ArrayList<>(width);
        for (int i = 0; i < width; i++) {
            attributes.add(attribute("field" + i, new NameId()));
        }
        return attributes;
    }

    private static LogicalPlan relation(String name, List<Attribute> attributes) {
        return new EsRelation(Source.EMPTY, name, IndexMode.STANDARD, Map.of(), Map.of(), Map.of(), attributes);
    }

    private static class CountingList extends AbstractList<Attribute> {
        private final List<Attribute> attributes;
        private int reads;

        private CountingList(List<Attribute> attributes) {
            this.attributes = attributes;
        }

        @Override
        public Attribute get(int index) {
            reads++;
            return attributes.get(index);
        }

        @Override
        public int size() {
            return attributes.size();
        }
    }
}

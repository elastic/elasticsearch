/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.optimizer;

import org.elasticsearch.compute.aggregation.AggregatorMode;
import org.elasticsearch.index.IndexMode;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.common.Failures;
import org.elasticsearch.xpack.esql.core.expression.Alias;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.FieldAttribute;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.type.EsField;
import org.elasticsearch.xpack.esql.expression.function.aggregate.FirstDocId;
import org.elasticsearch.xpack.esql.plan.logical.EsRelation;
import org.elasticsearch.xpack.esql.plan.logical.Project;
import org.elasticsearch.xpack.esql.plan.physical.AggregateExec;
import org.elasticsearch.xpack.esql.plan.physical.EsQueryExec;
import org.elasticsearch.xpack.esql.plan.physical.ExchangeExec;
import org.elasticsearch.xpack.esql.plan.physical.FetchExec;
import org.elasticsearch.xpack.esql.plan.physical.FragmentExec;
import org.elasticsearch.xpack.esql.plan.physical.MergeExec;
import org.elasticsearch.xpack.esql.plan.physical.PhysicalPlan;
import org.elasticsearch.xpack.esql.plan.physical.ProjectExec;

import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.hamcrest.Matchers.containsString;

/**
 * Documents leave the node that read them only for a {@link FetchExec} above the exchange, which loads their columns from
 * the nodes that own them, and they never reach the results.
 */
public class PhysicalVerifierFetchTests extends ESTestCase {
    private final Attribute doc = newDoc();
    private final FieldAttribute a = field("a", DataType.LONG);
    private final FieldAttribute b = field("b", DataType.KEYWORD);

    public void testFetchAboveTheExchange() {
        PhysicalPlan plan = new ProjectExec(Source.EMPTY, fetch(exchange(doc, a), doc), List.of(a, b));
        Failures failures = verify(plan);
        assertFalse(failures.toString(), failures.hasFailures());
    }

    public void testDocumentsCrossAnExchangeOnlyForAFetch() {
        PhysicalPlan plan = new ProjectExec(Source.EMPTY, exchange(doc, a), List.of(a));
        assertThat(verify(plan).toString(), containsString("document identity [_doc] can only cross an exchange for a fetch"));
    }

    public void testDocumentsAreNotReturned() {
        PhysicalPlan plan = fetch(exchange(doc, a), doc);
        assertThat(verify(plan).toString(), containsString("document identity [_doc] cannot be returned"));
    }

    public void testFetchReadsDocuments() {
        PhysicalPlan plan = new ProjectExec(Source.EMPTY, fetch(exchange(doc, a), a), List.of(a, b));
        String failures = verify(plan).toString();
        assertThat(failures, containsString("must read a [_doc] attribute"));
        assertThat("the documents cross for nothing", failures, containsString("can only cross an exchange for a fetch"));
    }

    /** A fetch loads documents the data nodes sent. A {@code _doc} that never left its node has nothing to fetch from. */
    public void testFetchReadsDocumentsThatCrossedAnExchange() {
        PhysicalPlan plan = new ProjectExec(Source.EMPTY, fetch(fragment(doc, a), doc), List.of(a, b));
        assertThat(verify(plan).toString(), containsString("must read a [_doc] that crossed an exchange"));
    }

    /**
     * A {@code FORK} merges the {@code _doc} of every branch at one position, so the fetch after the merge reads the
     * documents that crossed the exchange of each branch.
     */
    public void testTheDocumentsOfEveryForkBranchReachTheFetchThroughTheMerge() {
        Attribute mergedDoc = newDoc();
        Attribute mergedA = field("a", DataType.LONG);
        MergeExec fork = fork(List.of(mergedDoc, mergedA), exchange(newDoc(), a), exchange(newDoc(), a));
        PhysicalPlan plan = new ProjectExec(Source.EMPTY, fetch(fork, mergedDoc), List.of(mergedA, b));
        Failures failures = verify(plan);
        assertFalse(failures.toString(), failures.hasFailures());
    }

    /**
     * One branch of a {@code FORK} sends its documents across an exchange, the other reads them on the coordinator. The
     * fetch can't load the documents of the second branch, though those of the first crossed.
     */
    public void testTheDocumentsOfEveryForkBranchMustCrossAnExchange() {
        Attribute mergedDoc = newDoc();
        Attribute mergedA = field("a", DataType.LONG);
        MergeExec fork = fork(List.of(mergedDoc, mergedA), exchange(newDoc(), a), fragment(newDoc(), a));
        PhysicalPlan plan = new ProjectExec(Source.EMPTY, fetch(fork, mergedDoc), List.of(mergedA, b));
        assertThat(verify(plan).toString(), containsString("must read a [_doc] that crossed an exchange"));
    }

    /** The merge doesn't take the {@code _doc} of a branch at its position of documents, so the fetch never reads it. */
    public void testABranchWhoseDocumentsTheMergeDoesNotTakeCannotSendThem() {
        Attribute mergedDoc = newDoc();
        Attribute mergedA = field("a", DataType.LONG);
        MergeExec fork = fork(List.of(mergedDoc, mergedA), exchange(newDoc(), a), exchange(a, newDoc()));
        PhysicalPlan plan = new ProjectExec(Source.EMPTY, fetch(fork, mergedDoc), List.of(mergedA, b));
        assertThat(verify(plan).toString(), containsString("document identity [_doc] can only cross an exchange for a fetch"));
    }

    /**
     * {@code FUSE} groups the merged rows by document and keeps the first {@code _doc} of each group, so the fetch reads
     * the documents that crossed the exchange of each branch through the aggregation.
     */
    public void testTheDocumentsOfEveryForkBranchReachTheFetchThroughFuse() {
        Attribute mergedDoc = newDoc();
        Attribute mergedA = field("a", DataType.LONG);
        MergeExec fork = fork(List.of(mergedDoc, mergedA), exchange(newDoc(), a), exchange(newDoc(), a));
        Alias firstDoc = firstDocOf(mergedDoc);
        PhysicalPlan plan = new ProjectExec(Source.EMPTY, fetch(byDocument(fork, mergedA, firstDoc), firstDoc.toAttribute()), List.of(b));
        Failures failures = verify(plan);
        assertFalse(failures.toString(), failures.hasFailures());
    }

    /** The aggregation keeps the first {@code _doc} of each group, and one branch never sent its documents. */
    public void testTheFirstDocumentsOfFuseMustCrossAnExchange() {
        Attribute mergedDoc = newDoc();
        Attribute mergedA = field("a", DataType.LONG);
        MergeExec fork = fork(List.of(mergedDoc, mergedA), exchange(newDoc(), a), fragment(newDoc(), a));
        Alias firstDoc = firstDocOf(mergedDoc);
        PhysicalPlan plan = new ProjectExec(Source.EMPTY, fetch(byDocument(fork, mergedA, firstDoc), firstDoc.toAttribute()), List.of(b));
        assertThat(verify(plan).toString(), containsString("must read a [_doc] that crossed an exchange"));
    }

    private FetchExec fetch(PhysicalPlan child, Attribute documents) {
        return new FetchExec(Source.EMPTY, child, documents, List.of(b), List.of(), "idx", Map.of("", List.of("idx")), null);
    }

    private ExchangeExec exchange(Attribute... output) {
        return new ExchangeExec(Source.EMPTY, List.of(output), false, fragment(output));
    }

    /** The plan of the data nodes, without the exchange that sends its rows to the coordinator. */
    private FragmentExec fragment(Attribute... output) {
        Set<Attribute> relationOutput = new LinkedHashSet<>(List.of(doc, a, b));
        relationOutput.addAll(List.of(output));
        EsRelation relation = new EsRelation(
            Source.EMPTY,
            "idx",
            IndexMode.STANDARD,
            Map.of(),
            Map.of(),
            Map.of(),
            List.copyOf(relationOutput)
        );
        return new FragmentExec(new Project(Source.EMPTY, relation, List.of(output)));
    }

    private static MergeExec fork(List<Attribute> output, PhysicalPlan... branches) {
        return new MergeExec(Source.EMPTY, List.of(branches), output, MergeExec.Kind.FORK);
    }

    private static Alias firstDocOf(Attribute doc) {
        return new Alias(Source.EMPTY, doc.name(), new FirstDocId(Source.EMPTY, doc));
    }

    /** The aggregation of {@code FUSE}, which groups the rows by a key of their document. */
    private static AggregateExec byDocument(PhysicalPlan child, Attribute key, Alias firstDoc) {
        return new AggregateExec(Source.EMPTY, child, List.of(key), List.of(key, firstDoc), AggregatorMode.SINGLE, List.of(), null);
    }

    private static Attribute newDoc() {
        return new FieldAttribute(Source.EMPTY, null, null, EsQueryExec.DOC_ID_FIELD.getName(), EsQueryExec.DOC_ID_FIELD);
    }

    private static Failures verify(PhysicalPlan plan) {
        return PhysicalVerifier.INSTANCE.verify(plan, plan.output());
    }

    private static FieldAttribute field(String name, DataType type) {
        return new FieldAttribute(Source.EMPTY, name, new EsField(name, type, Map.of(), true, EsField.TimeSeriesFieldType.NONE));
    }
}

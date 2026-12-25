/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.optimizer;

import org.elasticsearch.xpack.esql.capabilities.PostPhysicalOptimizationVerificationAware;
import org.elasticsearch.xpack.esql.common.Failures;
import org.elasticsearch.xpack.esql.core.expression.Alias;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.Expressions;
import org.elasticsearch.xpack.esql.core.expression.NameId;
import org.elasticsearch.xpack.esql.core.expression.NamedExpression;
import org.elasticsearch.xpack.esql.expression.function.aggregate.FirstDocId;
import org.elasticsearch.xpack.esql.optimizer.rules.PlanConsistencyChecker;
import org.elasticsearch.xpack.esql.plan.logical.ExecutesOn;
import org.elasticsearch.xpack.esql.plan.physical.AggregateExec;
import org.elasticsearch.xpack.esql.plan.physical.EsQueryExec;
import org.elasticsearch.xpack.esql.plan.physical.ExchangeExec;
import org.elasticsearch.xpack.esql.plan.physical.FetchExec;
import org.elasticsearch.xpack.esql.plan.physical.FieldExtractExec;
import org.elasticsearch.xpack.esql.plan.physical.MergeExec;
import org.elasticsearch.xpack.esql.plan.physical.PhysicalPlan;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

import static org.elasticsearch.xpack.esql.common.Failure.fail;

/** Physical plan verifier. */
public final class PhysicalVerifier extends PostOptimizationPhasePlanVerifier<PhysicalPlan> {
    public static final PhysicalVerifier LOCAL_INSTANCE = new PhysicalVerifier(true);
    public static final PhysicalVerifier INSTANCE = new PhysicalVerifier(false);

    private PhysicalVerifier(boolean isLocal) {
        super(isLocal);
    }

    @Override
    protected void checkPlanConsistency(PhysicalPlan optimizedPlan, Failures failures, Failures depFailures) {
        optimizedPlan.forEachDown(p -> {
            if (p instanceof FieldExtractExec fieldExtractExec) {
                Attribute sourceAttribute = fieldExtractExec.sourceAttribute();
                if (sourceAttribute == null) {
                    failures.add(
                        fail(
                            fieldExtractExec,
                            "Need to add field extractor for [{}] but cannot detect source attributes from node [{}]",
                            Expressions.names(fieldExtractExec.attributesToExtract()),
                            fieldExtractExec.child()
                        )
                    );
                } else if (EsQueryExec.isDocAttribute(sourceAttribute) == false) {
                    failures.add(fail(fieldExtractExec, "[{}] must read a [_doc] attribute", fieldExtractExec.nodeString()));
                }
            }

            // This check applies only for coordinator physical plans (isLocal == false)
            if (isLocal == false && p instanceof ExecutesOn ex && ex.executesOn() == ExecutesOn.ExecuteLocation.REMOTE) {
                failures.add(
                    fail(
                        p,
                        "Physical plan contains remote executing operation [{}] in local part. "
                            + "This usually means this command is incompatible with some of the preceding commands.",
                        p.nodeName()
                    )
                );
            }

            if (p instanceof FetchExec fetch && EsQueryExec.isDocAttribute(fetch.doc()) == false) {
                failures.add(fail(fetch, "[{}] must read a [_doc] attribute", fetch.nodeString()));
            }

            PlanConsistencyChecker.checkPlan(p, depFailures);

            if (failures.hasFailures() == false) {
                if (p instanceof PostPhysicalOptimizationVerificationAware va) {
                    va.postPhysicalOptimizationVerification(failures);
                }
                p.forEachExpression(ex -> {
                    if (ex instanceof PostPhysicalOptimizationVerificationAware va) {
                        va.postPhysicalOptimizationVerification(failures);
                    }
                });
            }
        });

        if (isLocal == false) {
            checkDocumentsLeaveTheirNodeOnlyForAFetch(optimizedPlan, failures);
            checkFetchesReadDocumentsThatLeftTheirNode(optimizedPlan, failures);
            if (optimizedPlan.output().stream().anyMatch(EsQueryExec::isDocAttribute)) {
                failures.add(fail(optimizedPlan, "document identity [_doc] cannot be returned, found {}", optimizedPlan.output()));
            }
        }
    }

    /**
     * Rows carry their {@code _doc} across an exchange only for a {@link FetchExec} above it, which loads the documents
     * from the nodes that own them. A {@code _doc} that left its node is good for nothing else, because only the node
     * that read it can load the document.
     */
    private static void checkDocumentsLeaveTheirNodeOnlyForAFetch(PhysicalPlan plan, Failures failures) {
        Set<NameId> fetched = new HashSet<>();
        plan.forEachDown(FetchExec.class, fetch -> fetched.addAll(documentsReadBy(fetch)));
        plan.forEachDown(ExchangeExec.class, exchange -> {
            for (Attribute attribute : exchange.output()) {
                if (EsQueryExec.isDocAttribute(attribute) && fetched.contains(attribute.id()) == false) {
                    failures.add(
                        fail(exchange, "document identity [_doc] can only cross an exchange for a fetch [{}]", exchange.nodeString())
                    );
                }
            }
        });
    }

    /**
     * A {@link FetchExec} loads the documents of the rows the data nodes sent, so its {@code _doc} crosses an exchange
     * below it. The logical planner adds the fetch above a cut and relies on the mapper to put that exchange below it.
     */
    private static void checkFetchesReadDocumentsThatLeftTheirNode(PhysicalPlan plan, Failures failures) {
        plan.forEachDown(FetchExec.class, fetch -> {
            if (crossedAnExchange(fetch.child(), Set.of(fetch.doc().id())) == false) {
                failures.add(fail(fetch, "[{}] must read a [_doc] that crossed an exchange", fetch.nodeString()));
            }
        });
    }

    /**
     * Whether the {@code _doc} that {@code plan} outputs as one of {@code documents} crossed an exchange. A merge takes the
     * {@code _doc} of each branch at the same position, so the {@code _doc} of every branch must have crossed one. An
     * aggregation keeps the first {@code _doc} of each group, which must have crossed one too.
     */
    private static boolean crossedAnExchange(PhysicalPlan plan, Set<NameId> documents) {
        if (plan instanceof ExchangeExec exchange && exchange.output().stream().anyMatch(attribute -> documents.contains(attribute.id()))) {
            return true;
        }
        if (plan instanceof MergeExec merge) {
            List<Integer> positions = positionsOf(merge, documents);
            if (positions.isEmpty() == false) {
                return merge.children().stream().allMatch(branch -> crossedAnExchange(branch, documentsAt(branch, positions)));
            }
        }
        if (plan instanceof AggregateExec aggregate) {
            Set<NameId> firstDocuments = firstDocumentsOf(aggregate, documents);
            if (firstDocuments.isEmpty() == false) {
                return crossedAnExchange(aggregate.child(), firstDocuments);
            }
        }
        return plan.children().stream().anyMatch(child -> crossedAnExchange(child, documents));
    }

    /**
     * The ids of the {@code _doc} columns {@code fetch} reads, below it. A {@code FORK} merges the {@code _doc} of each
     * branch at the same position, and an aggregation like the one of {@code FUSE} keeps the first {@code _doc} of each
     * group, so one fetch can read the {@code _doc} of several exchanges.
     */
    private static Set<NameId> documentsReadBy(FetchExec fetch) {
        Set<NameId> documents = new HashSet<>();
        documents.add(fetch.doc().id());
        // parents come first, so the _doc a node passes on is known before the nodes below it
        fetch.child().forEachDown(node -> {
            if (node instanceof MergeExec merge) {
                List<Integer> positions = positionsOf(merge, documents);
                for (PhysicalPlan branch : merge.children()) {
                    documents.addAll(documentsAt(branch, positions));
                }
            } else if (node instanceof AggregateExec aggregate) {
                documents.addAll(firstDocumentsOf(aggregate, documents));
            }
        });
        return documents;
    }

    /** The ids of the {@code _doc} columns whose first value per group {@code aggregate} outputs as one of {@code documents}. */
    private static Set<NameId> firstDocumentsOf(AggregateExec aggregate, Set<NameId> documents) {
        Set<NameId> firstDocuments = new HashSet<>();
        for (NamedExpression expression : aggregate.aggregates()) {
            if (documents.contains(expression.id())
                && expression instanceof Alias alias
                && alias.child() instanceof FirstDocId firstDocId
                && firstDocId.field() instanceof Attribute doc) {
                firstDocuments.add(doc.id());
            }
        }
        return firstDocuments;
    }

    /** The positions of the merge output that hold one of {@code documents}. */
    private static List<Integer> positionsOf(MergeExec merge, Set<NameId> documents) {
        List<Integer> positions = new ArrayList<>();
        for (int position = 0; position < merge.output().size(); position++) {
            if (documents.contains(merge.output().get(position).id())) {
                positions.add(position);
            }
        }
        return positions;
    }

    /** The ids of the columns {@code branch} sends the merge at {@code positions}. */
    private static Set<NameId> documentsAt(PhysicalPlan branch, List<Integer> positions) {
        Set<NameId> documents = new HashSet<>();
        for (int position : positions) {
            documents.add(branch.output().get(position).id());
        }
        return documents;
    }
}

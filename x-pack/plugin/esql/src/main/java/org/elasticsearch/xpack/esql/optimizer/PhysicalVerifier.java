/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.optimizer;

import org.elasticsearch.xpack.esql.capabilities.PostPhysicalOptimizationVerificationAware;
import org.elasticsearch.xpack.esql.common.Failures;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.Expressions;
import org.elasticsearch.xpack.esql.core.expression.FieldAttribute;
import org.elasticsearch.xpack.esql.core.expression.NameId;
import org.elasticsearch.xpack.esql.expression.function.scalar.nested.NestedPredicate;
import org.elasticsearch.xpack.esql.optimizer.rules.PlanConsistencyChecker;
import org.elasticsearch.xpack.esql.plan.logical.ExecutesOn;
import org.elasticsearch.xpack.esql.plan.physical.EsQueryExec;
import org.elasticsearch.xpack.esql.plan.physical.ExchangeExec;
import org.elasticsearch.xpack.esql.plan.physical.ExternalSourceExec;
import org.elasticsearch.xpack.esql.plan.physical.FetchExec;
import org.elasticsearch.xpack.esql.plan.physical.FieldExtractExec;
import org.elasticsearch.xpack.esql.plan.physical.PhysicalPlan;

import java.util.HashSet;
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

        if (isLocal) {
            checkNestedPredicatesReachedTheSource(optimizedPlan, failures);
        }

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
        plan.forEachDown(FetchExec.class, fetch -> fetched.add(fetch.doc().id()));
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
     * A {@code NESTED_ANY} over a dataset's list column is answered by the reader alone, so one left in the plan after the
     * local rules ran reached no reader and would evaluate over rows that carry no elements. {@code PushFiltersToSource}
     * refuses the filter it plans; this catches the predicate no rule put over a source, as a command between the dataset and
     * the {@code WHERE} leaves. A predicate bound over an index reads its children through {@link FieldAttribute} inputs and
     * is evaluated where it stands, so it is not refused here.
     */
    private static void checkNestedPredicatesReachedTheSource(PhysicalPlan plan, Failures failures) {
        plan.forEachDown(node -> {
            if (node instanceof ExternalSourceExec) {
                return;
            }
            ExternalSourceExec[] source = new ExternalSourceExec[1];
            node.forEachDown(ExternalSourceExec.class, external -> source[0] = external);
            if (source[0] == null) {
                return;
            }
            node.forEachExpression(NestedPredicate.class, predicate -> {
                if (predicate.inputs().stream().noneMatch(FieldAttribute.class::isInstance)) {
                    failures.add(
                        fail(
                            node,
                            "NESTED_ANY over [{}] cannot be pushed to the [{}] source: remove the commands between the dataset "
                                + "and the WHERE that holds it",
                            predicate.path(),
                            source[0].sourceType()
                        )
                    );
                }
            });
        });
    }

    /**
     * A {@link FetchExec} loads the documents of the rows the data nodes sent, so its {@code _doc} crosses an exchange
     * below it. The logical planner adds the fetch above a cut and relies on the mapper to put that exchange below it.
     */
    private static void checkFetchesReadDocumentsThatLeftTheirNode(PhysicalPlan plan, Failures failures) {
        plan.forEachDown(FetchExec.class, fetch -> {
            boolean crossed = fetch.child()
                .anyMatch(node -> node instanceof ExchangeExec exchange && exchange.outputSet().contains(fetch.doc()));
            if (crossed == false) {
                failures.add(fail(fetch, "[{}] must read a [_doc] that crossed an exchange", fetch.nodeString()));
            }
        });
    }
}

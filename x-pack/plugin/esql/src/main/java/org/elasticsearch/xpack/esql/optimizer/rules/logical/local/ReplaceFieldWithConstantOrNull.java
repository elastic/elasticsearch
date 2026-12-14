/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.optimizer.rules.logical.local;

import org.elasticsearch.common.lucene.BytesRefs;
import org.elasticsearch.index.IndexMode;
import org.elasticsearch.xpack.esql.analysis.Analyzer;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.AttributeSet;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.FieldAttribute;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.expression.MetadataAttribute;
import org.elasticsearch.xpack.esql.core.expression.ReferenceAttribute;
import org.elasticsearch.xpack.esql.core.expression.TimeSeriesMetadataAttribute;
import org.elasticsearch.xpack.esql.core.type.MissingEsField;
import org.elasticsearch.xpack.esql.expression.function.fulltext.FullTextFunction;
import org.elasticsearch.xpack.esql.expression.function.scalar.nested.NestedPredicate;
import org.elasticsearch.xpack.esql.optimizer.LocalLogicalOptimizerContext;
import org.elasticsearch.xpack.esql.optimizer.rules.RuleUtils;
import org.elasticsearch.xpack.esql.plan.logical.CompoundOutputEval;
import org.elasticsearch.xpack.esql.plan.logical.EsRelation;
import org.elasticsearch.xpack.esql.plan.logical.Eval;
import org.elasticsearch.xpack.esql.plan.logical.ExternalRelation;
import org.elasticsearch.xpack.esql.plan.logical.Filter;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.NestedExpand;
import org.elasticsearch.xpack.esql.plan.logical.OrderBy;
import org.elasticsearch.xpack.esql.plan.logical.ParameterizedQuery;
import org.elasticsearch.xpack.esql.plan.logical.Project;
import org.elasticsearch.xpack.esql.plan.logical.RegexExtract;
import org.elasticsearch.xpack.esql.plan.logical.TimeSeriesAggregate;
import org.elasticsearch.xpack.esql.plan.logical.TopN;
import org.elasticsearch.xpack.esql.plan.logical.UnmappedFieldsAttribute;
import org.elasticsearch.xpack.esql.plan.physical.EsQueryExec;
import org.elasticsearch.xpack.esql.rule.ParameterizedRule;
import org.elasticsearch.xpack.esql.stats.SearchStats;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Predicate;

/**
 * Look for any fields used in the plan that are missing and replaces them with null or look for fields that are constant.
 * This should minimize the plan execution, in the best scenario skipping its execution all together.
 * <p>
 * The {@code _unmapped_fields} column of {@code SET unmapped_fields="LOAD_ALL"} ({@link UnmappedFieldsAttribute}) is missing in
 * the same way when no shard on this node may hold an unmapped field (see {@link SearchStats#mayHoldUnmappedFields}), which saves
 * reading {@code _source} for every row. The column stays in the plan and returns a {@code null}, which is the expected output when
 * there is no unmapped field to return.
 */
public class ReplaceFieldWithConstantOrNull extends ParameterizedRule<LogicalPlan, LogicalPlan, LocalLogicalOptimizerContext> {

    // Prefix for project metadata fields (e.g., _project._alias, _project.my_tag)
    private static final String PROJECT_METADATA_PREFIX = "_project.";

    @Override
    public LogicalPlan apply(LogicalPlan plan, LocalLogicalOptimizerContext localLogicalOptimizerContext) {
        if (plan instanceof TimeSeriesAggregate) {
            // If both f1 and f2 are missing, this rule rewrites `STATS f(f1), f(f2)` as
            // `STATS f(v0), f(v0)`, where `v0` is null. Because the rewritten aggregations
            // are identical, they are treated as `STATS f(v0)`, causing an intermediate
            // output mismatch.
            return plan;
        }
        var lookupFieldsBuilder = AttributeSet.builder();
        var externalFieldsBuilder = AttributeSet.builder();
        var nestedChildrenBuilder = AttributeSet.builder();
        Map<Attribute, Expression> attrToConstant = new HashMap<>();
        plan.forEachUp(ExternalRelation.class, external -> externalFieldsBuilder.addAll(external.output()));
        plan.forEachUp(NestedExpand.class, expand -> nestedChildrenBuilder.addAll(expand.expanded()));
        plan.forEachUp(p -> p.forEachExpression(NestedPredicate.class, predicate -> nestedChildrenBuilder.addAll(predicate.inputs())));
        plan.forEachUp(EsRelation.class, esRelation -> {
            // Looking for indices in LOOKUP mode is correct: during parsing, we assign the expected mode and even if a lookup index
            // is used in the FROM command, it will not be marked with LOOKUP mode there - but STANDARD.
            // It seems like we could instead just look for JOINs and walk down their right hand side to find lookup fields - but this does
            // not work as this rule also gets called just on the right hand side of a JOIN, which means that we don't always know that
            // we're inside the right (or left) branch of a JOIN node. (See PlannerUtils.localPlan - this looks for FragmentExecs and
            // performs local logical optimization of the fragments; the right hand side of a LookupJoinExec can be a FragmentExec.)
            if (esRelation.indexMode() == IndexMode.LOOKUP) {
                lookupFieldsBuilder.addAll(esRelation.output());
            }
            // find constant values only in the main indices
            else if (esRelation.indexMode() == IndexMode.STANDARD) {
                collectConstants(esRelation.output(), localLogicalOptimizerContext, attrToConstant);
            }
        });
        // ParameterizedQuery only appears in the lookup-node plan (via LookupLogicalOptimizer);
        // this is a no-op when the rule runs inside LocalLogicalPlanOptimizer on a data-node plan.
        plan.forEachUp(
            ParameterizedQuery.class,
            paramQuery -> collectConstants(paramQuery.output(), localLogicalOptimizerContext, attrToConstant)
        );
        AttributeSet lookupFields = lookupFieldsBuilder.build();
        AttributeSet externalFields = externalFieldsBuilder.build();
        AttributeSet nestedChildren = nestedChildrenBuilder.build();

        // Do not use the attribute name, this can deviate from the field name for union types; use fieldName() instead.
        // Also retain fields from lookup indices and external sources because we do not have stats for these.
        Predicate<FieldAttribute> shouldBeRetained = f -> f instanceof TimeSeriesMetadataAttribute
            // We should still attempt to load potentially unmapped fields if they're unmapped; that's the whole point! Unless no
            // shard here can hold a value for it outside of its mapping, in which case it is as missing as any other field.
            || (f.isPotentiallyUnmapped() && localLogicalOptimizerContext.searchStats().mayHoldUnmappedField(f.fieldName()))
            // The source (or doc) field is added to the relation output as a hack to enable late materialization in the reduce driver.
            || EsQueryExec.isDocAttribute(f)
            // MissingEsField means the coordinator explicitly nullified this field (unmapped_fields="nullify").
            // Don't retain it even if the field physically exists (e.g. flattened subfields are mapped in Lucene
            // but absent from field caps).
            || (f.field() instanceof MissingEsField == false && localLogicalOptimizerContext.searchStats().exists(f.fieldName()))
            || lookupFields.contains(f)
            || externalFields.contains(f)
            // The expansion reads a child of a nested field from its hidden child documents, which no shard's stats count as a field.
            || nestedChildren.contains(f);

        boolean nullifyUnmappedFields = localLogicalOptimizerContext.searchStats().mayHoldUnmappedFields() == false;

        return plan.transformUp(p -> replaceWithNullOrConstant(p, shouldBeRetained, nullifyUnmappedFields, attrToConstant));
    }

    private LogicalPlan replaceWithNullOrConstant(
        LogicalPlan plan,
        Predicate<FieldAttribute> shouldBeRetained,
        boolean nullifyUnmappedFields,
        Map<Attribute, Expression> attrToConstant
    ) {
        if (plan instanceof EsRelation || plan instanceof ParameterizedQuery) {
            // For any missing field, place an Eval right after the EsRelation/ParameterizedQuery
            // to assign null values to that attribute (using the same name id!),
            // thus avoiding that InsertFieldExtraction inserts a field extraction later.
            // This means that an EsRelation[field1, field2, field3] where field1 and field 3 are missing will be replaced by
            // Project[field1, field2, field3] <- keeps the ordering intact
            // \_Eval[field1 = null, field3 = null]
            // \_EsRelation[field1, field2, field3]
            List<Attribute> relationOutput = plan.output();
            var aliasedNulls = RuleUtils.aliasedNulls(
                relationOutput,
                attr -> (attr instanceof FieldAttribute f && shouldBeRetained.test(f) == false)
                    || (attr instanceof UnmappedFieldsAttribute && nullifyUnmappedFields)
                    || isNoFieldsPlaceholder(attr)
            );
            var nullLiterals = aliasedNulls.v1();
            var newProjections = aliasedNulls.v2();

            if (nullLiterals.size() == 0) {
                return plan;
            }

            Eval eval = new Eval(plan.source(), plan, nullLiterals);
            // This projection is redundant if there's another projection downstream (and no commands depend on the order until we hit it).
            return new Project(plan.source(), eval, newProjections);
        }

        if (plan instanceof Eval
            || plan instanceof Filter
            || plan instanceof OrderBy
            || plan instanceof RegexExtract
            || plan instanceof CompoundOutputEval<?>
            || plan instanceof TopN) {

            // full-text functions need actual index fields to construct Lucene queries
            // Note: AttributeSet uses semanticEquals for lookups, so any FieldAttribute that refers to the same underlying field as
            // one used inside a FullTextFunction is protected here, even if it also appears outside the function (e.g. in a plain equality
            // check). This slight loss of constant-folding opportunity is intentional to keep the logic simple.
            var fullTextFieldArgsBuilder = AttributeSet.builder();
            plan.forEachExpression(FullTextFunction.class, ftf -> ftf.forEachDown(FieldAttribute.class, fullTextFieldArgsBuilder::add));
            AttributeSet fullTextFieldArgs = fullTextFieldArgsBuilder.build();

            LogicalPlan transformed = plan.transformExpressionsOnlyUp(FieldAttribute.class, f -> {
                if (attrToConstant.containsKey(f)) {// handle constant values field and use the value itself instead
                    return fullTextFieldArgs.contains(f) ? f : attrToConstant.get(f);
                } else {// handle missing fields and replace them with null
                    return shouldBeRetained.test(f) ? f : Literal.of(f, null);
                }
            });
            // Handle MetadataAttribute: replace project metadata fields with constant values if available
            // Note: We only replace if we successfully retrieved the constant value.
            // If it's not the case, we leave the attribute as is and let the normal
            // ES|QL execution path handle it via block loaders.
            return transformed.transformExpressionsOnlyUp(MetadataAttribute.class, ma -> {
                if (attrToConstant.containsKey(ma)) {
                    // metadata field has a constant value on this node
                    return attrToConstant.get(ma);
                }
                return ma;
            });
        }

        return plan;
    }

    /**
     * The {@link Analyzer#NO_FIELDS} column of a relation over a mapping without fields: no field loader can produce it, so it
     * becomes a null constant here. Matched by name because the data node reads a deserialized plan, with fresh name ids.
     */
    private static boolean isNoFieldsPlaceholder(Attribute attr) {
        return attr instanceof ReferenceAttribute && attr.synthetic() && Analyzer.NO_FIELDS_NAME.equals(attr.name());
    }

    private static void collectConstants(
        List<Attribute> output,
        LocalLogicalOptimizerContext context,
        Map<Attribute, Expression> attrToConstant
    ) {
        for (Attribute attribute : output) {
            if (attribute instanceof FieldAttribute fa) {
                // Do not use the attribute name, this can deviate from the field name for union types; use fieldName() instead.
                String val = context.searchStats().constantValue(fa.fieldName());
                if (val != null) {
                    attrToConstant.put(attribute, Literal.of(attribute, BytesRefs.toBytesRef(val)));
                }
            } else if (attribute instanceof MetadataAttribute ma && ma.name().startsWith(PROJECT_METADATA_PREFIX)) {
                String val = context.searchStats().constantValue(new FieldAttribute.FieldName(ma.name()));
                if (val != null) {
                    attrToConstant.put(attribute, Literal.of(attribute, BytesRefs.toBytesRef(val)));
                }
            }
        }
    }
}

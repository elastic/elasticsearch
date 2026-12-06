/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.analysis.rules;

import org.apache.lucene.util.BytesRef;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.xpack.esql.analysis.Analyzer;
import org.elasticsearch.xpack.esql.analysis.AnalyzerContext;
import org.elasticsearch.xpack.esql.analysis.ColumnSemantics;
import org.elasticsearch.xpack.esql.core.expression.Alias;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.FieldAttribute;
import org.elasticsearch.xpack.esql.core.expression.FoldContext;
import org.elasticsearch.xpack.esql.core.expression.NameId;
import org.elasticsearch.xpack.esql.core.type.SemanticChunksEsField;
import org.elasticsearch.xpack.esql.core.util.Holder;
import org.elasticsearch.xpack.esql.expression.function.UnresolvedFunction;
import org.elasticsearch.xpack.esql.expression.function.scalar.string.TopSemanticChunks;
import org.elasticsearch.xpack.esql.index.FieldSemantics;
import org.elasticsearch.xpack.esql.plan.logical.DocLineage;
import org.elasticsearch.xpack.esql.plan.logical.EsRelation;
import org.elasticsearch.xpack.esql.plan.logical.Eval;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.UnaryPlan;
import org.elasticsearch.xpack.esql.plan.logical.UnionAll;
import org.elasticsearch.xpack.esql.rule.ParameterizedRule;

import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Map;

import static org.elasticsearch.common.logging.LoggerMessageFormat.format;

/**
 * Replaces each {@code TOP_SEMANTIC_CHUNKS} call with a hidden chunk column of the {@link EsRelation} its field is read from, so
 * that the data node computes the chunks while it loads that column, after any row limit between the index and the call.
 * <p>
 * The column is synthetic, so {@code UnionTypesCleanup} keeps it out of the query's output, and it keeps the field's parent path,
 * so its {@link FieldAttribute#fieldName()} is the field's. It takes the call's source, so loader warnings point at the call.
 * Every call gets its own column, even two identical calls.
 * <p>
 * A call that cannot be served from the field's stored chunks becomes an {@link UnresolvedFunction} that carries the reason,
 * which the verifier reports at the call. The checks run in a fixed order and the first failure wins: lineage, the versions of
 * every queried node, the field's mapping in every queried index, then the query text.
 */
public class ResolveTopSemanticChunks extends ParameterizedRule<LogicalPlan, LogicalPlan, AnalyzerContext> {

    private static final String NAME = "TOP_SEMANTIC_CHUNKS";

    @Override
    public LogicalPlan apply(LogicalPlan plan, AnalyzerContext context) {
        if (plan.anyMatch(ResolveTopSemanticChunks::callsFunction) == false) {
            return plan;
        }
        Resolver resolver = new Resolver(context, ColumnSemantics.collect(plan, context.indexResolution().values()));
        return plan.transformUp(resolver::resolveCalls);
    }

    private static boolean callsFunction(LogicalPlan node) {
        return node.expressions().stream().anyMatch(e -> e.anyMatch(TopSemanticChunks.class::isInstance));
    }

    private static class Resolver {
        private final AnalyzerContext context;
        private final Map<NameId, FieldSemantics> semantics;
        private int columns;

        Resolver(AnalyzerContext context, Map<NameId, FieldSemantics> semantics) {
            this.context = context;
            this.semantics = semantics;
        }

        LogicalPlan resolveCalls(LogicalPlan node) {
            if (callsFunction(node) == false) {
                return node;
            }
            if (node instanceof UnaryPlan == false) {
                // A call in a join condition reads rows that no longer map to one document each.
                return node.transformExpressionsOnly(
                    TopSemanticChunks.class,
                    call -> call.resolved() ? error(call, brokenMessage(call, node)) : call
                );
            }
            Holder<LogicalPlan> input = new Holder<>(((UnaryPlan) node).child());
            LogicalPlan resolved;
            if (node instanceof Eval eval) {
                // A call may read an alias defined earlier in its own EVAL, which is not in the EVAL's input.
                List<Alias> fields = new ArrayList<>(eval.fields().size());
                for (Alias field : eval.fields()) {
                    List<Alias> earlier = List.copyOf(fields);
                    fields.add((Alias) field.transformUp(TopSemanticChunks.class, call -> resolve(call, input, earlier)));
                }
                resolved = new Eval(eval.source(), eval.child(), fields);
            } else {
                resolved = node.transformExpressionsOnly(TopSemanticChunks.class, call -> resolve(call, input, List.of()));
            }
            return ((UnaryPlan) resolved).replaceChild(input.get());
        }

        /**
         * Returns the column that replaces {@code call}, after adding it to {@code input}'s relation and carrying it up through
         * every projection to the call, or the error the call fails with.
         */
        private Expression resolve(TopSemanticChunks call, Holder<LogicalPlan> input, List<Alias> sameEvalAliases) {
            if (call.resolved() == false) {
                return call; // the verifier reports the type error
            }
            DocLineage.Result lineage = call.field() instanceof Attribute column
                ? DocLineage.trace(column, input.get(), sameEvalAliases)
                : new DocLineage.Result(DocLineage.Kind.COMPUTED, null, null, null);
            String error = lineageError(call, lineage);
            if (error == null && context.minimumVersion().supports(SemanticChunksEsField.ESQL_TOP_SEMANTIC_CHUNKS) == false) {
                error = format(
                    null,
                    "[{}] requires every node of every queried cluster to support it, and at least one runs an older version.",
                    NAME
                );
            }
            if (error == null) {
                error = semanticError(call, lineage.field());
            }
            String queryText = queryText(call.query());
            if (error == null && queryText == null) {
                error = format(
                    null,
                    "[{}] query must be a non-null, non-blank constant string, found [{}].",
                    NAME,
                    call.query().sourceText()
                );
            }
            if (error != null) {
                return error(call, error);
            }

            FieldAttribute field = lineage.field();
            TopSemanticChunks.ChunkOptions options = call.chunkOptions();
            FieldAttribute column = new FieldAttribute(
                call.source(),
                field.parentName(),
                null,
                Attribute.rawTemporaryName(field.fieldName().string(), "chunks", Integer.toString(++columns)),
                new SemanticChunksEsField(
                    field.field(),
                    options.numChunks(),
                    options.scoreOrder(),
                    options.numWords(),
                    queryText,
                    null,
                    call.source()
                ),
                true
            );
            EsRelation relation = lineage.relation();
            LogicalPlan withColumn = input.get().transformUp(EsRelation.class, r -> r == relation ? r.withAdditionalAttribute(column) : r);
            input.set(
                Analyzer.carryOverSyntheticAttributesThroughProjects(
                    withColumn,
                    a -> a.id().equals(column.id()),
                    context.unmappedResolution().loadsAllUnmappedFields()
                )
            );
            return column;
        }

        @Nullable
        private String semanticError(TopSemanticChunks call, FieldAttribute field) {
            FieldSemantics fieldSemantics = semantics.get(field.id());
            FieldSemantics.Role role = fieldSemantics == null ? null : fieldSemantics.role();
            if (role == FieldSemantics.Role.SEMANTIC) {
                return null;
            }
            if (role == FieldSemantics.Role.MIXED) {
                return format(
                    null,
                    "[{}] cannot use the stored chunks of [{}]: it does not have the same semantic_text mapping in every queried "
                        + "index. Query only the semantic_text indices, or use TOP_SNIPPETS.",
                    NAME,
                    call.field().sourceText()
                );
            }
            return format(
                null,
                "[{}] requires a semantic_text field, but [{}] is not a semantic_text field in the queried indices. Use TOP_SNIPPETS "
                    + "for other text fields.",
                NAME,
                call.field().sourceText()
            );
        }
    }

    @Nullable
    private static String lineageError(TopSemanticChunks call, DocLineage.Result lineage) {
        String field = call.field().sourceText();
        return switch (lineage.kind()) {
            case FIELD -> null;
            case COMPUTED -> format(
                null,
                "[{}] cannot operate on [{}], which is computed in the query and has no stored chunks. Use TOP_SNIPPETS to get "
                    + "snippets of computed columns.",
                NAME,
                field
            );
            case MV_EXPANDED -> format(
                null,
                "[{}] cannot be used after MV_EXPAND of [{}], because the stored chunks cover every value of the document. Call it "
                    + "before MV_EXPAND.",
                NAME,
                field
            );
            case BROKEN -> brokenMessage(call, lineage.stoppedAt());
        };
    }

    private static String brokenMessage(TopSemanticChunks call, LogicalPlan command) {
        String name = commandName(command);
        return format(
            null,
            "[{}] cannot be used after [{}], because [{}] no longer holds the field of one document. Call it before [{}], or use "
                + "TOP_SNIPPETS.",
            NAME,
            name,
            call.field().sourceText(),
            name
        );
    }

    /**
     * The command as the user wrote it. The plan node does not tell: {@code STATS} and {@code FUSE} are both {@code Aggregate}s
     * after analysis, so this reads the first word of the command's text, or the first two for two-word commands.
     */
    private static String commandName(LogicalPlan command) {
        if (command instanceof UnionAll) {
            return "FROM"; // FROM subqueries and views, whose text is the list of indices
        }
        String[] words = command.sourceText().trim().split("\\s+", 3);
        if (words[0].isEmpty()) {
            return command.nodeName().toUpperCase(Locale.ROOT);
        }
        String first = words[0].toUpperCase(Locale.ROOT);
        boolean twoWords = words.length > 1 && (first.equals("LOOKUP") || first.equals("INLINE"));
        return twoWords ? first + " " + words[1].toUpperCase(Locale.ROOT) : first;
    }

    @Nullable
    private static String queryText(Expression query) {
        if (query.foldable() == false) {
            return null;
        }
        Object folded = query.fold(FoldContext.small());
        return folded instanceof BytesRef text && text.utf8ToString().isBlank() == false ? text.utf8ToString() : null;
    }

    private static Expression error(TopSemanticChunks call, String message) {
        return new UnresolvedFunction(call.source(), NAME.toLowerCase(Locale.ROOT), call.children()).withMessage(message);
    }
}

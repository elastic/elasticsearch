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
import org.elasticsearch.xpack.esql.core.expression.NamedExpression;
import org.elasticsearch.xpack.esql.core.expression.Nullability;
import org.elasticsearch.xpack.esql.core.expression.ReferenceAttribute;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.type.SemanticChunksEsField;
import org.elasticsearch.xpack.esql.core.util.CollectionUtils;
import org.elasticsearch.xpack.esql.core.util.Holder;
import org.elasticsearch.xpack.esql.expression.function.UnresolvedFunction;
import org.elasticsearch.xpack.esql.expression.function.aggregate.First;
import org.elasticsearch.xpack.esql.expression.function.scalar.string.TopSnippets;
import org.elasticsearch.xpack.esql.index.FieldSemantics;
import org.elasticsearch.xpack.esql.index.IndexResolution;
import org.elasticsearch.xpack.esql.plan.logical.Aggregate;
import org.elasticsearch.xpack.esql.plan.logical.DocLineage;
import org.elasticsearch.xpack.esql.plan.logical.EsRelation;
import org.elasticsearch.xpack.esql.plan.logical.Eval;
import org.elasticsearch.xpack.esql.plan.logical.Fork;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.MvExpand;
import org.elasticsearch.xpack.esql.plan.logical.UnaryPlan;
import org.elasticsearch.xpack.esql.plan.logical.UnionAll;
import org.elasticsearch.xpack.esql.rule.ParameterizedRule;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

import static org.elasticsearch.common.logging.HeaderWarning.addWarning;
import static org.elasticsearch.common.logging.LoggerMessageFormat.format;

/**
 * Settles how each {@code TOP_SNIPPETS} call picks its snippets, and replaces a call that returns the chunks stored with a
 * {@code semantic_text} field by a hidden chunk column of the {@link EsRelation} the field is read from, so that the data node
 * computes the chunks while it loads that column, after any row limit between the index and the call.
 * <p>
 * {@code "type": "lexical"} keeps the lexical snippets. {@code "type": "semantic"} returns the chunks, or becomes an
 * {@link UnresolvedFunction} that carries the reason it cannot, which the verifier reports at the call. {@code "type": "auto"}
 * returns the chunks when it can and lexical snippets otherwise, with a warning when the column holds a {@code semantic_text}
 * field. {@code analyzer} only applies to lexical snippets, so {@code auto} takes it as a request for those. A set
 * {@code num_words} is a reason the call cannot return the chunks, whose size the field's chunking settings fixed when they were
 * stored. {@code highlight} applies to both methods: on the semantic one the tags go into the column's config, and the data node
 * wraps each whole chunk in them while it loads the column. The call then stays a plain column, which late materialization can
 * still load after a {@code SORT} and {@code LIMIT}. The checks run in a fixed order and the first failure wins: the analyzer,
 * {@code num_words}, lineage, the field's mapping in every queried index, the versions of every queried node, then the query
 * text. A call that stays lexical loses its {@code type}, which data nodes do not need.
 * <p>
 * The column is synthetic, so {@code UnionTypesCleanup} keeps it out of the query's output, and it keeps the field's parent path,
 * so its {@link FieldAttribute#fieldName()} is the field's. The column and its field take the call's source, so loader warnings
 * point at the call, on data nodes too. Every call gets its own column, even two identical calls.
 * <p>
 * A call after a {@code FORK} reads one branch's column on each row. Every branch that has the column with values gets a chunk
 * column of its own, all with one name and one config, and the {@code FORK} merges them by name like any other column. A branch
 * without the column contributes nulls, as it does to the column itself. After {@code FUSE}, which runs before this rule as an
 * aggregation by {@code _id} and {@code _index}, the call reads a copy {@code FUSE} keeps per document, the way it keeps every
 * other column ({@link DocLineage#anyValueOf}). It is all or nothing: one branch that cannot give the chunks, or branches that
 * read different fields under the column's name, make the call fall back with a reason that names the branch. The fetch phase
 * can still load the chunks of the final rows only, under the id of the merged column.
 * <p>
 * Only snapshot builds have the {@code type} option, so on release builds the rule does nothing.
 */
public class ResolveTopSnippetsChunks extends ParameterizedRule<LogicalPlan, LogicalPlan, AnalyzerContext> {

    private static final String NAME = "TOP_SNIPPETS";
    private static final String NUM_WORDS_REASON = "[num_words] does not apply to stored chunks, whose size is set by the field's "
        + "chunking_settings. Remove it to get the stored chunks, or set \"type\": \"lexical\" for snippets of a chosen size";

    @Override
    public LogicalPlan apply(LogicalPlan plan, AnalyzerContext context) {
        if (TopSnippets.TYPE_OPTION_ENABLED == false || plan.anyMatch(ResolveTopSnippetsChunks::callsFunction) == false) {
            return plan;
        }
        // The main indices go last, so they win over a lookup or linked index of the same name.
        List<IndexResolution> resolutions = new ArrayList<>(context.lookupResolution().values());
        resolutions.addAll(context.linkedResolution().values());
        resolutions.addAll(context.indexResolution().values());
        // One folding budget for every call of the query, as the rest of the query has one.
        Resolver resolver = new Resolver(context, ColumnSemantics.collect(plan, resolutions), context.configuration().newFoldContext());
        return plan.transformUp(resolver::resolveCalls);
    }

    private static boolean callsFunction(LogicalPlan node) {
        return node.expressions().stream().anyMatch(e -> e.anyMatch(TopSnippets.class::isInstance));
    }

    private static class Resolver {
        private final AnalyzerContext context;
        private final Map<NameId, FieldSemantics> semantics;
        private final FoldContext foldContext;
        private int columns;

        Resolver(AnalyzerContext context, Map<NameId, FieldSemantics> semantics, FoldContext foldContext) {
            this.context = context;
            this.semantics = semantics;
            this.foldContext = foldContext;
        }

        LogicalPlan resolveCalls(LogicalPlan node) {
            if (callsFunction(node) == false) {
                return node;
            }
            if (node instanceof UnaryPlan == false) {
                // A call in a join condition reads rows that no longer map to one document each.
                return node.transformExpressionsOnly(
                    TopSnippets.class,
                    call -> call.resolved() ? resolve(call, broken(node, call), null) : call
                );
            }
            Holder<LogicalPlan> input = new Holder<>(((UnaryPlan) node).child());
            LogicalPlan resolved;
            if (node instanceof Eval eval) {
                // A call may read an alias defined earlier in its own EVAL, which is not in the EVAL's input.
                List<Alias> fields = new ArrayList<>(eval.fields().size());
                for (Alias field : eval.fields()) {
                    List<Alias> earlier = List.copyOf(fields);
                    fields.add((Alias) field.transformUp(TopSnippets.class, call -> resolve(call, input, earlier)));
                }
                resolved = new Eval(eval.source(), eval.child(), fields);
            } else {
                resolved = node.transformExpressionsOnly(TopSnippets.class, call -> resolve(call, input, List.of()));
            }
            return ((UnaryPlan) resolved).replaceChild(input.get());
        }

        private Expression resolve(TopSnippets call, Holder<LogicalPlan> input, List<Alias> sameEvalAliases) {
            if (call.resolved() == false) {
                return call; // the verifier reports the type error
            }
            DocLineage.Result lineage = call.field() instanceof Attribute column
                ? DocLineage.trace(column, input.get(), sameEvalAliases)
                : new DocLineage.Result(DocLineage.Kind.COMPUTED, null, null, null, null);
            return resolve(call, lineage, input);
        }

        private static DocLineage.Result broken(LogicalPlan node, TopSnippets call) {
            Attribute column = call.field() instanceof Attribute attribute ? attribute : null;
            return new DocLineage.Result(DocLineage.Kind.BROKEN, null, null, node, column);
        }

        /**
         * Returns what replaces {@code call}: the chunk column, after adding it to {@code input}'s relation and carrying it up
         * through every projection to the call, the call without its {@code type}, or the error the call fails with.
         */
        private Expression resolve(TopSnippets call, DocLineage.Result lineage, @Nullable Holder<LogicalPlan> input) {
            TopSnippets.Type type = call.type();
            if (type == TopSnippets.Type.LEXICAL) {
                return call.withoutTypeOption();
            }
            if (call.hasLexicalOnlyOptions()) {
                if (type == TopSnippets.Type.SEMANTIC) {
                    return error(
                        call,
                        format(
                            null,
                            "[{}] with \"type\": \"semantic\" does not support [analyzer], which only applies to lexical snippets.",
                            NAME
                        )
                    );
                }
                return call.withoutTypeOption();
            }
            FieldSemantics origin = origin(call, lineage);
            String reason = call.numWordsSet() ? NUM_WORDS_REASON : lexicalReason(lineage, origin);
            // Folded only once nothing else rules the chunks out, so a query that fails to fold cannot hide that reason.
            String queryText = reason == null ? queryText(call.query(), foldContext) : null;
            if (reason == null && queryText == null) {
                reason = format(null, "the query must be a non-null, non-blank constant string, found [{}]", call.query().sourceText());
            }
            if (reason == null) {
                return lineage.kind() == DocLineage.Kind.MERGED
                    ? mergedChunkColumn(call, lineage.merged(), queryText, input)
                    : chunkColumn(call, lineage, queryText, input);
            }
            String field = call.field().sourceText();
            if (type == TopSnippets.Type.SEMANTIC) {
                return error(
                    call,
                    format(null, "[{}] with \"type\": \"semantic\" cannot return the stored chunks of [{}]: {}.", NAME, field, reason)
                );
            }
            if (origin != null && origin.anySemantic()) {
                Source source = call.source();
                addWarning(
                    "Line {}:{}{}: [{}] returns lexical snippets instead of the stored chunks of [{}]: {}.",
                    source.lineNumber(),
                    source.columnNumber(),
                    source.viewName() == null ? "" : format(null, " (in view [{}])", source.viewName()),
                    NAME,
                    field,
                    reason
                );
            }
            return call.withoutTypeOption();
        }

        /**
         * The semantics of the field the call's column comes from, also when lineage broke on the way: that is how a fallback tells
         * a {@code semantic_text} field, which deserves a warning, from any other column.
         */
        @Nullable
        private FieldSemantics origin(TopSnippets call, DocLineage.Result lineage) {
            return switch (lineage.kind()) {
                case FIELD -> semantics.get(lineage.field().id());
                case MV_EXPANDED -> semantics.get(((MvExpand) lineage.stoppedAt()).target().toAttribute().id());
                case COMPUTED, BROKEN -> lineage.traced() == null
                    ? null
                    : semantics.get(firstOf(lineage.stoppedAt(), lineage.traced()).id());
                case MERGED -> mergedOrigin(call, lineage.merged());
            };
        }

        /**
         * The semantics of the fields the branches read, merged as {@code FORK} merges them. Branches that read different fields
         * have none together, but a fallback still warns when one of them reads a {@code semantic_text} field.
         */
        @Nullable
        private FieldSemantics mergedOrigin(TopSnippets call, DocLineage.Merged merged) {
            List<FieldSemantics> origins = merged.branches().stream().map(b -> origin(call, b.trace())).filter(Objects::nonNull).toList();
            FieldSemantics combined = null;
            for (FieldSemantics origin : origins) {
                combined = combined == null ? origin : FieldSemantics.merge(combined, origin);
                if (combined == null) {
                    return origins.stream().filter(FieldSemantics::anySemantic).findFirst().orElse(null);
                }
            }
            return combined;
        }

        /** Why the call cannot return stored chunks, apart from its query, or {@code null} when it can. */
        @Nullable
        private String lexicalReason(DocLineage.Result lineage, @Nullable FieldSemantics origin) {
            String reason = lineageReason(lineage);
            if (reason != null) {
                return reason;
            }
            if (origin != null && origin.role() == FieldSemantics.Role.MIXED && origin.anySemantic()) {
                return "it is not a semantic_text field in every queried index. Query only the semantic_text indices";
            }
            if (origin == null || origin.role() != FieldSemantics.Role.SEMANTIC) {
                return "it is not a semantic_text field";
            }
            if (context.minimumVersion().supports(SemanticChunksEsField.ESQL_SEMANTIC_CHUNKS_COLUMN) == false) {
                return "at least one queried node or cluster runs a version that cannot return them";
            }
            return null;
        }

        private FieldAttribute chunkColumn(TopSnippets call, DocLineage.Result lineage, String queryText, Holder<LogicalPlan> input) {
            FieldAttribute field = lineage.field();
            FieldAttribute column = chunkAttribute(call, field, chunkColumnName(field), queryText);
            EsRelation relation = lineage.relation();
            LogicalPlan withColumn = input.get().transformUp(EsRelation.class, r -> r == relation ? r.withAdditionalAttribute(column) : r);
            input.set(carriedUp(withColumn, Set.of(column.id())));
            return column;
        }

        /**
         * Returns what replaces a call after a {@code FORK}, after adding a chunk column to each branch that gives the column
         * values, on the branch's own relation, all named alike and with one config. The {@code FORK} outputs that name as a
         * hidden reference, and {@code FUSE}, if the call reads through it, keeps a hidden copy of it per document. Each is
         * carried through the projections above it, up to the call.
         * <p>
         * The aggregation of {@code FUSE} and the {@code FORK} are found by identity before anything under them changes, so no
         * other aggregation or merge of the plan is touched. The relations are leaves, which keep their identity under
         * {@code transformUp}.
         */
        private Attribute mergedChunkColumn(TopSnippets call, DocLineage.Merged merged, String queryText, Holder<LogicalPlan> input) {
            String name = chunkColumnName(merged.branches().getFirst().trace().field());
            Map<EsRelation, FieldAttribute> byRelation = new IdentityHashMap<>();
            for (DocLineage.Branch branch : merged.branches()) {
                byRelation.put(branch.trace().relation(), chunkAttribute(call, branch.trace().field(), name, queryText));
            }
            ReferenceAttribute forked = new ReferenceAttribute(call.source(), null, name, DataType.KEYWORD, Nullability.TRUE, null, true);
            Aggregate fuse = merged.fuse();
            Alias kept = fuse == null ? null : new Alias(call.source(), name, DocLineage.anyValueOf(call.source(), forked), null, true);
            Fork fork = merged.fork();

            LogicalPlan plan = input.get().transformDown(LogicalPlan.class, node -> {
                if (node == fuse) {
                    return fuse.with(fuse.child(), fuse.groupings(), CollectionUtils.combine(fuse.aggregates(), kept));
                }
                if (node == fork) {
                    return fork.replaceSubPlansAndOutput(fork.children(), CollectionUtils.combine(fork.output(), forked));
                }
                return node;
            });
            plan = plan.transformUp(EsRelation.class, relation -> {
                FieldAttribute column = byRelation.get(relation);
                return column == null ? relation : relation.withAdditionalAttribute(column);
            });
            Attribute read = kept == null ? forked : kept.toAttribute();
            Set<NameId> carried = new HashSet<>(List.of(forked.id(), read.id()));
            byRelation.values().forEach(column -> carried.add(column.id()));
            input.set(carriedUp(plan, carried));
            return read;
        }

        /** {@code plan} with the hidden columns of {@code ids} carried up through the projections above them, up to the call. */
        private LogicalPlan carriedUp(LogicalPlan plan, Set<NameId> ids) {
            return Analyzer.carryOverSyntheticAttributesThroughProjects(
                plan,
                a -> ids.contains(a.id()),
                context.unmappedResolution().loadsAllUnmappedFields()
            );
        }

        /** A name of its own for each call's column, which keeps the field's name for the plans and the profile. */
        private String chunkColumnName(FieldAttribute field) {
            return Attribute.rawTemporaryName(field.fieldName().string(), "chunks", Integer.toString(++columns));
        }

        /** The hidden column that holds the chunks of {@code field} that {@code call} returns, under {@code name}. */
        private static FieldAttribute chunkAttribute(TopSnippets call, FieldAttribute field, String name, String queryText) {
            TopSnippets.ChunkOptions options = call.chunkOptions();
            return new FieldAttribute(
                call.source(),
                field.parentName(),
                null,
                name,
                new SemanticChunksEsField(
                    field.field(),
                    options.numChunks(),
                    options.scoreOrder(),
                    call.chunkTags(),
                    queryText,
                    null,
                    call.source()
                ),
                true
            );
        }
    }

    @Nullable
    private static String lineageReason(DocLineage.Result lineage) {
        return switch (lineage.kind()) {
            case FIELD -> null;
            case COMPUTED -> "it is computed in the query";
            case MV_EXPANDED -> "MV_EXPAND splits the values of one document over several rows. Call it before MV_EXPAND";
            case BROKEN -> brokenReason(lineage.stoppedAt());
            case MERGED -> mergedReason(lineage.merged());
        };
    }

    private static String brokenReason(LogicalPlan stoppedAt) {
        String command = commandName(stoppedAt);
        return format(null, "[{}] no longer maps each row to one document. Call it before [{}]", command, command);
    }

    /**
     * Why a column of a {@code FORK} cannot give the chunks: the reason of the first branch that cannot, named as {@code _fork}
     * names it, or that the branches read different fields. Every row comes from one branch, so one such branch is enough.
     */
    @Nullable
    private static String mergedReason(DocLineage.Merged merged) {
        for (DocLineage.Branch branch : merged.branches()) {
            DocLineage.Result trace = branch.trace();
            // a FORK inside a branch would merge rows of its own
            String reason = trace.kind() == DocLineage.Kind.MERGED ? brokenReason(trace.stoppedAt()) : lineageReason(trace);
            if (reason != null) {
                return format(null, "in the [FORK] branch [fork{}], {}", branch.index() + 1, reason);
            }
        }
        FieldAttribute first = merged.branches().getFirst().trace().field();
        for (DocLineage.Branch branch : merged.branches()) {
            FieldAttribute field = branch.trace().field();
            if (field.fieldName().equals(first.fieldName()) == false) {
                return format(
                    null,
                    "the [FORK] branches read different fields, [{}] and [{}]",
                    first.fieldName().string(),
                    field.fieldName().string()
                );
            }
        }
        return null;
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

    /**
     * The column that {@code column} reads through {@code FIRST} in {@code stoppedAt}, or {@code column} itself. {@code FUSE} reads
     * every column that way, so its output still holds the field of one document.
     */
    private static Attribute firstOf(@Nullable LogicalPlan stoppedAt, Attribute column) {
        if (stoppedAt instanceof Aggregate aggregate) {
            for (NamedExpression output : aggregate.aggregates()) {
                if (output.id().equals(column.id()) && output instanceof Alias alias && alias.child() instanceof First first) {
                    return first.field() instanceof Attribute field ? field : column;
                }
            }
        }
        return column;
    }

    @Nullable
    private static String queryText(Expression query, FoldContext foldContext) {
        if (query.foldable() == false) {
            return null;
        }
        Object folded = query.fold(foldContext);
        return folded instanceof BytesRef text && text.utf8ToString().isBlank() == false ? text.utf8ToString() : null;
    }

    private static Expression error(TopSnippets call, String message) {
        return new UnresolvedFunction(call.source(), NAME.toLowerCase(Locale.ROOT), call.children()).withMessage(message);
    }
}

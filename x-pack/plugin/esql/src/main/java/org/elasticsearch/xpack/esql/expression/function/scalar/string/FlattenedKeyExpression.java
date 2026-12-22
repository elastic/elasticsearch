/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.expression.function.scalar.string;

import org.elasticsearch.index.mapper.MappedFieldType;
import org.elasticsearch.index.mapper.flattened.ExtractFlattenedSubfieldConfig;
import org.elasticsearch.xpack.esql.action.EsqlCapabilities;
import org.elasticsearch.xpack.esql.capabilities.TranslationAware;
import org.elasticsearch.xpack.esql.core.expression.FieldAttribute;
import org.elasticsearch.xpack.esql.expression.function.blockloader.BlockLoaderExpression;
import org.elasticsearch.xpack.esql.optimizer.rules.physical.local.LucenePushdownPredicates;
import org.elasticsearch.xpack.esql.stats.SearchStats;

import java.util.Optional;

/**
 * An expression that can be the value of one key of a {@code flattened} field of an index: {@code FIELD_EXTRACT} with a constant
 * key, and the read of a child of a {@code flattened} column.
 * <p>
 * An implementation only says which field and key it reads, see {@link #flattenedRootAndKey}. What the node that holds the index
 * does with that is here and so is the same for all of them: the key is loaded without the rest of the field, and a comparison
 * with the expression becomes a query on the key. The comparisons ask for this interface and for no implementation of it.
 * <p>
 * Where the node does neither, the expression is evaluated by its own evaluator. Implementations can differ there, for instance
 * in whether a key that the value lacks is a warning.
 */
public interface FlattenedKeyExpression extends BlockLoaderExpression {

    /**
     * A {@code flattened} field of an index and a key of it.
     */
    record RootAndKey(FieldAttribute root, String key) {}

    /**
     * The field and the key that this expression reads, or empty when it does not read a constant key directly from a
     * {@code flattened} field of an index, as when its input is computed by the query.
     */
    Optional<RootAndKey> flattenedRootAndKey();

    @Override
    default PushedBlockLoaderExpression tryPushToFieldLoading(SearchStats stats) {
        // The key is the flat storage key, so we hand it to the keyed sub-field loader as is.
        if (EsqlCapabilities.Cap.FIELD_EXTRACT_FLATTENED_PUSHDOWN.isEnabled() == false) {
            return null;
        }
        return flattenedRootAndKey().map(
            keyForRoot -> new PushedBlockLoaderExpression(keyForRoot.root(), new ExtractFlattenedSubfieldConfig(keyForRoot.key()))
        ).orElse(null);
    }

    /**
     * If this expression can be pushed to a Lucene query against the keyed sub-field,
     * returns the synthetic data-node field name (e.g. {@code "resource.attributes.host.name"}).
     * The data node's {@code FieldTypeLookup} resolves this name to a
     * {@code KeyedFlattenedFieldType} which handles the key-prefix encoding in
     * {@code indexedValueForSearch}.
     * <p>
     *     The produced query is a <em>candidate</em> query: it matches every document whose keyed
     *     sub-field holds the value under that key, including multi-valued documents. Exact ES|QL
     *     single-value semantics are restored by rechecking the predicate in the compute engine, so
     *     the comparison operators report {@link TranslationAware.Translatable#RECHECK} rather than
     *     wrapping the query in a {@code SingleValueQuery}. A {@code SingleValueQuery} would have to
     *     decompress the flattened field's binary doc values to count the values per document; the
     *     recheck instead reuses the keyword column the evaluator already extracts, which is far cheaper.
     * </p>
     * <p>
     *     Pushdown requires the flattened root to be <strong>indexed</strong>. The candidate query is
     *     only worthwhile against a real postings list; on a doc-values-only field the keyed term query
     *     degrades to a full doc-values scan, which is no better than running the predicate as a plain
     *     filter. In that case this returns empty so the comparison stays in the {@code FilterExec}.
     * </p>
     * <p>
     *     Explicitly mapped sub-fields are <strong>not</strong> pushed: for them the synthetic name
     *     resolves to the real typed field (e.g. an {@code ip} or {@code long}), so a pushed query
     *     would apply that field's typed comparison semantics while the per-row evaluator compares the
     *     extracted value as a {@code keyword}. Keeping mapped sub-fields on the evaluator path makes
     *     the result independent of whether the optimizer pushed the call. That
     *     rejection is delegated to the flattened field type's
     *     {@link org.elasticsearch.index.mapper.MappedFieldType#supportsBlockLoaderConfig}, the same hook that
     *     gates block-loader fusion, so both pushdown paths agree on which keys are pushable. The
     *     mapped/unmapped decision needs the data-node mapping, so the stats-less {@code can_match} predicates
     *     report no loader config as supported and push nothing.
     * </p>
     */
    default Optional<String> tryAsKeyedSubfieldName(LucenePushdownPredicates pushdownPredicates) {
        if (EsqlCapabilities.Cap.FIELD_EXTRACT_FLATTENED_PUSHDOWN.isEnabled() == false) {
            return Optional.empty();
        }
        return flattenedRootAndKey().filter(k -> pushdownPredicates.isQueryable(k.root()))
            .filter(k -> pushdownPredicates.isIndexed(k.root()))
            .filter(
                k -> pushdownPredicates.supportsLoaderConfig(
                    k.root(),
                    new ExtractFlattenedSubfieldConfig(k.key()),
                    MappedFieldType.FieldExtractPreference.NONE
                )
            )
            .map(k -> k.root().name() + "." + k.key());
    }
}

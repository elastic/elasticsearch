/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.mapper;

import org.elasticsearch.common.util.FeatureFlag;
import org.elasticsearch.index.IndexMode;
import org.elasticsearch.index.IndexSettings;
import org.elasticsearch.index.IndexVersion;
import org.elasticsearch.index.IndexVersions;

/**
 * The single rule that decides whether a {@code null} that is left after {@code null_value} was applied keeps a slot in a field's
 * values, or means the document has nothing for the field.
 *
 * <p>Both indexing paths, the regular {@link DocumentParser} one and the batch one that maps columns, ask this class instead of
 * deriving the answer on their own, so that the same document gives the same result whichever path indexes it. Mappers still apply
 * {@code null_value} (and reject a null where they must) before they ask.
 *
 * <p>In a strictly columnar index:
 * <ul>
 *   <li>created on or after {@link IndexVersions#COLUMNAR_DROPS_NULL_ELEMENTS_FEATURE_FLAG}, every remaining null is dropped:
 *   {@code [null]} is an absent field and {@code ["a", null, "b"]} is {@code ["a", "b"]}. No doc value, norm, term or point is written for
 *   it.</li>
 *   <li>created before it, a null keeps a slot only where it is an element of the field's own array, which is the position synthetic
 *   source has to put it back into; {@code f: null} and {@code f: []} say the document has nothing for the field. A merge does not
 *   change this, since such an index keeps writing the slots.</li>
 * </ul>
 * Every other index mode keeps its nulls as it always did.
 */
public final class ColumnarNullPolicy {

    public static final FeatureFlag FEATURE_FLAG = new FeatureFlag("columnar_drops_null_elements");

    private ColumnarNullPolicy() {}

    public static boolean dropsNulls(IndexSettings indexSettings) {
        return dropsNulls(indexSettings.getMode(), indexSettings.getIndexVersionCreated());
    }

    public static boolean dropsNulls(IndexMode mode, IndexVersion indexVersionCreated) {
        return FEATURE_FLAG.isEnabled()
            && mode.isStrictColumnar()
            && indexVersionCreated.onOrAfter(IndexVersions.COLUMNAR_DROPS_NULL_ELEMENTS_FEATURE_FLAG);
    }

    /**
     * Whether a {@code null} that remains after {@code null_value} keeps a slot.
     *
     * @param elementOfFieldArray whether the null is an element of the field's own array, as opposed to the field's whole value or an
     *                            element of an array of objects. Corresponds to {@code DocumentParserContext.isImmediateParentAnArray()}.
     */
    public static boolean keepsNullSlot(IndexSettings indexSettings, boolean elementOfFieldArray) {
        return keepsNullSlot(indexSettings.getMode(), indexSettings.getIndexVersionCreated(), elementOfFieldArray);
    }

    public static boolean keepsNullSlot(IndexMode mode, IndexVersion indexVersionCreated, boolean elementOfFieldArray) {
        if (mode.isStrictColumnar() == false) {
            return true;
        }
        if (dropsNulls(mode, indexVersionCreated)) {
            return false;
        }
        // Only the legacy behavior of a strictly columnar index reaches here: one created before
        // COLUMNAR_DROPS_NULL_ELEMENTS_FEATURE_FLAG, or one created at or after it while the feature flag is off. It keeps a slot only
        // for a null that is an element of the field's own array. Once the feature flag is removed, an index created at or after the
        // version that replaces it either is not strictly columnar or drops its nulls, so this stays for the older indices alone.
        return elementOfFieldArray;
    }

    /**
     * The regular path's entry point: the null the parser is looking at is an element of the field's own array when its immediate
     * parent is an array. This is not {@link DocumentParserContext#isPartOfArray()}, which is also true inside an array of objects.
     */
    public static boolean keepsNullSlot(DocumentParserContext context) {
        return keepsNullSlot(context.indexSettings(), context.isImmediateParentAnArray());
    }
}

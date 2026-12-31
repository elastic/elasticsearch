/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.query.bitmapterms;

import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.fieldcaps.FieldCapabilities;
import org.elasticsearch.action.fieldcaps.FieldCapabilitiesRequest;
import org.elasticsearch.action.fieldcaps.FieldCapabilitiesResponse;
import org.elasticsearch.action.get.GetRequest;
import org.elasticsearch.action.get.GetResponse;
import org.elasticsearch.client.internal.Client;
import org.elasticsearch.common.xcontent.support.XContentMapValues;
import org.elasticsearch.index.mapper.BinaryFieldMapper;
import org.elasticsearch.index.query.QueryRewriteAsyncAction;
import org.elasticsearch.indices.TermsLookup;
import org.elasticsearch.search.fetch.subphase.FetchSourceContext;

import java.util.Arrays;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.TreeSet;

/**
 * Resolves the {@code lookup} of a {@code bitmap_terms} query on the coordinating node: reads the base64-encoded bitmap from the
 * referenced document.
 * <p>
 * Registered as a unique async action, so clauses with the same lookup (same index, id, path and routing) share one fetch and
 * receive the same {@link String}.
 * <p>
 * The lookup path must be mapped as a {@code binary} field. Other field types analyse or reject a large base64 string at index
 * time, so this is checked first, with a field capabilities request, before the document is read. The bitmap is not decoded
 * here: the shards decode and validate it, exactly as for an inline {@code value}.
 */
final class BitmapLookupFetch extends QueryRewriteAsyncAction<Optional<String>, BitmapLookupFetch> {

    private final TermsLookup lookup;
    // Shared by all the lookups of the request, so not part of equality.
    private final BitmapLookups lookups;

    BitmapLookupFetch(TermsLookup lookup, BitmapLookups lookups) {
        this.lookup = lookup;
        this.lookups = lookups;
    }

    /**
     * Fetches through the request's lookups, which run one fetch at a time: the clauses waiting for this fetch charge its bitmap when
     * the listener completes, before the next fetch starts.
     */
    @Override
    protected void execute(Client client, ActionListener<Optional<String>> listener) {
        lookups.runFetch(lookup, client.settings(), listener, l -> fetch(client, l));
    }

    private void fetch(Client client, ActionListener<Optional<String>> listener) {
        FieldCapabilitiesRequest fieldCapsRequest = new FieldCapabilitiesRequest().indices(lookup.index()).fields(lookup.path());
        client.fieldCaps(fieldCapsRequest, listener.delegateFailureAndWrap((l, fieldCapsResponse) -> {
            checkBinaryField(fieldCapsResponse);
            checkSingleIndex(fieldCapsResponse.getIndices());
            GetRequest getRequest = new GetRequest(lookup.index(), lookup.id()).preference("_local")
                .routing(lookup.routing())
                .fetchSourceContext(FetchSourceContext.of(true, new String[] { lookup.path() }, null));
            String[] checkedIndices = fieldCapsResponse.getIndices();
            client.get(getRequest, l.map(getResponse -> {
                checkSameIndex(checkedIndices, getResponse);
                return extractValue(getResponse);
            }));
        }));
    }

    /**
     * A GET reads from a single index, so the lookup index must resolve to one. Checked here as well, before the GET: field
     * capabilities leave out the indices of an alias where the path is unmapped, so had the alias shrunk to such an index by the GET,
     * the GET could read a value that no mapping check covered.
     */
    private void checkSingleIndex(String[] indices) {
        if (indices.length != 1) {
            throw new IllegalArgumentException(
                "["
                    + BitmapTermsQueryBuilder.NAME
                    + "] lookup index ["
                    + lookup.index()
                    + "] must resolve to a single index, but resolved to "
                    + Arrays.toString(indices)
            );
        }
    }

    /**
     * Field capabilities and the GET resolve the lookup index separately, so an alias moved between them would let the GET read a
     * field of an index whose mapping was not checked. The search fails rather than read from it.
     */
    private void checkSameIndex(String[] checkedIndices, GetResponse response) {
        if (response.isExists() && Arrays.asList(checkedIndices).contains(response.getIndex()) == false) {
            throw new IllegalArgumentException(
                "["
                    + BitmapTermsQueryBuilder.NAME
                    + "] lookup index ["
                    + lookup.index()
                    + "] resolved to "
                    + Arrays.toString(checkedIndices)
                    + " when the mapping of path ["
                    + lookup.path()
                    + "] was checked, but to ["
                    + response.getIndex()
                    + "] when the document was read; it may have changed during the search, which can be retried"
            );
        }
    }

    private void checkBinaryField(FieldCapabilitiesResponse response) throws Exception {
        Map<String, FieldCapabilities> capsByType = response.getField(lookup.path());
        if (capsByType == null || capsByType.isEmpty()) {
            if (response.getFailures().isEmpty() == false) {
                throw response.getFailures().get(0).getException();
            }
            throw new IllegalArgumentException(
                "["
                    + BitmapTermsQueryBuilder.NAME
                    + "] lookup path ["
                    + lookup.path()
                    + "] is not mapped in index ["
                    + lookup.index()
                    + "]; it must be mapped as a ["
                    + BinaryFieldMapper.CONTENT_TYPE
                    + "] field"
            );
        }
        if (capsByType.size() != 1 || capsByType.containsKey(BinaryFieldMapper.CONTENT_TYPE) == false) {
            throw new IllegalArgumentException(
                "["
                    + BitmapTermsQueryBuilder.NAME
                    + "] lookup path ["
                    + lookup.path()
                    + "] in index ["
                    + lookup.index()
                    + "] must be mapped as a ["
                    + BinaryFieldMapper.CONTENT_TYPE
                    + "] field, but is mapped as "
                    + new TreeSet<>(capsByType.keySet())
            );
        }
    }

    private Optional<String> extractValue(GetResponse response) {
        if (response.isExists() == false || response.isSourceEmpty()) {
            return Optional.empty();
        }
        Object extracted = singleValue(XContentMapValues.extractValue(lookup.path(), response.getSourceAsMap()));
        if (extracted == null) {
            return Optional.empty();
        }
        if (extracted instanceof String base64) {
            // A binary field that is neither stored nor has doc values does not parse its values, so the source can hold any string.
            // The limit counts one byte per character, which holds for base64 but not for the characters rejected here.
            for (int i = 0; i < base64.length(); i++) {
                if (base64.charAt(i) > 0x7F) {
                    throw invalidValue("a string that is not base64");
                }
            }
            return Optional.of(base64);
        }
        if (extracted instanceof byte[] bytes) {
            // A document indexed as CBOR or SMILE can hold the bitmap as raw bytes rather than as a base64 string. Checked against
            // the limit before encoding, so that a bitmap over the limit is not also copied.
            lookups.checkFits(4L * ((bytes.length + 2) / 3));
            return Optional.of(Base64.getEncoder().encodeToString(bytes));
        }
        throw invalidValue("a value of type [" + extracted.getClass().getSimpleName() + "]");
    }

    // A path through an array of objects can also end in nested arrays. Count only their values, ignoring empty arrays.
    private Object singleValue(Object value) {
        if (value instanceof List<?> list) {
            Object result = null;
            for (Object item : list) {
                Object candidate = singleValue(item);
                if (candidate != null) {
                    if (result != null) {
                        throw invalidValue("an array");
                    }
                    result = candidate;
                }
            }
            return result;
        }
        return value;
    }

    private IllegalArgumentException invalidValue(String found) {
        return new IllegalArgumentException(
            "["
                + BitmapTermsQueryBuilder.NAME
                + "] lookup path ["
                + lookup.path()
                + "] of document ["
                + lookup.id()
                + "] in index ["
                + lookup.index()
                + "] must hold a single base64-encoded bitmap, but holds "
                + found
        );
    }

    @Override
    public int doHashCode() {
        return lookup.hashCode();
    }

    @Override
    public boolean doEquals(BitmapLookupFetch other) {
        return lookup.equals(other.lookup);
    }
}

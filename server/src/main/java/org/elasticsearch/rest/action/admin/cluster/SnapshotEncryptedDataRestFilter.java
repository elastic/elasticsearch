/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.rest.action.admin.cluster;

import org.elasticsearch.common.bytes.BytesArray;
import org.elasticsearch.common.bytes.ReleasableBytesReference;
import org.elasticsearch.rest.FilteredRestRequest;
import org.elasticsearch.rest.RestRequest;
import org.elasticsearch.snapshots.SnapshotEncryptedData;

import java.util.Set;

/**
 * Filters {@code encrypted_data.password} out of create- and restore-snapshot request bodies before they reach the audit log.
 */
final class SnapshotEncryptedDataRestFilter {

    static final Set<String> FILTERED_FIELDS = Set.of(SnapshotEncryptedData.PASSWORD_PATH);

    private SnapshotEncryptedDataRestFilter() {}

    /**
     * Omits a body that cannot be parsed, rather than failing the audit event or exposing the raw bytes, which may contain credentials.
     * The handler still rejects the original request.
     */
    static RestRequest filter(RestRequest restRequest) {
        if (restRequest.hasContent() == false) {
            return restRequest;
        }
        return new FilteredRestRequest(restRequest, FILTERED_FIELDS) {
            @Override
            public ReleasableBytesReference content() {
                try {
                    return super.content();
                } catch (Exception e) {
                    return ReleasableBytesReference.wrap(BytesArray.EMPTY);
                }
            }
        };
    }
}

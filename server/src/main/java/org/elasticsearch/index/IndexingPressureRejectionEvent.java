/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index;

import jdk.jfr.Category;
import jdk.jfr.DataAmount;
import jdk.jfr.Enabled;
import jdk.jfr.Event;
import jdk.jfr.Label;
import jdk.jfr.Name;
import jdk.jfr.StackTrace;

/** Places indexing pressure rejections on the same timeline as JVM activity during short bursts of writes. */
@Name("org.elasticsearch.IndexingPressureRejection")
@Category({ "Elasticsearch", "Indexing" })
@Label("Indexing Pressure Rejection")
@Enabled(false)
@StackTrace(false)
final class IndexingPressureRejectionEvent extends Event {
    @Label("Stage")
    String stage;

    @Label("Bytes In Flight Before Operation")
    @DataAmount
    long currentBytes;

    @Label("Additional Bytes Requested")
    @DataAmount
    long operationBytes;

    @Label("Stage Limit")
    @DataAmount
    long limitBytes;

    static void emit(String stage, long currentBytes, long operationBytes, long limitBytes) {
        var event = new IndexingPressureRejectionEvent();
        if (event.shouldCommit()) {
            event.stage = stage;
            event.currentBytes = currentBytes;
            event.operationBytes = operationBytes;
            event.limitBytes = limitBytes;
            event.commit();
        }
    }
}

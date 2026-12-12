/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.usage;

import org.elasticsearch.logging.Logger;

/**
 * Logs a problem that lasts once per change instead of at every period: a refusal of the Usage API or a held batch repeats at every
 * cycle until someone acts, and a warning every five minutes hides the other lines. The first occurrence and every change are logged
 * at WARN, the repetitions at debug, and the end of the problem once at INFO. A change is a change of what comes before the first
 * closing bracket of the message that the caller took the key from (the kind of problem and the HTTP status), not of the text after
 * it, which can carry a response body with a request id and would make every period look like a change. The metrics count every
 * occurrence.
 */
final class ChangeLogger {

    private final Logger logger;
    /** The key of the problem being repeated, or null; guarded by {@code this}. */
    private String active;

    ChangeLogger(Logger logger) {
        this.logger = logger;
    }

    /** The problem is present, with this message; {@link #keyOf} gives the key of a message that starts with its kind. */
    void problem(String key, String message) {
        boolean changed;
        synchronized (this) {
            changed = key.equals(active) == false;
            active = key;
        }
        if (changed) {
            logger.warn("{}", message);
        } else {
            logger.debug("{} (unchanged)", message);
        }
    }

    static String keyOf(String message) {
        int end = message.indexOf(']');
        return end < 0 ? message : message.substring(0, end + 1);
    }

    /** The problem is gone; logged only if it was present. */
    void cleared(String message) {
        boolean wasActive;
        synchronized (this) {
            wasActive = active != null;
            active = null;
        }
        if (wasActive) {
            logger.info("{}", message);
        }
    }
}

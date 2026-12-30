/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql;

import org.elasticsearch.xpack.esql.common.Failure;
import org.elasticsearch.xpack.esql.common.Failures;

import java.util.Collection;
import java.util.List;

public class VerificationException extends EsqlClientException {
    /** The failures this exception reports, in the process that raised it only: they are not serialized. */
    private final transient Collection<Failure> failures;

    public VerificationException(String message, Object... args) {
        super(message, args);
        this.failures = List.of();
    }

    public VerificationException(Collection<Failure> sources) {
        super(Failure.failMessage(sources));
        this.failures = List.copyOf(sources);
    }

    public VerificationException(Failures failures) {
        super(failures.toString());
        this.failures = List.copyOf(failures.failures());
    }

    public VerificationException(String message, Throwable cause) {
        super(message, cause);
        this.failures = List.of();
    }

    /**
     * The failures behind this exception when it was raised in this process, or none: one that was read from a stream, or made from a
     * message, has none.
     */
    public Collection<Failure> failures() {
        return failures;
    }

}

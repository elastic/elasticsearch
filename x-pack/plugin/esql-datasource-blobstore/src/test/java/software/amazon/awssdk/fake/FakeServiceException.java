/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package software.amazon.awssdk.fake;

/**
 * Stands in for an AWS SDK service exception: the adapter recognises SDK exceptions by package name and reads
 * {@code statusCode()} reflectively, because the real SDK classes live in repository-s3's classloader.
 */
public class FakeServiceException extends RuntimeException {
    private final int status;

    public FakeServiceException(int status) {
        super("HTTP " + status);
        this.status = status;
    }

    public int statusCode() {
        return status;
    }
}

/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package software.amazon.awssdk.fake;

/**
 * Stands in for the AWS SDK's API-call timeout: an SDK exception with no HTTP status, which the adapter recognises by
 * package and simple name.
 */
public class FakeApiCallTimeoutException extends RuntimeException {
    public FakeApiCallTimeoutException() {
        super("timed out");
    }
}

/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.entitlement.runtime.policy.entitlements;

import org.elasticsearch.entitlement.runtime.policy.ExternalEntitlement;

/**
 * An Entitlement to allow private access to JDK classes, for example with
 * {@link java.lang.reflect.AccessibleObject#setAccessible(boolean)}.
 */
public record PrivateJdkAccessEntitlement() implements Entitlement {
    @ExternalEntitlement(esModulesOnly = false)
    public PrivateJdkAccessEntitlement {}
}

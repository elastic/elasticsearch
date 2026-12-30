/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.inference.services;

import org.elasticsearch.TransportVersion;

/**
 * Implemented by task settings that, once a newer setting is actually used, can only be read by nodes supporting a given
 * {@link TransportVersion}. Endpoints are rejected on create/update while the cluster still contains older nodes, which would
 * otherwise silently drop the setting.
 * <p>
 * This is deliberately separate from {@link org.elasticsearch.inference.TaskSettings#getMinimalSupportedVersion()}: several task settings
 * implementations must not have that method called, and it also gates (de)serialization of every instance of the settings class.
 */
public interface TaskSettingsRequiringTransportVersion {

    /**
     * @return the transport version every node must support to read these task settings, or
     * {@link TransportVersion#minimumCompatible()} if the current values don't need a newer one
     */
    TransportVersion requiredTransportVersion();
}

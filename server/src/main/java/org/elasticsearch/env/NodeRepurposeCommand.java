/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */
package org.elasticsearch.env;

import joptsimple.OptionSet;

import org.elasticsearch.cli.ProcessInfo;
import org.elasticsearch.cli.terminal.Terminal;
import org.elasticsearch.common.cli.EnvironmentAwareCommand;
import org.elasticsearch.core.UpdateForV10;

/**
 * Formerly cleaned up shard data and index metadata left behind on a node that had lost its {@code data} and/or {@code master} roles.
 * Nodes no longer refuse to start in that situation, so this command now does nothing; it is retained only so that existing scripts
 * keep working, and will be removed in the next major version.
 */
@UpdateForV10(owner = UpdateForV10.Owner.DISTRIBUTED) // Remove this command
public class NodeRepurposeCommand extends EnvironmentAwareCommand {

    static final String DEPRECATION_MSG = """
        The 'repurpose' command is deprecated and does nothing: nodes no longer refuse to start if they hold shard data or index metadata \
        that does not match their roles, so there is nothing to clean up. It will be removed in a future major version.""";

    public NodeRepurposeCommand() {
        super("Deprecated no-op: nodes can now be repurposed to other master/data roles without cleaning up any data");
    }

    @Override
    public void execute(Terminal terminal, OptionSet options, Environment env, ProcessInfo processInfo) {
        terminal.errorPrintln(DEPRECATION_MSG);
    }
}

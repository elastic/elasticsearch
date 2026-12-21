/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */
package org.elasticsearch.env;

import org.elasticsearch.cli.MockTerminal;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.test.ESTestCase;

import static org.hamcrest.Matchers.containsString;

public class NodeRepurposeCommandTests extends ESTestCase {

    public void testCommandIsDeprecatedNoOp() throws Exception {
        final Environment environment = TestEnvironment.newEnvironment(
            Settings.builder().put(Environment.PATH_HOME_SETTING.getKey(), createTempDir().toString()).build()
        );
        final MockTerminal terminal = MockTerminal.create();
        new NodeRepurposeCommand().execute(terminal, null, environment, null);
        assertThat(terminal.getErrorOutput(), containsString(NodeRepurposeCommand.DEPRECATION_MSG));
    }
}

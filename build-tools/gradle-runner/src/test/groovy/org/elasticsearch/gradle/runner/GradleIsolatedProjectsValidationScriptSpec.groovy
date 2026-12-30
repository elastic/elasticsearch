/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.gradle.runner

import spock.lang.Shared
import spock.lang.Specification

/**
 * Functional coverage for {@code .buildkite/scripts/gradle-isolated-projects-validation.sh}.
 *
 * <p>These tests run the script inside a temporary sandbox with stubbed {@code jq}
 * and {@code .ci/scripts/run-gradle.sh} commands so the failure-handling branches
 * are exercised without invoking the real CI wrapper.
 */
class GradleIsolatedProjectsValidationScriptSpec extends Specification {

    @Shared
    File repoRoot = new File(System.getProperty('root.project.dir'))

    def "fails when gradle exits before producing a problems report"() {
        given:
        def sandbox = createSandbox('''
#!/bin/bash
set -euo pipefail
exit 7
''')

        when:
        def result = runValidationScript(sandbox)

        then:
        result.exitCode == 7
        result.output.contains('Expected Gradle problems report')
        result.output.contains('Gradle command failed before a problems report was produced')
    }

    def "allows non-zero gradle exit when a problems report exists within threshold"() {
        given:
        def sandbox = createSandbox('''
#!/bin/bash
set -euo pipefail
mkdir -p "${WORKSPACE}/build"
cat > "${WORKSPACE}/build/problems-status.json" <<'EOF'
{
  "totalProblems" : 2,
  "severities" : [
    { "severity" : "ERROR", "count" : 2 }
  ],
  "problems" : [
    {
      "id" : "validation:configuration-cache:cannot-access-another-project",
      "displayName" : "Cannot access another project",
      "severity" : "ERROR",
      "count" : 2
    }
  ]
}
EOF
exit 9
''')

        when:
        def result = runValidationScript(sandbox)

        then:
        result.exitCode == 0
        result.output.contains('Gradle exit code: 9')
        result.output.contains('Isolated projects validation violations: 2')
        result.output.contains('Gradle command failed, but isolated-projects violations are within threshold')
        result.output.contains('Treating the Gradle exit code as non-fatal because this validation only ratchets the isolated-projects violation count')
        !result.output.contains('Isolated projects violations are within threshold')
    }

    def "counts Gradle 9.9 isolated-projects problem ids"() {
        given:
        // Gradle 9.9 reports isolated-projects violations under the "Gradle:Isolated Projects:"
        // problem group rather than the previous "validation:configuration-cache:" group.
        def sandbox = createSandbox('''
#!/bin/bash
set -euo pipefail
mkdir -p "${WORKSPACE}/build"
cat > "${WORKSPACE}/build/problems-status.json" <<'EOF'
{
  "totalProblems" : 493,
  "severities" : [
    { "severity" : "ERROR", "count" : 493 }
  ],
  "problems" : [
    {
      "id" : "Gradle:Isolated Projects:Cross-project model access",
      "displayName" : "Cross-project model access",
      "severity" : "ERROR",
      "count" : 491
    },
    {
      "id" : "Gradle:Isolated Projects:Task graph access to other projects tasks",
      "displayName" : "Task graph access to other projects tasks",
      "severity" : "ERROR",
      "count" : 2
    }
  ]
}
EOF
''')

        when:
        def result = runValidationScript(sandbox)

        then:
        result.exitCode == 0
        result.output.contains('Isolated projects validation violations: 493')
        result.output.contains('Isolated projects violations are within threshold')
    }

    def "fails when violations exceed the threshold"() {
        given:
        def sandbox = createSandbox('''
#!/bin/bash
set -euo pipefail
mkdir -p "${WORKSPACE}/build"
cat > "${WORKSPACE}/build/problems-status.json" <<'EOF'
{
  "totalProblems" : 3001,
  "severities" : [
    { "severity" : "ERROR", "count" : 3001 }
  ],
  "problems" : [
    {
      "id" : "validation:configuration-cache:cannot-access-another-project",
      "displayName" : "Cannot access another project",
      "severity" : "ERROR",
      "count" : 3001
    }
  ]
}
EOF
exit 9
''')

        when:
        def result = runValidationScript(sandbox)

        then:
        result.exitCode == 1
        result.output.contains('Gradle command failed with exit code: 9')
        result.output.contains('Isolated projects violations exceed threshold')

    }

    def "uploads problems report artifact and annotates with a link when buildkite agent is available"() {
        given:
        def sandbox = createSandbox(
            '''
#!/bin/bash
set -euo pipefail
mkdir -p "${WORKSPACE}/build"
cat > "${WORKSPACE}/build/problems-status.json" <<'EOF'
{
  "totalProblems" : 2,
  "severities" : [
    { "severity" : "ERROR", "count" : 2 }
  ],
  "problems" : [
    {
      "id" : "validation:configuration-cache:cannot-access-another-project",
      "displayName" : "Cannot access another project",
      "severity" : "ERROR",
      "count" : 2
    }
  ]
}
EOF
''',
            '''
#!/bin/bash
set -euo pipefail
echo "$*" >> "${WORKSPACE}/buildkite-agent.log"
if [[ "$1" == "annotate" ]]; then
  cat >> "${WORKSPACE}/buildkite-annotation.md"
fi
'''
        )

        when:
        def result = runValidationScript(sandbox)

        then:
        result.exitCode == 0
        result.output.contains('Problems report artifact: build/problems-status-server-precommit.json')
        result.output.contains('Problems report artifact: build/problems-status-check-part1.json')

        and:
        def agentLog = new File(sandbox, 'workspace/buildkite-agent.log').text
        agentLog.contains('artifact upload build/problems-status-server-precommit.json')
        agentLog.contains('artifact upload build/problems-status-check-part1.json')
        agentLog.contains('annotate --context ctx-gradle-isolated-projects-validation-server-precommit --style info')
        agentLog.contains('annotate --context ctx-gradle-isolated-projects-validation-check-part1 --style info')

        and:
        def annotation = new File(sandbox, 'workspace/buildkite-annotation.md').text
        annotation.contains('<a href="artifact://build/problems-status-server-precommit.json">build/problems-status-server-precommit.json</a>')
        annotation.contains('<a href="artifact://build/problems-status-check-part1.json">build/problems-status-check-part1.json</a>')
    }

    def "validates :server:precommit and a dry run of checkPart1 with isolated projects"() {
        given:
        def sandbox = createSandbox(reportingViolations(2, 2))

        when:
        def result = runValidationScript(sandbox)

        then:
        result.exitCode == 0
        def invocations = new File(sandbox, 'workspace/run-gradle.log').readLines()
        invocations == [
            '--isolated-projects -Dorg.gradle.isolated-projects.diagnostics=true :server:precommit',
            '--isolated-projects -Dorg.gradle.isolated-projects.diagnostics=true checkPart1 --dry-run'
        ]

        and: 'each run keeps its own copy of the report, which the next run would overwrite'
        new File(sandbox, 'workspace/build/problems-status-server-precommit.json').text.contains('"count" : 2')
        new File(sandbox, 'workspace/build/problems-status-check-part1.json').text.contains('"count" : 2')
    }

    def "fails when the part task exceeds its threshold even if :server:precommit is within its own"() {
        given:
        def sandbox = createSandbox(reportingViolations(2, 701))

        when:
        def result = runValidationScript(sandbox)

        then:
        result.exitCode == 1
        result.output.contains('Isolated projects validation violations: 2')
        result.output.contains('Isolated projects validation violations: 701')
        result.output.contains('Allowed threshold: 550')
        result.output.contains('Allowed threshold: 700')
        result.output.contains('Isolated projects violations are within threshold')
        result.output.contains('Isolated projects violations exceed threshold')
    }

    def "fails when :server:precommit exceeds its threshold even if the part task is within its own"() {
        given:
        def sandbox = createSandbox(reportingViolations(551, 600))

        when:
        def result = runValidationScript(sandbox)

        then:
        result.exitCode == 1
        result.output.contains('Isolated projects validation violations: 551')
        result.output.contains('Isolated projects validation violations: 600')
        result.output.contains('Isolated projects violations are within threshold')
        result.output.contains('Isolated projects violations exceed threshold')
    }

    def "thresholds can be overridden separately"() {
        given:
        def sandbox = createSandbox(reportingViolations(10, 20))

        when:
        def result = runValidationScript(
            sandbox,
            [GRADLE_ISOLATED_PROJECTS_MAX_VIOLATIONS: '10', GRADLE_ISOLATED_PROJECTS_PART_TASK_MAX_VIOLATIONS: '19']
        )

        then:
        result.exitCode == 1
        result.output.contains('Allowed threshold: 10')
        result.output.contains('Allowed threshold: 19')
        result.output.contains('Isolated projects violations are within threshold')
        result.output.contains('Isolated projects violations exceed threshold')
    }

    /**
     * A {@code run-gradle.sh} stub that logs its arguments and writes a problems report with
     * {@code precommitCount} violations for the {@code :server:precommit} run and {@code partTaskCount}
     * for the {@code checkPart1} run.
     */
    private static String reportingViolations(int precommitCount, int partTaskCount) {
        return '''
#!/bin/bash
set -euo pipefail
echo "$*" >> "${WORKSPACE}/run-gradle.log"
count=PRECOMMIT_COUNT
if [[ " $* " == *" checkPart1 "* ]]; then
  count=PART_TASK_COUNT
fi
mkdir -p "${WORKSPACE}/build"
cat > "${WORKSPACE}/build/problems-status.json" <<EOF
{
  "totalProblems" : $count,
  "severities" : [
    { "severity" : "ERROR", "count" : $count }
  ],
  "problems" : [
    {
      "id" : "Gradle:Isolated Projects:Cross-project model access",
      "displayName" : "Cross-project model access",
      "severity" : "ERROR",
      "count" : $count
    }
  ]
}
EOF
'''.replace('PRECOMMIT_COUNT', String.valueOf(precommitCount)).replace('PART_TASK_COUNT', String.valueOf(partTaskCount))
    }

    private RunResult runValidationScript(File sandbox, Map<String, String> env = [:]) {
        def pb = new ProcessBuilder('bash', '.buildkite/scripts/gradle-isolated-projects-validation.sh')
        pb.directory(sandbox)
        pb.redirectErrorStream(true)
        pb.environment().put('WORKSPACE', new File(sandbox, 'workspace').absolutePath)
        pb.environment().put('PATH', new File(sandbox, 'bin').absolutePath + File.pathSeparator + System.getenv('PATH'))
        pb.environment().putAll(env)

        def process = pb.start()
        def output = new StringBuilder()
        process.inputStream.eachLine { line ->
            output.append(line).append('\n')
        }
        process.waitFor()
        return new RunResult(exitCode: process.exitValue(), output: output.toString())
    }

    private File createSandbox(String runGradleScript, String buildkiteAgentScript = null) {
        File sandbox = java.nio.file.Files.createTempDirectory('isolated-projects-validation-script').toFile()
        File workspace = new File(sandbox, 'workspace')
        workspace.mkdirs()

        File scriptDir = new File(sandbox, '.buildkite/scripts')
        scriptDir.mkdirs()
        File ciDir = new File(sandbox, '.ci/scripts')
        ciDir.mkdirs()
        File binDir = new File(sandbox, 'bin')
        binDir.mkdirs()

        File sourceScript = new File(repoRoot, '.buildkite/scripts/gradle-isolated-projects-validation.sh')
        File targetScript = new File(scriptDir, 'gradle-isolated-projects-validation.sh')
        targetScript.text = sourceScript.text
        targetScript.setExecutable(true)

        File runGradle = new File(ciDir, 'run-gradle.sh')
        runGradle.text = runGradleScript.stripIndent().trim() + '\n'
        runGradle.setExecutable(true)

        File jq = new File(binDir, 'jq')
        jq.text = '''
#!/bin/bash
set -euo pipefail
query="$2"
json_file="$3"
python3 - "$query" "$json_file" <<'PY'
import json
import re
import sys
from collections import defaultdict

query = sys.argv[1]
json_file = sys.argv[2]
with open(json_file, 'r', encoding='utf-8') as f:
    report = json.load(f)

# Honour the actual filter the production script passes rather than hard-coding the
# prefixes, so this test fails if the production jq filter stops matching an id prefix.
prefixes = tuple(re.findall(r'startswith\\("([^"]*)"\\)', query))
problems = [p for p in report.get('problems', []) if prefixes and p.get('id', '').startswith(prefixes)]
if 'add // 0' in query:
    print(sum(int(p.get('count', 0)) for p in problems))
else:
    print('Severity breakdown (isolated-projects validation only):')
    severity_counts = defaultdict(int)
    for problem in problems:
        severity_counts[problem.get('severity', 'UNKNOWN')] += int(problem.get('count', 0))
    for severity in sorted(severity_counts):
        print(f'- {severity}: {severity_counts[severity]}')
    print()
    print('Top 10 isolated-projects problem IDs:')
    for problem in problems[:10]:
        print(f"- {problem.get('count', 0)}x {problem.get('id')} ({problem.get('severity')})")
PY
'''.stripIndent().trim() + '\n'
        jq.setExecutable(true)

        if (buildkiteAgentScript != null) {
            File buildkiteAgent = new File(binDir, 'buildkite-agent')
            buildkiteAgent.text = buildkiteAgentScript.stripIndent().trim() + '\n'
            buildkiteAgent.setExecutable(true)
        }

        return sandbox
    }

    static class RunResult {
        int exitCode
        String output
    }
}

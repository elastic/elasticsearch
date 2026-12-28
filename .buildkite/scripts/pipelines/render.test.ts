import { accessSync, constants, existsSync, readFileSync, readdirSync, statSync } from "fs";
import { join, relative } from "path";
import { parse, parseAllDocuments } from "yaml";
import { describe, expect, test } from "vitest";

import { PROJECT_ROOT, readVersions, renderPipeline } from "./render.ts";

const MOCKS = join(import.meta.dirname, "mocks");
const options = { ciDir: join(MOCKS, "ci"), testPartsDir: join(import.meta.dirname, "..", "pull-request", "mocks", "test-parts") };
const render = (name: string) => renderPipeline(join(MOCKS, "pipelines", name), options);

const PIPELINES = join(PROJECT_ROOT, ".buildkite", "pipelines");

const filesUnder = (dir: string): string[] =>
  readdirSync(dir).flatMap((name) => {
    const path = join(dir, name);
    return statSync(path).isDirectory() ? filesUnder(path) : [path];
  });

const SCRIPT = `#!/bin/bash

# Buildkite runs this as the pipeline_file. It prints the pipeline next to it, with its version and part lists filled in.
set -euo pipefail

exec node .buildkite/scripts/pipelines/render.ts "\${0%.sh}"
`;

describe("renderPipeline", () => {
  test("fills in version and part lists", () => {
    expect(render("lists.yml")).toBe(`steps:
  - label: "{{matrix.BWC_VERSION}} / {{matrix.PART}}"
    command: v$$BWC_VERSION#bwcTestPart{{matrix.PART}}
    matrix:
      setup:
        BWC_VERSION: ["9.0.2", "9.1.0"]
        PART: ["1", "2"]
  - label: fwc
    matrix:
      setup:
        FWC_VERSION: []
  - label: "{{matrix.GRADLE_TASK}}"
    matrix:
      setup:
        GRADLE_TASK:
          - checkPart1
          - checkPart2
          - checkPart3
          - checkRestCompat
`);
  });

  test("repeats the bwc step once per version", () => {
    expect(render("steps.yml")).toBe(`steps:
  - group: bwc
    steps:
      - label: 8.19.1 / bwc
        command: run -Djava=$$JAVA v8.19.1#bwcTest

      - label: 9.0.2 / bwc
        command: run -Djava=$$JAVA v9.0.2#bwcTest

  - label: other
`);
  });

  test("fails without the bwc step file", () => {
    expect(() => render("no-step-file.yml")).toThrow(/no-step-file\.bwc-step\.yml does not exist/);
  });

  test("fails on a placeholder it does not know", () => {
    expect(() => render("unknown.yml")).toThrow(/unsupported placeholder \$OTHER_PARTS/);
  });

  test("reads an empty version list", () => {
    expect(readVersions(join(MOCKS, "ci", "fwcVersions"))).toEqual([]);
    expect(readVersions(join(MOCKS, "ci", "bwcVersions"))).toEqual(["8.19.1", "9.0.2"]);
  });
});

describe("rendered pipelines", () => {
  const scripts = filesUnder(PIPELINES).filter((file) => file.endsWith(".yml.sh"));
  const pipelineOf = (script: string) => script.replace(/\.sh$/, "");

  test("include the pipelines that list versions or parts", () => {
    expect(scripts.map((file) => relative(PIPELINES, file))).toEqual(
      expect.arrayContaining(["intake.yml.sh", "periodic.yml.sh", "lucene-snapshot/run-tests.yml.sh"]),
    );
  });

  test.each(scripts.map((file) => relative(PIPELINES, file)))("%s renders its pipeline", (name) => {
    const script = join(PIPELINES, name);
    expect(readFileSync(script, "utf-8")).toBe(SCRIPT);
    expect(() => accessSync(script, constants.X_OK)).not.toThrow();
    const pipeline: unknown = parse(renderPipeline(pipelineOf(script)));
    expect(pipeline).toEqual(expect.objectContaining({ steps: expect.any(Array) }));
  });

  // a pipeline with placeholders that Buildkite read directly would fail to upload, or run a literal "$BWC_LIST"
  test("every pipeline with placeholders is rendered by a script", () => {
    const pipelines = filesUnder(PIPELINES).filter(
      (file) =>
        file.endsWith(".yml") &&
        !file.endsWith(".bwc-step.yml") &&
        !relative(PIPELINES, file).startsWith("pull-request"),
    );
    for (const file of pipelines) {
      if (/\$(BWC_LIST|FWC_LIST|BWC_STEPS|[A-Z_]+_PARTS|[A-Z_]+_PART_TASKS)\b/.test(readFileSync(file, "utf-8"))) {
        expect(existsSync(`${file}.sh`), relative(PIPELINES, file)).toBe(true);
      }
    }
  });

  test("catalog-info.yaml points at the scripts, not at the pipelines they render", () => {
    const pipelineFiles = parseAllDocuments(readFileSync(join(PROJECT_ROOT, "catalog-info.yaml"), "utf-8"))
      .map((doc) => doc.toJS()?.spec?.implementation?.spec?.pipeline_file)
      .filter((file): file is string => typeof file === "string");
    const rendered = scripts.map((script) => relative(PROJECT_ROOT, pipelineOf(script)));
    expect(pipelineFiles.filter((file) => rendered.includes(file))).toEqual([]);
    expect(pipelineFiles).toEqual(expect.arrayContaining([".buildkite/pipelines/periodic.yml.sh"]));
  });
});

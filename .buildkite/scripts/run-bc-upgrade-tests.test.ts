/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

import { execFile, execFileSync } from "node:child_process";
import { mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { createServer } from "node:https";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import { afterAll, beforeAll, expect, test } from "vitest";

const SCRIPT = resolve(import.meta.dirname, "run-bc-upgrade-tests.sh");
const RELEASE_HOST = "elastic-release-api.s3.us-west-2.amazonaws.com";
const MANIFEST_PATH = "/manifest.json?build=42&channel=snapshot";
const MANIFEST = JSON.stringify({
  version: "9.7.0-SNAPSHOT",
  build_id: "test-build",
  projects: { elasticsearch: { commit_hash: "d08425c5" } },
});
const valid = { status: 200, body: MANIFEST };
const TEST_TIMEOUT = 25_000;

let dir: string;
let server: ReturnType<typeof createServer>;
let manifestUrl: string;
let releaseUrl: string | null;
let responses: (typeof valid | null)[];
let requests: string[];
let discoveryStatuses: number[];
let discoveryAttempts: number;

beforeAll(async () => {
  dir = mkdtempSync(join(tmpdir(), "bc-upgrade-"));
  const key = join(dir, "key.pem");
  const cert = join(dir, "cert.pem");
  execFileSync(
    "openssl",
    [
      "req",
      "-x509",
      "-newkey",
      "rsa:2048",
      "-nodes",
      "-days",
      "1",
      "-subj",
      `/CN=${RELEASE_HOST}`,
      "-addext",
      `subjectAltName=DNS:${RELEASE_HOST},IP:127.0.0.1`,
      "-keyout",
      key,
      "-out",
      cert,
    ],
    { stdio: "pipe" },
  );
  server = createServer({ key: readFileSync(key), cert: readFileSync(cert) }, (request, response) => {
    if (request.url === "/public/future-releases.json") {
      const status = discoveryStatuses[discoveryAttempts++] ?? 200;
      if (status !== 200) {
        response.writeHead(status).end("release listing unavailable");
        return;
      }
      response.end(
        JSON.stringify({
          releases: [
            {
              branch: "main",
              active_release: true,
              snapshots: { "test-build": { completed_at: "2026-11-03", manifest_url: releaseUrl } },
              build_candidates: {},
            },
          ],
        }),
      );
    } else {
      const attempt = requests.push(request.url ?? "");
      if (request.url !== MANIFEST_PATH) {
        response.writeHead(404).end();
        return;
      }
      const result = responses[Math.min(attempt, responses.length) - 1];
      if (result) response.writeHead(result.status).end(result.body);
    }
  });
  await new Promise<void>((listen, reject) => {
    server.once("error", reject).listen(0, "127.0.0.1", listen);
  });
  const address = server.address();
  if (address === null || typeof address === "string") throw new Error("Missing HTTPS server port");
  manifestUrl = `https://127.0.0.1:${address.port}${MANIFEST_PATH}`;
  // Route the production discovery URL to the fixture. Curl still performs real, verified TLS and HTTP requests.
  writeFileSync(
    join(dir, ".curlrc"),
    `connect-to = "${RELEASE_HOST}:443:127.0.0.1:${address.port}"\n` + `cacert = "${cert}"\nnoproxy = "*"\n`,
  );

  mkdirSync(join(dir, "build-tools-internal"));
  writeFileSync(join(dir, "build-tools-internal/version.properties"), "elasticsearch = 9.7.0\n");
  // Capture the generated pipeline without contacting Buildkite or starting Gradle jobs.
  writeFileSync(join(dir, "buildkite-agent"), '#!/bin/bash\nprintf "agent: %s\\n" "$*"\ncat\nexit "$UPLOAD_STATUS"\n', {
    mode: 0o755,
  });
});

afterAll(async () => {
  if (server?.listening) await new Promise<void>((closed) => server.close(() => closed()));
  if (dir) rmSync(dir, { recursive: true, force: true });
});

function run(manifests: typeof responses, url: string | null = manifestUrl, uploadStatus = 0, discovery: number[] = []) {
  releaseUrl = url;
  responses = manifests;
  requests = [];
  discoveryStatuses = discovery;
  discoveryAttempts = 0;
  return new Promise<{ status: number; stdout: string; stderr: string }>((done, reject) => {
    execFile(
      "bash",
      [SCRIPT],
      {
        cwd: dir,
        env: {
          ...process.env,
          PATH: `${dir}:${process.env.PATH}`,
          CURL_HOME: dir,
          BUILDKITE_BRANCH: "main",
          SKIP_BC_UPGRADE_TESTS: "false",
          UPLOAD_STATUS: String(uploadStatus),
        },
        timeout: TEST_TIMEOUT - 1_000,
      },
      (error, stdout, stderr) => {
        const status = error ? error.code : 0;
        if (typeof status !== "number") return reject(error);
        done({ status, stdout, stderr });
      },
    );
  });
}

test.each([
  ["HTTP 503 with a manifest-shaped error body", { status: 503, body: MANIFEST }],
  ["empty HTTP 200", { status: 200, body: "" }],
  ["malformed JSON", { status: 200, body: '{"version":' }],
  ["JSON missing required fields", { status: 200, body: '{"version":"9.7.0-SNAPSHOT"}' }],
  ["multiple JSON documents", { status: 200, body: `${MANIFEST}\n${MANIFEST}` }],
])(
  "retries %s before uploading a valid manifest",
  async (_label, fault) => {
    const { status, stdout, stderr } = await run([fault, valid]);
    expect(requests, `${stdout}\n${stderr}`).toEqual([MANIFEST_PATH, MANIFEST_PATH]);
    expect(status).toBe(0);
    expect(stdout).toContain("agent: pipeline upload");
    expect(stdout).toContain('group: "bc-upgrade test-build -> main"');
    expect(stdout).toContain("-Dtests.bwc.main.version=9.7.0-SNAPSHOT -Dtests.bwc.refspec.main=d08425c5");
    expect(stderr).toContain("retrying");
  },
  TEST_TIMEOUT,
);

test(
  "fails as infrastructure when the manifest remains unavailable",
  async () => {
    const { status, stdout, stderr } = await run([{ status: 404, body: "not published yet" }]);
    expect(requests, `${stdout}\n${stderr}`).toEqual(Array(4).fill(MANIFEST_PATH));
    expect(status).toBe(1);
    expect(stderr).toContain("Infrastructure error: cannot get a valid build manifest");
    expect(stdout).not.toContain("agent: pipeline upload");
    expect(stdout).not.toContain("Skipping BC upgrade tests");
  },
  TEST_TIMEOUT,
);

test(
  "retries after a manifest request times out",
  async () => {
    const { status, stdout, stderr } = await run([null, valid]);
    expect(requests).toEqual([MANIFEST_PATH, MANIFEST_PATH]);
    expect(status).toBe(0);
    expect(stdout).toContain("agent: pipeline upload");
    expect(stderr).toContain("curl: (28)");
  },
  TEST_TIMEOUT,
);

test("uploads immediately when the first manifest is valid", async () => {
  const { status, stdout, stderr } = await run([valid]);
  expect(requests).toEqual([MANIFEST_PATH]);
  expect(status).toBe(0);
  expect(stdout).toContain("agent: pipeline upload");
  expect(stderr).toBe("");
});

test("retries a transient failure fetching the release listing", async () => {
  const { status, stdout } = await run([valid], manifestUrl, 0, [503]);
  expect(discoveryAttempts).toBe(2);
  expect(requests).toEqual([MANIFEST_PATH]);
  expect(status).toBe(0);
  expect(stdout).toContain("agent: pipeline upload");
});

test("fails without requesting a manifest when the release listing returns 404", async () => {
  const { status, stdout, stderr } = await run([valid], manifestUrl, 0, [404]);
  expect(discoveryAttempts).toBe(1);
  expect(requests).toEqual([]);
  expect(status).toBe(1);
  expect(stderr).toContain("Infrastructure error: cannot get future-releases.json.");
  expect(stdout).not.toContain("Skipping BC upgrade tests");
  expect(stdout).not.toContain("agent: pipeline upload");
});

test.each(["", null])("skips when discovery returns %j as the manifest URL", async (url) => {
  const { status, stdout, stderr } = await run([], url);
  expect(requests).toEqual([]);
  expect(status).toBe(0);
  expect(stdout).toContain("Skipping BC upgrade tests");
  expect(stdout).not.toContain("agent: pipeline upload");
  expect(stderr).toBe("");
});

test("still skips a valid manifest for another version", async () => {
  const { status, stdout, stderr } = await run([{ status: 200, body: MANIFEST.replace("9.7.0", "9.6.0") }]);
  expect(requests).toEqual([MANIFEST_PATH]);
  expect(status).toBe(0);
  expect(stdout).toContain("Skipping BC upgrade tests");
  expect(stderr).toBe("");
});

test("propagates downstream pipeline upload failures without retrying", async () => {
  const { status, stdout, stderr } = await run([valid], manifestUrl, 17);
  expect(requests).toEqual([MANIFEST_PATH]);
  expect(status).toBe(17);
  expect(stdout.match(/agent: pipeline upload/g)).toHaveLength(1);
  expect(stderr).toBe("");
});

import { describe, expect, test } from "vitest";
import { mkdtemp, mkdir, writeFile } from "fs/promises";
import { tmpdir } from "os";
import { join, dirname } from "path";

import { NON_BLOCKING_TESTS } from "../domain.ts";
import { analyzeReports, classifyFailure, nameWithFailureSeed, stripSeedSuffix, StripSystemStreams } from "./junit-reports-analyzer.ts";

describe("stripSeedSuffix", () => {
  test("strips a trailing randomized-runner seed suffix", () => {
    expect(stripSeedSuffix("testFoo {seed=[24918B24CBE01DE3:A940852AB5443E5]}")).toBe("testFoo");
  });

  test("leaves plain names and non-seed parameterization suffixes intact", () => {
    expect(stripSeedSuffix("testFoo")).toBe("testFoo");
    expect(stripSeedSuffix("testFoo {p0=x}")).toBe("testFoo {p0=x}");
  });
});

describe("nameWithFailureSeed", () => {
  const trace = "java.lang.AssertionError: boom\n\tat __randomizedtesting.SeedInfo.seed([8544FD1F1DFC3257:2FA692AE0E1C5071]:0)\n\tat org.junit.Assert.fail(Assert.java:89)";

  test("adds the seed of the failing iteration, which testcase names of the JUnit Platform do not carry", () => {
    expect(nameWithFailureSeed("testBoom", trace)).toBe("testBoom {seed=[8544FD1F1DFC3257:2FA692AE0E1C5071]}");
  });

  test("puts the seed inside the parameters of a parameterized test", () => {
    expect(nameWithFailureSeed("testBoom {p=a}", trace)).toBe("testBoom {p=a seed=[8544FD1F1DFC3257:2FA692AE0E1C5071]}");
  });

  test("leaves names that have a seed, and failures without one, unchanged", () => {
    expect(nameWithFailureSeed("testBoom {seed=[AAAA:1111]}", trace)).toBe("testBoom {seed=[AAAA:1111]}");
    expect(nameWithFailureSeed("testBoom", "java.lang.AssertionError: boom")).toBe("testBoom");
  });
});

describe("classifyFailure", () => {
  test("classifies AssertionError messages as 'assertion'", () => {
    expect(classifyFailure({ type: "java.lang.AssertionError", message: "expected:<1> but was:<2>" })).toBe("assertion");
  });

  test("classifies suite-timeout markers as 'suite-timeout'", () => {
    expect(classifyFailure({ type: "java.lang.Exception", message: "Test abandoned because suite timeout was reached." })).toBe("suite-timeout");
    expect(classifyFailure({ type: "java.lang.Exception", message: "Suite timeout exceeded (>= 3600000 msec)." })).toBe("suite-timeout");
  });

  test("classifies Lucene temp-dir exhaustion as 'temp-dir-exhausted'", () => {
    expect(
      classifyFailure({
        type: "java.lang.RuntimeException",
        message:
          "Failed to get a temporary name too many times, check your temp directory and consider manually cleaning it: /tmp/x",
      })
    ).toBe("temp-dir-exhausted");
  });

  test("classifies other Exception entries as 'error'", () => {
    expect(classifyFailure({ type: "java.lang.RuntimeException", message: "kaboom" })).toBe("error");
  });

  test("classifies unmatched shapes as 'other'", () => {
    expect(classifyFailure({ type: "", message: "" })).toBe("other");
  });
});

describe("analyzeReports", () => {
  test("aggregates pass/fail counts per (class, method)", async () => {
    const root = await mkTmpReports([
      {
        path: "server/build/test-results/test/TEST-org.example.FooTests.xml",
        body: `<?xml version="1.0" encoding="UTF-8"?>
<testsuite name="org.example.FooTests" tests="3" failures="1" errors="0">
  <testcase classname="org.example.FooTests" name="testBar"/>
  <testcase classname="org.example.FooTests" name="testBar"/>
  <testcase classname="org.example.FooTests" name="testBar">
    <failure type="java.lang.AssertionError" message="boom"/>
  </testcase>
</testsuite>`,
      },
    ]);
    const report = await analyzeReports([root]);
    expect(report.totals.successfulCases).toBe(2);
    expect(report.totals.realFailures).toBe(1);
    expect(report.perTest).toEqual([
      expect.objectContaining({
        className: "org.example.FooTests",
        method: "testBar",
        passes: 2,
        failures: 1,
        failureKinds: ["assertion"],
      }),
    ]);
  });

  test("collapses seeded iterations of a method into one row, keeping failing seeds", async () => {
    // A randomized `tests.iters` run emits one testcase per seed. All iterations
    // of a method must aggregate into a single row with real pass/fail counts,
    // and the seed-bearing name of a failure must survive for reproduction.
    const root = await mkTmpReports([
      {
        path: "server/build/test-results/test/TEST-org.example.SeedTests.xml",
        body: `<?xml version="1.0" encoding="UTF-8"?>
<testsuite name="org.example.SeedTests" tests="2" failures="1" errors="0">
  <testcase classname="org.example.SeedTests" name="testFlaky {seed=[AAAA:1111]}"/>
  <testcase classname="org.example.SeedTests" name="testFlaky {seed=[AAAA:2222]}">
    <failure type="java.lang.AssertionError" message="boom"/>
  </testcase>
</testsuite>`,
      },
    ]);
    const report = await analyzeReports([root]);
    expect(report.perTest).toHaveLength(1);
    const flaky = report.perTest[0];
    expect(flaky.method).toBe("testFlaky");
    expect(flaky.passes).toBe(1);
    expect(flaky.failures).toBe(1);
    expect(flaky.exampleFailures).toEqual([
      { name: "testFlaky {seed=[AAAA:2222]}", message: "boom" },
    ]);
  });

  test("records the seed of a failing iteration from its stack trace when the testcase names carry none", async () => {
    // Tests run on the JUnit Platform report every iteration under the same seedless name.
    const root = await mkTmpReports([
      {
        path: "server/build/test-results/test/TEST-org.example.PlatformSeedTests.xml",
        body: `<?xml version="1.0" encoding="UTF-8"?>
<testsuite name="org.example.PlatformSeedTests" tests="2" failures="1" errors="0">
  <testcase classname="org.example.PlatformSeedTests" name="testFlaky"/>
  <testcase classname="org.example.PlatformSeedTests" name="testFlaky">
    <failure type="java.lang.AssertionError" message="boom">java.lang.AssertionError: boom
\tat __randomizedtesting.SeedInfo.seed([AAAA:2222]:0)
</failure>
  </testcase>
</testsuite>`,
      },
    ]);
    const report = await analyzeReports([root]);
    expect(report.perTest).toHaveLength(1);
    expect(report.perTest[0].passes).toBe(1);
    expect(report.perTest[0].failures).toBe(1);
    expect(report.perTest[0].exampleFailures).toEqual([{ name: "testFlaky {seed=[AAAA:2222]}", message: "boom" }]);
  });

  test("processes every <testsuite> inside a <testsuites> wrapper", async () => {
    // Some emitters wrap multiple suites in a single file. The analyzer must
    // process all of them, not just the first.
    const root = await mkTmpReports([
      {
        path: "server/build/test-results/test/TEST-org.example.MultiTests.xml",
        body: `<?xml version="1.0" encoding="UTF-8"?>
<testsuites>
  <testsuite name="org.example.AlphaTests" tests="1" failures="0">
    <testcase classname="org.example.AlphaTests" name="testA"/>
  </testsuite>
  <testsuite name="org.example.BetaTests" tests="2" failures="1">
    <testcase classname="org.example.BetaTests" name="testB"/>
    <testcase classname="org.example.BetaTests" name="testB">
      <failure type="java.lang.AssertionError" message="boom"/>
    </testcase>
  </testsuite>
</testsuites>`,
      },
    ]);
    const report = await analyzeReports([root]);
    expect(report.totals.successfulCases).toBe(2); // testA + first testB
    expect(report.totals.realFailures).toBe(1);    // second testB
    const summaries = report.perTest.map((t) => `${t.className}.${t.method}`).sort();
    expect(summaries).toEqual([
      "org.example.AlphaTests.testA",
      "org.example.BetaTests.testB",
    ]);
    // Single BatchSummary aggregates both suites in the one file.
    expect(report.batches).toHaveLength(1);
    expect(report.batches[0].totalCases).toBe(3);
    expect(report.batches[0].failed).toBe(1);
  });

  test("falls back to <failure> body text when no `message` attribute is set", async () => {
    // Many emitters omit the message attribute and inline the stack trace as
    // the element body — both as plain text and inside a CDATA section. The
    // streaming parser has to coalesce text/cdata chunks back into a single
    // message string so classification still works.
    const root = await mkTmpReports([
      {
        path: "server/build/test-results/test/TEST-org.example.BodyTests.xml",
        body: `<?xml version="1.0" encoding="UTF-8"?>
<testsuite name="org.example.BodyTests" tests="2" failures="2" errors="0">
  <testcase classname="org.example.BodyTests" name="testPlain">
    <failure type="java.lang.AssertionError">expected:&lt;1&gt; but was:&lt;2&gt;</failure>
  </testcase>
  <testcase classname="org.example.BodyTests" name="testCdata">
    <failure type="java.lang.RuntimeException"><![CDATA[boom\nat Foo.bar(Foo.java:42)]]></failure>
  </testcase>
</testsuite>`,
      },
    ]);
    const report = await analyzeReports([root]);
    expect(report.totals.realFailures).toBe(2);
    const plain = report.perTest.find((t) => t.method === "testPlain")!;
    const cdata = report.perTest.find((t) => t.method === "testCdata")!;
    expect(plain.failureKinds).toEqual(["assertion"]);
    expect(plain.exampleFailures[0].message).toContain("expected:<1> but was:<2>");
    expect(cdata.failureKinds).toEqual(["error"]);
    expect(cdata.exampleFailures[0].message).toContain("boom");
    expect(cdata.exampleFailures[0].message).toContain("Foo.bar(Foo.java:42)");
  });

  test("keeps memory bounded when a single <failure> body is huge", async () => {
    // The whole point of the streaming refactor is that we no longer load
    // entire report files into memory. Drop a multi-MiB stack trace into a
    // single failure body and assert the analyzer still classifies it
    // correctly without blowing up.
    const longBody = "A".repeat(4 * 1024 * 1024); // 4 MiB
    const root = await mkTmpReports([
      {
        path: "server/build/test-results/test/TEST-org.example.HugeTests.xml",
        body: `<?xml version="1.0" encoding="UTF-8"?>
<testsuite name="org.example.HugeTests" tests="1" failures="1">
  <testcase classname="org.example.HugeTests" name="testHuge">
    <failure type="java.lang.AssertionError"><![CDATA[${longBody}]]></failure>
  </testcase>
</testsuite>`,
      },
    ]);
    const report = await analyzeReports([root]);
    expect(report.totals.realFailures).toBe(1);
    const huge = report.perTest.find((t) => t.method === "testHuge")!;
    expect(huge.failureKinds).toEqual(["assertion"]);
    // The cached example message must be truncated, not the original 4 MiB.
    // The cap inside junit-reports-analyzer.ts is 16 KiB per failure body.
    expect(huge.exampleFailures[0].message.length).toBeLessThanOrEqual(16 * 1024);
  });

  test("uses body text when `message` attribute is empty or absent", async () => {
    // A non-empty `message` attribute wins over the body; an empty
    // `message=""` falls through to the body just as a missing attribute
    // would. Empty messages aren't useful to humans reading the report.
    const root = await mkTmpReports([
      {
        path: "server/build/test-results/test/TEST-org.example.AttrTests.xml",
        body: `<?xml version="1.0" encoding="UTF-8"?>
<testsuite name="org.example.AttrTests" tests="2" failures="2">
  <testcase classname="org.example.AttrTests" name="testWins">
    <failure type="java.lang.AssertionError" message="attr wins">body text loses</failure>
  </testcase>
  <testcase classname="org.example.AttrTests" name="testEmptyAttr">
    <failure type="java.lang.AssertionError" message="">body text must be used</failure>
  </testcase>
</testsuite>`,
      },
    ]);
    const report = await analyzeReports([root]);
    const wins = report.perTest.find((t) => t.method === "testWins")!;
    const empty = report.perTest.find((t) => t.method === "testEmptyAttr")!;
    expect(wins.exampleFailures.map((e) => e.message)).toEqual(["attr wins"]);
    expect(empty.exampleFailures.map((e) => e.message)).toEqual(["body text must be used"]);
  });

  test("self-closing <failure message='..'/> still classifies and records", async () => {
    const root = await mkTmpReports([
      {
        path: "server/build/test-results/test/TEST-org.example.SelfTests.xml",
        body: `<?xml version="1.0" encoding="UTF-8"?>
<testsuite name="org.example.SelfTests" tests="1" failures="1">
  <testcase classname="org.example.SelfTests" name="testSelf">
    <failure type="java.lang.AssertionError" message="boom"/>
  </testcase>
</testsuite>`,
      },
    ]);
    const report = await analyzeReports([root]);
    expect(report.totals.realFailures).toBe(1);
    expect(report.perTest[0].exampleFailures.map((e) => e.message)).toEqual(["boom"]);
  });

  test("strips huge <system-out>/<system-err> sections before parsing", async () => {
    // Mirrors the production OOM shape: thousands of self-closing testcases
    // followed by a multi-MiB <system-out> sibling. The byte-stream filter
    // must replace the sibling with <system-out/> so the XML parser never
    // sees the body. We also include CDATA inside <system-out> to confirm
    // the close-tag scanner isn't fooled by content boundaries.
    // Same method name across iterations — mirrors a randomized `tests.iters`
    // run where one method is exercised many times. The analyzer aggregates
    // those into a single TestSummary with passes = N.
    const cases = Array.from({ length: 200 }, () =>
      `  <testcase classname="org.example.HugeRunTests" name="testIter" time="0.01"/>`
    ).join("\n");
    const stdout = "X".repeat(2 * 1024 * 1024); // 2 MiB of stdout
    const stderr = "Y".repeat(1 * 1024 * 1024); // 1 MiB of stderr
    const root = await mkTmpReports([
      {
        path: "server/build/test-results/test/TEST-org.example.HugeRunTests.xml",
        body: `<?xml version="1.0" encoding="UTF-8"?>
<testsuite name="org.example.HugeRunTests" tests="200" failures="0" errors="0">
${cases}
  <system-out><![CDATA[${stdout}]]></system-out>
  <system-err>${stderr}</system-err>
</testsuite>`,
      },
    ]);
    const report = await analyzeReports([root]);
    expect(report.totals.successfulCases).toBe(200);
    expect(report.totals.realFailures).toBe(0);
    expect(report.perTest).toHaveLength(1);
    expect(report.perTest[0].passes).toBe(200);
  });

  test("strips <system-out> nested inside <testcase> (per JUnit schema)", async () => {
    // The Surefire JUnit schemas allow <system-out>/<system-err> as
    // children of <testcase> too, not just <testsuite>. The filter must strip
    // both placements without confusing the testcase boundary or losing the
    // failure attached to the same case.
    const root = await mkTmpReports([
      {
        path: "server/build/test-results/test/TEST-org.example.NestedTests.xml",
        body: `<?xml version="1.0" encoding="UTF-8"?>
<testsuite name="org.example.NestedTests" tests="2" failures="1">
  <testcase classname="org.example.NestedTests" name="testWithStdout">
    <system-out>captured stdout for this test</system-out>
    <system-err>captured stderr for this test</system-err>
  </testcase>
  <testcase classname="org.example.NestedTests" name="testWithFailureAndStdout">
    <failure type="java.lang.AssertionError" message="boom"/>
    <system-out>stdout that follows the failure</system-out>
  </testcase>
</testsuite>`,
      },
    ]);
    const report = await analyzeReports([root]);
    expect(report.totals.successfulCases).toBe(1);
    expect(report.totals.realFailures).toBe(1);
    const failing = report.perTest.find((t) => t.method === "testWithFailureAndStdout")!;
    expect(failing.exampleFailures.map((e) => e.message)).toEqual(["boom"]);
  });

  test("does NOT strip a literal '<system-out' embedded inside a CDATA failure body", async () => {
    // The filter scans bytes for system-stream tags, so it must skip past
    // CDATA sections to avoid corrupting failure bodies that happen to
    // contain the literal sequence '<system-out' (e.g. a stack trace that
    // mentions the tag by name). Such body content is harmless to keep,
    // because nothing in classification looks at it beyond the first 16 KiB.
    const root = await mkTmpReports([
      {
        path: "server/build/test-results/test/TEST-org.example.CdataTests.xml",
        body: `<?xml version="1.0" encoding="UTF-8"?>
<testsuite name="org.example.CdataTests" tests="1" failures="1">
  <testcase classname="org.example.CdataTests" name="testCdataLeak">
    <failure type="java.lang.AssertionError"><![CDATA[oops <system-out> leaked into the message]]></failure>
  </testcase>
</testsuite>`,
      },
    ]);
    const report = await analyzeReports([root]);
    expect(report.totals.realFailures).toBe(1);
    expect(report.perTest[0].exampleFailures[0].message).toContain("<system-out>");
    expect(report.perTest[0].exampleFailures[0].message).toContain("leaked into the message");
  });

  test("rejects on malformed XML rather than swallowing it silently", async () => {
    // Unbalanced tag — sax in strict mode must surface the parse error so the
    // analyze step fails loudly instead of producing a misleading green report.
    const root = await mkTmpReports([
      {
        path: "server/build/test-results/test/TEST-org.example.BrokenTests.xml",
        body: `<?xml version="1.0" encoding="UTF-8"?>
<testsuite name="org.example.BrokenTests" tests="1">
  <testcase classname="org.example.BrokenTests" name="testBroken"
</testsuite>`,
      },
    ]);
    await expect(analyzeReports([root])).rejects.toThrow();
  });

  test("treats suite-timeout markers as informational, not real failures", async () => {
    const root = await mkTmpReports([
      {
        path: "server/build/test-results/test/TEST-org.example.BarTests.xml",
        body: `<?xml version="1.0" encoding="UTF-8"?>
<testsuite name="org.example.BarTests" tests="3" failures="1" errors="1">
  <testcase classname="org.example.BarTests" name="testBaz"/>
  <testcase classname="org.example.BarTests" name="testBaz">
    <failure type="java.lang.Exception" message="Test abandoned because suite timeout was reached."/>
  </testcase>
  <testcase classname="org.example.BarTests" name="@@suite@@">
    <error type="java.lang.Exception" message="Suite timeout exceeded (>= 3600000 msec)."/>
  </testcase>
</testsuite>`,
      },
    ]);
    const report = await analyzeReports([root]);
    expect(report.totals.realFailures).toBe(0);
    expect(report.totals.suiteTimeoutMarkers).toBe(2);
    expect(report.totals.successfulCases).toBe(1);
  });

  test("treats temp-dir exhaustion as informational, not a real failure", async () => {
    const message =
      "Failed to get a temporary name too many times, check your temp directory and consider manually cleaning it: " +
      "/tmp/org.example.BarTests_A6B473A9B17A00AA-001";
    const root = await mkTmpReports([
      {
        path: "server/build/test-results/test/TEST-org.example.BarTests.xml",
        body: `<?xml version="1.0" encoding="UTF-8"?>
<testsuite name="org.example.BarTests" tests="3" failures="2" errors="0">
  <testcase classname="org.example.BarTests" name="testBaz {seed=[A6B473A9B17A00AA:1]}"/>
  <testcase classname="org.example.BarTests" name="testBaz {seed=[A6B473A9B17A00AA:2]}">
    <failure type="java.lang.RuntimeException" message="${message}"/>
  </testcase>
  <testcase classname="org.example.BarTests" name="testBaz {seed=[A6B473A9B17A00AA:3]}">
    <failure type="java.lang.RuntimeException" message="${message}"/>
  </testcase>
</testsuite>`,
      },
    ]);
    const report = await analyzeReports([root]);
    expect(report.totals.realFailures).toBe(0);
    expect(report.totals.tempDirExhaustedMarkers).toBe(2);
    expect(report.totals.successfulCases).toBe(1);
    expect(report.totals.iterations).toBe(3);
    expect(report.batches[0].tempDirExhaustedMarkers).toBe(2);
    expect(report.perTest[0].failures).toBe(0);
    expect(report.tempDirExhaustedClasses).toEqual(["org.example.BarTests"]);
  });

  describe("with a non-blocking list", () => {
    const LISTED = [{ className: "org.example.ListedTests", method: "testListed", reason: "Leaves an index behind." }];
    const body = `<?xml version="1.0" encoding="UTF-8"?>
<testsuite name="org.example.ListedTests" tests="3" failures="2">
  <testcase classname="org.example.ListedTests" name="testListed {seed=[AAAA:1]}">
    <failure type="java.lang.AssertionError" message="listed boom"/>
  </testcase>
  <testcase classname="org.example.ListedTests" name="testOther {seed=[AAAA:2]}">
    <failure type="java.lang.AssertionError" message="other boom"/>
  </testcase>
  <testcase classname="org.example.ListedTests" name="testOther {seed=[AAAA:3]}"/>
</testsuite>`;
    const reports = () => mkTmpReports([{ path: "server/build/test-results/test/TEST-org.example.ListedTests.xml", body }]);

    test("counts only real failures in a batch's failed count", async () => {
      const report = await analyzeReports([await reports()], undefined, LISTED);
      expect(report.batches[0].totalCases).toBe(3);
      expect(report.batches[0].failed).toBe(1);
    });

    test("an empty list exempts nothing", async () => {
      const report = await analyzeReports([await reports()], undefined, []);
      expect(report.totals.realFailures).toBe(2);
      expect(report.totals.exemptedFailures).toBe(0);
      expect(report.perTest.every((t) => t.exemptReason === undefined)).toBe(true);
    });

    test("the list applies across every root and report file", async () => {
      const report = await analyzeReports([await reports(), await reports()], undefined, LISTED);
      expect(report.totals.exemptedFailures).toBe(2);
      expect(report.totals.realFailures).toBe(2);
      expect(report.perTest.find((t) => t.method === "testListed")?.failures).toBe(2);
    });

    const LISTED_CLASS = [{ className: "org.example.ListedClassTests", reason: "Creates an index and never deletes it." }];
    const TEMP_DIR_MESSAGE =
      "Failed to get a temporary name too many times, check your temp directory and consider manually cleaning it: /tmp/x";
    const suite = (className: string, cases: string[]) => ({
      path: `server/build/test-results/test/TEST-${className}.xml`,
      body: `<?xml version="1.0" encoding="UTF-8"?>\n<testsuite name="${className}" tests="${cases.length}">\n${cases.join("\n")}\n</testsuite>`,
    });
    const pass = (className: string, name: string) => `  <testcase classname="${className}" name="${name}"/>`;
    const fail = (className: string, name: string, message: string, type = "java.lang.AssertionError", tag = "failure") =>
      `  <testcase classname="${className}" name="${name}">\n    <${tag}${type === "" ? "" : ` type="${type}"`} message="${message}"/>\n  </testcase>`;
    const rowOf = (report: Awaited<ReturnType<typeof analyzeReports>>, method: string) => report.perTest.find((t) => t.method === method);

    test("matches by seed-stripped name and parameterised variants, but not a shared prefix or another class", async () => {
      const listed = await mkTmpReports([
        suite("org.example.ListedTests", [
          pass("org.example.ListedTests", "testListed {seed=[AAAA:1]}"),
          fail("org.example.ListedTests", "testListed {seed=[AAAA:2]}", "listed boom"),
          fail("org.example.ListedTests", "testListed", "listed kaboom", "java.lang.RuntimeException", "error"),
          fail("org.example.ListedTests", "testListed {p0=x}", "listed param boom"),
          fail("org.example.ListedTests", "testListedBar {seed=[AAAA:3]}", "prefix boom"),
        ]),
      ]);
      const other = await mkTmpReports([suite("org.example.OtherTests", [fail("org.example.OtherTests", "testListed", "other class boom")])]);
      const report = await analyzeReports([listed, other], undefined, LISTED);
      expect(report.totals.exemptedFailures).toBe(3);
      expect(report.totals.realFailures).toBe(2);
      expect(report.perTest.map((t) => [t.className, t.method, t.exemptReason])).toEqual([
        ["org.example.ListedTests", "testListed", "Leaves an index behind."],
        ["org.example.ListedTests", "testListed {p0=x}", "Leaves an index behind."],
        ["org.example.ListedTests", "testListedBar", undefined],
        ["org.example.OtherTests", "testListed", undefined],
      ]);
    });

    test("an entry without a method exempts failures of every kind in every method of the class", async () => {
      const root = await mkTmpReports([
        suite("org.example.ListedClassTests", [
          fail("org.example.ListedClassTests", "testA {seed=[BBBB:1]}", "assertion boom"),
          fail("org.example.ListedClassTests", "testB {seed=[BBBB:2]}", "error boom", "java.lang.IllegalStateException", "error"),
          fail("org.example.ListedClassTests", "testC {seed=[BBBB:3]}", "other boom", ""),
          fail("org.example.ListedClassTests", "testD {p0=y}", "param boom"),
        ]),
      ]);
      const report = await analyzeReports([root], undefined, LISTED_CLASS);
      expect(report.totals.exemptedFailures).toBe(4);
      expect(report.totals.realFailures).toBe(0);
      expect(report.perTest.map((t) => [t.method, t.failureKinds, t.exemptReason])).toEqual([
        ["testA", ["assertion"], "Creates an index and never deletes it."],
        ["testB", ["error"], "Creates an index and never deletes it."],
        ["testC", ["other"], "Creates an index and never deletes it."],
        ["testD {p0=y}", ["assertion"], "Creates an index and never deletes it."],
      ]);
    });

    test("iterations count exempted failures next to every other kind of case", async () => {
      const root = await mkTmpReports([
        suite("org.example.ListedTests", [
          pass("org.example.ListedTests", "testListed {seed=[AAAA:1]}"),
          fail("org.example.ListedTests", "testListed {seed=[AAAA:2]}", "listed boom"),
          fail("org.example.ListedTests", "testListed {seed=[AAAA:3]}", "listed boom"),
          pass("org.example.ListedTests", "testReal {seed=[AAAA:4]}"),
          fail("org.example.ListedTests", "testReal {seed=[AAAA:5]}", "real boom"),
        ]),
        suite("org.example.OtherTests", [
          fail("org.example.OtherTests", "testSlow", "Test abandoned because suite timeout was reached.", "java.lang.Exception"),
          fail("org.example.OtherTests", "testTemp", TEMP_DIR_MESSAGE, "java.lang.RuntimeException"),
        ]),
      ]);
      const { totals } = await analyzeReports([root], undefined, LISTED);
      expect(totals).toEqual({
        iterations: 7,
        realFailures: 1,
        exemptedFailures: 2,
        suiteTimeoutMarkers: 1,
        tempDirExhaustedMarkers: 1,
        successfulCases: 2,
      });
    });

    test("a listed test's row keeps its passes, failures, kinds and examples, and carries the reason", async () => {
      const root = await mkTmpReports([
        suite("org.example.ListedTests", [
          pass("org.example.ListedTests", "testListed {seed=[AAAA:1]}"),
          fail("org.example.ListedTests", "testListed {seed=[AAAA:2]}", "listed boom"),
          fail("org.example.ListedTests", "testListed {seed=[AAAA:3]}", "listed kaboom", "java.lang.RuntimeException", "error"),
        ]),
      ]);
      const report = await analyzeReports([root], undefined, LISTED);
      expect(rowOf(report, "testListed")).toEqual({
        className: "org.example.ListedTests",
        method: "testListed",
        passes: 1,
        failures: 2,
        failureKinds: ["assertion", "error"],
        exampleFailures: [
          { name: "testListed {seed=[AAAA:2]}", message: "listed boom" },
          { name: "testListed {seed=[AAAA:3]}", message: "listed kaboom" },
        ],
        exemptReason: "Leaves an index behind.",
        iterationDependent: true,
      });
    });

    test("a listed test that only passed still carries the reason", async () => {
      const root = await mkTmpReports([
        suite("org.example.ListedTests", [
          pass("org.example.ListedTests", "testListed {seed=[AAAA:1]}"),
          pass("org.example.ListedTests", "testListed {seed=[AAAA:2]}"),
        ]),
      ]);
      const report = await analyzeReports([root], undefined, LISTED);
      expect(report.totals.exemptedFailures).toBe(0);
      expect(rowOf(report, "testListed")).toEqual({
        className: "org.example.ListedTests",
        method: "testListed",
        passes: 2,
        failures: 0,
        failureKinds: [],
        exampleFailures: [],
        exemptReason: "Leaves an index behind.",
        iterationDependent: false,
      });
    });

    test("suite-timeout and temp-dir-exhausted markers of a listed test are still counted as markers", async () => {
      const root = await mkTmpReports([
        suite("org.example.ListedClassTests", [
          pass("org.example.ListedClassTests", "testA {seed=[CCCC:1]}"),
          fail("org.example.ListedClassTests", "testA {seed=[CCCC:2]}", "Test abandoned because suite timeout was reached.", "java.lang.Exception"),
          fail("org.example.ListedClassTests", "testB {seed=[CCCC:3]}", TEMP_DIR_MESSAGE, "java.lang.RuntimeException"),
        ]),
      ]);
      const report = await analyzeReports([root], undefined, LISTED_CLASS);
      expect(report.totals).toEqual({
        iterations: 3,
        realFailures: 0,
        exemptedFailures: 0,
        suiteTimeoutMarkers: 1,
        tempDirExhaustedMarkers: 1,
        successfulCases: 1,
      });
      expect(report.tempDirExhaustedClasses).toEqual(["org.example.ListedClassTests"]);
      expect(rowOf(report, "testA")?.failures).toBe(0);
    });

    test("without an explicit list, NON_BLOCKING_TESTS is used", async () => {
      const className = "org.elasticsearch.compute.operator.FailureCollectorTests";
      const root = await mkTmpReports([
        suite(className, [
          pass(className, "testTransportExceptions {seed=[DDDD:1]}"),
          fail(className, "testTransportExceptions {seed=[DDDD:2]}", "Expected: [][0.0.0.0:1][/field_caps] disconnected"),
        ]),
      ]);
      const report = await analyzeReports([root]);
      expect(report.totals.exemptedFailures).toBe(1);
      expect(report.totals.realFailures).toBe(0);
      expect(rowOf(report, "testTransportExceptions")?.exemptReason).toBe(
        NON_BLOCKING_TESTS.find((e) => e.className === className)?.reason
      );
    });
  });

  describe("iteration-dependent rows", () => {
    const CLASS = "org.example.LeakTests";
    const pass = (name: string) => `  <testcase classname="${CLASS}" name="${name}"/>`;
    const skip = (name: string) => `  <testcase classname="${CLASS}" name="${name}"><skipped/></testcase>`;
    const fail = (name: string, message = "boom", type = "java.lang.AssertionError") =>
      `  <testcase classname="${CLASS}" name="${name}"><failure type="${type}" message="${message}"/></testcase>`;
    const file = (path: string, cases: string[]) => ({
      path: `${path}/build/test-results/test/TEST-${CLASS}.xml`,
      body: `<?xml version="1.0" encoding="UTF-8"?>\n<testsuite name="${CLASS}" tests="${cases.length}">\n${cases.join("\n")}\n</testsuite>`,
    });
    const flags = async (...files: { path: string; body: string }[]) => {
      const report = await analyzeReports([await mkTmpReports(files)], undefined, []);
      return Object.fromEntries(report.perTest.map((t) => [t.method, t.iterationDependent]));
    };

    test("flags a row whose first case in a file passes and every later one fails", async () => {
      expect(await flags(file("a", [pass("testLeaks"), fail("testLeaks"), fail("testLeaks")]))).toEqual({ testLeaks: true });
    });

    test("does not flag a row whose first case fails, or that passes after failing", async () => {
      expect(
        await flags(
          file("a", [
            fail("testFailsFirst"),
            fail("testFailsFirst"),
            pass("testPassesAgain"),
            fail("testPassesAgain"),
            fail("testPassesAgain"),
            pass("testPassesAgain"),
          ])
        )
      ).toEqual({ testFailsFirst: false, testPassesAgain: false });
    });

    test("needs at least two failures in total, which may come from different files", async () => {
      expect(await flags(file("a", [pass("testOnce"), fail("testOnce")]))).toEqual({ testOnce: false });
      expect(
        await flags(file("a", [pass("testTwice"), fail("testTwice")]), file("b", [pass("testTwice"), fail("testTwice")]))
      ).toEqual({ testTwice: true });
    });

    test("every file with counted cases must keep the pattern; a single pass or no counted case keeps it", async () => {
      expect(
        await flags(
          file("a", [pass("testLeaks"), fail("testLeaks"), fail("testLeaks"), pass("testBroken"), fail("testBroken"), fail("testBroken")]),
          file("b", [pass("testLeaks"), fail("testBroken"), pass("testBroken")]),
          file("c", [skip("testLeaks"), fail("testLeaks", "Test abandoned because suite timeout was reached.", "java.lang.Exception")])
        )
      ).toEqual({ testLeaks: true, testBroken: false });
    });

    test("skipped cases and suite-timeout or temp-dir-exhausted markers are not counted", async () => {
      expect(
        await flags(
          file("a", [
            fail("testLeaks", "Test abandoned because suite timeout was reached.", "java.lang.Exception"),
            skip("testLeaks"),
            pass("testLeaks"),
            skip("testLeaks"),
            fail("testLeaks"),
            fail("testLeaks", "Failed to get a temporary name too many times", "java.lang.RuntimeException"),
            fail("testLeaks", "kaboom", "java.lang.RuntimeException"),
            pass("testMarkers"),
            fail("testMarkers"),
            fail("testMarkers", "Test abandoned because suite timeout was reached.", "java.lang.Exception"),
          ])
        )
      ).toEqual({ testLeaks: true, testMarkers: false });
    });

    test("one case per file, as REST and YAML runs produce, is never flagged", async () => {
      expect(await flags(file("a", [pass("testRest")]), file("b", [fail("testRest")]), file("c", [fail("testRest")]))).toEqual({
        testRest: false,
      });
    });

    test("rows without failures carry false", async () => {
      expect(await flags(file("a", [pass("testPasses"), skip("testSkipped")]))).toEqual({ testPasses: false, testSkipped: false });
    });

    test("a leading temp-dir-exhausted marker is not counted", async () => {
      expect(
        await flags(
          file("a", [
            fail("testLeaks", "Failed to get a temporary name too many times", "java.lang.RuntimeException"),
            pass("testLeaks"),
            fail("testLeaks"),
            fail("testLeaks"),
          ])
        )
      ).toEqual({ testLeaks: true });
    });

    test("a leading error or other failure is counted and breaks the pattern", async () => {
      expect(
        await flags(
          file("a", [
            fail("testError", "kaboom", "java.lang.RuntimeException"),
            pass("testError"),
            fail("testError"),
            fail("testError"),
            fail("testOther", "boom", ""),
            pass("testOther"),
            fail("testOther"),
            fail("testOther"),
          ])
        )
      ).toEqual({ testError: false, testOther: false });
    });

    test("a file that breaks the pattern is not undone by a later file that keeps it, whichever order the roots come in", async () => {
      const breaks = () => mkTmpReports([file("a", [fail("testLeaks"), fail("testLeaks")])]);
      const keeps = () => mkTmpReports([file("a", [pass("testLeaks"), fail("testLeaks"), fail("testLeaks")])]);
      const flagOf = async (roots: string[]) => (await analyzeReports(roots, undefined, [])).perTest[0].iterationDependent;
      expect(await flagOf([await breaks(), await keeps()])).toBe(false);
      expect(await flagOf([await keeps(), await breaks()])).toBe(false);
    });

    test("only one leading pass is allowed", async () => {
      expect(await flags(file("a", [pass("testLeaks"), pass("testLeaks"), fail("testLeaks"), fail("testLeaks")]))).toEqual({
        testLeaks: false,
      });
    });

    test("rows of different classes with the same method name are tracked separately", async () => {
      const OTHER = "org.example.OtherTests";
      const report = await analyzeReports(
        [
          await mkTmpReports([
            file("a", [
              pass("testShared"),
              `  <testcase classname="${OTHER}" name="testShared"><failure type="java.lang.AssertionError" message="boom"/></testcase>`,
              fail("testShared"),
              `  <testcase classname="${OTHER}" name="testShared"/>`,
              fail("testShared"),
            ]),
          ]),
        ],
        undefined,
        []
      );
      expect(Object.fromEntries(report.perTest.map((t) => [t.className, t.iterationDependent]))).toEqual({
        "org.example.LeakTests": true,
        "org.example.OtherTests": false,
      });
    });

    test("two roots that each keep the pattern add up to the two failures the rule needs", async () => {
      const keeps = () => mkTmpReports([file("a", [pass("testLeaks"), fail("testLeaks")])]);
      const report = await analyzeReports([await keeps(), await keeps()], undefined, []);
      expect(report.perTest.map((t) => [t.method, t.failures, t.iterationDependent])).toEqual([["testLeaks", 2, true]]);
    });

    test("interleaved cases of several methods in one file are tracked per row", async () => {
      expect(
        await flags(file("a", [pass("testA"), pass("testB"), fail("testA"), fail("testB"), fail("testA"), pass("testB")]))
      ).toEqual({ testA: true, testB: false });
    });

    test("a single failure is not enough even when another file passes", async () => {
      expect(await flags(file("a", [pass("testOnce"), fail("testOnce")]), file("b", [pass("testOnce")]))).toEqual({ testOnce: false });
    });

    test("a pass between failures breaks the pattern", async () => {
      expect(await flags(file("a", [pass("testAlternates"), fail("testAlternates"), pass("testAlternates"), fail("testAlternates")]))).toEqual({
        testAlternates: false,
      });
    });

    test("skipped cases and markers after a single failure do not make up the two failures", async () => {
      expect(
        await flags(
          file("a", [
            pass("testOnce"),
            fail("testOnce"),
            skip("testOnce"),
            fail("testOnce", "Test abandoned because suite timeout was reached.", "java.lang.Exception"),
            fail("testOnce", "Failed to get a temporary name too many times", "java.lang.RuntimeException"),
          ])
        )
      ).toEqual({ testOnce: false });
    });

    test("failures of every counted kind after the first pass keep the pattern", async () => {
      const report = await analyzeReports(
        [
          await mkTmpReports([
            file("a", [
              pass("testKinds"),
              fail("testKinds"),
              `  <testcase classname="${CLASS}" name="testKinds"><error type="java.lang.RuntimeException" message="kaboom"/></testcase>`,
              fail("testKinds", "boom", ""),
            ]),
          ]),
        ],
        undefined,
        []
      );
      expect(report.perTest).toEqual([
        expect.objectContaining({ method: "testKinds", failureKinds: ["assertion", "error", "other"], iterationDependent: true }),
      ]);
    });

    test("exempted failures count toward the pattern", async () => {
      const report = await analyzeReports(
        [
          await mkTmpReports([
            file("a", [pass("testListed"), fail("testListed"), fail("testListed"), fail("testFailsFirst"), pass("testFailsFirst"), fail("testFailsFirst")]),
          ]),
        ],
        undefined,
        [{ className: CLASS, reason: "Leaks." }]
      );
      expect(report.totals.exemptedFailures).toBe(4);
      expect(report.totals.realFailures).toBe(0);
      expect(report.perTest).toEqual([
        expect.objectContaining({ method: "testListed", passes: 1, failures: 2, exemptReason: "Leaks.", iterationDependent: true }),
        expect.objectContaining({ method: "testFailsFirst", passes: 1, failures: 2, exemptReason: "Leaks.", iterationDependent: false }),
      ]);
    });

    test("seeded iterations of a method are one row for the rule", async () => {
      expect(
        await flags(file("a", [pass("testLeaks {seed=[AAAA:1]}"), fail("testLeaks {seed=[AAAA:2]}"), fail("testLeaks {seed=[AAAA:3]}")]))
      ).toEqual({ testLeaks: true });
    });

    test("parameterised variants are separate rows", async () => {
      expect(
        await flags(
          file("a", [
            pass("testParam {p0=a}"),
            fail("testParam {p0=b}"),
            fail("testParam {p0=a}"),
            pass("testParam {p0=b}"),
            fail("testParam {p0=a}"),
            fail("testParam {p0=b}"),
          ])
        )
      ).toEqual({ "testParam {p0=a}": true, "testParam {p0=b}": false });
    });

    test("YAML re-runs relocated under flakiness-iters, one case per test per file, are never flagged", async () => {
      const create = "test {yaml=indices.create/10_basic/Create index}";
      const match = "test {yaml=search/20_query/Match query}";
      const report = await analyzeReports(
        [
          await mkTmpReports([
            file("flakiness-iters/iter-1/rest-api-spec", [pass(create), fail(match)]),
            file("flakiness-iters/iter-2/rest-api-spec", [fail(create), fail(match)]),
            file("flakiness-iters/iter-3/rest-api-spec", [fail(create), fail(match)]),
          ]),
        ],
        undefined,
        []
      );
      expect(report.perTest.map((t) => [t.method, t.passes, t.failures, t.iterationDependent])).toEqual([
        [create, 1, 2, false],
        [match, 0, 3, false],
      ]);
    });

    test("a flagged row keeps its counts, totals and batches", async () => {
      const root = await mkTmpReports([
        file("flakiness-iters/iter-1/server", [
          pass("testLeaks"),
          fail("testLeaks"),
          fail("testLeaks"),
          pass("testOk"),
          pass("testOk"),
          pass("testOk"),
        ]),
        file("flakiness-iters/iter-2/server", [pass("testLeaks"), fail("testLeaks"), pass("testOk"), pass("testOk")]),
      ]);
      const report = await analyzeReports([root], undefined, []);
      expect(report.totals).toEqual({
        iterations: 10,
        realFailures: 3,
        exemptedFailures: 0,
        suiteTimeoutMarkers: 0,
        tempDirExhaustedMarkers: 0,
        successfulCases: 7,
      });
      expect(
        report.batches
          .map((b) => ({ ...b, reportPath: b.reportPath.slice(root.length + 1) }))
          .sort((a, b) => a.reportPath.localeCompare(b.reportPath))
      ).toEqual([
        {
          reportPath: "flakiness-iters/iter-1/server/build/test-results/test/TEST-org.example.LeakTests.xml",
          totalCases: 6,
          failed: 2,
          suiteTimeoutMarkers: 0,
          tempDirExhaustedMarkers: 0,
        },
        {
          reportPath: "flakiness-iters/iter-2/server/build/test-results/test/TEST-org.example.LeakTests.xml",
          totalCases: 4,
          failed: 1,
          suiteTimeoutMarkers: 0,
          tempDirExhaustedMarkers: 0,
        },
      ]);
      expect(report.perTest.map((t) => [t.method, t.passes, t.failures, t.failureKinds, t.exemptReason, t.iterationDependent])).toEqual([
        ["testLeaks", 2, 3, ["assertion", "assertion", "assertion"], undefined, true],
        ["testOk", 5, 0, [], undefined, false],
      ]);
    });
  });
});

describe("StripSystemStreams", () => {
  test("reassembles a system-out tag split across many tiny chunks", async () => {
    // The integration tests feed whole files via writeFile and never exercise
    // the cross-chunk carry logic. Here we explicitly feed the filter one byte
    // at a time to make sure sentinels straddling chunk boundaries are still
    // detected, and that the body is stripped down to a self-closing tag.
    const input =
      `<root>` +
      `<testcase name="a"/>` +
      `<system-out>hello world</system-out>` +
      `<testcase name="b"/>` +
      `</root>`;
    const filter = new StripSystemStreams();
    const out: string[] = [];
    filter.on("data", (b: Buffer | string) => out.push(b.toString()));
    for (const ch of input) filter.write(ch);
    filter.end();
    await new Promise<void>((resolve) => filter.on("end", () => resolve()));
    const result = out.join("");
    expect(result).toContain(`<system-out/>`);
    expect(result).not.toContain(`hello world`);
    expect(result).toContain(`<testcase name="a"/>`);
    expect(result).toContain(`<testcase name="b"/>`);
  });

  test("preserves multi-byte UTF-8 characters split across chunk boundaries", async () => {
    // Non-ASCII characters in classname / test name must survive the byte-stream
    // filter even when their UTF-8 bytes land on either side of a chunk break.
    // "é" is 0xC3 0xA9 in UTF-8; we split between the two bytes.
    const utf8 = Buffer.from("<testcase name=\"caf\u00e9\"/>", "utf8");
    const splitAt = utf8.indexOf(0xa9);
    const filter = new StripSystemStreams();
    const out: Buffer[] = [];
    filter.on("data", (b: Buffer) => out.push(Buffer.isBuffer(b) ? b : Buffer.from(b)));
    filter.write(utf8.subarray(0, splitAt));
    filter.write(utf8.subarray(splitAt));
    filter.end();
    await new Promise<void>((resolve) => filter.on("end", () => resolve()));
    const result = Buffer.concat(out).toString("utf8");
    expect(result).toBe(`<testcase name="caf\u00e9"/>`);
  });

  test("strips multiple system-out and system-err sections in one stream", async () => {
    const input =
      `<root>` +
      `<system-out>FIRST</system-out>` +
      `<keep/>` +
      `<system-err>SECOND</system-err>` +
      `<system-out>THIRD</system-out>` +
      `</root>`;
    const filter = new StripSystemStreams();
    const out: string[] = [];
    filter.on("data", (b: Buffer | string) => out.push(b.toString()));
    filter.write(input);
    filter.end();
    await new Promise<void>((resolve) => filter.on("end", () => resolve()));
    const result = out.join("");
    expect(result).toBe(`<root><system-out/><keep/><system-err/><system-out/></root>`);
  });

  test("passes already self-closing <system-out/> through unchanged", async () => {
    const input = `<root><system-out/><system-err /></root>`;
    const filter = new StripSystemStreams();
    const out: string[] = [];
    filter.on("data", (b: Buffer | string) => out.push(b.toString()));
    filter.write(input);
    filter.end();
    await new Promise<void>((resolve) => filter.on("end", () => resolve()));
    expect(out.join("")).toBe(input);
  });
});

// Helper — keep alongside the analyzer describes.
async function mkTmpReports(files: { path: string; body: string }[]): Promise<string> {
  const root = await mkdtemp(join(tmpdir(), "analyze-"));
  for (const f of files) {
    const full = join(root, f.path);
    await mkdir(dirname(full), { recursive: true });
    await writeFile(full, f.body, "utf8");
  }
  return root;
}

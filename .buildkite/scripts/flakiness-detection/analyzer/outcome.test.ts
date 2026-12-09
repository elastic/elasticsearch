import { describe, expect, test } from "vitest";

import { deriveOutcome } from "./outcome.ts";

// Inner `timeout` kill-after for the default 60m batch step minus the 2m
// never-fail grace = 58m = 3480s. Production derives this from config (see
// entrypoints/analyze.ts); the tests pin an explicit value.
const THRESHOLD = 3480;

describe("deriveOutcome", () => {
  test("clean pass: rc 0 with cases and no failures", () => {
    expect(deriveOutcome({ rc: 0, durationSec: 30, realFailures: 0, exemptedFailures: 0, totalCases: 2, timeoutThresholdSec: THRESHOLD })).toEqual({
      outcome: "clean_pass",
      timedOut: false,
    });
  });

  test("flaky: a real failure wins regardless of rc", () => {
    expect(deriveOutcome({ rc: 1, durationSec: 30, realFailures: 1, exemptedFailures: 0, totalCases: 2, timeoutThresholdSec: THRESHOLD })).toEqual({
      outcome: "flaky_detected",
      timedOut: false,
    });
  });

  test("flaky AND timed out: a real failure keeps flaky but flags timedOut", () => {
    expect(deriveOutcome({ rc: 124, durationSec: 3400, realFailures: 2, exemptedFailures: 0, totalCases: 50, timeoutThresholdSec: THRESHOLD })).toEqual({
      outcome: "flaky_detected",
      timedOut: true,
    });
  });

  test("rc 124 with no failures is a timeout", () => {
    expect(deriveOutcome({ rc: 124, durationSec: 3400, realFailures: 0, exemptedFailures: 0, totalCases: 5, timeoutThresholdSec: THRESHOLD })).toEqual({
      outcome: "timeout",
      timedOut: true,
    });
  });

  test("rc 137 at/after the inner timeout is a timeout", () => {
    expect(deriveOutcome({ rc: 137, durationSec: 4000, realFailures: 0, exemptedFailures: 0, totalCases: 5, timeoutThresholdSec: THRESHOLD })).toEqual({
      outcome: "timeout",
      timedOut: true,
    });
  });

  test("rc 137 with short duration is an OOM-kill", () => {
    expect(deriveOutcome({ rc: 137, durationSec: 20, realFailures: 0, exemptedFailures: 0, totalCases: 5, timeoutThresholdSec: THRESHOLD })).toEqual({
      outcome: "infra_fail",
      timedOut: false,
      infraSubtype: "oom_killed",
    });
  });

  test("rc 137 boundary: exactly at the threshold is a timeout, one second before is an OOM-kill", () => {
    expect(deriveOutcome({ rc: 137, durationSec: THRESHOLD, realFailures: 0, exemptedFailures: 0, totalCases: 5, timeoutThresholdSec: THRESHOLD })).toEqual({
      outcome: "timeout",
      timedOut: true,
    });
    expect(deriveOutcome({ rc: 137, durationSec: THRESHOLD - 1, realFailures: 0, exemptedFailures: 0, totalCases: 5, timeoutThresholdSec: THRESHOLD })).toEqual({
      outcome: "infra_fail",
      timedOut: false,
      infraSubtype: "oom_killed",
    });
  });

  test("rc 137 honours the caller's timeoutThresholdSec", () => {
    // 1000s is above this caller's 900s threshold (a timeout) but below a 1200s
    // threshold (an OOM-kill).
    expect(deriveOutcome({ rc: 137, durationSec: 1000, realFailures: 0, exemptedFailures: 0, totalCases: 5, timeoutThresholdSec: 900 })).toEqual({
      outcome: "timeout",
      timedOut: true,
    });
    expect(deriveOutcome({ rc: 137, durationSec: 1000, realFailures: 0, exemptedFailures: 0, totalCases: 5, timeoutThresholdSec: 1200 })).toEqual({
      outcome: "infra_fail",
      timedOut: false,
      infraSubtype: "oom_killed",
    });
  });

  test("rc != 0 with no failures is a generic infra fail (no subtype)", () => {
    expect(deriveOutcome({ rc: 1, durationSec: 30, realFailures: 0, exemptedFailures: 0, totalCases: 5, timeoutThresholdSec: THRESHOLD })).toEqual({
      outcome: "infra_fail",
      timedOut: false,
    });
  });

  test("rc != 0 with a heap dump is an infra fail subtyped oom", () => {
    expect(deriveOutcome({ rc: 1, durationSec: 30, realFailures: 0, exemptedFailures: 0, totalCases: 0, timeoutThresholdSec: THRESHOLD, oomDetected: true })).toEqual({
      outcome: "infra_fail",
      timedOut: false,
      infraSubtype: "oom",
    });
  });

  test("a real failure still wins over an oom heap dump (flakiness proven)", () => {
    expect(deriveOutcome({ rc: 1, durationSec: 30, realFailures: 1, exemptedFailures: 0, totalCases: 5, timeoutThresholdSec: THRESHOLD, oomDetected: true })).toEqual({
      outcome: "flaky_detected",
      timedOut: false,
    });
  });

  test("oomDetected does not override a clean rc 0 run", () => {
    expect(deriveOutcome({ rc: 0, durationSec: 30, realFailures: 0, exemptedFailures: 0, totalCases: 2, timeoutThresholdSec: THRESHOLD, oomDetected: true })).toEqual({
      outcome: "clean_pass",
      timedOut: false,
    });
  });

  test("rc 124 with a heap dump is an oom infra fail that keeps timedOut", () => {
    // The test JVM got stuck after the OOM and the job only ended at the wrapper's timeout.
    expect(deriveOutcome({ rc: 124, durationSec: 3480, realFailures: 0, exemptedFailures: 0, totalCases: 0, timeoutThresholdSec: THRESHOLD, oomDetected: true })).toEqual({
      outcome: "infra_fail",
      timedOut: true,
      infraSubtype: "oom",
    });
  });

  test("rc 137 at/after the inner timeout with a heap dump is an oom infra fail that keeps timedOut", () => {
    expect(deriveOutcome({ rc: 137, durationSec: 4000, realFailures: 0, exemptedFailures: 0, totalCases: 5, timeoutThresholdSec: THRESHOLD, oomDetected: true })).toEqual({
      outcome: "infra_fail",
      timedOut: true,
      infraSubtype: "oom",
    });
  });

  test("rc 137 boundary with a heap dump: at the threshold is an oom timeout, one second before is an OOM-kill", () => {
    expect(deriveOutcome({ rc: 137, durationSec: THRESHOLD, realFailures: 0, exemptedFailures: 0, totalCases: 5, timeoutThresholdSec: THRESHOLD, oomDetected: true })).toEqual({
      outcome: "infra_fail",
      timedOut: true,
      infraSubtype: "oom",
    });
    expect(deriveOutcome({ rc: 137, durationSec: THRESHOLD - 1, realFailures: 0, exemptedFailures: 0, totalCases: 5, timeoutThresholdSec: THRESHOLD, oomDetected: true })).toEqual({
      outcome: "infra_fail",
      timedOut: false,
      infraSubtype: "oom_killed",
    });
  });

  test("a short rc 137 stays an OOM-kill even with a heap dump", () => {
    expect(deriveOutcome({ rc: 137, durationSec: 20, realFailures: 0, exemptedFailures: 0, totalCases: 5, timeoutThresholdSec: THRESHOLD, oomDetected: true })).toEqual({
      outcome: "infra_fail",
      timedOut: false,
      infraSubtype: "oom_killed",
    });
  });

  test("a real failure still wins over a timed-out run with a heap dump", () => {
    expect(deriveOutcome({ rc: 124, durationSec: 3480, realFailures: 1, exemptedFailures: 0, totalCases: 5, timeoutThresholdSec: THRESHOLD, oomDetected: true })).toEqual({
      outcome: "flaky_detected",
      timedOut: true,
    });
  });

  test("rc 0 with no recorded cases is a hang", () => {
    expect(deriveOutcome({ rc: 0, durationSec: 30, realFailures: 0, exemptedFailures: 0, totalCases: 0, timeoutThresholdSec: THRESHOLD })).toEqual({
      outcome: "hang",
      timedOut: false,
    });
  });
});

describe("deriveOutcome: exempted failures", () => {
  const base = { rc: 0, durationSec: 30, realFailures: 0, exemptedFailures: 1, totalCases: 5, timeoutThresholdSec: THRESHOLD };

  test("only exempted failures on a clean exit are exempted, not clean_pass", () => {
    expect(deriveOutcome(base)).toEqual({ outcome: "exempted", timedOut: false });
  });

  test("a plain timeout with only exempted failures is exempted and keeps timedOut", () => {
    expect(deriveOutcome({ ...base, rc: 124, durationSec: 3400 })).toEqual({ outcome: "exempted", timedOut: true });
  });

  test("rc 137 boundary: timedOut follows the threshold exactly as it does for a real failure", () => {
    expect(deriveOutcome({ ...base, rc: 137, durationSec: THRESHOLD })).toEqual({ outcome: "exempted", timedOut: true });
    expect(deriveOutcome({ ...base, rc: 137, durationSec: THRESHOLD - 1 })).toEqual({ outcome: "exempted", timedOut: false });
  });

  test("an exempted outcome carries no infra subtype, even with a heap dump", () => {
    expect(deriveOutcome({ ...base, rc: 1, oomDetected: true }).infraSubtype).toBeUndefined();
  });

  test("the skipped-task signal does not override exempted failures", () => {
    expect(deriveOutcome({ ...base, taskSkipped: true }).outcome).toBe("exempted");
  });

  test("a real failure alongside exempted ones is flaky_detected", () => {
    expect(deriveOutcome({ ...base, rc: 1, realFailures: 1 })).toEqual({ outcome: "flaky_detected", timedOut: false });
  });

  test("a heap dump does not turn an exempted job into an infra failure, timed out or not", () => {
    expect(deriveOutcome({ ...base, rc: 1, oomDetected: true })).toEqual({ outcome: "exempted", timedOut: false });
    expect(deriveOutcome({ ...base, rc: 124, oomDetected: true })).toEqual({ outcome: "exempted", timedOut: true });
  });

  test("a real failure alongside exempted ones on a timed-out run is flaky_detected and keeps timedOut", () => {
    expect(deriveOutcome({ ...base, rc: 124, durationSec: 3400, realFailures: 1, exemptedFailures: 5 })).toEqual({
      outcome: "flaky_detected",
      timedOut: true,
    });
  });
});

describe("deriveOutcome: onlyIf-skipped tasks", () => {
  const base = { rc: 0, durationSec: 10, realFailures: 0, exemptedFailures: 0, totalCases: 0, timeoutThresholdSec: 1680 };

  test("zero tests with every requested task SKIPPED is not_applicable, not hang", () => {
    // Verified against Gradle 9: an `onlyIf { false }` task (bwc_tests_enabled, distro arch check) and a
    // NO-SOURCE task both surface as SKIPPED, run zero tests and exit 0.
    expect(deriveOutcome({ ...base, taskSkipped: true })).toEqual({ outcome: "not_applicable", timedOut: false });
  });

  test("zero tests without the skipped signal stays a hang", () => {
    expect(deriveOutcome({ ...base, taskSkipped: false })).toEqual({ outcome: "hang", timedOut: false });
    expect(deriveOutcome(base)).toEqual({ outcome: "hang", timedOut: false });
  });

  test("the signal never overrides tests that actually ran", () => {
    expect(deriveOutcome({ ...base, totalCases: 12, taskSkipped: true }).outcome).toBe("clean_pass");
    expect(deriveOutcome({ ...base, totalCases: 12, realFailures: 1, taskSkipped: true }).outcome).toBe("flaky_detected");
  });

  test("the signal never masks a timeout or a non-zero exit", () => {
    expect(deriveOutcome({ ...base, rc: 124, taskSkipped: true }).outcome).toBe("timeout");
    expect(deriveOutcome({ ...base, rc: 1, taskSkipped: true }).outcome).toBe("infra_fail");
  });
});

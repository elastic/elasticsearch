# Flakiness detection

- A new outcome category is checked against every marker (suite timeout, temp-dir exhaustion, OOM) for `rc == 0` and `rc != 0`, with the analyzer README updated.
- State precedence for overlapping rules (a short rc 137 stays `oom_killed` even with a heap dump).

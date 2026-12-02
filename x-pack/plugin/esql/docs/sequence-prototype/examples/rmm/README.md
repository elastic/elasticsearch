# RMM installation replay

This runnable fixture replays a three-stage RMM installation rule anchored on the MSI download (`PRIMARY download`):

1. **Download:** An `.msi` file created with a matching remote origin URL.
2. **Installer (within 10m):** `msiexec.exe` starts on the same host under the same user with an argument matching the downloaded MSI path.
3. **File write (within 5m):** `msiexec.exe` creates a matching RMM executable on the same host (may run as `SYSTEM`, so user and process identity are independent of stage 2).

The entire chain must complete within 15 minutes.

## Run the example

Run from this directory against a disposable node running commit `279587c9c6e8` (originally recorded on `e603a1185a50`):

```sh
python3 replay.py ./rmm-receipts --decoy
```

The standard-library runner defaults to `http://127.0.0.1:9200`. Use `ES_URL` for another loopback URL. For authentication supply `ES_API_KEY` or both `ES_USERNAME` and `ES_PASSWORD`. Set `ES_CA_CERT` for a custom HTTPS CA. The account needs permission to create and write the two example indices and aliases and to read them. Use a clean node with neither the fixture indices (`seq-review-rmm-*`) nor the source aliases (`seq-playground-rmm-*`), and a new receipt directory. The runner leaves the indices for inspection.

The [fixture](fixture.json) creates two physical indices with the aliases and mappings that the [full query](rule.esql) expects. The minimal mapping returns fewer primary columns than the original endpoint source. Both file-stage filters assume one indexed `event.action` value, as in the fixture. Use `MV_CONTAINS(event.action, "creation")` when a rule should accept `creation` among several actions.

## Expected and observed results

With the base fixture, the query returned one complete row anchored on `seq-review-rmm-file-v1/download`, version 1.

| Stage | Document | UTC on 6 August 2026 |
|---|---|---|
| Download | `download` | 11:16:39.513 |
| Installer | `installer` | 11:17:15.491 |
| File write | `file-write` | 11:17:22.625 |

The [expected result](expected.json) includes source identities, metadata, and projected fields. The whole-second gaps were 35 and 7. The returned argument list begins with `/i` in indexed keyword order. The original source array begins with the executable.

With `--decoy`, the runner adds a later download for `b.msi` on the same host and user. Both downloads qualify for stage 1: with path equality intact, the query keeps `a.msi` as primary; removing path equality selects the later `b.msi`. Both runs keep the same installer and file-write members. [Replay evidence](../../05-prototype-capabilities-and-evidence.md#rule-behavior).

## Source and edits

The base fixture uses three sanitized records from an endpoint capture (retaining timestamps, filenames, account relationships, original argument order, and the `SYSTEM` writer, with document, host, account, directory, and URL path values replaced). The competing `--decoy` download is a synthetic copy with a later timestamp and `b.msi` path.

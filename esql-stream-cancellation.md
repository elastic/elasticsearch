# ES|QL stored stream cancellation

`POST /_query/stream/{id}/cancel` stops the query and its descendants **without
deleting pages from `.esql-stream-results`**. Use GET to read retained rows.

Follow async `/stop` for the ID-based POST, but async DELETE for cancellation:
route to the coordinator, reuse `AsyncSearchSecurity` for ownership and
`cancel_task`, and call `TaskManager.cancelTaskAndDescendants` with reason
`cancelled by user` and `waitForCompletion=true`. Streams return an
acknowledgement, not a partial answer. Unlike async DELETE, they retain pages
and require a verified terminal status before acknowledging.

## API

Pass the `stream_id` from the first NDJSON line of a `store: all` or
`store: overflow` query. The request takes no body or operation-specific
parameters. `store: none` has no public stream ID.

| HTTP | Meaning |
| --- | --- |
| `200` `{"acknowledged":true}` | Stored status is `CANCELED`, `COMPLETE` or `FAILED`. The query may have finished before cancellation. |
| `400` | Unsupported body or parameter. |
| `403` | Missing baseline index privilege. |
| `404` | Invalid, unknown or inaccessible stream, expired result without a live task, or missing metadata at final verification. |
| `408` | Task or writer timed out. Cancellation is not rolled back. |
| `409` | Status is still `RUNNING` after task removal or writer completion. Retry briefly; a failed writer may never finalize. |

After a limited POST, resume with `GET /_query/stream/{id}?offset={next_offset}`.
If cancellation won, GET can return HTTP `200` with rows followed by a terminal
`task_cancelled_exception` footer (`status: 400`, `is_partial: true`, `complete: false`).
A limited GET may defer the error until the final read.

## Design and invariants

- **I1 — Target.** Route to the node in the ID. Match the task by type, full
  stream ID (including the random key) and project. Require an attached writer.
  Never cancel a GET.
- **I2 — Authorization.** Require `read` on some index plus ownership or
  `cancel_task`. Check the live task's headers or, if it has ended, the stored
  headers. A failed owner lookup returns `404`; status read failures after
  authorization propagate. The override grants no access to rows. Expiry
  hides results but does not prevent stopping a live writer.
- **I3 — Retention.** Only the writer finalizes the stream. Cancel never deletes
  pages, changes expiry or replaces a terminal outcome.
- **I4 — Acknowledgement.** If status is `RUNNING` or the first write is
  missing, signal the live task and wait for its removal. A read failure is
  not a missing write. If status is already terminal, skip both the signal
  and the wait for task removal. In either case, wait for the writer and
  re-read metadata to verify a terminal status. Without a task, check only
  unexpired stored metadata. Retries are safe.
- **I5 — Readers.** Preserve POST and GET offsets and footers. Retention covers
  stored pages, not every row sent by POST. `overflow` may omit delivered pages.
- **I6 — Lifecycle.** Task and writer share one 30-second deadline, excluding
  routing and metadata reads. Restore caller context and reply once. Late
  callbacks cannot restart verification. Disconnect does not undo cancellation.
- **I7 — Availability.** Expose the route only when stored streaming is enabled.
  Clients can check `GET /_capabilities?method=POST&path=/_query/stream/an-id/cancel`.
  If the coordinator left, use stored metadata.
  Propagate forwarding and cancellation failures; never fall back to DELETE.

Secured DELETE remains disabled. Expiry does not guarantee disk cleanup or
repair a stream left `RUNNING` after writer failure. A cancel that finds no
task has no writer to wait for and relies on one realtime read: just after the
task ends, that read can find the final status on the primary while a replica
still has `RUNNING`.

## Branch plan

Keep `stream-cancellation` as the overview. Stack these branches from `main`;
test each against its immediate base. Added lines include tests; `~` marks estimates.

| Branch | Added LOC | Scope |
| --- | ---: | --- |
| `stream-cancel-1-core` | 703 | Implement cancellation and share authorization and writer waits with DELETE. Test the service and a real writer. No request, action or endpoint. |
| `stream-cancel-2-rest` | ~1,045 | Add the request, transport action and REST handler. Register them only with security disabled. Test serialization, routing and retained results. Verify secured clusters expose neither the action nor the route. |
| `stream-cancel-3-rbac` | ~175 | Add `RBACEngine` support, operator classification and secured tests. Remove the temporary security guard. |

Keep RBAC last for a focused security review. Until then, the guard prevents
an ID-only request from reaching an RBAC engine that does not recognize it.
The final Java diff should match the overview, with no temporary guard.

## Test plan

| Scenario | What to verify |
| --- | --- |
| Identity and access (I1, I2) | Reject reused task numbers, wrong projects, `store: none` and non-owners. Check owner, run-as and `cancel_task` with and without `read`, before the first write and after completion. Verify GET stays private. |
| Live cancellation (I1, I3, I5) | Check the async cancellation reason and that descendants stop. Cancel during POST and after `max_rows` or `max_bytes` for `all` and `overflow`. Resume without duplicates and check waiting, limited and status-only reads against stored pages. |
| Final status (I3, I4) | Delay or fail metadata writes and reads. If a live task already shows a terminal status, verify no signal, wait for the writer and re-read before `200`. Race retries, natural completion and DELETE; check counts and expiry on retry. |
| Expiry and timeouts (I2, I4, I6) | Expire a live stream before or during cancellation. Confirm GET and renewal fail. Delay task and writer separately and together; expect one `408` and no late verification. Retry after disconnect. |
| Routing and availability (I1, I7) | Check local and forwarded requests, restart and departure, missing action, failed child cancellation, wire round-trip, invalid requests, operator classification and the feature flag on and off. |

**Verification on `stream-cancellation`:** 195 ES|QL tests and two RBAC tests
passed. Forwarding and route discovery also passed with stored streaming
disabled. ES|QL Spotless passed. Operator classification passed in the earlier
overview run and was not rerun for the core sync.
The cancel-client disconnect test ran; the original POST disconnect test remains
muted. A real mixed-version cluster and a pause during page encoding remain untested.

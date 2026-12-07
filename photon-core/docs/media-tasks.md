# Durable Media upload tasks (stage 3A)

Implemented 2026-11-11. This is the upload-task part of stage 3, not the
completed cache/gallery stage. Requires the existing managed Media preparation,
E2EE storage and 2B server publication protocol.

## Ownership and recovery

The encrypted account-scoped journal lives in the existing photon.media
namespace and uses Preparation's key, Storage transactions and lifecycle.
It stores the canonical request (caption and source IDs), control state and
progress. It is not an outbox or a second PendingSend: exact application bytes,
MLS ciphertext and publication recovery remain owned by E2EE PendingSend.
A managed PendingSend persists its task ID and encryption epoch. A client
without its task policy cannot automatically resend it.

One worker per dispatcher executes existing SendMedia/PublicationStatus/
CancelPublication. Each attempt advances a durable generation; completion and
progress use compare-and-set. Pause/Cancel first persist desired state, then
cancel the active context. Late completion cannot overwrite that control.
Cancellation is not a promise of nonacceptance: authoritative accepted receipt
wins and reports sent. Unknown outcomes retain PendingSend and ciphertext.
Control revision is separate from attempt generation, so progress does not
invalidate the host's control revision.

Constructors do not open network connections. After restart the host calls
RUN (883) to activate recovery; Start and control operations also activate the
worker. Get/List are read-only. Close and account changes join the worker before
closing the account's preparation store. Transient failures persist retry time;
backoff is capped at 64 seconds. Paused tasks never publish during Sync; receipt
reconciliation and incoming messages remain possible.

If the MLS epoch changed while an encrypted operation was pending, delivery
first reconciles status, then serializes Cancel against Send. An accepted
operation stays accepted. A confirmed cancelled/expired operation becomes
terminal and needs explicit Retry with a new client_msg_id. The old ratchet is
never rolled back; source ciphertext is reused without another Seal.

## SendAction API

All requests include version: 1. Responses use the existing response envelope.

| Action | Payload beyond version | Result |
|---|---|---|
| 876 START | Existing 874 MediaSendRequest: conversation_id, client_msg_id, text, ordered attachments with source_id/role | TaskSnapshot |
| 877 PAUSE | task_id, expected_revision | TaskSnapshot |
| 878 RESUME | task_id, expected_revision | TaskSnapshot |
| 879 CANCEL | task_id, expected_revision | TaskSnapshot |
| 880 RETRY | task_id, new client_msg_id | New TaskSnapshot |
| 881 GET | task_id | TaskSnapshot |
| 882 LIST | after (optional task ID), limit (default 50, max 100) | tasks and optional next cursor |
| 883 RUN | — | running: true |

START is idempotent for the same canonical request; a duplicate does not resume
a paused task. Different content under the same identity is rejected.
Control requires a nonzero expected_revision from the snapshot. An exact retry
of the last control is idempotent; an older control after another command gets
media_task_conflict. RETRY accepts cancelled tasks or failed tasks with
publication_terminal, creates a distinct operation, and retains source
ciphertext. Other local failures require repair/reconciliation first.

Snapshot contains task_id, conversation_id, client_msg_id, revision, generation,
desired, phase, attempt, attempt_bytes, total_bytes, optional mls_seq/error/
next_attempt, updated_at. Times are Unix milliseconds. It never exposes the
request, Descriptor, attachment keys or local paths. Desired state is run,
pause or cancel; phases are queued, running, waiting, reconciling, sent,
cancelled, failed. Terminal task receipts currently count towards the 4096-task
account limit. Listing uses bounded keyset pages, not a consistent global
snapshot revision.

Progress counts ciphertext bytes read by upload transport in the current
attempt, not acknowledged durable server ranges. It can reset on a new attempt
(including reconciliation); sent/MLS receipt is the completion indicator.
Resume currently restarts a whole-object upload using identical saved bytes.

## Validation and remaining work

Core media/e2ee/e2eeclient/dispatcher tests passed with -race. Real MLS/server
integration covers pause across restart and automatic Sync, missing policy,
cancel after EncryptPending, explicit retry preserving ciphertext, and epoch
advance while paused followed by terminal cancellation and new-operation retry.
Existing media publication regression tests also pass with -race.

At the original 3A boundary (subsequent implementation: media-cache.md), pending
work included receive cache, Pin/Evict and high/low-water eviction,
gallery projection/checkpoints/tombstone invalidation, task receipt compaction,
event subscriptions, platform background scheduling, range/part resume,
viewer/player leases, or Android UI. Prepared ciphertext remains protected by
existing preparation/publication ownership, rather than a new eviction system.

## Managed downloads (continuation of stage 3)

Action 888 starts a durable download with version=1, conversation_id,
client_msg_id (local operation ID), mls_seq and media_id. The message and binding
are validated before admission. Repeating the same request returns the same
task; changing its tuple under the same operation ID is rejected.

The existing encrypted journal and single account worker now serve both
directions. Download tasks have kind="download"; omitted kind means an existing
upload. Download IDs are domain-separated from upload IDs, even for the same
conversation/client_msg_id. Downloads never create PendingSend or publish MLS.

Actions 877–879 control both kinds with expected_revision; 881/882 inspect both;
883 activates both after restart. Action 880 retries a terminal download under
a new client_msg_id (including completed tasks whose cache has since been
evicted). Download completion is phase="completed" with mls_seq omitted, not
"sent". Completion records that verification finished; it is not a pin or a
promise that subsequent eviction cannot remove bytes. Status 885 checks current
availability.

The worker uses FetchMediaCache, resolves the current authenticated descriptor
for every attempt, and persists ciphertext-write progress through the same
generation CAS. Network failures back off; unavailable messages, integrity/local
data/quota failures or server rejection become failed with safe error tokens.
Pause persists intent then cancels the attempt. Partial drafts are aborted;
resume downloads a whole object again. Cancel becomes cancelled and does not
evict an already committed cache object. A late result cannot undo control.

The task journal has a separate mutex from Preparation's file/cache operations,
so progress/Get/Pause/Cancel do not wait for download IO. Close holds both before
erasing the derived key; production shutdown first cancels and joins the worker.
This does not add another sender, queue, database or network transport.
Synchronous cache actions 884–887 may still hold the dispatcher lifecycle lock;
mixing those long calls with task controls can delay the controls. Interactive
downloads should use 888.

Checks: race tests cover progress under the cache lock, pause during IO, aborted
partial cache, paused restart and successful resume; real MLS/server tests cover
download completion into verified cache, exact progress, offline export after
restart, cancellation before acquisition and absence of E2EE PendingSend.
Existing upload task tests still pass. C ABI recognizes action 888.

Shared logical budgets/high-low-water are now implemented (media-cache.md).
Tombstone reconciliation now invalidates receive cache after Sync (media-cache.md).
Gallery/checkpoints are now implemented (media-gallery.md). Platform background
scheduling and task compaction remain pending.

Account-switch acceptance now also exercises the production Dispatcher identity
replacement: cancel and join the old worker before closing its key/object store,
remove old plaintext staging, isolate task journals, and reject late old results.
The concurrent preparation/GC defect is fixed with draft lifetime registration
through metadata commit (media-local-lifecycle.md). Full Core test/build/vet,
targeted race, C ABI and real MLS media tests pass (2026-11-12).

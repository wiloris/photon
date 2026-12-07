# Verified receive cache — stage 3 continuation

Implemented 2026-11-11. Ciphertext cache controls are exposed through SendAction
884–887. No viewer leases or plaintext files are introduced.

## Receive path

e2eeclient.ReceiveMediaCached resolves a representation from the existing
authenticated message store and validated binding context. It derives a cache
identity from conversation, MLS sequence and media ID. Preparation uses its
existing account scope, key, Storage namespace and immutable ObjectStore.

On a miss the callback downloads ciphertext with an exact write bound. The
network result's length/hash must match the authenticated descriptor. All
ciphertext and AEAD frames are checked before an encrypted cache record is
committed. No plaintext is persisted. Cache metadata holds an opaque object
reference, descriptor fingerprint, size, last-use timestamp and pin flag;
descriptor/key authority remains in the message store.

Every export verifies the entire object before releasing any plaintext to the
trusted sink, then decrypts in a second pass. ReceiveMediaCached checks message
availability again after network IO. An existing valid cache entry can be read
without a transport, including after restarting the client. Offline reads do
not promise knowledge of remote deletion or access revocation not yet synced.
A cache hit cannot authorize access under a different message.

The existing scratch-only ReceiveMedia remains compatible and shares descriptor
resolution. ReceiveMediaCached remains a trusted Go export entrypoint. FetchMediaCache
stores and verifies ciphertext without export; Fetch, Status, Pin and Evict
are also available through SendAction.

## Retention and crash ordering

CacheCiphertext and ExportCached run under the existing Preparation mutex.
Recovery, preparation and cache mutation therefore cannot race over immutable
objects. This first slice serializes IO for the account, including download;
parallel cache IO requires a later explicit reservation/lease design. The task
journal uses a separate mutex, allowing managed-download progress and controls
to proceed during this IO.

The default receive-cache sublimit is 256 MiB within the shared account limit
(media.budget_bytes, default 1 GiB). Protected upload ciphertext and staged
plaintext + future ciphertext reservations count against that same total.
On insertion an LRU scan evicts only unpinned cache entries;
metadata is capped at 4096 entries. Scans use bounded memory. Pin prevents
automatic eviction, not explicit Evict. A pinned corrupt/missing entry fails
closed until explicit eviction; an unpinned one can be replaced. Cache hits
and exports update recency. CacheCiphertext's byte budget applies on insertion.

Evict commits metadata removal before unlinking ciphertext. A storage error
with unknown commit outcome never triggers candidate deletion. Existing
Preparation.Recover/GC treats authenticated cache records as live references
and removes unreferenced candidates. Upload spool records remain protected;
cache eviction cannot evict a prepared upload. Missing/corrupt key metadata
prevents recovery from treating encrypted records as garbage.

## Checks and remaining stage 3 work

Race tests cover durable hits across reopen/recovery, pinned quota refusal,
LRU eviction without upload-spool loss, descriptor mismatch, tampered/short/
oversized download rejection, corruption before export, and metadata rollback
versus committed-but-lost acknowledgement. A real MLS/server test covers online
receive, offline cache hit after restart, binding-based refusal, explicit
eviction and successful redownload. The existing scratch receive regression
also passes.

Managed background download tasks are now available through action 888; see
media-tasks.md. Still pending:
rebuildable gallery projection/checkpoints and retention compaction.
No claim of immediate revocation of already downloaded content, gallery
completion, streaming playback or range resume is made.


## SendAction cache contract (version 1)

All four actions require version=1, conversation_id, mls_seq (>0) and media_id.
They return only {state, cipher_bytes, pinned} inside the usual response envelope.

| Action | Meaning |
|---|---|
| 884 FETCH | Synchronous verified ciphertext acquisition; a verified hit requires no connection |
| 885 STATUS | Local full verification; no network or recency mutation |
| 886 PIN | Additional mandatory boolean pinned; changes retention of an existing entry |
| 887 EVICT | Explicit idempotent removal, including pinned entries and after message deletion |

State is missing, ready, or unavailable (metadata exists but bytes are missing or
corrupt). Ready is verified during the call, not a persistent read lease. Pin is
retention, not an integrity promise. Unknown/unsupported/unavailable message
bindings reject Fetch, Status and Pin; Evict does not require a live descriptor.

No action returns plaintext, Descriptor, attachment key, fingerprint, filesystem
path or object reference. FETCH uses the existing 60-minute transfer timeout and
dispatcher cancellation on caller cancellation/Destroy. It is synchronous and
does not create a durable download task or offer pause/resume/progress yet.
The account lifecycle lock is held throughout the call; concurrent controls may
wait for the transfer. For interactive transfer controls, use managed download action 888 and the
shared task controls 877–883 instead of this synchronous API.

Validation: cache snapshot tests cover missing/ready/unavailable, pinned state and
public field allowlist; dispatcher tests cover request validation, rejection
before network and idempotent offline eviction. The C ABI recognizes 884–887.
Real MLS/server tests exercise Fetch followed by plaintext export entirely from
cache and offline restart/redownload. No production server changes were needed.


## Shared budget and high/low-water admission

Preparation now applies one logical account high-water limit to managed source
admission, direct Prepare and cache downloads. Dispatcher configures it from
media.budget_bytes on every open. Internal users may call SetBudget; its value is
configuration, not a persisted policy record. Lowering the limit never deletes
existing data immediately. Existing staging reservations may finish sealing.

A new staged source reserves plaintext + padded ciphertext exactly once.
CommitSource consumes that existing reservation; it does not reserve ciphertext
again. Direct Prepare reserves ciphertext, since Core does not own its external
input bytes. Admission checks protected usage and pinned cache before deleting
anything: if these plus the candidate cannot fit, it returns quota without
starting download or evicting useful cache.

If an insertion crosses the total/cache high-water limit or cache entry cap,
eviction aims for 75% of the byte limits after insertion. Protected/pinned data
and the new object define the minimum achievable occupancy. Small or pinned
libraries may therefore remain above low-water while respecting high-water.
Eviction stops on any storage/unlink error, including unknown commit outcomes;
recovery distinguishes rolled-back metadata from committed deletion.

This is a logical content budget, not a filesystem quota. Database/WAL size,
terminal task records, unrelated account directories, adapter filesystem
overhead and external writes beyond a declared staging size are not covered.
Physical disk exhaustion still propagates as an IO failure. No prepared upload
is automatically evicted, regardless of whether its task is terminal.

Tests cover shared source/download admission, idempotent reservations, protected
and pinned preservation, low-water target, direct Prepare bypass prevention,
and eviction rollback/lost-ACK recovery. Real upload/download MLS tests pass
under the unified policy.


## Tombstone reconciliation and cleanup

Sync now persists deletion even for an MLS sequence processed earlier. Skip
writes an encrypted deleted Message and sequence advancement in one existing
Storage transaction; it never rewinds the sequence or touches MLS engine state.
Public View hides content/attachments. Protected application/binding data stays
available internally for idempotent cleanup and accepted-PendingSend recovery.

With the account Media policy installed, Sync evicts all cache entries identified
by the deleted message's saved binding. This explicit removal overrides pins.
The uploaded preparation spool is not a receive-cache entry and remains
protected under its separate publication ownership.

Cleanup happens after the tombstone commit, not inside the MLS transaction.
An IO failure is returned; the existing full-feed Sync revisits the tombstone
and retries idempotently after restart. If the cache policy was absent, installing
it and syncing again completes cleanup. This relies on current full-feed
behavior, not a new event queue. A future incremental-feed implementation must
preserve a durable cleanup/checkpoint mechanism before discarding old events.

Real-server tests delete an already-received cached attachment with action 933,
persist the tombstone before cache cleanup, restart, and prove that pinned bytes
are removed, plaintext export fails, repeated Sync succeeds and sequence does
not rewind. Unit tests prove rollback of sequence advancement when tombstone
storage fails. Offline devices still cannot know a deletion before sync.

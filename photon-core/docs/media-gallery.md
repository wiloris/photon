# Local media gallery

Action 889 (`LOCAL_MEDIA_GALLERY_PAGE`), version 1: `conversation_id`,
optional opaque `cursor`, `limit` (1–100, default 50). Offline, account scoped.
Response: `entries`, `next`, `indexing`, `history_scope: "local_device"`.
Each entry contains `mls_seq`, zero-based `ordinal`, logical attachment ID,
category, name, MIME and ordered representation IDs; no keys or descriptors.
Only authenticated messages with matching binding enter the projection.

The encrypted message store is authoritative. Its mutation revision is updated
in the same transaction as each changed message. Replacing an existing message
(or inserting below the known high sequence) also advances the rebuild generation.
Appending messages extends the checkpoint without rescanning old history.
Gallery rows and checkpoint are encrypted with the account media state key.
A page performs at most 100 message projections or 100 obsolete-row deletions;
projection and checkpoint commit atomically with the source snapshot. No network
or filesystem IO occurs in that transaction. After a tombstone, stale rows are
never returned, even while bounded cleanup/rebuild is incomplete.

Cursors are authenticated, account/conversation scoped, revision bound, and use
`(mls_seq, attachment ordinal)` keyset ordering. A message change invalidates
older cursors (`media_gallery_cursor_invalid`); restart from an empty cursor.
While `indexing` is true, repeat with `next` if supplied, otherwise retain the
last cursor (or start without one). An empty page does not assert complete
conversation history: only locally decryptable messages are indexed. Indexing
is driven by page calls and survives restart. The projection is disposable:
deleting its rows and checkpoint permits a full rebuild from messages.

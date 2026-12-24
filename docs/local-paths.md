# Local Unicode paths

Clients compose local paths to NFC at the wire boundary, preserving case. Structural
validation runs after composition and does not repair separators, traversal or absolute
paths. Server validation and the wire schema are unchanged.

Filesystem paths retain their enumerated spelling. Existing parents are resolved component
by component; missing components use NFC. Hosts can implement `listChildren` to recheck
only the affected ancestors. Hosts without that port use a complete inventory as a safe
fallback. Enumeration must retain normalization twins, including empty directories and
file/directory aliases. Existing host containment and write guards still apply.

## Optional trusted indexed path lookup

Hosts with `listChildren` may add this capability to their `FileSystem` (all paths
are vault relative):

```ts
readonly trustedPathCandidates?: {
  lookup(directory: string, name: string): Promise<Array<{
    path: string
    kind: 'file' | 'directory'
    identity?: string
  }> | undefined>
  lstat(path: string): Promise<{
    kind: 'file' | 'directory' | 'symlink' | 'other'
    identity?: string
  } | null>
}
```

`directory` is the exact physical parent spelling (`''` means root). `name` is one
NFC path component. Return every immediate child whose name has the same protocol
`caseKey` as `name`, including case and canonical aliases and file/directory twins.
Each returned `path` is the exact full physical spelling, not just the basename.
Directory identities, when available, must be comparable with the `lstat` identity.
An empty array means indexed absence. Return `undefined` for hidden/unindexed
parents or whenever the host cannot answer from its trusted index. Core then uses
`listChildren` for that component. Hosts without `listChildren` continue to use the
existing full inventory fallback and do not use this capability. Errors remain
errors; they do not mean absence.

This is an explicit owner trust choice: lookup reflects the current **host index**,
not necessarily the current disk. A host write not yet indexed is the accepted gap,
just as indexed file rows with matching size/mtime/ctime are trusted under
`trustedIndexIdentities`. A watcher notification is not required to reach core
before an index update becomes visible to the next lookup. Core does not retain
lookup answers across calls. Hosts should maintain per-directory canonical/case
maps on entry create/rename/remove; child content changes do not change membership
and need not rebuild those maps. Lookup must avoid sibling enumeration and content
reads to provide work independent of folder width.

`lstat` is a separate cheap, fresh disk probe. It must enforce vault containment,
inspect without following symlinks, report a missing path as `null`, and report the
live kind and identity independently of the trusted index. Core probes directory
components and refuses a missing/replaced/non-directory ancestor, including a
symlink hidden behind a stale index. An indexed identity must still equal the live
identity. Existing conditional mutation and containment checks remain required;
this lookup does not authorize a write after a later ancestor change.

Migration is additive: implement both methods in the capability object to opt in.
Existing hosts, persisted state, server versions, and wire formats need no changes.
Hosts that omit the capability retain the existing enumeration behavior. A host
may initially return `undefined` for some directories and enable indexed lookup
only for the directories its index covers. The plugin must implement this port
on the filesystem adapter supplied to core to gain the indexed path benefit.

The `v2-directories` metadata document now writes `schemaVersion: 2`. Directory `path`
remains the server NFC path; `localPath` records the physical spelling. Successful old
records are refreshed by directory identity without resetting their IDs or cursor.
An occupied, unambiguous NFC directory path retains its wire identity even when the
host replaces its inode; the ledger rebinds the local identity without a wire operation.
Local identity is rename evidence only when the canonical source path is absent.
Pending requests retain their exact operation and key, with separate `localPath`
provenance. Uncertain requests replay unchanged; definitive path rejection retires an
old raw-NFD intent before a new request gets a new key. Unknown schema versions and
malformed documents fail without replacing the original document.
An uncertain pending recursive deletion is held with a review error if its canonical
directory is occupied again; its original operation and key remain intact.

Removals now retain `{ localPath, identity, path }`. Cleanup is empty-only and refuses
a replacement identity or ambiguous path. Legacy removal strings lack identity evidence
and remain held in the document for review. Blocked incoming directory items are retained
in `incoming` and retried on later cycles. An old client cannot read this additive strict
schema: downgrading a vault after the upgrade is unsupported. Preserve the document;
never delete it to make an older client start.

`normalization-collisions` stores file winners and losing physical spellings.
`normalization-directory-collisions` stores directory aliases and any trusted physical
winner. A former loser cannot inherit a vanished winner's canonical identity after restart.
Removing all aliases, retaining only the original winner, or renaming the loser to a
distinct wire path resolves the hold. Untracked directory pairs resolve when only one
physical directory remains. Collision metadata is schema-checked and contains no bytes.
Status scans read this evidence without writing while a daemon holds the vault lock.

Local state rekeys run transactionally before replay or pull. File IDs, version IDs and
wire paths remain unchanged. Pending pull intents retain exact physical paths and base
evidence; automatic rekeying skips them. A normalization change during a pending pull
therefore requires the existing recovery proof or manual review, never hash equality alone.

CLI runs with collisions say `sync: partial`; plain status identifies both spellings and
code points. `status --json` returns collision records and reasons. Linux CI requires a
successful real-twin capability probe through `ABELE_REQUIRE_NORMALIZATION_SENSITIVE=1`.
macOS tests probe the filesystem and skip real-twin cases when aliases cannot coexist;
normalization-sensitive memory tests still run.

## Names the wire refuses

A name with a space before it, a backslash or control character in it, or more bytes than
allowed is never sent. When a synced file or folder is renamed to one, the server keeps it under
its old name: a missing file is held while a file under such a name has the same bytes, or the
same path but for what is refused. Each scan decides again and stores no decision; only the digest
of a file is kept, so nothing is read again while it is unchanged, after a restart either. A file
edited and renamed to an otherwise different name is a delete, which history can undo.

A kept digest may hold an operation back but never sends one: just before a delete or a move goes
to the server, every file whose digest decided it is read again, and one that cannot be read holds
it. While nothing is to be sent, a file replaced by another of the same size and times may go
unnoticed.

The names are in `SyncReport.unsyncable` and, as `scan` rows, in `EngineStatus.waitingFiles`; the
CLI prints them as `misnamed`. Hidden names are left out of the vault as before.

# Core v2 engine binding

The plugin can bind a token connection to the retained production `SyncEngine`
using `V2EngineClient` from `@abele/sync-core`. Root, folder and group connections use the
same transport, scanner, pull/push pipeline, file journal, staging store and
recovery guards. No v1 request is made by this adapter.

## Construct one engine per connection

```ts
import { AccessClient, V2EngineClient, SyncEngine, selectiveDefaults } from '@abele/sync-core'

const access = AccessClient.fromToken(encodedToken, { fetch: hostFetch })
const connection = await access.connection()
// Surface scope_updating/scope_unavailable as connection state, not an empty scope.
if (connection.status !== 'active') throw new Error(connection.status)

const client = new V2EngineClient(encodedToken, {
  fetch: hostFetch,
  WebSocket: hostWebSocket,
})

// Called only after durable capture; it can repeat after interruption.
// Return false to keep the obligation pending and retry with backoff.
client.onRemoval = async (serverFileId, path) => {
  await retainSharedCopy(serverFileId, path) // idempotent host operation
  return true
}

const engine = new SyncEngine({
  client,
  fs: connectionFileSystem,
  state: connectionStateStore,
  selective: selectiveDefaults(),
  stillHeld: () => hostOwnsThisConnection(),
  // Use the host's existing immutable code/settings review gate.
  defer: (path) => hostStagesExecutableOrSettings(path),
  onSync: (report) => updateConnectionReport(report),
  onFail: (error, kind) => updateConnectionError(error, kind),
})

const unsubscribeStatus = engine.onStatus(updateConnectionStatus)
engine.start()
// Or await engine.sync() for an explicit bounded cycle.

// Before replacing the engine or closing its ledger:
await engine.stop()
unsubscribeStatus()
```

`hostFetch`, `hostWebSocket`, filesystem, state store and host callbacks are ports,
not globals imported by core. The adapter accepts the same HTTP options as
`AccessClient` except `baseUrl` and raw `token`: the encoded token supplies those.
Do not hand it a login/device token or translate a token into a legacy grant.

Keep separate durable ledgers, journals and metadata for each local connection
ID. All engines may use the same host filesystem, but the host still owns
cross-connection path serialization. A successful fast connection must never
acknowledge another connection's unsent bytes. The acceptance fixture exercises
separate ledgers on one filesystem per device; it does not replace the plugin's
path coordinator or claim simultaneous live-host verification.

### Peer publications

Overlapping connections can supply `EngineOptions.peerPublications`. Lookups use
either a physical path in the calling engine or a server file ID. Limit the
results to the same server and vault and translate both the physical and wire
paths into the caller’s scope. The publication carries the installed version,
its feed sequence, server restore generation, and a revision that changes with
publication ownership or evidence.

A published result identifies the file actually installed at that path. Its
entry is the original baseline and its observed stamp identifies the current
file. Only return a different observed stamp if you can establish that the
current file is a subsequent edit of the same placement. Equal bytes by
themselves cannot establish ownership. Where stable file identity is available, compare it in addition to the stamp.
On a host without file identity, use the ready host index. Matching size and
mtime preserve the verified baseline, a differing stamp is an edit against
the published identity, and a missing path is reported with a null observed stamp. The core retains
the published baseline to classify the subsequent local deletion. A replacement
with the same size and mtime is accepted as the original. Return
`unavailable` until the index is ready. This comparison needs no content read. A removed result records a
completed deletion of the identity.

The publishing connection’s completed installations and deletions must remain
readable after restart, even before that connection starts. Use
`peerPublications.record(tx, publication)` to write the publication and its
path index in the same transaction as the file ledger, while normal pull
receipts are still available. Keep the exact version, feed sequence, generation,
paths and durable filesystem ownership evidence for an installation. Keep
the former paths, identity, version and sequence for a removal, even after
the file ledger row is gone. Retain records until overlapping ledgers have caught
up or a newer publication supersedes them. The post-commit `onApplied`
notification is independent of this record.

Read outstanding pull-write intents, removal decisions and push journals
when recovering the ledger after restart. Hosts using turns serve settled
publications and return `unavailable` for unreadable ledgers or an index
that is still loading. Without turns, unresolved effects and ambiguous
ownership also return `unavailable`. Return `none` after a successful lookup
with no applicable evidence. Keep unavailable results scoped to affected files.
Lookups can run inside conditional filesystem effects. They must be read-only
and complete without acquiring placement locks or waiting on another engine.

During recovery, a buffered create with an empty target and a negative
installation check can retire its private intent before consulting peers.
A verified peer placement can supersede an unwritten buffered download
at that target. The consumer rechecks the publication revision in the
ledger transaction. A matching peer tombstone can acknowledge a scope
departure that needs no host callback. The acknowledgement checks the
tombstone again inside its transaction and leaves the physical path alone.

Hosts can share `peerEffectQueue()` as the `withEffectTurn` port for
overlapping engines on the same server and vault. The queue is FIFO.
Cancellation removes a waiter's right to run. Once a callback starts, it
holds the turn until it settles, including on failure or cancellation.
Pass the same function to all overlapping engines, including its
`recover` method. The method queues each starting engine's recovery, then
holds its caller at the barrier until the other pending recoveries have
finished. A custom turn without a `recover` method shares the core barrier
when each engine receives the same function. An engine admitted after
startup recovers under the same queue.

An effect turn covers the authority check, durable intent, physical effect
and ledger publication. A fresh streaming pull downloads and seals a
private stage before requesting a turn. The ledger records only the stage
ID while it is private. Recovery can discard that stage, and peer lookup
ignores it. One transaction exchanges the private marker for a pull intent.
Removal, departure and conflict-copy operations use turns for their
physical effects. Buffered pulls finish preparing the incoming bytes before
acquiring the turn. Push authorization saves the exact
attempted journal before releasing the turn and issuing its server request.
Verdict content is prepared before the engine takes a turn for each
filesystem update and its ledger acknowledgement.

A host should publish a sealed stage with a bounded operation, such as a
rename or a hard link. A host that needs to copy should cap the bytes copied
per installation. The Node host uses a hard link and checks the live
stage's filesystem revision against its sealed revision. Verification of a
displaced victim and recovery of a reopened stage can still reread local bytes.

Each recovery releases the queue before waiting at the startup barrier.
Recovery helpers use a peer port without turn acquisition because their
caller already holds the turn. An ordinary pull waits for its local
settlement order before taking a turn. Inside the turn, peer lookups read
published evidence without acquiring another turn or waiting on a peer.
Two or three callers therefore have the same ordering: a queued callback
waits only for callbacks ahead of it, which can finish independently of
the callers behind them.

If several changes permute occupied paths, a connection with the old ledger
checks the peer publications for the whole group, including any member that
was removed or whose path was reused. It reassigns the rows in a single
transaction after rechecking the evidence. A member without proof holds the
group until a later pull can verify it. This adoption leaves the files in
place. Later changes act on the proven placement. When a connection is the
first to receive a move cycle, it keeps the page's full history while planning
how to vacate temporary names. The latest versions still determine the final
contents, whether the edits occur before, during, or after the moves.
Recovery can settle an interrupted buffered rename when its intent binds the
source object and the destination still contains that object with verified
bytes. Without this evidence, the interrupted move remains a recovery
obligation and the affected paths wait.
The consuming state store needs durable metadata to record the adopted versions
alongside the reassigned ledger entries before the feed cursor advances.

The host contract is:

1. Keep a separate durable ledger for each connection.
2. Scope records by server, vault, restore generation, and file ID.
3. Translate physical and wire paths to the consuming connection's scope.
4. Write publication rows and path indexes using the supplied settlement transaction.
5. Store the exact installed entry, version sequence, and verified filesystem ownership.
6. Copy ownership evidence before installation receipts or stages are retired.
7. Store tombstones with former paths, identity, version, and sequence. A tombstone
   does not retire the path index entry of a replacement file.
8. Expose records after commit and tolerate callback replay after rollback.
9. Rebuild indexes and recover unresolved effects before allowing ordinary work.
   Keep records until they are safely superseded or consumed.
10. Return `unavailable` while a ledger or index cannot be read and `none` when a lookup finds no applicable evidence.
    Lookups are read-only and do not take placement locks.

The current physical owner remains relevant after the consumer advances its feed
cursor. Manifest-confirmed removals and scope departures use a synthetic version
with their observed sequence fence. A peer-aware engine leaves shared orphan
stages for host cleanup when its ledger cannot establish exclusive ownership.
It also holds a replacement when the displaced identity has no settled
departure, and waits for a conflict copy's own feed event when the push verdict
only carries the original head's sequence.
A peer-aware removal capture also waits when the host cannot bind the
conditional effect to the selected filesystem object.

## Filesystem and state ports

Startup inventory uses cooperative task checkpoints, including cached scope,
scanner and reconciliation loops: at most 256 paths or approximately 8 ms per
checkpoint. Hosts may supply `EngineOptions.yieldTask` (also available on scan
options); it must yield a host task, not just resolve a promise. The default uses
posted `MessageChannel` tasks, closing both ports after each checkpoint, with
`setTimeout(0)` only on hosts without that capability. This avoids accumulating
browser nested-timer delays across cached passes. Cancellation is checked after yielding and before new effects;
an issued scheduler task is awaited before cancellation returns. This changes
neither path order nor transfer concurrency. Cached content fingerprints remain
valid inputs; yielding does not request extra content reads.

Small local sources used for direct incoming placement are read into the bounded
publication buffer once. That same buffer is hashed, and the opened source is
validated before closing. Large streaming copies retain their verification path.

`PullOptions.placementConcurrency` (also exposed on `EngineOptions`) bounds
independent filesystem preparations to 1–32; the default is 1. It applies to
ordinary pulls and staged approval, independently of download concurrency.
Moves are conservative single-participant waves. Equal/ancestor paths,
case/Unicode aliases, host path keys and shared file identities cannot prepare
in the same wave. Per-attempt results merge in manifest order: ledger publication,
applied callbacks and cursor progress cannot overtake an unresolved earlier take.
Preparation intents may be persisted ahead of settlement so interrupted writes
remain recoverable. State mutations are serialized around isolated transactions.
Transaction adaptation runs inside that serialization lane against the unqueued
store. Callback writes never queue behind their enclosing transaction. Scoped
handles, legacy callbacks without a handle, and unadvertised root-handle callbacks
retain their existing transaction semantics; legacy hosts still require exclusive
root access for the callback. Nested legacy work uses a revocable view, while
unrelated root mutations wait for the transaction and resolve their method at
execution time rather than capturing a temporary transaction handle.

Hosts may coalesce concurrent directory durability requests behind their existing
ports. Every mutation must await a barrier that started after that mutation;
joining an already-running barrier alone is insufficient. File barriers and the
conditional publication protocol are unchanged. Cancellation stops admission,
aborts active transfers and drains admitted filesystem work and settlement before
returning. A cancelled participant emits no applied callback. Failure releases
all waiters and retains pending installation evidence for restart. No operation
waits for a fixed number of participants.
The default serial mode retains its existing pause checkpoint guarantee: its
single already-issued successful file finishes ledger settlement while draining,
without a post-cancellation callback. Concurrent cancelled attempts retain their
intents for recovery instead of advancing acknowledgement past unresolved work.

File mutation ports follow the [exclusive/checked host contract](#filesystem-host-contract).
A checked host may implement conditional effects without object identity, but
must document the final-check-to-mutation gap and return false from installation
proof ports.

The existing `FileSystem` file methods remain unchanged. Token connections also
need directory ports:

- `listDirectories()` yields `{path, identity, mtime}` for real directories,
  excluding engine-owned folders and symlinks. `identity` is stable across a
  local rename; it is not a server ID or read authority. Inodes can be recycled:
  equality is only a candidate, never sufficient evidence for a move. Corroborate
  a missing directory's candidate with a known descendant's relative path and
  verified content. An occupied destination remains a separate remote identity,
  including POSIX replacement of an empty directory; hold rather than recursively
  deleting the source or merging identities. A populated candidate without
  corroboration is ambiguous. A durable, visible refusal protects both the old
  subtree and every candidate subtree: file and directory scans emit no creates,
  moves or deletes within either side. Candidates cannot acquire fresh identities
  while held. Save both candidate paths and their observed object identities so
  inode replacement or another rename cannot silently release a held subtree.
  If object/path hints disappear, surviving relative child paths nominate plausible
  replacement candidates too; only verified content can authorize their move.
  A disappearing hint alone is not proof that the user deleted the subtree.
  Replacing a resolved hold with its move journal is one durable publication.
  Every directory scan re-evaluates these evidence holds, independently
  of explicit retries for server refusals. Restoring a known child's bytes can
  therefore resolve a hold into a move; passage of time cannot authorize deletion.
  Empty directories have no tracked children to endanger: a unique rename,
  including a case-only rename, moves the identity when the server subtree is
  empty too. Otherwise only an atomic delete-empty followed by creation is safe;
  recursive deletion is never a substitute for an empty-directory check.

A pending pull stage is the sole publication authority for its saved intent: do
not replace it with a buffered write or equal-content adoption when streaming
ports are unavailable. On a resumed move, an existing source can be a recreated
local file even if hash, size and mtime match. Moving it requires a durable
`sourceIdentity` saved before transfer and enforced by the host's conditional
capture. `fileIdentity` is an optional paired capability: a host exposing it must
enforce `expected.identity` on the captured file, including recovery cleanup.
The Node host uses device, inode and nanosecond birth time (never inode alone);
hosts without this capability hold a resumed distinct-path source. Old intents
without identity remain held when the source exists, including case-only moves
on case-sensitive hosts. Case folding alone cannot prove physical aliasing and
does not exempt a move from this check. This preserves bytes and intent rather than assigning the recreated file to the remote move.

Verified refused stages belong to their exact pending decision. Replacing or
dropping a deferred decision (including exclusion, explicit discard and host
connection teardown) must use the shared filesystem-aware retirement transition.
It writes retirement markers and removes or replaces exact deferred decisions
in one metadata transaction, then discards owned bytes. StagedChanges publishes
its final replacement document through this transition; a version still owned
by that final document keeps its stage. Pull-side exclusion and newer remote heads
use the same transition, even if the next staging tidy never runs. Cleanup alone can only finish
an already-published retirement; it cannot discard an unresolved held stage. Byte-limit eviction
only retires the cached stage; its unresolved decision remains retryable. Metadata-only callers cannot abandon held bytes. An interrupted decision
retirement retries idempotent cleanup; it never reinstalls the retired version.
On restart, a ledger entry already recording the exact installation takes
precedence over `heldOrder`: recovery cleans the resolved stage or its dangling
id before considering whether an unresolved refusal should remain retained.

- `mkdir(path)` preserves existing content and refuses file/symlink obstacles.
- `moveDirectory(from, to)` preserves local directory identity and contents,
  refusing an occupied target. It is used for remote directory moves where safe.
- `removeDirectory(path)` removes only an empty directory. Never implement this
  as recursive deletion: untracked/local work must produce an obstacle, not loss.

The Node adapter implements these ports. Construct it with
`preserveEmptyDirectories: true`; file removal must not prune explicitly synced
empty folders. The plugin must supply equivalent adapter methods.

`StateStore.getMeta` and `setMeta` are mandatory for token connections. Core owns
`v2-directories` (validated directory identities, pending idempotent operation,
and deferred empty-folder cleanup) and `v2-departures` (scope departures that
must not be republished), `v2-authored-departures` (protecting an author's retained
local note across uncertain group-departure responses), and `v2-local-group-links`
(stable connection-local link bindings across rename/restart). Do not share or
mutate these documents from another connection. The ordinary file journal/checkpoint remains the retained engine's
journal/checkpoint. Missing metadata methods fail explicitly.

Directory commits are journaled before HTTP. An uncertain response is replayed
with the same key and body; explicit stale-base replies allow a feed refresh.
`v2-directory-origin` names the ledger that filed the operation, so an answer lost
while other devices went on is asked for again before the next pull.
A folder deleted here is never sent as a recursive delete. Its known files go as
ordinary deletes naming the versions this device had, then the folders inside it
and the folder itself go with `empty_only`. What another device edited or added
meanwhile therefore stays, and the folder it lies in is put back here. The mass-delete
guard does not judge the deletes of a deleted folder's files, except those already held.
`v2-directory-leaving` records which folders are on their way out, so a run cut off
between two commits is not taken for a restored profile.

Remote directory effects can still occur while decoding scoped
pages, so the adapter declares `readEffects`. Engine stop drains these calls
before the host may close the ledger. Filesystem/state effects still use the
host's ownership/recovery guards.

## Conflict copies whose answer was lost

The server keeps an edit it cannot merge as a conflict copy, once. When the answer is lost and
the copy is changed or deleted before the edit is sent again, it refuses the edit with
`conflict_outcome_unavailable` (`not_found` from a server that does not know the code), and
would do so for ever. The first refusal is reported and changes nothing, since a copy still on
its way may settle the file. At the second one the engine keeps the local text in a visible
copy named after its digest and takes the vault's head; a file with no history here is itself
renamed to that copy. Text typed since is sent as usual. Where no copy may be written, or the
host stages the path, the refusal stands and is reported.

Where the head is more than this device syncs, the file with its history is what becomes the
copy. That move is put on record before it is made (`conflict-copy-move:<file id>`), and while
the record stands neither of its two names is pulled over, scanned, paired as a rename, deleted
or pushed; every other file goes on syncing. Only the disk ends it: it shows the copy, and the
old entry is let go, or it shows the original, which keeps its entry. A disk that does not
answer, or shows the file at neither name, ends nothing: both names are listed among the waiting
files, and each sync looks again.

Somebody may remove or rename the copy by hand before that, and then neither name comes back. The
move is given up when two syncs in a row begin with the folder of each name listed and neither
name in it, once the engine has been started again or ten minutes have passed since the move was
filed. No delete is sent: the entry is dropped, and the vault's version comes as for a file this
device does not have. A folder that cannot be listed does not count, nor does one that is gone
itself while the nearest folder above it is empty, as its volume may be away. A host without
`listChildren` cannot show any of this and goes on waiting.

## Scope, removals and deletion

`prepare()` is called by the engine, not by the plugin. It validates current token
authority and installs the guarded filesystem/state ports. A renamed folder
selector uses the server's current path, not the encoded display hint.

Folder scanning is limited to that selector. `.obsidian` is excluded through a
partial folder connection. Scope departures are not represented as file deletes:

- An installed `onRemoval` hook is an idempotent host side effect. True acknowledges
  that the host has retained what it needs: local bytes remain and core retires its
  own baseline only under the ordinary source/physical-owner and hold gates.
- False leaves the exact versionless obligation pending with bounded retry backoff.
  The callback is not a lock or a covering-connection revision capability.
- Without a hook, unchanged shared bytes are removed conditionally. Authored
  departures retain their copy. Local edits and protected sources remain pending.
- Content returning to scope clears the departure mark and is pulled normally.
- A real delete goes through the retained puller and reaches other root/covering
  connections as an ordinary local deletion.

Versionless removals are decoded as metadata. The pull dispatcher captures their
connection, generation, cursor, kind, file identity and original source before
calling the host. Resolution, ledger retirement and the applied cursor share the
settlement transaction. A later authoritative content event can supersede a
departure with a durable reference; a changed baseline alone cannot. Completed
delivery records deduplicate replay. A fixed-depth radix index finds the oldest
unresolved sequence without queue enumeration; each dispatch pass admits at most
1,000 departures. Per-path membership overrides retain legacy-array reads without
rewriting those arrays for every item. Lifecycle safety sees both pending records
and their index. Directory content/tombstone decoding and the remaining A7 writer
inventory are not yet fully routed through this service.

- Revocation/unavailable scope fails connection validation and never deletes local
  files merely because authority ended.

Group scanning uses only bounded `groups` frontmatter, including reverse-reachable
nested groups and cycles. Unrelated, ambiguous, unresolved and foreign links do
not grant eligibility or change the note bytes. Stable server group IDs and
persisted local bindings follow root renames. Removing a group is a scope
departure, not a global deletion; deleting the root stops the connection.

Attachments are tracked-only through groups until explicit publication. A body
link, Canvas edit, background index or file received through another connection
never publishes a private file. After its durable connection/file-bound consent
is accepted, the host may call:

```ts
await client.publishGroupAsset(path, actualBytes, originalMtime, durableIdempotencyKey)
```

The method uploads actual bytes through this token, then calls `/v2/group-assets`.
Retry with the same key/body after uncertainty. Do not invoke it from background
indexing, and never supply an external-file placeholder as `actualBytes`. A known
private server path/SHA/file ID alone grants no publication authority.

Content downloads name an authorized file and version. There is no digest-only
read endpoint. Uploads establish the current token's entitlement; another token's
pending upload is not consumed. The existing hash checker validates downloaded
bytes before placement. Multipart uploads use the v2 upload endpoints and retain
the server's part/retry contract.

## Management and engine calls

Use `AccessClient` for `connection()`, `issue({scope, label})`, `tokens()` and
`revoke(tokenId)`. `V2EngineClient` is the file engine transport, not a second
connection registry. Token paste/QR uses exactly the same encoded token.

Keep existing `SyncEngine` calls: `sync`, `rescan`, `start`, `stop`, `pause`,
`resume`, `onStatus`, `heldDeletes`, `decideDeletes`, `deferred`, `applyDeferred`
and `keepLocal`. Their existing review/version and recovery requirements apply.

## History and external verification

`versions`, `trash`, `restore`, `restoreDeleted`, and `restoreDeletedMany` use v2
routes only. History is filtered by version-time visibility **before pagination**,
with current authority rechecked. Explicit visible historical bytes can be read
while a file is in trash; the delete head itself has no content. Departures,
earlier-private versions, revoked tokens and unavailable selectors cannot grant
history/restore access. Bulk restore chooses live trash entries under the write
lock and replays deterministically with its original idempotency identity.

`externalFilesCapabilities`, `head`, and `verifyExternalFile` use the token v2
extension. Verification requires the exact live file/version/path/SHA/size,
authenticated decrypted bytes and real plaintext length, a retained blob reference,
and final authority/head checks under the scope write lock. Cached success or a
historical version is not eviction authority. The response is `no-store`. The
host still owns local-generation, pending-forwarding and eviction fences.

## Current host boundaries

- Production core no longer exports `SyncClient`/`VaultClient`, scoped adapters,
  owner-publication hooks or personal-note publication callbacks. Independent
  retained-engine tests use a test-only HTTP client under `tests/legacy/`.
  The CLI connects by encoded token and uses `V2EngineClient`; retained CLI
  fixtures are ported to the real v2 server. No v1 fallback is served.
- Full immutable executable review, including scope departures, overlapping
  connection races, group asset consent and physical Mac/iPhone evidence remain
  unverified. The example uses the existing host review gate; it is not proof
  that every incoming executable operation is covered.

## Verified synthetic evidence

`packages/core/tests/acceptance/` uses real HTTP, durable SQLite, two independent
servers, three devices and separate filesystems with production engines:

- `engineV2.test.ts`: create/edit forwarding, device restart, identical bytes,
  then extra idle cycles with unchanged versions, pending uploads and divergences.
- `directoriesV2.test.ts`: empty folders, stable local rename identities,
  descendant file moves, deletion and further idle cycles.
- `removalV2.test.ts`: partial-folder placement/departure/re-entry, inaccessible
  private destination, revocation preserving bytes, lost file/directory commit
  responses and server/device restart with journal replay.
- `stopV2.test.ts`: delayed scoped page effects drain before ledger shutdown.
- `groupsV2.test.ts`: nested local-note eligibility, foreign frontmatter retention,
  two-server/three-device forwarding, root rename/restart, departure/re-entry,
  idle quiescence and unavailable-root byte preservation.
- `serverGroups.ts` and `serverExternal.ts`: numbered group/publication and
  external-verification server facets. Server integration additionally tests
  private history, trash restore, indexed paging, inherited boundaries,
  corrupt/missing bytes, size ceilings and concurrent authority changes.

These are automated core/server observations, not live Obsidian or phone evidence.

## Filesystem host contract

Core supports two implementations of `FileSystem.conditionalFile`. The host
chooses the implementation behind the existing port.

File removals use an owned private capture. Hosts advertising `conditionalCapture`
accept a removal with `retainAt`: transfer the verified victim to that exclusive
private destination, never unlink it. Hosts without this capability use the
conditional move primitive. The logical removal and its retained bytes have one owner.
The exact removal decision commits with its ledger transition; an asynchronous
authorization callback alone never grants reclamation authority. Older hosts
without object identity use the same lifecycle, rather than accumulating anonymous
retention copies. Native Node removal also uses this protocol; its low-level
primitive only acknowledges expected absence.

The local summary owns committed captures for at least 24 hours, reclaims verified
authorized bytes at seven days or oldest-first over the configurable 1 GiB cap,
and never deletes unique conflict bytes. Restore those exclusively or publish a
visible conflict copy. D-163 accepts descriptors held beyond final reclamation.
Installation/stage retirement acknowledges displaced publication victims only
after the owning decision commits. See [removal safety](removal-safety.md) for
recovery, metadata-only enumeration and connection handover.

Successful pull placement transfers stage/receipt cleanup into `pull-cleanup:*`
records in the same transaction as its ledger update. `pull-cleanup-head` links
these owners, including on stores without metadata enumeration. Buffered pulls
and streaming pulls under a turn clear their installation intents in that
transaction. Streaming pulls without a turn keep a retirement alias until the
cleanup batch. A legacy held installation keeps its decision order until
retirement. Cleanup owners carry no authority to install again.
Byte cleanup waits for the outer commit acknowledgement, or for root recovery to
reload the committed owner. Direct pull replay acknowledges the saved cleanup
chain in a transaction before disposal, and defers disposal if an outer transaction
has not acknowledged it. Completed owners retire in one batch per pull.
Connection retirement must preserve this chain until cleanup drains; it must not
drop these records merely because no installation intent remains. Cancellation
defers cleanup while still acknowledging already-issued file placements.

1. **Exclusive or checked conditional effects.** Exclusive hosts compare the
   displaced regular file at the mutation boundary and publish into an exclusive
   destination. Checked hosts compare fresh SHA-256 and size against the expected
   base, record size and mtime, drain pending host saves, and stat again immediately
   before mutation. Changed stamps, content mismatches, non-file occupants and
   occupied create/move destinations return `false`, a retryable local-change
   refusal. Operational failures throw. Creates require an absence check and the
   host's create-if-absent API; moves refuse occupied destinations. Already-absent
   removals may succeed after the pending-write barrier and a second absence check.
   Checked success is a content/stamp decision, **not atomic exclusion of an edit
   after the last check**. Buffered writes use the host's indexed file API when
   available, with the raw adapter reserved for unindexed replacements.

2. **Durable capture and conservative restoration.** Persist the operation's
   intent before capture. Preserve displaced bytes in durable quarantine before
   destructive publication. On mismatch restore without overwriting another
   occupant, retaining a visible conflict copy if necessary. Persist restoration
   progress so interruption can be recovered idempotently. Transfer verified victims
   into owned retention after successful publication; retire restored quarantine
   records once the public restoration is durable. Retain uncertain evidence. Exclusive hosts fence capture
   against directories and symlinks at the operation boundary and distinguish
   allocation sentinels by identity. Checked hosts inspect path type before capture,
   use no allocation sentinel, and preserve unexpected captured occupants during
   recovery. They cannot claim an atomic type/identity fence after their last stat.
   Missing semantics in either tier fail closed. Lack of object identity alone does
   not disable a host implementing the checked tier.

3. **Installation proof is separate from successful publication.** Only an
   exclusive host with durable object/content proof can return `true` from
   `installedFile` or `AtomicStage.installed`. Checked hosts always return `false`.
   This is supported conservative behavior, not an unsupported write strategy.
   Matching bytes, a persisted intent and a sealed stage do not prove that this
   operation installed the file. Core preserves or reconciles an uncertain pending
   effect without promoting equality into identity, and never blindly replays a
   write over later local edits.

   A source-authority hold may encounter a complete private stage that the host
   cannot seal because bounded verification is unavailable. A seal conflict keeps
   that stage and its exact intent unchanged and returns held; it does not authenticate
   bytes by stat or enroll unverified evidence in verified-stage eviction. Explicit
   pending-write recovery still reports `recovery-required` for that evidence.

The host must document its tier and the checked tier's final-check-to-mutation
gap. Desktop hosts with native identity support can continue to use the exclusive
tier. Host-side coordination must still serialize the host's own pending writes;
neither tier grants authority to ignore local edits or bypass core review gates.

## Physical-name authority

`FileSystem.pathKey(path)` reports the volume's collision key, including parent
components: exact names, NFC for normalization-only hosts, or protocol `caseKey`
for hosts folding case and Unicode. It must agree with host collision checks and
stay stable for the adapter's lifetime. Inodes and content hashes are not name
keys; independent hard-link names remain distinct.

Preflight, adoption, receipt replay, approval settlement and ledger publication
look up destination ownership through this key. An exact row cannot hide another
identity under an alias. Optional `StateStore.pathCandidates(path, key)` returns all
rows with equal supplied host keys; it must not prefilter by a narrower protocol
fold. Core checks the key again. Transaction
handles must include pending puts/deletes. Memory and SQLite provide indexes;
legacy stores fall back to `all()` and should implement the index for large vaults.

Without a host key, core conservatively folds case and Unicode and holds foreign
aliases rather than evicting them. Node uses this conservative default because
platform alone cannot determine volume rules; a verified volume policy can be
provided through `NodeFileSystemOptions.pathKey`. The plugin must report its host
policy and forward this port through wrappers. No persisted-state migration is
needed. Unknown policies can cause extra holds, but cannot authorize replacement
of a differently spelled foreign file.

### Unobservable directory evidence

Directory refusals are enforced at placement effect boundaries, including direct
calls: `PullPlacer.place`, `drop`, `adopt`, `adoptExisting`, `settled`, and the
source-recreation write in `edited`. Occupant eviction also checks the occupant's
names. `PendingPullWrites` guards preparation, settlement, clearing, supersession,
decision retirement and retention/eviction. Pending-write and eviction recovery
preserve held intents. The guard includes current, supplied and recorded source
and destination names; it checks both client refusals and durable evidence.
Decision replacement preserves each refused retirement while saving unrelated
updates and additions. Unchanged held rows do not veto a batch. Retirement returns
the refused identities; staged replacement/drop reports a conflict after saving
permitted changes, so a caller cannot acknowledge a skipped update as successful.
Retirement checks deferred source/destination names even when a current ledger
entry or pending intent exists. A refusal discovered during transaction preparation
aborts that transaction explicitly instead of silently skipping its marker.
`placementEntryHolds.test.ts` enumerates these public effect boundaries and checks
zero effects for durable and client-provided holds; its typed method inventory
requires new public methods to be classified. Read-only probes and the in-memory
bad-hash diagnostic are not placement effects. Scope recheck reports held changes
without deleting their file or ledger baseline.

An unresolved directory hold remains durable until positive evidence resolves it.
Directory departures and queued empty-directory cleanup respect the current
user exclusion predicate independently of connection membership or durable departure
bookkeeping. A known directory tombstone remains a directory event even when an
exclusion prevents its departure; it must never enter plugin file staging.
Directory departure publishes a replay marker (file ID and feed sequence) in
the same document write that removes its installed/incoming record. These markers
outlive physical cleanup and are collected only after the durable pull cursor
has consumed their sequence. This also covers incoming-only directories with no
local removal record. Collection persists with the next directory document write.
Pull/directory gate selections must include `feedTombstones.test.ts` and
`directoryDepartureCleanup.test.ts`, including their restart and exclusion cases.
Also include `twoDevices.test.ts`: its bootstrap and follow-up operation budgets
and manifest/feed request counts guard against unnecessary ownership reads.

An excluded directory stays on disk and is not reported as
departed; its existing ledger/removal evidence remains available if scope widens.
Normalization collisions, scope filtering, or disappearance of the candidate's name,
inode and child spelling never prove deletion. Such a hold cannot emit a recursive
delete. Previous source/candidate barriers remain; when all nomination hints vanish,
untracked possible destinations are held as well. A corroborated move replaces the
hold atomically with its pending operation. Removal can be inferred only on a later
unheld baseline, or through explicit user resolution.

Pull placement and staged approval check directory refusals for the destination,
the tracked source (physical and wire names), and `prev_path`. An unheld destination
does not authorize removal from a held source. Approval retains the staged decision
and reports it held; ordinary pull retains a retryable refusal. Incoming metadata
can still be staged for review before these placement checks.
Pending-write recovery and direct placement use the same refusal gate before
adoption or disk mutation. The durable refusal image is checked even without a
prepared client; its ancestor index is cached only while that exact image remains
unchanged. `recoverPendingPullWrites` returns `{ held }` for blocked rows and
preserves their stage and exact intent without enrolling them in stage eviction.
Clearing the hold allows ordinary exact-version recovery to resume.

Directory scans index canonical paths, object identities, ancestors, tracked children
and relative child names once per inventory. Lookup cost follows path components and
actual candidate relationships rather than every folder times every local path.
Enumeration and index construction yield macrotasks in bounded chunks so a host can
paint and process input while large scans run.

A stable directory scan reuses one metadata image. Large directory documents validate
rows in yielding chunks; repeated cold schema parses must not precede the first host
checkpoint. Incoming work still reloads its updated durable image before planning.

Every scan re-derives directory candidates from current inode, path and relative-child
evidence. Persisted nominations are protective hints, never an exclusive candidate
list. The original path is always eligible for content corroboration. Check all
eligible candidates: exactly one corroborated tree resolves the hold within that
scan, even when unrelated fallback nominations remain. Multiple corroborated trees
remain held. Returning the corroborated tree to its original spelling clears the
hold and refreshes its local identity in one durable save, without a server move.
Plan execution resolves entries by file identity in the current document, because
settling an earlier operation reloads that document. A changed path or version
invalidates the plan; references from the planning snapshot must not receive writes.
A move elsewhere replaces the hold with its durable move journal as before.

User resolution preserves the same safety rule: restore tracked content at the
chosen tree (or move it back), remove competing matching copies, then call
SyncEngine.retryNow() or rescan(). These public actions re-scan directory evidence;
they do not blindly clear an evidence hold. No force-delete/force-adopt API is
implied by retry.

Directory evidence holds block installation and local publication, but incoming
deferred metadata remains reviewable. Stage it before testing placement refusals,
including when replaying an older refusal after deferral is enabled. An approval
that meets the hold remains a deferred decision; it must not be reported as applied
or dropped merely because no bytes were written.
Standalone approval reloads these durable barriers even in a fresh client that has
not run a sync cycle. Loading them is local metadata work, without a server request
or a directory scan over the approval draft.

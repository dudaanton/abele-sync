# Removal safety: capture, decide, retire

Design for the removal review of the 0.3.5 candidate, updated with the manager's
D-152/D-163 decisions. Implementation and verification are recorded in the report.

## Findings

Node already renames a public victim into a private conditional-operation folder.
The remaining problem is that it treats an asynchronous ownership callback as
permission to destroy that capture. Subsequent asynchronous content checks can
outlive that permission. Adding another callback only moves the window.

The core also has a separate compatibility route which moves each removed file
into an unowned retained-removals directory. That route never completes its
resource lifecycle. Successful replay cleanup has the converse problem: its
retirement marker is durable, but without an optional afterCommit callback it
never recognizes that fact and never cleans up.

There are two distinct authorities: ownership of the public ledger row, and
ownership of the captured object. They must be transferred by a durable decision,
not inferred from content equality or from an asynchronous boolean callback.

## One operation owner

Use an immutable operation id and one authoritative decision record in the
connection state store, bound to the exact source ledger tuple. The filesystem
summary joins that id to the source path, expected content, captured object
identity when available, creation time, accounted bytes and phase. Unknown
identity remains unknown; equal bytes do not establish object identity.

Summary phases are prepared, held, committed and restored. A conditional host
journal owns an interrupted rename until it transfers the object to the summary
victim path; it does not grant ledger authority. Neither an orphan journal nor
a matching hash grants deletion permission. The decision and summary are joined
by id, and only the ledger transaction can commit that decision.

The implementation atomically replaces one metadata-only JSON summary of owners;
it does not enumerate retained content during normal startup. This is linear in
the number of retained operations when mutating the summary. Existing conditional
journals handle interrupted capture; old unowned directories receive a one-time
conservative restoration pass before creating the summary. Malformed or foreign
evidence fails closed. Stores without metadata-key enumeration discover pre-summary
claims through their ledger entries, without walking filesystem content.

## Capture and commit protocol

1. Persist prepared ownership before touching the source. Allocate an exclusive
   private directory on the same filesystem. Atomically rename the public victim
   into it, then fsync both parents. Never unlink a public path based on earlier
   stat/hash results. The durable summary distinguishes capture from absence; false reports a
   refusal and uncertain I/O throws, preserving its recovery evidence.
2. Compare the captured object with the expected object/content. A replacement
   captured before the rename is refused; a replacement created at the public
   name after the rename is never touched. Persist the captured receipt before
   returning it to core. For a cohort this is the prepared summary owner plus
   the host's durable conditional transfer; its held phase can be saved with the
   other members. The prepared owner already records the observed object identity
   when available. A crash during capture is resolved from the host journal.
3. In the existing isolated state transaction, validate the exact source owner,
   path aliases, relevant holds, generation, incoming/outgoing decision and
   capture receipt. Publish the ledger transition and the committed removal
   decision together with their existing settlement/frontier updates. A root
   mutation during this work must invalidate transaction commit. Do not add a
   parallel owner or bypass A7's existing settlement publication.
4. Only a durably committed decision authorizes disposal of its named private
   object. Later ledger owners refer to public objects, never inherit that
   operation's private capture. Finalization uses the receipt, not the original
   public path. There is no authorization callback followed by destructive work
   against the current public owner.
5. A refused or rolled-back decision restores exclusively. For regular files,
   Node's existing link-if-absent, fsync-parent, unlink-private sequence is the
   available no-overwrite move equivalent; ordinary rename would overwrite.
   Occupied originals receive a visible conflict copy beside them, named
   with the capture owner id. Never silently discard it because the occupant has equal bytes.
6. Keep the committed owner during byte cleanup, then remove its summary row
   only after cleanup is durably complete. Repeating any step is idempotent.

Capture is reversible and may precede the transaction; destruction may not.

## Removal cohorts

A folder removal prepares all its independent owners in one durable summary
replacement before the first capture. Each file still has its own immutable
decision, conditional capture, authority checks, and ledger/CAS transition.
Captures can run at most four at a time. The cohort closes with one summary
replacement; core-owned captures remain held until their individual ledger
decisions are observed as committed.

Recovery first computes and durably publishes all settled phases in one summary
replacement. Only then can it retire the corresponding state decisions, each
with its existing transaction/CAS. A second summary replacement retires their
labels and restored rows. Reclamation likewise removes eligible private victims
before one final summary replacement. A crash before either summary barrier
leaves sufficient old ownership evidence to repeat recovery. Cancellation stops
new captures; issued work drains under its already durable owners. Closing must
always be awaited in `finally`, including when capture or authorization fails.

Live cohorts are reserved across adapter wrappers and SDK module copies, so
maintenance cannot restore or reclaim a capture while its caller is settling it.
The reservation is not recovery evidence: after process death the existing
summary and core decisions alone determine whether to retain or restore bytes.
The on-disk row format is unchanged and remains readable by older SDK versions.
SDK collection passes use the existing task scheduler; atomic state publication,
host callbacks, and native JSON encoding/decoding retain their existing contracts.

### Additive host API and migration

No `FileSystem` method changes are required. Existing `retainRemoval` calls keep
their single-file behavior. Hosts removing a known set of files can use:

```ts
const results = await retainRemovals(fs, operations, { signal, yieldTask })
```

`operations` is a readonly array of existing `ConditionalFileOperation` remove
operations. This convenience API prepares ownership, runs at most four captures,
drains in-flight captures on error, and closes before resolving. Individual
results preserve refusal versus success; uncertain I/O still throws.

For a lifecycle with independent ledger commits, the additive API is:

```ts
prepareRemovalCohort(fs, items, options): Promise<RemovalCohort>
prepareCaptureCohort(fs, state, bases, options): Promise<RemovalCohort>
interface RemovalCohort {
  retain(operation: ConditionalFileOperation): Promise<boolean>
  close(): Promise<void>
  owner(base: FileVersion & { path: string }): string | undefined
}
```

Host `items` are `{ operation }` records. The optional `id` and `decision` fields
are for core's immutable claim linkage; hosts normally let core allocate them.
Options are the existing `RemovalRetentionPolicy`, including `signal`, `yieldTask`
and `now`. `prepareCaptureCohort` prepares the state claims and physical owners;
the caller still invokes `commitRemoval` in the exact ledger transaction.

V2 clients without a host removal handler use cohorts automatically. Native
hosts which implement `V2EngineClient.onRemoval` must opt in to the additive
`onRemovalCohort` handler to benefit:

```ts
client.onRemovalCohort = async (obligation, cohort) => {
  const base = obligation.base
  if (base === null) return true
  return cohort.retain({
    path: base.path,
    expected: base,
    effect: { kind: 'remove' },
    authorize: () => hostStillAllowsRemoval(obligation),
  })
}
```

This handler replaces `onRemoval` when present. Keep the host's current admission,
cache/event, and authorization checks. Use the supplied `cohort.retain`, rather
than recursively calling `retainRemoval` or performing an unowned unlink. Core
prepares the cohort before callbacks, rechecks authority after each callback,
commits each exact ledger decision, and closes the cohort in `finally` after the
bounded dispatch pass. The host must not close that borrowed handle itself.
Old `onRemoval` handlers keep their original behavior and need no immediate
migration, but do not gain batched preparation. Other `EngineClient` adapters
may implement the optional `prepareDepartureCohort(obligations, signal)` hook,
returning a handle with `close()`; adapters without it retain the old path.
If a public save lands after the committed decision, it belongs to the next
operation and survives. If the decision cannot commit, the old capture remains
recoverable even when restoring its original name is impossible.

## Important host limit: rename does not freeze an inode

A process holding a writable descriptor can still change an inode after it is
renamed into quarantine. Other hard links have the same property. Existing Node
tests already exercise a write through such a descriptor during authorization.
Private path ownership excludes name replacement; it does not make content
immutable. Stat/hash/stat followed by unlink cannot provide that stronger claim.

The approved guarantee is bounded retention, not exclusion of external writers.
Every authorized victim remains private for at least 24 hours. Immediately before
reclamation compare identity (when available), size/mtime and content hash with
the authorized content. Changed bytes restore exclusively, or become a visible
conflict copy beside an occupied original. They are never deleted by retention.
Writes through a descriptor held past final reclamation are the explicitly
accepted D-163 residual.

## Cleanup without afterCommit

afterCommit is an optimization for acknowledging a known outermost durable
commit, never the only cleanup trigger. A retiring record reloaded from the root
durable store authorizes idempotent cleanup of its exact resources. Clear only
the matching record after cleanup, preserving any replacement intent.

A read-your-writes read on a transaction handle is not that reload. Both current
root stores and transaction handles advertise transactionScoped, so that flag
cannot distinguish them. Introduce an explicit root recovery boundary which
loads committed retirement receipts before dispatch; transaction-scoped callers
only queue retirement and leave cleanup to that boundary. Do not change
afterStateCommit to call acknowledgements unconditionally: raw outer rollback
would then lose private bytes. Legacy exclusive stores use the same root reload
boundary after their outer transaction has returned.

## Retention and connection retirement

Committed captures remain for a minimum of 24 hours and are reclaimed at seven
days, or oldest-first when the host-configurable byte cap (default 1 GiB per
vault) is exceeded. Younger captures are never reclaimed to satisfy the cap;
report the excess. Each reclamation first verifies the authorized content.
Unique conflict bytes restore exclusively or become visible conflict copies;
they are never retention garbage. Uncommitted captures restore rather than
become eligible merely through age or quota pressure.

Connection retirement must drain committed cleanup and transfer still-retained
conflict ownership to a durable local retention owner before removing connection
state. It must not bypass the current artifact blocker by ignoring files. That
transfer preserves enumeration, accounting, original provenance and subsequent
policy cleanup. Support both default and separate state directories. Legacy
retained-removals directories must be adopted conservatively, not silently
deleted or left permanently outside accounting.

## Entry-point coverage

The implementation/test registry must include:

- Pull deletion, including held/replayed deletion.
- Pull source cleanup when the destination already contains the incoming bytes.
- Pull eviction of another tracked file from the destination.
- Push receipt settlement which discards the old source beside an existing target.
- V2 scope/membership departure removal, including replay.
- Displaced victims from conditional write/install/move publication and recovery.
- Empty-directory removal, preserving its empty-only rule and directory identity.
- Private stage/installation cleanup, using committed resource ownership.

These callers must share the capture/decision mechanism. Merely fixing
PullPlacer.clearPath leaves push/departure removals outside the guarantee.
Older hosts lacking the required capture/restore capability must refuse safely;
they must not keep creating anonymous retention directories. Lack of inode
identity alone is not a reason to retain every successfully committed removal.

## Verification plan

Write failing reproductions before implementation for the post-authorization
equal-byte owner replacement, metadata cleanup without afterCommit, and repeated
compatibility deletions accumulating retained bytes. Add a table-driven test
over the entry-point registry above, injecting replacements before capture,
after capture and before decision commit. Assert the new owner survives, the
captured bytes are restored or owned, and a failed decision does not advance its
settlement frontier. Keep the existing open-descriptor regression.

Crash cuts cover prepared-only allocation, rename before capture acknowledgement,
commit before cleanup, restoration link before private unlink, retention transfer
and cleanup before owner removal. Include raw outer rollback without afterCommit,
replacement intent during cleanup, repeated restart, bounded startup reads,
retention accounting, quota refusal and both connection retirement layouts.

Run only related tests locally with maxWorkers=2, changed-file lint/format and
affected package types. Final Studio/APFS and Linux guardian gates include both
real daemon/server e2e files and the server integration tier. Record exact tip
provenance and guardian cleanup; no deployment is part of this task.

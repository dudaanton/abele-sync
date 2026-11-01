# Large file pulls

The client opens one exact HTTP suffix range from the stage's durable offset to
the version's end. It exposes that response as the existing at-most-1 MiB reads,
without queuing additional file chunks. One network buffer may remain between
reads; HTTP backpressure bounds the producer rather than buffering the file.
The host's fetch implementation owns its network buffering.

An interrupted chunk is discarded and retried from that chunk's beginning, not
from its partially received bytes. A restart opens a new suffix at the persisted
stage offset. Data and stage metadata are still flushed for every append before
the offset advances. Seal/install verification is unchanged. Abort cancels the
response even between reads, and network inactivity timers run only during reads
and connection setup, not during host durability work.

## Encrypted server storage

The ABS1 envelope is a 12-byte nonce and AES-256-GCM ciphertext with one final
authentication tag. GCM encrypts with counter mode, so the server can seek to an
unaligned plaintext range using the corresponding block counter. The tag covers
the whole message: a cold range still requires authenticating and hashing the
whole envelope before any plaintext is sent. Independent range authentication
would require a different, separately authenticated chunk format.

The server keeps at most 128 in-memory proofs of successful authentication and
SHA verification. A proof is bound to the opened file's device, inode, size and
nanosecond mtime/ctime. A changed identity requires a fresh whole-envelope pass;
the identity must also stay unchanged during authentication and streaming. The
store installs/replaces immutable envelopes by rename, and the open handle pins
the version being served. No proof survives a server restart. This relies on the
server filesystem's normal inode/timestamp change detection; it does not defend
against a privileged actor forging those filesystem identities.

After authentication, only the requested ciphertext blocks are read and
decrypted. Repeated requests for an unchanged cached envelope therefore cost the
requested range plus a small header/tag read, rather than two whole-file passes.
There is no blob format or protocol migration. Older clients retain their exact
small range behavior and benefit from the server proof cache and direct seek;
new clients stream suffixes from older servers as well. The server accepts one
arbitrary-size valid HTTP range; the 1 MiB limit belongs to client stage reads,
not the server's range parser.

Run the explicit benchmark with `npm run bench:bigfile-cost`. Its configuration
is `scripts/bigfile-cost.config.ts`; it is excluded from
normal test runs. It measures 256 MiB by default and records every request,
durable append, fsync, write, and seal/install fingerprint. Set
`BIGFILE_BENCH_MIB=1` only for an infrastructure smoke check.

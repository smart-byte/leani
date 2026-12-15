# Rotate a trusted archive signer offline

Use this for a planned handoff while the current key and the writer's
records are trusted. A signature covers the exact bytes of `release.json`.
That release binds the manifests by name, length and BLAKE3 digest. The
manifests in turn commit to the archive data. The replacement key can sign
the same release without rewriting any block access lists.

**Stop if the signing key, approval records or writer may have been
compromised.** Freeze publication, withdraw storage access, preserve the
evidence and establish a last good release independently. Even a valid
signature can be stale. For a full audit, verify the underlying files
against trusted roots with `leani archive verify` and check source history
separately. This tool checks metadata continuity. It cannot establish the
availability of each object or the correctness of a replay.

## Build and rehearse

Use a trusted checkout and Python 3 on a Unix host. Run these commands from
the repository root. Move the binaries and scripts to the offline station
over a trusted channel. Keep storage credentials off that station.

```sh
cargo build --locked -p leani --bin leani
cargo build --locked -p leani-retro-bal --example manifest_digest
BIN="${CARGO_TARGET_DIR:-target}/debug"
export LEANI_TEST_BIN="$BIN/leani"
export LEANI_TEST_DIGEST="$BIN/examples/manifest_digest"
python3 -IB scripts/archive-rotation/test_rotation.py -v
```

The tests use disposable keys and synthetic metadata. To exercise a saved
network snapshot, set `LEANI_TEST_RELEASE` to a local `release.json` with
its referenced manifests beside it. The tests create a new generation
with temporary signatures. They do not authenticate the original signer.

## Freeze one network

1. Stop all writers. Confirm the last upload completed. A pending
   `.publishing-release.json` requires reconciliation before rotation.
2. Collect three separate read-only directories from the writer, storage
   origin and reader mirror. Each needs `release.json`, `release.json.sig`
   and every referenced manifest at its relative path. The writer also
   needs its original `.uploaded-release.json`. Never reconstruct that
   receipt from the remote files.
3. Independently confirm the network, finalized head, sequence and SHA-256
   of the release against the operators' last trusted records. Keep the
   original bytes, including whitespace. Never approve a digest supplied
   solely by the storage account. Investigate any disagreement.
4. Use a protected, persistent state directory per network. Preserve its
   policy and release records across restarts and key changes. A fresh
   directory cannot detect a rollback behind an earlier local observation.

## Authorize the exact release

Provision `$CONFIG/roots.json` independently of the archive. This example
requires two of three offline owners. Substitute Ethereum addresses and
the current minimum policy serial. The publisher policy format includes
the authority and mirror URLs. The offline tool never contacts them.

```json
{
  "format": "leani/operator-roots/1",
  "network": "mainnet",
  "minimum_serial": 42,
  "threshold": 2,
  "signers": ["<owner A>", "<owner B>", "<owner C>"],
  "authority": "https://control.example.org/ethereum-mainnet/policy.bundle",
  "mirror": "https://mirror.example.org/ethereum-mainnet/"
}
```

Prepare `policy.json` in a fresh directory. Replace the sample numbers and
placeholders. Use a higher serial than every previous grant or suspension,
Unix seconds and a validity window of at most seven days. The checkpoint
hash is the block hash. Its SHA-256 is the lowercase digest of the entire
release file. The writer identifier is the independently approved SHA-256
of the canonical destination URL, a zero byte and the access ID. The
offline station only checks its encoding. Verify the writer assignment
separately before enabling uploads.

```json
{
  "format": "leani/publisher-policy/1",
  "network": "mainnet",
  "serial": 42,
  "valid_from": 1800000000,
  "expires": 1800003600,
  "status": "active",
  "checkpoint": {
    "sequence": 123,
    "block": 8191,
    "hash": "0x<64 lowercase hex digits>",
    "sha256": "<64 lowercase hex digits>"
  },
  "writer": "<64 lowercase hex digits>",
  "signers": ["<replacement>", "<current>"],
  "threshold": 1,
  "recovery": false
}
```

Keep the two online signing addresses distinct from every owner. Their
order matters. During handoff either key can authenticate the release.
The tool requires the current key alone on input and verifies both on
output. Each owner reviews identical policy bytes on a separate device
before signing. Pass the file and its growing detached signature file
between devices. Keep each private key on its own device.

```sh
"$LEANI" archive sign --key-file "$OWNER_KEY" ./policy.json
```

After collecting the quorum, verify and pack the signed bytes. Use a
fresh configuration directory for each grant. Retain the protected state
directory. To suspend signing, deliver a higher signed serial with status
`paused`, an empty signer list, threshold zero, `writer` set to `null` and
`recovery` set to `false`. A station can enforce only policies it receives.
Check for withdrawals through an independent channel before every use.

```sh
"$LEANI" archive verify-signatures --signer "$OWNER_A" --signer "$OWNER_B" \
  --threshold 2 ./policy.json
python3 -IB scripts/archive-rotation/control.py ./policy.json "$CONFIG/policy.bundle"
python3 -IB scripts/archive-rotation/rotate.py mainnet \
  "$CONFIG" "$STATE" "$WRITER_SNAPSHOT" "$ORIGIN" "$MIRROR" "$OUT" \
  --binary "$LEANI" --digest-tool "$DIGEST_TOOL" --key-file "$REPLACEMENT_KEY"
```

Use a dedicated replacement key file readable only by its owner. Choose
a fresh output directory. Discard partial output on any failure. Repeat
separately for `sepolia` with its own roots, policy, snapshots and state.

## Review the handoff

The tool never uploads. The release in each directory must still match the
frozen writer receipt. Verify again on the handoff host.

```sh
"$LEANI" archive verify-signatures --network mainnet --threshold 2 \
  --signer "$CURRENT" --signer "$REPLACEMENT" "$OUT/release.json"
"$LEANI" archive verify-signatures --network mainnet --signer "$REPLACEMENT" \
  "$OUT/replacement/release.json"
```

Use the top-level pair for overlap. Keep the head frozen while clients
migrate to the new trusted address through an independent channel.
Preserve reader state and pin the approved release with
`--release-checkpoint`. Use the replacement-only pair after migration.
Recheck origin and mirror at each step. Retire the old writer's storage
credential and verify it has lost access before restarting a single
writer. Removing a signature from storage cannot revoke copies or change
the addresses an older client trusts.

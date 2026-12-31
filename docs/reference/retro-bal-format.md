---
title: Retro-BAL corpus format
description: Reference the regenerated block access lists that leani archive generate corpus writes, their account diffs, the era files, periods and bases built from them, and the manifests that list them.
section: reference
order: 85
audience:
  - operator
  - contributor
status: preview
---

**Experimental.** Files of version 1 are published at
`https://archive.leani.dev/v2/` for Ethereum Mainnet and Sepolia, so version
1 is frozen: a change a version 1 reader would misread takes a new version.
The number in the address is the archives' own: those at `/v2/` hold
[packs](#packs), those at `/v1/` periods, bases and key indexes instead.
The tools that write and read it are experimental and may change before 1.0.

Status: implemented, version 1. A corpus is a directory of `*.erarb` era
files, a `*.erarbs` sidecar next to each, a `*.erarbr` reads file next to
each era file whose blocks commit to their access lists, and a
`manifest.json` that lists them; `leani archive generate corpus` writes it
and a `retro_bal` history source reads it. A reader refuses files of another
version.

## Account diffs

Each account a block writes is one `StateDiff` with schema
`leani.retro-bal.account.v1`. Its bytes are the RLP list
`[changes, preimages]`, or `[changes, preimages, existence]` for an account
that starts or stops existing with nothing in it in the block:

- `changes` is the account's EIP-7928 `AccountChanges` without
  `storage_reads`: post-values of balance, nonce, code and storage by block
  access index, `0` before the first transaction (system calls, the DAO
  transfer of block 1,920,000, as Geth applies it), `1` to `n` for its `n`
  transactions, and `n + 1` after them (withdrawals, block and uncle
  rewards). Block 0's diffs are the genesis allocation, all at
  index `0`. Before Cancun, `SELFDESTRUCT` wiped all of an account's
  storage: the destroyed account's diff then zeroes every slot it held, at
  the destroying transaction's index, not only the slots that transaction
  touched.
- `preimages` are the KECCAK256 inputs of at most 256 bytes that explain the
  account's written slots: an input explains a slot that is its hash or lies
  less than 2^64 above it, as a struct field or array element does, and each
  input whose hash is a 32-byte word of an explaining input is kept too, as
  an outer mapping key is, up to 16 levels. A corpus kept for owners also
  carries a kept slot's preimages into each later block that writes the slot
  without hashing them, so every diff explains all of its slots that belong
  to an owner. The slots of an account the corpus keeps whole carry the
  preimages their block hashed.
- `existence` lists, by block access index, where the account starts or
  stops existing with no balance, nonce or code, storage aside as EIP-161
  counts it: `[index, 1]` from where it exists so, `[index, 0]` from where
  it no longer does, at least one, each flipping the one before. Fields say
  whether any other account exists; such an account differs from an absent
  one in a call's gas before Spurious Dragon and in the state trie, and
  Mainnet's state held them from the 2016 attacks until block 14,049,881
  (EIP-7523). A replay notes each transaction's flips after it finalizes,
  EIP-161's deletions applied, and those of the block's first and last
  index from the state before and after the block.

From Amsterdam on, a header commits to its block's access list, and a block
that does is written as that list, reads included: one
`eip7928.account-changes.v1` diff per account it holds, the diffs a node
takes from its peers, or from a replay one
`leani.retro-bal.listed-account.v1` diff, the RLP list
`[changes, preimages]` of the account's entry and the preimages that explain
its written slots. Its era file keeps the writes with those preimages, and
its reads file what else the list holds.

A slot belongs to an address when a 32-byte word of an input explaining it
holds the address: left-padded, which is how Solidity and Vyper hash an
address mapping key, or at the word's start followed by four zero bytes,
which is how Solady hashes an address with a seed below 2^64, unless the
address itself ends in four zero bytes, as a right-padded number or string
does. `account-state` keeps such slots for its `owners`. An address below
2^64, such as the zero address or a precompile, left-padded is also the word
of a mapping's declared position, so no slot is attributed to it. An address
packed into an input across word boundaries, as `abi.encodePacked` places
it, belongs to no slot: measured on four eras of Mainnet, such positions
mostly hold token amounts and other values, not addresses.

## Files

Every file is a sequence of e2store records (2-byte type, 4-byte
little-endian length, 2 zero bytes, payload) that starts with the version
record (`0x65 0x32`, empty) and ends with the footer. Numbers are
little-endian, offsets and sizes `u64`, record sizes `u32`; varints are
LEB128 and words big-endian, both in their shortest form: a reader refuses
any other, so one content has one encoding. A record's location is its
offset, its record size and the blake3 hash of its payload.

The footer, type `RF`, holds:

| Field | Bytes |
|---|---|
| Magic `LRB1`, version `1` | 4, 2 |
| Kind: `0` era, `1` era sidecar, `2` period, `3` period sidecar, `4` base, `5` logs, `6` address index, `7` reads, `8` key index, `9` pack, `10` state proof file | 1 |
| Incompatible flags, which a reader that knows none of them refuses; compatible flags, which it ignores | 1, 2 |
| Chain id, first block, block count | 8 each |
| The first block's parent hash, the last block's hash | 32 each |
| Key count, the key units' decoded bytes | 8 each |
| Content root, changes root | 32 each |
| Section count, then per section its record type, a flags byte (bit 0: a reader that does not know the type refuses the file) and its location | 2, then 3 + 44 each |
| The payload's own length | 4 |

A reader finds the footer from the file's last four bytes. A manifest lists
the blake3 hash of the footer's payload as the file's `root`: the footer
locates the sections, the sections their records, by hashes, so a reader
checks every record it reads against a hash it reached from the root and
needs no other part of the file. The sections a read opens with, the index
tops and the chunk hashes, sit right before the footer, so one read of the
file's tail opens it.

### Era files

An era file holds one era's blocks, at most 8,192, aligned as era and eraE
files are, every change of every key in them. A key is 53 bytes: the
account's address, a kind (`0` balance, `1` nonce, `2` code, `3`
existence, `6` storage) and the storage slot, zero for the other kinds. Keys
sort by these bytes, so an account's keys are contiguous, its existence
before its slots. An existence key's values
are `1` and `0` as its diffs' existence changes give them, each change
flipping the one before; a reader takes an account as existing when a field
is not zero or the key's last value is `1`.

| Record | Type | Payload |
|---|---|---|
| Key unit | `RK`, in key order | one zstd frame of about 16 KiB decoded: key groups in key order |
| Key index | `KP` pages, `KN` inner pages, `KT` top | see below |
| Header chunk | `RH` | per block of 256: its hash, its timestamp (`u64`) and its state root |
| Header index | `RI` | the first block, the block count, the first block's parent hash, then each `RH`'s location |

The footer's sections are `KT` and `RI`, both required. A key group starts
with a head byte: the kind in bits 0 to 5, bit 6 when the slot is derived,
bit 7 when the group continues the key's fragment before it. Kinds `0` to
`6` (`4` and `5` hold logs) continue with the address; for storage (`6`)
and logs with a first topic (`4`) the slot; the preimages, a varint count
and each as a varint length and its bytes, sorted bytewise; and the
changes: a varint count, then per change its block's offset (the first
counted from the file's first block, each other from the change before),
its block access index as varints, and the value, code and logs as a varint
length and their bytes, any other value as one length byte and its
big-endian bytes without leading zeros, a nonce's at most 8 of them, an
existence flag's at most one. A kind from `7` on is its head, the address,
a varint length and that many bytes, which a reader skips.

A derived slot is written as the index of a preimage and the slot's distance
above that preimage's keccak256 hash, both varints, in place of the slot:
the lowest index whose hash lies less than 2^64 below the slot, without
overflow. A storage group carries every preimage that explains its slot in
any of the era's blocks, once and sorted bytewise, at most 32 of them, so at
most 8,192 bytes. Past 32 it keeps, in this order, those whose hash is the
slot or lies less than 2^64 below it, those holding an address word, and the
rest, each by length, then bytes. The order is fixed, so capping the
preimages a file kept together with later ones keeps what capping all of
them at once keeps. A block read back carries, per account, the union over
the era of its written slots' preimages, which may hold more than the block
hashed.

A key whose group would fill more than a unit is split into fragments of
about a unit each, cut between blocks, so one block's changes of a key stay
in one fragment. Each fragment takes a unit of its own. Only the first
carries the preimages and may derive its slot; a later one has no preimage
count and writes its slot out.

The index lists every unit by its first position, a key and the big-endian
`u32` offset of the block the unit starts at, shortened to its separator:
the shortest prefix that sorts above the unit before's last position. A
lookup takes the last unit whose separator is at most the position it
wants. A leaf page (`KP`, zstd) lists up to 128 consecutive units: a varint
count, the first unit's offset and the ordinal of its first key (`u64`
each), then per unit its separator (a varint length and its bytes), the
keys that start in it and its record size as varints, and its hash. An
inner page (`KN`, up to 128 pages) and the top (`KT`, up to 1,024 children,
after a depth byte, the levels of pages below it, one to four) hold a
varint count, then per child its first separator, the ordinal of its first
key as a varint and its location, all zstd frames. A frame declares its decoded size, which a reader
checks before it decompresses, uses no dictionary and a window of at most
1 MiB.

A reader rebuilds every block of a file from all its key units, or the
blocks of a few addresses from the units the indexes point to: each
address's own keys, and the keys the sidecar's owner index attributes to it.
Because every block that writes a slot carries the slot's preimages again,
the rebuilt blocks can outgrow the units' decoded size; a read's resident
budget bounds both. A file is named `{network}-{era:05}-{root}.erarb`,
`root` its root in hex, so bytes of another content, compression or
attribution never take a name a reader or cache already knows; a manifest
whose file, sidecar or bundle name does not end with its root or hash, or
whose stem holds anything but lower-case letters, digits and dashes, is
refused.

### Sidecars

A sidecar holds what a reader can do without and a writer derives from its
file: `{stem}-{root}.erarbs` next to `{stem}-{root}.erarb`, the stem its
file's and the root its own, of kind `1` for an era file and `3` for a
period.

| Record | Type | Payload |
|---|---|---|
| Owner unit | `RO`, in address order | zstd: per address its 20 bytes, a varint count and the ordinals of the storage keys attributed to it as varints, each but the first as its distance from the one before; an address whose record would fill more than a unit goes on in further records of its address, each starting at its next ordinal |
| Owner index | `OP`, `ON`, `OT` | as the key index, by each record's address and first ordinal (`u64`, big-endian) |
| Address filter | `AF` | split-block bloom filter over the keys' addresses and the owner index's |
| Key filter | `KF` | split-block bloom filter over the keys |
| Filter chunks | `AC`, `KC` | the blake3 hash of each 4 KiB of `AF`'s and `KF`'s payloads, the last one shorter |
| Primary | `PR` | the content root of the file it belongs to |

A key's ordinal is its place among the file's keys. Both filters are
split-block bloom filters, laid out as Parquet's: an item's blake3 hash, its
first eight bytes as a little-endian `u64` `h`, picks block
`((h >> 32) × blocks) >> 32` of 32-byte blocks, and in each of the block's
eight little-endian `u32` words the bit `(low × salt) >> 27`, `low` the low
32 bits of `h` and `salt` Parquet's eight salts in order. A filter has
`ceil(items × 10 / 256)` blocks for its distinct items, at least one: about
1 % false positives. The address filter lets a reader skip files where an
address neither changed nor owns a changed slot, the key filter files where
a key did not change; a chunk is checked against its hash before a lookup
uses it. Over byte-range requests, a read of one key then takes the tails
of the file and its sidecar and the one 4 KiB chunk its key falls in; only
when the filter holds the key, an index page and a unit.

### Reads files

A reads file holds what the access lists of an era file's blocks (EIP-7928)
hold beyond the changes the era file keeps: per block, every account of the
list that has storage reads or no change, in address order, with its
`storage_reads` in slot order. With the era file it gives back each block's
list byte for byte, which hashes to the `block_access_list_hash` its header
commits to. It is `{stem}-{root}.erarbr` next to `{stem}-{root}.erarb`, of
kind `7`, and spans the era file's blocks with the same chain, first block,
block count, first parent and last hash; a block without a list holds no
entries. A writer writes one for every era file holding a block that brought
its whole list, and refuses a block of writes only after such a block.

| Record | Type | Payload |
|---|---|---|
| Reads chunk | `RR`, in block order | zstd: the chunk's distinct addresses (a varint count, then each, ascending); its distinct reads (a varint count, then each as a varint step in the address table from the read before and its slot as a word, ascending by address and slot); then per block a varint count of entries, each a varint step in the address table from the entry before, a varint count of slots and a varint step among its address's reads for each |
| Reads index | `RX` | per chunk its first block, as an offset in the file (`u32`), and its location |

A first step counts from zero, every other step is at least one except an
address step between reads of one address, and every address and read in a
chunk's tables is used. A chunk ends with the first of its blocks that takes
its canonical form, below, to 32 MiB. An entry without slots names an
account its block does not change.

The canonical form of a block's reads is a varint count of entries, each
the 20-byte address, a varint count of slots and each slot as a word. A
reads file's content root, also its changes root, is blake3 over
`leani.reads.v1`, the chain id, the kind byte, the first block and the block
count (`u64` each), then the blake3 hash of its blocks' canonical forms.

### Content root and changes root

A file's roots are hashes over what it holds, independent of its units,
fragments, derived slots and compression, from four streams:

- headers: for an era file, the first block's parent hash and each block's
  hash, timestamp and state root; for a period or base, its first parent
  hash, and a base's `BH` payload;
- changes: for an era file, each key's group in key order without its
  preimages, its slot written out and its whole history in one group; for a
  period or base, per key in order the key and its value as a varint length
  and bytes (code by its hash, an existence key's `1` as one byte and `0`
  as no bytes);
- preimages: per key that has preimages, in key order, the key, a varint
  count and each preimage as a varint length and bytes;
- codes: for a period or base, each code as its hash, a varint length and
  its bytes; empty for an era file.

The changes root is blake3 over `leani.changes.v1`, the chain id, the kind
byte, the first block and the block count (`u64` each), then the blake3
hashes of the headers, changes and codes streams. The content root is blake3
over `leani.content.v1`, the changes root and the blake3 hash of the
preimages stream. A sidecar's, an address index's and a key index's are
zero.

Files built or compressed differently from the same content share both
roots. A file derived from block access lists, which carry no preimages,
shares its changes root with one a replay wrote of the same blocks.
Independent replays of a chain write files with the same content roots, and
a sidecar, period or index names the files it was derived from by theirs.

## Logs files

A logs corpus holds a chain's logs in era files, under a manifest whose
`format` is `leani.retro-bal.logs.v1`, which a state reader refuses. It keys
an emitter's logs by kind `4` with the log's first topic as the slot, and
kind `5`, slot zero, for logs without topics. Each change is a log: its
block, its log index within the block as the change's index, and as its
value these bytes: the transaction index as a varint, the transaction hash,
the topics after the first (a varint count, then each), and the data as a
varint length and its bytes. A read of one contract's event over a range
takes that key's fragments in each era it covers. The header chunks hold
each block's hash and timestamp; a builder may leave its state roots zero.
`leani archive generate logs` writes the files of a state corpus's blocks, one per
corpus file, and refuses a block whose hash is not the corpus's.

## Manifest

```json
{
  "format": "leani.retro-bal.erarb.v1",
  "chain_id": 1,
  "sequence": 1795392000,
  "owners": [],
  "contracts": [],
  "files": [
    {
      "name": "mainnet-00000-<root>.erarb",
      "first_block": 0,
      "last_block": 8191,
      "last_hash": "0x…",
      "bytes": 1457438,
      "root": "0x…",
      "content_root": "0x…",
      "sidecar": { "name": "mainnet-00000-<its root>.erarbs", "bytes": 52113, "root": "0x…" }
    }
  ]
}
```

An era file holding a block of its whole access list also names its reads
file, `"reads": { "name": "…-<its root>.erarbr", "bytes": …, "root": "0x…" }`.

`sequence` orders a manifest's generations: each write sets it past the one
before and to the time in Unix seconds at least, so a corpus written again
elsewhere continues it. `periods.json`, a logs corpus's manifest and a
release carry one the same way.

A server may store each file above `piece_bytes` bytes, 256 MiB when a
manifest names none, as pieces of exactly that size, the last one shorter,
named `<file>.0000`, `<file>.0001` and on; a reader then takes each range
from the pieces that hold it. A manifest lists the whole files, and a reader
refuses a piece size outside 1 MiB to 4 GiB, or one that would cut a file
into more than 10,000 pieces.

`owners` lists the accounts a corpus keeps what concerns, in address order:
every change of the account itself and every slot attributed to it.
`contracts` lists further accounts whose every change it keeps, without the
slots attributed to them elsewhere. With both empty, the corpus keeps every
account's changes. A corpus keeps one set of each from its first block. A
`retro_bal` source serves the lists of a corpus that keeps only some accounts
as filtered material, declared complete for the owners and contracts and for
no other account. A corpus that keeps every account answers a request for
some addresses from their keys alone, as material declared complete for those
addresses. Files follow each other without gaps and each lies
within one era. The era a corpus is writing is a file per run of 1,024
blocks, counted from the era's first block, of which a later write rewrites
only the last; the write of the era's last block merges the runs into the
era's one file, the file one write of the whole era gives, root for root.

A corpus starts at genesis or continues a base. A replay that starts from a
published base writes `base`: the base's name, last block, last hash and
content root, and the corpus's first file follows the base's last block, at
the end of an era. A reader answers such a corpus from the base's last block
on, with the base listed in the periods it reads across; it refuses a read
before that block, and history before the corpus's first file.

A replay that ends at a block whose hash a source other than its blocks
named, the newest finalized block a verified light client names, or the hash
`--to-hash` gives for `--to-block`, refuses a block of that number with
another hash and records it as the manifest's `anchor`, `{"block", "hash"}`.
The replay checks that each block descends from the one before, across runs
too, so the blocks up to the anchor are that chain's; a replay that cuts the
corpus back below its anchor drops it.

A replay writes a file before it commits its state, so after a crash the
corpus may hold one file the state has not executed: the next replay cuts
the corpus back to the state's head. While it runs, the blocks of the run it
has not finished wait in memory, grouped by key, about the decoded size of
the run's file; each commit writes them as that file. A corpus more than an
era ahead, or a state ahead of an empty corpus, belongs to another replay
and is refused.

## Periods and bases

A period holds, for every key that changed in consecutive era files, its
last value in them, so an archive read crosses the whole period with one
lookup. `leani archive generate periods` writes them, for runs of 32 era files
counted from genesis by default, named
`{network}-period-{first era:05}-{last era:05}-{root}.erarb`, each with a
sidecar whose owner index attributes its slots. A base is the state after an
era, compacted from genesis: `leani archive generate base` writes one, named
`{network}-base-{last era:05}-{root}.erarb`, without a sidecar. A period or
base written again takes its place in `periods.json` under its new name, and
the file it replaced is removed.

Both keep one lean record per account in their key units (`RL`), indexed by
position as era files are:

| Record | Type | Payload |
|---|---|---|
| Lean unit | `RL`, in address order | zstd, about 16 KiB decoded: lean records |
| Key index | `KP`, `KN`, `KT` | as an era file's, by position |
| Code unit | `RC`, in hash order | zstd: per code its hash, a varint length and its bytes |
| Code index | `CP`, `CN`, `CT` | as the key index, by 32-byte code hash |
| Head | `BH`, bases only | a varint length and the last block's header as RLP, then the hashes of the last 256 blocks, newest first |
| Sources | `SR` | the first era and the era count (`u64` each), then the content root of each era file compacted |

A lean record is the address and a flags byte: bit 0 a balance, bit 1 a
nonce and bit 2 a code hash follow, bit 3 storage entries follow, bit 4 the
existence key's last value is `1`, bit 5 the record continues the address
of the record before, bit 6 in a period the existence key's last value is
`0`, and bit 7 a varint length and that many bytes end the record, which a
reader skips. A record that continues an address sets neither 4 nor 6, and
one that sets 4 holds no balance, nonce or code but the zeros a period keeps:
a zero balance or nonce, or the empty code's hash. Then the balance and nonce, each
as a length byte and big-endian bytes, the code hash, and a varint count of
storage entries: a head byte (bit 6 for a derived slot), the slot or its
derivation as in era files, the slot's preimages, and its value as a length
byte and big-endian bytes. A record
that starts an address is at position (address, `0`, zero slot), one that
continues it at (address, `6`, its first slot), so a lookup of any key of an
address lands on the unit that holds it.

In a period, a field present is the key's last value in the period, a zero
or the empty code's hash a deletion. In a base, a record is an existing
account and an absent field is zero or no code; it leaves out the keys whose
last value is zero, which a read from genesis takes them as, so an account
that exists with nothing in it is a record with bit 4 alone. `leani archive generate
base` builds a base under a name of its own and lists it only once the
Merkle-Patricia root of its accounts and slots matches the state root in
its last header, with every code checked against its hash and the head
against its last block's hash; a base that does not match is removed and
leaves the one listed before it as it was. A read that reaches a base's
last era takes the key from the base and stops; a replay can start from
it.

A `periods.json` lists a directory's periods and bases as a corpus manifest
lists its files, sidecars included, with `"format":
"leani.retro-bal.periods.v1"`, the `chain_id` of the corpus they were
compacted from, which a corpus of another chain refuses, and a `sequence`.
A reader refuses a period or base of another chain, or whose `SR` names
other content roots than the corpus files it spans, as one kept from before
the eras were written again; `leani archive generate periods` keeps a listed period
only while its `SR` matches, and compacts it again otherwise. Each starts
and ends where corpus files do;
of two that end at the same file, a read takes the longer. Its `checked`
names the bases whose state root matched their last header, which a replay
requires of the base it starts from and a read of the base that ends its
walk: a reader refuses a base `checked` does not name.

## Address index

An address index lists, per address, the era files that hold its changes or
slots attributed to it: the addresses each era's address filter holds. An
address's activity then reads those eras instead of a filter chunk in every
one. It is a file of kind `6`:

- `AU` address units, zstd: groups in fingerprint order, each an address's
  fingerprint, the first 8 bytes of its blake3 hash, a varint count and the
  eras that hold the address as varints, the first as its distance from the
  index's first era and each other as its distance from the one before;
- `AP`, `AN` and `AT`, their index by fingerprint;
- `ER`: the first era and the era count (`u64` each), and the blake3 hash of
  the eras' content roots in era order.

Its footer names the chain, the first era's parent hash and the last era's
last hash; `leani archive generate addresses` refuses eras of more than one chain or
that do not follow each other by hash.

Addresses that share a fingerprint share a group listing the eras of both,
so an index may list an era that does not hold an address, never leave out
one that does. `leani archive generate addresses` writes the index of a
corpus's whole eras from its first on in up to three segments, each such a
file: the years of 320 eras before the head's, the periods of 32 eras of its
year before its period, and the eras of its period. An era more writes the last segment alone; a period's and a year's
end merge segments into one, from the segments alone. They are named
`{network}-addresses-{first era:05}-{last era:05}-{root}.index` and listed in
era order as `address_indexes` in the directory's `periods.json`. A reader
refuses segments that do not follow each other from the corpus's first file
and one whose eras' content roots are not its corpus's, and asks each
segment for an address.

## Key index

A key index lists, per key, the era files that change it: the keys each
era's key filter holds. A key's read inside the eras an index covers then
opens the eras it lists, newest first, instead of asking a filter chunk of
every one. It is an address index's file of kind `8`, a key's fingerprint the
first 8 bytes of the blake3 hash of the key as a key unit holds it, in the
records `XU` for its units and `XP`, `XN` and `XT` for their index.

`leani archive generate keys` writes one per run of 32 eras counted from genesis,
named `{network}-keys-{first era:05}-{last era:05}-{root}.index`, and one of
the whole eras after the last complete run, which the index of one era more
replaces as the corpus grows. It lists them as `keys` in the directory's
`periods.json`: each starts and ends where corpus files do, and none covers
an era another covers. A reader refuses an index whose eras' content roots
are not its corpus's, and reads by their key filters the eras no index
covers and those of an index whose file is gone.

## Index bundle

An index bundle holds, for many corpus and period files and their sidecars,
the bytes a read takes from a file when it opens it: the version record and
the tail from the index tops to the footer. A node that reads the files over
the network keeps the bundle and takes those bytes from it; they are checked
against the file's root as the file's own are, so a bundle needs no
signature of its own. It is `LRBIDX01`, the file count (`u32`), then per
file its name (a `u16` length and its bytes), its size (`u64`) and its byte
ranges (a `u32` count, then each as its offset (`u64`), its length (`u32`)
and its bytes), little-endian.

A corpus manifest lists its index bundles as `bundles`, a list in block order
with one entry per range of blocks (left out when empty). Each entry gives the
bundle's `name` next to the manifest, `{network}-index-{hash}.bundle`, its
`bytes`, the blake3 `hash` of its bytes, and the `first_block` and
`last_block` whose files it holds the index ranges of. A node downloads only
the listed bundles, within their listed sizes, keeps each while the listing
names it, and downloads it again once the manifest lists another.

## Packs

A pack is the state over a window of consecutive eras, sorted by key: for
each key its value at the window's start and then every version its blocks
give it. A read of a key after any block of the window takes one page, which
two pages of index lead to. An era file keeps what a pack leaves out: which
transaction made a change, and the slots' owners.

`leani archive generate packs` writes packs as files of kind `9`, named
`{network}-pack-{first era:05}-{last era:05}-{root}.pack`. A pack is
**whole** when it holds the entire state at its start, which one that starts
at genesis does: a key it does not hold is zero. Any other pack holds the
keys its blocks change, and the pack before it answers for the rest.

### Keys and versions

A key's first byte names its table:

| Table | Key after its first byte | Value |
|---|---|---|
| `0` state | the address, the kind (`0` balance, `1` nonce, `2` code, `3` existence, `6` storage) and, for storage alone, the slot | a word without leading zeros, for code the 32 bytes of its hash, for existence `1` |
| `1` codes | the code's hash | the code |
| `2` blocks | the block's number, `u64` big-endian | what a call reads of the block, below |

A state value is empty for zero, for an account without code and for one that
does not exist. No key is the start of another. A reader refuses a key of
another length than its table and kind give it, but passes over tables and
kinds it does not know, so a later writer may add some, with keys of at most
54 bytes and values of any sort. Merging refuses a pack that holds one.

A version is a place and the key's value from there on. A block's place is its
distance from the block before the window's first, so the first block is at
place 1 and the window's start at place 0:

- a state key has a version at place 0 only in a whole pack, only when the
  window starts after genesis and only when it has a value there, and then one
  at each block that writes it, also where that leaves the value as it was;
- the codes are those the window's state values name and no others, each at
  place 0;
- every block of the window has its fields at place 0.

A block's fields are a flags byte (bit 0 a base fee, bit 1 an excess blob
gas, bit 2 a slot number), the block's hash, the beneficiary, the mix hash,
the timestamp and the gas limit as varints, the difficulty as a length byte
and big-endian bytes, then the fields the flags name as varints. A reader
refuses any other flag. The last block's hash is the footer's.

### Pages

| Record | Type | Payload |
|---|---|---|
| Data pages | `WD` | the data pages of one index page, one after the other |
| Index pages | `WI` | the index pages of one root page |
| Root pages | `WR` | the root pages |
| Top | `WT`, the footer's one section, required | a flags byte (bit 0 the pack is whole, others refused), the number of data pages as a varint, then the root pages as an index page lists its children |

After the version record come every `WD`, every `WI`, `WR`, `WT` and the
footer, and nothing else. Each page is a zstd frame of its own, and so is the
top. The footer counts each key once and as its decoded bytes those of the
data pages; its changes root is its content root.

A data page is, decoded, these columns one after the other:

1. the number of its keys, a varint;
2. per key one byte, how many bytes it shares with the key before it in the
   page;
3. per key one byte, how many bytes of it follow those;
4. per key a varint, how many versions of it the page holds, at least one;
5. per version a varint: the place of a key's first version in the page, and
   of every other its distance from the one before, at least one;
6. per version a varint, its value's length;
7. per key the bytes that follow the shared ones;
8. per version its value.

An index page, a root page and the list in the top are columns as well:

1. the number of children, a varint;
2. the offset in the file of the first child's frame, a varint; each other
   child follows the one before;
3. per child one byte, how many bytes its separator shares with the one
   before;
4. per child one byte, how many bytes of the separator follow those;
5. per child a varint, its frame's length;
6. per child the bytes that follow the shared ones;
7. per child its check, 16 bytes.

A child's separator is the shortest start of its first key that sorts after
the last key of the page before it. Where that key goes on in the child, it is
the whole key and the place of the child's first version, `u32` big-endian.
The first child of all has an empty one, and an index or root page the
separator of its first child. A lookup takes the last child whose separator is
at most the key followed by the place it wants, `u32` big-endian.

A child's **check** is the first 16 bytes of its frame's blake3 hash, keyed
with the hash of the window's last block. Anyone can have a chain hold values
of their choice, and about 2^64 tries find two pages with the same 16 bytes of
a plain hash. The key is unknown until that block exists and the values are
fixed, so an attacker would have to match one given check. The root a manifest
names leads to the footer, the footer to the top by its whole hash, and the
checks from there to every other page.

### Where pages end

Pages follow from what a pack holds alone, so independent builds write the
same ones:

- a page ends before a key of another table, and before each key whose blake3
  hash, its table's byte included, starts with a zero byte and a byte below 4:
  about one key in 16,384, so threads that each write some of the keys write
  the pages one would;
- it ends where the next version would take it past 4,096 bytes, counting two
  bytes for the number of its keys and two for each key's number of versions,
  whatever those take;
- a key whose versions do not all fit starts the next page when it has at most
  64 left and the page holds another key; with more it fills the page and goes
  on in the next;
- a version longer than a page has one of its own.

An index page and a root page list 128 children, the last of each sort fewer.
An index page also ends before its data pages' record would grow past 64 MiB.

The content root is the blake3 hash of `leani.pack.v1`, the chain id, the
first block and the block count (`u64` each), the parent hash of the first
block, the hash of the last one, a byte that is 1 for a whole pack, and the
blake3 hash of the data pages' blake3 hashes, each of the page as decoded, in
order. So it does not depend on the zstd that wrote the file.

### An archive's packs

`packs.json` lists a corpus's packs as `periods.json` lists its periods, with
`"format": "leani.retro-bal.packs.v1"`, and in `whole` the names of the whole
ones. They lie in the corpus's `packs/`. The first starts where the corpus
does and is whole, each other one starts after the one before it, and each
ends with an era file, at the same block hash. At most 8 packs that are not
whole follow each other. On a corpus of 3,263 eras they are:

| Pack | Eras | Written again |
|---|---|---|
| Whole, complete | 0 to 2,047 | never |
| Whole | 2,048 to 3,071 | with era 3,327, then every 256 eras, up to era 4,095 |
| Changes since it | 3,072 to 3,247 | every 16 eras |
| The newest changes | 3,248 to 3,262 | with each era |

A window that grows is merged from its pack and the packs and eras after it,
which gives the file a build from the eras alone gives, content root for
content root. A build without the file of the last whole pack leaves that pack
as it is and lets the pack of changes after it grow past 256 eras instead.
`leani archive verify` builds each pack again from its eras and compares the
content roots, where the eras and the whole pack before it are still there. Era files hold of
a header only its hash, time and state root, so the other fields are checked
against the block's hash when a build takes them from eraE, and `verify`
relies on that.

## State proof files

A header commits to the state by the root of a Merkle Patricia trie. The nodes
that prove an account hold the hashes of everything beside its path, so one
proof takes the whole state. A **state proof file** keeps enough of the tries
over a window of blocks to put any proof together, after each of its blocks and
after the one before them, from 256 rows of nodes and the leaves near the key.
The rest comes from the corpus's packs.

`leani archive generate state-proofs` writes it as a file of kind `10`, named
`{network}-state-proofs-{first era:05}-{last era:05}-{root}.proofs`. Its
records, pages, checks and content root are those of a pack that is whole, with
places for versions. Its keys start with the byte `3`:

| Key after its first byte | Versions | Value |
|---|---|---|
| a trie's number, the first byte of a hashed key, `0`, the rest of that key | the window's start, if the trie has the leaf there, and each block after which it is another | the leaf: an account, or the word in a slot without leading zeros; empty for none |
| a trie's number, a first byte of hashed keys, `1` | the start of each row | a row of nodes |
| `ffffffff`, a contract's address | the window's start | the number of its storage's trie |

A trie's number is a `u32`, big-endian. The accounts' trie is `fffffffe`. A
contract has a trie of its own when 2^20 of its slots or more hold a value
before the window or after a block of it; those are numbered from 0 by address.
A smaller storage is hashed from its slots when a proof asks for it. Pages end
where a pack's do, and also where the trie or the first byte of the hashed keys
changes and before the list of contracts. A window without any state has no
file.

An account is a flags byte (bit 0 a storage root, bit 1 a code hash), its nonce
as a varint, its balance as a length byte and big-endian bytes, then the hashes
the flags name. Without a flag it has no storage or no code.

A **row** holds the nodes four nibbles down that share a first byte: 256 of
them, by the second byte of the keys below, as they are at the row's start,
then each change of one up to the next row. The first row starts where the
first of its nodes does. A change is the distance in places from the one before
it, or from the row's start, as a varint, the second byte and the node; those at
one place come by second byte. The first place with a change after 56 KiB of
them starts the next row, whose nodes are those after it. A node is a byte and
what it stands for:

| Byte | Node | Followed by |
|---|---|---|
| `0` | none | |
| `1` | a branch four nibbles down | its hash |
| `2` | any other branch | how many nibbles lead to it, one byte, the first hashed key below it, and the branch as its parent holds it, behind its length as a varint |
| `3` | a single leaf | its hashed key and its value as the trie holds it, in RLP, behind its length as a varint |

A reader takes the row of each first byte, which hash to the root, and the
leaves that share two bytes with the key it proves, which hash to the nodes on
the key's way. The root must be the state root of the block's header.

A build compares the root after every block with the block's header, so a
finished file also shows that each balance, nonce, slot and code hash the packs
hold for its blocks is the chain's. A corpus that continues a base has no header
of the base's last block, whose root is left unchecked and whose state is not
proven. The file depends on the window's state alone and does not grow: another
window takes another build.

`state-proofs.json`, next to the file in the corpus's `state-proofs/`, lists it
as `periods.json` lists a file, in `file`, with
`"format": "leani.retro-bal.state-proofs.v1"`. No release names it, and
`leani archive verify` passes over it: a node compares each proof with the
header before it answers.

## Hash locator

A locator maps transaction and block hashes to their block and position: 256
bucket files, `00.loc` to `ff.loc`, by a hash's first byte. Each is an array
of 16-byte entries sorted by their first eight bytes: the hash's bytes 1 to
8, the block number (`u32`), the transaction's position in the block
(`u16`) and the kind (`u16`, `0` a transaction, `1` a block), little-endian.
Eight bytes of a hash may match another's, so a lookup checks each candidate
against its block.

A locator is split by era into at most four segments, each with its own
256 buckets: the years of 320 eras before the head's, the periods of 32 eras
of its year before its period, the eras of its period before the head, and
the head era, which a release that lists an open era publishes again as that
era grows. A release publishes it under `locator/` with a manifest:

```json
{
  "format": "leani.archive.locator.v1",
  "segments": [
    {
      "first_era": 0,
      "last_era": 3199,
      "buckets": [{ "name": "00000-03199/00-<digest>.loc", "bytes": 239000000, "digest": "0x…" }],
      "roots": ["0x…"],
      "hashes": { "name": "00000-03199/hashes-<digest>.loc", "bytes": 29900000, "digest": "0x…" }
    }
  ]
}
```

A node reads a bucket by range and checks what it read. A bucket is hashed
by chunks of 4,096 entries (64 KiB), the last one shorter, and the chunk
hashes by groups of 64; each hash is the blake3 hash of its chunk or of its
group's chunk hashes. `roots` lists, bucket by bucket, the blake3 hash of
the bucket's group hashes. The segment's `hashes` file holds every bucket's
group hashes in the order of the buckets, then every bucket's chunk hashes
in the same order, 32 bytes each, so a hash's place follows from the sizes
of the buckets. A lookup reads whole chunks, the chunk hashes of their
groups and, once, the bucket's group hashes, and refuses bytes that do not
hash as the manifest says. A manifest is refused when its segments are out
of order or share an era, a segment has other than 256 buckets or roots, a
bucket is larger than 1 TiB, or the hashes are not as long as the buckets'.
A lookup that finds more than 64 entries of one key fails.

## Releases

A corpus served for remote reads comes with `release.json` at its root, one
generation of it, and `release.json.sig`:

```json
{
  "format": "leani.archive.release.v1",
  "chain_id": 1,
  "genesis_hash": "0x…",
  "sequence": 1795392000,
  "created": 1795392000,
  "head": { "block": 26411007, "hash": "0x…" },
  "corpus": { "name": "manifest-<digest>.json", "bytes": 1312, "digest": "0x…" },
  "periods": { "name": "periods/periods-<digest>.json", "bytes": 90, "digest": "0x…" },
  "logs": { "name": "logs/manifest-<digest>.json", "bytes": 88, "digest": "0x…" },
  "provenance": { "leani": "…", "commit": "…", "anchor": "<block> <hash>" }
}
```

`packs`, when the release has one, is the packs' part, published in `packs/`:
its packs end at or below `head`, and a reader takes the eras after them from
the corpus. A reader that does not know the field reads the eras and periods.
The periods' part of a release with packs lists its address indexes and the
base the corpus continues, and no other file.

`locator`, when the release has one, is the hash locator's part, published in
`locator/`; a release without a locator leaves the field out.

`open`, when the release has one, is the part of the era its publisher is
writing, `open-<digest>.json` at the root: a corpus manifest of the era's
runs up to the block the replay anchored, whose `base` names the corpus's
last file. A reader refuses one that does not continue that file for the
same accounts and piece size or that lists more than the runs of one era,
and reads its runs as the corpus's last files. The periods,
the logs and the indexes end with the corpus's whole eras, and the locator
covers the open era's blocks as well: a release that only extends the open
era changes its locator and no other part.

`open_blocks`, when the release has it, lists the headers, transactions and
receipts of the open era's runs as eraE files: one `{ "name", "pieces" }` for
each run of `open`, in their order, published in `erae/open/`. `name` is
`<network>-<first block>-<last block>-<first four bytes of the last block's
hash>.erae`, and `pieces` how many pieces, `<name>.0000` on, the file is
stored as, 0 for a whole file. A reader refuses a list that is not of one
file for each run, and checks each block it reads from them against the hash
the run's state file gives the block.

`head` is the corpus's last block, which ends a whole era, at or below the
block its replay anchored it at, and its hash. Each part is a manifest named
by the blake3 hash of its bytes, its digest, so a cache may keep it for good;
a reader refuses a part of another name, size or digest, a corpus manifest
that does not end at `head`, and a periods or logs manifest of another chain
or past `head`. Only `release.json` and its signature change between
generations, and a server replaces them last.

Each line of `release.json.sig` is a signer's address and its 65-byte EIP-191
personal-message signature of the release's bytes, both in hex, separated by
a space. A line counts only when its signature recovers to the address it
names, so a stale or malformed line counts for no one; a reader takes at most
4 KiB of lines, and counts a release once a threshold of distinct signers it
trusts have lines that count. `leani archive sign` writes a signer's line and
keeps the lines of the other signers that still count.

A node keeps the sequence and digest of the newest release it read, by chain
and by the signers and threshold it trusts, in its data directory as
`archive/releases.json`, once every part of the release checked, and refuses
an older release or another of the same sequence: a server or mirror cannot
hand back a generation the publisher replaced, even after the node restarts,
nor answer with a second release of one sequence.

## Reader limits

A reader refuses a file past any of these limits, or in a form no writer
writes, so what it accepts holds one content in one encoding and what a read
holds in memory is bounded:

| What | Limit |
|---|---|
| A footer's payload | 1 MiB |
| The index tops a read takes at open | 4 MiB |
| An index page, decoded | 1 MiB, at most 4 levels deep |
| A record read whole, which one of a pack's pages is not | 64 MiB |
| A unit, decoded | 64 MiB |
| A reads chunk, decoded | 64 MiB |
| A group | at least one change, and no more changes than its bytes can hold (3 bytes each at least) |
| Preimages | only on storage keys, at most 32 per group or slot, each at most 256 bytes, bytewise without repeats |
| A log | at most 3 topics after its first |
| An owner unit | each owner's key ordinals strictly increasing |
| A footer | each section once |
| `manifest.json`, `periods.json`, `packs.json` | 64 MiB |
| A `.sig` file | 4 KiB |
| A manifest's `piece_bytes` | 1 MiB to 4 GiB, at most 10,000 pieces per file |
| An index bundle | its listed size, at most 4 GiB |
| A pack's page of any sort, decoded | 1 MiB |
| A pack's index or root page | at most 1,024 children, the top 32,768 |

## Replay state

`leani archive generate corpus --state` keeps the latest value of every account, slot and code
in a directory of its own: immutable sorted runs (`*.run`), a `MANIFEST` that
names them together with the state's head, and a `LOCK` that one process
holds. Each commit adds a run; runs merge as they accumulate and fold into a
base split by key range, so the directory stays close to the size of the live
state. The manifest is replaced atomically: after a crash the state is at its
last commit, and files the manifest does not name are deleted. The format is
internal to a build: a directory in another format is refused, and a new
state starts from genesis, or with `--base` from a base, whose accounts,
slots, code and last 256 block hashes it takes before the replay executes
the blocks after it.

## Trust

Before Amsterdam no header commits to an access list, so a corpus is a
trusted dataset. The replay that writes it checks every block's gas used,
receipts root (from Byzantium), logs bloom and requests hash, and from
Amsterdam the access list hash, against the block's header. It does not
recompute state roots: each block record carries the header's, against which
`eth_getProof` answers can check any value, and a build of a
[state proof file](#state-proof-files) every value of its blocks.

A node takes a block's header, transactions and receipts from its history
sources, such as an eraE mirror, and counts them for a block the corpus
holds only when the block's hash is the one the corpus's header chunks
give it, which its signed roots cover.

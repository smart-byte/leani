---
title: Known limitations
description: Know Leani's current production boundaries, unsupported behavior, and explicit operator obligations before deploying it.
section: operations
order: 0
audience:
  - app-developer
  - operator
  - processor-author
status: preview
sidebar:
  badge:
    text: Read first
    variant: caution
---

The current release is intended for evaluation, processor development,
reproducible backfills, and guarded application integrations with an
independent fallback.

- [Archive mode](/docs/guides/archive-mode/) is experimental. For history,
  you trust the publisher whose release you accept. Cold reads need bandwidth
  and can outlast an application timeout. Check `leani_archiveStatus` for
  coverage and [RPC trade-offs](/docs/concepts/capability-boundary/) before
  switching an existing client.
- The beacon light client starts from a checkpoint you trust. State past the
  archive head depends on recent proofs or verified block access lists from
  Amsterdam on. Gaps are possible. A configured `account-state` processor
  keeps only selected values. `eth_getProof` needs a proof from a peer or
  configured endpoint that matches a verified state root at a retained
  block, or a local archive with
  [state proofs](/docs/guides/archive-mode/#prove-old-state) of the block.
  Other local indexes cannot produce it. See
  [state reads](/docs/reference/ethereum-json-rpc/#state-reads).
- Leani holds no wallet keys. By default it broadcasts signed transactions to
  public peers. Use a private relay if needed. Pending filters can report
  transactions this node sent, with no view of the wider mempool.
- Xatu rows are trusted public dataset input. Sparse EraE material verifies
  execution commitments but still depends on an external catalog until the
  planned consensus-root anchoring is complete. Source trust is exposed and
  must not be described as fully trustless history.
- Raw RPC history is post-merge exact. Ommer-aware pre-merge exactness is
  deferred.
- Historical state alone does not supply raw transactions or receipts.
  Supply a history source for those queries. Pruned material must be reacquired.
- The native browser SDK requires same-origin hosting or an application-owned
  reverse proxy with an explicit CORS policy, and the page's origin in
  `api.allowed_origins`.
- Mainnet multi-day soak, chaos, abrupt-power-loss, broad cross-source parity,
  and every advertised host sweep remain release gates for a production claim.
- JSON-RPC has no built-in access control, and the API bearer is the only
  credential for admin routes. A bind beyond loopback needs the API bearer or
  an explicit `allow_unauthenticated_remote` opt-in; such deployments must
  still use a trusted network or authenticated reverse proxy and must not
  expose admin/debug endpoints publicly.

Treat this page and the [release process](https://leani.dev/docs/contributing/releasing/) as the public scope
boundary for the current release.

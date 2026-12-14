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

- [Archive mode](/docs/guides/archive-mode/) serves the historical range
  covered by the configured corpus. `eth_getBalance`, `eth_getStorageAt`,
  `eth_getCode`, `eth_getTransactionCount`, and `eth_call` answer only for
  state the `account-state` processor holds, from the chain's first Amsterdam
  block on, or that a `rpc.proof_endpoints` endpoint proves at a retained
  block, or, with an `[archive]` table, that its corpus holds. `eth_getProof` answers only
  with a proof from `rpc.state_from_peers` or `rpc.proof_endpoints` that leads
  to the verified state root of a block consensus attested; the local state
  indexes do not serve proofs. Calls, gas estimates and traces run on that state; see
  [state reads](/docs/reference/ethereum-json-rpc/#state-reads).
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

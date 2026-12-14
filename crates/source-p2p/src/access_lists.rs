//! Block access lists over eth/71 (EIP-8159): asked of the peers whose
//! sessions carry them, checked against each header's
//! `block_access_list_hash`, and attached to their frames as state diffs.

use std::time::{Duration, Instant};

use alloy_consensus::Header;
use alloy_primitives::{B256, B512, Bytes, Sealable, keccak256};
use futures::{StreamExt, stream};
use leani_primitives::{BlockFrame, Capability, Material, StateDiff};
use leani_source_api::{DataRequest, SourceBudget, SourceError};
use reth_network::{PeerRequest, types::GetBlockAccessLists};
use reth_network_p2p::{download::DownloadClient as _, priority::Priority};
use tokio_util::sync::CancellationToken;
use tracing::debug;

use crate::{
    DirectPeer, ExpectationTrust, MaterialRequestPolicy, P2pError, P2pSession, PeerMaterialKind,
    RethP2pSource, await_direct_peer_response, direct_peer_request_limit,
    effective_material_concurrency, fetch_complete, pick, push_normalized_frame,
    record_request_error, retry_pause, reward_verified_material_peer,
};

impl RethP2pSource {
    /// Attach the verified block access lists of `headers` to their `frames`
    /// when `request` requires state diffs.
    #[allow(clippy::too_many_arguments)]
    pub(super) async fn with_access_lists(
        &self,
        session: &P2pSession,
        headers: &[Header],
        frames: Vec<BlockFrame>,
        request: &DataRequest,
        priority: Priority,
        budget: SourceBudget,
        cancellation: &CancellationToken,
    ) -> Result<Vec<BlockFrame>, P2pError> {
        if !request.required.contains(Capability::StateDiffs) {
            return Ok(frames);
        }
        self.attach_state_diffs(session, headers, frames, priority, budget, cancellation)
            .await
    }

    /// Attach the verified block access lists of `headers` to their `frames`.
    /// A block from before Amsterdam has none: its frame keeps state diffs
    /// missing.
    pub(super) async fn attach_state_diffs(
        &self,
        session: &P2pSession,
        headers: &[Header],
        mut frames: Vec<BlockFrame>,
        priority: Priority,
        budget: SourceBudget,
        cancellation: &CancellationToken,
    ) -> Result<Vec<BlockFrame>, P2pError> {
        let hashes = headers.iter().map(Sealable::hash_slow).collect::<Vec<_>>();
        let policy = MaterialRequestPolicy {
            concurrency: budget.max_in_flight_requests,
            priority,
        };
        let lists = self
            .fetch_access_lists_batched(session, headers, &hashes, policy, cancellation)
            .await?;
        attach_access_lists(&mut frames, &hashes, lists)?;
        // The frames grew by their lists: they must still fit the budget.
        let mut checked = Vec::with_capacity(frames.len());
        let mut total_bytes = 0;
        for frame in frames {
            push_normalized_frame(&mut checked, frame, &mut total_bytes, budget)?;
        }
        Ok(checked)
    }

    /// The verified block access lists of `headers`, whose hashes are
    /// `hashes`, by block: `None` for a block from before Amsterdam.
    async fn fetch_access_lists_batched(
        &self,
        session: &P2pSession,
        headers: &[Header],
        hashes: &[B256],
        policy: MaterialRequestPolicy,
        cancellation: &CancellationToken,
    ) -> Result<Vec<Option<Vec<StateDiff>>>, P2pError> {
        let wanted = headers
            .iter()
            .enumerate()
            .filter_map(|(index, header)| header.block_access_list_hash.map(|_| index))
            .collect::<Vec<_>>();
        let mut lists = vec![None; headers.len()];
        let concurrency = effective_material_concurrency(
            session.fetch.num_connected_peers(),
            self.config.material_request_concurrency,
            policy.concurrency,
        );
        let requests = wanted
            .chunks(self.config.material_request_blocks.max(1))
            .map(<[usize]>::to_vec)
            .collect::<Vec<_>>();
        let mut outcomes = stream::iter(requests)
            .map(|indices| async move {
                let (headers, hashes) = (pick(headers, &indices), pick(hashes, &indices));
                let result = fetch_complete(indices.len(), |offset| {
                    self.fetch_access_lists(
                        session,
                        &headers[offset..],
                        &hashes[offset..],
                        policy,
                        cancellation,
                    )
                })
                .await;
                (indices, result)
            })
            .buffered(concurrency);
        let mut single = Vec::new();
        while let Some((indices, result)) = outcomes.next().await {
            match result {
                Ok((_, served)) => {
                    for (index, list) in indices.into_iter().zip(served) {
                        lists[index] = Some(list);
                    }
                }
                // A single block would wait for an eth/71 peer again.
                Err(
                    error @ (P2pError::Cancelled
                    | P2pError::Source(_)
                    | P2pError::Timeout {
                        component: "direct peer availability",
                    }),
                ) => return Err(error),
                Err(error) if indices.len() > 1 => {
                    debug!(
                        blocks = indices.len(),
                        %error,
                        "splitting an unsuccessful block access list request into single blocks"
                    );
                    single.extend(indices);
                }
                Err(error) => return Err(error),
            }
        }
        let mut recovered = stream::iter(single)
            .map(|index| async move {
                let result = self
                    .fetch_access_lists(
                        session,
                        std::slice::from_ref(&headers[index]),
                        std::slice::from_ref(&hashes[index]),
                        policy,
                        cancellation,
                    )
                    .await;
                (index, result)
            })
            .buffered(concurrency);
        while let Some((index, result)) = recovered.next().await {
            let (_, mut served) = result?;
            lists[index] = served.pop();
        }
        Ok(lists)
    }

    /// A verified prefix of the block access lists of `headers`, whose
    /// hashes are `hashes`, from one eth/71 peer, and that peer. Every header
    /// carries a `block_access_list_hash`.
    async fn fetch_access_lists(
        &self,
        session: &P2pSession,
        headers: &[Header],
        hashes: &[B256],
        policy: MaterialRequestPolicy,
        cancellation: &CancellationToken,
    ) -> Result<(B512, Vec<Vec<StateDiff>>), P2pError> {
        let attempts = if headers.len() > 1 {
            1
        } else {
            self.config.retries
        };
        let mut last_error = None;
        for attempt in 0..attempts {
            let queued_at = Instant::now();
            let connected_peers = session.fetch.num_connected_peers();
            let request_limit = effective_material_concurrency(
                connected_peers,
                self.config.material_request_concurrency,
                policy.concurrency,
            );
            let per_peer_limit = direct_peer_request_limit(request_limit, connected_peers);
            let mut lease = self
                .network
                .direct_peers
                .acquire(
                    PeerMaterialKind::AccessLists,
                    per_peer_limit,
                    self.config
                        .request_timeout
                        .saturating_mul(4)
                        .min(self.config.peer_wait_timeout),
                    cancellation,
                )
                .await?;
            let peer_id = lease.peer.peer_id;
            let permit = self
                .network
                .request_gate
                .acquire(policy.priority, cancellation)
                .await?;
            self.config
                .network_telemetry
                .request_started(queued_at.elapsed());
            let request_started_at = Instant::now();
            let response = request_direct_access_lists(
                &lease.peer,
                hashes,
                self.config.request_timeout,
                cancellation,
            )
            .await
            .and_then(|lists| verified_access_lists(headers, lists));
            drop(permit);
            match response {
                Ok(lists) => {
                    lease.succeeded();
                    self.network.peer_store.record_success(
                        peer_id,
                        PeerMaterialKind::AccessLists,
                        headers[lists.len() - 1].number,
                        request_started_at.elapsed(),
                    );
                    reward_verified_material_peer(&session.handle, peer_id).await;
                    self.config.network_telemetry.request_succeeded();
                    return Ok((peer_id, lists));
                }
                Err(error @ (P2pError::Cancelled | P2pError::Source(_))) => return Err(error),
                Err(error) => {
                    // A list hashing to its header's commitment is verified
                    // material, so any other one proves the peer invalid.
                    self.network.penalize_response(
                        &mut lease,
                        &error,
                        ExpectationTrust::Verified,
                        |peer_id| session.handle.ban_peer(peer_id),
                    );
                    record_request_error(&self.config.network_telemetry, &error);
                    last_error = Some(error);
                }
            }
            if attempt.saturating_add(1) < attempts {
                retry_pause(self.config.retry_backoff, cancellation).await?;
            }
        }
        Err(last_error.unwrap_or_else(|| P2pError::Request {
            component: "block access lists",
            detail: "retry budget exhausted".to_owned(),
        }))
    }
}

async fn request_direct_access_lists(
    peer: &DirectPeer,
    hashes: &[B256],
    timeout: Duration,
    cancellation: &CancellationToken,
) -> Result<Vec<Option<Bytes>>, P2pError> {
    let (sender, receiver) = tokio::sync::oneshot::channel();
    peer.messages
        .try_send(PeerRequest::GetBlockAccessLists {
            request: GetBlockAccessLists(hashes.to_vec()),
            response: sender,
        })
        .map_err(|error| P2pError::Request {
            component: "block access lists",
            detail: format!("could not queue direct request: {error:?}"),
        })?;
    let response =
        await_direct_peer_response(receiver, timeout, cancellation, "block access lists").await?;
    Ok(response.0)
}

/// The served prefix of `lists`, each checked against its header's
/// `block_access_list_hash` and split into one state diff per account. A
/// block the peer lacks (EIP-8159's empty entry) ends the prefix.
pub(super) fn verified_access_lists(
    headers: &[Header],
    lists: Vec<Option<Bytes>>,
) -> Result<Vec<Vec<StateDiff>>, P2pError> {
    if lists.len() > headers.len() {
        return Err(P2pError::InvalidResponse(format!(
            "{} block access lists answer {} requested blocks",
            lists.len(),
            headers.len()
        )));
    }
    let mut verified = Vec::with_capacity(lists.len());
    for (header, list) in headers.iter().zip(lists) {
        let Some(raw) = list else {
            break;
        };
        let expected = header.block_access_list_hash.ok_or_else(|| {
            P2pError::InvalidConfig(format!(
                "block {} predates block access lists",
                header.number
            ))
        })?;
        if keccak256(&raw) != expected {
            return Err(P2pError::InvalidResponse(format!(
                "block {} access list does not hash to its header's",
                header.number
            )));
        }
        // The bytes are the block's committed list, so a list that does not
        // decode means a newer encoding than this build's, not a bad peer.
        let diffs = StateDiff::from_block_access_list(&raw).map_err(|error| {
            P2pError::Source(SourceError::SchemaDrift {
                expected: leani_primitives::ACCOUNT_CHANGES_SCHEMA.to_owned(),
                actual: format!("block {}: {error}", header.number),
            })
        })?;
        verified.push(diffs);
    }
    if verified.is_empty() {
        return Err(P2pError::IncompleteResponse {
            component: "block access lists",
            returned: 0,
            expected: headers.len(),
        });
    }
    Ok(verified)
}

/// Set the state diffs of the frames whose blocks have `hashes`, in order, to
/// their lists; a block without one keeps its missing state diffs.
pub(super) fn attach_access_lists(
    frames: &mut [BlockFrame],
    hashes: &[B256],
    lists: Vec<Option<Vec<StateDiff>>>,
) -> Result<(), P2pError> {
    if frames.len() != hashes.len()
        || frames
            .iter()
            .zip(hashes)
            .any(|(frame, hash)| B256::from(frame.block.hash) != *hash)
    {
        return Err(P2pError::InvalidResponse(
            "block access lists do not follow their frames".to_owned(),
        ));
    }
    for (frame, list) in frames.iter_mut().zip(lists) {
        if let Some(diffs) = list {
            frame.state_diffs = Material::Complete(diffs);
            for provenance in &mut frame.provenance {
                provenance.projection.push("state_diffs".to_owned());
            }
        }
    }
    Ok(())
}

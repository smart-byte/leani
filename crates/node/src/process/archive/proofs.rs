//! `leani archive proofs`: the zkVM proofs Ethproofs publishes for a
//! corpus's blocks, checked by verifiers the operator chose and bound to the
//! block hashes the corpus holds.

use std::{
    collections::{BTreeMap, BTreeSet},
    path::{Path, PathBuf},
    time::Duration,
};

use alloy_primitives::B256;
use anyhow::{Context, Result, bail, ensure};
use leani_retro_bal::{EraFile, Manifest};
use serde::Deserialize;
use tracing::{info, warn};

use super::{Exit, read_corpus};

/// Bytes of a block's proof listing at most: a dozen proofs take a few
/// kilobytes each.
const MAX_LISTING_BYTES: usize = 1 << 20;
/// Bytes of one proof or verifying key at most; Ethproofs serves proofs of
/// a few megabytes.
const MAX_DOWNLOAD_BYTES: usize = 64 << 20;
/// Proofs of one block listed at once, more than any block has.
const PAGE_SIZE: u32 = 50;
const REQUEST_TIMEOUT: Duration = Duration::from_secs(120);
const VERIFY_TIMEOUT: Duration = Duration::from_secs(600);
/// Bytes of a verifier's output read at most: its verdict is one line of
/// JSON.
const MAX_VERDICT_BYTES: u64 = 1 << 20;

#[derive(Deserialize)]
struct Listing {
    rows: Vec<Listed>,
}

#[derive(Deserialize)]
struct Listed {
    proof_id: u64,
    proof_status: String,
    cluster_version: ClusterVersion,
}

#[derive(Deserialize)]
struct ClusterVersion {
    zkvm_version: ZkvmVersion,
}

#[derive(Deserialize)]
struct ZkvmVersion {
    zkvm: Zkvm,
}

#[derive(Deserialize)]
struct Zkvm {
    slug: String,
}

/// What a verifier prints for a proof.
#[derive(Debug, Deserialize)]
struct Verdict {
    valid: bool,
    block_hash: Option<B256>,
}

/// Count, for each block from `from_block` through `to_block`, the zkVMs
/// whose proof on `ethproofs` the zkVM's verifier in `verifiers` accepts
/// for the block hash `corpus` holds; fail when a block has fewer than
/// `min_zkvms`.
pub(super) async fn proofs(
    corpus: &Path,
    from_block: u64,
    to_block: u64,
    verifiers: &BTreeMap<String, PathBuf>,
    min_zkvms: usize,
    ethproofs: &str,
) -> Result<Exit> {
    ensure!(from_block <= to_block, "--from-block is past --to-block");
    let manifest = read_corpus(corpus)?;
    let client = reqwest::Client::builder()
        .timeout(REQUEST_TIMEOUT)
        .build()?;
    let scratch = tempfile::tempdir()?;
    let mut era: Option<(String, EraFile)> = None;
    let mut short = Vec::new();
    for number in from_block..=to_block {
        let hash = block_hash(corpus, &manifest, &mut era, number)?;
        let url =
            format!("{ethproofs}/api/blocks/{number}/proofs?page_index=0&page_size={PAGE_SIZE}");
        let listing: Listing =
            serde_json::from_slice(&download(&client, &url, MAX_LISTING_BYTES).await?)
                .with_context(|| format!("the proofs Ethproofs lists for block {number}"))?;
        let mut listed = BTreeSet::new();
        let mut proven = BTreeSet::new();
        for proof in listing
            .rows
            .iter()
            .filter(|row| row.proof_status == "proved")
        {
            let zkvm = &proof.cluster_version.zkvm_version.zkvm.slug;
            listed.insert(zkvm.as_str());
            let Some(verifier) = verifiers
                .get(zkvm)
                .filter(|_| !proven.contains(zkvm.as_str()))
            else {
                continue;
            };
            match check(&client, ethproofs, proof.proof_id, verifier, scratch.path()).await {
                Ok(Verdict {
                    valid: true,
                    block_hash: Some(claimed),
                }) if claimed == hash => {
                    proven.insert(zkvm.as_str());
                }
                Ok(verdict) => warn!(
                    block = number,
                    zkvm,
                    proof = proof.proof_id,
                    ?verdict,
                    "a proof does not prove the corpus's block"
                ),
                Err(error) => warn!(
                    block = number,
                    zkvm,
                    proof = proof.proof_id,
                    error = format!("{error:#}"),
                    "a proof was not checked"
                ),
            }
        }
        info!(block = number, %hash, ?listed, ?proven, "proofs");
        if proven.len() < min_zkvms {
            short.push(number);
        }
    }
    if let Some(first) = short.first() {
        bail!(
            "{} of {} blocks, the first {first}, have fewer than {min_zkvms} zkVMs whose \
             proofs verify for the corpus's block",
            short.len(),
            to_block - from_block + 1
        );
    }
    Ok(Exit::Success)
}

/// The hash of block `number` in the corpus's headers, from `era` when it
/// holds the block, which is kept open for the next.
fn block_hash(
    corpus: &Path,
    manifest: &Manifest,
    era: &mut Option<(String, EraFile)>,
    number: u64,
) -> Result<B256> {
    let file = manifest
        .files
        .iter()
        .find(|file| (file.first_block..=file.last_block).contains(&number))
        .with_context(|| format!("the corpus does not hold block {number}"))?;
    if era.as_ref().is_none_or(|(name, _)| *name != file.name) {
        let opened = EraFile::open(&corpus.join(&file.name), &file.root)?;
        *era = Some((file.name.clone(), opened));
    }
    let (_, opened) = era.as_ref().context("an era file")?;
    let (hash, _, _) = opened
        .header(number, &leani_retro_bal::RecordCache::new(0))?
        .with_context(|| format!("{} holds no header of block {number}", file.name))?;
    Ok(B256::from(hash.0))
}

/// Download proof `id` and its verifying key into `scratch` and run
/// `verifier` on them.
async fn check(
    client: &reqwest::Client,
    ethproofs: &str,
    id: u64,
    verifier: &Path,
    scratch: &Path,
) -> Result<Verdict> {
    use tokio::io::AsyncReadExt as _;

    let (proof, key) = (scratch.join("proof"), scratch.join("vk"));
    for (path, url) in [
        (&proof, format!("{ethproofs}/api/proofs/download/{id}")),
        (
            &key,
            format!("{ethproofs}/api/verification-keys/download/{id}"),
        ),
    ] {
        tokio::fs::write(path, download(client, &url, MAX_DOWNLOAD_BYTES).await?).await?;
    }
    let mut child = tokio::process::Command::new(verifier)
        .arg(&proof)
        .arg(&key)
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::null())
        .kill_on_drop(true)
        .spawn()
        .with_context(|| format!("run {}", verifier.display()))?;
    let output = child.stdout.take().context("the verifier's output")?;
    let mut stdout = Vec::new();
    let run = async {
        output
            .take(MAX_VERDICT_BYTES + 1)
            .read_to_end(&mut stdout)
            .await?;
        if stdout.len() as u64 > MAX_VERDICT_BYTES {
            // A child left writing to a pipe no one reads never exits.
            child.kill().await?;
            bail!(
                "{} printed more than {MAX_VERDICT_BYTES} bytes",
                verifier.display()
            );
        }
        Ok(child.wait().await?)
    };
    let status = tokio::time::timeout(VERIFY_TIMEOUT, run)
        .await
        .with_context(|| format!("{} took over {VERIFY_TIMEOUT:?}", verifier.display()))??;
    ensure!(
        status.success(),
        "{} exited with {status}",
        verifier.display()
    );
    let stdout = String::from_utf8_lossy(&stdout);
    let line = stdout
        .lines()
        .rfind(|line| !line.trim().is_empty())
        .with_context(|| format!("{} printed no verdict", verifier.display()))?;
    serde_json::from_str(line).with_context(|| format!("{} printed {line}", verifier.display()))
}

/// The body at `url`, refused past `limit` bytes.
async fn download(client: &reqwest::Client, url: &str, limit: usize) -> Result<Vec<u8>> {
    let mut response = client.get(url).send().await?.error_for_status()?;
    let mut body = Vec::new();
    while let Some(chunk) = response.chunk().await? {
        ensure!(
            body.len() + chunk.len() <= limit,
            "{url} serves more than {limit} bytes"
        );
        body.extend_from_slice(&chunk);
    }
    Ok(body)
}

#[cfg(test)]
mod tests {
    use std::{collections::BTreeMap, os::unix::fs::PermissionsExt as _};

    use axum::{Json, Router, extract::Path as Segment, routing::get};

    use super::*;
    use crate::process::archive::tests::{corpus, hash};

    /// Block 5 has proofs of three zkVMs: alpha's proves it, beta's proves
    /// another block, gamma's is still queued. Only alpha counts, so one
    /// zkVM is enough and two are not.
    #[tokio::test]
    async fn a_block_counts_the_zkvms_whose_proofs_verify_for_its_hash() {
        let directory = tempfile::tempdir().expect("tempdir");
        let corpus = corpus(directory.path(), 1);
        let row = |id: u64, status: &str, zkvm: &str| {
            serde_json::json!({
                "proof_id": id,
                "proof_status": status,
                "cluster_version": {"zkvm_version": {"version": "1.0.0", "zkvm": {"slug": zkvm}}},
            })
        };
        let listing = serde_json::json!({
            "rows": [row(1, "proved", "alpha"), row(2, "proved", "beta"), row(3, "queued", "gamma")],
            "rowCount": 3,
        });
        let router = Router::new()
            .route(
                "/api/blocks/{number}/proofs",
                get(move |Segment(number): Segment<u64>| {
                    let listing = listing.clone();
                    async move {
                        Json(if number == 5 {
                            listing
                        } else {
                            serde_json::json!({"rows": [], "rowCount": 0})
                        })
                    }
                }),
            )
            .route(
                "/api/proofs/download/{id}",
                get(|Segment(id): Segment<u64>| async move { format!("proof-{id}") }),
            )
            .route(
                "/api/verification-keys/download/{id}",
                get(|Segment(id): Segment<u64>| async move { format!("vk-{id}") }),
            );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind");
        let ethproofs = format!("http://{}", listener.local_addr().expect("address"));
        tokio::spawn(async move { axum::serve(listener, router).await });

        let verifier = directory.path().join("verify.sh");
        std::fs::write(
            &verifier,
            format!(
                "#!/bin/sh\n\
                 proof=$(cat \"$1\"); test \"$(cat \"$2\")\" = \"vk-${{proof#proof-}}\" || exit 1\n\
                 case \"$proof\" in\n\
                 proof-1) echo '{{\"valid\":true,\"block_hash\":\"{}\"}}' ;;\n\
                 proof-2) echo '{{\"valid\":true,\"block_hash\":\"0x{}\"}}' ;;\n\
                 esac\n",
                alloy_primitives::B256::from(hash(5).0),
                "11".repeat(32),
            ),
        )
        .expect("verifier");
        std::fs::set_permissions(&verifier, std::fs::Permissions::from_mode(0o755)).expect("chmod");
        let verifiers: BTreeMap<String, PathBuf> = ["alpha", "beta", "gamma"]
            .into_iter()
            .map(|zkvm| (zkvm.to_owned(), verifier.clone()))
            .collect();
        assert!(
            proofs(&corpus, 5, 5, &verifiers, 1, &ethproofs)
                .await
                .is_ok()
        );
        assert!(
            proofs(&corpus, 5, 5, &verifiers, 2, &ethproofs)
                .await
                .is_err()
        );
        assert!(
            proofs(&corpus, 4, 5, &verifiers, 1, &ethproofs)
                .await
                .is_err(),
            "block 4 has no proofs"
        );
    }
}

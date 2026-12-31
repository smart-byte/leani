//! Signing an archive's release, and publishing a signed one.

use std::{
    collections::BTreeSet,
    fs,
    num::NonZeroUsize,
    path::{Path, PathBuf},
};

use anyhow::{Context, Result, ensure};
use tracing::info;

use super::{
    generate::lock_archive,
    packs::hold_listing,
    read_corpus,
    release::{read_pointer, release_held, replace_synced, unreleased},
    verify::verify_except,
};
use crate::process::Exit;

/// The 32-byte secret key `key_file` holds in hex, readable by its owner
/// alone.
pub(super) fn read_key(key_file: &Path) -> Result<[u8; 32]> {
    use std::os::unix::fs::PermissionsExt as _;
    let mode = fs::metadata(key_file)
        .with_context(|| format!("read {}", key_file.display()))?
        .permissions()
        .mode();
    let shared = mode & 0o077;
    ensure!(
        shared == 0,
        "{} is readable by others than its owner: chmod 600 it",
        key_file.display()
    );
    let text =
        fs::read_to_string(key_file).with_context(|| format!("read {}", key_file.display()))?;
    alloy_primitives::hex::decode(text.trim())
        .ok()
        .and_then(|bytes| bytes.try_into().ok())
        .with_context(|| format!("{} holds no 32-byte key in hex", key_file.display()))
}

/// Verify the archive at `corpus` with its periods and logs corpus, the
/// corpus's own `periods/` and `logs/` unless named, then release and sign
/// it with `key_file` and lay out in `out` what its server stores; nothing
/// is released when verify fails.
pub(super) fn publish(
    corpus: &Path,
    periods: Option<&Path>,
    logs: Option<&Path>,
    locator: Option<&Path>,
    key_file: &Path,
    out: &Path,
    jobs: NonZeroUsize,
) -> Result<Exit> {
    let within = |name: &str| Some(corpus.join(name)).filter(|path| path.is_dir());
    let (own_periods, own_logs, own_locator) =
        (within("periods"), within("logs"), within("locator"));
    let layout = leani_archive::Layout {
        corpus,
        periods: periods.or(own_periods.as_deref()),
        logs: logs.or(own_logs.as_deref()),
        locator: locator.or(own_locator.as_deref()),
    };
    // What would fail after verify fails before it.
    read_key(key_file)?;
    read_corpus(corpus)?
        .anchor
        .context("the corpus has no anchor: replay it to a block whose hash is known")?;
    ensure!(
        !layout.holds(out),
        "{} holds the files to publish: lay them out in another directory",
        out.display()
    );
    if layout.periods.is_none() {
        tracing::warn!("publishing no periods: a node reads a key through every era");
    }
    let _lock = lock_archive(corpus)?;
    let _packs = hold_listing(corpus)?;
    let left_out = match layout.periods {
        Some(periods) => unreleased(corpus, periods)?,
        None => BTreeSet::new(),
    };
    if !matches!(
        verify_except(
            corpus,
            layout.periods,
            layout.logs,
            None,
            jobs,
            None,
            &left_out
        )?,
        Exit::Success
    ) {
        tracing::error!("a file failed verify: nothing was released");
        return Ok(Exit::Failure);
    }
    release_held(corpus, layout.periods, layout.logs, layout.locator, None)?;
    let release = corpus.join(leani_archive::RELEASE);
    sign_held(key_file, std::slice::from_ref(&release))?;
    let staged = leani_archive::stage(layout, out)?;
    info!(
        out = %out.display(),
        files = staged,
        release = %release.display(),
        "use leani archive upload once enough signers have signed the release and keep the previous release's files"
    );
    Ok(Exit::Success)
}

/// Add `key_file`'s signature to each of `files`, holding the lock of each
/// directory they lie in.
pub(super) fn sign(key_file: &Path, files: &[PathBuf]) -> Result<Exit> {
    let mut dirs: Vec<&Path> = files.iter().filter_map(|file| file.parent()).collect();
    dirs.sort();
    dirs.dedup();
    let _locks = dirs
        .into_iter()
        .map(lock_archive)
        .collect::<Result<Vec<_>>>()?;
    sign_held(key_file, files)
}

fn signature_path(file: &Path) -> PathBuf {
    let mut path = file.to_owned();
    path.as_mut_os_string()
        .push(leani_archive::SIGNATURE_SUFFIX);
    path
}

/// Read both halves of a signed file within the remote reader's limits.
pub(super) fn signed_file(file: &Path) -> Result<(Vec<u8>, Vec<u8>)> {
    Ok((
        read_pointer(file, leani_archive::RELEASE_LIMIT)?,
        read_pointer(&signature_path(file), leani_archive::SIGNATURE_LIMIT)?,
    ))
}

/// Parse an authenticated release, checking both the chain ID and its genesis.
pub(super) fn network_release(network: &str, bytes: &[u8]) -> Result<leani_archive::Release> {
    let chain = leani_chain::ChainRegistry::standard().get(network)?;
    leani_archive::Expected {
        chain_id: chain.chain_id,
        genesis_hash: Some(chain.genesis_hash),
    }
    .parse_release(bytes)
    .map_err(anyhow::Error::msg)
}

/// Check a local signed file without opening the corpus. A named network
/// additionally requires a release bound to that network's genesis.
pub(super) fn verify_signatures(
    file: &Path,
    trust: &leani_archive::Trust,
    network: Option<&str>,
) -> Result<Exit> {
    let (bytes, signatures) = signed_file(file)?;
    trust
        .verify_signatures(&bytes, &signatures)
        .map_err(anyhow::Error::msg)?;
    if let Some(network) = network {
        let release = network_release(network, &bytes)?;
        info!(network, sequence = release.sequence, block = release.head.block, hash = %release.head.hash, "verified release signatures");
    } else {
        info!(file = %file.display(), "verified signatures");
    }
    Ok(Exit::Success)
}

/// [`sign`] for a caller that holds the locks of `files`' directories already.
pub(super) fn sign_held(key_file: &Path, files: &[PathBuf]) -> Result<Exit> {
    let key = read_key(key_file)?;
    for file in files {
        let contents = fs::read(file).with_context(|| format!("read {}", file.display()))?;
        let (signer, line) = leani_archive::sign_manifest(&contents, &key)?;
        let path = signature_path(file);
        let kept = match fs::read_to_string(&path) {
            Ok(text) => text,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => String::new(),
            Err(error) => {
                return Err(error).with_context(|| format!("read {}", path.display()));
            }
        };
        // Other signers' signatures of these bytes stay; stale ones go.
        let mut lines: Vec<(alloy_primitives::Address, String)> = kept
            .lines()
            .filter_map(
                |kept| match leani_archive::manifest_signers(&contents, kept)[..] {
                    [other] if other != signer => Some((other, kept.to_owned())),
                    _ => None,
                },
            )
            .collect();
        lines.push((signer, line));
        lines.sort();
        lines.dedup_by_key(|(signer, _)| *signer);
        let mut text = lines
            .iter()
            .map(|(_, line)| line.as_str())
            .collect::<Vec<_>>()
            .join("\n");
        text.push('\n');
        if text == kept {
            continue;
        }
        replace_synced(&path, text.as_bytes())?;
        info!(file = %file.display(), %signer, cosigners = lines.len() - 1, "signed");
    }
    Ok(Exit::Success)
}

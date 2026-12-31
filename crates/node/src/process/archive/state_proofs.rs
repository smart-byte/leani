//! The proof file of an archive, in its `state-proofs/`: what a node answers
//! `eth_getProof` from at the blocks it spans.

use std::{fs, path::Path};

use alloy_primitives::B256;
use anyhow::{Context, Result, anyhow, bail};
use leani_archive::{
    Archive, PACKS_DIRECTORY, Packs, STATE_PROOFS_DIRECTORY, STATE_PROOFS_FORMAT,
    STATE_PROOFS_MANIFEST, StateProofs,
};
use leani_retro_bal::{
    BLOCKS_PER_ERA, CorpusError, EraFile, Listing, Manifest, PackFile, PackSource, RecordCache,
    build_proofs,
};
use tracing::{info, warn};

use super::{
    network, packs::listed_packs, raise_open_files, read_corpus, release::replace_synced, threads,
};
use crate::{cli::GenerateStateProofs, process::Exit};

/// Where a build of proofs holds its lock.
const LOCK: &str = ".state-proofs.lock";

/// Open files a build needs: a few hundred that leaves wait in, and as many
/// again for a contract's slots.
const OPEN_FILES: u64 = 2_048;

/// Write the proof file of a corpus with packs, as `options` says, and list
/// it in place of the one before it.
pub(super) fn state_proofs(options: GenerateStateProofs) -> Result<Exit> {
    let GenerateStateProofs {
        corpus,
        from_block,
        jobs,
    } = options;
    let manifest = read_corpus(&corpus)?;
    let packs = listed_packs(&corpus)?.context(
        "the corpus has no packs to build proofs from: run leani archive generate packs",
    )?;
    packs.check_corpus(manifest.chain_id, &manifest.files)?;
    let directory = corpus.join(STATE_PROOFS_DIRECTORY);
    fs::create_dir_all(&directory).with_context(|| format!("create {}", directory.display()))?;
    let lock = directory.join(LOCK);
    let lock = fs::File::create(&lock).with_context(|| format!("create {}", lock.display()))?;
    leani_state_replay::retry_busy(|| lock.try_lock()).map_err(|_| {
        anyhow!(
            "another command builds the state proofs in {}",
            directory.display()
        )
    })?;
    let last = packs.files.last().map_or(0, |pack| pack.last_block);
    let (first, own, at) = start(&manifest, &packs, from_block.unwrap_or(last))?;
    let network = network(&manifest)?;
    let stem = format!("{network}-state-proofs-");
    let listing = directory.join(STATE_PROOFS_MANIFEST);
    let held = if listing.try_exists()? {
        let bytes = fs::read(&listing).with_context(|| format!("read {}", listing.display()))?;
        let held: StateProofs = serde_json::from_slice(&bytes)
            .with_context(|| format!("remove {} to build it again", listing.display()))?;
        Some(held.file)
    } else {
        None
    };
    let kept = held.as_ref().map(|held| held.name.as_str());
    remove_others(&directory, &stem, kept)?;
    if let Some(held) = held.filter(|held| (held.first_block, held.last_block) == (first, last)) {
        match Archive::open(&corpus) {
            Ok(_) => {
                info!(file = %held.name, "the state proofs are up to date");
                return Ok(Exit::Success);
            }
            Err(error) => warn!(%error, "the state proofs cannot be read, builds them again"),
        }
    }
    // The state a window starts from is checked with the block before it.
    let missing = (manifest.files.iter())
        .filter(|era| first.saturating_sub(1) <= era.last_block && era.first_block <= last)
        .find(|era| !corpus.join(&era.name).is_file());
    if let Some(era) = missing {
        bail!(
            "{} is not in the corpus: a build reads the state root of every block from its era file",
            era.name
        );
    }
    raise_open_files(OPEN_FILES);
    let opened = (packs.files[at..].iter())
        .map(|pack| PackFile::open_local(&corpus.join(PACKS_DIRECTORY), pack, manifest.chain_id))
        .collect::<Result<Vec<_>, _>>()?;
    let sources: Vec<_> = (opened.iter().enumerate())
        .map(|(n, pack)| {
            if n == 0 && !own {
                PackSource::End(pack)
            } else {
                PackSource::Pack(pack)
            }
        })
        .collect();
    let started = std::time::Instant::now();
    info!(
        first_block = first,
        last_block = last,
        "building the state proofs"
    );
    let eras = format!("{:05}-{:05}", first / BLOCKS_PER_ERA, last / BLOCKS_PER_ERA);
    let file = build_proofs(
        &sources,
        &mut state_roots(&corpus, &manifest),
        &directory,
        &format!("{stem}{eras}"),
        threads(jobs).get(),
    )?;
    info!(
        file = %file.name,
        bytes = file.bytes,
        seconds = started.elapsed().as_secs(),
        "built the state proofs"
    );
    let listed = StateProofs {
        format: STATE_PROOFS_FORMAT.to_owned(),
        file,
    };
    replace_synced(&listing, &serde_json::to_vec_pretty(&listed)?)?;
    remove_others(&directory, &stem, Some(&listed.file.name))?;
    Ok(Exit::Success)
}

/// The first block of the last window whose proofs hold the state after
/// `block`, whether it is the first of a whole pack or the one after its last,
/// and which of `packs` that is.
fn start(manifest: &Manifest, packs: &Packs, block: u64) -> Result<(u64, bool, usize)> {
    let last = packs.files.last().map_or(0, |pack| pack.last_block);
    // The state before a window is proven too where the corpus has its header.
    let own_first = manifest.files.first().map_or(0, |era| era.first_block);
    let proves = |first: u64| first - u64::from(first > own_first);
    // A build goes on over packs of changes, not into another whole one.
    let (n, pack) = (packs.files.iter().enumerate())
        .rfind(|(_, pack)| packs.whole.contains(&pack.name))
        .context("the archive has no whole pack")?;
    [(pack.last_block + 1, false, n), (pack.first_block, true, n)]
        .into_iter()
        .find(|(first, ..)| *first <= last && proves(*first) <= block)
        .with_context(|| {
            format!(
                "proofs start with the last whole pack at the earliest, at block {}",
                proves(pack.first_block)
            )
        })
}

/// The state roots in the headers of the blocks `manifest` lists, which are
/// asked for in order; `None` for a block it does not list.
fn state_roots(
    corpus: &Path,
    manifest: &Manifest,
) -> impl FnMut(u64) -> Result<Option<B256>, CorpusError> {
    let records = RecordCache::new(1 << 20);
    let mut era: Option<EraFile> = None;
    move |block| {
        if era.as_ref().is_none_or(|era| era.last_block() < block) {
            let at = (manifest.files).partition_point(|file| file.last_block < block);
            era = (manifest.files.get(at))
                .filter(|file| file.first_block <= block)
                .map(|file| EraFile::open_local(corpus, file, Listing::Corpus, manifest.chain_id))
                .transpose()?;
        }
        let Some(era) = &era else { return Ok(None) };
        let header = era.header(block, &records)?;
        Ok(header.map(|(_, _, root)| root.0.into()))
    }
}

/// Remove the proof files in `directory` whose names start with `stem`, and
/// what builds which stopped left of theirs, but for `kept`.
fn remove_others(directory: &Path, stem: &str, kept: Option<&str>) -> Result<()> {
    for entry in fs::read_dir(directory).with_context(|| format!("read {}", directory.display()))? {
        let entry = entry?;
        let name = entry.file_name();
        let other = (name.to_str()).is_some_and(|name| {
            let ending = [".proofs", ".proofs.partial", ".proofs.scratch"];
            name.starts_with(stem)
                && ending.iter().any(|ending| name.ends_with(ending))
                && Some(name) != kept
        });
        if other {
            let path = entry.path();
            if entry.file_type()?.is_dir() {
                fs::remove_dir_all(&path)
            } else {
                fs::remove_file(&path)
            }
            .with_context(|| format!("remove {}", path.display()))?;
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use alloy_primitives::{Address, U256};
    use leani_primitives::BlockHash;

    use super::super::{
        packs::tests::{build_with, dated},
        tests::{base_window, corpus_of, holder_root},
    };
    use super::*;

    fn state_root(number: u64) -> BlockHash {
        holder_root(number, &[])
    }

    fn build(corpus: &Path, from_block: Option<u64>) -> Result<Exit> {
        state_proofs(GenerateStateProofs {
            corpus: corpus.to_owned(),
            from_block,
            jobs: None,
        })
    }

    /// The names of the proof files `corpus` keeps.
    fn kept(corpus: &Path) -> Vec<String> {
        let files = fs::read_dir(corpus.join(STATE_PROOFS_DIRECTORY)).expect("directory");
        files
            .map(|file| (file.expect("entry").file_name().into_string()).expect("name"))
            .filter(|name| name != STATE_PROOFS_MANIFEST && name != LOCK)
            .collect()
    }

    /// The archive proves each block's state from the one before the last
    /// start at or before the block asked for on, and no other's.
    fn proves(corpus: &Path, blocks: std::ops::Range<u64>) {
        let archive = Archive::open(corpus).expect("archive");
        let holder = Address::repeat_byte(0x55);
        for block in [blocks.start, blocks.start + 1, blocks.end - 1] {
            let proven = archive.prove(holder, &[B256::ZERO], block).expect("a read");
            let proven = proven.expect("a proof");
            let account = proven.account.expect("the account");
            assert_eq!(account.balance, U256::from(block + 1), "after {block}");
            assert_eq!(proven.state_root.0, state_root(block).0);
            assert_eq!(proven.storage, [(U256::ZERO, vec![])]);
            let other = archive.prove(Address::ZERO, &[], block).expect("a read");
            let other = other.expect("a proof");
            assert_eq!((other.account, other.account_proof.len()), (None, 1));
        }
        for block in [blocks.start.checked_sub(1), Some(blocks.end)] {
            let proven = block.map(|block| archive.prove(holder, &[], block).expect("a read"));
            assert_eq!(proven.flatten(), None);
        }
    }

    /// The proofs start where a whole pack does or ends, the last such place
    /// whose proofs hold the block asked for. A build removes what one that
    /// stopped left and replaces the file before it, unless that is of the
    /// same blocks and can be read.
    #[test]
    fn state_proofs_start_beside_a_whole_pack() {
        let directory = tempfile::tempdir().expect("tempdir");
        let corpus = corpus_of(directory.path(), "mainnet", 7, state_root);
        let refused = build(&corpus, None).expect_err("no packs").to_string();
        assert!(refused.contains("has no packs"), "{refused}");
        build_with(&corpus, 7, &|eras| dated(eras, state_root, |number| number));

        build(&corpus, None).expect("proofs");
        let first = kept(&corpus);
        assert!(first[0].starts_with("mainnet-state-proofs-00004-00006-"));
        proves(&corpus, 4 * BLOCKS_PER_ERA - 1..7 * BLOCKS_PER_ERA);

        let left = corpus.join(STATE_PROOFS_DIRECTORY);
        let file = left.join(&first[0]);
        let written = || (fs::metadata(&file).and_then(|of| of.modified())).expect("a time");
        let before = written();
        fs::write(
            left.join("mainnet-state-proofs-00000-00005.proofs.partial"),
            [0],
        )
        .expect("file");
        fs::create_dir(left.join("mainnet-state-proofs-00000-00005.proofs.scratch"))
            .expect("scratch");
        for block in [4 * BLOCKS_PER_ERA - 1, 5 * BLOCKS_PER_ERA, u64::MAX] {
            build(&corpus, Some(block)).expect("the same proofs");
            assert_eq!(kept(&corpus), first);
        }
        assert_eq!(written(), before);
        fs::write(&file, [0]).expect("damage");
        build(&corpus, None).expect("proofs again");
        assert_eq!(kept(&corpus), first);
        proves(&corpus, 4 * BLOCKS_PER_ERA - 1..7 * BLOCKS_PER_ERA);

        let backup = left.join(format!("{}.backup", first[0]));
        fs::write(&backup, "not a build's").expect("backup");
        build(&corpus, Some(4 * BLOCKS_PER_ERA - 2)).expect("proofs");
        fs::remove_file(backup).expect("the backup");
        let second = kept(&corpus);
        assert_eq!(second.len(), 1, "{second:?}");
        assert!(second[0].starts_with("mainnet-state-proofs-00000-00006-"));
        proves(&corpus, 0..7 * BLOCKS_PER_ERA);
    }

    /// Proofs read the headers from the eras and small storages from the
    /// packs: a build asks for every era before it starts, and an archive
    /// that has lost its packs does not open with proofs.
    #[test]
    fn state_proofs_need_the_eras_and_the_packs() {
        let directory = tempfile::tempdir().expect("tempdir");
        let corpus = corpus_of(directory.path(), "mainnet", 2, state_root);
        build_with(&corpus, 2, &|eras| dated(eras, state_root, |number| number));
        let era = &read_corpus(&corpus).expect("manifest").files[1].name;
        let aside = directory.path().join("era");
        fs::rename(corpus.join(era), &aside).expect("aside");
        let refused = build(&corpus, None).expect_err("no era").to_string();
        assert!(refused.contains("is not in the corpus"), "{refused}");
        fs::rename(&aside, corpus.join(era)).expect("back");

        build(&corpus, None).expect("proofs");
        fs::rename(corpus.join(PACKS_DIRECTORY), directory.path().join("packs")).expect("packs");
        let refused = Archive::open(&corpus).expect_err("no packs").to_string();
        assert!(refused.contains("up to block 16383"), "{refused}");
    }

    /// Proofs of an earlier whole pack would go on over the next one, which
    /// states every value anew.
    #[test]
    fn state_proofs_start_with_the_last_whole_pack_at_the_earliest() {
        let directory = tempfile::tempdir().expect("tempdir");
        let corpus = corpus_of(directory.path(), "mainnet", 9, state_root);
        build_with(&corpus, 9, &|eras| dated(eras, state_root, |number| number));
        let refused = build(&corpus, Some(0)).expect_err("too early").to_string();
        assert!(refused.contains("at block 32767"), "{refused}");
        build(&corpus, Some(32_767)).expect("proofs");
        proves(&corpus, 32_767..9 * BLOCKS_PER_ERA);

        let before = &read_corpus(&corpus).expect("manifest").files[3].name;
        fs::remove_file(corpus.join(before)).expect("remove");
        let again = build(&corpus, Some(5 * BLOCKS_PER_ERA)).expect("the same proofs");
        assert!(matches!(again, Exit::Success));
        fs::remove_dir_all(corpus.join(STATE_PROOFS_DIRECTORY)).expect("remove");
        let refused = build(&corpus, Some(32_767))
            .expect_err("an era short")
            .to_string();
        assert!(refused.contains("is not in the corpus"), "{refused}");
    }

    /// A corpus that continues a base has no header of the base's last block,
    /// so it proves the states from its own first block on.
    #[test]
    fn a_corpus_that_continues_a_base_proves_its_own_blocks() {
        let directory = tempfile::tempdir().expect("tempdir");
        let window = base_window(directory.path(), state_root);
        build_with(&window, 4, &|eras| dated(eras, state_root, |number| number));
        build(&window, None).expect("proofs");
        proves(&window, 2 * BLOCKS_PER_ERA..4 * BLOCKS_PER_ERA);
    }

    /// Packs of another state than the headers commit to have no proofs, and
    /// an archive with proofs of other blocks than its own does not open.
    #[test]
    fn proofs_of_another_state_are_refused() {
        let directory = tempfile::tempdir().expect("tempdir");
        let at = |name: &str| directory.path().join(name);
        let zero = |_| BlockHash::ZERO;
        let other = corpus_of(&at("other"), "mainnet", 1, zero);
        build_with(&other, 1, &|eras| dated(eras, zero, |number| number));
        let refused = build(&other, None).expect_err("another state").to_string();
        assert!(
            refused.contains("the state after block 0 hashes to"),
            "{refused}"
        );
        assert!(kept(&other).is_empty());

        let corpus = corpus_of(&at("own"), "mainnet", 1, state_root);
        build_with(&corpus, 1, &|eras| dated(eras, state_root, |number| number));
        build(&corpus, None).expect("proofs");
        for file in kept(&corpus)
            .iter()
            .map(String::as_str)
            .chain([STATE_PROOFS_MANIFEST])
        {
            let of = |corpus: &Path| corpus.join(STATE_PROOFS_DIRECTORY).join(file);
            fs::copy(of(&corpus), of(&other)).expect("copy");
        }
        let refused = Archive::open(&other).expect_err("other blocks").to_string();
        assert!(
            refused.contains("block 8191 of chain 1, which the corpus does not list"),
            "{refused}"
        );
    }
}

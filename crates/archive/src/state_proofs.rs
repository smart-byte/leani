//! Proofs of an archive's old states: the nodes that lead from a block's
//! state root to an account and its slots, from a file the corpus keeps
//! beside its packs.

use std::path::Path;

use alloy_primitives::{Address, B256};
use leani_retro_bal::{CorpusError, ManifestFile, ProofFile, ProvenState, is_rooted};
use serde::{Deserialize, Serialize};

use crate::{Archive, ArchiveError, Corpus, PackSet};

/// The format of a proof file's listing.
pub const STATE_PROOFS_FORMAT: &str = "leani.retro-bal.state-proofs.v1";
/// The listing's file name in a state proofs directory.
pub const STATE_PROOFS_MANIFEST: &str = "state-proofs.json";
/// The directory a corpus keeps its proof file in, in its own.
pub const STATE_PROOFS_DIRECTORY: &str = "state-proofs";

/// The proof file of a corpus.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct StateProofs {
    /// [`STATE_PROOFS_FORMAT`]; a listing of another is refused.
    pub format: String,
    /// The file, whose last block ends one of the corpus's.
    pub file: ManifestFile,
}

impl StateProofs {
    /// The proof file `corpus`, which is in `directory` with its `packs`,
    /// keeps there; `None` when it lists none.
    ///
    /// # Errors
    ///
    /// Returns an error for a listing or a file that cannot be read, or is
    /// of other blocks than the corpus's and its packs'.
    pub fn of_corpus(
        directory: &Path,
        corpus: &Corpus,
        packs: Option<&PackSet>,
    ) -> Result<Option<ProofFile>, ArchiveError> {
        let directory = directory.join(STATE_PROOFS_DIRECTORY);
        let path = directory.join(STATE_PROOFS_MANIFEST);
        let bytes = match std::fs::read(&path) {
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            read => read.map_err(|source| CorpusError::Io {
                path: path.clone(),
                source,
            })?,
        };
        let invalid = |reason: &str| ArchiveError::Invalid(format!("{}: {reason}", path.display()));
        let listed: Self =
            serde_json::from_slice(&bytes).map_err(|error| invalid(&error.to_string()))?;
        let file = listed.file;
        if listed.format != STATE_PROOFS_FORMAT || !is_rooted(&file.name, &file.root, "proofs") {
            return Err(invalid(&format!(
                "it names no file of {STATE_PROOFS_FORMAT} by its root"
            )));
        }
        let proofs = ProofFile::open(&directory.join(&file.name), &file.root)?;
        let ends = |era: &ManifestFile| {
            (era.last_block, era.last_hash) == (proofs.last_block(), proofs.last_hash())
        };
        if proofs.chain_id() != corpus.chain_id() || !corpus.files().iter().any(ends) {
            return Err(invalid(&format!(
                "its file ends at block {} of chain {}, which the corpus does not list",
                proofs.last_block(),
                proofs.chain_id()
            )));
        }
        if packs.is_none_or(|packs| packs.last_block() < proofs.last_block()) {
            return Err(invalid(&format!(
                "its proofs need the corpus's packs up to block {}: build those, or remove this listing",
                proofs.last_block()
            )));
        }
        Ok(Some(proofs))
    }
}

impl Archive {
    /// Whether the archive keeps proofs of any state.
    #[must_use]
    pub const fn has_proofs(&self) -> bool {
        self.proofs.is_some()
    }

    /// Whether [`Self::prove`] has a proof of the state after `block`.
    #[must_use]
    pub fn proves(&self, block: u64) -> bool {
        self.proving(block).is_some()
    }

    /// What a proof of the state after `block` is read from: the proof file,
    /// the packs and the era of the block's header.
    fn proving(&self, block: u64) -> Option<(&ProofFile, &PackSet, usize)> {
        let proofs = self.proofs.as_ref().filter(|proofs| proofs.proves(block))?;
        Some((proofs, self.packs.as_ref()?, self.corpus.file_of(block)?))
    }

    /// Prove what the state after `block` has at `address` and in `slots` of
    /// its storage, from files on this machine's disk and checked against the
    /// state root of the block's header. `None` for a block the archive keeps
    /// no proofs or no header of.
    ///
    /// # Errors
    ///
    /// Returns an error when a file cannot be read or holds another state
    /// than the header's.
    pub fn prove(
        &self,
        address: Address,
        slots: &[B256],
        block: u64,
    ) -> Result<Option<ProvenState>, ArchiveError> {
        let Some((proofs, packs, era)) = self.proving(block) else {
            return Ok(None);
        };
        let header = (self.corpus.file(era)?).header(block, self.corpus.cache())?;
        let storage = || packs.storage_of(address, block);
        let proven = proofs.prove(&address, slots, block, storage)?;
        if header.is_none_or(|(_, _, root)| root.0 != proven.state_root.0) {
            return Err(ArchiveError::Invalid(format!(
                "the proof file has another state after block {block} than its header"
            )));
        }
        Ok(Some(proven))
    }
}

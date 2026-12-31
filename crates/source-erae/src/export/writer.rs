//! [`EraWriter`]: one era file, spooled per section and joined at the end.

use std::{
    fs::{self, File},
    io::{self, BufWriter, Write},
    path::{Path, PathBuf},
};

use alloy_consensus::{Header, TxReceipt as _, constants::EMPTY_OMMER_ROOT_HASH};
use alloy_eips::{
    Decodable2718 as _,
    eip4895::{Withdrawal as AlloyWithdrawal, Withdrawals},
};
use alloy_primitives::{Address as AlloyAddress, keccak256};
use leani_primitives::{BlockFrame, BlockHash, BlockRange, Finality, Material};
use reth_era::{
    e2s::types::{Entry, VERSION},
    ere::types::{
        execution::{CompressedBody, CompressedHeader, CompressedSlimReceipts, SlimReceipt},
        group::DynamicBlockIndex,
    },
};
use reth_ethereum_primitives::{BlockBody, TransactionSigned};
use sha2::{Digest as _, Sha256};

use crate::{BLOCKS_PER_FILE, validate_bodies, validate_receipts};

use super::{ExportError, WrittenEra, era_filename, era_range, run_filename, sync_dir};

/// Indexed records per block: header, body and slim receipts.
const COMPONENTS: u64 = 3;

/// One era file, or one of a run of an era's blocks, in assembly. Each block's compressed header, body and slim
/// receipts go to one spool file per section as the block arrives, so memory
/// holds only the record lengths until [`Self::finish`] joins the sections.
/// Dropping the writer removes its spool files. After an error the writer is
/// unusable: drop it.
#[derive(Debug)]
pub struct EraWriter {
    range: BlockRange,
    sections: [Section; 3],
    pushed: u64,
    last: Option<BlockHash>,
}

#[derive(Debug)]
struct Section {
    path: PathBuf,
    file: BufWriter<File>,
    lengths: Vec<u64>,
}

impl Section {
    fn create(path: PathBuf) -> io::Result<Self> {
        Ok(Self {
            file: BufWriter::new(File::create(&path)?),
            path,
            lengths: Vec::new(),
        })
    }

    fn append(&mut self, entry: &Entry) -> io::Result<()> {
        entry.write(&mut self.file)?;
        self.lengths.push(entry.size() as u64);
        Ok(())
    }
}

impl Drop for Section {
    fn drop(&mut self) {
        let _ = fs::remove_file(&self.path);
    }
}

impl EraWriter {
    /// Start `era`, spooling its sections into `scratch`.
    ///
    /// # Errors
    ///
    /// Returns an error when a spool file cannot be created.
    pub fn create(scratch: &Path, era: u64) -> Result<Self, ExportError> {
        let section = |name: &str| Section::create(scratch.join(format!("era-{era}.{name}")));
        Self::spooling(era_range(era), section)
    }

    /// Start the file of `range`, blocks of one era, spooling its sections
    /// into `scratch`.
    ///
    /// # Errors
    ///
    /// Returns an error when a spool file cannot be created.
    pub fn create_run(scratch: &Path, range: BlockRange) -> Result<Self, ExportError> {
        let start = range.start().0;
        let section = |name: &str| Section::create(scratch.join(format!("run-{start}.{name}")));
        Self::spooling(range, section)
    }

    fn spooling(
        range: BlockRange,
        section: impl Fn(&str) -> io::Result<Section>,
    ) -> Result<Self, ExportError> {
        Ok(Self {
            range,
            sections: [
                section("headers")?,
                section("bodies")?,
                section("receipts")?,
            ],
            pushed: 0,
            last: None,
        })
    }

    /// Append the file's next block.
    ///
    /// # Errors
    ///
    /// Returns [`ExportError::Frame`] for a block that is not finalized, not
    /// the file's next block, not the child of the block before, of proof of
    /// work, committing to ommers, or without complete header bytes, EIP-2718
    /// transactions and receipts, and withdrawals; and an I/O error from a
    /// spool file. An Amsterdam block is written as any other: its header
    /// bytes carry its access list's hash, and eraE holds no access list.
    pub fn push(&mut self, frame: &BlockFrame) -> Result<(), ExportError> {
        let number = frame.block.number.0;
        let fail = |reason: String| ExportError::Frame {
            block: number,
            reason,
        };
        if frame.finality != Finality::Finalized {
            return Err(fail(format!("{:?} is not finalized", frame.finality)));
        }
        let expected = self.range.start().0 + self.pushed;
        if expected > self.range.end().0 || number != expected {
            return Err(fail(format!(
                "the file of blocks {}..={} takes block {expected} next",
                self.range.start(),
                self.range.end()
            )));
        }
        if self
            .last
            .is_some_and(|last| last != frame.block.parent_hash)
        {
            return Err(fail(format!(
                "its parent is not block {}",
                expected.saturating_sub(1)
            )));
        }
        let rlp = frame
            .header
            .as_complete()
            .and_then(|header| header.rlp.as_deref())
            .ok_or_else(|| fail("its header bytes are missing".to_owned()))?;
        let header: Header =
            alloy_rlp::decode_exact(rlp).map_err(|error| fail(format!("header RLP: {error}")))?;
        if keccak256(rlp).0 != frame.block.hash.0
            || header.parent_hash.0 != frame.block.parent_hash.0
            || header.number != number
        {
            return Err(fail("its header bytes belong to another block".to_owned()));
        }
        if !header.difficulty.is_zero() {
            return Err(fail(
                "it is a proof-of-work block, which this writer does not write".to_owned(),
            ));
        }
        if header.ommers_hash != EMPTY_OMMER_ROOT_HASH {
            return Err(fail(
                "it commits to ommers, as only pre-merge blocks do".to_owned(),
            ));
        }
        let (body, receipts) = block_contents(frame, &header).map_err(fail)?;
        let records = [
            CompressedHeader::from_rlp(rlp).map(|record| record.to_entry()),
            CompressedBody::from_body(&body).map(|record| record.to_entry()),
            CompressedSlimReceipts::from_receipts(&receipts).map(|record| record.to_entry()),
        ]
        .into_iter()
        .collect::<Result<Vec<_>, _>>()
        .map_err(|error| fail(format!("compression: {error}")))?;
        for (section, record) in self.sections.iter_mut().zip(&records) {
            section.append(record)?;
        }
        self.pushed += 1;
        self.last = Some(frame.block.hash);
        Ok(())
    }

    /// Join the sections into `out` through a `.partial` file in `scratch`,
    /// named as an era file when the blocks are a whole era and as a run's
    /// otherwise. The file is synced before its rename and `out` after it, so
    /// it appears whole or not at all.
    ///
    /// # Errors
    ///
    /// Returns [`ExportError::Frame`] naming the first missing block when the
    /// file is incomplete, and an I/O error from assembling, syncing or
    /// renaming, after which no partial file remains.
    pub fn finish(
        mut self,
        scratch: &Path,
        out: &Path,
        network: &str,
    ) -> Result<WrittenEra, ExportError> {
        let (start, blocks) = (self.range.start().0, self.range.len());
        let Some(last) = self.last.filter(|_| self.pushed == blocks) else {
            return Err(ExportError::Frame {
                block: start + self.pushed,
                reason: format!(
                    "the file of blocks {start}..={} holds {} of its {blocks} blocks",
                    self.range.end(),
                    self.pushed
                ),
            });
        };
        let era = start / BLOCKS_PER_FILE;
        let filename = if self.range == era_range(era) {
            era_filename(network, era, last)
        } else {
            run_filename(network, self.range, last)
        };
        let partial = scratch.join(format!("{filename}.partial"));
        let written = self.assemble(&partial, start).and_then(|(bytes, sha256)| {
            fs::rename(&partial, out.join(&filename))?;
            sync_dir(out)?;
            Ok(WrittenEra {
                era,
                filename,
                bytes,
                sha256,
            })
        });
        if written.is_err() {
            let _ = fs::remove_file(&partial);
        }
        written
    }

    /// Write the version record, the three sections and the block index to
    /// `partial` and sync it, returning its length and SHA-256.
    fn assemble(&mut self, partial: &Path, start: u64) -> Result<(u64, [u8; 32]), ExportError> {
        let mut output = Hashing {
            inner: BufWriter::new(File::create(partial)?),
            hasher: Sha256::new(),
            bytes: 0,
        };
        Entry::new(VERSION, Vec::new()).write(&mut output)?;
        let mut starts: [Vec<u64>; 3] = Default::default();
        for (section, starts) in self.sections.iter_mut().zip(&mut starts) {
            section.file.flush()?;
            let mut position = output.bytes;
            for length in &section.lengths {
                starts.push(position);
                position += length;
            }
            let expected = position - output.bytes;
            let copied = io::copy(&mut File::open(&section.path)?, &mut output)?;
            if copied != expected {
                return Err(io::Error::other(format!(
                    "spool {} holds {copied} bytes, its records {expected}",
                    section.path.display()
                ))
                .into());
            }
        }
        let index_position = output.bytes;
        let offsets = (0..starts[0].len())
            .flat_map(|block| starts.iter().map(move |section| section[block]))
            .map(|position| {
                i64::try_from(index_position - position)
                    .map(|distance| -distance)
                    .map_err(|_| io::Error::other("an era file exceeds 8 EiB"))
            })
            .collect::<Result<Vec<_>, _>>()?;
        DynamicBlockIndex::new(start, COMPONENTS, offsets)
            .to_entry()
            .write(&mut output)?;
        let Hashing {
            inner,
            hasher,
            bytes,
        } = output;
        inner
            .into_inner()
            .map_err(io::IntoInnerError::into_error)?
            .sync_all()?;
        Ok((bytes, hasher.finalize().into()))
    }
}

/// The body and slim receipts of `frame`, decoded from its EIP-2718 bytes,
/// with withdrawals exactly when `header` commits to them; or why not.
fn block_contents(
    frame: &BlockFrame,
    header: &Header,
) -> Result<(BlockBody, Vec<SlimReceipt>), String> {
    let transactions = frame
        .transactions
        .as_complete()
        .ok_or_else(|| "its transactions are not complete".to_owned())?
        .iter()
        .map(|transaction| {
            let index = transaction.index;
            let encoded = transaction
                .encoded
                .as_deref()
                .ok_or_else(|| format!("transaction {index} has no EIP-2718 bytes"))?;
            TransactionSigned::decode_2718_exact(encoded)
                .map_err(|error| format!("transaction {index}: {error}"))
        })
        .collect::<Result<Vec<_>, _>>()?;
    let receipts = frame
        .receipts
        .as_complete()
        .ok_or_else(|| "its receipts are not complete".to_owned())?
        .iter()
        .map(|receipt| {
            let index = receipt.transaction_index;
            let encoded = receipt
                .encoded
                .as_deref()
                .ok_or_else(|| format!("receipt {index} has no EIP-2718 bytes"))?;
            let envelope =
                alloy_consensus::ReceiptEnvelope::<alloy_primitives::Log>::decode_2718_exact(
                    encoded,
                )
                .map_err(|error| format!("receipt {index}: {error}"))?;
            Ok(SlimReceipt {
                tx_type: envelope.tx_type(),
                status: envelope.status_or_post_state(),
                cumulative_gas_used: envelope.cumulative_gas_used(),
                logs: envelope.logs().to_vec(),
            })
        })
        .collect::<Result<Vec<_>, String>>()?;
    if receipts.len() != transactions.len() {
        return Err(format!(
            "{} receipts for {} transactions",
            receipts.len(),
            transactions.len()
        ));
    }
    let withdrawals = match (header.withdrawals_root, &frame.withdrawals) {
        (Some(_), Material::Complete(withdrawals)) => Some(Withdrawals::new(
            withdrawals
                .iter()
                .map(|withdrawal| AlloyWithdrawal {
                    index: withdrawal.index,
                    validator_index: withdrawal.validator_index,
                    address: AlloyAddress::new(withdrawal.address.0),
                    amount: withdrawal.amount_gwei,
                })
                .collect(),
        )),
        (Some(_), _) => return Err("its withdrawals are not complete".to_owned()),
        (None, withdrawals) if withdrawals.as_present().is_none_or(Vec::is_empty) => None,
        (None, _) => {
            return Err("it carries withdrawals but its header has no withdrawals root".to_owned());
        }
    };
    let body = BlockBody {
        transactions,
        ommers: Vec::new(),
        withdrawals,
    };
    // The reader's own checks: an era file is written only if it reads back.
    let headers = std::slice::from_ref(header);
    let bodies = std::slice::from_ref(&body);
    validate_bodies(headers, bodies).map_err(|error| error.to_string())?;
    let restored: Vec<alloy_consensus::ReceiptEnvelope> =
        receipts.iter().cloned().map(Into::into).collect();
    validate_receipts(headers, bodies, std::slice::from_ref(&restored))
        .map_err(|error| error.to_string())?;
    Ok((body, receipts))
}

/// A writer that hashes and counts the bytes that pass through it.
struct Hashing<W> {
    inner: W,
    hasher: Sha256,
    bytes: u64,
}

impl<W: Write> Write for Hashing<W> {
    fn write(&mut self, buffer: &[u8]) -> io::Result<usize> {
        let written = self.inner.write(buffer)?;
        self.hasher.update(&buffer[..written]);
        self.bytes += written as u64;
        Ok(written)
    }

    fn flush(&mut self) -> io::Result<()> {
        self.inner.flush()
    }
}

//! Samples keys from a corpus and reads them at blocks through an archive.
//!
//! ```text
//! archive_bench sample <corpus> <count> <seed>        > pairs.tsv
//! archive_bench read <corpus> < pairs.tsv > values.tsv
//! ```
//!
//! A pair is `kind address slot block`, kind one of `balance`, `nonce`,
//! `code`, `storage`. `read` prints each value with its source and the
//! microseconds the read took, then the latency percentiles on stderr.
//!
//! `<corpus>` is a directory, or an `http` location of a published archive.
//! The environment sets the rest: `PERIODS` names the directory of a local
//! corpus's periods when it is not the corpus's own, `SIGNER` the address
//! whose signature a remote archive's release must carry, and `PASSES` how
//! many times `read` reads its pairs (once by default).

use std::{
    io::{BufRead as _, Write as _},
    path::PathBuf,
    time::Instant,
};

use alloy_primitives::{Address, B256, U256};
use leani_archive::{Archive, At, Source};
use leani_retro_bal::{EraFile, Manifest};

struct Rng(u64);

impl Rng {
    fn below(&mut self, bound: u64) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0 % bound.max(1)
    }
}

fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    match args.first().map(String::as_str) {
        Some("sample") => sample(&args[1..]),
        Some("read") => read(&args[1..]),
        _ => {
            eprintln!("usage: archive_bench sample|read ...");
            std::process::exit(2);
        }
    }
}

/// Keys that some block changed, from random eras, each at a random block:
/// half anywhere up to the head, half within a year of the change.
fn sample(args: &[String]) {
    let corpus = PathBuf::from(&args[0]);
    let count: usize = args[1].parse().expect("count");
    let mut rng = Rng(args[2].parse::<u64>().expect("seed") | 1);
    let manifest = Manifest::read(&corpus).expect("manifest").expect("corpus");
    let head = manifest.files.last().expect("files").last_block;
    let eras = 24.min(manifest.files.len());
    let per_era = count.div_ceil(eras);
    let mut out = std::io::stdout().lock();
    let mut written = 0;
    for _ in 0..eras {
        let file = &manifest.files
            [usize::try_from(rng.below(manifest.files.len() as u64)).expect("index")];
        let era = EraFile::open(&corpus.join(&file.name), &file.root).expect("era");
        let blocks = era.read_blocks(usize::MAX).expect("blocks");
        let mut keys = Vec::new();
        for block in &blocks {
            for diff in &block.diffs {
                let (changes, _) = diff.account_writes().expect("diff");
                let address = changes.address;
                if !changes.balance_changes.is_empty() {
                    keys.push(("balance", address, U256::ZERO, block.number));
                }
                if !changes.nonce_changes.is_empty() {
                    keys.push(("nonce", address, U256::ZERO, block.number));
                }
                if !changes.code_changes.is_empty() {
                    keys.push(("code", address, U256::ZERO, block.number));
                }
                for slot in &changes.storage_changes {
                    keys.push(("storage", address, slot.slot, block.number));
                }
            }
        }
        for _ in 0..per_era {
            if written == count || keys.is_empty() {
                break;
            }
            let (kind, address, slot, changed) =
                keys[usize::try_from(rng.below(keys.len() as u64)).expect("index")];
            let block = if rng.below(2) == 0 {
                rng.below(head + 1)
            } else {
                let year = 2_600_000;
                (changed + rng.below(2 * year))
                    .saturating_sub(year)
                    .min(head)
            };
            writeln!(out, "{kind}\t{address}\t{}\t{block}", B256::from(slot)).expect("write");
            written += 1;
        }
    }
}

fn read(args: &[String]) {
    let started = Instant::now();
    let archive = open_archive(&args[0]);
    eprintln!(
        "opened {} files in {:?}",
        archive.corpus().files().len(),
        started.elapsed()
    );
    let passes: usize = std::env::var("PASSES")
        .ok()
        .and_then(|p| p.parse().ok())
        .unwrap_or(1);
    let lines: Vec<String> = std::io::stdin()
        .lock()
        .lines()
        .collect::<Result<_, _>>()
        .expect("lines");
    let mut out = std::io::stdout().lock();
    for pass in 0..passes {
        let started = Instant::now();
        let mut latencies = Vec::new();
        for line in &lines {
            let fields: Vec<&str> = line.split('\t').collect();
            let address: Address = fields[1].parse().expect("address");
            let slot: B256 = fields[2].parse().expect("slot");
            let block: u64 = fields[3].parse().expect("block");
            let at = At::block(block);
            let started = Instant::now();
            let (value, source) = match fields[0] {
                "balance" => {
                    let read = archive.balance(address, at).expect("balance");
                    (format!("{:#x}", read.value), read.source)
                }
                "nonce" => {
                    let read = archive.nonce(address, at).expect("nonce");
                    (format!("{:#x}", read.value), read.source)
                }
                "code" => {
                    let read = archive.code(address, at).expect("code");
                    (format!("{}", read.value), read.source)
                }
                "storage" => {
                    let read = archive.storage(address, slot, at).expect("storage");
                    (format!("{}", B256::from(read.value)), read.source)
                }
                other => panic!("unknown kind {other}"),
            };
            let micros = started.elapsed().as_micros();
            latencies.push(micros);
            let source = match source {
                Source::Change { block, index } => format!("change:{block}:{index}"),
                Source::Unwritten => "unwritten".to_owned(),
            };
            if pass + 1 == passes {
                writeln!(out, "{line}\t{value}\t{source}\t{micros}").expect("write");
            }
        }
        latencies.sort_unstable();
        let percentile = |p: usize| {
            latencies
                .get(latencies.len() * p / 100)
                .copied()
                .unwrap_or(0)
        };
        eprintln!(
            "pass {pass}: {} reads: p50 {} us, p90 {} us, p99 {} us, max {} us, total {:?}",
            latencies.len(),
            percentile(50),
            percentile(90),
            percentile(99),
            latencies.last().copied().unwrap_or(0),
            started.elapsed()
        );
    }
}

/// A local corpus, or with an `http` location a remote one whose manifest
/// the `SIGNER` address signed.
fn open_archive(corpus: &str) -> Archive {
    if !corpus.starts_with("http") {
        return match std::env::var("PERIODS") {
            Ok(periods) => {
                Archive::open_with_periods(&PathBuf::from(corpus), &PathBuf::from(periods))
            }
            Err(_) => Archive::open(&PathBuf::from(corpus)),
        }
        .expect("archive");
    }
    let runtime: &'static tokio::runtime::Runtime =
        Box::leak(Box::new(tokio::runtime::Runtime::new().expect("runtime")));
    let signer: Address = std::env::var("SIGNER")
        .expect("SIGNER")
        .parse()
        .expect("signer");
    let url = url::Url::parse(corpus).expect("url");
    let trust = leani_archive::Trust {
        signers: vec![signer],
        threshold: 1,
    };
    let expected = leani_archive::Expected {
        chain_id: 1,
        genesis_hash: None,
    };
    let release = leani_archive::read_release(&url, &trust, expected, runtime.handle(), None)
        .expect("release");
    let remote = leani_archive::open_remote(
        &url,
        &release,
        runtime.handle(),
        &leani_archive::LocalCopies::default(),
    )
    .expect("remote corpus");
    Archive::new(remote)
}

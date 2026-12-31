//! Analytical & backtesting CLI commands on top of a retro-BAL archive:
//! - `leani archive export-diffs`: streams historical contract state mutations
//!   directly from retro-BAL eras to Apache Parquet or NDJSON (zero EVM replay).
//! - `leani archive simulate-range`: runs parallel `revm` `eth_call`s over a
//!   block range using fixed-step or mutation-driven (`--on-touch`) stepping.

use std::{
    collections::HashMap,
    fs::File,
    io::{self, BufWriter, Write},
    path::Path,
    sync::Arc,
    time::Instant,
};

use alloy_primitives::{Address, B256, Bytes, KECCAK256_EMPTY, TxKind, keccak256};
use alloy_rpc_types_eth::{TransactionInput, TransactionRequest, state::StateOverride};
use anyhow::{Context, Result, anyhow, ensure};
use arrow_array::{
    BooleanArray, RecordBatch, StringArray, UInt64Array,
    builder::{BooleanBuilder, StringBuilder, UInt64Builder},
};
use arrow_schema::{DataType, Field as ArrowField, Schema};
use leani_archive::{Archive, Changed, Expected, LocalCopies, Stop, Trust};
use leani_rpc::RangeCallOutcome;
use parquet::{
    arrow::ArrowWriter,
    basic::{Compression, ZstdLevel},
    file::properties::WriterProperties,
};
use serde::Serialize;
use url::Url;

use super::serve::{DEFAULT_ARCHIVE, DEFAULT_SIGNERS, PUBLISHED_ARCHIVES};
use crate::cli::{ArchiveExportFormat, ExportDiffsArgs, SimulateRangeArgs};

#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
struct DiffRow {
    block_number: u64,
    block_timestamp: u64,
    access_index: u64,
    address: String,
    kind: String,
    slot: Option<String>,
    value: String,
}

fn open_archive(
    corpus_dir: Option<&Path>,
    remote: Option<&Url>,
    signers: &[String],
    threshold: usize,
    chain: &leani_chain::Chain,
    runtime: &tokio::runtime::Handle,
) -> Result<Arc<Archive>> {
    if let Some(dir) = corpus_dir {
        let archive = Archive::open(dir)
            .with_context(|| format!("failed to open local archive at {}", dir.display()))?;
        ensure!(
            archive.corpus().chain_id() == chain.chain_id,
            "the archive's corpus is of chain {}, not {}'s chain {}",
            archive.corpus().chain_id(),
            chain.name,
            chain.chain_id
        );
        return Ok(Arc::new(archive));
    }
    let remote_url = if let Some(url) = remote {
        url.clone()
    } else {
        ensure!(
            PUBLISHED_ARCHIVES.contains(&chain.name.as_str()),
            "{} has no archive on {DEFAULT_ARCHIVE}: pass --remote and --signer (or --corpus)",
            chain.name
        );
        Url::parse(DEFAULT_ARCHIVE)?.join(&format!("{}/", chain.name))?
    };
    let signer_list = if signers.is_empty() && remote.is_none() {
        DEFAULT_SIGNERS.map(str::to_owned).to_vec()
    } else {
        signers.to_vec()
    };
    let trust = Trust {
        signers: signer_list
            .iter()
            .map(|s| s.parse())
            .collect::<Result<Vec<_>, _>>()
            .context("invalid --signer address")?,
        threshold,
    };
    let expected = Expected {
        chain_id: chain.chain_id,
        genesis_hash: Some(chain.genesis_hash),
    };
    let release = leani_archive::read_release(&remote_url, &trust, expected, runtime, None)?;
    let local = LocalCopies::default();
    let corpus = leani_archive::open_remote(&remote_url, &release, runtime, &local)?;
    let packs = leani_archive::open_remote_packs(&remote_url, &release, &corpus, runtime, &local)?;
    Ok(Arc::new(Archive::new(corpus).with_packs(packs)))
}

/// `leani archive export-diffs`: stream historical contract state diffs to
/// Zstd-compressed Apache Parquet or NDJSON.
pub(super) async fn export_diffs(args: ExportDiffsArgs) -> Result<crate::process::Exit> {
    ensure!(
        args.from_block <= args.to_block,
        "--from-block ({}) must be <= --to-block ({})",
        args.from_block,
        args.to_block
    );
    if args.format == ArchiveExportFormat::Parquet {
        ensure!(
            args.out.is_some(),
            "--out <PATH> is required when --format parquet is selected"
        );
    }
    let chain = leani_chain::ChainRegistry::standard().get(&args.network)?;
    let slot: Option<B256> = args
        .slot
        .as_deref()
        .map(|raw| raw.parse::<B256>().context("invalid --slot 32-byte hex"))
        .transpose()?;
    let contracts: Vec<Address> = args
        .contracts
        .iter()
        .map(|raw| raw.parse::<Address>().context("invalid --contract address"))
        .collect::<Result<_, _>>()?;

    let started = Instant::now();
    let runtime = tokio::runtime::Handle::current();
    let from = args.from_block;
    let to = args.to_block;
    let limit = args.limit;
    let format = args.format;
    let out_path = args.out.clone();

    let rows = tokio::task::spawn_blocking(move || {
        let archive = open_archive(
            args.corpus.as_deref(),
            args.remote.as_ref(),
            &args.signers,
            args.threshold,
            &chain,
            &runtime,
        )?;
        collect_diff_rows(&archive, &contracts, slot, from, to, limit)
    })
    .await??;

    match format {
        ArchiveExportFormat::Parquet => {
            let path = out_path
                .as_deref()
                .ok_or_else(|| anyhow!("missing --out"))?;
            write_diffs_parquet(path, &rows)?;
        }
        ArchiveExportFormat::Ndjson => {
            write_ndjson(out_path.as_deref(), &rows)?;
        }
    }

    let elapsed_ms = started.elapsed().as_millis();
    eprintln!(
        "Exported {} state diffs across blocks {}..={} in {} ms ({:?}{})",
        rows.len(),
        from,
        to,
        elapsed_ms,
        format,
        out_path
            .as_ref()
            .map_or_else(String::new, |p| format!(" -> {}", p.display()))
    );
    Ok(crate::process::Exit::Success)
}

fn collect_diff_rows(
    archive: &Archive,
    contracts: &[Address],
    slot: Option<B256>,
    from: u64,
    to: u64,
    limit: usize,
) -> Result<Vec<DiffRow>> {
    let stop = Stop::default();
    let mut timestamps: HashMap<u64, u64> = HashMap::new();
    let mut collected = Vec::new();
    for &contract in contracts {
        let addr_str = format!("{contract:#x}");
        let diffs = archive.contract_diffs(contract, slot, from, to, limit, &stop)?;
        for diff in diffs {
            let ts = if let Some(&ts) = timestamps.get(&diff.block) {
                ts
            } else {
                let fetched = archive.block_timestamp(diff.block)?.unwrap_or(0);
                timestamps.insert(diff.block, fetched);
                fetched
            };
            let (kind, slot_str, value) = match diff.changed {
                Changed::Balance(bal) => ("balance".to_owned(), None, format!("{bal:#x}")),
                Changed::Nonce(nonce) => ("nonce".to_owned(), None, format!("{nonce:#x}")),
                Changed::Code(code) => {
                    let hash = if code.is_empty() {
                        KECCAK256_EMPTY
                    } else {
                        keccak256(&code)
                    };
                    ("code".to_owned(), None, format!("{hash:#x}"))
                }
                Changed::Slot { slot, value, .. } => (
                    "slot".to_owned(),
                    Some(format!("{slot:#x}")),
                    format!("{value:#066x}"),
                ),
            };
            collected.push(DiffRow {
                block_number: diff.block,
                block_timestamp: ts,
                access_index: diff.index,
                address: addr_str.clone(),
                kind,
                slot: slot_str,
                value,
            });
        }
    }
    collected.sort_by(|a, b| {
        (a.block_number, a.access_index, &a.address, &a.slot).cmp(&(
            b.block_number,
            b.access_index,
            &b.address,
            &b.slot,
        ))
    });
    Ok(collected)
}

struct ParsedSimInputs {
    chain: Arc<leani_chain::Chain>,
    chain_spec: Arc<reth_chainspec::ChainSpec>,
    request: TransactionRequest,
    overrides: StateOverride,
    watch_target: Option<Address>,
    watch_slot: Option<B256>,
}

fn parse_simulate_inputs(args: &SimulateRangeArgs) -> Result<ParsedSimInputs> {
    ensure!(
        args.from_block <= args.to_block,
        "--from-block ({}) must be <= --to-block ({})",
        args.from_block,
        args.to_block
    );
    if args.format == ArchiveExportFormat::Parquet {
        ensure!(
            args.out.is_some(),
            "--out <PATH> is required when --format parquet is selected"
        );
    }
    let chain = leani_chain::ChainRegistry::standard().get(&args.network)?;
    let chain_spec = leani_chain::execution_chain_spec(&chain)?;
    let to_addr: Address = args.to.parse().context("invalid --to address")?;
    let from_addr: Option<Address> = args
        .from
        .as_deref()
        .map(|s| s.parse().context("invalid --from address"))
        .transpose()?;
    let calldata: Bytes = args.data.parse().context("invalid --data hex")?;
    let overrides: StateOverride = match &args.state_override {
        Some(raw) => serde_json::from_str(raw).context("invalid --state-override JSON")?,
        None => StateOverride::default(),
    };
    let watch_target: Option<Address> = match args.on_touch.as_deref() {
        None => None,
        Some("self") => Some(to_addr),
        Some(raw) => Some(
            raw.parse::<Address>()
                .context("invalid --on-touch address")?,
        ),
    };
    let watch_slot: Option<B256> = args
        .watch_slot
        .as_deref()
        .map(|raw| raw.parse::<B256>().context("invalid --watch-slot bytes32"))
        .transpose()?;
    let request = TransactionRequest {
        from: from_addr,
        to: Some(TxKind::Call(to_addr)),
        input: TransactionInput::new(calldata),
        ..TransactionRequest::default()
    };
    Ok(ParsedSimInputs {
        chain,
        chain_spec,
        request,
        overrides,
        watch_target,
        watch_slot,
    })
}

/// `leani archive simulate-range`: run parallel `revm` `eth_call`s over a
/// historical block range with fixed-step or mutation-driven (`--on-touch`)
/// stepping.
pub(super) async fn simulate_range(args: SimulateRangeArgs) -> Result<crate::process::Exit> {
    let ParsedSimInputs {
        chain,
        chain_spec,
        request,
        overrides,
        watch_target,
        watch_slot,
    } = parse_simulate_inputs(&args)?;

    let started = Instant::now();
    let runtime = tokio::runtime::Handle::current();
    let from_block = args.from_block;
    let to_block = args.to_block;
    let stride = args.step.unwrap_or(1).max(1);
    let max_blocks = args.max_blocks;
    let jobs = args.jobs;
    let format = args.format;
    let out_path = args.out.clone();

    let (blocks_scanned, outcomes) = tokio::task::spawn_blocking(move || {
        let archive = open_archive(
            args.corpus.as_deref(),
            args.remote.as_ref(),
            &args.signers,
            args.threshold,
            &chain,
            &runtime,
        )?;
        let stop = Stop::default();
        let blocks = resolve_sim_blocks(
            &archive,
            watch_target,
            watch_slot,
            from_block,
            to_block,
            stride,
            max_blocks,
            &stop,
        )?;
        let outcomes = leani_rpc::simulate_call_range(
            &archive,
            &chain_spec,
            &request,
            &overrides,
            &blocks,
            jobs,
            &stop,
        )
        .map_err(|msg| anyhow!("simulation failed: {msg}"))?;
        Ok::<_, anyhow::Error>((
            to_block.saturating_sub(from_block).saturating_add(1),
            outcomes,
        ))
    })
    .await??;

    match format {
        ArchiveExportFormat::Parquet => {
            let path = out_path
                .as_deref()
                .ok_or_else(|| anyhow!("missing --out"))?;
            write_simulations_parquet(path, &outcomes)?;
        }
        ArchiveExportFormat::Ndjson => {
            write_ndjson(out_path.as_deref(), &outcomes)?;
        }
    }

    let ok_count = outcomes.iter().filter(|o| o.ok).count();
    let err_count = outcomes.len().saturating_sub(ok_count);
    let elapsed_ms = started.elapsed().as_millis().max(1);
    let calls_per_sec = u128::try_from(outcomes.len()).unwrap_or(0) * 1_000 / elapsed_ms;
    eprintln!(
        "Simulated {} / {} blocks ({} ok, {} error) in {} ms (~{} calls/s{}{})",
        outcomes.len(),
        blocks_scanned,
        ok_count,
        err_count,
        elapsed_ms,
        calls_per_sec,
        if watch_target.is_some() {
            ", on-touch"
        } else {
            ""
        },
        out_path
            .as_ref()
            .map_or_else(String::new, |p| format!(" -> {}", p.display()))
    );
    Ok(crate::process::Exit::Success)
}

#[allow(clippy::too_many_arguments)]
fn resolve_sim_blocks(
    archive: &Archive,
    watch_target: Option<Address>,
    watch_slot: Option<B256>,
    from_block: u64,
    to_block: u64,
    stride: u64,
    max_blocks: usize,
    stop: &Stop,
) -> Result<Vec<u64>> {
    if let Some(watch) = watch_target {
        return Ok(
            archive.touched_blocks(watch, watch_slot, from_block, to_block, max_blocks, stop)?
        );
    }
    let mut list = Vec::new();
    let mut current = from_block;
    while current <= to_block && list.len() < max_blocks {
        list.push(current);
        match current.checked_add(stride) {
            Some(next) => current = next,
            None => break,
        }
    }
    Ok(list)
}

fn write_ndjson<T: Serialize>(out: Option<&Path>, rows: &[T]) -> Result<()> {
    if let Some(path) = out {
        if let Some(parent) = path.parent()
            && !parent.as_os_str().is_empty()
        {
            std::fs::create_dir_all(parent)?;
        }
        let mut writer = BufWriter::new(File::create(path)?);
        for row in rows {
            serde_json::to_writer(&mut writer, row)?;
            writer.write_all(b"\n")?;
        }
        writer.flush()?;
    } else {
        let stdout = io::stdout();
        let mut writer = BufWriter::new(stdout.lock());
        for row in rows {
            serde_json::to_writer(&mut writer, row)?;
            writer.write_all(b"\n")?;
        }
        writer.flush()?;
    }
    Ok(())
}

fn write_diffs_parquet(path: &Path, rows: &[DiffRow]) -> Result<()> {
    if let Some(parent) = path.parent()
        && !parent.as_os_str().is_empty()
    {
        std::fs::create_dir_all(parent)?;
    }
    let schema = Arc::new(Schema::new(vec![
        ArrowField::new("block_number", DataType::UInt64, false),
        ArrowField::new("block_timestamp", DataType::UInt64, false),
        ArrowField::new("access_index", DataType::UInt64, false),
        ArrowField::new("address", DataType::Utf8, false),
        ArrowField::new("kind", DataType::Utf8, false),
        ArrowField::new("slot", DataType::Utf8, true),
        ArrowField::new("value", DataType::Utf8, false),
    ]));

    let mut block_numbers = UInt64Builder::with_capacity(rows.len());
    let mut timestamps = UInt64Builder::with_capacity(rows.len());
    let mut access_indexes = UInt64Builder::with_capacity(rows.len());
    let mut addresses = StringBuilder::new();
    let mut kinds = StringBuilder::new();
    let mut slots = StringBuilder::new();
    let mut values = StringBuilder::new();

    for row in rows {
        block_numbers.append_value(row.block_number);
        timestamps.append_value(row.block_timestamp);
        access_indexes.append_value(row.access_index);
        addresses.append_value(&row.address);
        kinds.append_value(&row.kind);
        match &row.slot {
            Some(s) => slots.append_value(s),
            None => slots.append_null(),
        }
        values.append_value(&row.value);
    }

    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(block_numbers.finish()) as Arc<dyn arrow_array::Array>,
            Arc::new(timestamps.finish()),
            Arc::new(access_indexes.finish()),
            Arc::new(addresses.finish()),
            Arc::new(kinds.finish()),
            Arc::new(slots.finish()),
            Arc::new(values.finish()),
        ],
    )?;

    let props = WriterProperties::builder()
        .set_compression(Compression::ZSTD(ZstdLevel::default()))
        .build();
    let file = File::create(path)?;
    let mut writer = ArrowWriter::try_new(file, schema, Some(props))?;
    writer.write(&batch)?;
    writer.close()?;
    Ok(())
}

fn write_simulations_parquet(path: &Path, rows: &[RangeCallOutcome]) -> Result<()> {
    if let Some(parent) = path.parent()
        && !parent.as_os_str().is_empty()
    {
        std::fs::create_dir_all(parent)?;
    }
    let schema = Arc::new(Schema::new(vec![
        ArrowField::new("block_number", DataType::UInt64, false),
        ArrowField::new("timestamp", DataType::UInt64, false),
        ArrowField::new("ok", DataType::Boolean, false),
        ArrowField::new("result", DataType::Utf8, true),
        ArrowField::new("error", DataType::Utf8, true),
    ]));

    let mut block_numbers = UInt64Builder::with_capacity(rows.len());
    let mut timestamps = UInt64Builder::with_capacity(rows.len());
    let mut oks = BooleanBuilder::with_capacity(rows.len());
    let mut results = StringBuilder::new();
    let mut errors = StringBuilder::new();

    for row in rows {
        block_numbers.append_value(row.block_number);
        timestamps.append_value(row.timestamp);
        oks.append_value(row.ok);
        match &row.result {
            Some(r) => results.append_value(r),
            None => results.append_null(),
        }
        match &row.error {
            Some(e) => errors.append_value(e),
            None => errors.append_null(),
        }
    }

    let block_col: UInt64Array = block_numbers.finish();
    let ts_col: UInt64Array = timestamps.finish();
    let ok_col: BooleanArray = oks.finish();
    let res_col: StringArray = results.finish();
    let err_col: StringArray = errors.finish();

    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(block_col) as Arc<dyn arrow_array::Array>,
            Arc::new(ts_col),
            Arc::new(ok_col),
            Arc::new(res_col),
            Arc::new(err_col),
        ],
    )?;

    let props = WriterProperties::builder()
        .set_compression(Compression::ZSTD(ZstdLevel::default()))
        .build();
    let file = File::create(path)?;
    let mut writer = ArrowWriter::try_new(file, schema, Some(props))?;
    writer.write(&batch)?;
    writer.close()?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use clap::Parser as _;
    use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;

    use super::*;
    use crate::cli::{ArchiveCommand, Cli, Command};

    /// A local corpus is read under the rules of `--network`, so one of
    /// another chain is refused.
    #[test]
    fn a_corpus_of_another_chain_than_the_network_is_refused() {
        let directory = tempfile::tempdir().expect("tempdir");
        let corpus = super::super::tests::corpus_of(directory.path(), "mainnet", 1, |_| {
            leani_primitives::BlockHash::ZERO
        });
        let runtime = tokio::runtime::Builder::new_current_thread()
            .build()
            .expect("runtime");
        let open = |network: &str| {
            let chain = leani_chain::ChainRegistry::standard()
                .get(network)
                .expect("chain");
            open_archive(Some(&corpus), None, &[], 1, &chain, runtime.handle())
        };
        assert!(open("mainnet").is_ok());
        let Err(error) = open("sepolia") else {
            panic!("another chain's corpus is refused");
        };
        assert!(format!("{error:#}").contains("chain"), "{error:#}");
    }

    #[test]
    fn cli_parses_export_diffs_and_simulate_range() {
        let export_cli = Cli::try_parse_from([
            "leani",
            "archive",
            "export-diffs",
            "--contract",
            "0x88e6A0c2dDD26FEEb64F039a2c41296FcB3f5640",
            "--from-block",
            "21000000",
            "--to-block",
            "21000100",
            "--format",
            "parquet",
            "--out",
            "/tmp/diffs.parquet",
        ])
        .expect("export-diffs cli");
        assert!(matches!(
            export_cli.command,
            Command::Archive {
                command: ArchiveCommand::ExportDiffs(_)
            }
        ));

        let sim_cli = Cli::try_parse_from([
            "leani",
            "archive",
            "simulate-range",
            "--to",
            "0x88e6A0c2dDD26FEEb64F039a2c41296FcB3f5640",
            "--data",
            "0x3850c7bd",
            "--from-block",
            "21000000",
            "--to-block",
            "21000100",
            "--on-touch",
            "--jobs",
            "4",
        ])
        .expect("simulate-range cli");
        let Command::Archive {
            command: ArchiveCommand::SimulateRange(sim),
        } = sim_cli.command
        else {
            panic!("expected SimulateRange");
        };
        assert_eq!(sim.on_touch.as_deref(), Some("self"));
    }

    #[test]
    fn parquet_writers_roundtrip_diffs_and_simulations() {
        let dir = tempfile::tempdir().expect("tempdir");
        let diff_path = dir.path().join("diffs.parquet");
        write_diffs_parquet(
            &diff_path,
            &[DiffRow {
                block_number: 42,
                block_timestamp: 1_700_000_000,
                access_index: 3,
                address: "0x88e6a0c2ddd26feeb64f039a2c41296fcb3f5640".to_owned(),
                kind: "slot".to_owned(),
                slot: Some(format!("{:#066x}", alloy_primitives::U256::ZERO)),
                value: format!("{:#066x}", alloy_primitives::U256::from(123)),
            }],
        )
        .expect("write diffs parquet");
        let reader = ParquetRecordBatchReaderBuilder::try_new(File::open(&diff_path).unwrap())
            .unwrap()
            .build()
            .unwrap();
        let batches: Vec<_> = reader.collect::<Result<_, _>>().unwrap();
        assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 1);

        let sim_path = dir.path().join("sim.parquet");
        write_simulations_parquet(
            &sim_path,
            &[RangeCallOutcome {
                block_number: 42,
                timestamp: 1_700_000_000,
                ok: true,
                result: Some("0x1234".to_owned()),
                error: None,
            }],
        )
        .expect("write sim parquet");
        let sim_reader = ParquetRecordBatchReaderBuilder::try_new(File::open(&sim_path).unwrap())
            .unwrap()
            .build()
            .unwrap();
        let sim_batches: Vec<_> = sim_reader.collect::<Result<_, _>>().unwrap();
        assert_eq!(
            sim_batches.iter().map(RecordBatch::num_rows).sum::<usize>(),
            1
        );
    }
}

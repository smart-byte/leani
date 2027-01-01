//! Command-line contract.

use std::{num::NonZeroUsize, path::PathBuf, time::Duration};

use clap::{Args, Parser, Subcommand, ValueEnum};
use serde::{Deserialize, Serialize};

/// Low-storage, source-interchangeable Ethereum indexing node.
#[derive(Clone, Debug, Parser)]
#[command(name = "leani", version, propagate_version = true)]
pub struct Cli {
    /// Path to the versioned TOML configuration.
    ///
    /// When omitted, Leani uses `./leani.toml`. `LEANI_CONFIG` provides a
    /// persistent override without repeating this flag. For `init`, this
    /// selects the new file instead.
    #[arg(long, global = true, env = "LEANI_CONFIG")]
    pub config: Option<PathBuf>,

    /// Log rendering format.
    #[arg(long, global = true, value_enum, default_value_t = LogFormat::Pretty)]
    pub log_format: LogFormat,

    /// Tracing filter, e.g. `info,leani=debug`.
    #[arg(long, global = true, env = "LEANI_LOG")]
    pub log_filter: Option<String>,

    #[command(subcommand)]
    pub command: Command,
}

#[derive(Clone, Debug, Subcommand)]
pub enum Command {
    /// Validate and describe configuration without mutating state.
    Doctor {
        /// Emit machine-readable JSON.
        #[arg(long)]
        json: bool,
    },
    /// Start configured sources, processors, stores, and serving endpoints.
    Serve,
    /// Print the guide for agents and scripts that matches this binary.
    #[command(after_help = "Examples:
  leani guide
  leani guide processors
  leani guide config

Written for agents and scripts. For tutorials and guides, see https://leani.dev/docs/.")]
    Guide {
        /// Section to print [default: the overview].
        #[arg(value_enum)]
        topic: Option<GuideTopic>,
    },
    /// Create a configuration.
    ///
    /// A compact one for a built-in processor; with any requirement flag,
    /// --requirements, or --json, a full one built for what you need, each
    /// derived setting commented with why.
    #[command(after_help = "Examples:
  leani init blocks
  leani init blocks --network base
  leani init uniswap-v3 ETH/USDC --data-dir data
  leani init uniswap-v3 ETH/USDC --keep window --window-days 30 --memory 1GiB --bandwidth 100
  leani init --requirements requirements.json --json
  leani init blocks --keep result --follow none --history-from-block 20000000

`leani guide config` documents the requirements. Without a terminal, pass --yes only
after the user has approved the checkpoint providers.")]
    Init {
        /// Processor preset to configure; --requirements names its own.
        #[arg(value_enum, required_unless_present = "requirements")]
        protocol: Option<SubscribeProtocol>,
        /// Optional protocol targets; Uniswap requires one or more markets such as `ETH/USDC`.
        #[arg(num_args = 0.., value_name = "TARGET")]
        targets: Vec<String>,
        /// Chain to follow: a built-in chain entry or its alias, such as
        /// `base`, `op`, `arbitrum-one`, `robinhood`, or `hoodi`.
        #[arg(long, default_value = "ethereum-mainnet")]
        network: String,
        /// Data directory for the generated configuration [default: `data` beside it].
        #[arg(long)]
        data_dir: Option<PathBuf>,
        /// Checkpoint provider used for weak-subjectivity quorum (repeatable or
        /// comma-delimited) [default: the providers the chain entry names; a
        /// rollup's L1 anchor uses Ethereum Mainnet's].
        #[arg(
            long,
            value_delimiter = ',',
            env = "LEANI_CHECKPOINT_URLS",
            hide_env_values = true
        )]
        checkpoint_url: Vec<url::Url>,
        /// Number of independent checkpoint providers that must agree.
        #[arg(long, default_value_t = 2)]
        checkpoint_quorum: usize,
        /// Accept a new checkpoint provider quorum without interactive confirmation.
        #[arg(long)]
        yes: bool,
        /// How much to keep for queries or your app.
        #[arg(long, value_enum)]
        keep: Option<Keep>,
        /// Days `--keep window` keeps [default: 30].
        #[arg(long, value_name = "DAYS")]
        window_days: Option<u64>,
        /// Which blocks to follow as they arrive.
        #[arg(long, value_enum)]
        follow: Option<Follow>,
        /// First block to backfill.
        #[arg(long, value_name = "BLOCK")]
        history_from_block: Option<u64>,
        /// Memory the node may use, such as `1GiB`.
        #[arg(long, value_name = "BYTES")]
        memory: Option<crate::config::HumanBytes>,
        /// Disk the node may use, such as `20GiB`.
        #[arg(long, value_name = "BYTES")]
        disk: Option<crate::config::HumanBytes>,
        /// The host's link, in megabits per second.
        #[arg(long, value_name = "MBIT")]
        bandwidth: Option<u64>,
        /// Tuning recipes to apply instead of the ones the limits call for
        /// (comma-delimited).
        #[arg(long, value_enum, value_delimiter = ',')]
        tuning: Vec<Recipe>,
        /// Requirements as JSON, as `leani guide config` describes, from a
        /// file or `-` for stdin. They replace the preset and the requirement
        /// flags.
        #[arg(long, value_name = "FILE", conflicts_with_all = [
            "protocol", "targets", "keep", "window_days", "follow",
            "history_from_block", "memory", "disk", "bandwidth", "tuning",
        ])]
        requirements: Option<PathBuf>,
        /// Print what was built as JSON: the configuration, the settings it
        /// derived and why, warnings, and next steps.
        #[arg(long)]
        json: bool,
    },
    /// Stream live processor output from an embedded runtime or a running node.
    #[command(after_help = "Examples:
  leani subscribe blocks
  leani subscribe blocks --finality finalized
  leani subscribe uniswap-v3 ETH/USDC --json
  leani subscribe blocks --json --once --timeout 5m
  leani subscribe blocks --once --finality unattested

Exit codes: 0 success or stopped, 124 --timeout elapsed before --once was
satisfied, 130 interrupted before --once was satisfied.")]
    Subscribe {
        /// Built-in subscription feed to activate.
        #[arg(value_enum)]
        protocol: SubscribeProtocol,
        /// Optional feed targets; Uniswap requires one or more markets such as `ETH/USDC`.
        #[arg(num_args = 0.., value_name = "TARGET")]
        targets: Vec<String>,
        /// Rendering contract for stdout.
        #[arg(long, value_enum, default_value_t = SubscribeFormat::Pretty)]
        format: SubscribeFormat,
        /// Shorthand for `--format json`.
        #[arg(long, conflicts_with = "format")]
        json: bool,
        /// Where the subscription processor should run.
        #[arg(long, value_enum, default_value_t = SubscribeMode::Auto)]
        mode: SubscribeMode,
        /// Base URL of an already running Leani node.
        #[arg(long)]
        endpoint: Option<url::Url>,
        /// Processor instance or unambiguous processor kind on a running node.
        #[arg(long)]
        processor: Option<String>,
        /// Optional bearer token for a running node.
        #[arg(long, env = "LEANI_API_TOKEN", hide_env_values = true)]
        token: Option<String>,
        /// Lowest level that counts as a result: `unattested` (default),
        /// `attested`, `confirmed`, or `finalized`.
        #[arg(long, value_enum, default_value_t = SubscribeFinality::Unattested)]
        finality: SubscribeFinality,
        /// Finality transport for the embedded runtime.
        #[arg(long, value_enum, default_value_t = SubscribeFinalitySource::Auto)]
        finality_source: SubscribeFinalitySource,
        /// Checkpoint provider used for weak-subjectivity quorum (repeatable or comma-delimited).
        #[arg(
            long,
            value_delimiter = ',',
            default_values = [
                "https://ethereum-beacon-api.publicnode.com/",
                "https://mainnet.checkpoint.sigp.io/",
                "https://beaconstate-mainnet.chainsafe.io/"
            ],
            env = "LEANI_CHECKPOINT_URLS",
            hide_env_values = true
        )]
        checkpoint_url: Vec<url::Url>,
        /// Number of independent checkpoint providers that must agree.
        #[arg(long, default_value_t = 2)]
        checkpoint_quorum: usize,
        /// Accept a new checkpoint provider quorum without interactive confirmation.
        #[arg(long)]
        yes: bool,
        /// Persistent directory for the lightweight embedded runtime.
        #[arg(long)]
        data_dir: Option<PathBuf>,
        /// Exit after the first matching update.
        #[arg(long)]
        once: bool,
        /// Stop after this long, e.g. `90s`, `5m`, or `300` (seconds); with
        /// `--once`, exit 124 if nothing matched.
        #[arg(long, value_name = "DURATION", value_parser = parse_duration)]
        timeout: Option<Duration>,
    },
    /// Reset reconstructible local runtime state for cold-start testing.
    Reset {
        #[command(subcommand)]
        command: ResetCommand,
    },
    /// Process a historical block range and then exit.
    #[command(after_help = "Examples:
  leani backfill --from-block 17000000 --to-block 17000999
  leani backfill --processor weth-transfers --from-block 17000000 --to-block 17000009
  leani backfill --endpoint http://127.0.0.1:18080 --from-block 17000000 --to-block 17000999")]
    Backfill {
        /// Configured processor instance or kind [default: the only configured processor].
        #[arg(long)]
        processor: Option<String>,
        /// First block of the range, inclusive.
        #[arg(long, visible_alias = "from")]
        from_block: u64,
        /// Last block of the range, inclusive.
        #[arg(long, visible_alias = "to")]
        to_block: u64,
        /// Submit to an already running node, preserving an optional URL prefix.
        #[arg(long)]
        endpoint: Option<url::Url>,
        /// Bearer token for a running node.
        #[arg(long, env = "LEANI_API_TOKEN", hide_env_values = true)]
        token: Option<String>,
    },
    /// Create Wasm processors and run them over finalized history.
    Processor {
        #[command(subcommand)]
        command: ProcessorCommand,
    },
    /// Inspect or probe configured data sources.
    Source {
        #[command(subcommand)]
        command: SourceCommand,
    },
    /// Write eraE archives of finalized history.
    Erae {
        #[command(subcommand)]
        command: EraeCommand,
    },
    /// Experimental: serve a remote archive with one command; build what an
    /// archive node reads besides a corpus: period files, bases, hash
    /// locators and index bundles; and sign their manifests.
    Archive {
        #[command(subcommand)]
        command: ArchiveCommand,
    },
    /// Compare normalized source exports or render exact RPC response vectors.
    #[command(hide = true)]
    Conformance {
        #[command(subcommand)]
        command: ConformanceCommand,
    },
    /// Run a reproducible historical throughput and storage measurement.
    #[command(hide = true)]
    Benchmark {
        /// Optional benchmark orchestration command.
        #[command(subcommand)]
        command: Option<Box<BenchmarkCommand>>,
        /// Isolated stage or full pipeline to measure.
        #[arg(long, value_enum, default_value_t = BenchmarkMode::Process)]
        mode: BenchmarkMode,
        /// Product storage/delivery policy measured by the selected stage.
        #[arg(long, value_enum)]
        profile: Option<BenchmarkProductProfile>,
        /// Destination path used by delivery modes.
        #[arg(long, value_enum, default_value_t = BenchmarkDestination::RustHttp)]
        destination: BenchmarkDestination,
        /// `PostgreSQL` schema exercised by the SDK destination.
        #[arg(long, value_enum, default_value_t = BenchmarkPostgresSchema::GenericEventLog)]
        postgres_schema: BenchmarkPostgresSchema,
        /// Deterministic material shape.
        #[arg(long, value_enum, default_value_t = BenchmarkCorpus::BlobsLike)]
        corpus: BenchmarkCorpus,
        /// Number of generated finalized blocks.
        #[arg(long, default_value_t = 10_000)]
        blocks: u64,
        /// Stable corpus seed recorded in the report.
        #[arg(long, default_value_t = 1)]
        seed: u64,
        /// Physical source chunk size in blocks.
        #[arg(long, default_value_t = 2_048)]
        chunk_blocks: u64,
        /// Blocks per immutable artifact segment.
        #[arg(long, default_value_t = 8_192)]
        artifact_segment_blocks: u64,
        /// Compression used by immutable artifact segments.
        #[arg(long, value_enum, default_value_t = BenchmarkArtifactCompression::Snappy)]
        artifact_segment_compression: BenchmarkArtifactCompression,
        /// Background artifact compaction cadence in milliseconds.
        #[arg(long, default_value_t = 100)]
        artifact_compaction_interval_ms: u64,
        /// Maximum artifact segments published per background cycle.
        #[arg(long, default_value_t = 4)]
        artifact_compaction_maximum_segments_per_cycle: usize,
        /// Unreported warm-up runs.
        #[arg(long, default_value_t = 1)]
        warmups: u32,
        /// Measured runs retained in the report.
        #[arg(long, default_value_t = 3)]
        runs: u32,
        /// Resource sample interval in milliseconds.
        #[arg(long, default_value_t = 200)]
        sample_interval_ms: u64,
        /// Optional fixed delay after each destination batch.
        #[arg(long, default_value_t = 0)]
        consumer_delay_ms: u64,
        /// Reopen the SDK/PostgreSQL stream after every N acknowledged batches (zero disables).
        #[arg(long, default_value_t = 0)]
        consumer_reconnect_every_batches: u64,
        /// Simulate losing the first successful SDK/PostgreSQL acknowledgement response.
        #[arg(long, default_value_t = false)]
        consumer_drop_ack_response_once: bool,
        /// Finalized live blocks committed while history is acquired and delivered.
        #[arg(long, default_value_t = 0)]
        concurrent_live_blocks: u64,
        /// Delay between synthetic live commits in milliseconds.
        #[arg(long, default_value_t = 10)]
        live_block_interval_ms: u64,
        /// Parallel processor map tasks.
        #[arg(long, default_value_t = 4)]
        mapper_concurrency: usize,
        /// Node-wide concurrently active physical source chunks.
        #[arg(long, default_value_t = 4)]
        maximum_active_chunks: usize,
        /// Node-wide mapped-delta byte budget.
        #[arg(long, default_value_t = 134_217_728)]
        maximum_mapped_bytes: u64,
        /// Maximum blocks per atomic `SQLite` history commit.
        #[arg(long, default_value_t = 128)]
        commit_maximum_blocks: usize,
        /// Maximum domain changes per atomic `SQLite` history commit.
        #[arg(long, default_value_t = 10_000)]
        commit_maximum_changes: usize,
        /// Maximum stable-encoded change bytes per history commit.
        #[arg(long, default_value_t = 16_777_216)]
        commit_maximum_encoded_bytes: u64,
        /// Flush delay for a partially filled history commit.
        #[arg(long, default_value_t = 50)]
        commit_maximum_delay_ms: u64,
        /// Target p95 `SQLite` writer hold time for adaptive history commits.
        #[arg(long, default_value_t = 20)]
        commit_target_writer_hold_ms: u64,
        /// Target uncompressed encoded bytes per delivered history batch.
        #[arg(long, default_value_t = 4_194_304)]
        delivery_target_encoded_bytes: u64,
        /// Hard maximum uncompressed encoded bytes per delivery batch.
        #[arg(long, default_value_t = 16_777_216)]
        delivery_maximum_encoded_bytes: u64,
        /// Hard maximum domain events per delivery batch.
        #[arg(long, default_value_t = 20_000)]
        delivery_maximum_events: u64,
        /// Hard maximum processed blocks represented by one delivery batch.
        #[arg(long, default_value_t = 8_192)]
        delivery_maximum_processed_blocks: u64,
        /// Flush delay for a partially filled delivery batch.
        #[arg(long, default_value_t = 50)]
        delivery_maximum_delay_ms: u64,
        /// Maximum encoded batches queued per connection.
        #[arg(long, default_value_t = 4)]
        delivery_maximum_buffered_batches: usize,
        /// Maximum encoded bytes queued per connection.
        #[arg(long, default_value_t = 67_108_864)]
        delivery_maximum_buffered_bytes: u64,
        /// Delivery transport compression.
        #[arg(long, value_enum, default_value_t = BenchmarkCompression::Gzip)]
        delivery_compression: BenchmarkCompression,
        /// Optional JSON report destination.
        #[arg(long)]
        report: Option<PathBuf>,
        /// Optional immutable NDJSON destination for high-frequency samples.
        #[arg(long)]
        samples_report: Option<PathBuf>,
    },
    /// Run explicit end-to-end verification gates.
    #[command(hide = true)]
    E2e {
        #[command(subcommand)]
        command: E2eCommand,
    },
    /// Inspect and maintain the durable store.
    Db {
        #[command(subcommand)]
        command: DbCommand,
    },
}

/// A duration such as `30s`, `5m`, or `1h30m`; a bare number counts
/// seconds, as `timeout(1)` does.
fn parse_duration(value: &str) -> Result<Duration, humantime::DurationError> {
    value.parse::<u64>().map_or_else(
        |_| humantime::parse_duration(value),
        |seconds| Ok(Duration::from_secs(seconds)),
    )
}

#[derive(Clone, Debug, Subcommand)]
pub enum ProcessorCommand {
    /// Create a Wasm processor as a Rust crate or a TypeScript package.
    ///
    /// The processor is generated from a spec of the onchain data to keep,
    /// copied from a template's source, or the starter.
    #[command(after_help = "Examples:
  leani processor create usdc-transfers
  leani processor create usdc-transfers --language typescript
  leani processor create usdc-volume --spec spec.json
  leani processor create my-decoder --template event-decoder --language typescript
  echo '{\"data\":{\"kind\":\"blocks\"}}' | leani processor create gas --spec - --json

A spec names the data and what to keep of it:

  {\"name\": \"usdc-volume\",
   \"data\": {\"kind\": \"events\", \"contracts\": [\"0xa0b8...\"],
            \"events\": [\"Transfer(address indexed from, address indexed to, uint256 value)\"]},
   \"keep\": {\"kind\": \"totals\", \"by\": \"to\", \"sum\": [\"value\"]}}

data.kind is events, transactions (to, from, functions), or blocks; each takes
fields to keep, all by default. keep.kind is rows or totals. The project
carries the guest SDK of this binary: Rust builds with cargo, TypeScript (as
AssemblyScript compiles it) with npm. `leani guide processors` describes specs
and the processor contract.")]
    Create {
        /// Directory to create; its last component names the project.
        directory: PathBuf,
        /// The spec as JSON, or `-` for standard input.
        #[arg(long, conflicts_with = "template")]
        spec: Option<PathBuf>,
        /// Start from a bundled template's source instead.
        #[arg(long)]
        template: Option<String>,
        /// The language to write it in; a spec may name one.
        #[arg(long, value_enum)]
        language: Option<ProcessorLanguage>,
        /// Print the result as JSON.
        #[arg(long)]
        json: bool,
    },
    /// Run a Wasm or registered processor over finalized history and print
    /// its changes.
    #[command(after_help = "Examples:
  leani processor run ./usdc-volume --from-block 21000000 --to-block 21000099
  leani processor run transfers.wasm --from-block 21000000 --to-block 21000099 --param minValue=1000000000
  leani processor run --template event-decoder --from 21000000 --to 21000009 \\
    --params '{\"events\":[\"Transfer(address indexed from, address indexed to, uint256 value)\"]}'
  leani processor run --processor erc20-balances --from 21000000 --to 21000099 \\
    --params '{\"addresses\":[\"0xa0b86991c6218b36c1d19d4a2e9eb0ce3606eb48\"]}'

Each change prints as one JSON line on stdout; progress and the report go to
stderr. A project's directory, as `leani processor create` writes it, is built
first with its own toolchain, cargo or npm: the build's output goes to stderr,
and a failed build runs nothing. Sources, chain, and finality come from the
configuration file; its processors are ignored. Build modules with the
leani-wasm-guest crate, or run
a bundled template: block-gas, erc20-transfers, token-volume, event-decoder.
--processor runs a registered processor instead, such as a built-in one,
its parameters as its settings.")]
    Run {
        /// A Wasm module built with leani-wasm-guest, or a processor project's
        /// directory, which is built first.
        #[arg(
            required_unless_present_any = ["template", "processor"],
            value_name = "MODULE|PROJECT"
        )]
        module: Option<PathBuf>,
        /// A bundled template instead of a module file; without parameters
        /// it runs with its example parameters.
        #[arg(long, conflicts_with = "module")]
        template: Option<String>,
        /// A registered processor instead of a module, such as
        /// `erc20-balances`; the parameters are its settings, as its
        /// `[[processors]]` entry would hold them.
        #[arg(long, conflicts_with_all = ["module", "template"])]
        processor: Option<String>,
        /// First block of the range, inclusive.
        #[arg(long, visible_alias = "from")]
        from_block: u64,
        /// Last block of the range, inclusive.
        #[arg(long, visible_alias = "to")]
        to_block: u64,
        /// One parameter, as KEY=VALUE (repeatable); VALUE is read as JSON when it parses, else as a string, as are integers past 2^63.
        #[arg(long = "param", value_name = "KEY=VALUE")]
        params: Vec<String>,
        /// Every parameter as one JSON object; --param entries override its keys.
        #[arg(long = "params", value_name = "JSON")]
        params_json: Option<String>,
        /// Keep the run's state here instead of in a temporary directory; a
        /// later run there must use the same module, parameters, and
        /// --from-block.
        #[arg(long)]
        data_dir: Option<PathBuf>,
    },
}

/// The language `leani processor create` writes a processor in.
#[derive(Clone, Copy, Debug, Eq, PartialEq, ValueEnum)]
pub enum ProcessorLanguage {
    /// A crate that cargo builds.
    Rust,
    /// A package that npm builds with the `assemblyscript` compiler.
    Typescript,
}

/// Sections of `leani guide` beyond the overview.
#[derive(Clone, Copy, Debug, Eq, PartialEq, ValueEnum)]
pub enum GuideTopic {
    /// Built-in processors, event decoding, backfills, and custom processors.
    Processors,
    /// Building a node configuration from requirements with `leani init`.
    Config,
}

/// How much a built configuration keeps.
#[derive(Clone, Copy, Debug, Default, Deserialize, Eq, PartialEq, ValueEnum)]
#[serde(rename_all = "kebab-case")]
pub enum Keep {
    /// Everything the processor writes, for queries.
    #[default]
    Everything,
    /// The last `--window-days` days, for queries.
    Window,
    /// The current value of each key.
    Latest,
    /// One result for a finite range, handed to your app.
    Result,
    /// Nothing to query: every change waits until your app's database
    /// confirms it.
    Stream,
    /// Nothing to query: a short best-effort stream of the live head.
    Live,
}

/// Which blocks a built configuration follows.
#[derive(Clone, Copy, Debug, Default, Deserialize, Eq, PartialEq, ValueEnum)]
#[serde(rename_all = "kebab-case")]
pub enum Follow {
    /// The live head, undoing blocks a reorg replaces.
    #[default]
    Head,
    /// Finalized blocks only.
    Finalized,
    /// No live blocks: history only.
    None,
}

/// A measured tuning recipe from the configuration guide; requirements
/// spell it in camel case, such as `lessMemory`.
#[derive(Clone, Copy, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd, Serialize, ValueEnum)]
#[serde(rename_all = "camelCase")]
pub enum Recipe {
    LimitedMemory,
    LessMemory,
    TransactionsFromXatu,
    SlowDisk,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, ValueEnum)]
pub enum SubscribeProtocol {
    Blocks,
    UniswapV3,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, ValueEnum)]
pub enum SubscribeFormat {
    Pretty,
    Json,
    Raw,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, ValueEnum)]
pub enum SubscribeMode {
    /// Attach to a reachable node from the endpoint or local config, otherwise run embedded.
    Auto,
    /// Require an existing node and never fall back to an embedded runtime.
    Client,
    /// Always start the lightweight embedded runtime.
    Embedded,
}

/// Lowest chain-confidence level that counts as a subscription result.
#[derive(Clone, Copy, Debug, Eq, PartialEq, ValueEnum)]
pub enum SubscribeFinality {
    /// Print blocks as soon as the live lane accepts them: peers agree on the
    /// header, it passes Leani's header rules and extends the delivered chain.
    /// The sync committee has not attested them yet, so they can be undone.
    Unattested,
    /// Print blocks once the sync committee attested them; a reorg can still
    /// remove them.
    Attested,
    /// Print blocks once the node's `[confirmation]` endpoints report that
    /// Ethereum's Fast Confirmation Rule confirmed them.
    Confirmed,
    /// Print blocks only after Ethereum consensus has finalized them, or,
    /// on a rollup, the Ethereum block carrying their batch.
    Finalized,
    /// Print a rollup's blocks only after its settlement contracts on
    /// Ethereum accepted them, days later. Needs a node with an L1 anchor.
    Settled,
}

impl SubscribeFinality {
    /// The lowest level a printed row has.
    #[must_use]
    pub const fn level(self) -> leani_primitives::Finality {
        match self {
            Self::Unattested => leani_primitives::Finality::Unattested,
            Self::Attested => leani_primitives::Finality::Attested,
            Self::Confirmed => leani_primitives::Finality::Confirmed,
            Self::Finalized => leani_primitives::Finality::Finalized,
            Self::Settled => leani_primitives::Finality::Settled,
        }
    }

    /// Whether printed rows are never undone, so each prints once.
    #[must_use]
    pub const fn final_only(self) -> bool {
        matches!(self, Self::Finalized | Self::Settled)
    }

    /// The publish mode of the embedded processor for this level.
    #[must_use]
    pub const fn publish_mode(self) -> crate::config::PublishMode {
        match self {
            Self::Unattested => crate::config::PublishMode::Unattested,
            Self::Attested => crate::config::PublishMode::Attested,
            Self::Confirmed => crate::config::PublishMode::Confirmed,
            Self::Finalized => crate::config::PublishMode::Finalized,
            Self::Settled => crate::config::PublishMode::Settled,
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, ValueEnum)]
pub enum SubscribeFinalitySource {
    /// Reuse an explicit node profile, otherwise follow consensus P2P peers.
    Auto,
    /// Fetch proof-carrying light-client updates over HTTP.
    BeaconApi,
    /// Fetch proof-carrying light-client updates from consensus P2P peers,
    /// and from Beacon API endpoints while no peer serves them.
    P2p,
}

/// Explicit trust for offline signature checks and operator repairs.
#[derive(Clone, Debug, Args)]
pub struct ArchiveSigners {
    /// Trusted Ethereum address. Repeat for multiple signers.
    #[arg(long = "signer", value_name = "ADDRESS", required = true)]
    pub signers: Vec<alloy_primitives::Address>,
    /// Number of distinct trusted signatures required.
    #[arg(long, default_value_t = 1)]
    pub threshold: usize,
}

#[derive(Clone, Debug, Subcommand)]
pub enum ArchiveCommand {
    /// Serve an archive a web server publishes, configured by these flags
    /// alone: any account, slot, code and call over JSON-RPC, at the
    /// archive's blocks, read over the network and cached on disk, and at
    /// the chain's newest, which the node follows.
    #[command(after_help = "Examples:
  leani archive serve
  leani archive serve --remote https://data.example.org/archive/ --signer 0x... --no-live
  leani archive serve --remote https://data.example.org/archive/ --signer 0x... \\
    --erae-endpoint https://data.example.org/erae/ --max-disk 50GiB --port 18545

Without `--remote` it reads the chain's archive on archive.leani.dev and
trusts the releases its publisher signed; another archive needs the `--signer`
of its releases. JSON-RPC answers on 127.0.0.1, port 8545 by default, and
with `--account-api` so does the Etherscan-style API at /api. The node follows Mainnet over P2P from a checkpoint two providers
agree on, which it asks to trust unless `--yes`, and proves state after the
archive's last block from execution peers, then from any `--proof-endpoint`.
Blocks between the archive's last and the recent ones have state from the
block access lists peers send, which blocks carry from the Amsterdam fork on.
With `--no-live` it follows no chain: `latest` is the archive's last block.
On its first start
it downloads the index bundles the server's manifest lists, one per 32 eras,
and with each newer release the ones it lacks; `--no-index` does without
them. For any other
setting, write a configuration for `leani serve`.")]
    Serve(Box<ServeArchive>),
    /// Generate what an archive holds, a step at a time or all of it: its
    /// corpus re-executed from eraE, its logs corpus, packs, a hash locator,
    /// an address index and an index bundle. With no step named, these run in
    /// order, each going on from what an earlier run left. The steps `periods`,
    /// `base` and `keys` are for an archive without packs and run only when
    /// named.
    Generate(Box<GenerateArchive>),
    /// Write the release of a corpus, its periods and its logs corpus: the
    /// one file a node reads a remote archive by, which names the corpus's
    /// last whole era, at or below its anchor, the runs of the era after it
    /// up to the anchor, and the digest of each manifest, written next to
    /// it as a copy named by that digest. A server
    /// publishes the corpus at its root, the periods in `periods/` and the
    /// logs corpus in `logs/`; sign the release with `leani archive sign`.
    #[command(after_help = "Examples:
  leani archive release --corpus /srv/pub --periods /srv/pub/periods --logs /srv/pub/logs
  leani archive sign --key-file ./publisher.key /srv/pub/release.json")]
    Release {
        /// The corpus directory, the archive's root.
        #[arg(long)]
        corpus: PathBuf,
        /// The periods directory, published as `periods/`.
        #[arg(long)]
        periods: Option<PathBuf>,
        /// The logs corpus directory, published as `logs/`.
        #[arg(long)]
        logs: Option<PathBuf>,
        /// The locator of the corpus's transaction and block hashes,
        /// published as `locator/`, each bucket named by its digest.
        #[arg(long)]
        locator: Option<PathBuf>,
    },
    /// Check a corpus, its periods and its logs corpus before they are
    /// published: each file's size and root, every record against its hash,
    /// each file's content and changes roots recomputed from what it holds,
    /// its kind, chain and parent block, each index's routes to its units,
    /// each sidecar, period, base and address index rebuilt from the files
    /// it was derived from, and each block's access list rebuilt from an era
    /// and its reads file; then each period and base opens as a node opens
    /// it. Files must be whole, not cut into pieces.
    #[command(after_help = "Examples:
  leani archive verify --corpus ./corpus --periods ./periods --logs ./logs")]
    Verify {
        /// The corpus directory.
        #[arg(long)]
        corpus: PathBuf,
        /// A directory of periods and bases with its `periods.json`.
        #[arg(long)]
        periods: Option<PathBuf>,
        /// A logs corpus directory.
        #[arg(long)]
        logs: Option<PathBuf>,
        /// The locator the server publishes, compared with `--against`.
        #[arg(long)]
        locator: Option<PathBuf>,
        /// Files checked at once.
        #[arg(long, default_value = "4")]
        jobs: NonZeroUsize,
        /// The URL of a server that publishes the corpus, a directory ending
        /// in `/`: once the local files check, every file it serves is
        /// compared with the local copy, piece by piece, and its release is
        /// read as a node reads it, signed by the local copy's signers.
        #[arg(long)]
        against: Option<url::Url>,
    },
    /// Build an era of a corpus again from the block access lists execution
    /// peers send, each checked against its header's hash, and compare it
    /// with the corpus's era by changes root: the check that an era after
    /// the Amsterdam fork holds the changes the chain committed to. Peers
    /// keep lists about 63 days. An era with a reads file is checked against
    /// the headers alone instead: each block's list, rebuilt from the era
    /// file and its reads, against the hash its header commits to. It reads
    /// the chain, verified finality and execution P2P of `--config`, and
    /// needs a data directory no node uses.
    #[command(after_help = "Examples:
  leani --config check.toml archive check-lists --corpus ./corpus --era 1490")]
    CheckLists {
        /// The corpus directory.
        #[arg(long)]
        corpus: PathBuf,
        /// The era to check, which the corpus holds whole.
        #[arg(long)]
        era: u64,
    },
    /// Experimental: build the eras after one of a corpus from the block
    /// access lists execution peers send, each checked against its header's
    /// hash, without executing a block: the corpus after the Amsterdam fork
    /// as a node that follows the chain builds it. Each whole era is
    /// compared by changes root with the corpus's, where the corpus holds
    /// it. A run goes on from what `--out` holds. Peers keep lists about 63
    /// days. It reads the chain, verified finality and execution P2P of
    /// `--config`, and needs a data directory no node uses.
    #[command(after_help = "Examples:
  leani --config lists.toml archive build-lists --corpus ./corpus --out ./from-lists --from-era 1448")]
    BuildLists {
        /// The corpus that holds the era before `--from-era`, which the
        /// build continues.
        #[arg(long)]
        corpus: PathBuf,
        /// The directory of the corpus built from access lists.
        #[arg(long)]
        out: PathBuf,
        /// The first era to build, all of whose blocks follow the fork.
        #[arg(long)]
        from_era: u64,
        /// The last era to build [default: the newest finalized whole era].
        #[arg(long)]
        to_era: Option<u64>,
        /// A directory that keeps each era's access lists as peers sent
        /// them: per block its number, hash, and the list's length and RLP.
        #[arg(long)]
        lists: Option<PathBuf>,
        /// A block of the era before `--from-era` from which `--lists`
        /// keeps that era's lists too, such as the fork's first block.
        #[arg(long, requires = "lists")]
        lists_from_block: Option<u64>,
    },
    /// Publish an archive laid out as its server lays it out: the corpus at
    /// its root, its periods in `periods/` and its logs corpus in `logs/`.
    /// It verifies them as `verify` does, then writes their release as
    /// `release` does and signs it as `sign` does, and releases nothing when
    /// a file fails. Then it lays out in `--out` every file the release
    /// names but the release and its signature, a file above its listing's
    /// piece size as its pieces.
    #[command(after_help = "Examples:
  leani archive publish --corpus /srv/leani/corpus --periods /srv/leani/periods \\
    --key-file ./publisher.key --out /srv/upload

Once enough signers have signed the release, use `leani archive upload` to
publish the files and switch the signed head. Keep the files named by the
previous release.")]
    Publish {
        /// The archive's root, its corpus directory.
        #[arg(long)]
        corpus: PathBuf,
        /// The periods directory, published as `periods/`: the corpus's own
        /// `periods` unless named.
        #[arg(long)]
        periods: Option<PathBuf>,
        /// The logs corpus directory, published as `logs/`: the corpus's own
        /// `logs` unless named.
        #[arg(long)]
        logs: Option<PathBuf>,
        /// The locator of the corpus's transaction and block hashes,
        /// published as `locator/`: the corpus's own `locator` unless named.
        #[arg(long)]
        locator: Option<PathBuf>,
        /// The file holding the publisher's secret key.
        #[arg(long)]
        key_file: PathBuf,
        /// The directory to lay out the files to upload in, created if
        /// missing. On the corpus's file system, whole files are linked
        /// instead of copied.
        #[arg(long)]
        out: PathBuf,
        /// Files checked at once.
        #[arg(long, default_value = "4")]
        jobs: NonZeroUsize,
    },
    /// Upload what `leani archive publish` laid out in `--dir` to an
    /// S3-compatible bucket with conditional writes, such as Cloudflare R2.
    /// Once every file is there, switch the signed head. Allow a minute
    /// on each side of a head change for caches to refresh. A file the
    /// bucket holds at its size is kept because its name includes the
    /// root or digest of its bytes. Read the credentials from
    /// `AWS_ACCESS_KEY_ID` and `AWS_SECRET_ACCESS_KEY`.
    #[command(after_help = "Examples:
  leani archive upload --dir /srv/upload --release /srv/leani/corpus \\
    --to https://<account-id>.r2.cloudflarestorage.com/leani-archive/v2/ethereum-sepolia/")]
    Upload {
        /// The directory `leani archive publish --out` laid out.
        #[arg(long)]
        dir: PathBuf,
        /// The writable corpus directory holding the signed `release.json`.
        /// A head change records a pending switch here. After an interruption,
        /// retry with the same release and destination. Omit this option to
        /// upload the data files alone.
        #[arg(long)]
        release: Option<PathBuf>,
        /// The bucket and key prefix as a path-style S3 URL: the endpoint,
        /// such as an R2 account's, then the bucket and the prefix.
        #[arg(long)]
        to: url::Url,
        /// The region requests are signed for; R2 takes `auto`.
        #[arg(long, default_value = "auto")]
        region: String,
        /// Files uploaded at once.
        #[arg(long, default_value = "8")]
        jobs: NonZeroUsize,
    },
    /// Sign files, such as the `release.json` `leani archive release`
    /// wrote, with an Ethereum key as EIP-191 messages; each signature goes
    /// next to its file as a line of `<file>.sig`, which keeps other signers'
    /// signatures of the same bytes.
    #[command(after_help = "Examples:
  leani archive sign --key-file ./publisher.key ./corpus/release.json

Nodes that list the key's address in `archive.remote.signers` count its
signature of a release toward their threshold. The key file holds 32 bytes in
hex and must be readable by its owner alone.")]
    Sign {
        /// The file holding the secret key.
        #[arg(long)]
        key_file: PathBuf,
        /// The files to sign.
        #[arg(required = true)]
        files: Vec<PathBuf>,
    },
    /// Check a local file and its adjacent .sig against explicit signers.
    /// With --network, also check the release format, chain and genesis.
    /// This reads no archive data and does not check freshness.
    #[command(after_help = "Example:
  leani archive verify-signatures --network mainnet --signer 0x... ./release.json")]
    VerifySignatures {
        /// A file of up to 64 KiB with a detached signature file of up to 4 KiB.
        file: PathBuf,
        #[command(flatten)]
        trust: ArchiveSigners,
        /// Require a release for this network, such as mainnet or sepolia.
        #[arg(long)]
        network: Option<String>,
    },
    /// Replace only the signatures of an unchanged release at the origin.
    /// Stop all writers first. Use this only to recover from an abandoned
    /// switch after verifying the release and the previous signatures.
    /// Allow a minute for cached copies of an older head to expire.
    #[command(after_help = "Example:
  leani archive repair-signatures --network mainnet --signer 0x... \\
    --release ./approved --previous-signatures ./observed.sig --to https://example.org/bucket/prefix/")]
    RepairSignatures {
        /// Writable directory with the approved release.json and its replacement .sig.
        #[arg(long)]
        release: PathBuf,
        /// Saved copy of the exact release.json.sig bytes currently at the origin.
        #[arg(long, value_name = "FILE")]
        previous_signatures: PathBuf,
        /// Network of the approved release, such as mainnet or sepolia.
        #[arg(long)]
        network: String,
        #[command(flatten)]
        trust: ArchiveSigners,
        /// Bucket and prefix as a path-style S3 URL.
        #[arg(long)]
        to: url::Url,
        /// Region requests are signed for. R2 takes `auto`.
        #[arg(long, default_value = "auto")]
        region: String,
    },
    /// Check a corpus's blocks against the zkVM proofs Ethproofs publishes:
    /// a zkVM counts for a block when its verifier accepts a proof of the
    /// block hash the corpus holds.
    #[command(after_help = "Examples:
  leani archive proofs --corpus ./corpus --from-block 24100000 --to-block 24100009 \\
    --verifier openvm=./verifiers/openvm --verifier zisk=./verifiers/zisk --min-zkvms 2

A verifier runs as `VERIFIER PROOF_FILE VK_FILE` on a proof and the verifying
key Ethproofs lists with it, and prints one JSON line: {\"valid\":true,
\"block_hash\":\"0x...\"} with the block hash the proof's public values commit
to, or {\"valid\":false}. Ethproofs serves the keys its teams upload; which
keys and guest programs a verifier trusts is up to it. Proofs of a zkVM
without a verifier are listed, not counted.")]
    Proofs {
        /// The corpus whose blocks are checked.
        #[arg(long)]
        corpus: PathBuf,
        #[arg(long)]
        from_block: u64,
        #[arg(long)]
        to_block: u64,
        /// A zkVM's verifier as `SLUG=PATH`, with the zkVM's slug on
        /// Ethproofs, such as `zisk` or `openvm`.
        #[arg(long, value_parser = parse_verifier)]
        verifier: Vec<(String, PathBuf)>,
        /// zkVMs whose proofs must verify for each block.
        #[arg(long, default_value_t = 1)]
        min_zkvms: usize,
        /// The Ethproofs server.
        #[arg(long, default_value = "https://ethproofs.org")]
        ethproofs: String,
    },
    /// Estimate the compressed download size for pinning presets or addresses
    /// over a timeframe using index metadata only (zero data units fetched).
    PinEstimate(Box<PinEstimateArgs>),
    /// Export historical contract state diffs (balance, nonce, code, and
    /// storage slot mutations) directly from a retro-BAL archive to Parquet or
    /// NDJSON without re-executing transactions.
    ExportDiffs(Box<ExportDiffsArgs>),
    /// Run a parallel `eth_call` simulation across a historical block range
    /// using fixed-step or retro-BAL mutation-driven (`--on-touch`) stepping,
    /// exporting results to NDJSON or Parquet. A call sees its block's
    /// number, hash and timestamp; the gas limit (30 million), base fee
    /// (zero), coinbase and prevrandao are not the block's own.
    SimulateRange(Box<SimulateRangeArgs>),
}

pub use leani_retro_bal::PERIOD_ERAS;

/// `leani archive generate`: one step, or with none named every step in
/// order.
#[derive(Clone, Debug, Args)]
#[command(
    args_conflicts_with_subcommands = true,
    subcommand_negates_reqs = true,
    after_help = "Examples:
  leani archive generate --dir /srv/leani/archive --state /srv/leani/state
  leani archive generate --dir ./archive --state ./state --to-block 2785279 --erae-endpoint file:///data/erae/ --yes
  leani --config follow.toml archive generate --dir /srv/leani/archive --state /srv/leani/state \\
    --erae-endpoint file:///srv/leani/erae/ --follow --yes
  leani --config sepolia.toml archive generate --network sepolia --dir ./archive --state ./state \\
    --publish-to https://<account-id>.r2.cloudflarestorage.com/leani-archive/v2/ethereum-sepolia/ \\
    --key-file ./publisher.key --yes
  leani --config sepolia.toml archive generate corpus --network sepolia --state ./state --corpus ./archive

Without a step it prints what each step will do and asks before it starts;
run it again as the chain grows, or keep it running with `--follow`: each
step goes on from what it finds, after a stop too."
)]
pub struct GenerateArchive {
    #[command(subcommand)]
    pub command: Option<GenerateCommand>,
    /// Chain the archive holds: a built-in chain entry or its alias, such
    /// as `sepolia`, for its execution rules, genesis, file names and public
    /// eraE mirror. With a step named, it follows the step.
    #[arg(long, global = true, default_value = "ethereum-mainnet")]
    pub network: String,
    /// The archive's directory: its corpus, with its packs in `packs/`, its
    /// address index in `periods/`, its logs corpus in `logs/` and its locator in `locator/`,
    /// as `leani archive publish` reads it.
    #[arg(long, required = true)]
    pub dir: Option<PathBuf>,
    /// Directory of the replay's flat state, created on first use.
    #[arg(long, required = true)]
    pub state: Option<PathBuf>,
    /// Last block the corpus holds [default: the newest finalized block].
    #[arg(long, conflicts_with = "follow")]
    pub to_block: Option<u64>,
    /// eraE mirror [default: the chain's public mirror].
    #[arg(long)]
    pub erae_endpoint: Option<url::Url>,
    /// Start without asking.
    #[arg(long)]
    pub yes: bool,
    /// Keep the archive at the chain's newest finalized block: run every
    /// step again each `--every`, first writing the eraE files of the eras
    /// finalized since into the mirror `--erae-endpoint` names, a
    /// `file://` folder (`leani erae export`, with `--config`'s verified
    /// finality). A run that fails is tried again on the next.
    #[arg(long)]
    pub follow: bool,
    /// How long `--follow` waits between runs.
    #[arg(long, value_name = "DURATION", value_parser = parse_duration, default_value = "1m", requires = "follow")]
    pub every: Duration,
    /// After each run of every step, publish the archive to an
    /// S3-compatible bucket, such as Cloudflare R2, named by a path-style
    /// URL: the endpoint, then the bucket and the archive's prefix. The
    /// files the bucket lacks go up, with `--follow` the eraE files of the
    /// mirror's eras the bucket's `erae/` folder lacks and its catalog, then
    /// the signed release; the files of the eras its packs hold, which
    /// later runs do not read, are then removed here, and stay listed.
    /// The access key comes from `AWS_ACCESS_KEY_ID` and
    /// `AWS_SECRET_ACCESS_KEY`.
    #[arg(
        long,
        value_name = "URL",
        requires = "key_file",
        conflicts_with = "to_block"
    )]
    pub publish_to: Option<url::Url>,
    /// The file holding the key that signs each release `--publish-to`
    /// uploads, 32 bytes in hex readable by its owner alone.
    #[arg(long, requires = "publish_to")]
    pub key_file: Option<PathBuf>,
    /// The region `--publish-to`'s requests are signed for; R2 takes `auto`.
    #[arg(long, default_value = "auto")]
    pub region: String,
}

/// A step of generating an archive.
#[derive(Clone, Debug, Subcommand)]
pub enum GenerateCommand {
    /// Experimental: re-execute an Ethereum chain from genesis to regenerate
    /// each block's access list, writing the corpus: an era file per era,
    /// which the rest of an archive is compacted from and a `retro_bal`
    /// history source reads.
    ///
    /// Blocks come from the eraE mirror, then over execution P2P, and are
    /// checked against their headers. The state directory holds every account's latest state,
    /// uncompressed, well over a hundred gigabytes near the chain's tip; the
    /// replay resumes from it.
    #[command(after_help = "Examples:
  leani archive generate corpus --state ./replay-state --corpus ./corpus --to-block 100000
  leani archive generate corpus --state ./replay-state --corpus ./corpus --to-block 3000000 --owner 0x16d8b56abc0ff7d252d8be1df5d08ceae305be64
  leani archive generate corpus --state ./replay-state --corpus ./corpus --to-block 5000000 --contract 0xc02aaa39b223fe8d0a0e5c4f27ead9083c756cc2
  leani --config leani.toml archive generate corpus --state ./replay-state --corpus ./corpus")]
    Corpus {
        /// Directory of the flat state, created on first use.
        #[arg(long)]
        state: PathBuf,
        /// Directory of the corpus written.
        #[arg(long)]
        corpus: PathBuf,
        /// A base to start a new state from instead of genesis, listed in
        /// the `periods.json` next to it with a checked state root; the
        /// corpus then starts after it.
        /// It keeps every account, since `--owner` and `--contract` need the
        /// slots attributed since genesis.
        #[arg(long, conflicts_with_all = ["owners", "contracts"])]
        base: Option<PathBuf>,
        /// Last block to execute, inclusive [default: the newest finalized
        /// block].
        #[arg(long, visible_alias = "to")]
        to_block: Option<u64>,
        /// The hash of `--to-block`, from a source other than the blocks,
        /// such as your own node: the replay refuses a block of that number
        /// with another hash, and anchors the corpus at it, a corpus an
        /// earlier run wrote to it too. Without `--to-block` the newest
        /// finalized block's verified hash anchors it; a corpus without an
        /// anchor is not published.
        #[arg(long, requires = "to_block")]
        to_hash: Option<alloy_primitives::B256>,
        /// Keep only what concerns this account: every change of the
        /// account itself, its storage included, and every slot of other
        /// contracts that its keys attribute to it. Repeat for more; an
        /// account added later needs a corpus replayed from genesis again.
        #[arg(long = "owner")]
        owners: Vec<String>,
        /// Keep every change of this account, its storage included, as
        /// `--owner` does but without the slots its keys name in other
        /// contracts. Repeat for more; an account added later needs a corpus
        /// replayed from genesis again.
        #[arg(long = "contract")]
        contracts: Vec<String>,
        /// eraE mirror [default: the chain's public mirror]. Blocks after
        /// the last one it holds come over execution P2P, proven by the
        /// verified finality of the configuration (`--config`).
        #[arg(long)]
        erae_endpoint: Option<url::Url>,
        /// Also write a CSV file with a line per executed block: what its
        /// whole access list held, reads included, and how many of its
        /// transactions write to shared keys.
        #[arg(long)]
        stats: Option<PathBuf>,
        /// Also write a logs corpus in this directory from each executed
        /// block's receipts, which its header's receipts root binds, as
        /// `leani archive generate logs` writes one from eraE; it goes on
        /// where the state does.
        #[arg(long)]
        logs: Option<PathBuf>,
        /// Threads that recover senders and execute transactions [default:
        /// the available cores]. Two in three execute: one each block in
        /// order, the others its transactions ahead of their turn, and a
        /// result is kept where the state its execution read still holds.
        #[arg(long)]
        threads: Option<std::num::NonZeroUsize>,
        /// Merge the state's runs into one copy of each key at the end, which
        /// saves the space of overwritten values. It needs an eighth of the
        /// state's size as free space while it runs.
        #[arg(long)]
        repack: bool,
    },
    /// Compact each complete run of a corpus's era files into a period file,
    /// which a read crosses with one lookup instead of one per era, and list
    /// it in the directory's `periods.json`.
    #[command(after_help = "Examples:
  leani archive generate periods --corpus ./corpus --out ./periods
  leani archive generate periods --corpus ./corpus --out ./periods --jobs 4
  leani archive generate periods --corpus ./corpus --out ./periods --from-era 2944

Periods already listed are kept: run it again as the corpus grows.")]
    Periods {
        /// The corpus directory `leani archive generate corpus` wrote.
        #[arg(long)]
        corpus: PathBuf,
        /// Directory of the period files and their `periods.json`, created
        /// if missing.
        #[arg(long)]
        out: PathBuf,
        /// Era files per period, counted from genesis.
        #[arg(long, default_value_t = PERIOD_ERAS)]
        eras: u64,
        /// Leave out the periods that start before this era.
        #[arg(long, default_value_t = 0)]
        from_era: u64,
        /// Periods compacted at once; each holds its owner index in memory,
        /// a few gigabytes for recent history.
        #[arg(long, default_value_t = NonZeroUsize::MIN)]
        jobs: NonZeroUsize,
    },
    /// Compact a corpus from genesis through an era into a base: the state
    /// after the era's last block as one file, which a read takes as its
    /// starting point. It is listed in the directory's `periods.json`.
    #[command(after_help = "Examples:
  leani archive generate base --corpus ./corpus --out ./periods --to-era 2943

The base holds every key's last value, without zeros, and no owner index.
It builds on the newest checked base the directory lists and the periods
after it, or on the periods from genesis, and reads the eras after them, all
at once: give the command a file descriptor limit above the count of what it
reads. The base is listed only once its state root
matches the header of its last block; recomputing it takes about 18 GB of
scratch space next to it for Mainnet through 2025.")]
    Base {
        /// The corpus directory `leani archive generate corpus` wrote.
        #[arg(long)]
        corpus: PathBuf,
        /// Directory of the base and the `periods.json` that lists it,
        /// created if missing.
        #[arg(long)]
        out: PathBuf,
        /// The last era the base holds [default: the corpus's last
        /// complete era].
        #[arg(long)]
        to_era: Option<u64>,
        /// eraE mirror the header of the base's last block is read from
        /// [default: the chain's public mirror]: the base carries it and the
        /// hashes of its last 256 blocks, so a replay can start from it.
        #[arg(long)]
        erae_endpoint: Option<url::Url>,
        /// Threads the eras are merged and the state root computed on
        /// [default: the machine's cores].
        #[arg(long)]
        jobs: Option<NonZeroUsize>,
    },
    /// Index which eras hold each address, so an address's activity reads
    /// those eras instead of every era's address filter, and list the index
    /// in the directory's `periods.json`.
    #[command(after_help = "Examples:
  leani archive generate addresses --corpus ./corpus --out ./periods --jobs 8

The index covers whole eras from the corpus's first on, in up to three
segments: the years before the head's, the periods of its year, and the eras
of its period. An era more writes the last one alone; segments merge once a
period and once a year, from the segments, without their era files. Eras
after the index are still read by their address filters. A first build
keeps every era file of a segment open at once: give the command a file
descriptor limit above twice the corpus's file count.")]
    Addresses {
        /// The corpus directory `leani archive generate corpus` wrote.
        #[arg(long)]
        corpus: PathBuf,
        /// Directory of the index and the `periods.json` that lists it,
        /// created if missing.
        #[arg(long)]
        out: PathBuf,
        /// The last era the index covers [default: the corpus's last
        /// complete era].
        #[arg(long)]
        to_era: Option<u64>,
        /// Eras read at once.
        #[arg(long, default_value_t = NonZeroUsize::MIN)]
        jobs: NonZeroUsize,
    },
    /// Index which eras change each key, by runs of eras, so a key's read
    /// inside a run opens those eras instead of asking every era's key
    /// filter, and list the indexes in the directory's `periods.json`.
    #[command(after_help = "Examples:
  leani archive generate keys --corpus ./corpus --out ./periods --jobs 8
  leani archive generate keys --corpus ./corpus --out ./periods --from-era 2944

Indexes already listed are kept: run it again as the corpus grows. The index
of the eras after the last complete run is replaced as they grow in number.")]
    Keys {
        /// The corpus directory `leani archive generate corpus` wrote.
        #[arg(long)]
        corpus: PathBuf,
        /// Directory of the indexes and the `periods.json` that lists them,
        /// created if missing.
        #[arg(long)]
        out: PathBuf,
        /// Era files per index, counted from genesis.
        #[arg(long, default_value_t = PERIOD_ERAS)]
        eras: u64,
        /// Leave out the indexes that start before this era.
        #[arg(long, default_value_t = 0)]
        from_era: u64,
        /// Eras read at once.
        #[arg(long, default_value_t = NonZeroUsize::MIN)]
        jobs: NonZeroUsize,
    },
    /// Add the hashes of eraE blocks and their transactions to a locator,
    /// which finds them by hash.
    #[command(after_help = "Examples:
  leani archive generate locator --out ./locator --from-block 24000000 --to-block 24100000
  leani archive generate locator --out ./locator --from-block 0 --to-block 24518655 --erae-endpoint file:///data/erae/")]
    Locator {
        /// The locator directory, created if missing.
        #[arg(long)]
        out: PathBuf,
        #[arg(long)]
        from_block: u64,
        #[arg(long)]
        to_block: u64,
        /// eraE mirror [default: the chain's public mirror].
        #[arg(long)]
        erae_endpoint: Option<url::Url>,
        /// Chunks of blocks read and hashed at once [default: the machine's
        /// cores].
        #[arg(long)]
        jobs: Option<NonZeroUsize>,
    },
    /// Write a logs corpus from eraE: per era, each contract's logs grouped
    /// by their first topic, so a node answers `eth_getLogs` for named
    /// contracts from a few reads per era instead of every block's receipts.
    /// It covers the blocks of a state corpus's files, each block's hash
    /// checked against the corpus's.
    #[command(after_help = "Examples:
  leani archive generate logs --corpus ./corpus --out ./logs --from-era 3200 --to-era 3223
  leani archive generate logs --corpus ./corpus --out ./logs --from-era 3223 --erae-endpoint file:///data/erae/

An era already in the logs corpus is written again. Blocks before Byzantium
have logs too: their receipts carry a state root instead of a status, which
the receipts root commits to as it is. A node reads the corpus with
[archive] logs, or from a remote archive's logs/ directory.")]
    Logs {
        /// The state corpus whose blocks the logs corpus covers.
        #[arg(long)]
        corpus: PathBuf,
        /// The logs corpus directory, created if missing.
        #[arg(long)]
        out: PathBuf,
        /// First era to write.
        #[arg(long, default_value_t = 0)]
        from_era: u64,
        /// Last era to write [default: the state corpus's last file].
        #[arg(long)]
        to_era: Option<u64>,
        /// eraE mirror [default: the chain's public mirror].
        #[arg(long)]
        erae_endpoint: Option<url::Url>,
        /// Eras written at once, each held in memory until its file is
        /// written [default: 4].
        #[arg(long)]
        jobs: Option<NonZeroUsize>,
    },
    /// Write the packs of a corpus to its `packs/` and list them in
    /// `packs.json`: files that hold every version of every key over a run
    /// of eras in key order, so a read of the state after any block takes a
    /// page or two of three files at most, where the eras take a walk.
    #[command(after_help = "Examples:
  leani archive generate packs --corpus ./corpus
  leani archive generate packs --corpus ./corpus --erae-endpoint file:///data/erae/

A pack starts with the whole state and spans up to 2048 eras. The newest one of
these grows by 256 eras at a time, and one or two packs of changes hold the eras
after it. Run it again as the corpus grows: it merges the packs it finds with the
new eras. A pack it replaces is removed by the next run. The headers of blocks
no pack holds yet are read from eraE, each checked against the corpus's hash of
its block.")]
    Packs(GeneratePacks),
    /// Write the file a node with this corpus on its disk answers
    /// `eth_getProof` from at old blocks, to the corpus's
    /// `state-proofs/`. It is built from the packs, and the state after every
    /// block it spans is hashed and compared with the state root in the
    /// block's header.
    #[command(after_help = "Examples:
  leani archive generate state-proofs --corpus ./corpus
  leani archive generate state-proofs --corpus ./corpus --from-block 16777216

The file spans the blocks from the start or end of a pack that holds the whole
state up to the last block the packs hold. More blocks take more time and disk
space, and most of that space again while it is built. It does not grow: run
this again for the blocks since, which writes it anew. No release publishes
it.")]
    StateProofs(GenerateStateProofs),
    /// Write an index bundle of a corpus and its periods: each file's
    /// footer, index tops and filter chunk hashes, which a node reading the
    /// files over the network keeps instead of fetching them. It goes next
    /// to the corpus's manifest, named by its hash, and the manifest lists
    /// it.
    #[command(after_help = "Examples:
  leani archive generate index --corpus ./corpus --periods ./periods")]
    Index {
        /// The corpus directory.
        #[arg(long)]
        corpus: PathBuf,
        /// A directory of periods and bases with its `periods.json`.
        #[arg(long)]
        periods: Option<PathBuf>,
    },
}

/// What `leani archive generate packs` packs.
#[derive(Args, Clone, Debug)]
pub struct GeneratePacks {
    /// The corpus directory `leani archive generate corpus` wrote.
    #[arg(long)]
    pub corpus: PathBuf,
    /// The directory of the base the corpus continues, if it does not
    /// start at genesis [default: the corpus's `periods`].
    #[arg(long)]
    pub periods: Option<PathBuf>,
    /// Last era to pack [default: the corpus's last complete era].
    #[arg(long)]
    pub to_era: Option<u64>,
    /// eraE mirror [default: the chain's public mirror].
    #[arg(long)]
    pub erae_endpoint: Option<url::Url>,
    /// Threads that merge [default: the machine's cores].
    #[arg(long)]
    pub jobs: Option<NonZeroUsize>,
}

/// What `leani archive generate state-proofs` writes proofs of.
#[derive(Args, Clone, Debug)]
pub struct GenerateStateProofs {
    /// The corpus directory, with the packs `leani archive generate packs`
    /// wrote.
    #[arg(long)]
    pub corpus: PathBuf,
    /// A block to prove the state after: the file starts at the last block
    /// up to it that it can start at [default: the last one of all].
    #[arg(long)]
    pub from_block: Option<u64>,
    /// Threads that hash [default: the machine's cores].
    #[arg(long)]
    pub jobs: Option<NonZeroUsize>,
}

/// `leani archive serve`'s flags.
#[derive(Args, Clone, Debug)]
#[allow(clippy::struct_excessive_bools)]
pub struct ServeArchive {
    /// The URL of the archive's directory, which holds its signed
    /// `release.json` [default: the chain's archive on
    /// `https://archive.leani.dev/v2/`, such as
    /// `https://archive.leani.dev/v2/ethereum-sepolia/`, for Mainnet and
    /// Sepolia]. Another archive, and any other chain's, needs the
    /// `--signer` of its releases.
    #[arg(long, requires = "signers")]
    pub remote: Option<url::Url>,
    /// An address whose signature of the archive's releases this node
    /// trusts; repeat it for several [default: the publisher of
    /// `https://archive.leani.dev/v2/`].
    #[arg(long = "signer", value_name = "ADDRESS")]
    pub signers: Vec<String>,
    /// How many distinct signers must have signed a release.
    #[arg(long, default_value_t = 1)]
    pub threshold: usize,
    /// A locally approved release.json with a matching release.json.sig.
    /// Verify and record it before serving requests, refusing
    /// rollback against any signer set used for this chain in this data
    /// directory. Use this when rotating signers.
    #[arg(long, value_name = "FILE")]
    pub release_checkpoint: Option<PathBuf>,
    /// Chain the archive holds and the node follows: a built-in chain entry
    /// or its alias, such as `sepolia`.
    #[arg(long, default_value = "ethereum-mainnet")]
    pub network: String,
    /// eraE mirror the archive's blocks come from first [default: the
    /// archive's `erae/` folder]; the chain's public mirror, then Xatu,
    /// serve the eras it lacks.
    #[arg(long, value_name = "URL")]
    pub erae_endpoint: Option<url::Url>,
    /// Directory of the node's store, its cache of fetched ranges and the
    /// index bundle.
    #[arg(long, default_value = "./data")]
    pub data_dir: PathBuf,
    /// Disk everything archive mode keeps may take: what reads fetched from
    /// the archive and the blocks its history sources sent stay there, least
    /// recently used first out.
    #[arg(long, value_name = "BYTES", default_value = "20GiB")]
    pub max_disk: crate::config::HumanBytes,
    /// The most bytes one JSON-RPC response takes: a larger trace or list of
    /// logs is refused. Each request at work may hold as much memory.
    #[arg(long, value_name = "BYTES", default_value = "16MiB")]
    pub max_response_bytes: crate::config::HumanBytes,
    /// Port of JSON-RPC (and optional `--account-api`) on 127.0.0.1.
    #[arg(long, default_value_t = 8545)]
    pub port: u16,
    /// Port of the JSON-RPC websocket on 127.0.0.1.
    #[arg(long, default_value_t = 18546)]
    pub ws_port: u16,
    /// Port of leani's own HTTP API on 127.0.0.1.
    #[arg(long, default_value_t = 18080)]
    pub api_port: u16,
    /// Do without the server's index bundle: nothing is downloaded, and a
    /// cold read fetches each file's index over the network instead.
    #[arg(long)]
    pub no_index: bool,
    /// Serve the archive alone, up to its last block: follow no chain, so no
    /// execution peer, light client or endpoint is asked anything.
    #[arg(long)]
    pub no_live: bool,
    /// Directory for the chain's whole state: an empty one, which the node
    /// fills from the archive's newest base, or the `--state` of
    /// `leani archive generate corpus`. The node follows the chain on it, so
    /// reads and calls at the newest blocks take nothing from the archive or
    /// from peers.
    #[arg(long, value_name = "DIR", conflicts_with = "no_live")]
    pub head_state: Option<PathBuf>,
    /// An endpoint asked for `eth_getProof` at the blocks the node follows,
    /// for a read no execution peer answers within half a second; repeat it
    /// for several. None by default. An answer counts only when its proof
    /// leads to the block's verified state root, but an endpoint learns
    /// every address and slot it proves: name your own for private reads.
    #[arg(
        long = "proof-endpoint",
        value_name = "URL",
        conflicts_with = "no_live"
    )]
    pub proof_endpoints: Vec<url::Url>,
    /// An endpoint `eth_sendRawTransaction` hands signed transactions to, in
    /// order until one takes it; repeat it for several. None by default:
    /// the node then sends each transaction to its execution peers, on the
    /// public network, so name a private relay to keep one out of the
    /// public mempool.
    #[arg(long = "relay", value_name = "URL", conflicts_with = "no_live")]
    pub relays: Vec<url::Url>,
    /// A browser origin that may call JSON-RPC besides loopback ones, such
    /// as a site's `https://app.example` or an extension wallet's
    /// `chrome-extension://<id>`; `moz-extension://*` allows every
    /// extension of a browser. Repeat it for several.
    #[arg(long = "allow-origin", value_name = "ORIGIN", value_parser = allowed_origin)]
    pub allowed_origins: Vec<String>,
    /// Pin a built-in protocol preset (e.g. `defi`, `tokens`, `uniswap-v2`,
    /// `uniswap-v3`, `uniswap-v4`, `aave-v3`, `aave-v4`, `lido`): pre-fetches
    /// the protocol's contracts and proxy implementations into the local disk
    /// cache and keeps them warm across archive releases. Repeat for several.
    #[arg(long = "pin-preset", value_name = "PRESET", value_parser = pin_preset_name)]
    pub pin_presets: Vec<String>,
    /// Pin a contract or user address: pre-fetch its archive state (plus proxy
    /// implementations for contracts, or owned token slots for user addresses)
    /// and logs into the local disk cache, protect its ranges from LRU
    /// eviction, and keep it warm as newer archive releases arrive. Repeat for
    /// several.
    #[arg(
        long = "pin-contract",
        visible_alias = "pin-address",
        value_name = "ADDRESS",
        value_parser = pin_contract_address
    )]
    pub pin_contracts: Vec<String>,
    /// Historical timeframe to pin (`full`, `3y`, `2y`, `1y`, `90d`, `30d`, or
    /// `latest`). Shorter windows still pin the newest base snapshot at or
    /// before the window so latest `eth_call`s stay local; older reads fall
    /// back to the remote archive on demand.
    #[arg(long = "pin-window", value_name = "WINDOW", default_value_t = leani_archive::PinWindow::Full)]
    pub pin_window: leani_archive::PinWindow,
    /// Pin contract state only without pre-fetching historical/live logs for
    /// pinned targets (reduces local cache footprint; `eth_getLogs` still
    /// fetches on demand).
    #[arg(long = "no-pin-logs")]
    pub no_pin_logs: bool,
    /// Enable Otterscan / Erigon explorer JSON-RPC methods (`ots_*` and
    /// `erigon_getHeaderByNumber`). Disabled by default.
    #[arg(long)]
    pub otterscan: bool,
    /// Enable the Etherscan-compatible account HTTP API (`GET /api` and
    /// `GET /v2/api`) on the JSON-RPC port. Disabled by default.
    #[arg(long = "account-api")]
    pub account_api: bool,
    /// Accept a new checkpoint provider quorum without interactive
    /// confirmation.
    #[arg(long, conflicts_with = "no_live")]
    pub yes: bool,
}

/// `leani archive pin-estimate`'s flags.
#[derive(Args, Clone, Debug)]
pub struct PinEstimateArgs {
    /// Custom remote archive directory URL [default: `https://archive.leani.dev/v2/<network>/`].
    #[arg(long, requires = "signers")]
    pub remote: Option<url::Url>,
    /// Trusted release signer address; repeat for several.
    #[arg(long = "signer", value_name = "ADDRESS")]
    pub signers: Vec<String>,
    /// Required distinct trusted signers.
    #[arg(long, default_value_t = 1)]
    pub threshold: usize,
    /// Chain whose archive to inspect.
    #[arg(long, default_value = "ethereum-mainnet")]
    pub network: String,
    /// Built-in protocol preset to estimate; repeat for several.
    #[arg(long = "pin-preset", value_name = "PRESET", value_parser = pin_preset_name)]
    pub pin_presets: Vec<String>,
    /// Contract or user address to estimate; repeat for several.
    #[arg(
        long = "pin-contract",
        visible_alias = "pin-address",
        value_name = "ADDRESS",
        value_parser = pin_contract_address
    )]
    pub pin_contracts: Vec<String>,
    /// Timeframe to estimate (`full`, `3y`, `2y`, `1y`, `90d`, `30d`, `latest`).
    #[arg(long = "pin-window", value_name = "WINDOW", default_value_t = leani_archive::PinWindow::Full)]
    pub pin_window: leani_archive::PinWindow,
    /// Estimate state only (skip logs corpus sampling).
    #[arg(long = "no-pin-logs")]
    pub no_pin_logs: bool,
    /// Emit machine-readable JSON output.
    #[arg(long)]
    pub json: bool,
}

/// Output format for analytical archive exports (`export-diffs`, `simulate-range`).
#[derive(Clone, Copy, Debug, Eq, PartialEq, clap::ValueEnum)]
pub enum ArchiveExportFormat {
    Parquet,
    Ndjson,
}

/// `leani archive export-diffs`'s flags.
#[derive(Args, Clone, Debug)]
pub struct ExportDiffsArgs {
    /// Local retro-BAL corpus directory (skips remote archive fetches when set).
    #[arg(long)]
    pub corpus: Option<PathBuf>,
    /// Remote archive URL [default: `https://archive.leani.dev/v2/<network>/`].
    #[arg(long, requires = "signers")]
    pub remote: Option<url::Url>,
    /// Trusted release signer address(es) for `--remote`.
    #[arg(long = "signer", value_name = "ADDRESS")]
    pub signers: Vec<String>,
    /// Required distinct signer threshold for `--remote`.
    #[arg(long, default_value_t = 1)]
    pub threshold: usize,
    /// Chain name (e.g. `ethereum-mainnet`, `sepolia`).
    #[arg(long, default_value = "ethereum-mainnet")]
    pub network: String,
    /// Contract or account address(es) whose state mutations to export (repeat
    /// for multiple).
    #[arg(
        long = "contract",
        visible_alias = "address",
        value_name = "ADDRESS",
        required = true,
        value_parser = pin_contract_address
    )]
    pub contracts: Vec<String>,
    /// Optional 32-byte storage slot hex filter (`0x...`) to export only one
    /// slot per contract.
    #[arg(long, value_name = "BYTES32")]
    pub slot: Option<String>,
    /// First block (inclusive).
    #[arg(long)]
    pub from_block: u64,
    /// Last block (inclusive).
    #[arg(long)]
    pub to_block: u64,
    /// Maximum total diff rows to export per contract.
    #[arg(long, default_value_t = 1_000_000)]
    pub limit: usize,
    /// Output format (`parquet` or `ndjson`).
    #[arg(long, value_enum, default_value_t = ArchiveExportFormat::Parquet)]
    pub format: ArchiveExportFormat,
    /// Output file path (required for `parquet`; defaults to stdout for `ndjson`).
    #[arg(long)]
    pub out: Option<PathBuf>,
}

/// `leani archive simulate-range`'s flags.
#[derive(Args, Clone, Debug)]
pub struct SimulateRangeArgs {
    /// Local retro-BAL corpus directory (skips remote archive fetches when set).
    #[arg(long)]
    pub corpus: Option<PathBuf>,
    /// Remote archive URL [default: `https://archive.leani.dev/v2/<network>/`].
    #[arg(long, requires = "signers")]
    pub remote: Option<url::Url>,
    /// Trusted release signer address(es) for `--remote`.
    #[arg(long = "signer", value_name = "ADDRESS")]
    pub signers: Vec<String>,
    /// Required distinct signer threshold for `--remote`.
    #[arg(long, default_value_t = 1)]
    pub threshold: usize,
    /// Chain name (e.g. `ethereum-mainnet`, `sepolia`).
    #[arg(long, default_value = "ethereum-mainnet")]
    pub network: String,
    /// Target contract address for the simulated `eth_call`.
    #[arg(long, value_name = "ADDRESS", value_parser = pin_contract_address)]
    pub to: String,
    /// ABI-encoded calldata hex (`0x...`) for the simulated `eth_call`.
    #[arg(long, value_name = "HEX")]
    pub data: String,
    /// Optional caller (`from`) address.
    #[arg(long, value_name = "ADDRESS", value_parser = pin_contract_address)]
    pub from: Option<String>,
    /// Optional JSON `StateOverride` map applied at every simulated block.
    #[arg(long, value_name = "JSON")]
    pub state_override: Option<String>,
    /// First block (inclusive).
    #[arg(long)]
    pub from_block: u64,
    /// Last block (inclusive).
    #[arg(long)]
    pub to_block: u64,
    /// Fixed block step (`from_block, from_block + step, ...`). Mutually
    /// exclusive with `--on-touch`.
    #[arg(long, conflicts_with = "on_touch")]
    pub step: Option<u64>,
    /// Mutation-driven stepping: execute only on blocks where `--to` (or a
    /// named watch address) mutated in retro-BAL state.
    #[arg(
        long = "on-touch",
        num_args = 0..=1,
        default_missing_value = "self",
        value_name = "ADDRESS"
    )]
    pub on_touch: Option<String>,
    /// Optional 32-byte storage slot hex filter (`0x...`) for `--on-touch`.
    #[arg(long, value_name = "BYTES32", requires = "on_touch")]
    pub watch_slot: Option<String>,
    /// Maximum blocks to simulate in one run.
    #[arg(long, default_value_t = 100_000)]
    pub max_blocks: usize,
    /// Parallel EVM worker threads.
    #[arg(long, default_value_t = 4)]
    pub jobs: usize,
    /// Output format (`ndjson` or `parquet`).
    #[arg(long, value_enum, default_value_t = ArchiveExportFormat::Ndjson)]
    pub format: ArchiveExportFormat,
    /// Output file path (required for `parquet`; defaults to stdout for `ndjson`).
    #[arg(long)]
    pub out: Option<PathBuf>,
}

/// A `--pin-preset` argument: a built-in protocol preset ID.
fn pin_preset_name(argument: &str) -> Result<String, String> {
    leani_archive::pin_preset(argument)
        .map(|preset| preset.id.to_owned())
        .ok_or_else(|| {
            format!(
                "unknown preset `{argument}`; available presets: {}",
                leani_archive::pin_preset_names()
            )
        })
}

/// A `--pin-contract` / `--pin-address` argument: a non-zero 20-byte Ethereum
/// address (with strict EIP-55 checksum verification on mixed-case inputs).
fn pin_contract_address(argument: &str) -> Result<String, String> {
    let trimmed = argument.trim();
    let hex_part = trimmed
        .strip_prefix("0x")
        .or_else(|| trimmed.strip_prefix("0X"))
        .ok_or_else(|| "must be a 20-byte 0x-prefixed Ethereum address".to_owned())?;
    let has_lower = hex_part.bytes().any(|b| b.is_ascii_lowercase());
    let has_upper = hex_part.bytes().any(|b| b.is_ascii_uppercase());
    let address = if has_lower && has_upper {
        alloy_primitives::Address::parse_checksummed(trimmed, None).map_err(|_| {
            "invalid EIP-55 checksum in mixed-case Ethereum address (check for typos)".to_owned()
        })?
    } else {
        trimmed
            .parse::<alloy_primitives::Address>()
            .map_err(|_| "must be a 20-byte 0x-prefixed Ethereum address".to_owned())?
    };
    if address.is_zero() {
        return Err("zero address (0x0000...0000) cannot be pinned".to_owned());
    }
    Ok(format!("{address:#x}"))
}

fn allowed_origin(argument: &str) -> Result<String, String> {
    crate::config::allowed_origin(argument).ok_or_else(|| {
        "must be an origin such as https://app.example or chrome-extension://<id>, without a path"
            .to_owned()
    })
}

/// A `--verifier` argument: a zkVM's slug and its verifier's path.
fn parse_verifier(argument: &str) -> Result<(String, PathBuf), String> {
    let (zkvm, path) = argument
        .split_once('=')
        .filter(|(zkvm, path)| !zkvm.is_empty() && !path.is_empty())
        .ok_or_else(|| format!("expected SLUG=PATH, got {argument}"))?;
    Ok((zkvm.to_owned(), PathBuf::from(path)))
}

#[derive(Clone, Debug, Subcommand)]
pub enum EraeCommand {
    /// Write each complete, finalized post-merge era the folder's catalog
    /// lacks, from execution P2P, and add it to the catalog.
    #[command(after_help = "Examples:
  leani --config export.toml erae export --out ./erae
  leani --config export.toml erae export --out ./erae --to-era 3000

The configuration needs verified finality and a data directory of its own.
Run it again to add the eras finalized since.")]
    Export {
        /// Archive folder for the era files and their `checksums_sha256.txt`
        /// catalog, created if missing.
        #[arg(long)]
        out: PathBuf,
        /// Last era to write [default: the newest era whose last block is
        /// finalized].
        #[arg(long)]
        to_era: Option<u64>,
    },
}

#[derive(Clone, Debug, Subcommand)]
pub enum ResetCommand {
    /// Delete all node and embedded-subscription state in the resolved data directory.
    All {
        /// Runtime data directory to reset instead of the configured/default directory.
        #[arg(long)]
        data_dir: Option<PathBuf>,
        /// Reset without interactive confirmation.
        #[arg(long)]
        yes: bool,
    },
    /// Delete reconstructible state for one embedded market subscription.
    Subscription {
        /// Built-in subscription feed whose embedded state should be reset.
        #[arg(value_enum)]
        protocol: SubscribeProtocol,
        /// The exact targets used by `leani subscribe`; empty for `blocks`.
        #[arg(num_args = 0.., value_name = "TARGET")]
        targets: Vec<String>,
        /// Finality of the subscription state being reset (`unattested`,
        /// `attested`, `confirmed` or `finalized`).
        #[arg(long, value_enum, default_value_t = SubscribeFinality::Unattested)]
        finality: SubscribeFinality,
        /// Exact embedded subscription directory to reset.
        #[arg(long)]
        data_dir: Option<PathBuf>,
        /// Reset without interactive confirmation.
        #[arg(long)]
        yes: bool,
    },
}

/// Benchmark orchestration commands layered over individual benchmark runs.
#[derive(Clone, Debug, Subcommand)]
pub enum BenchmarkCommand {
    /// Run or resume a manifest-defined candidate sweep.
    Sweep {
        /// Versioned JSON sweep manifest.
        #[arg(long)]
        manifest: PathBuf,
        /// Directory containing immutable candidate reports and the sweep summary.
        #[arg(long)]
        output_directory: PathBuf,
    },
    /// Measure a pinned Mainnet range through real history sources, processor,
    /// HTTP delivery, acknowledgement, and pruning.
    RealSource {
        /// Configured processor kind or instance.
        #[arg(long, default_value = "blobs-money")]
        processor: String,
        /// Historical source selection policy.
        #[arg(long, value_enum, default_value_t = BenchmarkRealSourcePolicy::HistoryPortfolio)]
        source_policy: BenchmarkRealSourcePolicy,
        /// First finalized execution block in the inclusive range.
        #[arg(long)]
        from_block: u64,
        /// Last finalized execution block in the inclusive range.
        #[arg(long)]
        to_block: u64,
        /// Fresh benchmark directory. Existing node state is rejected.
        #[arg(long)]
        data_dir: PathBuf,
        /// Optional delay before acknowledging every delivered batch.
        #[arg(long, default_value_t = 0)]
        consumer_delay_ms: u64,
        /// Overall wall-clock limit for acquisition, processing, and delivery.
        #[arg(long, default_value_t = 7_200)]
        timeout_seconds: u64,
        /// Resource/progress sampling interval.
        #[arg(long, default_value_t = 250)]
        sample_interval_ms: u64,
        /// Override configured historical source acquisition concurrency.
        #[arg(long)]
        source_concurrency: Option<usize>,
        /// Override configured processor mapper concurrency.
        #[arg(long)]
        mapper_concurrency: Option<usize>,
        /// Override the shared historical coordinator active-chunk ceiling.
        #[arg(long)]
        maximum_active_chunks: Option<usize>,
        /// Optional expected BLAKE3 digest of canonical delivered domain events.
        #[arg(long)]
        expected_output_digest: Option<String>,
        /// Delivery transport compression. Batch sizing comes from node config.
        #[arg(long, value_enum, default_value_t = BenchmarkCompression::Gzip)]
        delivery_compression: BenchmarkCompression,
        /// Versioned JSON evidence report.
        #[arg(long)]
        report: PathBuf,
    },
}

/// Real historical-source policy used by a benchmark run.
#[derive(Clone, Copy, Debug, Eq, PartialEq, ValueEnum)]
pub enum BenchmarkRealSourcePolicy {
    /// Use only configured Xatu history sources.
    XatuOnly,
    /// Use only configured eraE history sources.
    EraeOnly,
    /// Use only the consensus-anchored execution P2P historical fallback.
    P2pOnly,
    /// Use all compatible archive/dataset sources in production failover order.
    /// This fixed-range policy intentionally excludes the live/P2P lane.
    HistoryPortfolio,
}

/// Independently measurable benchmark stage.
#[derive(Clone, Copy, Debug, Eq, PartialEq, ValueEnum)]
pub enum BenchmarkMode {
    Acquire,
    Process,
    Deliver,
    EndToEnd,
}

/// Explicit product policy exercised by a benchmark stage.
#[derive(Clone, Copy, Debug, Eq, PartialEq, ValueEnum)]
pub enum BenchmarkProductProfile {
    /// Acquire and verify source material without retaining processor output.
    AcquireDiscard,
    /// Acquire and retain complete processor-reuse history without processing it.
    RawOnly,
    /// Retain full processor output in the node-owned query store.
    Materialized,
    /// Retain one compact, replayable map artifact per finalized block.
    CompactArtifact,
    /// Retain compact map artifacts directly in immutable segment files.
    CompactArtifactSegment,
    /// Buffer artifacts durably in `SQLite` and compact them into larger segments.
    CompactArtifactTiered,
    /// Retain raw processor-reuse history, then replay it into compact artifacts.
    RawArtifact,
    /// Retain raw processor-reuse history, then replay it into materialized output.
    RawMaterialized,
    /// Retain raw history plus both compact artifacts and materialized output.
    RawArtifactMaterialized,
    /// Deliver processor output to a consumer and retain none after acknowledgement.
    Externalized,
    /// Retain raw history while processor output is delivered and pruned after acknowledgement.
    RawExternalized,
}

/// Delivery destination used by the benchmark harness.
#[derive(Clone, Copy, Debug, Eq, PartialEq, ValueEnum)]
pub enum BenchmarkDestination {
    /// Exercise the real HTTP protocol with a Rust discard sink.
    RustHttp,
    /// Bypass HTTP to establish the durable-store protocol ceiling.
    RustDirect,
    /// Exercise the TypeScript SDK and a `PostgreSQL` bulk destination.
    SdkPostgres,
}

/// Destination representation used by SDK/PostgreSQL benchmark runs.
#[derive(Clone, Copy, Debug, Eq, PartialEq, ValueEnum)]
pub enum BenchmarkPostgresSchema {
    /// Stable protocol fixture with one opaque row per domain event.
    GenericEventLog,
    /// Application-shaped blobs block and transaction tables.
    BlobsApplication,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, ValueEnum)]
pub enum BenchmarkCompression {
    None,
    Gzip,
}

/// Independently seekable artifact-record compression under comparison.
#[derive(Clone, Copy, Debug, Eq, PartialEq, ValueEnum)]
pub enum BenchmarkArtifactCompression {
    None,
    Snappy,
    Deflate,
}

/// Deterministic synthetic corpus shape.
#[derive(Clone, Copy, Debug, Eq, PartialEq, ValueEnum)]
pub enum BenchmarkCorpus {
    Zero,
    Sparse,
    BlobsLike,
    UniswapLike,
    Dense,
}

#[derive(Clone, Debug, Subcommand)]
pub enum E2eCommand {
    /// Run a deterministic bounded source/runtime/SQLite fixture with no network.
    Fixture {
        /// Fresh directory for the fixture database.
        #[arg(long)]
        data_dir: PathBuf,
        /// Number of deterministic finalized blocks.
        #[arg(long, default_value_t = 128)]
        blocks: u64,
        /// Optional JSON evidence report.
        #[arg(long)]
        report: Option<PathBuf>,
    },
    /// Backfill and follow Ethereum Mainnet using production source adapters.
    Mainnet {
        /// Configured processor to verify.
        #[arg(long, default_value = "blobs-money")]
        processor: String,
        /// First historical block in the required continuous coverage range.
        #[arg(long)]
        from_block: u64,
        /// Fresh data directory. Existing state requires `--resume`.
        #[arg(long)]
        data_dir: PathBuf,
        /// Reuse an existing E2E data directory after an interrupted run.
        #[arg(long)]
        resume: bool,
        /// Blocks that must be followed beyond the initial finalized anchor.
        #[arg(long, default_value_t = 16)]
        minimum_follow_blocks: u64,
        /// Seconds all convergence and head-freshness assertions must remain true.
        #[arg(long, default_value_t = 300)]
        stable_seconds: u64,
        /// Maximum permitted age of the latest retained execution block.
        #[arg(long, default_value_t = 60)]
        max_head_age_seconds: u64,
        /// Overall wall-clock limit for the staging run.
        #[arg(long, default_value_t = 7_200)]
        timeout_seconds: u64,
        /// JSON evidence report written on both success and failure.
        #[arg(long, default_value = "mainnet-e2e-report.json")]
        report: PathBuf,
    },
}

#[derive(Clone, Debug, Subcommand)]
pub enum ConformanceCommand {
    /// Compare canonical material in two normalized frame exports.
    Frames {
        #[arg(long)]
        left_source: String,
        #[arg(long)]
        left: PathBuf,
        #[arg(long)]
        right_source: String,
        #[arg(long)]
        right: PathBuf,
        /// Canonical material to compare (repeatable or comma-delimited).
        #[arg(long, value_enum, value_delimiter = ',', required = true)]
        capability: Vec<CompareCapability>,
        /// Optional JSON report destination.
        #[arg(long)]
        report: Option<PathBuf>,
    },
    /// Compare deterministic processor deltas from two source exports.
    Processor {
        /// Configured built-in processor ID.
        #[arg(long, default_value = "blobs-money")]
        processor: String,
        #[arg(long)]
        left_source: String,
        #[arg(long)]
        left: PathBuf,
        #[arg(long)]
        right_source: String,
        #[arg(long)]
        right: PathBuf,
        /// Optional JSON report destination.
        #[arg(long)]
        report: Option<PathBuf>,
    },
    /// Render exact Ethereum block/receipt responses from normalized frames.
    Rpc {
        /// Normalized frame export produced by a source probe.
        #[arg(long)]
        frames: PathBuf,
        /// Optional reference snapshot array from an execution client.
        #[arg(long)]
        expected: Option<PathBuf>,
        /// Optional destination for the reconstructed snapshots.
        #[arg(long)]
        output: Option<PathBuf>,
        /// Optional differential JSON report destination.
        #[arg(long)]
        report: Option<PathBuf>,
    },
}

#[derive(Clone, Copy, Debug, ValueEnum)]
pub enum CompareCapability {
    Header,
    Body,
    Transactions,
    Calldata,
    Receipts,
    Logs,
    Withdrawals,
    BlobSidecars,
    Traces,
    StateDiffs,
    ConsensusFinality,
}

impl CompareCapability {
    pub const fn into_primitive(self) -> leani_primitives::Capability {
        match self {
            Self::Header => leani_primitives::Capability::Header,
            Self::Body => leani_primitives::Capability::Body,
            Self::Transactions => leani_primitives::Capability::Transactions,
            Self::Calldata => leani_primitives::Capability::Calldata,
            Self::Receipts => leani_primitives::Capability::Receipts,
            Self::Logs => leani_primitives::Capability::Logs,
            Self::Withdrawals => leani_primitives::Capability::Withdrawals,
            Self::BlobSidecars => leani_primitives::Capability::BlobSidecars,
            Self::Traces => leani_primitives::Capability::Traces,
            Self::StateDiffs => leani_primitives::Capability::StateDiffs,
            Self::ConsensusFinality => leani_primitives::Capability::ConsensusFinality,
        }
    }
}

#[derive(Clone, Debug, Subcommand)]
pub enum SourceCommand {
    /// Probe a source without changing processor state.
    Probe {
        #[command(subcommand)]
        source: ProbeSource,
    },
}

#[derive(Clone, Debug, Subcommand)]
pub enum ProbeSource {
    /// Inspect the configured Xatu catalog.
    Xatu {
        /// Xatu network catalog; only mainnet is supported.
        #[arg(long, default_value = "mainnet")]
        network: String,
        /// First execution block in the inclusive probe range.
        #[arg(long)]
        from_block: u64,
        /// Last execution block in the inclusive probe range.
        #[arg(long)]
        to_block: u64,
        /// Processor projection whose required tables should be inspected.
        #[arg(long, default_value = "blobs-money")]
        processor: String,
        /// First beacon date, required to inspect daily beacon tables.
        #[arg(long, requires = "to_date")]
        from_date: Option<leani_source_xatu::XatuDate>,
        /// Last beacon date, required to inspect daily beacon tables.
        #[arg(long, requires = "from_date")]
        to_date: Option<leani_source_xatu::XatuDate>,
        /// Maximum simultaneous footer requests.
        #[arg(long, default_value_t = 4)]
        concurrency: usize,
        /// Maximum bytes the projection fetches in all, Parquet footers and
        /// merged gaps included, and the most it holds at once.
        #[arg(long, default_value_t = 268_435_456)]
        max_input_bytes: u64,
        /// Arrow rows decoded in one bounded batch.
        #[arg(long, default_value_t = 8_192)]
        batch_rows: usize,
        /// Optional JSON report destination.
        #[arg(long)]
        report: Option<PathBuf>,
        /// Optional destination for normalized projected frames.
        #[arg(long, requires_all = ["from_date", "to_date"])]
        projection_output: Option<PathBuf>,
        /// Read-only blobs.money compatibility export to compare field by field.
        #[arg(long, requires_all = ["from_date", "to_date"])]
        expected_export: Option<PathBuf>,
    },
    /// Fetch blocks over JSON-RPC and check them against their own roots.
    Rpc {
        /// First block; omitted, 31 blocks before the last.
        #[arg(long)]
        from_block: Option<u64>,
        /// Last block; omitted, the endpoint's head minus ten.
        #[arg(long)]
        to_block: Option<u64>,
        /// Endpoint to ask instead of the chain entry's.
        #[arg(long)]
        endpoint: Option<url::Url>,
    },
    /// Read blocks from the chain's AWS public dataset and check their rows
    /// against the receipts root, and the block hash where the dataset
    /// carries every header field.
    Aws {
        #[arg(long)]
        from_block: u64,
        /// Last block; one UTC day of the dataset is read per day touched.
        #[arg(long)]
        to_block: u64,
        /// Keep only logs from these contracts. Blocks whose bloom rules
        /// them out are then not read.
        #[arg(long)]
        address: Vec<String>,
        /// A mirror of the bucket with the same layout.
        #[arg(long)]
        endpoint: Option<url::Url>,
        /// Bytes the probe may download per day.
        #[arg(long, default_value_t = 4 * 1_024 * 1_024 * 1_024)]
        max_input_bytes: u64,
    },
    /// Follow an op-stack chain's sequencer-signed block gossip.
    OpGossip {
        /// How long to listen.
        #[arg(long, default_value_t = 120)]
        seconds: u64,
        /// TCP port for gossip connections, advertised in the discovery
        /// record; 0 picks one and advertises none.
        #[arg(long, default_value_t = 0)]
        listen_port: u16,
        /// UDP port for discovery; 0 picks one.
        #[arg(long, default_value_t = 0)]
        discovery_port: u16,
        /// Optional JSON lines destination for the verified blocks.
        #[arg(long)]
        output: Option<PathBuf>,
    },
    /// Exercise the recent execution P2P boundary.
    P2p {
        /// First execution block in the inclusive probe range.
        #[arg(long)]
        from_block: u64,
        /// Last execution block in the inclusive probe range (at most 64 blocks).
        #[arg(long)]
        to_block: u64,
        /// Consensus-verified hash expected for `to-block`.
        #[arg(long)]
        expected_tip: Option<String>,
        /// Minimum connected peers before issuing requests.
        #[arg(long, default_value_t = 3)]
        minimum_peers: usize,
        /// Maximum time to wait for peers.
        #[arg(long, default_value_t = 300)]
        peer_wait_seconds: u64,
        /// Timeout applied independently to each request.
        #[arg(long, default_value_t = 30)]
        request_timeout_seconds: u64,
        /// Maximum attempts per header, body, or receipt request.
        #[arg(long, default_value_t = 5)]
        retries: usize,
        /// Pause between request attempts while the peer pool changes.
        #[arg(long, default_value_t = 1)]
        retry_backoff_seconds: u64,
        /// Maximum normalized bytes accepted for the complete range.
        #[arg(long, default_value_t = 268_435_456)]
        max_input_bytes: u64,
        /// Optional destination for a JSON summary.
        #[arg(long)]
        report: Option<PathBuf>,
        /// Optional destination for complete normalized frames.
        #[arg(long)]
        output: Option<PathBuf>,
    },
    /// Exercise sparse execution-history archive reads.
    Erae {
        /// First execution block in the inclusive probe range.
        #[arg(long)]
        from_block: u64,
        /// Last execution block in the inclusive probe range.
        #[arg(long)]
        to_block: u64,
        /// Override the public mainnet archive base URL with an https, file,
        /// or loopback http URL.
        #[arg(long)]
        endpoint: Option<url::Url>,
        /// Maximum sparse archive and normalized bytes.
        #[arg(long, default_value_t = 268_435_456)]
        max_input_bytes: u64,
        /// Optional destination for a JSON summary.
        #[arg(long)]
        report: Option<PathBuf>,
        /// Optional destination for complete normalized frames.
        #[arg(long)]
        output: Option<PathBuf>,
    },
    /// Exercise the configured finality boundary.
    Finality {
        /// Override the configured weak-subjectivity checkpoint root.
        #[arg(long)]
        checkpoint: Option<String>,
        /// Override the finalized beacon slot associated with the checkpoint.
        #[arg(long)]
        checkpoint_slot: Option<u64>,
        /// Override configured Beacon API endpoints (repeatable).
        #[arg(long = "endpoint")]
        endpoints: Vec<url::Url>,
        /// Override the number of endpoints that must return the same verified anchor.
        #[arg(long)]
        minimum_agreement: Option<usize>,
        /// Optional JSON report destination.
        #[arg(long)]
        report: Option<PathBuf>,
    },
}

#[derive(Clone, Debug, Subcommand)]
pub enum DbCommand {
    Inspect,
    Verify,
    Backup {
        destination: PathBuf,
    },
    Compact,
    /// Prune durable changes older than a sequence while respecting active
    /// consumer leases.
    PruneChanges {
        #[arg(long)]
        processor: String,
        #[arg(long)]
        before: u64,
    },
}

#[derive(Clone, Copy, Debug, Default, ValueEnum)]
pub enum LogFormat {
    #[default]
    Pretty,
    Json,
}

#[cfg(test)]
mod tests {
    use clap::Parser;

    use super::*;

    #[test]
    fn erae_export_parses_its_folder_and_last_era() {
        let cli =
            Cli::try_parse_from(["leani", "erae", "export", "--out", "/x", "--to-era", "3000"])
                .expect("CLI parses");
        let Command::Erae {
            command: EraeCommand::Export { out, to_era },
        } = cli.command
        else {
            panic!("not an eraE export: {:?}", cli.command);
        };
        assert_eq!(out, PathBuf::from("/x"));
        assert_eq!(to_era, Some(3_000));
    }

    /// `leani archive generate` runs a step it names with that step's own
    /// flags, or with none every step, which needs the archive and the
    /// replay's state named.
    #[test]
    fn archive_generate_runs_a_step_or_every_step() {
        let parse = |args: &[&str]| {
            let cli = Cli::try_parse_from(["leani", "archive", "generate"].iter().chain(args))?;
            let Command::Archive {
                command: ArchiveCommand::Generate(generate),
            } = cli.command
            else {
                panic!("not archive generate: {:?}", cli.command);
            };
            Ok::<_, clap::Error>(generate)
        };
        let step = parse(&["periods", "--corpus", "/c", "--out", "/p"]).expect("a step");
        let Some(GenerateCommand::Periods { corpus, eras, .. }) = step.command else {
            panic!("not the periods step: {step:?}");
        };
        assert_eq!((corpus, eras), (PathBuf::from("/c"), PERIOD_ERAS));
        let all = parse(&["--dir", "/a", "--state", "/s", "--yes"]).expect("every step");
        assert!(all.command.is_none() && all.yes);
        assert_eq!(all.dir, Some(PathBuf::from("/a")));
        assert!(
            parse(&["--dir", "/a"]).is_err(),
            "every step needs the state"
        );
        let followed =
            parse(&["--dir", "/a", "--state", "/s", "--follow", "--every", "5m"]).expect("follow");
        assert_eq!(
            (followed.follow, followed.every),
            (true, Duration::from_secs(300))
        );
        assert!(
            parse(&["--dir", "/a", "--state", "/s", "--every", "5m"]).is_err(),
            "--every paces --follow"
        );
        assert!(
            parse(&[
                "--dir",
                "/a",
                "--state",
                "/s",
                "--follow",
                "--to-block",
                "9"
            ])
            .is_err(),
            "a followed archive has no last block"
        );
        assert!(
            parse(&[
                "--dir", "/a", "--state", "/s", "periods", "--corpus", "/c", "--out", "/p"
            ])
            .is_err(),
            "a step takes no flags of every step"
        );
    }

    #[test]
    fn accepts_global_config_after_subcommand() {
        let cli = Cli::try_parse_from(["leani", "doctor", "--json", "--config", "fixture.toml"])
            .expect("CLI parses");
        assert_eq!(cli.config, Some(PathBuf::from("fixture.toml")));
        assert!(matches!(cli.command, Command::Doctor { json: true }));
    }

    #[test]
    fn subscription_parses_checkpoint_quorum_and_p2p_finality() {
        let cli = Cli::try_parse_from([
            "leani",
            "subscribe",
            "uniswap-v3",
            "ETH/USDC",
            "--finality-source",
            "p2p",
            "--checkpoint-url",
            "https://a.example/",
            "--checkpoint-url",
            "https://b.example/",
            "--checkpoint-quorum",
            "2",
        ])
        .expect("CLI parses");
        let Command::Subscribe {
            finality_source,
            checkpoint_url,
            checkpoint_quorum,
            ..
        } = cli.command
        else {
            panic!("expected subscribe command");
        };
        assert_eq!(finality_source, SubscribeFinalitySource::P2p);
        assert_eq!(checkpoint_url.len(), 2);
        assert_eq!(checkpoint_quorum, 2);
    }

    #[test]
    fn timeouts_take_units_or_bare_seconds() {
        for (value, seconds) in [("300", 300), ("90s", 90), ("5m", 300), ("1h30m", 5_400)] {
            assert_eq!(
                parse_duration(value).unwrap(),
                Duration::from_secs(seconds),
                "{value}"
            );
        }
        assert!(parse_duration("5 minutes please").is_err());
        assert!(parse_duration("-1").is_err());
    }

    #[test]
    fn processor_init_parses_compact_uniswap_setup() {
        let cli = Cli::try_parse_from([
            "leani",
            "init",
            "uniswap-v3",
            "ETH/USDC",
            "ETH/USDT",
            "--yes",
        ])
        .expect("CLI parses");
        let Command::Init {
            protocol,
            targets,
            yes,
            ..
        } = cli.command
        else {
            panic!("expected init command");
        };
        assert_eq!(protocol, Some(SubscribeProtocol::UniswapV3));
        assert_eq!(targets, ["ETH/USDC", "ETH/USDT"]);
        assert!(yes);
    }

    #[test]
    fn subscribe_defaults_to_unattested() {
        let cli = Cli::try_parse_from(["leani", "subscribe", "blocks"]).expect("parse");
        let Command::Subscribe { finality, .. } = cli.command else {
            panic!("subscribe command");
        };
        assert_eq!(finality, SubscribeFinality::Unattested);
    }

    #[test]
    fn processor_create_takes_a_spec_or_a_template() {
        let cli = Cli::try_parse_from([
            "leani",
            "processor",
            "create",
            "volume",
            "--spec",
            "-",
            "--language",
            "typescript",
            "--json",
        ])
        .expect("CLI parses");
        let Command::Processor {
            command:
                ProcessorCommand::Create {
                    directory,
                    spec,
                    template,
                    language,
                    json,
                },
        } = cli.command
        else {
            panic!("expected processor create command");
        };
        assert_eq!(directory, PathBuf::from("volume"));
        assert_eq!(spec, Some(PathBuf::from("-")));
        assert_eq!(template, None);
        assert_eq!(language, Some(ProcessorLanguage::Typescript));
        assert!(json);
        assert!(
            Cli::try_parse_from([
                "leani",
                "processor",
                "create",
                "x",
                "--spec",
                "s.json",
                "--template",
                "block-gas"
            ])
            .is_err(),
            "a spec or a template"
        );
    }

    #[test]
    fn processor_run_takes_a_module_or_a_template() {
        let cli = Cli::try_parse_from([
            "leani",
            "processor",
            "run",
            "--template",
            "block-gas",
            "--from",
            "1",
            "--to",
            "2",
        ])
        .expect("CLI parses");
        let Command::Processor {
            command:
                ProcessorCommand::Run {
                    module,
                    template,
                    from_block,
                    to_block,
                    ..
                },
        } = cli.command
        else {
            panic!("expected processor run command");
        };
        assert_eq!(module, None);
        assert_eq!(template.as_deref(), Some("block-gas"));
        assert_eq!((from_block, to_block), (1, 2));
        assert!(
            Cli::try_parse_from(["leani", "processor", "run", "--from", "1", "--to", "2"]).is_err(),
            "a module or a template"
        );
    }

    #[test]
    fn processor_run_help_names_every_bundled_template() {
        let mut command = <Cli as clap::CommandFactory>::command();
        let help = command
            .find_subcommand_mut("processor")
            .and_then(|processor| processor.find_subcommand_mut("run"))
            .and_then(|run| run.get_after_help().map(ToString::to_string))
            .expect("run help");
        let names = leani_processor_wasm::TEMPLATES
            .map(|template| template.name)
            .join(", ");
        assert!(
            help.contains(&format!("a bundled template: {names}.")),
            "{help}"
        );
    }

    #[test]
    fn init_takes_requirement_flags_or_a_requirements_file() {
        let cli = Cli::try_parse_from([
            "leani",
            "init",
            "uniswap-v3",
            "ETH/USDC",
            "--keep",
            "window",
            "--window-days",
            "30",
            "--follow",
            "finalized",
            "--memory",
            "1GiB",
            "--bandwidth",
            "100",
            "--tuning",
            "less-memory,slow-disk",
            "--json",
        ])
        .expect("CLI parses");
        let Command::Init {
            keep,
            window_days,
            follow,
            memory,
            bandwidth,
            tuning,
            json,
            ..
        } = cli.command
        else {
            panic!("expected init command");
        };
        assert_eq!(keep, Some(Keep::Window));
        assert_eq!(window_days, Some(30));
        assert_eq!(follow, Some(Follow::Finalized));
        assert_eq!(memory.map(crate::config::HumanBytes::bytes), Some(1 << 30));
        assert_eq!(bandwidth, Some(100));
        assert_eq!(tuning, [Recipe::LessMemory, Recipe::SlowDisk]);
        assert!(json);

        let file = Cli::try_parse_from(["leani", "init", "--requirements", "-", "--json"])
            .expect("a requirements file needs no preset");
        assert!(matches!(file.command, Command::Init { protocol: None, .. }));
        assert!(
            Cli::try_parse_from([
                "leani",
                "init",
                "--requirements",
                "r.json",
                "--keep",
                "live"
            ])
            .is_err(),
            "the file replaces the flags"
        );
        assert!(
            Cli::try_parse_from(["leani", "init"]).is_err(),
            "a preset or a file"
        );
    }

    #[test]
    fn init_sizes_take_a_byte_count_or_a_unit() {
        for (given, bytes) in [("1073741824", 1 << 30), ("512MiB", 512 << 20)] {
            let cli =
                Cli::try_parse_from(["leani", "init", "blocks", "--memory", given]).expect(given);
            let Command::Init { memory, .. } = cli.command else {
                panic!("expected init command");
            };
            assert_eq!(memory.map(crate::config::HumanBytes::bytes), Some(bytes));
        }
        assert!(Cli::try_parse_from(["leani", "init", "blocks", "--disk", "lots"]).is_err());
    }

    #[test]
    fn blocks_feed_and_init_need_no_positional_targets() {
        let subscribe = Cli::try_parse_from(["leani", "subscribe", "blocks", "--once"])
            .expect("blocks subscription parses");
        let Command::Subscribe {
            protocol,
            targets,
            processor,
            once,
            ..
        } = subscribe.command
        else {
            panic!("expected subscribe command");
        };
        assert_eq!(protocol, SubscribeProtocol::Blocks);
        assert!(targets.is_empty());
        assert!(processor.is_none());
        assert!(once);

        let init =
            Cli::try_parse_from(["leani", "init", "blocks", "--yes"]).expect("blocks init parses");
        let Command::Init {
            protocol,
            targets,
            network,
            ..
        } = init.command
        else {
            panic!("expected init command");
        };
        assert_eq!(protocol, Some(SubscribeProtocol::Blocks));
        assert!(targets.is_empty());
        assert_eq!(network, "ethereum-mainnet");
        let init = Cli::try_parse_from(["leani", "init", "blocks", "--network", "base"])
            .expect("rollup init parses");
        let Command::Init { network, .. } = init.command else {
            panic!("expected init command");
        };
        assert_eq!(network, "base");
    }

    #[test]
    fn reset_commands_are_explicitly_scoped() {
        let cli = Cli::try_parse_from([
            "leani",
            "reset",
            "subscription",
            "uniswap-v3",
            "ETH/USDC",
            "--finality",
            "finalized",
            "--yes",
        ])
        .expect("CLI parses");
        let Command::Reset {
            command:
                ResetCommand::Subscription {
                    protocol,
                    targets,
                    finality,
                    yes,
                    ..
                },
        } = cli.command
        else {
            panic!("expected subscription reset command");
        };
        assert_eq!(protocol, SubscribeProtocol::UniswapV3);
        assert_eq!(targets, ["ETH/USDC"]);
        assert_eq!(finality, SubscribeFinality::Finalized);
        assert!(yes);

        let cli = Cli::try_parse_from(["leani", "reset", "all", "--yes"]).expect("CLI parses");
        let Command::Reset {
            command: ResetCommand::All { yes, .. },
        } = cli.command
        else {
            panic!("expected full reset command");
        };
        assert!(yes);
    }

    #[test]
    #[expect(
        clippy::too_many_lines,
        reason = "the table intentionally covers every top-level command"
    )]
    fn parses_all_top_level_command_skeletons() {
        for args in [
            vec!["leani", "serve"],
            vec!["leani", "init", "uniswap-v3", "ETH/USDC", "--yes"],
            vec![
                "leani",
                "subscribe",
                "uniswap-v3",
                "ETH/USDC",
                "ETH/USDT",
                "--format",
                "json",
            ],
            vec![
                "leani",
                "reset",
                "subscription",
                "uniswap-v3",
                "ETH/USDC",
                "--yes",
            ],
            vec!["leani", "reset", "all", "--yes"],
            vec!["leani", "backfill", "--from", "1", "--to", "2"],
            vec![
                "leani",
                "source",
                "probe",
                "xatu",
                "--from-block",
                "1",
                "--to-block",
                "2",
            ],
            vec![
                "leani",
                "conformance",
                "frames",
                "--left-source",
                "xatu",
                "--left",
                "xatu.json",
                "--right-source",
                "erae",
                "--right",
                "erae.json",
                "--capability",
                "header,transactions",
            ],
            vec![
                "leani",
                "benchmark",
                "--profile",
                "materialized",
                "--blocks",
                "2",
                "--runs",
                "1",
                "--warmups",
                "0",
            ],
            vec![
                "leani",
                "benchmark",
                "sweep",
                "--manifest",
                "sweep.json",
                "--output-directory",
                "sweep-results",
            ],
            vec![
                "leani",
                "benchmark",
                "real-source",
                "--processor",
                "blobs-money",
                "--source-policy",
                "xatu-only",
                "--from-block",
                "19426589",
                "--to-block",
                "19426590",
                "--data-dir",
                "real-source-data",
                "--report",
                "real-source.json",
                "--source-concurrency",
                "8",
                "--mapper-concurrency",
                "4",
                "--maximum-active-chunks",
                "8",
            ],
            vec![
                "leani",
                "e2e",
                "mainnet",
                "--from-block",
                "1",
                "--data-dir",
                "e2e-data",
            ],
            vec!["leani", "db", "inspect"],
        ] {
            Cli::try_parse_from(args).expect("command parses");
        }
    }
}

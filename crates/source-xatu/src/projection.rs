//! Bounded Arrow projection and normalization for the blobs reference workload.

use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
    time::{Instant, SystemTime, UNIX_EPOCH},
};

use arrow_array::{
    Array, BinaryArray, BooleanArray, FixedSizeBinaryArray, LargeBinaryArray, LargeListArray,
    LargeStringArray, ListArray, RecordBatch, StringArray, TimestampMillisecondArray, UInt8Array,
    UInt16Array, UInt32Array, UInt64Array,
};
use arrow_schema::{DataType, Schema, TimeUnit};
use futures::StreamExt;
use leani_primitives::{
    Address, BlockFrame, BlockHash, BlockNumber, BlockRange, BlockRef, Capability, CapabilitySet,
    ChainId, Completeness, FilterScope, Finality, HeaderEnvelope, Log, LogField, LogFieldSet,
    Material, MissingReason, ObjectIdentity, Provenance, Quantity, ReceiptEnvelope, SourceId,
    SourceKind, TransactionEnvelope, TransactionHash, TrustModel, VerificationReport, Withdrawal,
};
use leani_source_api::{FilterSet, SourceBudget};
use object_store::{ObjectStore, ObjectStoreExt, path::Path as ObjectPath};
use parquet::{
    arrow::{ProjectionMask, async_reader::ParquetRecordBatchStreamBuilder},
    errors::ParquetError,
    file::metadata::ParquetMetaData,
};
use serde::{Deserialize, Serialize};
use tokio::sync::Semaphore;
use tokio_util::sync::CancellationToken;

use crate::{
    CatalogObject, XatuCatalog, XatuDate, XatuError, XatuTable,
    catalog::pinning_problem,
    reader::{InputBudget, ObjectStoreReader},
};

const EXECUTION_BLOCK_COLUMNS: &[&str] = &[
    "block_date_time",
    "block_number",
    "block_hash",
    "gas_used",
    "extra_data",
    "base_fee_per_gas",
];
const EXECUTION_TRANSACTION_COLUMNS: &[&str] = &[
    "block_number",
    "transaction_index",
    "transaction_hash",
    "nonce",
    "value",
    "gas_used",
    "gas_price",
    "transaction_type",
    "success",
];
const BEACON_BLOCK_COLUMNS: &[&str] = &[
    "slot",
    "slot_start_date_time",
    "block_version",
    "block_total_bytes",
    "execution_payload_block_hash",
    "execution_payload_block_number",
    "execution_payload_base_fee_per_gas",
    "execution_payload_blob_gas_used",
    "execution_payload_excess_blob_gas",
    "execution_payload_fee_recipient",
    "execution_payload_gas_limit",
    "execution_payload_gas_used",
    "execution_payload_parent_hash",
    "execution_payload_transactions_count",
    "execution_payload_transactions_total_bytes",
];
const BEACON_TRANSACTION_COLUMNS: &[&str] = &[
    "slot",
    "position",
    "hash",
    "from",
    "to",
    "gas",
    "type",
    "size",
    "blob_gas",
    "blob_gas_fee_cap",
    "blob_hashes",
];
pub(crate) const WITHDRAWAL_COLUMNS: &[&str] = &[
    "slot",
    "withdrawal_index",
    "withdrawal_validator_index",
    "withdrawal_address",
    "withdrawal_amount",
];
const GENERIC_EXECUTION_BLOCK_COLUMNS: &[&str] = &["block_date_time", "block_number", "block_hash"];
const GENERIC_BEACON_BLOCK_COLUMNS: &[&str] = &[
    "slot_start_date_time",
    "block_version",
    "execution_payload_block_hash",
    "execution_payload_block_number",
    "execution_payload_parent_hash",
    "execution_payload_transactions_count",
    "execution_payload_fee_recipient",
    "execution_payload_gas_limit",
    "execution_payload_gas_used",
    "execution_payload_base_fee_per_gas",
    "execution_payload_blob_gas_used",
    "execution_payload_excess_blob_gas",
];
/// Transaction identity and the `Body` group, read for every request.
const GENERIC_TRANSACTION_COLUMNS: &[&str] = &[
    "block_number",
    "transaction_index",
    "transaction_hash",
    "nonce",
    "to_address",
    "value",
    "gas_limit",
    "transaction_type",
];

/// The optional transaction-table columns a request's field groups select.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub(crate) struct TransactionColumns {
    /// `from_address`, for `Senders` or a sender predicate.
    pub(crate) senders: bool,
    /// `input`, for `Calldata`.
    pub(crate) calldata: bool,
    /// `gas_used`, `gas_price`, and `success`, for `ReceiptOutcome`.
    pub(crate) outcome: bool,
}

impl TransactionColumns {
    #[cfg(test)]
    pub(crate) const ALL: Self = Self {
        senders: true,
        calldata: true,
        outcome: true,
    };

    pub(crate) fn for_groups(groups: CapabilitySet, filters: &FilterSet) -> Self {
        let groups = groups.with_derivable();
        Self {
            senders: groups.contains(Capability::Senders)
                || !filters.effective_scope().senders.is_empty(),
            calldata: groups.contains(Capability::Calldata),
            outcome: groups.contains(Capability::ReceiptOutcome),
        }
    }

    pub(crate) fn names(self) -> Vec<&'static str> {
        let mut names = GENERIC_TRANSACTION_COLUMNS.to_vec();
        if self.senders {
            names.push("from_address");
        }
        if self.calldata {
            names.push("input");
        }
        if self.outcome {
            names.extend(["gas_used", "gas_price", "success"]);
        }
        names
    }
}
const GENERIC_LOG_COLUMNS: &[&str] = &[
    "block_number",
    "transaction_index",
    "transaction_hash",
    "log_index",
    "address",
    "topic0",
    "topic1",
    "topic2",
    "topic3",
    "data",
];

/// Fewest payload transactions in a block whose missing log rows count as
/// lost. Xatu publishes no log count, so such a block would otherwise pass
/// as one that logged nothing; of 279,829 sampled blocks with transactions
/// since 2022, the four without logs held one to three transactions.
const LOGLESS_BLOCK_TRANSACTIONS: u32 = 8;

/// Most withdrawals one execution payload holds (`MAX_WITHDRAWALS_PER_PAYLOAD`).
const MAX_WITHDRAWALS_PER_PAYLOAD: usize = 16;

/// How a projected Xatu column is encoded, which fixes the Arrow types it
/// may arrive as. Decoders follow the declared encoding and a batch's Arrow
/// type, never the content of a value.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum ColumnEncoding {
    /// A `ClickHouse` unsigned integer of any width.
    Unsigned,
    /// A `ClickHouse` `DateTime64(3)`.
    TimestampMillis,
    Boolean,
    /// A `UInt128` or `UInt256` as little-endian fixed-width bytes, which
    /// older exports narrowed to an unsigned integer.
    UnsignedOrLittleEndian,
    /// A `UInt128` or `UInt256` as little-endian fixed-width bytes.
    LittleEndian,
    /// Exactly this many bytes, as `0x`-prefixed hexadecimal text such as a
    /// `FixedString`, or as a raw binary column of exactly that width.
    FixedHex(i32),
    /// `0x`-prefixed hexadecimal text of any length.
    Hex,
    /// A list of 32-byte [`Self::FixedHex`] values.
    HashList,
    /// Plain text, such as a fork name.
    Text,
}

impl ColumnEncoding {
    fn accepts(self, data_type: &DataType) -> bool {
        let unsigned = matches!(
            data_type,
            DataType::UInt8 | DataType::UInt16 | DataType::UInt32 | DataType::UInt64
        );
        let little_endian =
            matches!(data_type, DataType::FixedSizeBinary(width) if (1..=32).contains(width));
        let text = matches!(
            data_type,
            DataType::Utf8 | DataType::LargeUtf8 | DataType::Binary | DataType::LargeBinary
        );
        match self {
            Self::Unsigned => unsigned,
            Self::TimestampMillis => {
                matches!(data_type, DataType::Timestamp(TimeUnit::Millisecond, _))
            }
            Self::Boolean => matches!(data_type, DataType::Boolean),
            Self::UnsignedOrLittleEndian => unsigned || little_endian,
            Self::LittleEndian => little_endian,
            Self::FixedHex(bytes) => {
                text || matches!(
                    data_type,
                    DataType::FixedSizeBinary(width)
                        if *width == bytes || *width == bytes.saturating_mul(2).saturating_add(2)
                )
            }
            Self::Hex | Self::Text => text,
            Self::HashList => matches!(
                data_type,
                DataType::List(field) | DataType::LargeList(field)
                    if Self::FixedHex(32).accepts(field.data_type())
            ),
        }
    }
}

/// The declared encoding of every column a projection reads, by name. A
/// column shared by several tables is encoded alike in each.
const COLUMN_ENCODINGS: &[(&str, ColumnEncoding)] = &[
    ("address", ColumnEncoding::FixedHex(20)),
    ("base_fee_per_gas", ColumnEncoding::Unsigned),
    ("blob_gas", ColumnEncoding::Unsigned),
    ("blob_gas_fee_cap", ColumnEncoding::LittleEndian),
    ("blob_hashes", ColumnEncoding::HashList),
    ("block_date_time", ColumnEncoding::TimestampMillis),
    ("block_hash", ColumnEncoding::FixedHex(32)),
    ("block_number", ColumnEncoding::Unsigned),
    ("block_total_bytes", ColumnEncoding::Unsigned),
    ("block_version", ColumnEncoding::Text),
    ("data", ColumnEncoding::Hex),
    (
        "execution_payload_base_fee_per_gas",
        ColumnEncoding::LittleEndian,
    ),
    ("execution_payload_blob_gas_used", ColumnEncoding::Unsigned),
    ("execution_payload_block_hash", ColumnEncoding::FixedHex(32)),
    ("execution_payload_block_number", ColumnEncoding::Unsigned),
    (
        "execution_payload_excess_blob_gas",
        ColumnEncoding::Unsigned,
    ),
    (
        "execution_payload_fee_recipient",
        ColumnEncoding::FixedHex(20),
    ),
    ("execution_payload_gas_limit", ColumnEncoding::Unsigned),
    ("execution_payload_gas_used", ColumnEncoding::Unsigned),
    (
        "execution_payload_parent_hash",
        ColumnEncoding::FixedHex(32),
    ),
    (
        "execution_payload_transactions_count",
        ColumnEncoding::Unsigned,
    ),
    (
        "execution_payload_transactions_total_bytes",
        ColumnEncoding::Unsigned,
    ),
    ("extra_data", ColumnEncoding::Hex),
    ("from", ColumnEncoding::FixedHex(20)),
    ("from_address", ColumnEncoding::FixedHex(20)),
    ("gas", ColumnEncoding::Unsigned),
    ("gas_limit", ColumnEncoding::Unsigned),
    ("gas_price", ColumnEncoding::UnsignedOrLittleEndian),
    ("gas_used", ColumnEncoding::Unsigned),
    ("hash", ColumnEncoding::FixedHex(32)),
    ("input", ColumnEncoding::Hex),
    ("log_index", ColumnEncoding::Unsigned),
    ("nonce", ColumnEncoding::Unsigned),
    ("position", ColumnEncoding::Unsigned),
    ("size", ColumnEncoding::Unsigned),
    ("slot", ColumnEncoding::Unsigned),
    ("slot_start_date_time", ColumnEncoding::Unsigned),
    ("success", ColumnEncoding::Boolean),
    ("to", ColumnEncoding::FixedHex(20)),
    ("to_address", ColumnEncoding::FixedHex(20)),
    ("topic0", ColumnEncoding::FixedHex(32)),
    ("topic1", ColumnEncoding::FixedHex(32)),
    ("topic2", ColumnEncoding::FixedHex(32)),
    ("topic3", ColumnEncoding::FixedHex(32)),
    ("transaction_hash", ColumnEncoding::FixedHex(32)),
    ("transaction_index", ColumnEncoding::Unsigned),
    ("transaction_type", ColumnEncoding::Unsigned),
    ("type", ColumnEncoding::Unsigned),
    ("value", ColumnEncoding::UnsignedOrLittleEndian),
    ("withdrawal_address", ColumnEncoding::FixedHex(20)),
    ("withdrawal_amount", ColumnEncoding::LittleEndian),
    ("withdrawal_index", ColumnEncoding::Unsigned),
    ("withdrawal_validator_index", ColumnEncoding::Unsigned),
];

fn column_encoding(name: &str) -> Option<ColumnEncoding> {
    COLUMN_ENCODINGS
        .iter()
        .find(|(column, _)| *column == name)
        .map(|(_, encoding)| *encoding)
}

/// Refuse an object whose projected columns arrive as Arrow types their
/// declared encodings do not allow, before any row is decoded.
fn validate_column_types(
    table: XatuTable,
    schema: &Schema,
    columns: &[&str],
) -> Result<(), XatuError> {
    for name in columns {
        let encoding = column_encoding(name).ok_or_else(|| {
            XatuError::Data(format!(
                "projected column {name:?} has no declared encoding"
            ))
        })?;
        let field = schema
            .field_with_name(name)
            .map_err(|error| XatuError::Data(error.to_string()))?;
        if !encoding.accepts(field.data_type()) {
            return Err(XatuError::ColumnType {
                table,
                column: (*name).to_owned(),
                actual: format!("{:?}", field.data_type()),
            });
        }
    }
    Ok(())
}

/// The beacon block columns a generic projection reads for `groups`.
pub(crate) fn generic_beacon_block_columns(groups: CapabilitySet) -> Vec<&'static str> {
    let mut columns = GENERIC_BEACON_BLOCK_COLUMNS.to_vec();
    // Withdrawals name their block by slot.
    if groups.contains(Capability::Withdrawals) {
        columns.push("slot");
    }
    columns
}

pub(crate) fn generic_log_columns(
    log_fields: LogFieldSet,
    filters: &FilterSet,
) -> Vec<&'static str> {
    GENERIC_LOG_COLUMNS
        .iter()
        .copied()
        .filter(|column| {
            *column != "transaction_hash"
                || log_fields.contains(LogField::TransactionHash)
                || !filters.scope.transaction_hashes.is_empty()
        })
        .collect()
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum GenericProjectionKind {
    Headers,
    Transactions,
    Logs,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct ProjectionObjectMetrics {
    pub table: XatuTable,
    pub partition: String,
    pub locator: String,
    pub e_tag: Option<String>,
    pub object_bytes: u64,
    pub projected_compressed_bytes: u64,
    #[serde(default)]
    pub logical_range_requests: u64,
    #[serde(default)]
    pub fetched_bytes: u64,
    pub selected_columns: Vec<String>,
    pub rows_scanned: u64,
    pub rows_selected: u64,
    pub batches: u64,
    pub peak_batch_memory_bytes: u64,
    pub elapsed_ms: u64,
}

#[derive(Clone, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
pub struct ProjectionMetrics {
    pub objects: Vec<ProjectionObjectMetrics>,
    pub object_bytes: u64,
    pub projected_compressed_bytes: u64,
    pub logical_range_requests: u64,
    pub fetched_bytes: u64,
    pub rows_scanned: u64,
    pub rows_selected: u64,
    pub frames: u64,
    pub blob_transactions: u64,
    pub elapsed_ms: u64,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct BlobsProjection {
    pub range: BlockRange,
    pub frames: Vec<BlockFrame>,
    pub metrics: ProjectionMetrics,
}

#[derive(Clone, Debug)]
pub struct XatuBlobsProjector {
    catalog: XatuCatalog,
}

impl XatuBlobsProjector {
    #[must_use]
    pub const fn new(catalog: XatuCatalog) -> Self {
        Self { catalog }
    }

    /// Project the five Xatu tables needed by the blobs reference processor.
    ///
    /// Rows are streamed in bounded Arrow batches, filtered immediately, and
    /// joined into source-neutral frames. No Parquet object is materialized on
    /// local disk.
    ///
    /// # Errors
    ///
    /// Fails closed on missing columns, malformed values, cross-table
    /// disagreement, missing joins, cancellation, or a hard budget violation.
    #[allow(clippy::too_many_lines)]
    pub async fn project(
        &self,
        range: BlockRange,
        start_date: XatuDate,
        end_date: XatuDate,
        budget: SourceBudget,
        batch_rows: usize,
        cancellation: CancellationToken,
    ) -> Result<BlobsProjection, XatuError> {
        self.project_inner(
            range,
            Some((start_date, end_date)),
            budget,
            batch_rows,
            cancellation,
        )
        .await
    }

    /// Project a block range and derive its UTC beacon partitions from the
    /// execution-block timestamps.
    ///
    /// This is the scheduler-facing form: it avoids requiring a source-specific
    /// date in the generic [`leani_source_api::SourceChunk`] contract.
    ///
    /// # Errors
    ///
    /// Fails under the same strict schema, join, cancellation, and budget
    /// conditions as [`Self::project`], or if no execution rows are available
    /// from which to derive dates.
    pub async fn project_auto_dates(
        &self,
        range: BlockRange,
        budget: SourceBudget,
        batch_rows: usize,
        cancellation: CancellationToken,
    ) -> Result<BlobsProjection, XatuError> {
        self.project_inner(range, None, budget, batch_rows, cancellation)
            .await
    }

    #[allow(clippy::too_many_lines)]
    async fn project_inner(
        &self,
        range: BlockRange,
        dates: Option<(XatuDate, XatuDate)>,
        budget: SourceBudget,
        batch_rows: usize,
        cancellation: CancellationToken,
    ) -> Result<BlobsProjection, XatuError> {
        budget
            .validate()
            .map_err(|error| XatuError::Data(error.to_string()))?;
        if batch_rows == 0 {
            return Err(XatuError::Data(
                "Parquet batch rows must be greater than zero".to_owned(),
            ));
        }
        let started = Instant::now();
        let open = OpenBudget::new(budget);
        let store = self.catalog.store();
        let beacon = async {
            let mut metrics = Vec::new();
            let mut execution_blocks = BTreeMap::new();
            for object in self
                .catalog
                .execution_objects(XatuTable::CanonicalExecutionBlock, range)?
            {
                metrics.push(
                    read_projected(
                        Arc::clone(&store),
                        &object,
                        EXECUTION_BLOCK_COLUMNS,
                        &open,
                        batch_rows,
                        &cancellation,
                        |batch| parse_execution_blocks(batch, range, &mut execution_blocks),
                    )
                    .await?,
                );
            }
            let (start_date, end_date) = if let Some(dates) = dates {
                dates
            } else {
                let first = execution_blocks.values().next().ok_or_else(|| {
                    XatuError::Data("execution range returned no blocks".to_owned())
                })?;
                let last = execution_blocks.values().next_back().ok_or_else(|| {
                    XatuError::Data("execution range returned no blocks".to_owned())
                })?;
                (
                    XatuDate::from_unix_seconds(first.timestamp)?,
                    XatuDate::from_unix_seconds(last.timestamp)?,
                )
            };
            let mut beacon_blocks = BTreeMap::new();
            for object in
                self.catalog
                    .daily_objects(XatuTable::CanonicalBeaconBlock, start_date, end_date)?
            {
                metrics.push(
                    read_projected(
                        Arc::clone(&store),
                        &object,
                        BEACON_BLOCK_COLUMNS,
                        &open,
                        batch_rows,
                        &cancellation,
                        |batch| parse_beacon_blocks(batch, range, &mut beacon_blocks),
                    )
                    .await?,
                );
            }
            let slots = beacon_blocks
                .values()
                .map(|block| block.slot)
                .collect::<BTreeSet<_>>();
            let transactions = async {
                let mut metrics = Vec::new();
                let mut beacon_transactions = Vec::new();
                let mut transaction_sizes = BTreeMap::new();
                for object in self.catalog.daily_objects(
                    XatuTable::CanonicalBeaconBlockExecutionTransaction,
                    start_date,
                    end_date,
                )? {
                    metrics.push(
                        read_projected(
                            Arc::clone(&store),
                            &object,
                            BEACON_TRANSACTION_COLUMNS,
                            &open,
                            batch_rows,
                            &cancellation,
                            |batch| {
                                parse_beacon_transactions(
                                    batch,
                                    &slots,
                                    &mut beacon_transactions,
                                    &mut transaction_sizes,
                                )
                            },
                        )
                        .await?,
                    );
                }
                Ok::<_, XatuError>((metrics, beacon_transactions, transaction_sizes))
            };
            let withdrawals = async {
                let mut metrics = Vec::new();
                let mut withdrawals = BTreeMap::new();
                for object in self.catalog.daily_objects(
                    XatuTable::CanonicalBeaconBlockWithdrawal,
                    start_date,
                    end_date,
                )? {
                    metrics.push(
                        read_projected(
                            Arc::clone(&store),
                            &object,
                            WITHDRAWAL_COLUMNS,
                            &open,
                            batch_rows,
                            &cancellation,
                            |batch| parse_withdrawals(batch, &slots, &mut withdrawals),
                        )
                        .await?,
                    );
                }
                Ok::<_, XatuError>((metrics, withdrawals))
            };
            let (
                (transaction_metrics, beacon_transactions, transaction_sizes),
                (withdrawal_metrics, withdrawals),
            ) = futures::try_join!(transactions, withdrawals)?;
            metrics.extend(transaction_metrics);
            metrics.extend(withdrawal_metrics);
            Ok::<_, XatuError>((
                metrics,
                execution_blocks,
                beacon_blocks,
                beacon_transactions,
                transaction_sizes,
                withdrawals,
            ))
        };
        let execution = async {
            let mut metrics = Vec::new();
            let mut execution_transactions = BTreeMap::new();
            for object in self
                .catalog
                .execution_objects(XatuTable::CanonicalExecutionTransaction, range)?
            {
                metrics.push(
                    read_projected(
                        Arc::clone(&store),
                        &object,
                        EXECUTION_TRANSACTION_COLUMNS,
                        &open,
                        batch_rows,
                        &cancellation,
                        |batch| {
                            parse_execution_transactions(batch, range, &mut execution_transactions)
                        },
                    )
                    .await?,
                );
            }
            Ok::<_, XatuError>((metrics, execution_transactions))
        };
        // The execution blocks name the days of the beacon tables, and the
        // beacon blocks the slots the other two keep; the execution
        // transactions need neither.
        let (
            (
                mut metrics,
                execution_blocks,
                beacon_blocks,
                beacon_transactions,
                transaction_sizes,
                withdrawals,
            ),
            (execution_metrics, execution_transactions),
        ) = futures::try_join!(beacon, execution)?;
        metrics.extend(execution_metrics);
        let provenance = metrics
            .iter()
            .map(|metric| metric.provenance(range))
            .collect::<Result<Vec<_>, _>>()?;
        let frames = normalize_frames(NormalizationInputs {
            range,
            execution_blocks: &execution_blocks,
            beacon_blocks: &beacon_blocks,
            beacon_transactions,
            transaction_sizes: &transaction_sizes,
            withdrawals: &withdrawals,
            execution_transactions: &execution_transactions,
            provenance: &provenance,
        })?;
        let frame_count = u64::try_from(frames.len()).unwrap_or(u64::MAX);
        if frame_count > budget.max_frames {
            return Err(XatuError::Budget {
                resource: "frames",
                actual: frame_count,
                limit: budget.max_frames,
            });
        }
        for frame in &frames {
            let bytes = frame.estimated_heap_bytes();
            if bytes > budget.max_frame_bytes {
                return Err(XatuError::Budget {
                    resource: "frame_bytes",
                    actual: bytes,
                    limit: budget.max_frame_bytes,
                });
            }
        }

        let blob_transactions = frames
            .iter()
            .map(|frame| {
                frame
                    .transactions
                    .as_present()
                    .map_or(0_u64, |transactions| {
                        u64::try_from(transactions.len()).unwrap_or(u64::MAX)
                    })
            })
            .sum();
        let summary = ProjectionMetrics {
            object_bytes: metrics.iter().map(|metric| metric.object_bytes).sum(),
            projected_compressed_bytes: metrics
                .iter()
                .map(|metric| metric.projected_compressed_bytes)
                .sum(),
            logical_range_requests: metrics
                .iter()
                .map(|metric| metric.logical_range_requests)
                .sum(),
            fetched_bytes: metrics.iter().map(|metric| metric.fetched_bytes).sum(),
            rows_scanned: metrics.iter().map(|metric| metric.rows_scanned).sum(),
            rows_selected: metrics.iter().map(|metric| metric.rows_selected).sum(),
            frames: frame_count,
            blob_transactions,
            elapsed_ms: elapsed_ms(started),
            objects: metrics,
        };
        Ok(BlobsProjection {
            range,
            frames,
            metrics: summary,
        })
    }

    /// Project a capability-specific header, transaction, or log view.
    ///
    /// The execution block table supplies exact block timestamps used to
    /// resolve daily beacon partitions. The beacon table supplies canonical
    /// execution parent hashes, which the execution-only public tables omit.
    #[allow(clippy::too_many_arguments, clippy::too_many_lines)]
    pub(crate) async fn project_generic(
        &self,
        range: BlockRange,
        kind: GenericProjectionKind,
        filters: &FilterSet,
        log_fields: LogFieldSet,
        groups: CapabilitySet,
        budget: SourceBudget,
        batch_rows: usize,
        cancellation: CancellationToken,
    ) -> Result<BlobsProjection, XatuError> {
        budget
            .validate()
            .map_err(|error| XatuError::Data(error.to_string()))?;
        if batch_rows == 0 {
            return Err(XatuError::Data(
                "Parquet batch rows must be greater than zero".to_owned(),
            ));
        }
        let started = Instant::now();
        let open = OpenBudget::new(budget);
        let store = self.catalog.store();
        let headers = async {
            let mut metrics = Vec::new();
            let mut execution_blocks = BTreeMap::new();
            for object in self
                .catalog
                .execution_objects(XatuTable::CanonicalExecutionBlock, range)?
            {
                metrics.push(
                    read_projected(
                        Arc::clone(&store),
                        &object,
                        GENERIC_EXECUTION_BLOCK_COLUMNS,
                        &open,
                        batch_rows,
                        &cancellation,
                        |batch| parse_generic_execution_blocks(batch, range, &mut execution_blocks),
                    )
                    .await?,
                );
            }
            let first = execution_blocks
                .values()
                .next()
                .ok_or_else(|| XatuError::Data("execution range returned no blocks".to_owned()))?;
            let last = execution_blocks
                .values()
                .next_back()
                .ok_or_else(|| XatuError::Data("execution range returned no blocks".to_owned()))?;
            let start_date = XatuDate::from_unix_seconds(first.timestamp)?;
            let end_date = XatuDate::from_unix_seconds(last.timestamp)?;

            let beacon_columns = generic_beacon_block_columns(groups);
            let mut beacon_blocks = BTreeMap::new();
            for object in
                self.catalog
                    .daily_objects(XatuTable::CanonicalBeaconBlock, start_date, end_date)?
            {
                metrics.push(
                    read_projected(
                        Arc::clone(&store),
                        &object,
                        &beacon_columns,
                        &open,
                        batch_rows,
                        &cancellation,
                        |batch| parse_generic_beacon_blocks(batch, range, &mut beacon_blocks),
                    )
                    .await?,
                );
            }
            let withdrawals = if groups.contains(Capability::Withdrawals) {
                let slots = beacon_blocks
                    .values()
                    .filter_map(|block| block.slot)
                    .collect::<BTreeSet<_>>();
                let mut withdrawals = BTreeMap::new();
                for object in self.catalog.daily_objects(
                    XatuTable::CanonicalBeaconBlockWithdrawal,
                    start_date,
                    end_date,
                )? {
                    metrics.push(
                        read_projected(
                            Arc::clone(&store),
                            &object,
                            WITHDRAWAL_COLUMNS,
                            &open,
                            batch_rows,
                            &cancellation,
                            |batch| parse_withdrawals(batch, &slots, &mut withdrawals),
                        )
                        .await?,
                    );
                }
                Some(withdrawals)
            } else {
                None
            };
            Ok::<_, XatuError>((metrics, execution_blocks, beacon_blocks, withdrawals))
        };

        let columns = TransactionColumns::for_groups(groups, filters);
        let body = async {
            let mut metrics = Vec::new();
            let mut row_indices = BTreeMap::<u64, Vec<u32>>::new();
            let mut transactions = BTreeMap::<u64, Vec<TransactionEnvelope>>::new();
            let mut receipts = BTreeMap::<u64, Vec<ReceiptEnvelope>>::new();
            let mut logs = BTreeMap::<u64, Vec<Log>>::new();
            match kind {
                GenericProjectionKind::Headers => {}
                GenericProjectionKind::Transactions => {
                    let names = columns.names();
                    for object in self
                        .catalog
                        .execution_objects(XatuTable::CanonicalExecutionTransaction, range)?
                    {
                        metrics.push(
                            read_projected(
                                Arc::clone(&store),
                                &object,
                                &names,
                                &open,
                                batch_rows,
                                &cancellation,
                                |batch| {
                                    parse_generic_transactions(
                                        batch,
                                        range,
                                        filters,
                                        columns,
                                        &mut row_indices,
                                        &mut transactions,
                                        &mut receipts,
                                    )
                                },
                            )
                            .await?,
                        );
                    }
                }
                GenericProjectionKind::Logs => {
                    let columns = generic_log_columns(log_fields, filters);
                    for object in self
                        .catalog
                        .execution_objects(XatuTable::CanonicalExecutionLogs, range)?
                    {
                        metrics.push(
                            read_projected(
                                Arc::clone(&store),
                                &object,
                                &columns,
                                &open,
                                batch_rows,
                                &cancellation,
                                |batch| {
                                    parse_generic_logs(
                                        batch,
                                        range,
                                        filters,
                                        log_fields,
                                        &mut row_indices,
                                        &mut logs,
                                    )
                                },
                            )
                            .await?,
                        );
                    }
                }
            }
            Ok::<_, XatuError>((metrics, row_indices, transactions, receipts, logs))
        };
        // The execution blocks name the days of the beacon blocks; the
        // transaction or log table needs neither.
        let (
            (mut metrics, execution_blocks, beacon_blocks, withdrawals),
            (body_metrics, row_indices, transactions, receipts, logs),
        ) = futures::try_join!(headers, body)?;
        metrics.extend(body_metrics);
        let provenance = metrics
            .iter()
            .map(|metric| metric.provenance(range))
            .collect::<Result<Vec<_>, _>>()?;
        let frames = normalize_generic_frames(GenericNormalizationInputs {
            range,
            kind,
            include_header: groups.contains(Capability::Header),
            filters,
            execution_blocks: &execution_blocks,
            beacon_blocks: &beacon_blocks,
            row_indices,
            transactions,
            receipts: (kind == GenericProjectionKind::Transactions && columns.outcome)
                .then_some(receipts),
            logs,
            withdrawals,
            provenance: &provenance,
        })?;
        validate_frame_budget(&frames, budget)?;
        let frame_count = u64::try_from(frames.len()).unwrap_or(u64::MAX);
        Ok(BlobsProjection {
            range,
            metrics: ProjectionMetrics {
                object_bytes: metrics.iter().map(|metric| metric.object_bytes).sum(),
                projected_compressed_bytes: metrics
                    .iter()
                    .map(|metric| metric.projected_compressed_bytes)
                    .sum(),
                logical_range_requests: metrics
                    .iter()
                    .map(|metric| metric.logical_range_requests)
                    .sum(),
                fetched_bytes: metrics.iter().map(|metric| metric.fetched_bytes).sum(),
                rows_scanned: metrics.iter().map(|metric| metric.rows_scanned).sum(),
                rows_selected: metrics.iter().map(|metric| metric.rows_selected).sum(),
                frames: frame_count,
                blob_transactions: 0,
                elapsed_ms: elapsed_ms(started),
                objects: metrics,
            },
            frames,
        })
    }
}

impl ProjectionObjectMetrics {
    fn provenance(&self, range: BlockRange) -> Result<Provenance, XatuError> {
        Ok(Provenance {
            source_id: SourceId::new("xatu-public")
                .map_err(|error| XatuError::Data(error.to_string()))?,
            source_kind: SourceKind::PublicDataset,
            trust: TrustModel::TrustedDataset,
            range: Some(range),
            object: Some(ObjectIdentity {
                locator: self.locator.clone(),
                version: self.e_tag.clone(),
                checksum: None,
                schema: Some(format!("xatu.{}.v1", self.table.name())),
            }),
            observed_at_unix_ms: now_unix_ms(),
            projection: self.selected_columns.clone(),
        })
    }
}

/// The budget one source open shares among the objects it reads at once:
/// the bytes it may request, its requests in flight, and the row group bytes
/// its readers hold.
struct OpenBudget {
    budget: SourceBudget,
    input: Arc<InputBudget>,
    requests: Arc<Semaphore>,
    /// Held row group bytes, in KiB rounded up.
    resident: Semaphore,
    resident_kib: u32,
}

impl OpenBudget {
    fn new(budget: SourceBudget) -> Self {
        let resident_kib = kib(budget.max_resident_bytes);
        Self {
            budget,
            input: InputBudget::new(budget.max_input_bytes),
            requests: Arc::new(Semaphore::new(budget.max_in_flight_requests.max(1))),
            resident: Semaphore::new(resident_kib as usize),
            resident_kib,
        }
    }
}

fn kib(bytes: u64) -> u32 {
    u32::try_from(bytes.div_ceil(1_024)).unwrap_or(u32::MAX)
}

/// Stream `columns` of `object` into `consume`. Every byte requested from
/// the store, footer and merged gaps included, is charged before it is
/// requested to the open's input budget.
#[allow(clippy::too_many_lines)]
async fn read_projected(
    store: Arc<dyn ObjectStore>,
    object: &CatalogObject,
    columns: &[&str],
    open: &OpenBudget,
    batch_rows: usize,
    cancellation: &CancellationToken,
    mut consume: impl FnMut(&RecordBatch) -> Result<u64, XatuError>,
) -> Result<ProjectionObjectMetrics, XatuError> {
    let budget = open.budget;
    if cancellation.is_cancelled() {
        return Err(XatuError::Cancelled);
    }
    let started = Instant::now();
    let location = ObjectPath::parse(&object.location)
        .map_err(|error| XatuError::ObjectStore(error.to_string()))?;
    // Xatu answers 404 Not Found for an object it has not published yet.
    let not_published = || XatuError::NotPublished {
        location: object.location.clone(),
    };
    let head = store.head(&location).await.map_err(|error| match error {
        object_store::Error::NotFound { .. } => not_published(),
        error => XatuError::ObjectStore(error.to_string()),
    })?;
    // Every read is conditioned on this version, so an object rewritten
    // mid-read fails instead of mixing two versions.
    if let Some(detail) = pinning_problem(head.e_tag.as_deref()) {
        return Err(XatuError::Unpinned {
            location: object.location.clone(),
            detail,
        });
    }
    let input = &open.input;
    let parquet_error = |error: ParquetError| match input.refused() {
        Some(actual) => XatuError::Budget {
            resource: "input_bytes",
            actual,
            limit: budget.max_input_bytes,
        },
        // The object was removed after its HEAD.
        None if is_not_found(&error) => not_published(),
        None => XatuError::Parquet(error.to_string()),
    };
    let (reader, reader_metrics) = ObjectStoreReader::new(
        Arc::clone(&store),
        &head,
        Arc::clone(&open.requests),
        Arc::clone(input),
    );
    let builder = ParquetRecordBatchStreamBuilder::new(reader)
        .await
        .map_err(parquet_error)?;
    let schema = builder.metadata().file_metadata().schema_descr();
    let root_indices = selected_root_indices(schema, columns)?;
    validate_column_types(object.table, builder.schema(), columns)?;
    let (projected_compressed_bytes, largest_row_group) =
        projected_compressed_bytes(builder.metadata(), &root_indices);
    // Refuse the object before any column is requested when the selected
    // column chunks alone exceed what the budget has left.
    let needed = input.used().saturating_add(projected_compressed_bytes);
    if needed > budget.max_input_bytes {
        return Err(XatuError::Budget {
            resource: "input_bytes",
            actual: needed,
            limit: budget.max_input_bytes,
        });
    }
    // The reader fetches, and holds, one row group's selected columns at a
    // time, beside those the open's other readers hold.
    if largest_row_group > budget.max_resident_bytes {
        return Err(XatuError::Budget {
            resource: "resident_bytes",
            actual: largest_row_group,
            limit: budget.max_resident_bytes,
        });
    }
    let _held = tokio::select! {
        () = cancellation.cancelled() => return Err(XatuError::Cancelled),
        permits = open
            .resident
            .acquire_many(kib(largest_row_group).min(open.resident_kib)) => permits
            .map_err(|error| XatuError::Data(error.to_string()))?,
    };
    let projection = ProjectionMask::roots(schema, root_indices);
    let mut stream = builder
        .with_batch_size(batch_rows)
        .with_projection(projection)
        .build()
        .map_err(parquet_error)?;
    let mut rows_scanned = 0_u64;
    let mut rows_selected = 0_u64;
    let mut batches = 0_u64;
    let mut peak_batch_memory_bytes = 0_u64;
    loop {
        let next = tokio::select! {
            () = cancellation.cancelled() => return Err(XatuError::Cancelled),
            next = stream.next() => next,
        };
        let Some(batch) = next else {
            break;
        };
        let batch = batch.map_err(parquet_error)?;
        rows_scanned =
            rows_scanned.saturating_add(u64::try_from(batch.num_rows()).unwrap_or(u64::MAX));
        rows_selected = rows_selected.saturating_add(consume(&batch)?);
        batches = batches.saturating_add(1);
        peak_batch_memory_bytes = peak_batch_memory_bytes
            .max(u64::try_from(batch.get_array_memory_size()).unwrap_or(u64::MAX));
    }

    let reader_metrics = reader_metrics.snapshot();
    Ok(ProjectionObjectMetrics {
        table: object.table,
        partition: object.partition.clone(),
        locator: object.url.to_string(),
        e_tag: head.e_tag,
        object_bytes: head.size,
        projected_compressed_bytes,
        logical_range_requests: reader_metrics.logical_range_requests,
        fetched_bytes: reader_metrics.requested_bytes,
        selected_columns: columns.iter().map(|column| (*column).to_owned()).collect(),
        rows_scanned,
        rows_selected,
        batches,
        peak_batch_memory_bytes,
        elapsed_ms: elapsed_ms(started),
    })
}

/// Whether a Parquet read failed on the object store's 404 Not Found.
fn is_not_found(error: &ParquetError) -> bool {
    matches!(
        error,
        ParquetError::External(source)
            if matches!(
                source.downcast_ref::<object_store::Error>(),
                Some(object_store::Error::NotFound { .. })
            )
    )
}

fn selected_root_indices(
    schema: &parquet::schema::types::SchemaDescriptor,
    columns: &[&str],
) -> Result<Vec<usize>, XatuError> {
    let fields = schema.root_schema().get_fields();
    columns
        .iter()
        .map(|name| {
            fields
                .iter()
                .position(|field| field.name() == *name)
                .ok_or_else(|| XatuError::Data(format!("projected column {name:?} is missing")))
        })
        .collect()
}

/// The selected columns' compressed bytes across all row groups, and in the
/// largest row group.
fn projected_compressed_bytes(metadata: &ParquetMetaData, root_indices: &[usize]) -> (u64, u64) {
    let roots = root_indices.iter().copied().collect::<BTreeSet<_>>();
    let schema = metadata.file_metadata().schema_descr();
    metadata
        .row_groups()
        .iter()
        .map(|group| {
            group
                .columns()
                .iter()
                .enumerate()
                .filter(|(leaf, _)| roots.contains(&schema.get_column_root_idx(*leaf)))
                .map(|(_, column)| u64::try_from(column.compressed_size()).unwrap_or(0))
                .fold(0_u64, u64::saturating_add)
        })
        .fold((0, 0), |(total, largest), group| {
            (total.saturating_add(group), largest.max(group))
        })
}

#[derive(Clone, Debug)]
struct ExecutionBlockRow {
    number: u64,
    hash: BlockHash,
    timestamp: u64,
    gas_used: u64,
    extra_data: Vec<u8>,
    base_fee_per_gas: u64,
}

#[derive(Clone, Debug)]
struct BeaconBlockRow {
    slot: u64,
    number: u64,
    hash: BlockHash,
    parent_hash: BlockHash,
    timestamp: u64,
    consensus_size_bytes: u64,
    fork: ExecutionBlockFork,
    fee_recipient: Address,
    base_fee_per_gas: Quantity,
    blob_gas_used: u64,
    excess_blob_gas: u64,
    gas_limit: u64,
    gas_used: u64,
    transaction_count: u32,
    transactions_total_bytes: u64,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum ExecutionBlockFork {
    Cancun,
    Prague,
}

#[derive(Clone, Debug)]
struct BeaconTransactionRow {
    slot: u64,
    index: u32,
    hash: TransactionHash,
    from: Address,
    to: Option<Address>,
    gas_limit: u64,
    size_bytes: u32,
    blob_gas: u64,
    max_fee_per_blob_gas: Quantity,
    blob_hashes: Vec<BlockHash>,
}

#[derive(Clone, Debug)]
struct ExecutionTransactionRow {
    block_number: u64,
    index: u32,
    hash: TransactionHash,
    nonce: u64,
    value: Quantity,
    gas_used: u64,
    gas_price: Quantity,
    success: bool,
}

#[derive(Clone, Copy, Debug)]
struct TransactionSizeRow {
    transaction_type: u8,
    size_bytes: u32,
}

#[derive(Clone, Debug)]
struct GenericExecutionBlockRow {
    hash: BlockHash,
    timestamp: u64,
}

#[derive(Clone, Debug)]
struct GenericBeaconBlockRow {
    /// Read only for withdrawals, which name their block by slot.
    slot: Option<u64>,
    hash: BlockHash,
    parent_hash: BlockHash,
    timestamp: u64,
    transaction_count: u32,
    fee_recipient: Address,
    gas_limit: u64,
    gas_used: u64,
    base_fee_per_gas: Quantity,
    blob_gas_used: Option<u64>,
    excess_blob_gas: Option<u64>,
}

fn parse_generic_execution_blocks(
    batch: &RecordBatch,
    range: BlockRange,
    output: &mut BTreeMap<u64, GenericExecutionBlockRow>,
) -> Result<u64, XatuError> {
    let mut selected = 0_u64;
    for row in 0..batch.num_rows() {
        let number = required_u64(batch, "block_number", row)?;
        if !range.contains(BlockNumber(number)) {
            continue;
        }
        let timestamp_ms = required_i64(batch, "block_date_time", row)?;
        let timestamp = u64::try_from(timestamp_ms)
            .map_err(|_| XatuError::Data("negative block timestamp".to_owned()))?
            / 1_000;
        insert_unique(
            output,
            number,
            GenericExecutionBlockRow {
                hash: required_hash(batch, "block_hash", row)?,
                timestamp,
            },
            "generic execution block",
        )?;
        selected = selected.saturating_add(1);
    }
    Ok(selected)
}

fn parse_generic_beacon_blocks(
    batch: &RecordBatch,
    range: BlockRange,
    output: &mut BTreeMap<u64, GenericBeaconBlockRow>,
) -> Result<u64, XatuError> {
    let mut selected = 0_u64;
    for row in 0..batch.num_rows() {
        check_projected_fork(batch, row)?;
        let Some(number) = optional_u64(batch, "execution_payload_block_number", row)? else {
            continue;
        };
        if !range.contains(BlockNumber(number)) {
            continue;
        }
        insert_unique(
            output,
            number,
            GenericBeaconBlockRow {
                slot: batch
                    .column_by_name("slot")
                    .map(|_| required_u64(batch, "slot", row))
                    .transpose()?,
                hash: required_hash(batch, "execution_payload_block_hash", row)?,
                parent_hash: required_hash(batch, "execution_payload_parent_hash", row)?,
                timestamp: required_u64(batch, "slot_start_date_time", row)?,
                transaction_count: required_u32(
                    batch,
                    "execution_payload_transactions_count",
                    row,
                )?,
                fee_recipient: required_address(batch, "execution_payload_fee_recipient", row)?,
                gas_limit: required_u64(batch, "execution_payload_gas_limit", row)?,
                gas_used: required_u64(batch, "execution_payload_gas_used", row)?,
                base_fee_per_gas: required_quantity_le(
                    batch,
                    "execution_payload_base_fee_per_gas",
                    row,
                )?,
                // Before Mainnet Dencun these columns use zero defaults,
                // but the execution header has no blob fields.
                blob_gas_used: (required_u64(batch, "slot_start_date_time", row)? >= 1_710_338_135)
                    .then(|| optional_u64(batch, "execution_payload_blob_gas_used", row))
                    .transpose()?
                    .flatten(),
                excess_blob_gas: (required_u64(batch, "slot_start_date_time", row)?
                    >= 1_710_338_135)
                    .then(|| optional_u64(batch, "execution_payload_excess_blob_gas", row))
                    .transpose()?
                    .flatten(),
            },
            "generic beacon block",
        )?;
        selected = selected.saturating_add(1);
    }
    Ok(selected)
}

fn parse_generic_transactions(
    batch: &RecordBatch,
    range: BlockRange,
    filters: &FilterSet,
    columns: TransactionColumns,
    row_indices: &mut BTreeMap<u64, Vec<u32>>,
    output: &mut BTreeMap<u64, Vec<TransactionEnvelope>>,
    receipts: &mut BTreeMap<u64, Vec<ReceiptEnvelope>>,
) -> Result<u64, XatuError> {
    let scope = filters.effective_scope();
    let mut selected = 0_u64;
    for row in 0..batch.num_rows() {
        let block_number = required_u64(batch, "block_number", row)?;
        if !range.contains(BlockNumber(block_number)) {
            continue;
        }
        // Every row counts towards its block's completeness, matched or not.
        let index = required_u32(batch, "transaction_index", row)?;
        row_indices.entry(block_number).or_default().push(index);
        let transaction_type = required_u8(batch, "transaction_type", row)?;
        let hash = required_transaction_hash(batch, "transaction_hash", row)?;
        let to = optional_address(batch, "to_address", row)?;
        if !scope.matches_transaction(transaction_type, to.as_ref(), || hash) {
            continue;
        }
        let from = columns
            .senders
            .then(|| required_address(batch, "from_address", row))
            .transpose()?;
        if !scope.matches_sender(from.as_ref()) {
            continue;
        }
        // Xatu stores empty calldata as null: a 2026-10-13 probe of two
        // partitions found every 21,000-gas transaction with a null input and
        // no empty one.
        let input = columns
            .calldata
            .then(|| optional_variable_bytes(batch, "input", row))
            .transpose()?
            .map(Option::unwrap_or_default);
        if columns.outcome {
            receipts
                .entry(block_number)
                .or_default()
                .push(ReceiptEnvelope {
                    transaction_hash: hash,
                    transaction_type,
                    transaction_index: index,
                    encoded: None,
                    success: Some(required_bool(batch, "success", row)?),
                    gas_used: Some(required_u64(batch, "gas_used", row)?),
                    effective_gas_price: Some(required_quantity_compatible(
                        batch,
                        "gas_price",
                        row,
                    )?),
                    blob_gas_used: None,
                    blob_gas_price: None,
                    logs: Vec::new(),
                });
        }
        output
            .entry(block_number)
            .or_default()
            .push(TransactionEnvelope {
                hash,
                transaction_type,
                index,
                encoded: None,
                from,
                to,
                nonce: Some(required_u64(batch, "nonce", row)?),
                gas_limit: Some(required_u64(batch, "gas_limit", row)?),
                value: Some(required_quantity_compatible(batch, "value", row)?),
                input,
                max_fee_per_gas: None,
                max_priority_fee_per_gas: None,
                max_fee_per_blob_gas: None,
                blob_versioned_hashes: Vec::new(),
                size_bytes: None,
            });
        selected = selected.saturating_add(1);
    }
    Ok(selected)
}

fn parse_generic_logs(
    batch: &RecordBatch,
    range: BlockRange,
    filters: &FilterSet,
    log_fields: LogFieldSet,
    row_indices: &mut BTreeMap<u64, Vec<u32>>,
    output: &mut BTreeMap<u64, Vec<Log>>,
) -> Result<u64, XatuError> {
    // The planner admits no other transaction predicate for logs, whose table
    // names their transaction only by hash.
    let scope = filters.effective_scope();
    let mut selected = 0_u64;
    for row in 0..batch.num_rows() {
        let block_number = required_u64(batch, "block_number", row)?;
        if !range.contains(BlockNumber(block_number)) {
            continue;
        }
        // Every row counts towards its block's completeness, matched or not.
        let log_index = required_u32(batch, "log_index", row)?;
        row_indices.entry(block_number).or_default().push(log_index);
        let address = required_address(batch, "address", row)?;
        if !scope.matches_log_address(&address) {
            continue;
        }
        let transaction_hash = if log_fields.contains(LogField::TransactionHash)
            || !scope.transaction_hashes.is_empty()
        {
            Some(required_transaction_hash(batch, "transaction_hash", row)?)
        } else {
            None
        };
        if transaction_hash.is_some_and(|hash| !scope.matches_transaction_hash(&hash)) {
            continue;
        }
        // A log carries zero to four topics; `LOG0` has none.
        let mut topics = Vec::with_capacity(4);
        let mut absent = None;
        for name in ["topic0", "topic1", "topic2", "topic3"] {
            match (optional_topic(batch, name, row)?, absent) {
                (Some(topic), None) => topics.push(topic),
                (Some(_), Some(missing)) => {
                    return Err(XatuError::Data(format!(
                        "{name} follows the absent {missing} at row {row}"
                    )));
                }
                (None, _) => absent = absent.or(Some(name)),
            }
        }
        if !scope.matches_log(&address, &topics) {
            continue;
        }
        output.entry(block_number).or_default().push(Log {
            address,
            topics,
            data: optional_variable_bytes(batch, "data", row)?.unwrap_or_default(),
            transaction_hash,
            transaction_index: required_u32(batch, "transaction_index", row)?,
            log_index,
        });
        selected = selected.saturating_add(1);
    }
    Ok(selected)
}

struct GenericNormalizationInputs<'a> {
    range: BlockRange,
    kind: GenericProjectionKind,
    include_header: bool,
    filters: &'a FilterSet,
    execution_blocks: &'a BTreeMap<u64, GenericExecutionBlockRow>,
    beacon_blocks: &'a BTreeMap<u64, GenericBeaconBlockRow>,
    /// The transaction or log index of every row read for each block, before
    /// any filter applied: the proof that a selection saw the whole block.
    row_indices: BTreeMap<u64, Vec<u32>>,
    transactions: BTreeMap<u64, Vec<TransactionEnvelope>>,
    /// Receipt outcomes of the projected transactions, when requested.
    receipts: Option<BTreeMap<u64, Vec<ReceiptEnvelope>>>,
    logs: BTreeMap<u64, Vec<Log>>,
    /// The withdrawal rows of the chunk's slots and of the nearest slots
    /// around it, when requested.
    withdrawals: Option<BTreeMap<u64, Vec<Withdrawal>>>,
    provenance: &'a [Provenance],
}

#[allow(clippy::too_many_lines)]
fn normalize_generic_frames(
    mut inputs: GenericNormalizationInputs<'_>,
) -> Result<Vec<BlockFrame>, XatuError> {
    let expected = usize::try_from(inputs.range.len())
        .map_err(|_| XatuError::Data("range is too large".to_owned()))?;
    if inputs.execution_blocks.len() != expected {
        return Err(XatuError::IncompleteRange {
            table: XatuTable::CanonicalExecutionBlock,
            range: inputs.range,
            expected,
            actual: inputs.execution_blocks.len(),
        });
    }
    if inputs.beacon_blocks.len() != expected {
        return Err(XatuError::IncompleteRange {
            table: XatuTable::CanonicalBeaconBlock,
            range: inputs.range,
            expected,
            actual: inputs.beacon_blocks.len(),
        });
    }
    if let Some(withdrawals) = &inputs.withdrawals {
        let slots = inputs
            .beacon_blocks
            .values()
            .map(|block| block.slot)
            .collect::<Option<Vec<_>>>()
            .ok_or_else(|| {
                XatuError::Data("beacon blocks lack the slots their withdrawals need".to_owned())
            })?;
        validate_withdrawal_coverage(inputs.range, &slots, withdrawals)?;
    }
    let effective = inputs.filters.effective_scope();
    let mut frames = Vec::with_capacity(expected);
    let mut hole = None;
    for number in inputs.range.iter() {
        let execution = inputs
            .execution_blocks
            .get(&number.0)
            .ok_or_else(|| XatuError::Data(format!("missing execution block {number}")))?;
        let beacon = inputs
            .beacon_blocks
            .get(&number.0)
            .ok_or_else(|| XatuError::Data(format!("missing beacon block {number}")))?;
        if execution.hash != beacon.hash || execution.timestamp != beacon.timestamp {
            return Err(XatuError::Data(format!(
                "execution/beacon block disagreement at {number}"
            )));
        }
        // Rows are claimed for their own block instead of the request's block
        // range, which Xatu does not apply.
        let mut scope = effective.clone();
        scope.block_range = Some(BlockRange::single(number));
        let header = if inputs.include_header {
            Material::Filtered {
                value: HeaderEnvelope {
                    rlp: None,
                    transactions_root: None,
                    receipts_root: None,
                    withdrawals_root: None,
                    fee_recipient: Some(beacon.fee_recipient),
                    gas_limit: Some(beacon.gas_limit),
                    gas_used: Some(beacon.gas_used),
                    base_fee_per_gas: Some(beacon.base_fee_per_gas),
                    blob_gas_used: beacon.blob_gas_used,
                    excess_blob_gas: beacon.excess_blob_gas,
                    size_bytes: None,
                    transaction_count: Some(beacon.transaction_count),
                    consensus_size_bytes: None,
                },
                scope: FilterScope {
                    block_range: Some(BlockRange::single(number)),
                    ..FilterScope::default()
                },
                completeness: Completeness::DatasetDeclared,
            }
        } else {
            Material::Missing(MissingReason::NotRequested)
        };
        let (transactions, receipts, logs) = match inputs.kind {
            GenericProjectionKind::Headers => (
                Material::Missing(MissingReason::NotRequested),
                Material::Missing(MissingReason::NotRequested),
                Material::Missing(MissingReason::NotRequested),
            ),
            GenericProjectionKind::Transactions => {
                if let Err(error) = validate_row_indices(
                    XatuTable::CanonicalExecutionTransaction,
                    number,
                    inputs.row_indices.remove(&number.0).unwrap_or_default(),
                    Some(beacon.transaction_count),
                ) {
                    hole = Some(extend_hole(hole, error)?);
                    continue;
                }
                // Each selected transaction is one of those rows.
                let mut values = inputs.transactions.remove(&number.0).unwrap_or_default();
                values.sort_by_key(|transaction| transaction.index);
                // Each outcome comes from its transaction's own row.
                let receipts = match inputs.receipts.as_mut() {
                    Some(receipts) => {
                        let mut outcomes = receipts.remove(&number.0).unwrap_or_default();
                        outcomes.sort_by_key(|receipt| receipt.transaction_index);
                        Material::Filtered {
                            value: outcomes,
                            scope: scope.clone(),
                            completeness: Completeness::DatasetDeclared,
                        }
                    }
                    None => Material::Missing(MissingReason::NotRequested),
                };
                // Receipts imply logs, but outcome rows carry none. Partial
                // logs keep the receipts from satisfying a log requirement.
                let logs = if receipts.is_present() {
                    Material::Filtered {
                        value: Vec::new(),
                        scope: scope.clone(),
                        completeness: Completeness::Partial,
                    }
                } else {
                    Material::Missing(MissingReason::NotRequested)
                };
                (
                    Material::Filtered {
                        value: values,
                        scope,
                        completeness: Completeness::DatasetDeclared,
                    },
                    receipts,
                    logs,
                )
            }
            GenericProjectionKind::Logs => {
                let indices = inputs.row_indices.remove(&number.0).unwrap_or_default();
                let complete = if indices.is_empty()
                    && beacon.transaction_count >= LOGLESS_BLOCK_TRANSACTIONS
                {
                    Err(XatuError::IncompleteLogs {
                        range: BlockRange::single(number),
                        detail: format!(
                            "block {number} holds {} transactions but no log row",
                            beacon.transaction_count
                        ),
                    })
                } else {
                    validate_row_indices(XatuTable::CanonicalExecutionLogs, number, indices, None)
                };
                if let Err(error) = complete {
                    hole = Some(extend_hole(hole, error)?);
                    continue;
                }
                let mut values = inputs.logs.remove(&number.0).unwrap_or_default();
                values.sort_by_key(|log| log.log_index);
                (
                    Material::Missing(MissingReason::NotRequested),
                    Material::Missing(MissingReason::NotRequested),
                    Material::Filtered {
                        value: values,
                        scope,
                        completeness: Completeness::DatasetDeclared,
                    },
                )
            }
        };
        frames.push(BlockFrame {
            chain_id: ChainId(1),
            block: BlockRef {
                number,
                hash: beacon.hash,
                parent_hash: beacon.parent_hash,
                timestamp: beacon.timestamp,
            },
            finality: Finality::Finalized,
            header,
            transactions,
            receipts,
            logs,
            withdrawals: match inputs.withdrawals.as_mut() {
                Some(withdrawals) => {
                    let mut values = beacon
                        .slot
                        .and_then(|slot| withdrawals.remove(&slot))
                        .unwrap_or_default();
                    values.sort_by_key(|withdrawal| withdrawal.index);
                    Material::Filtered {
                        value: values,
                        scope: FilterScope {
                            block_range: Some(BlockRange::single(number)),
                            ..FilterScope::default()
                        },
                        completeness: Completeness::DatasetDeclared,
                    }
                }
                None => Material::Missing(MissingReason::NotRequested),
            },
            blob_sidecars: Material::Missing(MissingReason::NotRequested),
            traces: Material::Missing(MissingReason::Unsupported),
            state_diffs: Material::Missing(MissingReason::Unsupported),
            provenance: inputs.provenance.to_vec(),
            verification: VerificationReport::default(),
            skipped: Vec::new(),
            unlisted: 0,
        });
    }
    hole.map_or(Ok(frames), Err)
}

/// Extend `hole`, a chunk's first block that misses rows, through `next`, a
/// later one. Normalization checks every block of the chunk, so the error
/// names a whole hole and the next source serves it in one pass. Any other
/// error is returned as is.
fn extend_hole(hole: Option<XatuError>, next: XatuError) -> Result<XatuError, XatuError> {
    let (end, more_expected, more_actual) = match &next {
        XatuError::IncompleteRange {
            range,
            expected,
            actual,
            ..
        } => (range.end(), *expected, *actual),
        XatuError::IncompleteLogs { range, .. } => (range.end(), 0, 0),
        _ => return Err(next),
    };
    let through = |range: BlockRange| BlockRange::new(range.start(), end).unwrap_or(range);
    Ok(match hole {
        None => next,
        Some(XatuError::IncompleteRange {
            table,
            range,
            expected,
            actual,
        }) => XatuError::IncompleteRange {
            table,
            range: through(range),
            expected: expected.saturating_add(more_expected),
            actual: actual.saturating_add(more_actual),
        },
        Some(XatuError::IncompleteLogs { range, detail }) => XatuError::IncompleteLogs {
            range: through(range),
            detail,
        },
        Some(other) => other,
    })
}

/// Check the indices of every row a block's `table` holds, read before any
/// filter applied: each of `0..count` exactly once. Filters select from
/// complete rows only, or a missing row would pass for one they did not
/// match.
///
/// A transaction count comes from the beacon payload. Xatu publishes no log
/// count, so log indices need only run from zero without a gap: a block whose
/// last logs, or all of them, are missing still passes.
fn validate_row_indices(
    table: XatuTable,
    number: BlockNumber,
    mut indices: Vec<u32>,
    count: Option<u32>,
) -> Result<(), XatuError> {
    indices.sort_unstable();
    if indices.windows(2).any(|pair| pair[0] == pair[1]) {
        return Err(XatuError::Data(format!(
            "duplicate {table} index in block {number}"
        )));
    }
    let actual = indices.len();
    let expected = match count {
        Some(count) => {
            if indices.last().is_some_and(|index| *index >= count) {
                return Err(XatuError::Data(format!(
                    "block {number} holds {table} rows beyond its {count} payload transactions"
                )));
            }
            usize::try_from(count).unwrap_or(usize::MAX)
        }
        // Sorted without duplicates, indices from zero end at `actual - 1`.
        None => indices.last().map_or(0, |last| {
            usize::try_from(*last)
                .unwrap_or(usize::MAX)
                .saturating_add(1)
        }),
    };
    if actual != expected {
        return Err(XatuError::IncompleteRange {
            table,
            range: BlockRange::single(number),
            expected,
            actual,
        });
    }
    Ok(())
}

/// Prove a chunk's withdrawal rows complete. Withdrawal indices are global
/// and consecutive, and blocks take them in execution order, so between two
/// slots with withdrawals the indices continue exactly, and a slot between
/// them without rows had none. The nearest slots with rows outside the chunk,
/// which `withdrawals` also holds, prove its edges the same way, and a slot
/// with the most withdrawals a payload holds lacks none. Any other edge, and
/// any jump in the indices, leaves the rows unproven: they have not all been
/// exported yet.
fn validate_withdrawal_coverage(
    range: BlockRange,
    slots: &[u64],
    withdrawals: &BTreeMap<u64, Vec<Withdrawal>>,
) -> Result<(), XatuError> {
    fn indices_of(rows: &[Withdrawal]) -> impl Iterator<Item = u64> + '_ {
        rows.iter().map(|row| row.index)
    }
    let unproven = |detail: String| XatuError::IncompleteWithdrawals { range, detail };
    let (Some(&first), Some(&last)) = (slots.first(), slots.last()) else {
        return Ok(());
    };
    // The last index before the chunk, and the first after it.
    let mut previous = withdrawals
        .range(..first)
        .next_back()
        .and_then(|(_, rows)| indices_of(rows).max());
    let next = withdrawals
        .range(last.saturating_add(1)..)
        .next()
        .and_then(|(_, rows)| indices_of(rows).min());
    let mut unproven_empty = None;
    let mut last_full = false;
    for (position, &slot) in slots.iter().enumerate() {
        let mut indices = withdrawals
            .get(&slot)
            .map_or_else(Vec::new, |rows| indices_of(rows).collect::<Vec<_>>());
        if indices.len() > MAX_WITHDRAWALS_PER_PAYLOAD {
            return Err(XatuError::Data(format!(
                "slot {slot} has {} withdrawal rows; a payload holds at most {MAX_WITHDRAWALS_PER_PAYLOAD}",
                indices.len()
            )));
        }
        last_full = indices.len() == MAX_WITHDRAWALS_PER_PAYLOAD;
        indices.sort_unstable();
        let Some(&lowest) = indices.first() else {
            unproven_empty.get_or_insert(slot);
            continue;
        };
        match previous {
            Some(before) if lowest <= before => {
                return Err(XatuError::Data(format!(
                    "slot {slot} repeats or reorders withdrawal index {lowest}"
                )));
            }
            Some(before) if lowest == before.saturating_add(1) => {}
            // A full payload at the chunk's first slot lacks no rows.
            _ if position == 0 && last_full => {}
            Some(before) => {
                return Err(unproven(format!(
                    "withdrawal indices jump from {before} to {lowest} at slot {slot}"
                )));
            }
            None => {
                return Err(unproven(match unproven_empty {
                    Some(empty) => format!(
                        "slot {empty} has no withdrawal rows, and no earlier slot shows it had none"
                    ),
                    None => format!(
                        "no earlier slot shows that slot {slot} lacks no withdrawal index below {lowest}"
                    ),
                }));
            }
        }
        for pair in indices.windows(2) {
            if pair[1] == pair[0] {
                return Err(XatuError::Data(format!(
                    "slot {slot} repeats withdrawal index {}",
                    pair[1]
                )));
            }
            if pair[1] != pair[0].saturating_add(1) {
                return Err(unproven(format!(
                    "withdrawal indices jump from {} to {} at slot {slot}",
                    pair[0], pair[1]
                )));
            }
        }
        previous = indices.last().copied();
        unproven_empty = None;
    }
    match (previous, next) {
        (Some(before), Some(after)) if after <= before => Err(XatuError::Data(format!(
            "slot after the chunk repeats or reorders withdrawal index {after}"
        ))),
        (Some(before), Some(after)) if after == before.saturating_add(1) => Ok(()),
        // A full payload at the chunk's last slot lacks no rows.
        _ if last_full => Ok(()),
        _ => Err(unproven(match unproven_empty {
            Some(slot) => {
                format!("slot {slot} has no withdrawal rows, and no later slot shows it had none")
            }
            None => format!(
                "no later slot shows that slot {last} lacks no withdrawal index above {}",
                previous.unwrap_or_default()
            ),
        })),
    }
}

fn validate_frame_budget(frames: &[BlockFrame], budget: SourceBudget) -> Result<(), XatuError> {
    let frame_count = u64::try_from(frames.len()).unwrap_or(u64::MAX);
    if frame_count > budget.max_frames {
        return Err(XatuError::Budget {
            resource: "frames",
            actual: frame_count,
            limit: budget.max_frames,
        });
    }
    for frame in frames {
        let bytes = frame.estimated_heap_bytes();
        if bytes > budget.max_frame_bytes {
            return Err(XatuError::Budget {
                resource: "frame_bytes",
                actual: bytes,
                limit: budget.max_frame_bytes,
            });
        }
    }
    Ok(())
}

fn parse_execution_blocks(
    batch: &RecordBatch,
    range: BlockRange,
    output: &mut BTreeMap<u64, ExecutionBlockRow>,
) -> Result<u64, XatuError> {
    let mut selected = 0_u64;
    for row in 0..batch.num_rows() {
        let number = required_u64(batch, "block_number", row)?;
        if !range.contains(BlockNumber(number)) {
            continue;
        }
        let timestamp_ms = required_i64(batch, "block_date_time", row)?;
        let timestamp = u64::try_from(timestamp_ms)
            .map_err(|_| XatuError::Data("negative block timestamp".to_owned()))?
            / 1_000;
        let value = ExecutionBlockRow {
            number,
            hash: required_hash(batch, "block_hash", row)?,
            timestamp,
            gas_used: required_u64(batch, "gas_used", row)?,
            extra_data: decode_variable_bytes(
                binary_at(column(batch, "extra_data")?, row)?,
                &format!("extra_data at row {row}"),
            )?,
            base_fee_per_gas: required_u64(batch, "base_fee_per_gas", row)?,
        };
        insert_unique(output, number, value, "execution block")?;
        selected = selected.saturating_add(1);
    }
    Ok(selected)
}

fn parse_beacon_blocks(
    batch: &RecordBatch,
    range: BlockRange,
    output: &mut BTreeMap<u64, BeaconBlockRow>,
) -> Result<u64, XatuError> {
    let mut selected = 0_u64;
    for row in 0..batch.num_rows() {
        check_projected_fork(batch, row)?;
        let Some(number) = optional_u64(batch, "execution_payload_block_number", row)? else {
            continue;
        };
        if !range.contains(BlockNumber(number)) {
            continue;
        }
        let value = BeaconBlockRow {
            slot: required_u64(batch, "slot", row)?,
            number,
            hash: required_hash(batch, "execution_payload_block_hash", row)?,
            parent_hash: required_hash(batch, "execution_payload_parent_hash", row)?,
            timestamp: required_u64(batch, "slot_start_date_time", row)?,
            consensus_size_bytes: required_u64(batch, "block_total_bytes", row)?,
            fork: parse_execution_block_fork(required_bytes(batch, "block_version", row)?)?,
            fee_recipient: required_address(batch, "execution_payload_fee_recipient", row)?,
            base_fee_per_gas: required_quantity_le(
                batch,
                "execution_payload_base_fee_per_gas",
                row,
            )?,
            blob_gas_used: required_u64(batch, "execution_payload_blob_gas_used", row)?,
            excess_blob_gas: required_u64(batch, "execution_payload_excess_blob_gas", row)?,
            gas_limit: required_u64(batch, "execution_payload_gas_limit", row)?,
            gas_used: required_u64(batch, "execution_payload_gas_used", row)?,
            transaction_count: required_u32(batch, "execution_payload_transactions_count", row)?,
            transactions_total_bytes: required_u64(
                batch,
                "execution_payload_transactions_total_bytes",
                row,
            )?,
        };
        insert_unique(output, number, value, "beacon execution block")?;
        selected = selected.saturating_add(1);
    }
    Ok(selected)
}

fn parse_beacon_transactions(
    batch: &RecordBatch,
    slots: &BTreeSet<u64>,
    output: &mut Vec<BeaconTransactionRow>,
    sizes: &mut BTreeMap<u64, Vec<TransactionSizeRow>>,
) -> Result<u64, XatuError> {
    let mut selected = 0_u64;
    for row in 0..batch.num_rows() {
        let slot = required_u64(batch, "slot", row)?;
        if !slots.contains(&slot) {
            continue;
        }
        let transaction_type = required_u8(batch, "type", row)?;
        let size_bytes = required_u32(batch, "size", row)?;
        sizes.entry(slot).or_default().push(TransactionSizeRow {
            transaction_type,
            size_bytes,
        });
        selected = selected.saturating_add(1);
        if transaction_type != 3 {
            continue;
        }
        let blob_hashes = required_hash_list(batch, "blob_hashes", row)?;
        if blob_hashes.is_empty() {
            return Err(XatuError::Data(format!(
                "type-3 transaction at slot {slot} has no blob hashes"
            )));
        }
        output.push(BeaconTransactionRow {
            slot,
            index: required_u32(batch, "position", row)?,
            hash: required_transaction_hash(batch, "hash", row)?,
            from: required_address(batch, "from", row)?,
            to: optional_address(batch, "to", row)?,
            gas_limit: required_u64(batch, "gas", row)?,
            size_bytes,
            blob_gas: required_u64(batch, "blob_gas", row)?,
            max_fee_per_blob_gas: required_quantity_le(batch, "blob_gas_fee_cap", row)?,
            blob_hashes,
        });
    }
    Ok(selected)
}

/// Collect the withdrawal rows of `slots`, and of the nearest slot with rows
/// on either side of them, whose indices bound theirs.
fn parse_withdrawals(
    batch: &RecordBatch,
    slots: &BTreeSet<u64>,
    output: &mut BTreeMap<u64, Vec<Withdrawal>>,
) -> Result<u64, XatuError> {
    let (Some(&first), Some(&last)) = (slots.first(), slots.last()) else {
        return Ok(0);
    };
    let mut selected = 0_u64;
    for row in 0..batch.num_rows() {
        let slot = required_u64(batch, "slot", row)?;
        if slot < first {
            // Keep only the nearest earlier slot.
            if output.range(slot.saturating_add(1)..first).next().is_some() {
                continue;
            }
            if let Some(farther) = output.range(..slot).next().map(|(slot, _)| *slot) {
                output.remove(&farther);
            }
        } else if slot > last {
            // Keep only the nearest later slot.
            if output.range(last.saturating_add(1)..slot).next().is_some() {
                continue;
            }
            if let Some(farther) = output
                .range(slot.saturating_add(1)..)
                .next()
                .map(|(slot, _)| *slot)
            {
                output.remove(&farther);
            }
        } else if slots.contains(&slot) {
            selected = selected.saturating_add(1);
        } else {
            continue;
        }
        output.entry(slot).or_default().push(Withdrawal {
            index: required_u64(batch, "withdrawal_index", row)?,
            validator_index: required_u64(batch, "withdrawal_validator_index", row)?,
            address: required_address(batch, "withdrawal_address", row)?,
            amount_gwei: required_quantity_u64_le(batch, "withdrawal_amount", row)?,
        });
    }
    Ok(selected)
}

fn parse_execution_transactions(
    batch: &RecordBatch,
    range: BlockRange,
    output: &mut BTreeMap<TransactionHash, ExecutionTransactionRow>,
) -> Result<u64, XatuError> {
    let mut selected = 0_u64;
    for row in 0..batch.num_rows() {
        let block_number = required_u64(batch, "block_number", row)?;
        if !range.contains(BlockNumber(block_number))
            || required_u64(batch, "transaction_type", row)? != 3
        {
            continue;
        }
        let hash = required_transaction_hash(batch, "transaction_hash", row)?;
        let value = ExecutionTransactionRow {
            block_number,
            index: required_u32(batch, "transaction_index", row)?,
            hash,
            nonce: required_u64(batch, "nonce", row)?,
            value: required_quantity_compatible(batch, "value", row)?,
            gas_used: required_u64(batch, "gas_used", row)?,
            gas_price: required_quantity_compatible(batch, "gas_price", row)?,
            success: required_bool(batch, "success", row)?,
        };
        insert_unique(output, hash, value, "execution transaction")?;
        selected = selected.saturating_add(1);
    }
    Ok(selected)
}

struct NormalizationInputs<'a> {
    range: BlockRange,
    execution_blocks: &'a BTreeMap<u64, ExecutionBlockRow>,
    beacon_blocks: &'a BTreeMap<u64, BeaconBlockRow>,
    beacon_transactions: Vec<BeaconTransactionRow>,
    transaction_sizes: &'a BTreeMap<u64, Vec<TransactionSizeRow>>,
    withdrawals: &'a BTreeMap<u64, Vec<Withdrawal>>,
    execution_transactions: &'a BTreeMap<TransactionHash, ExecutionTransactionRow>,
    provenance: &'a [Provenance],
}

#[allow(clippy::too_many_lines)]
fn normalize_frames(inputs: NormalizationInputs<'_>) -> Result<Vec<BlockFrame>, XatuError> {
    let NormalizationInputs {
        range,
        execution_blocks,
        beacon_blocks,
        mut beacon_transactions,
        transaction_sizes,
        withdrawals,
        execution_transactions,
        provenance,
    } = inputs;
    let expected = usize::try_from(range.len())
        .map_err(|_| XatuError::Data("range is too large".to_owned()))?;
    if execution_blocks.len() != expected {
        return Err(XatuError::IncompleteRange {
            table: XatuTable::CanonicalExecutionBlock,
            range,
            expected,
            actual: execution_blocks.len(),
        });
    }
    if beacon_blocks.len() != expected {
        return Err(XatuError::IncompleteRange {
            table: XatuTable::CanonicalBeaconBlock,
            range,
            expected,
            actual: beacon_blocks.len(),
        });
    }
    // Each block's execution size depends on its withdrawals.
    let slots = beacon_blocks
        .values()
        .map(|block| block.slot)
        .collect::<Vec<_>>();
    validate_withdrawal_coverage(range, &slots, withdrawals)?;
    beacon_transactions.sort_by_key(|transaction| (transaction.slot, transaction.index));
    let mut transactions_by_slot = BTreeMap::<u64, Vec<BeaconTransactionRow>>::new();
    for transaction in beacon_transactions {
        transactions_by_slot
            .entry(transaction.slot)
            .or_default()
            .push(transaction);
    }

    let scope = FilterScope {
        block_range: Some(range),
        transaction_types: vec![3],
        ..FilterScope::default()
    };
    let mut frames = Vec::with_capacity(expected);
    let mut hole = None;
    for number in range.iter() {
        let execution = execution_blocks
            .get(&number.0)
            .ok_or_else(|| XatuError::Data(format!("missing execution block {}", number.0)))?;
        let beacon = beacon_blocks
            .get(&number.0)
            .ok_or_else(|| XatuError::Data(format!("missing beacon block {}", number.0)))?;
        validate_block_join(execution, beacon)?;
        let block_transaction_sizes = transaction_sizes
            .get(&beacon.slot)
            .map(Vec::as_slice)
            .unwrap_or_default();
        let block_withdrawals = withdrawals
            .get(&beacon.slot)
            .map(Vec::as_slice)
            .unwrap_or_default();
        let execution_size_bytes = execution_block_rlp_len(
            execution,
            beacon,
            block_transaction_sizes,
            block_withdrawals,
        )?;
        let block_transactions = transactions_by_slot
            .remove(&beacon.slot)
            .unwrap_or_default();
        // A blob the beacon payload lists without its execution row is a gap
        // in the published table, which another source may fill.
        let joined = block_transactions
            .iter()
            .filter(|transaction| execution_transactions.contains_key(&transaction.hash))
            .count();
        if joined != block_transactions.len() {
            let missing = XatuError::IncompleteRange {
                table: XatuTable::CanonicalExecutionTransaction,
                range: BlockRange::single(number),
                expected: block_transactions.len(),
                actual: joined,
            };
            hole = Some(extend_hole(hole, missing)?);
            continue;
        }
        let mut transactions = Vec::with_capacity(block_transactions.len());
        let mut receipts = Vec::with_capacity(block_transactions.len());
        for transaction in block_transactions {
            let receipt = execution_transactions
                .get(&transaction.hash)
                .ok_or_else(|| {
                    XatuError::Data(format!(
                        "missing execution transaction {} for block {}",
                        transaction.hash, number.0
                    ))
                })?;
            if receipt.block_number != number.0
                || receipt.index != transaction.index
                || receipt.hash != transaction.hash
            {
                return Err(XatuError::Data(format!(
                    "cross-table transaction disagreement for {}",
                    transaction.hash
                )));
            }
            let expected_blob_gas = u64::try_from(transaction.blob_hashes.len())
                .unwrap_or(u64::MAX)
                .saturating_mul(131_072);
            if transaction.blob_gas != expected_blob_gas {
                return Err(XatuError::Data(format!(
                    "blob gas/hash-count disagreement for {}",
                    transaction.hash
                )));
            }
            transactions.push(TransactionEnvelope {
                hash: transaction.hash,
                transaction_type: 3,
                index: transaction.index,
                encoded: None,
                from: Some(transaction.from),
                to: transaction.to,
                nonce: Some(receipt.nonce),
                gas_limit: Some(transaction.gas_limit),
                value: Some(receipt.value),
                input: None,
                max_fee_per_gas: None,
                max_priority_fee_per_gas: None,
                max_fee_per_blob_gas: Some(transaction.max_fee_per_blob_gas),
                blob_versioned_hashes: transaction.blob_hashes,
                size_bytes: Some(transaction.size_bytes),
            });
            receipts.push(ReceiptEnvelope {
                transaction_hash: receipt.hash,
                transaction_type: 3,
                transaction_index: receipt.index,
                encoded: None,
                success: Some(receipt.success),
                gas_used: Some(receipt.gas_used),
                effective_gas_price: Some(receipt.gas_price),
                blob_gas_used: Some(expected_blob_gas),
                blob_gas_price: None,
                logs: Vec::new(),
            });
        }
        frames.push(BlockFrame {
            chain_id: ChainId(1),
            block: BlockRef {
                number,
                hash: beacon.hash,
                parent_hash: beacon.parent_hash,
                timestamp: beacon.timestamp,
            },
            finality: Finality::Finalized,
            header: Material::Filtered {
                value: HeaderEnvelope {
                    rlp: None,
                    transactions_root: None,
                    receipts_root: None,
                    withdrawals_root: None,
                    fee_recipient: Some(beacon.fee_recipient),
                    gas_limit: Some(beacon.gas_limit),
                    gas_used: Some(beacon.gas_used),
                    base_fee_per_gas: Some(beacon.base_fee_per_gas),
                    blob_gas_used: Some(beacon.blob_gas_used),
                    excess_blob_gas: Some(beacon.excess_blob_gas),
                    size_bytes: Some(execution_size_bytes),
                    consensus_size_bytes: Some(beacon.consensus_size_bytes),
                    transaction_count: Some(beacon.transaction_count),
                },
                scope: FilterScope {
                    block_range: Some(BlockRange::single(number)),
                    ..FilterScope::default()
                },
                completeness: Completeness::DatasetDeclared,
            },
            transactions: Material::Filtered {
                value: transactions,
                scope: scope.clone(),
                completeness: Completeness::DatasetDeclared,
            },
            // One receipt per projected transaction, so the receipts are
            // complete for the same type-3 predicate. Listing their hashes
            // would narrow the claim below the consumer's filter.
            receipts: Material::Filtered {
                value: receipts,
                scope: scope.clone(),
                completeness: Completeness::DatasetDeclared,
            },
            // Receipts imply logs, but this projection reads no log rows, so
            // its receipts carry none. Partial logs keep the receipts from
            // satisfying a log requirement.
            logs: Material::Filtered {
                value: Vec::new(),
                scope: scope.clone(),
                completeness: Completeness::Partial,
            },
            withdrawals: Material::Missing(MissingReason::NotRequested),
            blob_sidecars: Material::Missing(MissingReason::NotRequested),
            traces: Material::Missing(MissingReason::Unsupported),
            state_diffs: Material::Missing(MissingReason::Unsupported),
            provenance: provenance.to_vec(),
            verification: VerificationReport::default(),
            skipped: Vec::new(),
            unlisted: 0,
        });
    }
    if let Some(hole) = hole {
        return Err(hole);
    }
    if !transactions_by_slot.is_empty() {
        return Err(XatuError::Data(
            "blob transactions remained after block join".to_owned(),
        ));
    }
    Ok(frames)
}

fn validate_block_join(
    execution: &ExecutionBlockRow,
    beacon: &BeaconBlockRow,
) -> Result<(), XatuError> {
    if execution.number != beacon.number
        || execution.hash != beacon.hash
        || execution.timestamp != beacon.timestamp
        || execution.gas_used != beacon.gas_used
        || quantity_to_u64(beacon.base_fee_per_gas) != Some(execution.base_fee_per_gas)
    {
        return Err(XatuError::Data(format!(
            "execution/beacon block disagreement at {}",
            execution.number
        )));
    }
    Ok(())
}

/// Refuse a beacon block of a fork after Fulu. From Gloas the execution
/// payload leaves the beacon block, and Xatu leaves its payload columns empty.
/// The fork's day partition refuses the blocks before the fork as well.
fn check_projected_fork(batch: &RecordBatch, row: usize) -> Result<(), XatuError> {
    match required_bytes(batch, "block_version", row)? {
        b"phase0" | b"altair" | b"bellatrix" | b"capella" | b"deneb" | b"electra" | b"fulu" => {
            Ok(())
        }
        version => Err(XatuError::UnsupportedFork(
            String::from_utf8_lossy(version).into_owned(),
        )),
    }
}

fn parse_execution_block_fork(value: &[u8]) -> Result<ExecutionBlockFork, XatuError> {
    match value {
        b"deneb" => Ok(ExecutionBlockFork::Cancun),
        b"electra" | b"fulu" => Ok(ExecutionBlockFork::Prague),
        _ => Err(XatuError::Data(format!(
            "unsupported Xatu beacon block version {:?}; execution-size rules must be updated explicitly",
            String::from_utf8_lossy(value)
        ))),
    }
}

fn execution_block_rlp_len(
    execution: &ExecutionBlockRow,
    beacon: &BeaconBlockRow,
    transactions: &[TransactionSizeRow],
    withdrawals: &[Withdrawal],
) -> Result<u64, XatuError> {
    if transactions.len() != usize::try_from(beacon.transaction_count).unwrap_or(usize::MAX) {
        return Err(XatuError::Data(format!(
            "execution transaction-size coverage mismatch at {}: rows={}, expected={}",
            execution.number,
            transactions.len(),
            beacon.transaction_count
        )));
    }
    let raw_transaction_bytes = transactions
        .iter()
        .map(|transaction| u64::from(transaction.size_bytes))
        .sum::<u64>();
    if raw_transaction_bytes != beacon.transactions_total_bytes {
        return Err(XatuError::Data(format!(
            "execution transaction byte disagreement at {}: rows={raw_transaction_bytes}, beacon={}",
            execution.number, beacon.transactions_total_bytes
        )));
    }

    // Cancun execution header fields, in canonical RLP order. Hashes and roots
    // have fixed encoded lengths, so their values are unnecessary for a size
    // calculation. Prague adds the fixed-size requests hash.
    let mut header_payload = 0_u64;
    for fixed_bytes in [32_u64, 32, 20, 32, 32, 32, 256] {
        header_payload = header_payload.saturating_add(rlp_bytes_len(fixed_bytes));
    }
    header_payload = header_payload
        .saturating_add(rlp_integer_len(0)) // difficulty
        .saturating_add(rlp_integer_len(execution.number))
        .saturating_add(rlp_integer_len(beacon.gas_limit))
        .saturating_add(rlp_integer_len(beacon.gas_used))
        .saturating_add(rlp_integer_len(beacon.timestamp))
        .saturating_add(rlp_byte_slice_len(&execution.extra_data))
        .saturating_add(rlp_bytes_len(32)) // prev_randao / mix_hash
        .saturating_add(rlp_bytes_len(8)) // nonce
        .saturating_add(rlp_quantity_len(beacon.base_fee_per_gas))
        .saturating_add(rlp_bytes_len(32)) // withdrawals root
        .saturating_add(rlp_integer_len(beacon.blob_gas_used))
        .saturating_add(rlp_integer_len(beacon.excess_blob_gas))
        .saturating_add(rlp_bytes_len(32)); // parent beacon block root
    if beacon.fork == ExecutionBlockFork::Prague {
        header_payload = header_payload.saturating_add(rlp_bytes_len(32)); // requests hash
    }
    let header = rlp_list_len(header_payload);

    let transaction_payload = transactions
        .iter()
        .map(|transaction| {
            let size = u64::from(transaction.size_bytes);
            if transaction.transaction_type == 0 {
                // A legacy transaction is already an RLP list.
                size
            } else {
                // An EIP-2718 transaction is a byte string inside the body list.
                rlp_bytes_len(size)
            }
        })
        .sum::<u64>();
    let transaction_list = rlp_list_len(transaction_payload);

    let withdrawal_payload = withdrawals
        .iter()
        .map(|withdrawal| {
            let payload = rlp_integer_len(withdrawal.index)
                .saturating_add(rlp_integer_len(withdrawal.validator_index))
                .saturating_add(rlp_byte_slice_len(withdrawal.address.as_array()))
                .saturating_add(rlp_integer_len(withdrawal.amount_gwei));
            rlp_list_len(payload)
        })
        .sum::<u64>();
    let withdrawal_list = rlp_list_len(withdrawal_payload);

    // Post-Shanghai block body: [header, transactions, ommers, withdrawals].
    Ok(rlp_list_len(
        header
            .saturating_add(transaction_list)
            .saturating_add(1) // empty ommers list
            .saturating_add(withdrawal_list),
    ))
}

fn rlp_integer_len(value: u64) -> u64 {
    if value < 0x80 {
        1
    } else {
        1 + u64::from(value.bit_width().div_ceil(8))
    }
}

fn rlp_quantity_len(value: Quantity) -> u64 {
    let first = value.0.iter().position(|byte| *byte != 0);
    first.map_or(1, |index| rlp_byte_slice_len(&value.0[index..]))
}

fn rlp_byte_slice_len(value: &[u8]) -> u64 {
    if value.len() == 1 && value[0] < 0x80 {
        1
    } else {
        rlp_bytes_len(u64::try_from(value.len()).unwrap_or(u64::MAX))
    }
}

fn rlp_bytes_len(payload: u64) -> u64 {
    payload.saturating_add(rlp_header_len(payload))
}

fn rlp_list_len(payload: u64) -> u64 {
    payload.saturating_add(rlp_header_len(payload))
}

fn rlp_header_len(payload: u64) -> u64 {
    if payload <= 55 {
        1
    } else {
        1 + u64::from(payload.bit_width().div_ceil(8))
    }
}

fn insert_unique<K: Ord, V>(
    output: &mut BTreeMap<K, V>,
    key: K,
    value: V,
    label: &str,
) -> Result<(), XatuError> {
    if output.insert(key, value).is_some() {
        Err(XatuError::Data(format!("duplicate {label} row")))
    } else {
        Ok(())
    }
}

fn required_u64(batch: &RecordBatch, name: &str, row: usize) -> Result<u64, XatuError> {
    optional_u64(batch, name, row)?
        .ok_or_else(|| XatuError::Data(format!("{name} is null at row {row}")))
}

fn required_u32(batch: &RecordBatch, name: &str, row: usize) -> Result<u32, XatuError> {
    let value = required_u64(batch, name, row)?;
    u32::try_from(value).map_err(|_| XatuError::Data(format!("{name} overflows u32 at row {row}")))
}

fn required_u8(batch: &RecordBatch, name: &str, row: usize) -> Result<u8, XatuError> {
    let value = required_u64(batch, name, row)?;
    u8::try_from(value).map_err(|_| XatuError::Data(format!("{name} overflows u8 at row {row}")))
}

fn optional_u64(batch: &RecordBatch, name: &str, row: usize) -> Result<Option<u64>, XatuError> {
    let array = column(batch, name)?;
    if array.is_null(row) {
        return Ok(None);
    }
    if let Some(array) = array.as_any().downcast_ref::<UInt64Array>() {
        return Ok(Some(array.value(row)));
    }
    if let Some(array) = array.as_any().downcast_ref::<UInt32Array>() {
        return Ok(Some(u64::from(array.value(row))));
    }
    if let Some(array) = array.as_any().downcast_ref::<UInt16Array>() {
        return Ok(Some(u64::from(array.value(row))));
    }
    if let Some(array) = array.as_any().downcast_ref::<UInt8Array>() {
        return Ok(Some(u64::from(array.value(row))));
    }
    Err(type_error(name, array))
}

fn required_i64(batch: &RecordBatch, name: &str, row: usize) -> Result<i64, XatuError> {
    let array = column(batch, name)?;
    if array.is_null(row) {
        return Err(XatuError::Data(format!("{name} is null at row {row}")));
    }
    if let Some(array) = array.as_any().downcast_ref::<TimestampMillisecondArray>() {
        return Ok(array.value(row));
    }
    Err(type_error(name, array))
}

fn required_bool(batch: &RecordBatch, name: &str, row: usize) -> Result<bool, XatuError> {
    let array = column(batch, name)?;
    if array.is_null(row) {
        return Err(XatuError::Data(format!("{name} is null at row {row}")));
    }
    array
        .as_any()
        .downcast_ref::<BooleanArray>()
        .map(|array| array.value(row))
        .ok_or_else(|| type_error(name, array))
}

fn required_hash(batch: &RecordBatch, name: &str, row: usize) -> Result<BlockHash, XatuError> {
    fixed_bytes::<32>(batch, name, row).map(BlockHash::new)
}

fn required_transaction_hash(
    batch: &RecordBatch,
    name: &str,
    row: usize,
) -> Result<TransactionHash, XatuError> {
    fixed_bytes::<32>(batch, name, row).map(TransactionHash::new)
}

fn required_address(batch: &RecordBatch, name: &str, row: usize) -> Result<Address, XatuError> {
    fixed_bytes::<20>(batch, name, row).map(Address::new)
}

fn optional_address(
    batch: &RecordBatch,
    name: &str,
    row: usize,
) -> Result<Option<Address>, XatuError> {
    let array = column(batch, name)?;
    if array.is_null(row) {
        Ok(None)
    } else {
        fixed_bytes::<20>(batch, name, row)
            .map(Address::new)
            .map(Some)
    }
}

/// Decode a `ClickHouse` `UInt128` or `UInt256`, exported as little-endian
/// fixed-width bytes.
fn required_quantity_le(
    batch: &RecordBatch,
    name: &str,
    row: usize,
) -> Result<Quantity, XatuError> {
    let array = column(batch, name)?;
    if array.is_null(row) {
        return Err(XatuError::Data(format!("{name} is null at row {row}")));
    }
    let value = array
        .as_any()
        .downcast_ref::<FixedSizeBinaryArray>()
        .map(|array| array.value(row))
        .ok_or_else(|| type_error(name, array))?;
    if value.is_empty() || value.len() > 32 {
        return Err(XatuError::Data(format!(
            "{name} has {} raw bytes at row {row}; expected 1-32",
            value.len()
        )));
    }
    let mut bytes = [0; 32];
    for (target, source) in bytes[32 - value.len()..].iter_mut().zip(value.iter().rev()) {
        *target = *source;
    }
    Ok(Quantity::new(bytes))
}

/// Decode `ClickHouse` unsigned integer columns across the public Xatu Parquet
/// representations observed in the wild.
///
/// Older canonical execution exports exposed `gas_price` as an Arrow unsigned
/// integer. Current exports encode the underlying `ClickHouse` `UInt128` as a
/// little-endian `FixedSizeBinary(16)`. Both are exact integer
/// representations, so normalize either form into the source-neutral
/// 256-bit quantity without narrowing.
fn required_quantity_compatible(
    batch: &RecordBatch,
    name: &str,
    row: usize,
) -> Result<Quantity, XatuError> {
    let array = column(batch, name)?;
    if array.is_null(row) {
        return Err(XatuError::Data(format!("{name} is null at row {row}")));
    }
    if let Some(array) = array.as_any().downcast_ref::<UInt64Array>() {
        return Ok(quantity_from_u64(array.value(row)));
    }
    if let Some(array) = array.as_any().downcast_ref::<UInt32Array>() {
        return Ok(quantity_from_u64(u64::from(array.value(row))));
    }
    if let Some(array) = array.as_any().downcast_ref::<UInt16Array>() {
        return Ok(quantity_from_u64(u64::from(array.value(row))));
    }
    if let Some(array) = array.as_any().downcast_ref::<UInt8Array>() {
        return Ok(quantity_from_u64(u64::from(array.value(row))));
    }
    required_quantity_le(batch, name, row)
}

fn required_quantity_u64_le(batch: &RecordBatch, name: &str, row: usize) -> Result<u64, XatuError> {
    quantity_to_u64(required_quantity_le(batch, name, row)?)
        .ok_or_else(|| XatuError::Data(format!("{name} overflows u64 at row {row}")))
}

fn required_hash_list(
    batch: &RecordBatch,
    name: &str,
    row: usize,
) -> Result<Vec<BlockHash>, XatuError> {
    let array = column(batch, name)?;
    if array.is_null(row) {
        return Ok(Vec::new());
    }
    let values = if let Some(list) = array.as_any().downcast_ref::<ListArray>() {
        list.value(row)
    } else if let Some(list) = array.as_any().downcast_ref::<LargeListArray>() {
        list.value(row)
    } else {
        return Err(type_error(name, array));
    };
    (0..values.len())
        .map(|index| {
            fixed_bytes_at::<32>(
                values.as_ref(),
                index,
                &format!("{name} element {index} at row {row}"),
            )
            .map(BlockHash::new)
        })
        .collect()
}

fn fixed_bytes<const N: usize>(
    batch: &RecordBatch,
    name: &str,
    row: usize,
) -> Result<[u8; N], XatuError> {
    fixed_bytes_at(column(batch, name)?, row, &format!("{name} at row {row}"))
}

/// Decode an `N`-byte value by its Arrow type: a binary column exactly `N`
/// wide holds raw bytes, and any other holds `0x`-prefixed hexadecimal text.
fn fixed_bytes_at<const N: usize>(
    array: &dyn Array,
    row: usize,
    context: &str,
) -> Result<[u8; N], XatuError> {
    let value = binary_at(array, row)?;
    if matches!(array.data_type(), DataType::FixedSizeBinary(width) if usize::try_from(*width) == Ok(N))
    {
        return value
            .try_into()
            .map_err(|_| XatuError::Data(format!("{context} is not {N} raw bytes")));
    }
    decode_fixed_bytes(value, context)
}

/// A topic, or `None` for an absent topic: null, empty text, `0x`, or
/// either empty representation with `ClickHouse` `FixedString` NUL padding.
fn optional_topic(
    batch: &RecordBatch,
    name: &str,
    row: usize,
) -> Result<Option<[u8; 32]>, XatuError> {
    let array = column(batch, name)?;
    if array.is_null(row) {
        return Ok(None);
    }
    let raw = matches!(array.data_type(), DataType::FixedSizeBinary(32));
    let value = binary_at(array, row)?;
    if !raw
        && (value.iter().all(|byte| *byte == 0)
            || value
                .strip_prefix(b"0x")
                .is_some_and(|rest| rest.iter().all(|byte| *byte == 0)))
    {
        return Ok(None);
    }
    fixed_bytes_at(array, row, &format!("{name} at row {row}")).map(Some)
}

fn required_bytes<'a>(
    batch: &'a RecordBatch,
    name: &str,
    row: usize,
) -> Result<&'a [u8], XatuError> {
    binary_at(column(batch, name)?, row)
}

fn optional_variable_bytes(
    batch: &RecordBatch,
    name: &str,
    row: usize,
) -> Result<Option<Vec<u8>>, XatuError> {
    let array = column(batch, name)?;
    if array.is_null(row) {
        return Ok(None);
    }
    decode_variable_bytes(binary_at(array, row)?, &format!("{name} at row {row}")).map(Some)
}

/// Decode `0x`-prefixed hexadecimal text of exactly `N` bytes.
fn decode_fixed_bytes<const N: usize>(value: &[u8], context: &str) -> Result<[u8; N], XatuError> {
    let hexadecimal = value
        .strip_prefix(b"0x")
        .filter(|hexadecimal| hexadecimal.len() == N * 2)
        .ok_or_else(|| {
            XatuError::Data(format!(
                "{context} has {} bytes; expected 0x-prefixed hex of {N} bytes",
                value.len()
            ))
        })?;
    let mut bytes = [0; N];
    hex::decode_to_slice(hexadecimal, &mut bytes)
        .map_err(|error| XatuError::Data(format!("{context} has invalid hex: {error}")))?;
    Ok(bytes)
}

/// Decode `0x`-prefixed hexadecimal text; an empty value holds no bytes.
fn decode_variable_bytes(value: &[u8], context: &str) -> Result<Vec<u8>, XatuError> {
    if value.is_empty() {
        return Ok(Vec::new());
    }
    let hexadecimal = value
        .strip_prefix(b"0x")
        .ok_or_else(|| XatuError::Data(format!("{context} is not 0x-prefixed hexadecimal")))?;
    if !hexadecimal.len().is_multiple_of(2) {
        return Err(XatuError::Data(format!(
            "{context} has an odd hexadecimal length"
        )));
    }
    hex::decode(hexadecimal)
        .map_err(|error| XatuError::Data(format!("{context} has invalid hex: {error}")))
}

fn binary_at(array: &dyn Array, row: usize) -> Result<&[u8], XatuError> {
    if array.is_null(row) {
        return Err(XatuError::Data(format!(
            "binary value is null at row {row}"
        )));
    }
    if let Some(array) = array.as_any().downcast_ref::<FixedSizeBinaryArray>() {
        return Ok(array.value(row));
    }
    if let Some(array) = array.as_any().downcast_ref::<BinaryArray>() {
        return Ok(array.value(row));
    }
    if let Some(array) = array.as_any().downcast_ref::<LargeBinaryArray>() {
        return Ok(array.value(row));
    }
    if let Some(array) = array.as_any().downcast_ref::<StringArray>() {
        return Ok(array.value(row).as_bytes());
    }
    if let Some(array) = array.as_any().downcast_ref::<LargeStringArray>() {
        return Ok(array.value(row).as_bytes());
    }
    Err(XatuError::Data(format!(
        "expected binary Arrow array, got {:?}",
        array.data_type()
    )))
}

fn column<'a>(batch: &'a RecordBatch, name: &str) -> Result<&'a dyn Array, XatuError> {
    let index = batch
        .schema()
        .index_of(name)
        .map_err(|error| XatuError::Data(error.to_string()))?;
    Ok(batch.column(index).as_ref())
}

fn type_error(name: &str, array: &dyn Array) -> XatuError {
    XatuError::Data(format!(
        "{name} has unexpected Arrow type {:?}",
        array.data_type()
    ))
}

fn quantity_from_u64(value: u64) -> Quantity {
    let mut bytes = [0; 32];
    bytes[24..].copy_from_slice(&value.to_be_bytes());
    Quantity::new(bytes)
}

fn quantity_to_u64(value: Quantity) -> Option<u64> {
    if value.0[..24].iter().any(|byte| *byte != 0) {
        return None;
    }
    Some(u64::from_be_bytes(
        value.0[24..].try_into().expect("eight-byte suffix"),
    ))
}

fn elapsed_ms(started: Instant) -> u64 {
    u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX)
}

fn now_unix_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |duration| {
            u64::try_from(duration.as_millis()).unwrap_or(u64::MAX)
        })
}

#[cfg(test)]
mod tests {
    use std::{
        sync::atomic::{AtomicUsize, Ordering},
        time::Duration,
    };

    use super::*;
    use arrow_array::{ArrayRef, Int64Array};
    use arrow_schema::{DataType, Field, Schema};
    use bytes::Bytes;
    use futures::stream::BoxStream;
    use leani_primitives::TopicFilter;
    use object_store::{
        CopyOptions, GetOptions, GetRange, GetResult, ListResult, MultipartUpload, ObjectMeta,
        PutMultipartOptions, PutOptions, PutPayload, PutResult, memory::InMemory,
    };
    use parquet::{
        arrow::ArrowWriter,
        file::properties::{EnabledStatistics, WriterProperties},
    };

    /// An in-memory store that records how many ranged reads are in flight
    /// and can replace or remove an object just before its first read below
    /// the footer.
    #[derive(Debug, Default)]
    struct RecordingStore {
        inner: InMemory,
        in_flight: AtomicUsize,
        peak_in_flight: AtomicUsize,
        replacement: std::sync::Mutex<Option<(ObjectPath, Bytes)>>,
        removal: std::sync::Mutex<Option<ObjectPath>>,
        /// Report every HEAD's `ETag` as weak, as a compressing CDN may.
        weak_e_tags: bool,
        /// Bytes of every ranged read requested.
        requested_bytes: AtomicUsize,
        /// The longest ranged read requested.
        longest_range: AtomicUsize,
        /// Hold every ranged read of the first object until a request for
        /// the second one has arrived.
        rendezvous: Option<(ObjectPath, ObjectPath)>,
        requested: std::sync::Mutex<BTreeSet<ObjectPath>>,
        request_arrived: tokio::sync::Notify,
    }

    impl std::fmt::Display for RecordingStore {
        fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            formatter.write_str("RecordingStore")
        }
    }

    #[async_trait::async_trait]
    impl ObjectStore for RecordingStore {
        async fn put_opts(
            &self,
            location: &ObjectPath,
            payload: PutPayload,
            options: PutOptions,
        ) -> object_store::Result<PutResult> {
            self.inner.put_opts(location, payload, options).await
        }

        async fn put_multipart_opts(
            &self,
            location: &ObjectPath,
            options: PutMultipartOptions,
        ) -> object_store::Result<Box<dyn MultipartUpload>> {
            self.inner.put_multipart_opts(location, options).await
        }

        async fn get_opts(
            &self,
            location: &ObjectPath,
            options: GetOptions,
        ) -> object_store::Result<GetResult> {
            self.requested
                .lock()
                .expect("requested lock")
                .insert(location.clone());
            self.request_arrived.notify_waiters();
            if let Some((waiter, awaited)) = &self.rendezvous
                && waiter == location
                && matches!(options.range, Some(GetRange::Bounded(_)))
            {
                loop {
                    let arrived = self.request_arrived.notified();
                    tokio::pin!(arrived);
                    arrived.as_mut().enable();
                    if self
                        .requested
                        .lock()
                        .expect("requested lock")
                        .contains(awaited)
                    {
                        break;
                    }
                    arrived.await;
                }
            }
            let Some(GetRange::Bounded(range)) = options.range.clone() else {
                let mut result = self.inner.get_opts(location, options).await?;
                if self.weak_e_tags {
                    result.meta.e_tag = result.meta.e_tag.map(|tag| format!("W/{tag}"));
                }
                return Ok(result);
            };
            let length = usize::try_from(range.end - range.start).expect("range length");
            self.requested_bytes.fetch_add(length, Ordering::SeqCst);
            self.longest_range.fetch_max(length, Ordering::SeqCst);
            if range.end < self.inner.head(location).await?.size {
                let replacement = self.replacement.lock().expect("replacement lock").take();
                if let Some((path, bytes)) = replacement {
                    self.inner.put(&path, bytes.into()).await?;
                }
                let removal = self.removal.lock().expect("removal lock").take();
                if let Some(path) = removal {
                    self.inner.delete(&path).await?;
                }
            }
            let now = self.in_flight.fetch_add(1, Ordering::SeqCst) + 1;
            self.peak_in_flight.fetch_max(now, Ordering::SeqCst);
            tokio::time::sleep(Duration::from_millis(20)).await;
            let result = self.inner.get_opts(location, options).await;
            self.in_flight.fetch_sub(1, Ordering::SeqCst);
            result
        }

        fn delete_stream(
            &self,
            locations: BoxStream<'static, object_store::Result<ObjectPath>>,
        ) -> BoxStream<'static, object_store::Result<ObjectPath>> {
            self.inner.delete_stream(locations)
        }

        fn list(
            &self,
            prefix: Option<&ObjectPath>,
        ) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
            self.inner.list(prefix)
        }

        async fn list_with_delimiter(
            &self,
            prefix: Option<&ObjectPath>,
        ) -> object_store::Result<ListResult> {
            self.inner.list_with_delimiter(prefix).await
        }

        async fn copy_opts(
            &self,
            from: &ObjectPath,
            to: &ObjectPath,
            options: CopyOptions,
        ) -> object_store::Result<()> {
            self.inner.copy_opts(from, to, options).await
        }
    }

    /// One uncompressed Parquet row group without dictionaries or statistics,
    /// so objects with equally wide values share one byte layout.
    fn parquet_object(columns: Vec<(&str, ArrayRef)>) -> Bytes {
        parquet_object_in_row_groups(columns, 1024 * 1024)
    }

    /// An object whose row groups hold at most `rows` rows each.
    fn parquet_object_in_row_groups(columns: Vec<(&str, ArrayRef)>, rows: usize) -> Bytes {
        let batch = RecordBatch::try_from_iter(columns).expect("batch");
        let properties = WriterProperties::builder()
            .set_dictionary_enabled(false)
            .set_statistics_enabled(EnabledStatistics::None)
            .set_max_row_group_row_count(Some(rows))
            .build();
        let mut bytes = Vec::new();
        let mut writer =
            ArrowWriter::try_new(&mut bytes, batch.schema(), Some(properties)).expect("writer");
        writer.write(&batch).expect("write");
        writer.close().expect("close");
        Bytes::from(bytes)
    }

    const EXECUTION_BLOCK_OBJECT: &str = "canonical_execution_block/1000/0.parquet";

    fn execution_block_object() -> CatalogObject {
        CatalogObject {
            table: XatuTable::CanonicalExecutionBlock,
            partition: "0".to_owned(),
            location: EXECUTION_BLOCK_OBJECT.to_owned(),
            url: url::Url::parse("https://xatu.invalid/canonical_execution_block/1000/0.parquet")
                .expect("URL"),
        }
    }

    async fn stored_object(store: &RecordingStore, bytes: Bytes) -> CatalogObject {
        let location = ObjectPath::from(EXECUTION_BLOCK_OBJECT);
        store.put(&location, bytes.into()).await.expect("put");
        execution_block_object()
    }

    fn test_budget(max_in_flight_requests: usize) -> SourceBudget {
        SourceBudget {
            max_input_bytes: 64 << 20,
            max_frame_bytes: 1 << 20,
            max_frames: 1_000,
            max_buffered_frames: 16,
            max_in_flight_requests,
            temporary_disk_bytes: 1,
            max_resident_bytes: 64 << 20,
        }
    }

    #[allow(clippy::unnecessary_wraps)]
    fn rows(batch: &RecordBatch) -> Result<u64, XatuError> {
        Ok(u64::try_from(batch.num_rows()).unwrap_or(u64::MAX))
    }

    #[tokio::test]
    async fn range_reads_keep_to_the_budgeted_requests_in_flight() {
        let store = Arc::new(RecordingStore::default());
        let numbers =
            |first: u64| Arc::new(UInt64Array::from_iter_values(first..first + 4)) as ArrayRef;
        // Projected columns more than a coalescing gap apart.
        let filler = |byte: u8| {
            Arc::new(BinaryArray::from_iter_values(
                (0..4).map(|_| vec![byte; 400_000]),
            )) as ArrayRef
        };
        let object = stored_object(
            &store,
            parquet_object(vec![
                ("block_number", numbers(1)),
                ("filler_a", filler(0xaa)),
                ("gas_used", numbers(5)),
                ("filler_b", filler(0xbb)),
                ("base_fee_per_gas", numbers(9)),
            ]),
        )
        .await;
        let metrics = read_projected(
            Arc::clone(&store) as Arc<dyn ObjectStore>,
            &object,
            &["block_number", "gas_used", "base_fee_per_gas"],
            &OpenBudget::new(test_budget(1)),
            8_192,
            &CancellationToken::new(),
            rows,
        )
        .await
        .expect("projection");
        assert_eq!(metrics.rows_selected, 4);
        // object_store alone fetches up to ten ranges at once.
        assert_eq!(
            store.peak_in_flight.load(Ordering::SeqCst),
            1,
            "the source budget allows one request in flight"
        );
    }

    #[tokio::test]
    async fn a_chunk_reads_its_block_and_log_tables_at_once() {
        let blocks = ObjectPath::from(EXECUTION_BLOCK_OBJECT);
        let logs = ObjectPath::from("canonical_execution_logs/1000/0.parquet");
        let store = Arc::new(RecordingStore {
            rendezvous: Some((blocks.clone(), logs.clone())),
            ..RecordingStore::default()
        });
        // Neither object has the projected columns, so the projection fails
        // once both footers are read.
        let object = parquet_object(vec![(
            "unrelated",
            Arc::new(UInt64Array::from(vec![7])) as ArrayRef,
        )]);
        for location in [&blocks, &logs] {
            store
                .put(location, object.clone().into())
                .await
                .expect("put");
        }
        let projector = XatuBlobsProjector::new(XatuCatalog::with_store(
            crate::XatuCatalogConfig::default(),
            Arc::clone(&store) as Arc<dyn ObjectStore>,
        ));
        let projection = tokio::time::timeout(
            Duration::from_secs(10),
            projector.project_generic(
                BlockRange::new(BlockNumber(0), BlockNumber(999)).expect("range"),
                GenericProjectionKind::Logs,
                &FilterSet::default(),
                LogFieldSet::ALL,
                CapabilitySet::of(Capability::Header).with(Capability::Logs),
                test_budget(4),
                8_192,
                CancellationToken::new(),
            ),
        )
        .await;
        assert!(
            projection.is_ok(),
            "the block table was read to its end before the log table was requested"
        );
    }

    #[tokio::test]
    async fn the_tables_of_a_chunk_share_its_requests_in_flight() {
        let store = Arc::new(RecordingStore::default());
        let object = parquet_object(vec![(
            "unrelated",
            Arc::new(UInt64Array::from(vec![7])) as ArrayRef,
        )]);
        for location in [
            EXECUTION_BLOCK_OBJECT,
            "canonical_execution_logs/1000/0.parquet",
        ] {
            store
                .put(&ObjectPath::from(location), object.clone().into())
                .await
                .expect("put");
        }
        let projector = XatuBlobsProjector::new(XatuCatalog::with_store(
            crate::XatuCatalogConfig::default(),
            Arc::clone(&store) as Arc<dyn ObjectStore>,
        ));
        projector
            .project_generic(
                BlockRange::new(BlockNumber(0), BlockNumber(999)).expect("range"),
                GenericProjectionKind::Logs,
                &FilterSet::default(),
                LogFieldSet::ALL,
                CapabilitySet::of(Capability::Header).with(Capability::Logs),
                test_budget(1),
                8_192,
                CancellationToken::new(),
            )
            .await
            .expect_err("neither object has the projected columns");
        assert_eq!(
            store.peak_in_flight.load(Ordering::SeqCst),
            1,
            "the source budget allows one request in flight"
        );
    }

    #[tokio::test]
    async fn long_column_reads_go_out_as_parallel_parts_within_the_request_limit() {
        let store = Arc::new(RecordingStore::default());
        let part = usize::try_from(crate::reader::PART_BYTES).expect("part bytes");
        let object = stored_object(
            &store,
            parquet_object(vec![
                (
                    "block_number",
                    Arc::new(UInt64Array::from(vec![7])) as ArrayRef,
                ),
                (
                    "extra_data",
                    Arc::new(BinaryArray::from(vec![vec![0x5a; 2 * part + 1].as_slice()]))
                        as ArrayRef,
                ),
            ]),
        )
        .await;
        let metrics = read_projected(
            Arc::clone(&store) as Arc<dyn ObjectStore>,
            &object,
            &["block_number", "extra_data"],
            &OpenBudget::new(test_budget(2)),
            8_192,
            &CancellationToken::new(),
            rows,
        )
        .await
        .expect("projection");
        assert_eq!(metrics.rows_selected, 1);
        assert!(store.longest_range.load(Ordering::SeqCst) <= part);
        assert_eq!(store.peak_in_flight.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn range_reads_are_pinned_to_the_object_version_seen_at_head() {
        let store = Arc::new(RecordingStore::default());
        let version = |first: u64| {
            parquet_object(vec![(
                "block_number",
                Arc::new(UInt64Array::from_iter_values(first..first + 1_000)) as ArrayRef,
            )])
        };
        let object = stored_object(&store, version(0)).await;
        // The publisher rewrites the object after its footer was read.
        *store.replacement.lock().expect("replacement lock") =
            Some((ObjectPath::from(EXECUTION_BLOCK_OBJECT), version(1_000_000)));
        let mut first_seen = None;
        let result = read_projected(
            Arc::clone(&store) as Arc<dyn ObjectStore>,
            &object,
            &["block_number"],
            &OpenBudget::new(test_budget(4)),
            8_192,
            &CancellationToken::new(),
            |batch| {
                first_seen = first_seen.or_else(|| {
                    batch
                        .column(0)
                        .as_any()
                        .downcast_ref::<UInt64Array>()
                        .map(|numbers| numbers.value(0))
                });
                rows(batch)
            },
        )
        .await;
        // The footer of one version must not decode the pages of
        // another.
        let Err(error) = result else {
            panic!(
                "a read spanning two object versions succeeded, starting at block {first_seen:?}"
            );
        };
        assert!(
            error.to_string().contains("precondition"),
            "the ETag condition refuses the rewritten object: {error}"
        );
    }

    #[tokio::test]
    async fn projected_columns_must_arrive_as_their_declared_arrow_types() {
        let store = Arc::new(RecordingStore::default());
        let object = stored_object(
            &store,
            parquet_object(vec![
                (
                    "block_number",
                    Arc::new(UInt64Array::from(vec![7])) as ArrayRef,
                ),
                // `extra_data` is hexadecimal text, not a signed integer.
                (
                    "extra_data",
                    Arc::new(Int64Array::from(vec![1])) as ArrayRef,
                ),
            ]),
        )
        .await;
        let mut blocks = BTreeMap::new();
        // Block 7 is outside the range, so no row reaches a decoder.
        let range = BlockRange::single(BlockNumber(42));
        let error = read_projected(
            Arc::clone(&store) as Arc<dyn ObjectStore>,
            &object,
            &["block_number", "extra_data"],
            &OpenBudget::new(test_budget(4)),
            8_192,
            &CancellationToken::new(),
            |batch| parse_execution_blocks(batch, range, &mut blocks),
        )
        .await
        .expect_err("a column of an undeclared Arrow type");
        assert!(error.to_string().contains("extra_data"), "{error}");
    }

    #[test]
    fn every_projected_column_declares_its_arrow_encoding() {
        for column in EXECUTION_BLOCK_COLUMNS
            .iter()
            .chain(EXECUTION_TRANSACTION_COLUMNS)
            .chain(BEACON_BLOCK_COLUMNS)
            .chain(BEACON_TRANSACTION_COLUMNS)
            .chain(WITHDRAWAL_COLUMNS)
            .chain(GENERIC_EXECUTION_BLOCK_COLUMNS)
            .chain(GENERIC_BEACON_BLOCK_COLUMNS)
            .chain(&TransactionColumns::ALL.names())
            .chain(GENERIC_LOG_COLUMNS)
        {
            assert!(
                column_encoding(column).is_some(),
                "{column} has no declared Arrow encoding"
            );
        }
        let accepts = |column: &str, data_type: DataType| {
            column_encoding(column)
                .expect("declared column")
                .accepts(&data_type)
        };
        assert!(accepts("block_number", DataType::UInt64));
        assert!(!accepts("block_number", DataType::Int64));
        assert!(accepts("transaction_hash", DataType::FixedSizeBinary(66)));
        assert!(accepts("transaction_hash", DataType::FixedSizeBinary(32)));
        assert!(!accepts("transaction_hash", DataType::FixedSizeBinary(20)));
        assert!(accepts("to_address", DataType::Utf8));
        assert!(!accepts("input", DataType::FixedSizeBinary(32)));
        assert!(accepts("gas_price", DataType::FixedSizeBinary(16)));
        assert!(!accepts("withdrawal_amount", DataType::Utf8));
        assert!(!accepts("success", DataType::UInt8));
    }

    #[test]
    fn hex_columns_are_decoded_by_their_arrow_type_not_their_content() {
        let text = |value: &str| {
            RecordBatch::try_from_iter(vec![(
                "value",
                Arc::new(StringArray::from(vec![value])) as ArrayRef,
            )])
            .expect("batch")
        };
        // 32 characters of text are no raw hash.
        assert!(required_hash(&text("0123456789abcdef0123456789abcdef"), "value", 0).is_err());
        assert_eq!(
            required_hash(&text(&format!("0x{}", "ab".repeat(32))), "value", 0).expect("hex hash"),
            BlockHash::new([0xab; 32])
        );
        let binary = |value: &[u8]| {
            RecordBatch::try_from_iter(vec![(
                "value",
                Arc::new(BinaryArray::from_vec(vec![value])) as ArrayRef,
            )])
            .expect("batch")
        };
        // Raw bytes in a hexadecimal-text column are not guessed at.
        assert!(optional_variable_bytes(&binary(&[0x12, 0x34]), "value", 0).is_err());
        assert_eq!(
            optional_variable_bytes(&binary(b"0x1234"), "value", 0).expect("hex bytes"),
            Some(vec![0x12, 0x34])
        );
        // A fixed-width binary column of the value's width holds raw bytes.
        let raw = FixedSizeBinaryArray::try_from_iter([[0xcd_u8; 32]].into_iter()).expect("array");
        let batch =
            RecordBatch::try_from_iter(vec![("value", Arc::new(raw) as ArrayRef)]).expect("batch");
        assert_eq!(
            required_hash(&batch, "value", 0).expect("raw hash"),
            BlockHash::new([0xcd; 32])
        );
    }

    fn generic_transaction(index: u32) -> TransactionEnvelope {
        TransactionEnvelope {
            hash: TransactionHash::new([u8::try_from(index).unwrap_or(u8::MAX); 32]),
            transaction_type: 2,
            index,
            encoded: None,
            from: Some(Address::new([0x22; 20])),
            to: None,
            nonce: Some(0),
            gas_limit: Some(21_000),
            value: Some(quantity_from_u64(0)),
            input: None,
            max_fee_per_gas: None,
            max_priority_fee_per_gas: None,
            max_fee_per_blob_gas: None,
            blob_versioned_hashes: Vec::new(),
            size_bytes: None,
        }
    }

    /// Normalize block 42, whose payload holds `transaction_count`
    /// transactions, from rows at `rows`, of which the filters selected
    /// those at `selected`.
    fn generic_transaction_frames(
        filters: &FilterSet,
        transaction_count: u32,
        rows: &[u32],
        selected: &[u32],
    ) -> Result<Vec<BlockFrame>, XatuError> {
        let number = 42;
        let hash = BlockHash::new([0x42; 32]);
        normalize_generic_frames(GenericNormalizationInputs {
            range: BlockRange::single(BlockNumber(number)),
            kind: GenericProjectionKind::Transactions,
            include_header: true,
            filters,
            execution_blocks: &BTreeMap::from([(
                number,
                GenericExecutionBlockRow {
                    hash,
                    timestamp: 1_700_000_000,
                },
            )]),
            beacon_blocks: &BTreeMap::from([(
                number,
                GenericBeaconBlockRow {
                    slot: None,
                    hash,
                    parent_hash: BlockHash::ZERO,
                    timestamp: 1_700_000_000,
                    transaction_count,
                    fee_recipient: Address::new([0x0f; 20]),
                    gas_limit: 30_000_000,
                    gas_used: 21_000,
                    base_fee_per_gas: quantity_from_u64(7),
                    blob_gas_used: None,
                    excess_blob_gas: None,
                },
            )]),
            row_indices: BTreeMap::from([(number, rows.to_vec())]),
            transactions: BTreeMap::from([(
                number,
                selected.iter().copied().map(generic_transaction).collect(),
            )]),
            receipts: None,
            logs: BTreeMap::new(),
            withdrawals: None,
            provenance: &[],
        })
    }

    #[test]
    fn unfiltered_transactions_account_for_every_payload_transaction() {
        let unfiltered = FilterSet::default();
        let frames =
            |count, rows: &[u32]| generic_transaction_frames(&unfiltered, count, rows, rows);
        // Audit M-H8: a block with three transactions was projected as two.
        assert!(
            matches!(
                frames(3, &[0, 2]),
                Err(XatuError::IncompleteRange {
                    table: XatuTable::CanonicalExecutionTransaction,
                    expected: 3,
                    actual: 2,
                    ..
                })
            ),
            "an unfiltered list shorter than the payload"
        );
        frames(3, &[0, 1, 2]).expect("complete transactions");
        frames(0, &[]).expect("an empty block");
        assert!(frames(1, &[1]).is_err());

        // A filtered list may be shorter, but its rows never longer or
        // outside the payload.
        let senders = FilterSet {
            senders: vec![Address::new([0x22; 20])],
            ..FilterSet::default()
        };
        generic_transaction_frames(&senders, 3, &[0, 1, 2], &[2]).expect("a filtered subset");
        assert!(
            generic_transaction_frames(&senders, 1, &[0, 1], &[0, 1]).is_err(),
            "more transactions than the payload"
        );
        assert!(
            generic_transaction_frames(&senders, 2, &[2], &[2]).is_err(),
            "an index outside the payload"
        );
    }

    /// Normalize a chunk from block 40: block `40 + i` holds `blocks[i].0`
    /// payload transactions and rows at `blocks[i].1`.
    fn generic_chunk_frames(
        kind: GenericProjectionKind,
        blocks: &[(u32, &[u32])],
    ) -> Result<Vec<BlockFrame>, XatuError> {
        let numbers = (40_u64..).zip(blocks);
        let hash = |number| BlockHash::new([u8::try_from(number).unwrap_or(u8::MAX); 32]);
        let last = numbers.clone().last().map_or(40, |(number, _)| number);
        normalize_generic_frames(GenericNormalizationInputs {
            range: BlockRange::new(BlockNumber(40), BlockNumber(last)).expect("range"),
            kind,
            include_header: false,
            filters: &FilterSet::default(),
            execution_blocks: &numbers
                .clone()
                .map(|(number, _)| {
                    let row = GenericExecutionBlockRow {
                        hash: hash(number),
                        timestamp: 1_700_000_000,
                    };
                    (number, row)
                })
                .collect(),
            beacon_blocks: &numbers
                .clone()
                .map(|(number, (transaction_count, _))| {
                    let row = GenericBeaconBlockRow {
                        slot: None,
                        hash: hash(number),
                        parent_hash: BlockHash::ZERO,
                        timestamp: 1_700_000_000,
                        transaction_count: *transaction_count,
                        fee_recipient: Address::new([0x0f; 20]),
                        gas_limit: 30_000_000,
                        gas_used: 21_000,
                        base_fee_per_gas: quantity_from_u64(7),
                        blob_gas_used: None,
                        excess_blob_gas: None,
                    };
                    (number, row)
                })
                .collect(),
            row_indices: numbers
                .map(|(number, (_, rows))| (number, rows.to_vec()))
                .collect(),
            transactions: BTreeMap::new(),
            receipts: None,
            logs: BTreeMap::new(),
            withdrawals: None,
            provenance: &[],
        })
    }

    #[test]
    fn a_hole_names_every_block_from_its_first_to_its_last() {
        let range =
            |start, end| BlockRange::new(BlockNumber(start), BlockNumber(end)).expect("range");
        let missing_transactions = |range, expected, actual| XatuError::IncompleteRange {
            table: XatuTable::CanonicalExecutionTransaction,
            range,
            expected,
            actual,
        };
        let (full, none): (&[u32], &[u32]) = (&[0, 1], &[]);
        for (blocks, hole) in [
            (
                [(2, full), (2, none), (2, none), (2, full)],
                missing_transactions(range(41, 42), 4, 0),
            ),
            (
                [(2, full), (2, full), (2, none), (2, none)],
                missing_transactions(range(42, 43), 4, 0),
            ),
            // Complete blocks between incomplete ones.
            (
                [(2, none), (2, full), (2, &[1][..]), (2, full)],
                missing_transactions(range(40, 42), 4, 1),
            ),
        ] {
            assert_eq!(
                generic_chunk_frames(GenericProjectionKind::Transactions, &blocks).err(),
                Some(hole),
                "{blocks:?}"
            );
        }
        // A block without log rows, then one with a gap in them.
        let many = LOGLESS_BLOCK_TRANSACTIONS;
        assert!(matches!(
            generic_chunk_frames(
                GenericProjectionKind::Logs,
                &[(many, full), (many, none), (many, &[0, 2]), (many, full)],
            ),
            Err(XatuError::IncompleteLogs { range: hole, .. }) if hole == range(41, 42)
        ));
    }

    /// Parse `batch` for block 42, whose payload holds three transactions,
    /// and normalize what `filters` select.
    fn project_block_42(
        batch: &RecordBatch,
        filters: &FilterSet,
    ) -> Result<Vec<BlockFrame>, XatuError> {
        let range = BlockRange::single(BlockNumber(42));
        let mut row_indices = BTreeMap::new();
        let mut transactions = BTreeMap::new();
        parse_generic_transactions(
            batch,
            range,
            filters,
            TransactionColumns::default(),
            &mut row_indices,
            &mut transactions,
            &mut BTreeMap::new(),
        )?;
        let hash = BlockHash::new([0x42; 32]);
        normalize_generic_frames(GenericNormalizationInputs {
            range,
            kind: GenericProjectionKind::Transactions,
            include_header: false,
            filters,
            execution_blocks: &BTreeMap::from([(
                42,
                GenericExecutionBlockRow {
                    hash,
                    timestamp: 1_700_000_000,
                },
            )]),
            beacon_blocks: &BTreeMap::from([(
                42,
                GenericBeaconBlockRow {
                    slot: None,
                    hash,
                    parent_hash: BlockHash::ZERO,
                    timestamp: 1_700_000_000,
                    transaction_count: 3,
                    fee_recipient: Address::new([0x0f; 20]),
                    gas_limit: 30_000_000,
                    gas_used: 104_000,
                    base_fee_per_gas: quantity_from_u64(7),
                    blob_gas_used: None,
                    excess_blob_gas: None,
                },
            )]),
            row_indices,
            transactions,
            receipts: None,
            logs: BTreeMap::new(),
            withdrawals: None,
            provenance: &[],
        })
    }

    fn selected_indices(frames: &[BlockFrame]) -> Vec<u32> {
        let Material::Filtered { value, .. } = &frames[0].transactions else {
            panic!("generic transactions are a filtered projection");
        };
        value.iter().map(|transaction| transaction.index).collect()
    }

    #[test]
    fn filtered_transactions_need_every_row_of_their_block() {
        let recipient = |byte| FilterSet {
            scope: FilterScope {
                recipients: vec![Address::new([byte; 20])],
                ..FilterScope::default()
            },
            ..FilterSet::default()
        };
        let complete = outcome_batch();
        assert_eq!(
            selected_indices(&project_block_42(&complete, &recipient(0x33)).expect("matches")),
            vec![0, 2]
        );
        // A filter that matches nothing in a complete block selects nothing.
        assert!(
            selected_indices(&project_block_42(&complete, &recipient(0x99)).expect("no match"))
                .is_empty()
        );
        // An object that lacks a matching row must not pass as a block
        // whose other rows do not match.
        let missing_match = complete.slice(0, 2);
        for filters in [recipient(0x33), recipient(0x99), FilterSet::default()] {
            assert!(
                matches!(
                    project_block_42(&missing_match, &filters),
                    Err(XatuError::IncompleteRange {
                        table: XatuTable::CanonicalExecutionTransaction,
                        expected: 3,
                        actual: 2,
                        ..
                    })
                ),
                "{filters:?}"
            );
        }
    }

    fn log_batch(topic_columns: [ArrayRef; 4]) -> RecordBatch {
        let hash = format!("0x{}", "44".repeat(32));
        let address = format!("0x{}", "55".repeat(20));
        let [first, second, third, fourth] = topic_columns;
        RecordBatch::try_from_iter(vec![
            (
                "block_number",
                Arc::new(UInt64Array::from(vec![42])) as ArrayRef,
            ),
            (
                "transaction_index",
                Arc::new(UInt64Array::from(vec![1])) as ArrayRef,
            ),
            (
                "transaction_hash",
                Arc::new(StringArray::from(vec![hash.as_str()])) as ArrayRef,
            ),
            (
                "log_index",
                Arc::new(UInt64Array::from(vec![2])) as ArrayRef,
            ),
            (
                "address",
                Arc::new(StringArray::from(vec![address.as_str()])) as ArrayRef,
            ),
            ("topic0", first),
            ("topic1", second),
            ("topic2", third),
            ("topic3", fourth),
            (
                "data",
                Arc::new(StringArray::from(vec![Some("0x")])) as ArrayRef,
            ),
        ])
        .expect("log batch")
    }

    fn text_topic(value: Option<&str>) -> ArrayRef {
        Arc::new(StringArray::from(vec![value]))
    }

    fn parse_block_42_logs(
        batch: &RecordBatch,
        filters: &FilterSet,
    ) -> Result<BTreeMap<u64, Vec<Log>>, XatuError> {
        let mut output = BTreeMap::new();
        parse_generic_logs(
            batch,
            BlockRange::single(BlockNumber(42)),
            filters,
            LogFieldSet::ALL,
            &mut BTreeMap::new(),
            &mut output,
        )?;
        Ok(output)
    }

    #[test]
    fn logs_without_topics_are_projected() {
        let topic = format!("0x{}", "66".repeat(32));
        let nul_padded: ArrayRef = Arc::new(
            FixedSizeBinaryArray::try_from_iter([[0_u8; 66]].into_iter()).expect("NUL topic"),
        );
        let mut padded_hex = [0_u8; 66];
        padded_hex[..2].copy_from_slice(b"0x");
        let padded_hex: ArrayRef =
            Arc::new(FixedSizeBinaryArray::try_from_iter([padded_hex].into_iter()).unwrap());
        for (name, topic0) in [
            ("null topic0", text_topic(None)),
            (
                "empty hexadecimal topic0 from public Xatu",
                text_topic(Some("0x")),
            ),
            ("NUL-padded empty hexadecimal topic0", padded_hex),
            (
                "binary empty hexadecimal topic0",
                Arc::new(BinaryArray::from_vec(vec![b"0x"])) as ArrayRef,
            ),
            ("empty topic0", text_topic(Some(""))),
            ("NUL-padded FixedString topic0", nul_padded),
        ] {
            // Audit M-H9: one LOG0 row aborted the whole chunk.
            let output = parse_block_42_logs(
                &log_batch([topic0, text_topic(None), text_topic(None), text_topic(None)]),
                &FilterSet::default(),
            )
            .unwrap_or_else(|error| panic!("{name}: {error}"));
            assert!(output[&42][0].topics.is_empty(), "{name}");
        }
        assert!(
            parse_block_42_logs(
                &log_batch([
                    text_topic(Some(&topic)),
                    text_topic(None),
                    text_topic(Some(&topic)),
                    text_topic(None),
                ]),
                &FilterSet::default(),
            )
            .is_err(),
            "a topic after an absent topic"
        );
        let topic_zero = FilterSet {
            scope: FilterScope {
                topics: vec![TopicFilter {
                    position: 0,
                    alternatives: vec![[0x66; 32]],
                }],
                ..FilterScope::default()
            },
            ..FilterSet::default()
        };
        let output = parse_block_42_logs(
            &log_batch([
                text_topic(None),
                text_topic(None),
                text_topic(None),
                text_topic(None),
            ]),
            &topic_zero,
        )
        .expect("a topic filter skips LOG0 rows");
        assert!(output.is_empty());
    }

    #[test]
    fn a_zero_topic_is_present_but_malformed_short_hex_is_rejected() {
        let raw: ArrayRef =
            Arc::new(FixedSizeBinaryArray::try_from_iter([[0_u8; 32]].into_iter()).unwrap());
        let output = parse_block_42_logs(
            &log_batch([raw, text_topic(None), text_topic(None), text_topic(None)]),
            &FilterSet::default(),
        )
        .unwrap();
        assert_eq!(output[&42][0].topics, vec![[0; 32]]);
        let zero_text = format!("0x{}", "0".repeat(64));
        let output = parse_block_42_logs(
            &log_batch([
                text_topic(Some(&zero_text)),
                text_topic(None),
                text_topic(None),
                text_topic(None),
            ]),
            &FilterSet::default(),
        )
        .unwrap();
        assert_eq!(output[&42][0].topics, vec![[0; 32]]);
        assert!(
            parse_block_42_logs(
                &log_batch([
                    text_topic(Some("0x00")),
                    text_topic(None),
                    text_topic(None),
                    text_topic(None)
                ]),
                &FilterSet::default()
            )
            .is_err()
        );
    }

    #[test]
    fn little_endian_xatu_quantities_become_canonical_big_endian() {
        let value = 1_234_567_u64;
        let mut little = [0; 32];
        little[..8].copy_from_slice(&value.to_le_bytes());
        little.reverse();
        assert_eq!(quantity_to_u64(Quantity::new(little)), Some(value));
    }

    #[test]
    fn quantity_u64_round_trip_is_exact() {
        assert_eq!(quantity_to_u64(quantity_from_u64(u64::MAX)), Some(u64::MAX));
    }

    #[test]
    fn generic_transaction_projection_reads_and_filters_material_fields() {
        let hash = format!("0x{}", "11".repeat(32));
        let from = format!("0x{}", "22".repeat(20));
        let to = format!("0x{}", "33".repeat(20));
        let batch = RecordBatch::try_from_iter(vec![
            (
                "block_number",
                Arc::new(UInt64Array::from(vec![42])) as ArrayRef,
            ),
            (
                "transaction_index",
                Arc::new(UInt64Array::from(vec![3])) as ArrayRef,
            ),
            (
                "transaction_hash",
                Arc::new(StringArray::from(vec![hash.as_str()])) as ArrayRef,
            ),
            ("nonce", Arc::new(UInt64Array::from(vec![7])) as ArrayRef),
            (
                "from_address",
                Arc::new(StringArray::from(vec![from.as_str()])) as ArrayRef,
            ),
            (
                "to_address",
                Arc::new(StringArray::from(vec![Some(to.as_str())])) as ArrayRef,
            ),
            ("value", Arc::new(UInt64Array::from(vec![99])) as ArrayRef),
            (
                "input",
                Arc::new(StringArray::from(vec![Some("0x1234")])) as ArrayRef,
            ),
            (
                "gas_limit",
                Arc::new(UInt64Array::from(vec![21_000])) as ArrayRef,
            ),
            (
                "transaction_type",
                Arc::new(UInt32Array::from(vec![2])) as ArrayRef,
            ),
        ])
        .expect("batch");
        let filters = FilterSet {
            scope: FilterScope {
                senders: vec![Address::new([0x22; 20])],
                recipients: vec![Address::new([0x33; 20])],
                ..FilterScope::default()
            },
            ..FilterSet::default()
        };
        let mut output = BTreeMap::new();
        let columns = TransactionColumns {
            senders: true,
            calldata: true,
            outcome: false,
        };
        assert_eq!(
            parse_generic_transactions(
                &batch,
                BlockRange::single(BlockNumber(42)),
                &filters,
                columns,
                &mut BTreeMap::new(),
                &mut output,
                &mut BTreeMap::new(),
            )
            .expect("parse"),
            1
        );
        let transaction = &output[&42][0];
        assert_eq!(transaction.index, 3);
        assert_eq!(transaction.from, Some(Address::new([0x22; 20])));
        assert_eq!(transaction.to, Some(Address::new([0x33; 20])));
        assert_eq!(transaction.value, Some(quantity_from_u64(99)));
        assert_eq!(transaction.input.as_deref(), Some(&[0x12, 0x34][..]));

        // The scope's own senders win over the separate list, as in the
        // scope the projected rows are claimed under.
        let separate = FilterSet {
            senders: vec![Address::new([0x99; 20])],
            ..filters
        };
        assert_eq!(
            parse_generic_transactions(
                &batch,
                BlockRange::single(BlockNumber(42)),
                &separate,
                columns,
                &mut BTreeMap::new(),
                &mut BTreeMap::new(),
                &mut BTreeMap::new(),
            )
            .expect("parse"),
            1
        );
    }

    #[test]
    fn generic_transaction_columns_follow_field_groups() {
        use Capability::{Body, Calldata, Header, ReceiptOutcome, Senders, Transactions};
        let groups = |capabilities: &[Capability]| -> CapabilitySet {
            capabilities.iter().copied().collect()
        };
        let unfiltered = FilterSet::default();
        assert_eq!(
            TransactionColumns::for_groups(
                groups(&[Header, Body, Senders, Calldata, ReceiptOutcome]),
                &unfiltered
            ),
            TransactionColumns::ALL
        );
        assert_eq!(
            TransactionColumns::for_groups(groups(&[Transactions]), &unfiltered),
            TransactionColumns {
                senders: true,
                calldata: true,
                outcome: false,
            }
        );
        let body = TransactionColumns::for_groups(groups(&[Body]), &unfiltered);
        let names = body.names();
        for core in [
            "block_number",
            "transaction_index",
            "transaction_hash",
            "to_address",
            "nonce",
            "gas_limit",
            "value",
            "transaction_type",
        ] {
            assert!(names.contains(&core), "{core}");
        }
        for optional in ["from_address", "input", "gas_used", "gas_price", "success"] {
            assert!(!names.contains(&optional), "{optional}");
        }
        // a sender predicate cannot be applied without senders
        let senders = FilterSet {
            senders: vec![Address::new([0x22; 20])],
            ..FilterSet::default()
        };
        assert!(TransactionColumns::for_groups(groups(&[Body]), &senders).senders);
    }

    /// Block 42 rows: a transfer with null (empty) calldata, a contract
    /// creation, and a reverted call.
    fn outcome_batch() -> RecordBatch {
        let hashes = ["aa", "bb", "cc"].map(|byte| format!("0x{}", byte.repeat(32)));
        let to = format!("0x{}", "33".repeat(20));
        RecordBatch::try_from_iter(vec![
            (
                "block_number",
                Arc::new(UInt64Array::from(vec![42, 42, 42])) as ArrayRef,
            ),
            (
                "transaction_index",
                Arc::new(UInt64Array::from(vec![0, 1, 2])) as ArrayRef,
            ),
            (
                "transaction_hash",
                Arc::new(StringArray::from(
                    hashes.iter().map(String::as_str).collect::<Vec<_>>(),
                )) as ArrayRef,
            ),
            (
                "nonce",
                Arc::new(UInt64Array::from(vec![1, 2, 3])) as ArrayRef,
            ),
            (
                "to_address",
                Arc::new(StringArray::from(vec![
                    Some(to.as_str()),
                    None,
                    Some(to.as_str()),
                ])) as ArrayRef,
            ),
            (
                "value",
                Arc::new(UInt64Array::from(vec![5, 0, 0])) as ArrayRef,
            ),
            (
                "input",
                Arc::new(StringArray::from(vec![
                    None,
                    Some("0x6080"),
                    Some("0xa9059cbb"),
                ])) as ArrayRef,
            ),
            (
                "gas_limit",
                Arc::new(UInt64Array::from(vec![21_000, 90_000, 60_000])) as ArrayRef,
            ),
            (
                "transaction_type",
                Arc::new(UInt32Array::from(vec![2, 0, 2])) as ArrayRef,
            ),
            (
                "gas_used",
                Arc::new(UInt64Array::from(vec![21_000, 53_000, 30_000])) as ArrayRef,
            ),
            (
                "gas_price",
                Arc::new(UInt64Array::from(vec![7, 9, 11])) as ArrayRef,
            ),
            (
                "success",
                Arc::new(BooleanArray::from(vec![true, true, false])) as ArrayRef,
            ),
        ])
        .expect("batch")
    }

    #[test]
    #[allow(clippy::too_many_lines)]
    fn generic_receipt_outcome_comes_from_transaction_rows() {
        use Capability::{Body, Calldata, Header, ReceiptOutcome, Senders};
        let range = BlockRange::single(BlockNumber(42));
        let filters = FilterSet::default();
        let columns = TransactionColumns {
            senders: false,
            calldata: true,
            outcome: true,
        };
        let mut row_indices = BTreeMap::new();
        let mut transactions = BTreeMap::new();
        let mut receipts = BTreeMap::new();
        assert_eq!(
            parse_generic_transactions(
                &outcome_batch(),
                range,
                &filters,
                columns,
                &mut row_indices,
                &mut transactions,
                &mut receipts,
            )
            .expect("rows without senders"),
            3
        );
        let rows = &transactions[&42];
        assert!(rows.iter().all(|transaction| transaction.from.is_none()));
        // Xatu stores empty calldata as null
        assert_eq!(rows[0].input.as_deref(), Some(&[][..]));
        assert_eq!(rows[1].input.as_deref(), Some(&[0x60, 0x80][..]));
        assert_eq!(rows[1].to, None);
        let outcome = &receipts[&42];
        assert_eq!(
            outcome
                .iter()
                .map(|receipt| (receipt.success, receipt.gas_used))
                .collect::<Vec<_>>(),
            vec![
                (Some(true), Some(21_000)),
                (Some(true), Some(53_000)),
                (Some(false), Some(30_000)),
            ]
        );
        assert_eq!(outcome[2].effective_gas_price, Some(quantity_from_u64(11)));
        assert!(
            outcome
                .iter()
                .all(|receipt| receipt.logs.is_empty() && receipt.encoded.is_none())
        );

        let hash = BlockHash::new([0x42; 32]);
        let frames = normalize_generic_frames(GenericNormalizationInputs {
            range,
            kind: GenericProjectionKind::Transactions,
            include_header: true,
            filters: &filters,
            execution_blocks: &BTreeMap::from([(
                42,
                GenericExecutionBlockRow {
                    hash,
                    timestamp: 1_700_000_000,
                },
            )]),
            beacon_blocks: &BTreeMap::from([(
                42,
                GenericBeaconBlockRow {
                    slot: None,
                    hash,
                    parent_hash: BlockHash::ZERO,
                    timestamp: 1_700_000_000,
                    transaction_count: 3,
                    fee_recipient: Address::new([0x0f; 20]),
                    gas_limit: 30_000_000,
                    gas_used: 104_000,
                    base_fee_per_gas: quantity_from_u64(7),
                    blob_gas_used: None,
                    excess_blob_gas: None,
                },
            )]),
            row_indices,
            transactions,
            receipts: Some(receipts),
            logs: BTreeMap::new(),
            withdrawals: None,
            provenance: &[],
        })
        .expect("frames");
        let frame = &frames[0];
        assert!(matches!(
            frame.receipts,
            Material::Filtered {
                completeness: Completeness::DatasetDeclared,
                ..
            }
        ));
        let claimed: CapabilitySet = [Header, Body, Calldata, ReceiptOutcome]
            .into_iter()
            .collect();
        assert_eq!(frame.group_violation(claimed), None);
        assert_eq!(
            frame.group_violation(claimed.with(Senders)),
            Some("transactions lack senders")
        );
        // Receipts derive logs, but outcome rows carry none.
        let requirement = |capabilities| leani_processor_api::DataRequirement {
            capabilities,
            log_fields: LogFieldSet::NONE,
            allow_filtered: true,
            filter: FilterScope::default(),
            minimum_finality: Finality::Finalized,
            sparse: false,
        };
        assert_eq!(requirement(claimed).validate_frame(frame), Ok(()));
        assert!(
            requirement(CapabilitySet::of(Capability::Logs))
                .validate_frame(frame)
                .is_err(),
            "logs derived from receipts without logs"
        );
    }

    #[test]
    fn generic_log_projection_reads_all_topics_and_applies_predicates() {
        let hash = format!("0x{}", "44".repeat(32));
        let address = format!("0x{}", "55".repeat(20));
        let topic0 = format!("0x{}", "66".repeat(32));
        let topic1 = format!("0x{}", "77".repeat(32));
        let batch = RecordBatch::try_from_iter(vec![
            (
                "block_number",
                Arc::new(UInt32Array::from(vec![42])) as ArrayRef,
            ),
            (
                "transaction_index",
                Arc::new(UInt32Array::from(vec![1])) as ArrayRef,
            ),
            (
                "transaction_hash",
                Arc::new(StringArray::from(vec![hash.as_str()])) as ArrayRef,
            ),
            (
                "log_index",
                Arc::new(UInt32Array::from(vec![2])) as ArrayRef,
            ),
            (
                "address",
                Arc::new(StringArray::from(vec![address.as_str()])) as ArrayRef,
            ),
            (
                "topic0",
                Arc::new(StringArray::from(vec![topic0.as_str()])) as ArrayRef,
            ),
            (
                "topic1",
                Arc::new(StringArray::from(vec![Some(topic1.as_str())])) as ArrayRef,
            ),
            (
                "topic2",
                Arc::new(StringArray::from(vec![None::<&str>])) as ArrayRef,
            ),
            (
                "topic3",
                Arc::new(StringArray::from(vec![None::<&str>])) as ArrayRef,
            ),
            (
                "data",
                Arc::new(StringArray::from(vec![Some("0xdeadbeef")])) as ArrayRef,
            ),
        ])
        .expect("batch");
        let filters = FilterSet {
            scope: FilterScope {
                addresses: vec![Address::new([0x55; 20])],
                topics: vec![TopicFilter {
                    position: 1,
                    alternatives: vec![[0x77; 32]],
                }],
                ..FilterScope::default()
            },
            ..FilterSet::default()
        };
        let mut output = BTreeMap::new();
        assert_eq!(
            parse_generic_logs(
                &batch,
                BlockRange::single(BlockNumber(42)),
                &filters,
                LogFieldSet::ALL,
                &mut BTreeMap::new(),
                &mut output,
            )
            .expect("parse"),
            1
        );
        let log = &output[&42][0];
        assert_eq!(log.topics, vec![[0x66; 32], [0x77; 32]]);
        assert_eq!(log.data, vec![0xde, 0xad, 0xbe, 0xef]);
    }

    /// Block 42 log rows at `log_indices`, all from contract 0x55…55.
    fn block_42_log_rows(log_indices: &[u32]) -> RecordBatch {
        let rows = log_indices.len();
        let hash = format!("0x{}", "44".repeat(32));
        let address = format!("0x{}", "55".repeat(20));
        let topic = format!("0x{}", "66".repeat(32));
        RecordBatch::try_from_iter(vec![
            (
                "block_number",
                Arc::new(UInt32Array::from(vec![42; rows])) as ArrayRef,
            ),
            (
                "transaction_index",
                Arc::new(UInt32Array::from(vec![0; rows])) as ArrayRef,
            ),
            (
                "transaction_hash",
                Arc::new(StringArray::from(vec![hash.as_str(); rows])) as ArrayRef,
            ),
            (
                "log_index",
                Arc::new(UInt32Array::from(log_indices.to_vec())) as ArrayRef,
            ),
            (
                "address",
                Arc::new(StringArray::from(vec![address.as_str(); rows])) as ArrayRef,
            ),
            (
                "topic0",
                Arc::new(StringArray::from(vec![Some(topic.as_str()); rows])) as ArrayRef,
            ),
            (
                "topic1",
                Arc::new(StringArray::from(vec![None::<&str>; rows])) as ArrayRef,
            ),
            (
                "topic2",
                Arc::new(StringArray::from(vec![None::<&str>; rows])) as ArrayRef,
            ),
            (
                "topic3",
                Arc::new(StringArray::from(vec![None::<&str>; rows])) as ArrayRef,
            ),
            (
                "data",
                Arc::new(StringArray::from(vec![Some("0x"); rows])) as ArrayRef,
            ),
        ])
        .expect("log rows")
    }

    /// Parse and normalize the logs `filters` select from `batch`, for a
    /// block whose payload holds `transaction_count` transactions.
    fn block_42_log_frames(
        batch: &RecordBatch,
        filters: &FilterSet,
        transaction_count: u32,
    ) -> Result<Vec<BlockFrame>, XatuError> {
        let range = BlockRange::single(BlockNumber(42));
        let mut row_indices = BTreeMap::new();
        let mut logs = BTreeMap::new();
        parse_generic_logs(
            batch,
            range,
            filters,
            LogFieldSet::ALL,
            &mut row_indices,
            &mut logs,
        )?;
        let hash = BlockHash::new([0x42; 32]);
        normalize_generic_frames(GenericNormalizationInputs {
            range,
            kind: GenericProjectionKind::Logs,
            include_header: false,
            filters,
            execution_blocks: &BTreeMap::from([(
                42,
                GenericExecutionBlockRow {
                    hash,
                    timestamp: 1_700_000_000,
                },
            )]),
            beacon_blocks: &BTreeMap::from([(
                42,
                GenericBeaconBlockRow {
                    slot: None,
                    hash,
                    parent_hash: BlockHash::ZERO,
                    timestamp: 1_700_000_000,
                    transaction_count,
                    fee_recipient: Address::new([0x0f; 20]),
                    gas_limit: 30_000_000,
                    gas_used: 104_000,
                    base_fee_per_gas: quantity_from_u64(7),
                    blob_gas_used: None,
                    excess_blob_gas: None,
                },
            )]),
            row_indices,
            transactions: BTreeMap::new(),
            receipts: None,
            logs,
            withdrawals: None,
            provenance: &[],
        })
    }

    #[test]
    fn log_rows_of_a_block_have_no_gaps() {
        let other_contract = FilterSet {
            scope: FilterScope {
                addresses: vec![Address::new([0x99; 20])],
                ..FilterScope::default()
            },
            ..FilterSet::default()
        };
        for filters in [FilterSet::default(), other_contract] {
            block_42_log_frames(&block_42_log_rows(&[0, 1, 2]), &filters, 1).expect("every log");
            block_42_log_frames(&block_42_log_rows(&[]), &filters, 1)
                .expect("a block without logs");
            // An omitted log row leaves a gap in the log indices.
            for gap in [&[0, 2][..], &[1, 2]] {
                assert!(
                    matches!(
                        block_42_log_frames(&block_42_log_rows(gap), &filters, 1),
                        Err(XatuError::IncompleteRange {
                            table: XatuTable::CanonicalExecutionLogs,
                            ..
                        })
                    ),
                    "{gap:?} {filters:?}"
                );
            }
        }
    }

    #[test]
    fn a_block_of_many_transactions_without_log_rows_is_incomplete() {
        // Xatu publishes no log count, so a block whose log rows are all
        // missing looked like one that logged nothing. Of 279,829 sampled
        // blocks with transactions since 2022, the four without logs held
        // one to three transactions.
        let other_contract = FilterSet {
            scope: FilterScope {
                addresses: vec![Address::new([0x99; 20])],
                ..FilterScope::default()
            },
            ..FilterSet::default()
        };
        for filters in [FilterSet::default(), other_contract] {
            assert!(
                matches!(
                    block_42_log_frames(&block_42_log_rows(&[]), &filters, 8),
                    Err(XatuError::IncompleteLogs { .. })
                ),
                "{filters:?}"
            );
            block_42_log_frames(&block_42_log_rows(&[]), &filters, 3)
                .expect("a small block without logs");
            block_42_log_frames(&block_42_log_rows(&[0]), &filters, 8)
                .expect("a large block with its logs");
        }
    }

    #[test]
    fn slim_log_projection_omits_transaction_hash_unless_the_filter_needs_it() {
        let filters = FilterSet::default();
        assert!(!generic_log_columns(LogFieldSet::NONE, &filters).contains(&"transaction_hash"));
        assert!(generic_log_columns(LogFieldSet::ALL, &filters).contains(&"transaction_hash"));

        let mut hash_filter = FilterSet::default();
        hash_filter.scope.transaction_hashes = vec![TransactionHash::new([0x11; 32])];
        assert!(generic_log_columns(LogFieldSet::NONE, &hash_filter).contains(&"transaction_hash"));
    }

    #[test]
    fn clickhouse_uint128_gas_price_is_decoded_without_narrowing() {
        let value = (u128::from(u64::MAX) << 32) | 0x0102_0304;
        let little_endian = value.to_le_bytes();
        let gas_price = FixedSizeBinaryArray::try_from_iter([little_endian.as_slice()].into_iter())
            .expect("array");
        let batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new(
                "gas_price",
                DataType::FixedSizeBinary(16),
                false,
            )])),
            vec![Arc::new(gas_price)],
        )
        .expect("batch");

        let decoded = required_quantity_compatible(&batch, "gas_price", 0).expect("decode UInt128");
        let mut expected = [0_u8; 32];
        expected[16..].copy_from_slice(&value.to_be_bytes());
        assert_eq!(decoded, Quantity::new(expected));
    }

    #[test]
    fn legacy_uint64_gas_price_remains_compatible() {
        let value = 12_345_678_901_u64;
        let batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new(
                "gas_price",
                DataType::UInt64,
                false,
            )])),
            vec![Arc::new(UInt64Array::from(vec![value]))],
        )
        .expect("batch");

        assert_eq!(
            required_quantity_compatible(&batch, "gas_price", 0).expect("decode UInt64"),
            quantity_from_u64(value)
        );
    }

    fn dencun_transaction_sizes() -> Vec<TransactionSizeRow> {
        [
            (2, 352),
            (2, 193),
            (0, 368),
            (2, 1_190),
            (0, 172),
            (2, 987),
            (0, 171),
            (2, 280),
            (2, 181),
            (0, 205),
            (0, 977),
            (2, 3_097),
            (0, 433),
            (0, 111),
            (2, 441),
            (0, 175),
            (2, 946),
            (2, 960),
            (2, 852),
            (0, 112),
            (0, 175),
            (2, 313),
            (2, 505),
            (2, 505),
            (0, 109),
            (2, 119),
            (2, 566),
            (2, 117),
            (2, 1_718),
            (2, 181),
            (2, 348),
            (2, 376),
            (2, 121),
            (2, 120),
            (2, 117),
            (2, 179),
            (2, 733),
            (2, 180),
            (2, 214),
            (2, 214),
            (2, 182),
            (2, 179),
            (2, 179),
            (2, 179),
            (2, 214),
            (2, 214),
            (2, 179),
            (2, 440),
            (2, 179),
            (2, 214),
            (2, 214),
            (2, 119),
            (2, 180),
            (2, 117),
            (2, 696),
            (2, 118),
            (2, 2_584),
            (2, 180),
            (2, 121),
            (2, 117),
            (2, 117),
            (2, 117),
            (2, 117),
            (2, 117),
            (2, 119),
            (2, 117),
            (2, 117),
            (2, 117),
            (2, 117),
            (2, 122),
            (3, 150),
            (2, 768),
            (2, 179),
            (2, 759),
            (2, 116),
            (2, 1_175),
            (2, 1_173),
            (2, 2_314),
            (2, 115),
        ]
        .into_iter()
        .map(|(transaction_type, size_bytes)| TransactionSizeRow {
            transaction_type,
            size_bytes,
        })
        .collect()
    }

    const DENCUN_BLOCK: u64 = 19_426_589;
    const DENCUN_SLOT: u64 = 8_626_181;

    /// The withdrawal rows of Dencun block 19,426,589, truncated or extended
    /// to `count`.
    fn dencun_withdrawals(count: u64) -> Vec<Withdrawal> {
        (0..count)
            .map(|offset| Withdrawal {
                index: 38_266_054 + offset,
                validator_index: 1_268_201 + offset,
                address: Address::new([0; 20]),
                amount_gwei: if offset == 15 { 60_026_761 } else { 16_025_579 },
            })
            .collect()
    }

    fn dencun_blocks(hash: BlockHash) -> (ExecutionBlockRow, BeaconBlockRow) {
        let execution = ExecutionBlockRow {
            number: DENCUN_BLOCK,
            hash,
            timestamp: 1_710_338_159,
            gas_used: 7_155_950,
            extra_data: vec![0; 11],
            base_fee_per_gas: 55_745_530_424,
        };
        let beacon = BeaconBlockRow {
            slot: DENCUN_SLOT,
            number: execution.number,
            hash: execution.hash,
            parent_hash: BlockHash::ZERO,
            timestamp: execution.timestamp,
            consensus_size_bytes: 148_616,
            fork: ExecutionBlockFork::Cancun,
            fee_recipient: Address::new([0x0f; 20]),
            base_fee_per_gas: quantity_from_u64(execution.base_fee_per_gas),
            blob_gas_used: 131_072,
            excess_blob_gas: 0,
            gas_limit: 30_000_000,
            gas_used: execution.gas_used,
            transaction_count: 79,
            transactions_total_bytes: 33_644,
        };
        (execution, beacon)
    }

    /// Normalize Dencun block 19,426,589 with one blob transaction and the
    /// given withdrawal rows.
    fn dencun_blob_frames(
        withdrawals: &BTreeMap<u64, Vec<Withdrawal>>,
    ) -> Result<Vec<BlockFrame>, XatuError> {
        dencun_blob_frames_with(withdrawals, true)
    }

    /// [`dencun_blob_frames`], with or without the blob transaction's
    /// execution row.
    fn dencun_blob_frames_with(
        withdrawals: &BTreeMap<u64, Vec<Withdrawal>>,
        execution_row: bool,
    ) -> Result<Vec<BlockFrame>, XatuError> {
        let transaction_hash = TransactionHash::new([0x33; 32]);
        let (execution, beacon) = dencun_blocks(BlockHash::new([0x11; 32]));
        normalize_frames(NormalizationInputs {
            range: BlockRange::single(BlockNumber(DENCUN_BLOCK)),
            execution_blocks: &BTreeMap::from([(DENCUN_BLOCK, execution)]),
            beacon_blocks: &BTreeMap::from([(DENCUN_BLOCK, beacon)]),
            beacon_transactions: vec![BeaconTransactionRow {
                slot: DENCUN_SLOT,
                index: 60,
                hash: transaction_hash,
                from: Address::new([0x44; 20]),
                to: Some(Address::new([0x55; 20])),
                gas_limit: 21_000,
                size_bytes: 150,
                blob_gas: 131_072,
                max_fee_per_blob_gas: quantity_from_u64(1),
                blob_hashes: vec![BlockHash::new([0x66; 32])],
            }],
            transaction_sizes: &BTreeMap::from([(DENCUN_SLOT, dencun_transaction_sizes())]),
            withdrawals,
            execution_transactions: &BTreeMap::from_iter(execution_row.then_some((
                transaction_hash,
                ExecutionTransactionRow {
                    block_number: DENCUN_BLOCK,
                    index: 60,
                    hash: transaction_hash,
                    nonce: 7,
                    value: quantity_from_u64(0),
                    gas_used: 21_000,
                    gas_price: quantity_from_u64(1),
                    success: true,
                },
            ))),
            provenance: &[],
        })
    }

    /// Normalize `blocks` blocks from Dencun block 19,426,589, each with one
    /// blob transaction and a full withdrawal payload; the transactions of
    /// the blocks at offsets in `missing` lack their execution row.
    fn blob_chunk_frames(blocks: u64, missing: &[u64]) -> Result<Vec<BlockFrame>, XatuError> {
        let mut execution_blocks = BTreeMap::new();
        let mut beacon_blocks = BTreeMap::new();
        let mut beacon_transactions = Vec::new();
        let mut transaction_sizes = BTreeMap::new();
        let mut withdrawals = BTreeMap::new();
        let mut execution_transactions = BTreeMap::new();
        for offset in 0..blocks {
            let number = DENCUN_BLOCK + offset;
            let slot = DENCUN_SLOT + offset;
            let byte = u8::try_from(offset).expect("offset");
            let (mut execution, mut beacon) = dencun_blocks(BlockHash::new([byte; 32]));
            execution.number = number;
            beacon.number = number;
            beacon.slot = slot;
            beacon.transaction_count = 1;
            beacon.transactions_total_bytes = 150;
            execution_blocks.insert(number, execution);
            beacon_blocks.insert(number, beacon);
            let hash = TransactionHash::new([0x30 + byte; 32]);
            beacon_transactions.push(BeaconTransactionRow {
                slot,
                index: 0,
                hash,
                from: Address::new([0x44; 20]),
                to: Some(Address::new([0x55; 20])),
                gas_limit: 21_000,
                size_bytes: 150,
                blob_gas: 131_072,
                max_fee_per_blob_gas: quantity_from_u64(1),
                blob_hashes: vec![BlockHash::new([0x66; 32])],
            });
            transaction_sizes.insert(
                slot,
                vec![TransactionSizeRow {
                    transaction_type: 3,
                    size_bytes: 150,
                }],
            );
            let payload = dencun_withdrawals(16)
                .into_iter()
                .map(|row| Withdrawal {
                    index: row.index + 16 * offset,
                    ..row
                })
                .collect::<Vec<_>>();
            withdrawals.insert(slot, payload);
            if !missing.contains(&offset) {
                let row = ExecutionTransactionRow {
                    block_number: number,
                    index: 0,
                    hash,
                    nonce: 7,
                    value: quantity_from_u64(0),
                    gas_used: 21_000,
                    gas_price: quantity_from_u64(1),
                    success: true,
                };
                execution_transactions.insert(hash, row);
            }
        }
        normalize_frames(NormalizationInputs {
            range: BlockRange::new(
                BlockNumber(DENCUN_BLOCK),
                BlockNumber(DENCUN_BLOCK + blocks - 1),
            )
            .expect("range"),
            execution_blocks: &execution_blocks,
            beacon_blocks: &beacon_blocks,
            beacon_transactions,
            transaction_sizes: &transaction_sizes,
            withdrawals: &withdrawals,
            execution_transactions: &execution_transactions,
            provenance: &[],
        })
    }

    #[test]
    fn a_blob_hole_names_every_block_from_its_first_to_its_last() {
        assert_eq!(blob_chunk_frames(4, &[]).map(|frames| frames.len()), Ok(4));
        let block = |offset| BlockNumber(DENCUN_BLOCK + offset);
        for (missing, first, last) in [(&[1, 2], 1, 2), (&[2, 3], 2, 3)] {
            assert_eq!(
                blob_chunk_frames(4, missing).err(),
                Some(XatuError::IncompleteRange {
                    table: XatuTable::CanonicalExecutionTransaction,
                    range: BlockRange::new(block(first), block(last)).expect("range"),
                    expected: 2,
                    actual: 0,
                }),
                "{missing:?}"
            );
        }
    }

    #[test]
    fn a_blob_without_its_execution_row_is_an_incomplete_range() {
        // Xatu can lack execution rows, as for 24,695,859–24,695,890. An
        // incomplete range sends the job to the next source; a corrupt
        // one would fail it.
        let withdrawals = dencun_slot_withdrawals(dencun_withdrawals(16));
        assert!(matches!(
            dencun_blob_frames_with(&withdrawals, false),
            Err(XatuError::IncompleteRange {
                table: XatuTable::CanonicalExecutionTransaction,
                expected: 1,
                actual: 0,
                ..
            })
        ));
    }

    #[test]
    fn beacon_blocks_after_fulu_are_an_unsupported_fork() {
        // Xatu's Gloas rows leave every execution payload column empty.
        // Skipped as payload-less, they would read as a hole in every chunk
        // after the fork.
        let batch = |version: &str| {
            RecordBatch::try_from_iter(vec![
                (
                    "block_version",
                    Arc::new(BinaryArray::from_vec(vec![version.as_bytes()])) as ArrayRef,
                ),
                (
                    "execution_payload_block_number",
                    Arc::new(UInt32Array::from(vec![None])) as ArrayRef,
                ),
            ])
            .expect("beacon block batch")
        };
        let range = BlockRange::single(BlockNumber(11_856_337));
        for version in ["phase0", "fulu"] {
            assert_eq!(
                parse_beacon_blocks(&batch(version), range, &mut BTreeMap::new()).ok(),
                Some(0)
            );
            assert_eq!(
                parse_generic_beacon_blocks(&batch(version), range, &mut BTreeMap::new()).ok(),
                Some(0)
            );
        }
        assert!(matches!(
            parse_beacon_blocks(&batch("gloas"), range, &mut BTreeMap::new()),
            Err(XatuError::UnsupportedFork(version)) if version == "gloas"
        ));
        assert!(matches!(
            parse_generic_beacon_blocks(&batch("gloas"), range, &mut BTreeMap::new()),
            Err(XatuError::UnsupportedFork(version)) if version == "gloas"
        ));
    }

    #[tokio::test]
    #[allow(clippy::too_many_lines)]
    async fn generic_projections_read_beacon_slots_only_for_withdrawals() {
        let numbers = |values: Vec<u64>| Arc::new(UInt64Array::from(values)) as ArrayRef;
        let texts =
            |value: String, rows: usize| Arc::new(StringArray::from(vec![value; rows])) as ArrayRef;
        let little_endian = |values: Vec<u8>| {
            Arc::new(
                FixedSizeBinaryArray::try_from_iter(values.into_iter().map(|value| {
                    let mut bytes = vec![0_u8; 32];
                    bytes[0] = value;
                    bytes
                }))
                .expect("little-endian values"),
            ) as ArrayRef
        };
        let hash = format!("0x{}", "11".repeat(32));
        // Block 0 is slot 9,000,000 on 2024-07-03; slots 8,999,999 and
        // 9,000,001 prove its withdrawals complete.
        let objects = [
            (
                EXECUTION_BLOCK_OBJECT,
                parquet_object(vec![
                    (
                        "block_date_time",
                        Arc::new(TimestampMillisecondArray::from(vec![1_720_000_000_000_i64]))
                            as ArrayRef,
                    ),
                    ("block_number", numbers(vec![0])),
                    ("block_hash", texts(hash.clone(), 1)),
                ]),
            ),
            (
                "canonical_beacon_block/2024/7/3.parquet",
                parquet_object(vec![
                    (
                        "block_version",
                        Arc::new(BinaryArray::from_vec(vec![b"deneb".as_slice()])) as ArrayRef,
                    ),
                    ("slot", numbers(vec![9_000_000])),
                    ("slot_start_date_time", numbers(vec![1_720_000_000])),
                    ("execution_payload_block_hash", texts(hash, 1)),
                    ("execution_payload_block_number", numbers(vec![0])),
                    (
                        "execution_payload_parent_hash",
                        texts(format!("0x{}", "22".repeat(32)), 1),
                    ),
                    ("execution_payload_transactions_count", numbers(vec![0])),
                    (
                        "execution_payload_fee_recipient",
                        texts(format!("0x{}", "96".repeat(20)), 1),
                    ),
                    ("execution_payload_gas_limit", numbers(vec![30_000_000])),
                    ("execution_payload_gas_used", numbers(vec![0])),
                    ("execution_payload_base_fee_per_gas", little_endian(vec![7])),
                    ("execution_payload_blob_gas_used", numbers(vec![0])),
                    ("execution_payload_excess_blob_gas", numbers(vec![0])),
                ]),
            ),
            (
                "canonical_beacon_block_withdrawal/2024/7/3.parquet",
                parquet_object(vec![
                    ("slot", numbers(vec![8_999_999, 9_000_000, 9_000_001])),
                    ("withdrawal_index", numbers(vec![6, 7, 8])),
                    (
                        "withdrawal_validator_index",
                        numbers(vec![1_006, 1_007, 1_008]),
                    ),
                    (
                        "withdrawal_address",
                        texts(format!("0x{}", "77".repeat(20)), 3),
                    ),
                    ("withdrawal_amount", little_endian(vec![30, 35, 40])),
                ]),
            ),
        ];
        let store = Arc::new(RecordingStore::default());
        for (location, object) in objects {
            store
                .put(&ObjectPath::from(location), object.into())
                .await
                .expect("put");
        }
        let projector = XatuBlobsProjector::new(XatuCatalog::with_store(
            crate::XatuCatalogConfig::default(),
            Arc::clone(&store) as Arc<dyn ObjectStore>,
        ));
        let header = CapabilitySet::of(Capability::Header);
        for groups in [header, header.with(Capability::Withdrawals)] {
            let projection = projector
                .project_generic(
                    BlockRange::single(BlockNumber(0)),
                    GenericProjectionKind::Headers,
                    &FilterSet::default(),
                    LogFieldSet::NONE,
                    groups,
                    test_budget(4),
                    8_192,
                    CancellationToken::new(),
                )
                .await
                .expect("projection");
            let withdrawals = groups.contains(Capability::Withdrawals);
            let beacon = projection
                .metrics
                .objects
                .iter()
                .find(|object| object.table == XatuTable::CanonicalBeaconBlock)
                .expect("beacon object");
            assert_eq!(
                beacon
                    .selected_columns
                    .iter()
                    .any(|column| column == "slot"),
                withdrawals,
                "{groups:?}"
            );
            let expected = withdrawals.then(|| {
                vec![Withdrawal {
                    index: 7,
                    validator_index: 1_007,
                    address: Address::new([0x77; 20]),
                    amount_gwei: 35,
                }]
            });
            assert_eq!(
                projection.frames[0].withdrawals.as_present(),
                expected.as_ref(),
                "{groups:?}"
            );
            let header = projection.frames[0].header.as_present().expect("header");
            assert_eq!(header.fee_recipient, Some(Address::new([0x96; 20])));
            assert_eq!(header.base_fee_per_gas, Some(quantity_from_u64(7)));
        }
    }

    fn dencun_slot_withdrawals(rows: Vec<Withdrawal>) -> BTreeMap<u64, Vec<Withdrawal>> {
        BTreeMap::from([(DENCUN_SLOT, rows)])
    }

    #[test]
    fn dencun_execution_block_size_matches_verified_raw_block() {
        let transaction_sizes = dencun_transaction_sizes();
        assert_eq!(
            transaction_sizes
                .iter()
                .map(|transaction| u64::from(transaction.size_bytes))
                .sum::<u64>(),
            33_644
        );
        let (execution, beacon) = dencun_blocks(BlockHash::ZERO);

        assert_eq!(
            execution_block_rlp_len(
                &execution,
                &beacon,
                &transaction_sizes,
                &dencun_withdrawals(16)
            )
            .expect("exact size"),
            34_975
        );
    }

    #[test]
    fn blob_block_sizes_need_every_withdrawal_row_and_at_most_sixteen() {
        dencun_blob_frames(&dencun_slot_withdrawals(dencun_withdrawals(16)))
            .expect("the verified block");
        // Audit M-H8: missing rows were read as a block without withdrawals,
        // which understated its size.
        assert!(
            matches!(
                dencun_blob_frames(&BTreeMap::new()),
                Err(XatuError::IncompleteWithdrawals { .. })
            ),
            "a slot without withdrawal rows"
        );
        assert!(
            matches!(
                dencun_blob_frames(&dencun_slot_withdrawals(dencun_withdrawals(17))),
                Err(XatuError::Data(_))
            ),
            "more withdrawals than a payload holds"
        );
        let mut gap = dencun_withdrawals(16);
        gap[3].index += 100;
        assert!(
            matches!(
                dencun_blob_frames(&dencun_slot_withdrawals(gap)),
                Err(XatuError::IncompleteWithdrawals { .. })
            ),
            "non-consecutive withdrawal indices"
        );
        let mut duplicate = dencun_withdrawals(16);
        duplicate[3].index = duplicate[2].index;
        assert!(
            matches!(
                dencun_blob_frames(&dencun_slot_withdrawals(duplicate)),
                Err(XatuError::Data(_))
            ),
            "a duplicated withdrawal row"
        );
    }

    #[test]
    fn blob_receipts_declare_the_predicate_of_their_transactions() {
        let frames = dencun_blob_frames(&dencun_slot_withdrawals(dencun_withdrawals(16)))
            .expect("normalized blob frame");

        let frame = &frames[0];
        let Material::Filtered {
            scope: transaction_scope,
            ..
        } = &frame.transactions
        else {
            panic!("blob transactions are a filtered projection");
        };
        let Material::Filtered {
            value: receipts,
            scope: receipt_scope,
            ..
        } = &frame.receipts
        else {
            panic!("blob receipts are a filtered projection");
        };
        assert_eq!(receipts.len(), 1);
        assert_eq!(receipt_scope, transaction_scope);
        // The blobs processor's requirement filter.
        let blob_transactions = FilterScope {
            transaction_types: vec![3],
            ..FilterScope::default()
        };
        assert!(receipt_scope.covers_at(&blob_transactions, frame.block.number));
    }

    #[tokio::test]
    async fn weak_etags_are_refused_before_any_range_read() {
        let store = Arc::new(RecordingStore {
            weak_e_tags: true,
            ..RecordingStore::default()
        });
        let object = stored_object(
            &store,
            parquet_object(vec![(
                "block_number",
                Arc::new(UInt64Array::from(vec![7])) as ArrayRef,
            )]),
        )
        .await;
        let error = read_projected(
            Arc::clone(&store) as Arc<dyn ObjectStore>,
            &object,
            &["block_number"],
            &OpenBudget::new(test_budget(4)),
            8_192,
            &CancellationToken::new(),
            rows,
        )
        .await
        .expect_err("a weak ETag cannot pin a read");
        // Review M4: If-Match compares strongly, so a weak ETag failed every
        // read with a precondition error that looked transient.
        assert!(error.to_string().contains("weak ETag"), "{error}");
        assert_eq!(store.peak_in_flight.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn an_unpublished_object_is_reported_as_not_published() {
        let store = Arc::new(RecordingStore::default());
        let error = read_projected(
            Arc::clone(&store) as Arc<dyn ObjectStore>,
            &execution_block_object(),
            &["block_number"],
            &OpenBudget::new(test_budget(4)),
            8_192,
            &CancellationToken::new(),
            rows,
        )
        .await
        .expect_err("an object the store does not hold");
        // Xatu answers 404 for an object it has not published yet, which
        // read as an unavailable source.
        assert_eq!(
            error,
            XatuError::NotPublished {
                location: EXECUTION_BLOCK_OBJECT.to_owned(),
            }
        );
        assert_eq!(store.requested_bytes.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn an_object_removed_mid_read_is_reported_as_not_published() {
        let store = Arc::new(RecordingStore::default());
        let object = stored_object(
            &store,
            parquet_object(vec![(
                "block_number",
                Arc::new(UInt64Array::from_iter_values(0..1_000)) as ArrayRef,
            )]),
        )
        .await;
        *store.removal.lock().expect("removal lock") =
            Some(ObjectPath::from(EXECUTION_BLOCK_OBJECT));
        let error = read_projected(
            Arc::clone(&store) as Arc<dyn ObjectStore>,
            &object,
            &["block_number"],
            &OpenBudget::new(test_budget(4)),
            8_192,
            &CancellationToken::new(),
            rows,
        )
        .await
        .expect_err("a range read of a removed object");
        assert_eq!(
            error,
            XatuError::NotPublished {
                location: EXECUTION_BLOCK_OBJECT.to_owned(),
            }
        );
    }

    #[tokio::test]
    async fn probes_flag_objects_whose_reads_cannot_be_pinned() {
        assert_eq!(crate::catalog::pinning_problem(Some("\"8e7c\"")), None);
        assert!(
            crate::catalog::pinning_problem(None)
                .is_some_and(|problem| problem.contains("no ETag"))
        );
        let store = Arc::new(RecordingStore {
            weak_e_tags: true,
            ..RecordingStore::default()
        });
        let object = stored_object(
            &store,
            parquet_object(vec![(
                "block_number",
                Arc::new(UInt64Array::from(vec![7])) as ArrayRef,
            )]),
        )
        .await;
        let catalog = XatuCatalog::with_store(
            crate::XatuCatalogConfig::default(),
            Arc::clone(&store) as Arc<dyn ObjectStore>,
        );
        let report = catalog.inspect(vec![object], 1).await.expect("inspection");
        // Review M4: the probe neither required nor judged the ETag.
        assert_eq!(report.objects[0].e_tag.as_deref(), Some("W/\"0\""));
        assert!(!report.is_valid());
        assert!(
            report
                .failures
                .iter()
                .any(|failure| failure.error.contains("weak ETag")),
            "{:?}",
            report.failures
        );
    }

    /// Normalize three consecutive blocks without transactions whose slots
    /// hold withdrawal rows with the given indices.
    fn withdrawal_frames(slots: [&[u64]; 3]) -> Result<Vec<BlockFrame>, XatuError> {
        withdrawal_frames_between(None, slots, None)
    }

    fn withdrawal_row(index: u64) -> Withdrawal {
        Withdrawal {
            index,
            validator_index: index,
            address: Address::new([0; 20]),
            amount_gwei: 1,
        }
    }

    /// [`withdrawal_frames`], with the chunk's nearest outside slots holding
    /// the withdrawal index `before` its first slot and `after` its last.
    fn withdrawal_frames_between(
        before: Option<u64>,
        slots: [&[u64]; 3],
        after: Option<u64>,
    ) -> Result<Vec<BlockFrame>, XatuError> {
        let first_block = 20_000_000;
        let first_slot = 9_000_000;
        let mut execution_blocks = BTreeMap::new();
        let mut beacon_blocks = BTreeMap::new();
        let mut withdrawals = BTreeMap::new();
        if let Some(index) = before {
            withdrawals.insert(first_slot - 2, vec![withdrawal_row(index)]);
        }
        if let Some(index) = after {
            withdrawals.insert(first_slot + 4, vec![withdrawal_row(index)]);
        }
        for (offset, indices) in (0_u64..).zip(slots) {
            let (mut execution, mut beacon) =
                dencun_blocks(BlockHash::new([u8::try_from(offset).expect("offset"); 32]));
            execution.number = first_block + offset;
            beacon.number = execution.number;
            beacon.slot = first_slot + offset;
            beacon.transaction_count = 0;
            beacon.transactions_total_bytes = 0;
            if !indices.is_empty() {
                withdrawals.insert(
                    beacon.slot,
                    indices.iter().copied().map(withdrawal_row).collect(),
                );
            }
            execution_blocks.insert(execution.number, execution);
            beacon_blocks.insert(beacon.number, beacon);
        }
        normalize_frames(NormalizationInputs {
            range: BlockRange::new(BlockNumber(first_block), BlockNumber(first_block + 2))
                .expect("range"),
            execution_blocks: &execution_blocks,
            beacon_blocks: &beacon_blocks,
            beacon_transactions: Vec::new(),
            transaction_sizes: &BTreeMap::new(),
            withdrawals: &withdrawals,
            execution_transactions: &BTreeMap::new(),
            provenance: &[],
        })
    }

    fn indices(range: std::ops::Range<u64>) -> Vec<u64> {
        range.collect()
    }

    #[test]
    fn a_slot_between_consecutive_withdrawal_indices_had_none() {
        // Review I2: a block without withdrawals failed its chunk forever.
        let frames = withdrawal_frames([&indices(0..16), &[], &indices(16..32)])
            .expect("withdrawal indices continue across the empty slot");
        assert_eq!(frames.len(), 3);
    }

    #[test]
    fn a_truncated_withdrawal_slot_leaves_its_chunk_incomplete() {
        // Review I2: ten of sixteen rows passed, understating the block size.
        let error = withdrawal_frames([&indices(0..10), &indices(16..32), &indices(32..48)])
            .expect_err("indices 10 to 15 are missing");
        assert!(
            matches!(error, XatuError::IncompleteWithdrawals { .. }),
            "{error}"
        );
    }

    #[test]
    fn withdrawal_rows_that_cannot_be_proven_complete_leave_their_chunk_incomplete() {
        for (name, slots) in [
            (
                "an index gap across an empty slot",
                [indices(0..16), Vec::new(), indices(20..36)],
            ),
            (
                "an empty first slot",
                [Vec::new(), indices(0..16), indices(16..32)],
            ),
            (
                "an empty last slot",
                [indices(0..16), indices(16..32), Vec::new()],
            ),
            ("no rows at all", [Vec::new(), Vec::new(), Vec::new()]),
        ] {
            let error = withdrawal_frames([&slots[0], &slots[1], &slots[2]]).expect_err(name);
            assert!(
                matches!(error, XatuError::IncompleteWithdrawals { .. }),
                "{name}: {error}"
            );
        }
    }

    #[test]
    fn blob_receipts_do_not_stand_in_for_logs() {
        let frames = dencun_blob_frames(&dencun_slot_withdrawals(dencun_withdrawals(16)))
            .expect("normalized blob frame");
        let requirement = |capabilities| leani_processor_api::DataRequirement {
            capabilities,
            log_fields: LogFieldSet::NONE,
            allow_filtered: true,
            filter: FilterScope {
                transaction_types: vec![3],
                ..FilterScope::default()
            },
            minimum_finality: Finality::Finalized,
            sparse: false,
        };
        let blobs = [
            Capability::Header,
            Capability::Body,
            Capability::Senders,
            Capability::BlobFields,
            Capability::BlockSize,
            Capability::ReceiptOutcome,
        ]
        .into_iter()
        .collect();
        assert_eq!(requirement(blobs).validate_frame(&frames[0]), Ok(()));
        // The bundles promise calldata the blobs projection lacks.
        let bundles = CapabilitySet::of(Capability::Header)
            .with(Capability::Transactions)
            .with(Capability::Receipts);
        assert_eq!(
            requirement(bundles).validate_frame(&frames[0]),
            Err("transactions lack calldata")
        );
        // Task 4 carry-forward: receipts derive logs, but Xatu projects no
        // logs into its blob receipts.
        assert!(
            requirement(CapabilitySet::of(Capability::Logs))
                .validate_frame(&frames[0])
                .is_err(),
            "logs of blob transactions derived from receipts without logs"
        );
    }

    #[test]
    fn execution_size_fork_rules_fail_closed() {
        assert_eq!(
            parse_execution_block_fork(b"deneb").expect("Deneb"),
            ExecutionBlockFork::Cancun
        );
        assert_eq!(
            parse_execution_block_fork(b"fulu").expect("Fulu"),
            ExecutionBlockFork::Prague
        );
        assert!(parse_execution_block_fork(b"unknown-future-fork").is_err());
    }

    #[test]
    fn truncated_withdrawals_at_the_edges_of_a_one_block_chunk_stay_incomplete() {
        let size = |frames: Vec<BlockFrame>| {
            frames[0]
                .header
                .as_present()
                .expect("header")
                .size_bytes
                .expect("size")
        };
        assert_eq!(
            size(
                dencun_blob_frames(&dencun_slot_withdrawals(dencun_withdrawals(16)))
                    .expect("all sixteen rows")
            ),
            34_975
        );
        // External review F3: without its last row the block measured 34,939
        // bytes, and without its first 34,940; both passed.
        for (name, rows) in [
            ("the last row missing", dencun_withdrawals(15)),
            (
                "the first row missing",
                dencun_withdrawals(16).into_iter().skip(1).collect(),
            ),
        ] {
            let result = dencun_blob_frames(&dencun_slot_withdrawals(rows));
            assert!(
                matches!(result, Err(XatuError::IncompleteWithdrawals { .. })),
                "{name}: {:?}",
                result.map(size)
            );
        }
    }

    #[test]
    fn neighbouring_slots_prove_the_withdrawals_at_the_chunk_edges() {
        // External review F3: a block without withdrawals at either edge of a
        // chunk failed it, whatever the slots around the chunk showed.
        for (name, before, slots, after) in [
            (
                "an empty first slot",
                Some(99),
                [Vec::new(), indices(100..116), indices(116..132)],
                None,
            ),
            (
                "an empty last slot",
                None,
                [indices(100..116), indices(116..132), Vec::new()],
                Some(132),
            ),
            (
                "no withdrawals at all",
                Some(99),
                [Vec::new(), Vec::new(), Vec::new()],
                Some(100),
            ),
            (
                "short payloads at both edges",
                Some(99),
                [indices(100..110), indices(110..126), indices(126..130)],
                Some(130),
            ),
        ] {
            let frames =
                withdrawal_frames_between(before, [&slots[0], &slots[1], &slots[2]], after)
                    .unwrap_or_else(|error| panic!("{name}: {error}"));
            assert_eq!(frames.len(), 3, "{name}");
        }
    }

    #[test]
    fn chunk_edges_without_neighbouring_evidence_stay_incomplete() {
        for (name, before, slots, after) in [
            (
                "an empty first slot after an index gap",
                Some(98),
                [Vec::new(), indices(100..116), indices(116..132)],
                None,
            ),
            (
                "an empty last slot before an index gap",
                None,
                [indices(100..116), indices(116..132), Vec::new()],
                Some(133),
            ),
            (
                "a short first slot without an earlier slot",
                None,
                [indices(101..116), indices(116..132), indices(132..148)],
                None,
            ),
            (
                "a short last slot without a later slot",
                None,
                [indices(100..116), indices(116..132), indices(132..147)],
                None,
            ),
            (
                "a short last slot before an index gap",
                None,
                [indices(100..116), indices(116..132), indices(132..147)],
                Some(148),
            ),
        ] {
            let error = withdrawal_frames_between(before, [&slots[0], &slots[1], &slots[2]], after)
                .expect_err(name);
            assert!(
                matches!(error, XatuError::IncompleteWithdrawals { .. }),
                "{name}: {error}"
            );
        }
    }

    /// Normalize headerless blocks 40 and 41, at slots 100 and 101, with
    /// `withdrawals`.
    fn generic_withdrawal_frames(
        withdrawals: &BTreeMap<u64, Vec<Withdrawal>>,
    ) -> Result<Vec<BlockFrame>, XatuError> {
        let blocks = [(40_u64, 100_u64), (41, 101)];
        let hash = |number: u64| BlockHash::new([u8::try_from(number).unwrap_or(u8::MAX); 32]);
        normalize_generic_frames(GenericNormalizationInputs {
            range: BlockRange::new(BlockNumber(40), BlockNumber(41)).expect("range"),
            kind: GenericProjectionKind::Headers,
            include_header: false,
            filters: &FilterSet::default(),
            execution_blocks: &blocks
                .iter()
                .map(|&(number, _)| {
                    let row = GenericExecutionBlockRow {
                        hash: hash(number),
                        timestamp: 1_700_000_000,
                    };
                    (number, row)
                })
                .collect(),
            beacon_blocks: &blocks
                .iter()
                .map(|&(number, slot)| {
                    let row = GenericBeaconBlockRow {
                        slot: Some(slot),
                        hash: hash(number),
                        parent_hash: BlockHash::ZERO,
                        timestamp: 1_700_000_000,
                        transaction_count: 0,
                        fee_recipient: Address::new([0x0f; 20]),
                        gas_limit: 30_000_000,
                        gas_used: 0,
                        base_fee_per_gas: quantity_from_u64(7),
                        blob_gas_used: None,
                        excess_blob_gas: None,
                    };
                    (number, row)
                })
                .collect(),
            row_indices: BTreeMap::new(),
            transactions: BTreeMap::new(),
            receipts: None,
            logs: BTreeMap::new(),
            withdrawals: Some(withdrawals.clone()),
            provenance: &[],
        })
    }

    #[test]
    fn generic_frames_carry_the_proven_withdrawals_of_their_slots() {
        let row = |index: u64| Withdrawal {
            index,
            validator_index: 1_000 + index,
            address: Address::new([0x77; 20]),
            amount_gwei: 5 * index,
        };
        // Slots 99 and 102, outside the chunk, prove its edges.
        let mut withdrawals = BTreeMap::from([
            (99, vec![row(6)]),
            (100, vec![row(8), row(7)]),
            (101, vec![row(9)]),
            (102, vec![row(10)]),
        ]);
        let frames = generic_withdrawal_frames(&withdrawals).expect("frames");
        assert_eq!(
            frames[0].withdrawals.as_present(),
            Some(&vec![row(7), row(8)])
        );
        assert_eq!(frames[1].withdrawals.as_present(), Some(&vec![row(9)]));
        assert_eq!(
            frames[0].header,
            Material::Missing(MissingReason::NotRequested)
        );

        withdrawals.insert(100, vec![row(7)]);
        assert!(
            matches!(
                generic_withdrawal_frames(&withdrawals),
                Err(XatuError::IncompleteWithdrawals { .. })
            ),
            "index 8 is missing"
        );
    }

    #[test]
    fn withdrawal_parsing_keeps_the_nearest_slot_on_each_side_of_the_chunk() {
        let rows: [(u64, u64); 9] = [
            (5, 1),
            (8, 2),
            (9, 3),
            (9, 4),
            (10, 5),
            (11, 6),
            (12, 7),
            (14, 8),
            (3, 0),
        ];
        let numbers = |values: Vec<u64>| Arc::new(UInt64Array::from(values)) as ArrayRef;
        let fixed = |width: usize| {
            Arc::new(
                FixedSizeBinaryArray::try_from_iter(rows.iter().map(|_| {
                    let mut value = vec![0_u8; width];
                    value[0] = 1;
                    value
                }))
                .expect("fixed-width column"),
            ) as ArrayRef
        };
        let batch = RecordBatch::try_from_iter([
            (
                "slot",
                numbers(rows.iter().map(|(slot, _)| *slot).collect()),
            ),
            (
                "withdrawal_index",
                numbers(rows.iter().map(|(_, index)| *index).collect()),
            ),
            (
                "withdrawal_validator_index",
                numbers(rows.iter().map(|(_, index)| *index).collect()),
            ),
            ("withdrawal_address", fixed(20)),
            ("withdrawal_amount", fixed(8)),
        ])
        .expect("batch");
        let mut output = BTreeMap::new();
        parse_withdrawals(&batch, &BTreeSet::from([10, 11]), &mut output).expect("rows");
        let kept = output
            .iter()
            .map(|(slot, rows)| (*slot, rows.iter().map(|row| row.index).collect()))
            .collect::<Vec<(u64, Vec<u64>)>>();
        // Review 2: rows outside the chunk were dropped, leaving its edges
        // without evidence.
        assert_eq!(
            kept,
            [(9, vec![3, 4]), (10, vec![5]), (11, vec![6]), (12, vec![7])]
        );
    }

    #[tokio::test]
    async fn range_reads_charge_every_requested_byte_to_the_input_budget() {
        let store = Arc::new(RecordingStore::default());
        let padding = vec![0xab; 128 * 1024];
        let object = stored_object(
            &store,
            parquet_object(vec![
                (
                    "block_number",
                    Arc::new(UInt64Array::from(vec![7])) as ArrayRef,
                ),
                (
                    "padding",
                    Arc::new(BinaryArray::from(vec![padding.as_slice()])) as ArrayRef,
                ),
                ("gas_used", Arc::new(UInt64Array::from(vec![8])) as ArrayRef),
            ]),
        )
        .await;
        let mut budget = test_budget(4);
        budget.max_input_bytes = 1_024;
        let open = OpenBudget::new(budget);
        let metrics = read_projected(
            Arc::clone(&store) as Arc<dyn ObjectStore>,
            &object,
            &["block_number", "gas_used"],
            &open,
            8_192,
            &CancellationToken::new(),
            rows,
        )
        .await
        .expect("the footer and the two columns fit the budget");
        let requested =
            u64::try_from(store.requested_bytes.load(Ordering::SeqCst)).expect("requested bytes");
        // External review F4: the 128 KiB between the columns were merged into
        // one request of 131,808 bytes under a 1,024-byte budget, and 711
        // bytes were reported fetched.
        assert!(
            requested <= 1_024,
            "{requested} bytes requested under a 1,024-byte budget"
        );
        assert_eq!(metrics.fetched_bytes, requested);
        assert_eq!(open.input.used(), requested);
        assert!(metrics.projected_compressed_bytes < requested);
    }

    #[tokio::test]
    async fn a_row_group_must_fit_the_resident_budget() {
        let store = Arc::new(RecordingStore::default());
        let numbers = (0..2_048_u64).collect::<Vec<_>>();
        let object = stored_object(
            &store,
            parquet_object(vec![
                (
                    "block_number",
                    Arc::new(UInt64Array::from(numbers.clone())) as ArrayRef,
                ),
                ("gas_used", Arc::new(UInt64Array::from(numbers)) as ArrayRef),
            ]),
        )
        .await;
        let mut budget = test_budget(4);
        budget.max_resident_bytes = 1_024;
        let error = read_projected(
            Arc::clone(&store) as Arc<dyn ObjectStore>,
            &object,
            &["block_number", "gas_used"],
            &OpenBudget::new(budget),
            8_192,
            &CancellationToken::new(),
            rows,
        )
        .await
        .expect_err("the row group's columns exceed what one read may hold");
        // Review I1: a row group was bounded only by what the open may
        // acquire in total.
        assert!(
            matches!(
                error,
                XatuError::Budget {
                    resource: "resident_bytes",
                    limit: 1_024,
                    ..
                }
            ),
            "{error}"
        );
    }

    #[tokio::test]
    async fn row_groups_are_held_one_at_a_time() {
        let store = Arc::new(RecordingStore::default());
        let numbers = (0..2_048_u64).collect::<Vec<_>>();
        let object = stored_object(
            &store,
            parquet_object_in_row_groups(
                vec![
                    (
                        "block_number",
                        Arc::new(UInt64Array::from(numbers.clone())) as ArrayRef,
                    ),
                    ("gas_used", Arc::new(UInt64Array::from(numbers)) as ArrayRef),
                ],
                1_024,
            ),
        )
        .await;
        let read = |budget| {
            let store = Arc::clone(&store) as Arc<dyn ObjectStore>;
            let object = object.clone();
            async move {
                read_projected(
                    store,
                    &object,
                    &["block_number", "gas_used"],
                    &OpenBudget::new(budget),
                    8_192,
                    &CancellationToken::new(),
                    rows,
                )
                .await
            }
        };
        let whole = read(test_budget(4)).await.expect("read");
        // A batch never spans row groups.
        assert_eq!(whole.batches, 2);
        // Review 2 A: room for the larger row group, less than both.
        let mut budget = test_budget(4);
        budget.max_resident_bytes = whole.projected_compressed_bytes - 1;
        let held = read(budget)
            .await
            .expect("each row group fits what one read may hold");
        assert_eq!(held.rows_scanned, 2_048);
    }

    #[tokio::test]
    async fn footer_reads_count_toward_the_input_budget() {
        let store = Arc::new(RecordingStore::default());
        let object = stored_object(
            &store,
            parquet_object(vec![(
                "block_number",
                Arc::new(UInt64Array::from(vec![7])) as ArrayRef,
            )]),
        )
        .await;
        let mut budget = test_budget(4);
        budget.max_input_bytes = 64;
        let error = read_projected(
            Arc::clone(&store) as Arc<dyn ObjectStore>,
            &object,
            &["block_number"],
            &OpenBudget::new(budget),
            8_192,
            &CancellationToken::new(),
            rows,
        )
        .await
        .expect_err("the footer alone exceeds the budget");
        // External review F4: footers were read before, and outside, the
        // budget check.
        assert!(
            matches!(
                error,
                XatuError::Budget {
                    resource: "input_bytes",
                    limit: 64,
                    ..
                }
            ),
            "{error}"
        );
        assert!(store.requested_bytes.load(Ordering::SeqCst) <= 64);
    }

    /// The source budget's counters, each tripped where the projection
    /// enforces it: bytes acquired from the object store, bytes of each
    /// normalized frame, and frames emitted.
    #[tokio::test]
    async fn budget_contract_names_each_exceeded_counter() {
        let store = Arc::new(RecordingStore::default());
        let object = stored_object(
            &store,
            parquet_object(vec![(
                "block_number",
                Arc::new(UInt64Array::from(vec![7])) as ArrayRef,
            )]),
        )
        .await;
        let mut acquisition = test_budget(4);
        acquisition.max_input_bytes = 64;
        let acquired = read_projected(
            Arc::clone(&store) as Arc<dyn ObjectStore>,
            &object,
            &["block_number"],
            &OpenBudget::new(acquisition),
            8_192,
            &CancellationToken::new(),
            rows,
        )
        .await
        .map(|_| ());
        let blob_frames = dencun_blob_frames(&dencun_slot_withdrawals(dencun_withdrawals(16)))
            .expect("blob frame");
        let mut frame_limited = test_budget(1);
        frame_limited.max_frame_bytes = blob_frames[0].estimated_heap_bytes() - 1;
        let frames = withdrawal_frames([&indices(0..16), &indices(16..32), &indices(32..48)])
            .expect("frames");
        let mut emitted = test_budget(1);
        emitted.max_frames = 2;
        assert_eq!(validate_frame_budget(&blob_frames, test_budget(1)), Ok(()));
        assert_eq!(validate_frame_budget(&frames, test_budget(1)), Ok(()));
        for (counter, outcome, expected) in [
            ("acquired", acquired, "input_bytes"),
            (
                "frame",
                validate_frame_budget(&blob_frames, frame_limited),
                "frame_bytes",
            ),
            ("emitted", validate_frame_budget(&frames, emitted), "frames"),
        ] {
            match outcome {
                Err(XatuError::Budget {
                    resource,
                    actual,
                    limit,
                }) => {
                    assert_eq!(resource, expected, "{counter}");
                    assert!(actual > limit, "{counter}: {actual} <= {limit}");
                }
                other => panic!("{counter}: {other:?}"),
            }
        }
    }
}

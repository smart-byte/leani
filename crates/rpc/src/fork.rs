//! Deterministic block-pinned fork RPC helpers for `/fork/{block}`.
//!
//! Rewrites floating block tags (`latest`, `safe`, `finalized`, `pending`) and
//! omitted default block parameters to the pinned historical height so Foundry
//! (`forge test --fork-url`), Anvil, Hardhat, and scripts stay pinned without
//! drifting to chain head.

use serde_json::Value;

/// Upper bound on fork block heights accepted in `/fork/{block}`.
const MAX_FORK_BLOCK: u64 = 1_000_000_000;

/// A pinned read must never submit a signed transaction to the live chain
/// or share mutable polling filters with the live listener.
pub(crate) const LIVE_ONLY: [&str; 8] = [
    "eth_sendRawTransaction",
    "eth_sendRawTransactionSync",
    "eth_newFilter",
    "eth_newBlockFilter",
    "eth_newPendingTransactionFilter",
    "eth_getFilterChanges",
    "eth_getFilterLogs",
    "eth_uninstallFilter",
];

/// Parse a decimal or `0x`-prefixed hexadecimal block number from a path segment.
#[must_use]
pub(crate) fn parse_fork_block(raw: &str) -> Option<u64> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return None;
    }
    let parsed = if let Some(hex) = trimmed
        .strip_prefix("0x")
        .or_else(|| trimmed.strip_prefix("0X"))
    {
        if hex.is_empty() || hex.len() > 8 || !hex.bytes().all(|b| b.is_ascii_hexdigit()) {
            return None;
        }
        u64::from_str_radix(hex, 16).ok()?
    } else {
        if trimmed.len() > 10 || !trimmed.bytes().all(|b| b.is_ascii_digit()) {
            return None;
        }
        trimmed.parse::<u64>().ok()?
    };
    (parsed <= MAX_FORK_BLOCK).then_some(parsed)
}

fn is_floating_tag(value: &Value) -> bool {
    value.as_str().is_some_and(|tag| {
        matches!(
            tag.to_ascii_lowercase().as_str(),
            "latest" | "safe" | "finalized" | "pending"
        )
    })
}

/// Pin floating block tags inside `params` for `method` to `fork_block`.
pub(crate) fn pin_params(method: &str, params: &mut Value, fork_block: u64) {
    let hex = format!("0x{fork_block:x}");
    let Some(arr) = params.as_array_mut() else {
        return;
    };

    let range = match method {
        "leani_getAddressActivity" | "leani_getContractDiffs" | "leani_callRange" => Some(1),
        "leani_getStorageHistory" => Some(2),
        _ => None,
    };
    if let Some(first) = range {
        for bound in arr.iter_mut().skip(first).take(2) {
            pin_tag(bound, &hex);
        }
        return;
    }

    let (block_idx, fill_if_omitted) = match method {
        "eth_getBlockByNumber"
        | "eth_getHeaderByNumber"
        | "eth_getBlockReceipts"
        | "eth_getBlockAccessList"
        | "eth_getBlockAccessListRaw"
        | "eth_getBlockTransactionCountByNumber"
        | "eth_getUncleCountByBlockNumber"
        | "eth_getTransactionByBlockNumberAndIndex"
        | "eth_getRawTransactionByBlockNumberAndIndex"
        | "debug_traceBlockByNumber"
        | "trace_block"
        | "trace_replayBlockTransactions"
        | "erigon_getHeaderByNumber"
        | "ots_getBlockDetails"
        | "ots_getBlockTransactions" => (Some(0), method == "eth_getBlockByNumber"),
        "eth_call"
        | "eth_estimateGas"
        | "eth_createAccessList"
        | "eth_simulateV1"
        | "debug_traceCall"
        | "eth_getBalance"
        | "eth_getCode"
        | "eth_getTransactionCount"
        | "eth_getAccountInfo"
        | "ots_hasCode" => (Some(1), true),
        "eth_feeHistory" => (Some(1), false),
        "eth_getStorageAt" => (Some(2), true),
        "eth_getProof" => (Some(2), false),
        _ => (None, false),
    };

    if let Some(idx) = block_idx {
        if let Some(slot) = arr.get_mut(idx) {
            // A simulation alone takes null for the latest block.
            if method == "eth_simulateV1" && slot.is_null() {
                *slot = Value::String(hex);
            } else {
                pin_tag(slot, &hex);
            }
        } else if fill_if_omitted && arr.len() == idx {
            arr.push(Value::String(hex));
        }
        return;
    }

    if method == "eth_getLogs"
        && let Some(filter) = arr.first_mut().and_then(Value::as_object_mut)
        && !filter.contains_key("blockHash")
    {
        if filter.get("fromBlock").is_none_or(is_floating_tag) {
            filter.insert("fromBlock".to_owned(), Value::String(hex.clone()));
        }
        if filter.get("toBlock").is_none_or(is_floating_tag) {
            filter.insert("toBlock".to_owned(), Value::String(hex));
        }
    }
}

fn pin_tag(selector: &mut Value, hex: &str) {
    if is_floating_tag(selector) {
        *selector = Value::String(hex.to_owned());
    } else if let Some(number) = selector.get_mut("blockNumber")
        && is_floating_tag(number)
    {
        *number = Value::String(hex.to_owned());
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::{parse_fork_block, pin_params};

    #[test]
    fn parses_decimal_and_hex_heights() {
        assert_eq!(parse_fork_block("21000000"), Some(21_000_000));
        assert_eq!(parse_fork_block("0x1406f40"), Some(21_000_000));
        assert_eq!(parse_fork_block("0"), Some(0));
        assert_eq!(parse_fork_block("latest"), None);
        assert_eq!(parse_fork_block("-1"), None);
        assert_eq!(parse_fork_block("2000000000"), None);
        assert_eq!(parse_fork_block("0x"), None);
    }

    #[test]
    fn pins_implicit_log_bounds_and_nested_state_tags() {
        let mut logs = json!([{}]);
        pin_params("eth_getLogs", &mut logs, 42);
        assert_eq!(logs, json!([{"fromBlock":"0x2a", "toBlock":"0x2a"}]));
        let mut balance = json!(["0x1", {"blockNumber": "latest"}]);
        pin_params("eth_getBalance", &mut balance, 42);
        assert_eq!(balance[1]["blockNumber"], "0x2a");
        let mut diffs = json!(["0x1", "safe", "latest"]);
        pin_params("leani_getContractDiffs", &mut diffs, 42);
        assert_eq!(diffs, json!(["0x1", "0x2a", "0x2a"]));
    }

    #[test]
    fn pins_a_code_check_without_a_block_and_a_simulation_at_null() {
        let mut has_code = json!(["0x1"]);
        pin_params("ots_hasCode", &mut has_code, 42);
        assert_eq!(has_code, json!(["0x1", "0x2a"]));
        let mut simulation = json!([{}, null]);
        pin_params("eth_simulateV1", &mut simulation, 42);
        assert_eq!(simulation[1], json!("0x2a"));
        // Null names no block to the other methods, which refuse it.
        let mut call = json!([{}, null]);
        pin_params("eth_call", &mut call, 42);
        assert_eq!(call[1], json!(null));
    }

    #[test]
    fn pins_floating_tags_and_preserves_explicit_blocks() {
        let mut call = json!([{ "to": "0x1", "data": "0x" }, "latest"]);
        pin_params("eth_call", &mut call, 21_000_000);
        assert_eq!(call[1], json!("0x1406f40"));

        let mut omitted = json!([{ "to": "0x1", "data": "0x" }]);
        pin_params("eth_call", &mut omitted, 21_000_000);
        assert_eq!(omitted[1], json!("0x1406f40"));

        let mut explicit = json!(["0x1", "0x100"]);
        pin_params("eth_getBalance", &mut explicit, 21_000_000);
        assert_eq!(explicit[1], json!("0x100"));

        let mut storage = json!(["0x1", "0x0", "finalized"]);
        pin_params("eth_getStorageAt", &mut storage, 21_000_000);
        assert_eq!(storage[2], json!("0x1406f40"));

        let mut logs = json!([{ "fromBlock": "0x100" }]);
        pin_params("eth_getLogs", &mut logs, 21_000_000);
        assert_eq!(logs[0]["fromBlock"], json!("0x100"));
        assert_eq!(logs[0]["toBlock"], json!("0x1406f40"));

        let mut logs_by_hash = json!([{ "blockHash": "0x1111" }]);
        pin_params("eth_getLogs", &mut logs_by_hash, 21_000_000);
        assert!(logs_by_hash[0].get("toBlock").is_none());

        let mut fee_history = json!(["0x4", "latest", [25, 75]]);
        pin_params("eth_feeHistory", &mut fee_history, 21_000_000);
        assert_eq!(fee_history[1], json!("0x1406f40"));

        let mut header = json!(["latest"]);
        pin_params("eth_getHeaderByNumber", &mut header, 21_000_000);
        assert_eq!(header[0], json!("0x1406f40"));

        let mut account_info = json!(["0x1"]);
        pin_params("eth_getAccountInfo", &mut account_info, 21_000_000);
        assert_eq!(account_info[1], json!("0x1406f40"));
    }
}

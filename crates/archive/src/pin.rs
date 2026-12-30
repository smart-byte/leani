//! Contract and address pinning: pre-fetches historical and newly released
//! archive state into the local [`crate::DiskCache`], discovers standard proxy
//! implementations automatically, warms owner-attributed mapping slots for
//! user addresses (EOAs), protects pinned ranges from LRU eviction, and tracks
//! live sync progress for status reporting.

use std::{
    collections::HashSet,
    fmt,
    str::FromStr,
    sync::{Arc, Mutex, PoisonError},
};

use alloy_primitives::{Address, B256, Bytes, U256, b256};
use serde::{Deserialize, Serialize};

use crate::{Archive, ArchiveError, At, DiskCache, PackSet, Stop};

/// How much historical archive depth to pin for selected contracts/addresses.
///
/// Even with a shorter timeframe (`latest`, `30d`, `90d`, `1y`, `2y`, `3y`),
/// Leani still warms the newest yearly base snapshot at or before the window
/// plus covering period files, or the packs in their place, so `eth_call` and
/// latest-state queries hit local disk; older historical reads transparently
/// fall back to the remote archive.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
pub enum PinWindow {
    #[default]
    #[serde(rename = "full")]
    Full,
    #[serde(rename = "3y")]
    Years3,
    #[serde(rename = "2y")]
    Years2,
    #[serde(rename = "1y")]
    Years1,
    #[serde(rename = "90d")]
    Days90,
    #[serde(rename = "30d")]
    Days30,
    #[serde(rename = "latest")]
    Latest,
}

impl PinWindow {
    /// Canonical string representation used in CLI flags, config, and RPC.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Full => "full",
            Self::Years3 => "3y",
            Self::Years2 => "2y",
            Self::Years1 => "1y",
            Self::Days90 => "90d",
            Self::Days30 => "30d",
            Self::Latest => "latest",
        }
    }

    /// Comma-separated list of accepted window values.
    #[must_use]
    pub const fn variants_str() -> &'static str {
        "full, 3y, 2y, 1y, 90d, 30d, latest"
    }

    /// First block to warm era history from given `head_block` and average
    /// block time `slot_seconds` (12s on Ethereum Mainnet), or `None` for
    /// full history from genesis.
    #[must_use]
    pub const fn from_block(self, head_block: u64, slot_seconds: u64) -> Option<u64> {
        let secs = if slot_seconds == 0 { 12 } else { slot_seconds };
        match self {
            Self::Full => None,
            Self::Latest => Some(head_block),
            Self::Days30 => Some(head_block.saturating_sub(30 * 86_400 / secs)),
            Self::Days90 => Some(head_block.saturating_sub(90 * 86_400 / secs)),
            Self::Years1 => Some(head_block.saturating_sub(365 * 86_400 / secs)),
            Self::Years2 => Some(head_block.saturating_sub(2 * 365 * 86_400 / secs)),
            Self::Years3 => Some(head_block.saturating_sub(3 * 365 * 86_400 / secs)),
        }
    }
}

impl fmt::Display for PinWindow {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for PinWindow {
    type Err = String;

    fn from_str(raw: &str) -> Result<Self, Self::Err> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "full" | "all" => Ok(Self::Full),
            "3y" => Ok(Self::Years3),
            "2y" => Ok(Self::Years2),
            "1y" => Ok(Self::Years1),
            "90d" => Ok(Self::Days90),
            "30d" => Ok(Self::Days30),
            "latest" => Ok(Self::Latest),
            other => Err(format!(
                "invalid pin window `{other}`; expected one of: {}",
                Self::variants_str()
            )),
        }
    }
}

/// Sampled compressed-byte estimate for pinning one address over a [`PinWindow`].
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PinEstimate {
    pub address: Address,
    pub window: PinWindow,
    pub from_block: Option<u64>,
    pub first_active_block: Option<u64>,
    pub head_block: u64,
    pub active_eras: usize,
    pub sampled_eras: usize,
    pub base_bytes: u64,
    pub estimated_era_bytes: u64,
    pub estimated_total_bytes: u64,
}

/// Standard proxy storage slots inspected for automatic dependency discovery:
/// - EIP-1967 implementation: `uint256(keccak256("eip1967.proxy.implementation")) - 1`
/// - EIP-1967 beacon: `uint256(keccak256("eip1967.proxy.beacon")) - 1`
/// - EIP-1967 admin: `uint256(keccak256("eip1967.proxy.admin")) - 1`
/// - EIP-1822 UUPS proxiable: `keccak256("PROXIABLE")`
/// - `OpenZeppelin` legacy unstructured implementation (e.g. USDC `FiatTokenProxy`):
///   `keccak256("org.zeppelinos.proxy.implementation")`
const EIP1967_IMPLEMENTATION_SLOT: B256 =
    b256!("360894a13ba1a3210667c828492db98dca3e2076cc3735a920a3ca505d382bbc");
const EIP1967_BEACON_SLOT: B256 =
    b256!("a3f0ad74e5423aebfd80d3ef4346578335a9a72aeaee59ff6cb3582b35133d50");
const EIP1967_ADMIN_SLOT: B256 =
    b256!("b53127684a568b3173ae13b9f8a6016e243e63b6e8ee1178d6a717850b5d6103");
const EIP1822_PROXIABLE_SLOT: B256 =
    b256!("c5f16f0fcc639fa48a6947836d9850f504798523bf8c9a3a87d5876cf622bcf7");
const ZEPPELINOS_IMPLEMENTATION_SLOT: B256 =
    b256!("7050c9e0f4ca769c69bd3a8ef740bc37934f8e2c036e5a723fd8ee048ed3f8c3");

const PROXY_SLOTS: [B256; 5] = [
    EIP1967_IMPLEMENTATION_SLOT,
    EIP1967_BEACON_SLOT,
    EIP1967_ADMIN_SLOT,
    EIP1822_PROXIABLE_SLOT,
    ZEPPELINOS_IMPLEMENTATION_SLOT,
];

/// EIP-1167 minimal proxy clone runtime bytecode prefix and suffix.
const EIP1167_PREFIX: [u8; 10] = [0x36, 0x3d, 0x3d, 0x37, 0x3d, 0x3d, 0x3d, 0x36, 0x3d, 0x73];
const EIP1167_SUFFIX: [u8; 15] = [
    0x5a, 0xf4, 0x3d, 0x82, 0x80, 0x3e, 0x90, 0x3d, 0x91, 0x60, 0x2b, 0x57, 0xfd, 0x5b, 0xf3,
];

/// Maximum transitive proxy hops followed during dependency discovery.
const MAX_DEPENDENCY_DEPTH: usize = 3;
/// Maximum total dependencies discovered from one root contract.
const MAX_DISCOVERED_DEPENDENCIES: usize = 16;

/// Extract the delegate target of an EIP-1167 minimal proxy clone, if `code`
/// matches the canonical 45-byte runtime pattern.
fn eip1167_target(code: &[u8]) -> Option<Address> {
    if code.len() == 45 && code[..10] == EIP1167_PREFIX && code[30..] == EIP1167_SUFFIX {
        let target = Address::from_slice(&code[10..30]);
        (!target.is_zero()).then_some(target)
    } else {
        None
    }
}

/// Interpret a 32-byte storage word as a 20-byte Ethereum address when the
/// upper 12 bytes are zero and the address is non-zero.
fn slot_word_as_address(value: U256) -> Option<Address> {
    if value.is_zero() {
        return None;
    }
    let bytes: [u8; 32] = value.to_be_bytes();
    if bytes[..12].iter().all(|&byte| byte == 0) {
        let address = Address::from_slice(&bytes[12..]);
        (!address.is_zero()).then_some(address)
    } else {
        None
    }
}

/// What one contract/address pinning pass scanned, warmed, and discovered.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct PinReport {
    /// Archive files considered (base, periods, and era files).
    pub files_scanned: usize,
    /// Files that held at least one key unit or attributed slot for the target.
    pub files_matched: usize,
    /// Key units read and cached for the target and its dependencies.
    pub units_warmed: usize,
    /// Owner-attributed storage slots warmed for EOA/user addresses.
    pub owned_slots_warmed: usize,
    /// Proxy implementation / beacon contracts discovered and pinned alongside
    /// the target.
    pub discovered: Vec<Address>,
    /// Corpus head block the pass synced through.
    pub head_block: u64,
}

impl PinReport {
    /// Combine another pass's counts and discovered addresses into this report,
    /// keeping the higher head and deduplicating discovered addresses.
    pub fn merge(&mut self, other: Self) {
        self.files_scanned += other.files_scanned;
        self.files_matched += other.files_matched;
        self.units_warmed += other.units_warmed;
        self.owned_slots_warmed += other.owned_slots_warmed;
        for address in other.discovered {
            if !self.discovered.contains(&address) {
                self.discovered.push(address);
            }
        }
        self.head_block = self.head_block.max(other.head_block);
    }
}

/// Lifecycle state of the background contract pinner.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum PinState {
    #[default]
    Idle,
    Syncing,
    Synced,
    Error,
}

impl PinState {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Idle => "idle",
            Self::Syncing => "syncing",
            Self::Synced => "synced",
            Self::Error => "error",
        }
    }
}

/// Point-in-time snapshot of pinned contract warming and cache footprint.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct PinStatus {
    pub window: PinWindow,
    pub pin_logs: bool,
    pub presets: Vec<String>,
    pub contracts: Vec<Address>,
    pub discovered: Vec<Address>,
    pub state: PinState,
    pub synced_head: Option<u64>,
    pub files_matched: usize,
    pub units_warmed: usize,
    pub owned_slots_warmed: usize,
    pub log_units_warmed: usize,
    pub pinned_bytes: u64,
    pub cache_bytes: u64,
    pub max_disk_bytes: u64,
    pub budget_exceeded: bool,
    pub last_error: Option<String>,
}

/// Shared progress tracker updated by the node's background contract pinner
/// and read by JSON-RPC (`leani_archiveStatus`).
#[derive(Debug)]
pub struct PinTracker {
    window: PinWindow,
    pin_logs: bool,
    presets: Vec<String>,
    contracts: Vec<Address>,
    cache: Arc<DiskCache>,
    state: Mutex<TrackerState>,
}

#[derive(Debug, Default)]
struct TrackerState {
    state: PinState,
    synced_head: Option<u64>,
    discovered: Vec<Address>,
    files_matched: usize,
    units_warmed: usize,
    owned_slots_warmed: usize,
    log_units_warmed: usize,
    last_error: Option<String>,
    /// The roots of the files the last pass ran on.
    roots: HashSet<B256>,
    /// The roots that pass found replaced since the pass before it.
    replaced: HashSet<B256>,
}

impl PinTracker {
    /// Create a tracker for `contracts` (with optional named `presets` and
    /// `window`) pinned into `cache`.
    #[must_use]
    pub fn new(
        window: PinWindow,
        pin_logs: bool,
        presets: Vec<String>,
        contracts: Vec<Address>,
        cache: Arc<DiskCache>,
    ) -> Self {
        Self {
            window,
            pin_logs,
            presets,
            contracts,
            cache,
            state: Mutex::new(TrackerState::default()),
        }
    }

    /// Configured historical timeframe for pinned targets.
    #[must_use]
    pub const fn window(&self) -> PinWindow {
        self.window
    }

    /// Whether historical and live logs are warmed alongside state.
    #[must_use]
    pub const fn pin_logs(&self) -> bool {
        self.pin_logs
    }

    /// The pinned contract/user addresses this tracker monitors.
    #[must_use]
    pub fn contracts(&self) -> &[Address] {
        &self.contracts
    }

    /// Mark a warming pass as in progress, on an archive that reads the
    /// files with `roots`, and stop pinning what earlier passes pinned of
    /// files it no longer reads. A release replaces the run its publisher is
    /// writing with a file of another root, so what was pinned of the
    /// replaced one would stay pinned for good.
    pub fn set_syncing(&self, roots: HashSet<B256>) {
        let mut guard = self.lock();
        // A range the pass before asked for ahead may be kept, pinned, after
        // its file was replaced, so a replaced file is unpinned at two passes.
        let mut replaced = std::mem::take(&mut guard.replaced);
        guard.replaced = guard.roots.difference(&roots).copied().collect();
        replaced.extend(&guard.replaced);
        replaced.retain(|root| !roots.contains(root));
        self.cache.unpin(&replaced);
        guard.roots = roots;
        guard.state = PinState::Syncing;
        guard.last_error = None;
    }

    /// Record a completed warming pass through `report.head_block`.
    pub fn record_synced(&self, report: PinReport, log_units_warmed: usize) {
        let mut guard = self.lock();
        guard.state = PinState::Synced;
        guard.synced_head = Some(report.head_block);
        guard.files_matched += report.files_matched;
        guard.units_warmed += report.units_warmed;
        guard.owned_slots_warmed += report.owned_slots_warmed;
        guard.log_units_warmed += log_units_warmed;
        for address in report.discovered {
            if !self.contracts.contains(&address) && !guard.discovered.contains(&address) {
                guard.discovered.push(address);
            }
        }
        guard.last_error = None;
    }

    /// Record a failed warming pass; the previous `synced_head` is preserved
    /// so the next pass can retry from it.
    pub fn record_error(&self, message: String) {
        let mut guard = self.lock();
        guard.state = PinState::Error;
        guard.last_error = Some(message);
    }

    /// Current status snapshot, combining tracker progress with live disk cache
    /// usage.
    #[must_use]
    pub fn snapshot(&self) -> PinStatus {
        let guard = self.lock();
        let pinned_bytes = self.cache.pinned_bytes();
        let cache_bytes = self.cache.bytes();
        let max_disk_bytes = self.cache.max_bytes();
        PinStatus {
            window: self.window,
            pin_logs: self.pin_logs,
            presets: self.presets.clone(),
            contracts: self.contracts.clone(),
            discovered: guard.discovered.clone(),
            state: guard.state,
            synced_head: guard.synced_head,
            files_matched: guard.files_matched,
            units_warmed: guard.units_warmed,
            owned_slots_warmed: guard.owned_slots_warmed,
            log_units_warmed: guard.log_units_warmed,
            pinned_bytes,
            cache_bytes,
            max_disk_bytes,
            budget_exceeded: max_disk_bytes > 0 && pinned_bytes >= max_disk_bytes,
            last_error: guard.last_error.clone(),
        }
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, TrackerState> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

impl Archive {
    /// Discover standard proxy dependencies (EIP-1967 implementation/beacon/admin,
    /// EIP-1822 UUPS, legacy `OpenZeppelin` proxy implementation, and EIP-1167
    /// minimal clone target) of `address` at `at`, transitively up to
    /// [`MAX_DEPENDENCY_DEPTH`] hops.
    ///
    /// Only non-zero target contracts with deployed bytecode are returned (for
    /// example, an EOA admin in the EIP-1967 admin slot is skipped, while a
    /// `ProxyAdmin` contract is included).
    ///
    /// # Errors
    ///
    /// Returns [`ArchiveError::Deadline`] if `stop` fires, or any corpus read
    /// error.
    pub fn discover_proxy_dependencies(
        &self,
        address: Address,
        at: At,
        stop: &Stop,
    ) -> Result<Vec<Address>, ArchiveError> {
        let mut visited = HashSet::from([address]);
        let mut discovered = Vec::new();
        let mut frontier = vec![address];

        for _ in 0..MAX_DEPENDENCY_DEPTH {
            if frontier.is_empty() || discovered.len() >= MAX_DISCOVERED_DEPENDENCIES {
                break;
            }
            let mut next_frontier = Vec::new();
            for current in frontier {
                stop.check()?;
                let code = self.code(current, at)?.value;
                if code.is_empty() {
                    continue;
                }
                let mut candidates = Vec::new();
                if let Some(target) = eip1167_target(&code) {
                    candidates.push(target);
                }
                for slot in PROXY_SLOTS {
                    stop.check()?;
                    let value = self.storage(current, slot, at)?.value;
                    if let Some(target) = slot_word_as_address(value) {
                        candidates.push(target);
                    }
                }
                for candidate in candidates {
                    if discovered.len() >= MAX_DISCOVERED_DEPENDENCIES {
                        break;
                    }
                    if !visited.insert(candidate) {
                        continue;
                    }
                    stop.check()?;
                    // Only treat deployed contracts as proxy dependencies.
                    let target_code: Bytes = self.code(candidate, at)?.value;
                    if !target_code.is_empty() {
                        discovered.push(candidate);
                        next_frontier.push(candidate);
                    }
                }
            }
            frontier = next_frontier;
        }
        Ok(discovered)
    }

    /// Estimate the compressed archive bytes required to pin `address` over
    /// `window` using only index metadata (address index + base key index or
    /// the packs' index pages + up to 5 evenly spaced era samples — zero data
    /// units downloaded).
    ///
    /// # Errors
    ///
    /// Returns [`ArchiveError::Deadline`] if `stop` fires, or any index read
    /// error.
    pub fn estimate_pin_bytes(
        &self,
        address: Address,
        window: PinWindow,
        slot_seconds: u64,
        stop: &Stop,
    ) -> Result<PinEstimate, ArchiveError> {
        const SAMPLE_ERAS: usize = 5;
        stop.enter(|| {
            let packs = self.packs.as_ref();
            let mut estimate = self.corpus.estimate_address_bytes(
                address,
                window,
                slot_seconds,
                packs.map(PackSet::last_block),
                SAMPLE_ERAS,
                stop,
            )?;
            if let Some(packs) = packs {
                let bytes = packs.warm_bytes(address, estimate.from_block.unwrap_or(0))?;
                estimate.base_bytes += bytes;
                estimate.estimated_total_bytes += bytes;
            }
            Ok(estimate)
        })
    }

    /// Pre-fetch every archive key unit of `address` (account fields, storage
    /// slots, and contract code) into the local disk cache and mark those
    /// ranges pinned against LRU eviction.
    ///
    /// That is what `address` was after block `since` and every later change,
    /// or its whole history for `None`, of each file but those whose root is
    /// in `pinned`: a refresh passes the [`Self::roots`] an earlier pass with
    /// the same `since` completed on, and an initial sync none.
    ///
    /// # Errors
    ///
    /// Returns [`ArchiveError::Deadline`] if `stop` fires, or any corpus read
    /// error encountered while fetching and verifying ranges.
    pub fn pin_contract(
        &self,
        address: Address,
        since: Option<u64>,
        pinned: &HashSet<B256>,
        stop: &Stop,
    ) -> Result<PinReport, ArchiveError> {
        stop.enter(|| {
            crate::pinning(|| {
                let head = self.corpus.head();
                let is_eoa = if head >= self.corpus.first_block() {
                    self.account_with_code(address, At::block(head))?
                        .value
                        .1
                        .is_empty()
                } else {
                    false
                };
                let mut report = self.warm_address(address, since, pinned, is_eoa, stop)?;
                report.head_block = head;
                if !is_eoa && head >= self.corpus.first_block() {
                    stop.check()?;
                    let dependencies =
                        self.discover_proxy_dependencies(address, At::block(head), stop)?;
                    for dependency in dependencies {
                        stop.check()?;
                        // Warm from genesis/base so a proxy upgrading to an
                        // implementation deployed in an earlier era always has
                        // its bytecode cached locally.
                        let dep_report =
                            self.warm_address(dependency, None, &HashSet::new(), false, stop)?;
                        let _ = self.account_with_code(dependency, At::block(head))?;
                        report.merge(dep_report);
                        if !report.discovered.contains(&dependency) {
                            report.discovered.push(dependency);
                        }
                    }
                }
                Ok(report)
            })
        })
    }

    /// Warm `address` in the corpus's files and in the packs, `owned` with
    /// the slots of other contracts attributed to it.
    fn warm_address(
        &self,
        address: Address,
        since: Option<u64>,
        pinned: &HashSet<B256>,
        owned: bool,
        stop: &Stop,
    ) -> Result<PinReport, ArchiveError> {
        let packed = self.packs.as_ref().map(PackSet::last_block);
        let mut report = self
            .corpus
            .warm_address(address, since, packed, pinned, owned, stop)?;
        let Some(packs) = &self.packs else {
            return Ok(report);
        };
        let slots = if owned && packs.roots().any(|root| !pinned.contains(&root)) {
            self.corpus.owned_slots(address, since)?
        } else {
            Vec::new()
        };
        report.merge(packs.warm(address, &slots, since.unwrap_or(0), pinned)?);
        Ok(report)
    }
}

#[cfg(test)]
mod tests {
    use alloy_primitives::keccak256;

    use super::*;

    #[test]
    fn proxy_slot_constants_match_eip_formulas() {
        let eip1967 = |label: &[u8]| {
            let hash = U256::from_be_bytes(keccak256(label).0);
            B256::from(hash - U256::from(1))
        };
        assert_eq!(
            EIP1967_IMPLEMENTATION_SLOT,
            eip1967(b"eip1967.proxy.implementation")
        );
        assert_eq!(EIP1967_BEACON_SLOT, eip1967(b"eip1967.proxy.beacon"));
        assert_eq!(EIP1967_ADMIN_SLOT, eip1967(b"eip1967.proxy.admin"));
        assert_eq!(EIP1822_PROXIABLE_SLOT, keccak256(b"PROXIABLE"));
        assert_eq!(
            ZEPPELINOS_IMPLEMENTATION_SLOT,
            keccak256(b"org.zeppelinos.proxy.implementation")
        );
    }

    #[test]
    fn eip1167_minimal_proxy_target_is_extracted() {
        let target = Address::repeat_byte(0x42);
        let mut code = Vec::with_capacity(45);
        code.extend_from_slice(&EIP1167_PREFIX);
        code.extend_from_slice(target.as_slice());
        code.extend_from_slice(&EIP1167_SUFFIX);
        assert_eq!(eip1167_target(&code), Some(target));
        assert_eq!(eip1167_target(&[0x60, 0x01]), None);
    }

    #[test]
    fn pin_window_parses_and_computes_from_block() {
        assert_eq!("full".parse::<PinWindow>().unwrap(), PinWindow::Full);
        assert_eq!("1y".parse::<PinWindow>().unwrap(), PinWindow::Years1);
        assert_eq!("90d".parse::<PinWindow>().unwrap(), PinWindow::Days90);
        assert_eq!("latest".parse::<PinWindow>().unwrap(), PinWindow::Latest);
        assert!("invalid".parse::<PinWindow>().is_err());

        let head = 25_000_000_u64;
        assert_eq!(PinWindow::Full.from_block(head, 12), None);
        assert_eq!(PinWindow::Latest.from_block(head, 12), Some(head));
        assert_eq!(
            PinWindow::Years1.from_block(head, 12),
            Some(head - 365 * 86_400 / 12)
        );
        assert_eq!(
            PinWindow::Days90.from_block(head, 12),
            Some(head - 90 * 86_400 / 12)
        );
    }
}

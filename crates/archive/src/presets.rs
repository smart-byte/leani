//! Curated protocol contract presets for archive pinning.
//!
//! Each preset names canonical, verified deployment addresses for a chain so
//! operators and researchers can pin a protocol or `DeFi` suite with one flag
//! (`--pin-preset uniswap-v3`, `--pin-preset defi`) instead of looking up and
//! maintaining address lists by hand.

use alloy_primitives::{Address, address};

/// One named contract entry inside a [`PinPreset`].
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct PresetContract {
    pub label: &'static str,
    pub address: Address,
}

/// A named set of canonical contracts (or composite bundle of other presets)
/// for a single chain.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct PinPreset {
    pub id: &'static str,
    pub name: &'static str,
    pub description: &'static str,
    pub chain_id: u64,
    pub contracts: &'static [PresetContract],
    /// Other preset IDs included when this preset is resolved (used by
    /// composite bundles such as `defi`).
    pub includes: &'static [&'static str],
}

const ETHEREUM_MAINNET: u64 = 1;

const TOKENS_MAINNET: &[PresetContract] = &[
    PresetContract {
        label: "WETH",
        address: address!("0xC02aaA39b223FE8D0A0e5C4F27eAD9083C756Cc2"),
    },
    PresetContract {
        label: "USDC",
        address: address!("0xA0b86991c6218b36c1d19D4a2e9Eb0cE3606eB48"),
    },
    PresetContract {
        label: "USDT",
        address: address!("0xdAC17F958D2ee523a2206206994597C13D831ec7"),
    },
    PresetContract {
        label: "WBTC",
        address: address!("0x2260FAC5E5542a773Aa44fBCfeDf7C193bc2C599"),
    },
    PresetContract {
        label: "DAI",
        address: address!("0x6B175474E89094C44Da98b954EedeAC495271d0F"),
    },
    PresetContract {
        label: "USDS",
        address: address!("0xdC035D45d973E3EC169d2276DDab16f1e407384F"),
    },
];

const UNISWAP_V2_MAINNET: &[PresetContract] = &[
    PresetContract {
        label: "UniswapV2Factory",
        address: address!("0x5C69bEe701ef814a2B6a3EDD4B1652CB9cc5aA6f"),
    },
    PresetContract {
        label: "UniswapV2Router02",
        address: address!("0x7a250d5630B4cF539739dF2C5dAcb4c659F2488D"),
    },
];

const UNISWAP_V3_MAINNET: &[PresetContract] = &[
    PresetContract {
        label: "UniswapV3Factory",
        address: address!("0x1F98431c8aD98523631AE4a59f267346ea31F984"),
    },
    PresetContract {
        label: "SwapRouter02",
        address: address!("0x68b3465833fb72A70ecDF485E0e4C7bD8665Fc45"),
    },
    PresetContract {
        label: "NonfungiblePositionManager",
        address: address!("0xC36442b4a4522E871399CD717aBDD847Ab11FE88"),
    },
    PresetContract {
        label: "QuoterV2",
        address: address!("0x61fFE014bA17989E743c5F6cB21bF9697530B21e"),
    },
    PresetContract {
        label: "USDC/WETH 0.05% Pool",
        address: address!("0x88e6A0c2dDD26FEEb64F039a2c41296FcB3f5640"),
    },
    PresetContract {
        label: "WETH/USDT 0.05% Pool",
        address: address!("0x4e68Ccd3E89f51C3074ca5072bbAC773960dFa36"),
    },
    PresetContract {
        label: "WBTC/WETH 0.30% Pool",
        address: address!("0xCBCdF9626bC03E24f779434178A73a0B4bad62eD"),
    },
];

const UNISWAP_V4_MAINNET: &[PresetContract] = &[
    PresetContract {
        label: "PoolManager",
        address: address!("0x000000000004444c5dc75cB358380D2e3dE08A90"),
    },
    PresetContract {
        label: "PositionManager",
        address: address!("0xbD216513d74C8cf14cf4747E6AaA6420FF64ee9e"),
    },
    PresetContract {
        label: "UniversalRouter",
        address: address!("0x66a9893cC07D91D95644AEDD05D03f95e1dBA8Af"),
    },
];

const AAVE_V3_MAINNET: &[PresetContract] = &[
    PresetContract {
        label: "PoolAddressesProvider",
        address: address!("0x2f39d218133AFaB8F2B819B1066c7f434Ad94E9e"),
    },
    PresetContract {
        label: "Pool",
        address: address!("0x87870Bca3F3fD6335C3F4ce8392D69350B4fA4E2"),
    },
];

const AAVE_V4_MAINNET: &[PresetContract] = &[
    PresetContract {
        label: "CoreHub",
        address: address!("0xCca852Bc40e560adC3b1Cc58CA5b55638ce826c9"),
    },
    PresetContract {
        label: "MainSpoke",
        address: address!("0x94e7A5dCbE816e498b89aB752661904E2F56c485"),
    },
];

const LIDO_MAINNET: &[PresetContract] = &[
    PresetContract {
        label: "stETH",
        address: address!("0xae7ab96520DE3A18E5e111B5EaAb095312D7fE84"),
    },
    PresetContract {
        label: "wstETH",
        address: address!("0x7f39C581F595B53c5cb19bD0b3f8dA6c935E2Ca0"),
    },
    PresetContract {
        label: "LidoLocator",
        address: address!("0xC1d0b3DE6792Bf6b4b37EccdcC24e45978Cfd2Eb"),
    },
    PresetContract {
        label: "WithdrawalQueueERC721",
        address: address!("0x889edC2eDab5f40e902b864aD4d7AdE8E412F9B1"),
    },
];

/// Built-in contract pinning presets.
pub const PIN_PRESETS: &[PinPreset] = &[
    PinPreset {
        id: "defi",
        name: "DeFi Core Suite",
        description: "Core tokens, Uniswap V2/V3/V4, Aave V3/V4, and Lido on Ethereum Mainnet.",
        chain_id: ETHEREUM_MAINNET,
        contracts: &[],
        includes: &[
            "tokens",
            "uniswap-v2",
            "uniswap-v3",
            "uniswap-v4",
            "aave-v3",
            "aave-v4",
            "lido",
        ],
    },
    PinPreset {
        id: "tokens",
        name: "Core Tokens",
        description: "WETH, USDC, USDT, WBTC, DAI, and USDS on Ethereum Mainnet.",
        chain_id: ETHEREUM_MAINNET,
        contracts: TOKENS_MAINNET,
        includes: &[],
    },
    PinPreset {
        id: "uniswap-v2",
        name: "Uniswap V2",
        description: "Uniswap V2 Factory and Router02 on Ethereum Mainnet.",
        chain_id: ETHEREUM_MAINNET,
        contracts: UNISWAP_V2_MAINNET,
        includes: &[],
    },
    PinPreset {
        id: "uniswap-v3",
        name: "Uniswap V3",
        description: "Uniswap V3 Factory, Router, Position Manager, QuoterV2, and top ETH/WBTC pools.",
        chain_id: ETHEREUM_MAINNET,
        contracts: UNISWAP_V3_MAINNET,
        includes: &[],
    },
    PinPreset {
        id: "uniswap-v4",
        name: "Uniswap V4",
        description: "Uniswap V4 PoolManager, PositionManager, and UniversalRouter on Ethereum Mainnet.",
        chain_id: ETHEREUM_MAINNET,
        contracts: UNISWAP_V4_MAINNET,
        includes: &[],
    },
    PinPreset {
        id: "aave-v3",
        name: "Aave V3",
        description: "Aave V3 Pool and PoolAddressesProvider on Ethereum Mainnet.",
        chain_id: ETHEREUM_MAINNET,
        contracts: AAVE_V3_MAINNET,
        includes: &[],
    },
    PinPreset {
        id: "aave-v4",
        name: "Aave V4",
        description: "Aave V4 Core Hub and Main Spoke on Ethereum Mainnet.",
        chain_id: ETHEREUM_MAINNET,
        contracts: AAVE_V4_MAINNET,
        includes: &[],
    },
    PinPreset {
        id: "lido",
        name: "Lido",
        description: "Lido stETH, wstETH, Locator, and Withdrawal Queue on Ethereum Mainnet.",
        chain_id: ETHEREUM_MAINNET,
        contracts: LIDO_MAINNET,
        includes: &[],
    },
];

/// Look up a preset by case-insensitive ID.
#[must_use]
pub fn pin_preset(id: &str) -> Option<&'static PinPreset> {
    let normalized = id.trim().to_ascii_lowercase();
    PIN_PRESETS.iter().find(|preset| preset.id == normalized)
}

/// All built-in preset IDs, comma-separated, for help and validation messages.
#[must_use]
pub fn pin_preset_names() -> String {
    PIN_PRESETS
        .iter()
        .map(|preset| preset.id)
        .collect::<Vec<_>>()
        .join(", ")
}

/// Resolve `id` on `chain_id` into its deduplicated list of contract addresses,
/// expanding any included presets.
///
/// # Errors
///
/// Returns an explanation when `id` is unknown or belongs to another chain.
pub fn resolve_pin_preset(id: &str, chain_id: u64) -> Result<Vec<Address>, String> {
    let Some(preset) = pin_preset(id) else {
        return Err(format!(
            "unknown pin preset `{id}`; available presets: {}",
            pin_preset_names()
        ));
    };
    if preset.chain_id != chain_id {
        return Err(format!(
            "pin preset `{}` is for chain {} (not chain {chain_id})",
            preset.id, preset.chain_id
        ));
    }
    let mut addresses = Vec::new();
    let mut visited = Vec::new();
    collect_preset(preset, &mut visited, &mut addresses);
    Ok(addresses)
}

fn collect_preset(
    preset: &'static PinPreset,
    visited: &mut Vec<&'static str>,
    out: &mut Vec<Address>,
) {
    if visited.contains(&preset.id) {
        return;
    }
    visited.push(preset.id);
    for included in preset.includes {
        if let Some(child) = pin_preset(included) {
            collect_preset(child, visited, out);
        }
    }
    for entry in preset.contracts {
        if !out.contains(&entry.address) {
            out.push(entry.address);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_builtin_preset_resolves_without_duplicates() {
        for preset in PIN_PRESETS {
            let resolved = resolve_pin_preset(preset.id, preset.chain_id).expect("preset resolves");
            assert!(
                !resolved.is_empty(),
                "preset `{}` resolved to no addresses",
                preset.id
            );
            let unique: std::collections::HashSet<_> = resolved.iter().copied().collect();
            assert_eq!(unique.len(), resolved.len(), "duplicate in `{}`", preset.id);
        }

        let defi = resolve_pin_preset("defi", ETHEREUM_MAINNET).expect("defi");
        for sub in [
            "tokens",
            "uniswap-v2",
            "uniswap-v3",
            "uniswap-v4",
            "aave-v3",
            "aave-v4",
            "lido",
        ] {
            for addr in resolve_pin_preset(sub, ETHEREUM_MAINNET).expect(sub) {
                assert!(
                    defi.contains(&addr),
                    "defi bundle missing {addr} from {sub}"
                );
            }
        }
        assert!(resolve_pin_preset("unknown-proto", ETHEREUM_MAINNET).is_err());
        assert!(resolve_pin_preset("uniswap-v3", 11_155_111).is_err());
    }
}

//! A Sepolia block access list as an eth/71 peer served it.

use alloy_primitives::{U256, keccak256};
use leani_primitives::{Address, StateDiff};

#[test]
fn sepolia_access_list_splits_into_post_values() {
    let raw =
        hex::decode(include_str!("fixtures/sepolia_bal_12072511.hex").trim()).expect("fixture hex");
    // Block 12,072,511's header commits to these bytes.
    assert_eq!(
        hex::encode(keccak256(&raw)),
        "c98dc49263eb7a1bdbd37173d8d73600f81b9368448a0bc4cfd9fbe8203fe8ee"
    );
    let diffs = StateDiff::from_block_access_list(&raw).expect("split");
    assert_eq!(diffs.len(), 243);
    let address: [u8; 20] = hex::decode("528e26b25a34a4a5d0dbda1d57d318153d2ed582")
        .expect("address hex")
        .try_into()
        .expect("20 bytes");
    let changes = diffs
        .iter()
        .find(|diff| diff.address == Address::new(address))
        .expect("account in the list")
        .account_changes()
        .expect("account changes");
    // Sepolia's eth_getBalance and eth_getStorageAt at the block return the
    // last change of each.
    assert_eq!(
        changes
            .balance_changes
            .last()
            .expect("balance")
            .post_balance,
        U256::from(16_521_647_873_149_061_861_234_u128)
    );
    let slot = changes
        .storage_changes
        .iter()
        .find(|slot| slot.slot == U256::from(0x35))
        .expect("slot 0x35");
    assert_eq!(
        slot.changes.last().expect("write").new_value,
        U256::from_str_radix(
            "fcbd40c3d28a370be41135b174807ade0e50bae3588016b16b362478d0d40c6d",
            16
        )
        .expect("value")
    );
}

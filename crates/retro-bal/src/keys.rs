//! What the corpus builds on its v1 files: an era's content as a replay
//! gathers it, the address and key indexes over the eras, and the state
//! root of a base.

mod addresses;
mod root;
mod write;

pub use self::addresses::{
    AddressIndex, KeyIndex, extend_address_index, extend_key_index, merge_address_indexes,
    write_address_index, write_key_index,
};
#[cfg(test)]
pub(crate) use self::root::lean_root_with;
pub(crate) use self::{root::lean_state_root, write::EraContent};

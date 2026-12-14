//! An exported era against the public mirror's file of the same era, record
//! by record. Run it with both paths:
//!
//! ```sh
//! LEANI_ERAE_PARITY_EXPORTED=<exported .erae> LEANI_ERAE_PARITY_MIRROR=<mirror .erae> \
//!   cargo test -p leani-source-erae --test mirror_parity -- --ignored
//! ```

use std::{fs::File, io::BufReader, path::Path};

use reth_era::{
    common::compression::snappy_decompress,
    e2s::types::{Entry, VERSION},
    ere::types::group::{DYNAMIC_BLOCK_INDEX, DynamicBlockIndex},
};

fn records(path: &str) -> impl Iterator<Item = Entry> {
    let mut reader = BufReader::with_capacity(1 << 20, File::open(path).expect("era file"));
    std::iter::from_fn(move || Entry::read(&mut reader).expect("e2store record"))
}

#[test]
#[ignore = "needs an exported era file and the mirror's file of the same era"]
fn exported_era_matches_a_mirror_era() {
    let exported = std::env::var("LEANI_ERAE_PARITY_EXPORTED").expect("LEANI_ERAE_PARITY_EXPORTED");
    let mirror = std::env::var("LEANI_ERAE_PARITY_MIRROR").expect("LEANI_ERAE_PARITY_MIRROR");
    assert_eq!(
        Path::new(&exported).file_name(),
        Path::new(&mirror).file_name(),
        "file names"
    );
    let mut compared = 0_u64;
    let mut ours = records(&exported);
    let mut theirs = records(&mirror);
    loop {
        match (ours.next(), theirs.next()) {
            (None, None) => break,
            (Some(ours), Some(theirs)) => {
                assert_eq!(ours.entry_type, theirs.entry_type, "record {compared} type");
                if ours.entry_type == DYNAMIC_BLOCK_INDEX {
                    let (ours, theirs) = (
                        DynamicBlockIndex::from_entry(&ours).expect("our index"),
                        DynamicBlockIndex::from_entry(&theirs).expect("mirror index"),
                    );
                    assert_eq!(ours.starting_number(), theirs.starting_number());
                    assert_eq!(ours.component_count(), theirs.component_count());
                    assert_eq!(ours.block_count(), theirs.block_count());
                } else if ours.entry_type != VERSION {
                    assert!(
                        snappy_decompress(&ours.data).expect("our record")
                            == snappy_decompress(&theirs.data).expect("mirror record"),
                        "record {compared} (type {:02x?}) differs",
                        ours.entry_type
                    );
                }
                compared += 1;
            }
            (ours, theirs) => panic!(
                "after {compared} records only one file continues: exported {}, mirror {}",
                ours.is_some(),
                theirs.is_some()
            ),
        }
    }
    println!("{compared} records equal");
}

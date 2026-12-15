//! Hash a manifest supplied on stdin by the offline archive signing station.
use std::io;

fn main() -> io::Result<()> {
    let mut hasher = blake3::Hasher::new();
    io::copy(&mut io::stdin().lock(), &mut hasher)?;
    println!("{}", hasher.finalize().to_hex());
    Ok(())
}

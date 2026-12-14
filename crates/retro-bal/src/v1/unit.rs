//! Units and index pages as zstd frames: one frame each, its decoded size in
//! the frame header, no dictionary, a window of at most 1 MiB, so a reader
//! checks the size before it allocates and never needs more memory than the
//! size declares.

use std::cell::RefCell;

use zstd::zstd_safe::{CParameter, DParameter};

/// Decoded bytes a unit fills to. A fragment of a split key ends with a
/// whole block's changes, so its unit can be larger.
pub(crate) const UNIT_BYTES: usize = 16 << 10;
const WINDOW_LOG: u32 = 20;

thread_local! {
    // A zstd context costs hundreds of kilobytes to set up, against units of
    // 16 KiB: each thread keeps one, its frames the same as a fresh one's.
    static COMPRESSOR: RefCell<Option<(i32, zstd::bulk::Compressor<'static>)>> =
        const { RefCell::new(None) };
    static DECOMPRESSOR: RefCell<Option<zstd::bulk::Decompressor<'static>>> =
        const { RefCell::new(None) };
}

/// `bytes` as one zstd frame at `level`.
pub(crate) fn compress(bytes: &[u8], level: i32) -> std::io::Result<Vec<u8>> {
    COMPRESSOR.with(|kept| {
        let mut kept = kept.borrow_mut();
        let compressor = match &mut *kept {
            Some((at, compressor)) if *at == level => compressor,
            _ => {
                let mut compressor = zstd::bulk::Compressor::new(level)?;
                compressor.set_parameter(CParameter::ContentSizeFlag(true))?;
                compressor.set_parameter(CParameter::ChecksumFlag(false))?;
                compressor.set_parameter(CParameter::DictIdFlag(false))?;
                compressor.set_parameter(CParameter::WindowLog(WINDOW_LOG))?;
                &mut kept.insert((level, compressor)).1
            }
        };
        compressor.compress(bytes)
    })
}

/// The bytes `frame` decodes to, refused when it declares more than `max`
/// or anything else than one frame of its declared size.
pub(crate) fn decompress(frame: &[u8], max: usize) -> Result<Vec<u8>, &'static str> {
    let size = zstd::zstd_safe::get_frame_content_size(frame)
        .map_err(|_| "is not a zstd frame")?
        .ok_or("does not declare its decoded size")?;
    let size = usize::try_from(size)
        .ok()
        .filter(|size| *size <= max)
        .ok_or("declares more decoded bytes than it may hold")?;
    let frame_bytes = zstd::zstd_safe::find_frame_compressed_size(frame)
        .map_err(|_| "is not a whole zstd frame")?;
    if frame_bytes != frame.len() {
        return Err("holds more than one zstd frame");
    }
    let decoded = DECOMPRESSOR.with(|kept| {
        let mut kept = kept.borrow_mut();
        if kept.is_none() {
            let mut decompressor =
                zstd::bulk::Decompressor::new().map_err(|_| "cannot start zstd")?;
            decompressor
                .set_parameter(DParameter::WindowLogMax(WINDOW_LOG))
                .map_err(|_| "cannot bound the zstd window")?;
            *kept = Some(decompressor);
        }
        let decompressor = kept.as_mut().ok_or("cannot start zstd")?;
        decompressor
            .decompress(frame, size)
            .map_err(|_| "does not decompress")
    })?;
    if decoded.len() != size {
        return Err("decodes to another size than it declares");
    }
    Ok(decoded)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A thread's reused zstd context makes the same frames as a fresh one,
    /// at each level, whatever it compressed before.
    #[test]
    fn a_reused_context_makes_the_frames_a_fresh_one_makes() {
        let fresh = |bytes: &[u8], level| {
            let mut compressor = zstd::bulk::Compressor::new(level).expect("context");
            compressor
                .set_parameter(CParameter::ContentSizeFlag(true))
                .expect("size");
            compressor
                .set_parameter(CParameter::ChecksumFlag(false))
                .expect("checksum");
            compressor
                .set_parameter(CParameter::DictIdFlag(false))
                .expect("dictionary");
            compressor
                .set_parameter(CParameter::WindowLog(WINDOW_LOG))
                .expect("window");
            compressor.compress(bytes).expect("compress")
        };
        for (n, level) in [(1_u32, 3), (2, 3), (3, 19), (4, 3), (5, 1)] {
            let bytes: Vec<u8> = (0..n * 9_000)
                .map(|i| u8::try_from(i % (n + 250)).expect("a byte"))
                .collect();
            let frame = compress(&bytes, level).expect("compress");
            assert_eq!(frame, fresh(&bytes, level), "input {n} at level {level}");
            assert_eq!(decompress(&frame, bytes.len()).expect("decompress"), bytes);
        }
    }

    /// A frame decodes to what it was made of; a frame declaring more than
    /// the reader allows, a truncated one and two frames are refused.
    #[test]
    fn a_unit_frame_is_bounded_and_whole() {
        let bytes: Vec<u8> = (0..40_000_u32).map(|n| (n % 251) as u8).collect();
        let frame = compress(&bytes, 3).expect("compress");
        assert!(frame.len() < bytes.len());
        assert_eq!(decompress(&frame, bytes.len()).expect("decodes"), bytes);
        assert!(
            decompress(&frame, bytes.len() - 1).is_err(),
            "more than allowed"
        );
        assert!(
            decompress(&frame[..frame.len() - 1], bytes.len()).is_err(),
            "truncated"
        );
        let mut two = frame.clone();
        two.extend_from_slice(&frame);
        assert!(decompress(&two, 2 * bytes.len()).is_err(), "two frames");
        assert_eq!(
            decompress(&compress(&[], 19).expect("empty"), 0).expect("empty"),
            Vec::<u8>::new()
        );
    }
}

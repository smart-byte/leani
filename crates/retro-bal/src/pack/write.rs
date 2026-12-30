//! Writing a pack: data pages in order, each index page's as one record, then
//! the index pages, the root pages and the top.

use std::{
    fs::File,
    io::{BufWriter, Read as _, Seek as _, SeekFrom, Write as _},
    path::{Path, PathBuf},
};

use super::{
    FANOUT, MAX_ROOTS, PackKey,
    index::{Child, encode, separator},
    page::StoredPage,
};
use crate::{
    format::{MAX_RECORD_BYTES, RECORD_HEADER_BYTES},
    v1::{FileKind, FileWriter, Footer, Section, Span, Written, compress, put_varint},
};

/// A record of the data pages one index page lists.
pub(super) const DATA: [u8; 2] = *b"WD";
/// A record of the index pages one root page lists.
pub(super) const INDEX: [u8; 2] = *b"WI";
/// The record of the root pages.
pub(super) const ROOTS: [u8; 2] = *b"WR";
/// The top: whether the pack is whole, its data pages, and the root pages.
pub(crate) const TOP: [u8; 2] = *b"WT";

/// What the content root covers of a pack besides its pages.
const CONTENT_DOMAIN: &[u8] = b"leani.pack.v1";

/// The content root of a pack of `span` whose decoded pages' hashes, one
/// after the other, `pages` took.
pub(super) fn content_root(span: &Span, whole: bool, pages: &blake3::Hasher) -> [u8; 32] {
    let mut root = blake3::Hasher::new();
    root.update(CONTENT_DOMAIN);
    root.update(&span.chain_id.to_le_bytes());
    root.update(&span.first_block.to_le_bytes());
    root.update(&span.blocks.to_le_bytes());
    root.update(&span.first_parent);
    root.update(&span.last_hash);
    root.update(&[u8::from(whole)]);
    root.update(pages.finalize().as_bytes());
    *root.finalize().as_bytes()
}

/// The index pages, kept in a file of their own until every data page is
/// written: they are nearly a hundredth of a pack.
struct Aside {
    path: PathBuf,
    file: BufWriter<File>,
}

impl Drop for Aside {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.path);
    }
}

pub(super) struct PackWriter {
    file: FileWriter,
    aside: Aside,
    kind: FileKind,
    span: Span,
    whole: bool,
    level: i32,
    /// The last key written and its last place.
    before: Option<(PackKey, u32)>,
    /// The pages of the index page being filled, and their entries.
    open: (Vec<u8>, Vec<Child>),
    index: Vec<Child>,
    content: blake3::Hasher,
    pages: u64,
    keys: u64,
    decoded: u64,
}

impl PackWriter {
    pub(super) fn create(
        path: &Path,
        kind: FileKind,
        span: Span,
        whole: bool,
        level: i32,
    ) -> std::io::Result<Self> {
        let aside = path.with_extension("index-partial");
        Ok(Self {
            file: FileWriter::create(path)?,
            aside: Aside {
                file: BufWriter::with_capacity(
                    1 << 20,
                    File::options()
                        .create(true)
                        .truncate(true)
                        .read(true)
                        .write(true)
                        .open(&aside)?,
                ),
                path: aside,
            },
            kind,
            span,
            whole,
            level,
            before: None,
            open: (Vec::new(), Vec::new()),
            index: Vec::new(),
            content: blake3::Hasher::new(),
            pages: 0,
            keys: 0,
            decoded: 0,
        })
    }

    /// Write `page`, which starts after every page so far.
    ///
    /// # Errors
    ///
    /// Fails when it does not, since no reader takes such a pack, or when it
    /// cannot be written.
    pub(super) fn page(&mut self, page: &StoredPage) -> std::io::Result<()> {
        if !page.edges.follow(self.before.as_ref()) {
            return Err(std::io::Error::other(
                "a page starts before the one before it ends",
            ));
        }
        if self.open.0.len() + page.frame.len() > MAX_RECORD_BYTES - RECORD_HEADER_BYTES {
            self.close()?;
        }
        self.open.0.extend_from_slice(&page.frame);
        self.open.1.push(Child {
            separator: separator(
                self.before.as_ref().map(|(key, _)| key),
                &page.edges.position(),
            ),
            bytes: length(&page.frame)?,
            check: page.check,
        });
        self.keys += page.edges.starts(page.keys, self.before.as_ref());
        self.before = Some(page.edges.last);
        self.content.update(&page.content);
        self.pages += 1;
        self.decoded += page.decoded as u64;
        if self.open.1.len() == FANOUT {
            self.close()?;
        }
        Ok(())
    }

    /// Write the data pages gathered and the index page that lists them.
    fn close(&mut self) -> std::io::Result<()> {
        let (pages, children) = std::mem::take(&mut self.open);
        let Some(first) = children.first() else {
            return Ok(());
        };
        let offset = self.file.put_unhashed(DATA, &pages)?;
        let frame = compress(&encode(offset, &children), self.level)?;
        self.aside.file.write_all(&frame)?;
        self.index.push(Child {
            separator: first.separator.clone(),
            bytes: length(&frame)?,
            check: super::check(&self.span.last_hash, &frame),
        });
        Ok(())
    }

    /// Write the index and the footer after the last page: a pack has one at
    /// least, its blocks'.
    pub(super) fn finish(mut self) -> std::io::Result<Written> {
        self.close()?;
        if self.index.len().div_ceil(FANOUT) > MAX_ROOTS {
            return Err(std::io::Error::other("it has more pages than a pack may"));
        }
        let mut aside = self.aside.file.get_ref().try_clone()?;
        self.aside.file.flush()?;
        aside.seek(SeekFrom::Start(0))?;
        let mut roots = Vec::new();
        let mut frames = Vec::new();
        for children in self.index.chunks(FANOUT) {
            let bytes: u64 = children.iter().map(|child| u64::from(child.bytes)).sum();
            let mut pages = vec![0; usize::try_from(bytes).map_err(std::io::Error::other)?];
            aside.read_exact(&mut pages)?;
            let offset = self.file.put_unhashed(INDEX, &pages)?;
            let frame = compress(&encode(offset, children), self.level)?;
            roots.push(Child {
                separator: children[0].separator.clone(),
                bytes: length(&frame)?,
                check: super::check(&self.span.last_hash, &frame),
            });
            frames.extend_from_slice(&frame);
        }
        let mut top = vec![u8::from(self.whole)];
        put_varint(&mut top, self.pages);
        let offset = self.file.put_unhashed(ROOTS, &frames)?;
        top.extend_from_slice(&encode(offset, &roots));
        let at = self.file.put(TOP, &compress(&top, self.level)?)?;
        let content_root = content_root(&self.span, self.whole, &self.content);
        self.file.finish(&Footer {
            kind: self.kind,
            chain_id: self.span.chain_id,
            first_block: self.span.first_block,
            blocks: self.span.blocks,
            first_parent: self.span.first_parent,
            last_hash: self.span.last_hash,
            keys: self.keys,
            decoded_bytes: self.decoded,
            content_root,
            changes_root: content_root,
            sections: vec![Section {
                kind: TOP,
                required: true,
                at,
            }],
        })
    }
}

fn length(frame: &[u8]) -> std::io::Result<u32> {
    u32::try_from(frame.len()).map_err(std::io::Error::other)
}

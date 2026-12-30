//! Checking that a pack is what a writer writes of what it holds.

use std::collections::HashSet;

use rayon::prelude::*;

use super::{
    BLOCKS, BlockFields, CODES, PackFile, PackKey, PackPage, PackPlace, STATE,
    index::separator,
    page::Edges,
    write::{DATA, INDEX, ROOTS, content_root},
};
use crate::{
    CorpusError,
    format::{RECORD_HEADER_BYTES, VERSION},
};

/// A data page: the separator it is listed by and what it holds.
struct Page {
    separator: Vec<u8>,
    edges: Edges,
    keys: usize,
    decoded: u64,
    content: blake3::Hash,
}

/// The data pages an index page lists.
struct Listed {
    /// Where they are.
    extent: (u64, u64),
    pages: Vec<Page>,
    /// The codes their values name and those they hold.
    named: HashSet<[u8; 32]>,
    codes: Vec<[u8; 32]>,
    blocks: u64,
}

/// Where the pages at `places` start and the bytes they take: they follow
/// one another.
fn extent(places: &[PackPlace]) -> (u64, u64) {
    let bytes = places.iter().map(|place| u64::from(place.bytes)).sum();
    (places.first().map_or(0, |place| place.offset), bytes)
}

impl PackFile {
    /// The edges of `page` once each of its versions is one a writer writes
    /// into this pack, passed to `each` with its key.
    ///
    /// # Errors
    ///
    /// Returns an error for a page that holds any other.
    pub(super) fn check_page(
        &self,
        page: &PackPage,
        mut each: impl FnMut(&PackKey, &[u8]),
    ) -> Result<Edges, CorpusError> {
        let (first, last) = (self.first_block(), self.last_block());
        // There is no state before genesis, and any other window without one
        // leaves it to the pack before.
        let has_start = self.whole() && first > 0;
        let in_place = |key: &PackKey, place: u32, value: &[u8]| match key.table() {
            _ if !key.known() => true,
            STATE => place > 0 || (has_start && !value.is_empty()),
            _ => place == 0,
        };
        let of_window = |key: &PackKey, fields: &[u8]| {
            let number = key.block_number();
            number.is_none_or(|number| {
                (first..last).contains(&number)
                    || number == last
                        && BlockFields::decode(fields)
                            .is_some_and(|fields| fields.hash == self.last_hash())
            })
        };
        let mut edges: Option<Edges> = None;
        for n in 0..page.len() {
            let before = edges.map(|edges| edges.last.0);
            let key = page
                .key(n, before.as_ref())
                .ok_or_else(|| self.invalid("a data page holds a key of no table"))?;
            for (place, value) in page.versions_at(n) {
                if u64::from(place) > self.footer().blocks
                    || !in_place(&key, place, value)
                    || !key.may_have(value)
                    || !of_window(&key, value)
                {
                    return Err(self.invalid(&format!(
                        "it holds a version at {place} of {key:?} no writer writes"
                    )));
                }
                each(&key, value);
                edges = Some(Edges {
                    first: edges.map_or((key, place), |edges| edges.first),
                    last: (key, place),
                });
            }
        }
        edges.ok_or_else(|| self.invalid("a data page holds nothing"))
    }

    /// The data pages the index page at `at` lists, each checked.
    fn listed(&self, at: &PackPlace) -> Result<Listed, CorpusError> {
        let index = self.read_index_page(at)?;
        let extent = extent(index.places());
        self.file().check_header(DATA, extent.0, extent.1)?;
        let stored = self.file().unchecked(extent.0, extent.1, DATA)?;
        let mut listed = Listed {
            extent,
            pages: Vec::with_capacity(index.places().len()),
            named: HashSet::new(),
            codes: Vec::new(),
            blocks: 0,
        };
        let mut from = 0;
        for (n, place) in index.places().iter().enumerate() {
            let to = from + place.bytes as usize;
            let page = self.open_page(place, &stored[from..to])?;
            from = to;
            let (decoded, content) = (page.len() as u64, blake3::hash(&page));
            let page = self.parse_page(page)?;
            let edges = self.check_page(&page, |key, value| match key.table() {
                CODES => listed.codes.extend(key.code_hash()),
                BLOCKS => listed.blocks += 1,
                _ if key.names_code() => listed.named.extend(<[u8; 32]>::try_from(value)),
                _ => {}
            })?;
            listed.pages.push(Page {
                separator: index.separator(n).to_vec(),
                edges,
                keys: page.len(),
                decoded,
                content,
            });
        }
        Ok(listed)
    }

    /// Check every byte of the pack: that its pages hold keys and versions a
    /// writer writes, in order, the codes its values name and no other, and
    /// every block's fields; that its index leads to each page as it starts;
    /// that its footer's counts and content root are those of the pages; and
    /// that the file holds nothing else.
    ///
    /// # Errors
    ///
    /// Returns an error for the first that is not so.
    pub fn verify(&self) -> Result<(), CorpusError> {
        let mut content = blake3::Hasher::new();
        let mut before: Option<(PackKey, u32)> = None;
        let (mut pages, mut keys, mut decoded, mut blocks) = (0_u64, 0_u64, 0_u64, 0_u64);
        let (mut named, mut codes) = (HashSet::new(), Vec::new());
        let (mut data, mut index) = (Vec::new(), Vec::new());
        for (start, root) in self.starts().zip(self.top().places()) {
            let root = self.read_root_page(root)?;
            let of_root = extent(root.places());
            self.file().check_header(INDEX, of_root.0, of_root.1)?;
            index.push(of_root);
            let listed: Vec<Listed> = (root.places().par_iter())
                .map(|at| self.listed(at))
                .collect::<Result<_, _>>()?;
            for (n, listed) in listed.into_iter().enumerate() {
                for (m, page) in listed.pages.iter().enumerate() {
                    let wanted =
                        separator(before.as_ref().map(|(key, _)| key), &page.edges.position());
                    if !page.edges.follow(before.as_ref())
                        || page.separator != wanted
                        || (m == 0 && root.separator(n) != wanted)
                        || (m == 0 && n == 0 && start != wanted)
                    {
                        return Err(
                            self.invalid("its index does not lead to its pages as they start")
                        );
                    }
                    pages += 1;
                    keys += page.edges.starts(page.keys, before.as_ref());
                    decoded += page.decoded;
                    content.update(page.content.as_bytes());
                    before = Some(page.edges.last);
                }
                blocks += listed.blocks;
                named.extend(listed.named);
                codes.extend(listed.codes);
                data.push(listed.extent);
            }
        }
        let footer = self.footer();
        if (pages, keys, decoded) != (self.pages(), footer.keys, footer.decoded_bytes) {
            return Err(self.invalid("it holds other pages or keys than it counts"));
        }
        // Each block's key is in the window and each key is there once.
        if blocks != footer.blocks {
            return Err(self.invalid("it lacks the fields of a block"));
        }
        if codes.len() != named.len() || codes.iter().any(|code| !named.contains(code)) {
            return Err(self.invalid("it holds other codes than its values name"));
        }
        if content_root(&self.span(), self.whole(), &content) != footer.content_root {
            return Err(self.invalid("its pages do not hash to its content root"));
        }
        self.verify_layout(data.into_iter().chain(index))
    }

    /// Check that the file is its version, the records whose payloads are at
    /// `pages`, the root pages, its sections and its footer, one after the
    /// other.
    fn verify_layout(&self, pages: impl Iterator<Item = (u64, u64)>) -> Result<(), CorpusError> {
        const HEADER: u64 = RECORD_HEADER_BYTES as u64;
        let file = self.file();
        let roots = extent(self.top().places());
        file.check_header(VERSION, HEADER, 0)?;
        file.check_header(ROOTS, roots.0, roots.1)?;
        let mut sections = self.footer().sections.clone();
        sections.sort_by_key(|section| section.at.offset);
        for section in &sections {
            file.record(section.at, section.kind)?;
        }
        let sections = (sections.iter()).map(|section| {
            let (start, bytes) = (section.at.offset, u64::from(section.at.bytes));
            (start.saturating_add(HEADER), bytes.saturating_sub(HEADER))
        });
        let footer = self.footer().encode().len() as u64;
        let footer = (file.size().saturating_sub(footer), footer);
        let mut end = HEADER;
        for (start, bytes) in pages.chain([roots]).chain(sections).chain([footer]) {
            if start.checked_sub(HEADER) != Some(end) {
                return Err(self.invalid("it holds bytes no record of it has"));
            }
            end = start + bytes;
        }
        Ok(())
    }
}

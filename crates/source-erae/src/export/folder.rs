//! [`ArchiveFolder`]: an archive folder's lock, scratch space and catalog.

use std::{
    fs::{self, File},
    io,
    path::{Path, PathBuf},
};

use url::Url;

use crate::{BLOCKS_PER_FILE, CATALOG_FILE, MAX_CATALOG_BYTES, parse_catalog};

use super::{ExportError, WrittenEra, sync_dir, write_synced};

/// The folder inside an archive folder for its lock and the files in
/// assembly. Anything else in it is left over from an interrupted run.
const SCRATCH: &str = ".leani-export";
const LOCK: &str = "lock";

/// An archive folder open for one export, which holds the folder's lock until
/// it is dropped.
#[derive(Debug)]
pub struct ArchiveFolder {
    path: PathBuf,
    scratch: PathBuf,
    pub(super) network: String,
    catalog: Vec<u8>,
    next_era: u64,
    _lock: File,
}

impl ArchiveFolder {
    /// Open `path` for an export of `network` eras from `first_era`, the
    /// network's [`super::first_post_merge_era`], on: create it with an empty
    /// catalog if it is missing, take its lock, and remove what an
    /// interrupted run left in its scratch folder.
    ///
    /// # Errors
    ///
    /// Returns [`ExportError::Locked`] while another export holds the folder,
    /// [`ExportError::Catalog`] for a catalog that is not a `network` eraE
    /// catalog, and an I/O error otherwise.
    pub fn open(path: &Path, network: &str, first_era: u64) -> Result<Self, ExportError> {
        fs::create_dir_all(path.join(SCRATCH))?;
        let path = path.canonicalize()?;
        let scratch = path.join(SCRATCH);
        let lock_path = scratch.join(LOCK);
        let lock = File::options()
            .create(true)
            .truncate(false)
            .write(true)
            .open(&lock_path)?;
        match lock.try_lock() {
            Ok(()) => {}
            Err(fs::TryLockError::WouldBlock) => return Err(ExportError::Locked(lock_path)),
            Err(fs::TryLockError::Error(error)) => return Err(error.into()),
        }
        for entry in fs::read_dir(&scratch)? {
            let entry = entry?;
            if entry.file_name() == LOCK {
                continue;
            }
            if entry.file_type()?.is_dir() {
                fs::remove_dir_all(entry.path())?;
            } else {
                fs::remove_file(entry.path())?;
            }
        }
        let catalog_path = path.join(CATALOG_FILE);
        let catalog = match fs::metadata(&catalog_path) {
            Ok(metadata) if metadata.len() > MAX_CATALOG_BYTES => {
                return Err(ExportError::Catalog(format!(
                    "{} is larger than {MAX_CATALOG_BYTES} bytes",
                    catalog_path.display()
                )));
            }
            Ok(_) => fs::read(&catalog_path)?,
            Err(error) if error.kind() == io::ErrorKind::NotFound => {
                File::create_new(&catalog_path)?.sync_all()?;
                sync_dir(&path)?;
                Vec::new()
            }
            Err(error) => return Err(error.into()),
        };
        let next_era = highest_era(&path, network, &catalog)?
            .map_or(first_era, |era| era.saturating_add(1).max(first_era));
        Ok(Self {
            path,
            scratch,
            network: network.to_owned(),
            catalog,
            next_era,
            _lock: lock,
        })
    }

    /// The era an export writes next: the one after the catalog's highest,
    /// and never one before the merge. Gaps in the catalog stay gaps.
    pub fn next_era(&self) -> u64 {
        self.next_era
    }

    /// Where era files are assembled before they move into the folder.
    pub fn scratch(&self) -> &Path {
        &self.scratch
    }

    /// The folder, as an absolute path.
    pub fn path(&self) -> &Path {
        &self.path
    }

    /// Add `written`, already in the folder, to the catalog. The new catalog
    /// is written and synced beside the old one and renamed over it, so a
    /// reader sees the old catalog or the new one.
    ///
    /// # Errors
    ///
    /// Returns [`ExportError::ImmutableCatalog`] when the catalog cannot be
    /// replaced for lack of permission, and an I/O error otherwise. Either way
    /// the era file is removed, as no catalog lists it.
    pub fn append(&mut self, written: &WrittenEra) -> Result<(), ExportError> {
        let mut catalog = self.catalog.clone();
        if !catalog.is_empty() && !catalog.ends_with(b"\n") {
            catalog.push(b'\n');
        }
        catalog.extend_from_slice(
            format!("{}  {}\n", hex::encode(written.sha256), written.filename).as_bytes(),
        );
        let partial = self.scratch.join(format!("{CATALOG_FILE}.partial"));
        let catalog_path = self.path.join(CATALOG_FILE);
        let replaced = write_synced(&partial, &catalog)
            .map_err(ExportError::from)
            .and_then(|()| {
                fs::rename(&partial, &catalog_path).map_err(|error| {
                    if error.kind() == io::ErrorKind::PermissionDenied {
                        ExportError::ImmutableCatalog(catalog_path.clone())
                    } else {
                        error.into()
                    }
                })
            });
        if let Err(error) = replaced {
            let _ = fs::remove_file(&partial);
            let _ = fs::remove_file(self.path.join(&written.filename));
            return Err(error);
        }
        sync_dir(&self.path)?;
        self.catalog = catalog;
        self.next_era = written.era.saturating_add(1);
        Ok(())
    }
}

/// The highest era `catalog` lists, or `None` when it lists none.
fn highest_era(path: &Path, network: &str, catalog: &[u8]) -> Result<Option<u64>, ExportError> {
    if catalog.iter().all(u8::is_ascii_whitespace) {
        return Ok(None);
    }
    let invalid = |detail: String| {
        ExportError::Catalog(format!("{}: {detail}", path.join(CATALOG_FILE).display()))
    };
    let base_url = Url::from_directory_path(path)
        .map_err(|()| invalid("the folder path is not absolute".to_owned()))?;
    let objects =
        parse_catalog(network, &base_url, catalog).map_err(|error| invalid(error.to_string()))?;
    Ok(objects
        .last()
        .map(|object| object.advertised_range.start().0 / BLOCKS_PER_FILE))
}

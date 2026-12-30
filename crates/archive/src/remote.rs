//! A corpus read from a web server by byte range. The manifest must carry a
//! signature by a trusted signer; the files it lists are then checked record
//! by record against their roots, so the server can withhold data but not
//! forge it.

use std::{
    collections::HashMap,
    path::PathBuf,
    sync::{Arc, OnceLock, mpsc::RecvTimeoutError},
    time::Duration,
};

use alloy_primitives::{Address, B256, Signature};
use leani_retro_bal::{Manifest, ManifestFile, RangeRead};
use reqwest::header::{CONTENT_RANGE, RANGE};
use tokio::runtime::Handle;
use url::Url;

use crate::{
    ArchiveError, Bundle, Corpus, DiskCache, Locator, LocatorManifest, Opener, PACKS_DIRECTORY,
    PackCache, PackSet, Packs, Periods, STOP_CHECK,
    clients::Clients,
    release::{RELEASE, Release, ReleasePart, Releases, VerifiedRelease},
    requests::{Request, Requests},
};

/// Filters a remote read fetches at once.
const PREFETCH_FILTERS: usize = 32;
/// Tries of one range request: a dropped connection, a timeout, an
/// overloaded or failing server get another.
const ATTEMPTS: u32 = 3;
/// How long the second try waits, and each later one that much longer.
const RETRY_AFTER: Duration = Duration::from_millis(250);
/// How long a release whose signature matches neither its bytes waits
/// before both files are fetched again: a publisher replaces them one after the other.
#[cfg(not(test))]
const SIGNATURE_RETRY_AFTER: Duration = Duration::from_secs(1);
#[cfg(test)]
const SIGNATURE_RETRY_AFTER: Duration = Duration::from_millis(1);

/// A remote archive stores each file above its manifest's piece size as
/// pieces of exactly that size, the last one shorter, named `<file>.0000`,
/// `<file>.0001` and on: CDNs cache files only up to a size (Cloudflare
/// 512 MB on most plans) and send every request for a larger one to their
/// origin. This size when a manifest names none.
pub const PIECE_BYTES: u64 = 256 << 20;
/// The piece sizes a manifest may name: a request reads within one piece.
const PIECE_SIZES: std::ops::RangeInclusive<u64> = (1 << 20)..=(4 << 30);
/// The pieces a file may take: their names have four digits.
pub const MAX_PIECES: u64 = 10_000;

/// The piece size a manifest naming `listed` stores its `files` in.
fn piece_bytes(listed: Option<u64>, files: &[ManifestFile]) -> Result<u64, ArchiveError> {
    let piece = match listed {
        None => PIECE_BYTES,
        Some(bytes) if PIECE_SIZES.contains(&bytes) => bytes,
        Some(bytes) => {
            return Err(ArchiveError::Invalid(format!(
                "a manifest names pieces of {bytes} bytes, outside {PIECE_SIZES:?}"
            )));
        }
    };
    if let Some(file) = files
        .iter()
        .find(|file| file.bytes.div_ceil(piece) > MAX_PIECES)
    {
        return Err(ArchiveError::Invalid(format!(
            "{} takes more than {MAX_PIECES} pieces of {piece} bytes",
            file.name
        )));
    }
    Ok(piece)
}

/// The file next to a manifest that holds its signature: 65 bytes as hex,
/// an EIP-191 personal-message signature of the manifest's bytes.
pub const SIGNATURE_SUFFIX: &str = ".sig";

/// One file on a web server, read by `Range` requests from blocking threads.
#[derive(Debug)]
pub(crate) struct HttpFile {
    clients: Clients,
    url: Url,
    runtime: Handle,
    /// Its archive's requests in flight.
    requests: Arc<Requests>,
    size: OnceLock<u64>,
    /// The size of the pieces the server stores the file as, if it does.
    piece_bytes: Option<u64>,
}

/// Why a range request failed: `Again` for what another try may not meet.
enum Failure {
    Again(std::io::Error),
    Final(std::io::Error),
}

impl HttpFile {
    pub(crate) fn new(
        clients: Clients,
        url: Url,
        runtime: Handle,
        requests: Arc<Requests>,
    ) -> Self {
        Self {
            clients,
            url,
            runtime,
            requests,
            size: OnceLock::new(),
            piece_bytes: None,
        }
    }

    /// The answer to a `Range` request, refused past `limit` bytes, after
    /// up to [`ATTEMPTS`] tries, none more once the thread's stop says so,
    /// and none at all on a thread that may not wait.
    fn get(
        &self,
        url: &Url,
        range: &str,
        limit: usize,
    ) -> std::io::Result<(Option<String>, Vec<u8>)> {
        if !crate::waits() {
            return Err(crate::would_wait());
        }
        let stop = crate::Stop::current();
        let (clients, requests) = (self.clients.clone(), self.requests.clone());
        let (url, range, stopping) = (url.clone(), range.to_owned(), stop.clone());
        let work = async move {
            let mut attempt = 1;
            loop {
                let started = requests.start().await?;
                let answer = Self::request(&clients, &started, &url, &range, limit).await;
                drop(started);
                match answer {
                    Ok(answer) => return Ok(answer),
                    Err(Failure::Again(_))
                        if attempt < ATTEMPTS
                            && stopping.as_ref().is_none_or(|stop| stop.check().is_ok()) =>
                    {
                        tokio::time::sleep(RETRY_AFTER * attempt).await;
                        attempt += 1;
                    }
                    Err(Failure::Again(error) | Failure::Final(error)) => return Err(error),
                }
            }
        };
        // A runtime that shuts down drops its tasks, where a timer polled on
        // this thread would panic.
        let (answer, answered) = std::sync::mpsc::sync_channel(1);
        let work = self.runtime.spawn(async move {
            let _ = answer.send(work.await);
        });
        // Waited for in slices, so a stalled request is given up once the
        // thread's stop says so, dropping it and its permit.
        loop {
            match answered.recv_timeout(STOP_CHECK) {
                Ok(answer) => return answer,
                Err(RecvTimeoutError::Timeout) => {
                    if let Some(Err(error)) = stop.as_ref().map(crate::Stop::check) {
                        work.abort();
                        return Err(std::io::Error::other(error));
                    }
                }
                Err(RecvTimeoutError::Disconnected) => {
                    return Err(std::io::Error::other("the runtime dropped the request"));
                }
            }
        }
    }

    async fn request(
        clients: &Clients,
        started: &Request,
        url: &Url,
        range: &str,
        limit: usize,
    ) -> Result<(Option<String>, Vec<u8>), Failure> {
        let again = |error| Failure::Again(std::io::Error::other(error));
        let response = clients
            .pick(started.in_flight())
            .get(url.clone())
            .header(RANGE, range)
            .send()
            .await
            .map_err(|error| again(format!("{url}: {error}")))?;
        clients.answered_over(response.version());
        let status = response.status();
        if status != reqwest::StatusCode::PARTIAL_CONTENT {
            let error = format!("{url} answered {status} to a range request");
            return Err(
                if status == reqwest::StatusCode::TOO_MANY_REQUESTS || status.is_server_error() {
                    again(error)
                } else if status == reqwest::StatusCode::NOT_FOUND {
                    // Told apart from other refusals: a read does without
                    // an index a newer release replaced.
                    Failure::Final(std::io::Error::new(std::io::ErrorKind::NotFound, error))
                } else {
                    Failure::Final(std::io::Error::other(error))
                },
            );
        }
        let content_range = response
            .headers()
            .get(CONTENT_RANGE)
            .and_then(|value| value.to_str().ok())
            .map(str::to_owned);
        let body = read_limited(response, limit)
            .await
            .map_err(|error| again(format!("{url}: {error}")))?;
        started.answered();
        Ok((content_range, body))
    }

    /// Fills `buffer` from `url`'s bytes at `offset`.
    fn read_range(&self, url: &Url, buffer: &mut [u8], offset: u64) -> std::io::Result<()> {
        if buffer.is_empty() {
            return Ok(());
        }
        let last = offset + (buffer.len() as u64 - 1);
        let reply = self.get(url, &format!("bytes={offset}-{last}"), buffer.len())?;
        let (bytes, _) = checked_range(url, reply, offset, buffer.len())?;
        buffer.copy_from_slice(&bytes);
        Ok(())
    }

    /// The URL that serves the file's byte at `offset`, and that byte's
    /// offset there: in its piece, for a file stored in pieces.
    fn piece(&self, offset: u64) -> (Url, u64) {
        let Some(piece) = self.piece_bytes else {
            return (self.url.clone(), offset);
        };
        let mut url = self.url.clone();
        url.set_path(&piece_name(self.url.path(), offset / piece));
        (url, offset % piece)
    }
}

fn checked_range(
    url: &Url,
    (served, body): (Option<String>, Vec<u8>),
    first: u64,
    length: usize,
) -> std::io::Result<(Vec<u8>, Option<u64>)> {
    let last = first + length as u64 - 1;
    let total = served
        .as_deref()
        .and_then(|range| range.strip_prefix(&format!("bytes {first}-{last}/")));
    let size = total
        .filter(|text| text.bytes().all(|byte| byte.is_ascii_digit()))
        .and_then(|text| text.parse::<u64>().ok());
    if total != Some("*") && size.is_none_or(|size| size <= last) {
        return Err(std::io::Error::new(
            std::io::ErrorKind::UnexpectedEof,
            format!(
                "{url} sent {} for bytes {first}-{last}",
                served.as_deref().unwrap_or("no range")
            ),
        ));
    }
    if body.len() == length {
        return Ok((body, size));
    }
    Err(std::io::Error::new(
        std::io::ErrorKind::UnexpectedEof,
        format!("{url} sent {} of {length} bytes", body.len()),
    ))
}

impl RangeRead for HttpFile {
    fn size(&self) -> std::io::Result<u64> {
        if let Some(size) = self.size.get() {
            return Ok(*size);
        }
        let reply = self.get(&self.url, "bytes=0-0", 1)?;
        let (_, size) = checked_range(&self.url, reply, 0, 1)?;
        let size = size.ok_or_else(|| {
            std::io::Error::other(format!("{} names no size in Content-Range", self.url))
        })?;
        Ok(*self.size.get_or_init(|| size))
    }

    fn read_exact_at(&self, buffer: &mut [u8], offset: u64) -> std::io::Result<()> {
        if offset.checked_add(buffer.len() as u64).is_none() {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "range exceeds the largest file size",
            ));
        }
        let Some(piece) = self.piece_bytes else {
            return self.read_range(&self.url, buffer, offset);
        };
        let mut done = 0;
        while done < buffer.len() {
            let at = offset + done as u64;
            let within = at % piece;
            let take = usize::try_from(piece - within)
                .map_or(buffer.len() - done, |left| left.min(buffer.len() - done));
            self.read_range(&self.piece(at).0, &mut buffer[done..done + take], within)?;
            done += take;
        }
        Ok(())
    }

    fn read_later(
        &self,
        offset: u64,
        length: usize,
        done: Box<dyn FnOnce(std::io::Result<Vec<u8>>) + Send>,
    ) -> bool {
        let Some(end) = offset.checked_add(length as u64).filter(|_| length != 0) else {
            return false;
        };
        let (url, first) = self.piece(offset);
        // A range across pieces is a request of each: left to a read.
        if self.piece(end - 1).0 != url {
            return false;
        }
        // A request ahead takes a permit the reads in flight leave and
        // waits for none: one that had to wait is left to its read, which
        // then waits ahead of the requests of other reads' guesses.
        let Some(started) = self.requests.start_now() else {
            return false;
        };
        let clients = self.clients.clone();
        self.runtime.spawn(async move {
            let last = first + length as u64 - 1;
            let range = format!("bytes={first}-{last}");
            // One try: a read that waits for the range tries again, under
            // its own stop.
            let read = match Self::request(&clients, &started, &url, &range, length).await {
                Ok(reply) => checked_range(&url, reply, first, length).map(|(bytes, _)| bytes),
                Err(Failure::Again(error) | Failure::Final(error)) => Err(error),
            };
            drop(started);
            done(read);
        });
        true
    }
}

/// Bytes a manifest may take, far above a corpus of every era's.
const MANIFEST_LIMIT: usize = 64 << 20;
/// Bytes a manifest's signature file may take: a line for each of a few
/// signers.
pub const SIGNATURE_LIMIT: usize = 4 << 10;

/// `response`'s body, refused once it passes `limit` bytes: a server sends
/// what it likes.
async fn read_limited(mut response: reqwest::Response, limit: usize) -> Result<Vec<u8>, String> {
    if response
        .content_length()
        .is_some_and(|length| length > limit as u64)
    {
        return Err(format!("the answer is past {limit} bytes"));
    }
    let mut body = Vec::new();
    while let Some(chunk) = response.chunk().await.map_err(|error| error.to_string())? {
        if body.len() + chunk.len() > limit {
            return Err(format!("the answer is past {limit} bytes"));
        }
        body.extend_from_slice(&chunk);
    }
    Ok(body)
}

/// The signers of `manifest` that `signatures`, the lines of its `.sig`
/// file, name: each line is a signer's address and its EIP-191 signature of
/// the manifest's bytes, both hex, and counts only when the signature is
/// that signer's. In the file's order, without repeats; empty when no line
/// counts.
#[must_use]
pub fn manifest_signers(manifest: &[u8], signatures: &str) -> Vec<Address> {
    let mut signers = Vec::new();
    for line in signatures.lines() {
        let mut words = line.split_whitespace();
        let (Some(named), Some(signature), None) = (words.next(), words.next(), words.next())
        else {
            continue;
        };
        let Ok(named) = named.parse::<Address>() else {
            continue;
        };
        let recovered = alloy_primitives::hex::decode(signature)
            .ok()
            .and_then(|bytes| Signature::try_from(bytes.as_slice()).ok())
            .and_then(|signature| signature.recover_address_from_msg(manifest).ok());
        if recovered == Some(named) && !signers.contains(&named) {
            signers.push(named);
        }
    }
    signers
}

/// What a node keeps of a remote archive on its own disk: files found in
/// these directories are read from there, the others over the network, all
/// checked against the signed manifests alike.
#[derive(Debug, Default)]
pub struct LocalCopies {
    /// Era files of the corpus, and its packs in `packs/`.
    pub corpus: Option<PathBuf>,
    /// Period files.
    pub periods: Option<PathBuf>,
    /// An index bundle of the remote files.
    pub index: Option<Arc<Bundle>>,
    /// Where what reads fetch over the network is kept, within a size.
    pub cache: Option<Arc<DiskCache>>,
    /// What reads of packs keep in memory.
    pub pack_cache: Arc<PackCache>,
}

/// Sign `manifest`'s bytes as an EIP-191 message with the secp256k1 secret
/// `key`; return the signer and its line of a `.sig` file: the signer's
/// address and the signature, both hex.
///
/// # Errors
///
/// Returns an error for a key that is no valid secret.
pub fn sign_manifest(manifest: &[u8], key: &[u8; 32]) -> Result<(Address, String), ArchiveError> {
    let key = k256::ecdsa::SigningKey::from_slice(key)
        .map_err(|error| ArchiveError::Invalid(format!("signing key: {error}")))?;
    let (signature, recovery) = key
        .sign_prehash_recoverable(alloy_primitives::eip191_hash_message(manifest).as_slice())
        .map_err(|error| ArchiveError::Invalid(format!("signing: {error}")))?;
    let signer = Address::from_public_key(key.verifying_key());
    let signature =
        alloy_primitives::hex::encode_prefixed(Signature::from((signature, recovery)).as_bytes());
    Ok((signer, format!("{signer} {signature}")))
}

/// A server a remote archive's files come from.
struct Server<'a> {
    clients: Clients,
    base: &'a Url,
    runtime: &'a Handle,
}

/// Whether `url` holds what an archive's URL may not: credentials, a query
/// or a fragment. The URL is logged and named in errors, and its files are
/// joined to its path, which drops a query.
#[must_use]
pub fn holds_secret(url: &Url) -> bool {
    !url.username().is_empty()
        || url.password().is_some()
        || url.query().is_some()
        || url.fragment().is_some()
}

impl<'a> Server<'a> {
    fn new(base: &'a Url, runtime: &'a Handle) -> Result<Self, ArchiveError> {
        if holds_secret(base) {
            return Err(ArchiveError::Invalid(
                "the archive's URL holds credentials, a query or a fragment".to_owned(),
            ));
        }
        let _entered = runtime.enter();
        let clients = Clients::new()
            .map_err(|error| ArchiveError::Invalid(format!("HTTP client: {error}")))?;
        Ok(Self {
            clients,
            base,
            runtime,
        })
    }

    fn join(&self, name: &str) -> Result<Url, ArchiveError> {
        self.base
            .join(name)
            .map_err(|error| ArchiveError::Invalid(format!("{}{name}: {error}", self.base)))
    }

    /// The file `name`, refused past `limit` bytes; `None` when the server
    /// does not have it.
    fn fetch(&self, name: &str, limit: usize) -> Result<Option<Vec<u8>>, ArchiveError> {
        let url = self.join(name)?;
        let _entered = self.runtime.enter();
        let response = self
            .runtime
            .block_on(self.clients.first().get(url.clone()).send())
            .map_err(|error| ArchiveError::Invalid(format!("{url}: {error}")))?;
        if response.status() == reqwest::StatusCode::NOT_FOUND {
            return Ok(None);
        }
        let response = response
            .error_for_status()
            .map_err(|error| ArchiveError::Invalid(format!("{url}: {error}")))?;
        self.runtime
            .block_on(read_limited(response, limit))
            .map(Some)
            .map_err(|error| ArchiveError::Invalid(format!("{url}: {error}")))
    }

    /// Whether the server sends the file `name` as the next `bytes` bytes
    /// `held` reads, compared as it streams in; `false` too when the server
    /// does not have it.
    fn sends(
        &self,
        name: &str,
        held: &mut impl std::io::Read,
        bytes: u64,
    ) -> Result<bool, ArchiveError> {
        let url = self.join(name)?;
        let invalid =
            |error: &dyn std::fmt::Display| ArchiveError::Invalid(format!("{url}: {error}"));
        let _entered = self.runtime.enter();
        self.runtime.block_on(async {
            let response = self
                .clients
                .first()
                .get(url.clone())
                .send()
                .await
                .map_err(|error| invalid(&error))?;
            if response.status() == reqwest::StatusCode::NOT_FOUND {
                return Ok(false);
            }
            let mut response = response
                .error_for_status()
                .map_err(|error| invalid(&error))?;
            let (mut sent, mut local) = (0_u64, Vec::new());
            while let Some(chunk) = response.chunk().await.map_err(|error| invalid(&error))? {
                sent += chunk.len() as u64;
                if sent > bytes {
                    return Ok(false);
                }
                local.resize(chunk.len(), 0);
                held.read_exact(&mut local)
                    .map_err(|error| invalid(&error))?;
                if *local != *chunk {
                    return Ok(false);
                }
            }
            Ok(sent == bytes)
        })
    }

    /// The manifest a release names as `part`, refused unless it is
    /// exactly the listed size and digest.
    fn part(&self, part: &ReleasePart) -> Result<Vec<u8>, ArchiveError> {
        if part.bytes > MANIFEST_LIMIT as u64 {
            return Err(ArchiveError::Invalid(format!(
                "{}{}: listed past the size a manifest may take",
                self.base, part.name
            )));
        }
        let bytes = self.fetch(&part.name, MANIFEST_LIMIT)?;
        self.checked(part, bytes)
    }

    /// `bytes` of `part` when they are its size and digest.
    fn checked(&self, part: &ReleasePart, bytes: Option<Vec<u8>>) -> Result<Vec<u8>, ArchiveError> {
        let invalid =
            |reason: &str| ArchiveError::Invalid(format!("{}{}: {reason}", self.base, part.name));
        let bytes =
            bytes.ok_or_else(|| invalid("the release names it, the server does not have it"))?;
        if !part.matches(&bytes) {
            return Err(invalid("not the size and digest the release names"));
        }
        Ok(bytes)
    }

    /// Opens the files `listed` in the server's `directory`, from `local`
    /// when it holds them, through `index` and `cache`, the server storing
    /// each above `piece_bytes` in pieces.
    #[allow(clippy::too_many_arguments)]
    fn files(
        &self,
        directory: Url,
        listed: &[ManifestFile],
        local: Option<PathBuf>,
        index: Option<Arc<Bundle>>,
        cache: Option<Arc<DiskCache>>,
        requests: Arc<Requests>,
        piece_bytes: u64,
    ) -> RemoteFiles {
        // A sidecar holds its file's key filters, which every read checks.
        let named = listed.iter().flat_map(|file| {
            std::iter::once((file.name.clone(), file.bytes, file.root)).chain(
                file.sidecar
                    .iter()
                    .map(|sidecar| (sidecar.name.clone(), sidecar.bytes, sidecar.root)),
            )
        });
        RemoteFiles {
            clients: self.clients.clone(),
            runtime: self.runtime.clone(),
            requests,
            directory,
            local,
            sizes: named
                .clone()
                .map(|(name, bytes, _)| (name, bytes))
                .collect(),
            roots: named.map(|(name, _, root)| (name, root)).collect(),
            index,
            cache,
            piece_bytes,
        }
    }
}

/// The signers a node trusts an archive's releases by: a release counts once
/// `threshold` distinct ones of them signed its bytes.
#[derive(Clone, Debug)]
pub struct Trust {
    pub signers: Vec<Address>,
    pub threshold: usize,
}

impl Trust {
    fn check(&self) -> Result<(), String> {
        if self.threshold == 0 || self.threshold > self.signers.len() {
            return Err(format!(
                "a threshold of {} among {} trusted signers",
                self.threshold,
                self.signers.len()
            ));
        }
        Ok(())
    }

    /// Authenticate the exact bytes before interpreting a signed file.
    /// Each trusted signer counts once regardless of line order or repeats.
    /// The caller checks the file format and freshness separately.
    ///
    /// # Errors
    ///
    /// Returns why the threshold is invalid or too few trusted signers
    /// signed these bytes.
    pub fn verify_signatures(&self, bytes: &[u8], signatures: &[u8]) -> Result<(), String> {
        self.check()?;
        let trusted = trusted_signers(self, bytes, signatures);
        if trusted < self.threshold {
            return Err(format!(
                "signed by {trusted} trusted signers, fewer than the {} it takes",
                self.threshold
            ));
        }
        Ok(())
    }
}

/// The chain a node reads releases of: its id, and its genesis hash when
/// the node knows it.
#[derive(Clone, Copy, Debug)]
pub struct Expected {
    pub chain_id: u64,
    pub genesis_hash: Option<alloy_primitives::B256>,
}

impl Expected {
    /// Parse a signed release after checking its signatures. When the
    /// expected genesis is unknown, only the chain ID identifies the chain.
    ///
    /// # Errors
    ///
    /// Returns why the release is malformed or names another chain.
    pub fn parse_release(self, bytes: &[u8]) -> Result<Release, String> {
        let release = Release::parse(bytes)?;
        if release.chain_id != self.chain_id
            || self
                .genesis_hash
                .is_some_and(|genesis| genesis != release.genesis_hash)
        {
            return Err(format!(
                "of chain {} with genesis {}, not this node's",
                release.chain_id, release.genesis_hash
            ));
        }
        Ok(release)
    }
}

/// Bytes a release may take.
pub const RELEASE_LIMIT: usize = 1 << 16;

/// The release at `base`, a directory URL ending in `/`, and the manifests
/// it names, once `trust` holds for its signature, it is of the `expected`
/// chain, newer than or the one `releases` kept, and each manifest is the
/// size and digest it names and fits it; then `releases` keeps it. Fetches
/// run on `runtime`.
///
/// # Errors
///
/// Returns why the release is refused: missing, signed by too few trusted
/// signers, of another chain, older or another of a sequence read before,
/// or with a manifest that is missing, other bytes or does not fit.
pub fn read_release(
    base: &Url,
    trust: &Trust,
    expected: Expected,
    runtime: &Handle,
    releases: Option<&Releases>,
) -> Result<VerifiedRelease, ArchiveError> {
    let server = Server::new(base, runtime)?;
    let signed = read_signed(base, trust, expected, &server, releases, true)?;
    let verified = read_parts(base, &server, signed, releases)?;
    if let Some(releases) = releases {
        let key = Releases::key(verified.release.chain_id, &trust.signers, trust.threshold);
        verified.record(releases, &key)?;
    }
    Ok(verified)
}

impl Releases {
    /// Start a reader from a local signed release and its detached signature.
    /// Call before opening the archive, with exclusive access to its directory.
    /// The release must agree with every head this directory recorded for the
    /// chain, including ones signed under a different trust policy.
    ///
    /// The caller supplies the approved bytes. A signature alone cannot
    /// establish that a previously unseen release is recent.
    ///
    /// # Errors
    ///
    /// Returns why the checkpoint is oversized, untrusted or conflicts with
    /// a previous record, its manifests failed verification or the reader
    /// could not store it. A failure leaves the prior rollback floor in place.
    pub fn record_checkpoint(
        &mut self,
        base: &Url,
        trust: &Trust,
        expected: Expected,
        runtime: &Handle,
        checkpoint: (Vec<u8>, Vec<u8>),
    ) -> Result<(), ArchiveError> {
        if checkpoint.0.len() > RELEASE_LIMIT || checkpoint.1.len() > SIGNATURE_LIMIT {
            return Err(ArchiveError::Invalid(
                "oversized release checkpoint".to_owned(),
            ));
        }
        let signed = signed(base, trust, expected, Some(self), checkpoint)?;
        let key = signed.key.clone();
        let server = Server::new(base, runtime)?;
        let verified = read_parts(base, &server, signed, Some(self))?;
        self.check_chain_history(&verified)?;
        verified.record(self, &key)
    }
}

/// The remote archive's release as [`read_release`] reads it when its
/// sequence is past `after`, and `None` before its manifests are fetched
/// when it is not; a server that gives none is an error here, not the kept
/// release. It is checked against `releases`, which also gives the
/// manifests it keeps, but not recorded: a node records it with
/// [`VerifiedRelease::record`] once it opened what the release names.
///
/// # Errors
///
/// As [`read_release`].
pub fn read_newer_release(
    base: &Url,
    trust: &Trust,
    expected: Expected,
    runtime: &Handle,
    releases: Option<&Releases>,
    after: Option<u64>,
) -> Result<Option<VerifiedRelease>, ArchiveError> {
    let server = Server::new(base, runtime)?;
    let signed = read_signed(base, trust, expected, &server, releases, false)?;
    if after.is_some_and(|after| signed.release.sequence <= after) {
        return Ok(None);
    }
    read_parts(base, &server, signed, releases).map(Some)
}

/// The release `releases` recorded as the newest of `trust` and the
/// `expected` chain, read from the bytes kept with it, and its manifests,
/// from there or from `base`: `None` when it recorded none. A node starts
/// on it when it cannot start on the release its server gives.
///
/// # Errors
///
/// As [`read_release`].
pub fn read_kept_release(
    base: &Url,
    trust: &Trust,
    expected: Expected,
    runtime: &Handle,
    releases: &Releases,
) -> Result<Option<VerifiedRelease>, ArchiveError> {
    trust
        .check()
        .map_err(|reason| ArchiveError::Invalid(format!("{base}{RELEASE}: {reason}")))?;
    let key = Releases::key(expected.chain_id, &trust.signers, trust.threshold);
    let signature = format!("{RELEASE}{SIGNATURE_SUFFIX}");
    let Some(kept) = releases
        .kept(&key, RELEASE, RELEASE_LIMIT)
        .zip(releases.kept(&key, &signature, SIGNATURE_LIMIT))
    else {
        return Ok(None);
    };
    let signed = signed(base, trust, expected, Some(releases), kept)?;
    read_parts(base, &Server::new(base, runtime)?, signed, Some(releases)).map(Some)
}

/// A release read and checked against its signers, with its bytes.
struct Signed {
    release: Release,
    previous: Option<crate::ReleaseHead>,
    digest: B256,
    key: String,
    kept: crate::release::KeptFiles,
}

/// The release `server` holds, signed by `trust`, of the `expected` chain
/// and no older than one `releases` recorded, with the digest of its bytes;
/// with `fallback`, the one `releases` kept while the server gives none.
fn read_signed(
    base: &Url,
    trust: &Trust,
    expected: Expected,
    server: &Server<'_>,
    releases: Option<&Releases>,
    fallback: bool,
) -> Result<Signed, ArchiveError> {
    let invalid = |reason: String| ArchiveError::Invalid(format!("{base}{RELEASE}: {reason}"));
    trust.check().map_err(invalid)?;
    let signature = format!("{RELEASE}{SIGNATURE_SUFFIX}");
    let key = Releases::key(expected.chain_id, &trust.signers, trust.threshold);
    let fetch = || {
        server
            .fetch(RELEASE, RELEASE_LIMIT)
            .and_then(|bytes| Ok(bytes.zip(server.fetch(&signature, SIGNATURE_LIMIT)?)))
    };
    let mut fetched = fetch();
    // A pair that no signer signed may be a read between the publisher's two uploads.
    if crate::waits()
        && matches!(&fetched, Ok(Some((bytes, signatures)))
            if manifest_signers(bytes, &String::from_utf8_lossy(signatures)).is_empty())
    {
        std::thread::sleep(SIGNATURE_RETRY_AFTER);
        fetched = fetch();
    }
    let trusted_signers =
        |bytes: &[u8], signatures: &[u8]| trusted_signers(trust, bytes, signatures);
    let kept = || {
        releases.filter(|_| fallback).and_then(|releases| {
            Some((
                releases.kept(&key, RELEASE, RELEASE_LIMIT)?,
                releases.kept(&key, &signature, SIGNATURE_LIMIT)?,
            ))
        })
    };
    let read = match fetched {
        Ok(Some((bytes, signatures)))
            if trusted_signers(&bytes, &signatures) >= trust.threshold =>
        {
            (bytes, signatures)
        }
        // A release under another one's signature, as a cache serves the two
        // objects apart while they change, counts as none.
        Ok(Some(fetched)) => kept().unwrap_or(fetched),
        failed => kept().map_or_else(
            || failed.and_then(|_| Err(invalid("the server has none or no signature".to_owned()))),
            Ok,
        )?,
    };
    signed(base, trust, expected, releases, read)
}

/// The signers of `trust` among those whose lines in `signatures` count
/// for `bytes`.
fn trusted_signers(trust: &Trust, bytes: &[u8], signatures: &[u8]) -> usize {
    manifest_signers(bytes, &String::from_utf8_lossy(signatures))
        .into_iter()
        .filter(|signer| trust.signers.contains(signer))
        .count()
}

/// The release in `bytes` under `signatures`, checked as [`read_signed`]
/// says.
fn signed(
    base: &Url,
    trust: &Trust,
    expected: Expected,
    releases: Option<&Releases>,
    (bytes, signatures): (Vec<u8>, Vec<u8>),
) -> Result<Signed, ArchiveError> {
    let invalid = |reason: String| ArchiveError::Invalid(format!("{base}{RELEASE}: {reason}"));
    let key = Releases::key(expected.chain_id, &trust.signers, trust.threshold);
    let signature = format!("{RELEASE}{SIGNATURE_SUFFIX}");
    trust
        .verify_signatures(&bytes, &signatures)
        .map_err(invalid)?;
    let release = expected.parse_release(&bytes).map_err(invalid)?;
    let digest = leani_retro_bal::digest(&bytes);
    let previous = match releases {
        Some(releases) => releases.checked_head(&key, &release, digest)?,
        None => None,
    };
    Ok(Signed {
        release,
        previous,
        digest,
        key,
        kept: crate::release::KeptFiles(vec![(RELEASE.to_owned(), bytes), (signature, signatures)]),
    })
}

/// The manifests `release` names, each checked against it: taken from the
/// bytes `releases` keeps with the release read before when they are the
/// manifest's size and digest, and fetched from `server` otherwise.
fn read_parts(
    base: &Url,
    server: &Server<'_>,
    signed: Signed,
    releases: Option<&Releases>,
) -> Result<VerifiedRelease, ArchiveError> {
    let Signed {
        release,
        previous,
        digest,
        key,
        mut kept,
    } = signed;
    // Most manifests of a release are those of the one before, and a
    // release may follow every few minutes.
    let mut part = |part: &ReleasePart| -> Result<Vec<u8>, ArchiveError> {
        let name = format!("{}.part", alloy_primitives::hex::encode(part.digest));
        let held = releases.and_then(|releases| releases.kept(&key, &name, MANIFEST_LIMIT));
        let bytes = match server.checked(part, held) {
            Ok(bytes) => bytes,
            Err(_) => server.part(part)?,
        };
        kept.0.push((name, bytes.clone()));
        Ok(bytes)
    };
    let corpus = Manifest::parse(&part(&release.corpus)?)?;
    let periods = release
        .periods
        .as_ref()
        .map(|listed| {
            Periods::parse(&part(listed)?)
                .map_err(|reason| ArchiveError::Invalid(format!("{base}{}: {reason}", listed.name)))
        })
        .transpose()?;
    let logs = release
        .logs
        .as_ref()
        .map(|listed| Ok::<_, ArchiveError>(Manifest::parse_logs(&part(listed)?)?))
        .transpose()?;
    let locator = release
        .locator
        .as_ref()
        .map(|listed| {
            LocatorManifest::parse(&part(listed)?)
                .map_err(|reason| ArchiveError::Invalid(format!("{base}{}: {reason}", listed.name)))
        })
        .transpose()?;
    let packs = release
        .packs
        .as_ref()
        .map(|listed| {
            Packs::parse(&part(listed)?)
                .map_err(|reason| ArchiveError::Invalid(format!("{base}{}: {reason}", listed.name)))
        })
        .transpose()?;
    let open = release
        .open
        .as_ref()
        .map(|listed| Ok::<_, ArchiveError>(Manifest::parse(&part(listed)?)?))
        .transpose()?;
    let verified = VerifiedRelease::new(
        release, corpus, periods, logs, locator, packs, open, digest, kept,
    )?;
    if let Some(head) = previous {
        verified.check_previous_head(head)?;
    }
    Ok(verified)
}

/// The logs corpus `release` names, in its archive's `logs/` directory at
/// `base`: its manifest, its directory and an opener of its files, found in
/// `copies` when it holds them, which `cache` keeps what they fetch in.
/// `None` when the release names no logs corpus.
///
/// # Errors
///
/// Returns an error when the files cannot be sized for the server's pieces.
pub fn open_remote_logs(
    base: &Url,
    release: &VerifiedRelease,
    runtime: &Handle,
    copies: Option<PathBuf>,
    cache: Option<Arc<DiskCache>>,
) -> Result<Option<(Manifest, PathBuf, Box<Opener>)>, ArchiveError> {
    let Some(manifest) = release.logs.clone() else {
        return Ok(None);
    };
    let server = Server::new(base, runtime)?;
    let directory = server.join("logs/")?;
    let files = server.files(
        directory.clone(),
        &manifest.files,
        copies,
        None,
        cache,
        Requests::new(),
        piece_bytes(manifest.piece_bytes, &manifest.files)?,
    );
    Ok(Some((
        manifest,
        PathBuf::from(directory.as_str()),
        Box::new(move |name| files.open(name)),
    )))
}

/// The locator `release` names, in its archive's `locator/` directory at
/// `base`, which `cache` keeps what its reads fetch of; `None` when the
/// release names none.
///
/// # Errors
///
/// Returns an error when `base` cannot name the locator's files.
pub fn open_remote_locator(
    base: &Url,
    release: &VerifiedRelease,
    runtime: &Handle,
    cache: Option<Arc<DiskCache>>,
) -> Result<Option<Locator>, ArchiveError> {
    let Some(manifest) = &release.locator else {
        return Ok(None);
    };
    let server = Server::new(base, runtime)?;
    let parts = || {
        manifest
            .segments
            .iter()
            .flat_map(|segment| segment.buckets.iter().chain([&segment.hashes]))
    };
    let files = RemoteFiles {
        clients: server.clients.clone(),
        runtime: runtime.clone(),
        requests: Requests::new(),
        directory: server.join("locator/")?,
        local: None,
        sizes: parts()
            .map(|part| (part.name.clone(), part.bytes))
            .collect(),
        roots: parts()
            .map(|part| (part.name.clone(), part.digest))
            .collect(),
        index: None,
        cache,
        piece_bytes: PIECE_BYTES,
    };
    Locator::published(manifest, |name| {
        files
            .open(name)
            .map_err(|error| ArchiveError::Invalid(format!("{base}locator/{name}: {error}")))
    })
    .map(Some)
}

/// The corpus `release` names at `base`, a directory URL ending in `/`,
/// read across the periods in its `periods/` directory when it names them.
/// Files found in `local` are read from there, all checked against the
/// release's roots alike. Reads run on blocking threads that `runtime`
/// serves.
///
/// # Errors
///
/// Returns an error when the periods do not fit the corpus or the files
/// cannot be sized for the server's pieces.
pub fn open_remote(
    base: &Url,
    release: &VerifiedRelease,
    runtime: &Handle,
    local: &LocalCopies,
) -> Result<Corpus, ArchiveError> {
    let server = Server::new(base, runtime)?;
    let manifest = release.corpus.clone();
    let periods_url = server.join("periods/")?;
    let requests = Requests::new();
    let files = |directory: Url, copies: Option<PathBuf>, listed: &[ManifestFile], pieces| {
        server.files(
            directory,
            listed,
            copies,
            local.index.clone(),
            local.cache.clone(),
            requests.clone(),
            pieces,
        )
    };
    let corpus_files = files(
        base.clone(),
        local.corpus.clone(),
        &manifest.files,
        piece_bytes(manifest.piece_bytes, &manifest.files)?,
    );
    let corpus = Corpus::with_manifest(
        manifest,
        PathBuf::from(base.as_str()),
        Box::new(move |name| corpus_files.open(name)),
    )?
    .with_prefetch(PREFETCH_FILTERS);
    let Some(periods) = release.periods.clone() else {
        return Ok(corpus);
    };
    let period_files = files(
        periods_url.clone(),
        local.periods.clone(),
        &period_listing(&periods),
        piece_bytes(periods.piece_bytes, &period_listing(&periods))?,
    );
    corpus.with_period_files(
        periods,
        PathBuf::from(periods_url.as_str()),
        Box::new(move |name| period_files.open(name)),
    )
}

/// The packs `release` names of its corpus, which is `corpus`, in its
/// archive's `packs/` directory at `base`: those `local` holds are read from
/// there. `None` when the release names none.
///
/// # Errors
///
/// Returns an error when the packs are not the corpus's or cannot be sized
/// for the server's pieces.
pub fn open_remote_packs(
    base: &Url,
    release: &VerifiedRelease,
    corpus: &Corpus,
    runtime: &Handle,
    local: &LocalCopies,
) -> Result<Option<PackSet>, ArchiveError> {
    let Some(packs) = release.packs.clone() else {
        return Ok(None);
    };
    let server = Server::new(base, runtime)?;
    let directory = server.join("packs/")?;
    let held = (local.corpus.as_ref()).map(|corpus| corpus.join(PACKS_DIRECTORY));
    let files = server.files(
        directory.clone(),
        &packs.files,
        held.clone(),
        local.index.clone(),
        local.cache.clone(),
        Requests::new(),
        piece_bytes(packs.piece_bytes, &packs.files)?,
    );
    PackSet::new(
        packs,
        corpus,
        PathBuf::from(directory.as_str()),
        Box::new(move |name| files.open(name)),
        |name| held.as_ref().is_some_and(|held| held.join(name).is_file()),
        local.pack_cache.clone(),
    )
    .map(Some)
}

/// Where a publisher keeps what a server serves at its root: the corpus,
/// and the periods, logs corpus and locator it serves in `periods/`, `logs/`
/// and `locator/`, which are the corpus's own `periods`, `logs` and
/// `locator` unless named. The packs it serves in `packs/` are always the
/// corpus's own.
#[derive(Clone, Copy, Debug)]
pub struct Layout<'a> {
    /// The corpus, at the server's root.
    pub corpus: &'a std::path::Path,
    /// The periods the server serves in `periods/`.
    pub periods: Option<&'a std::path::Path>,
    /// The logs corpus the server serves in `logs/`.
    pub logs: Option<&'a std::path::Path>,
    /// The locator the server serves in `locator/`.
    pub locator: Option<&'a std::path::Path>,
}

/// The segment, the bucket or `hashes`, and the digest that the published
/// `name` of a locator bucket or of a segment's hashes names, relative to
/// `locator/`: `None` for another file.
#[must_use]
pub fn locator_bucket(name: &str) -> Option<(&str, &str, &str)> {
    let (segment, file) = name.split_once('/')?;
    let (bucket, digest) = file.strip_suffix(".loc")?.split_once('-')?;
    (bucket.len() == 2 || bucket == "hashes").then_some((segment, bucket, digest))
}

impl Layout<'_> {
    /// The local file the server's path `name` holds.
    #[must_use]
    pub fn local(&self, name: &str) -> PathBuf {
        if let (Some(rest), Some(directory)) = (name.strip_prefix("locator/"), self.locator) {
            // A bucket is published under its digest, kept under its byte in
            // the segment that counts for its eras, as the segment's hashes
            // are under their name.
            if let Some((segment, bucket, _)) = locator_bucket(rest)
                && let Some(held) = crate::locator::segment_directory(directory, segment)
            {
                return held.join(format!("{bucket}.loc"));
            }
            return directory.join(rest);
        }
        for (prefix, directory) in [("periods/", self.periods), ("logs/", self.logs)] {
            if let (Some(rest), Some(directory)) = (name.strip_prefix(prefix), directory) {
                return directory.join(rest);
            }
        }
        self.corpus.join(name)
    }

    /// Whether `directory` is one the layout keeps files in: never one that
    /// does not exist.
    #[must_use]
    pub fn holds(&self, directory: &std::path::Path) -> bool {
        let Ok(directory) = std::fs::canonicalize(directory) else {
            return false;
        };
        let same = |of: &std::path::Path| std::fs::canonicalize(of).is_ok_and(|of| of == directory);
        same(self.corpus)
            || same(&self.corpus.join(PACKS_DIRECTORY))
            || self.periods.is_some_and(same)
            || self.logs.is_some_and(same)
            || self.locator.is_some_and(same)
    }
}

/// Compare what the server at `base`, a directory URL ending in `/`,
/// serves with what `local` keeps: every file [`published`] names, each as
/// the server stores it, in pieces above its listing's piece size. Returns
/// how many files were compared and the names of those the server sends
/// otherwise or lacks.
///
/// # Errors
///
/// Returns an error when a local file or manifest cannot be read or a
/// request fails.
pub fn compare_served(
    base: &Url,
    local: Layout<'_>,
    runtime: &Handle,
) -> Result<(usize, Vec<String>), ArchiveError> {
    let names = published(local)?;
    let server = Server::new(base, runtime)?;
    let mut differ = Vec::new();
    for (name, piece) in &names {
        if !served_alike(&server, &local.local(name), name, *piece)? {
            differ.push(name.clone());
        }
    }
    Ok((names.len(), differ))
}

/// Lay out in `out` what a server stores of the release `local` keeps:
/// every file [`published`] names but the release and its signature, which
/// go up last, each where the server keeps it and above its listing's piece
/// size as its pieces. A whole file is linked where `out` is on its file
/// system, and copied where not. Returns how many files it laid out.
///
/// # Errors
///
/// Returns an error when `out` is a directory `local` names, a manifest
/// cannot be read, or a file cannot be read or written.
pub fn stage(local: Layout<'_>, out: &std::path::Path) -> Result<usize, ArchiveError> {
    if local.holds(out) {
        return Err(ArchiveError::Invalid(format!(
            "{} holds the files to lay out: name another directory",
            out.display()
        )));
    }
    let signature = format!("{RELEASE}{SIGNATURE_SUFFIX}");
    let mut staged = 0;
    for (name, piece) in published(local)? {
        if name == RELEASE || name == signature {
            continue;
        }
        let (from, to) = (local.local(&name), out.join(&name));
        let io = |error: std::io::Error| ArchiveError::Invalid(format!("{name}: {error}"));
        // A locator's buckets and their hashes change as hashes are added:
        // one staged must still be the one released.
        if let Some((_, _, digest)) = name.strip_prefix("locator/").and_then(locator_bucket) {
            let held = alloy_primitives::hex::encode(leani_retro_bal::digest(
                &std::fs::read(&from).map_err(io)?,
            ));
            if held != digest {
                return Err(ArchiveError::Invalid(format!(
                    "{name}: the locator changed after it was released: release it again"
                )));
            }
        }
        if let Some(parent) = to.parent() {
            std::fs::create_dir_all(parent).map_err(io)?;
        }
        if std::fs::metadata(&from).map_err(io)?.len() > piece {
            write_pieces(&from, &to, piece).map_err(io)?;
        } else {
            place(&from, &to).map_err(io)?;
        }
        staged += 1;
    }
    Ok(staged)
}

/// Put the file at `from` at `to`, linked, or copied where it cannot be,
/// under a name of its own until whole, so `to` names a whole file
/// throughout.
fn place(from: &std::path::Path, to: &std::path::Path) -> std::io::Result<()> {
    let partial = partial_path(to);
    match std::fs::remove_file(&partial) {
        Err(error) if error.kind() != std::io::ErrorKind::NotFound => return Err(error),
        _ => {}
    }
    if std::fs::hard_link(from, &partial).is_err() {
        std::fs::copy(from, &partial)?;
    }
    std::fs::rename(&partial, to)?;
    // A rename onto a link of the same file leaves both names.
    match std::fs::remove_file(&partial) {
        Err(error) if error.kind() != std::io::ErrorKind::NotFound => Err(error),
        _ => Ok(()),
    }
}

/// Write the file at `path` as pieces of `piece` bytes named after `to`,
/// the last one shorter, each in full before it takes its name.
fn write_pieces(path: &std::path::Path, to: &std::path::Path, piece: u64) -> std::io::Result<()> {
    use std::io::Read as _;

    let mut file = std::fs::File::open(path)?;
    let size = file.metadata()?.len();
    let name = to
        .file_name()
        .ok_or_else(|| std::io::Error::other("a piece needs a file name"))?
        .to_string_lossy()
        .into_owned();
    for n in 0..size.div_ceil(piece) {
        let target = to.with_file_name(piece_name(&name, n));
        let partial = partial_path(&target);
        let mut written = std::fs::File::create(&partial)?;
        std::io::copy(&mut (&mut file).take(piece), &mut written)?;
        written.sync_all()?;
        std::fs::rename(&partial, &target)?;
    }
    Ok(())
}

fn partial_path(path: &std::path::Path) -> PathBuf {
    let mut partial = path.as_os_str().to_owned();
    partial.push(".partial");
    PathBuf::from(partial)
}

/// The name of piece `n` of the file `name`.
#[must_use]
pub fn piece_name(name: &str, n: u64) -> String {
    format!("{name}.{n:04}")
}

/// What a server publishes of the release `local` holds, by the path a node
/// reads each by, with the piece size above which the server stores it in
/// pieces: the release and its signature, the manifests it names, the
/// corpus's bundle and every file they list.
///
/// # Errors
///
/// Returns an error when the release or a manifest it names cannot be read
/// or parsed, or names pieces of a size no node reads.
pub fn published(local: Layout<'_>) -> Result<Vec<(String, u64)>, ArchiveError> {
    let read = |name: &str| {
        let path = local.local(name);
        std::fs::read(&path)
            .map_err(|error| ArchiveError::Invalid(format!("{}: {error}", path.display())))
    };
    let release = Release::parse(&read(RELEASE)?).map_err(|reason| {
        ArchiveError::Invalid(format!("{}: {reason}", local.local(RELEASE).display()))
    })?;
    let corpus = Manifest::parse(&read(&release.corpus.name)?)?;
    let whole = u64::MAX;
    let mut names: Vec<(String, u64)> = vec![
        (RELEASE.to_owned(), whole),
        (format!("{RELEASE}{SIGNATURE_SUFFIX}"), whole),
        (release.corpus.name.clone(), whole),
    ];
    let mut listed = |prefix: &str, files: &[ManifestFile], piece: u64| {
        for name in files.iter().flat_map(ManifestFile::names) {
            names.push((format!("{prefix}{name}"), piece));
        }
    };
    listed(
        "",
        &corpus.files,
        piece_bytes(corpus.piece_bytes, &corpus.files)?,
    );
    if let Some(part) = &release.open {
        let open = Manifest::parse(&read(&part.name)?)?;
        listed("", &open.files, piece_bytes(open.piece_bytes, &open.files)?);
    }
    let periods = release
        .periods
        .as_ref()
        .map(|part| {
            Periods::parse(&read(&part.name)?)
                .map(|periods| (part.name.clone(), periods))
                .map_err(|reason| ArchiveError::Invalid(format!("{}: {reason}", part.name)))
        })
        .transpose()?;
    if let Some((_, periods)) = &periods {
        let files = period_listing(periods);
        listed(
            "periods/",
            &files,
            piece_bytes(periods.piece_bytes, &files)?,
        );
    }
    let logs = release
        .logs
        .as_ref()
        .map(|part| {
            Ok::<_, ArchiveError>((part.name.clone(), Manifest::parse_logs(&read(&part.name)?)?))
        })
        .transpose()?;
    if let Some((_, logs)) = &logs {
        listed(
            "logs/",
            &logs.files,
            piece_bytes(logs.piece_bytes, &logs.files)?,
        );
    }
    if let Some(part) = &release.packs {
        let packs = Packs::parse(&read(&part.name)?)
            .map_err(|reason| ArchiveError::Invalid(format!("{}: {reason}", part.name)))?;
        listed(
            "packs/",
            &packs.files,
            piece_bytes(packs.piece_bytes, &packs.files)?,
        );
    }
    let locator = release
        .locator
        .as_ref()
        .map(|part| {
            LocatorManifest::parse(&read(&part.name)?)
                .map(|locator| (part.name.clone(), locator))
                .map_err(|reason| ArchiveError::Invalid(format!("{}: {reason}", part.name)))
        })
        .transpose()?;
    if let Some((_, locator)) = &locator {
        for segment in &locator.segments {
            for part in segment.buckets.iter().chain([&segment.hashes]) {
                names.push((format!("locator/{}", part.name), PIECE_BYTES));
            }
        }
    }
    names.extend(
        periods
            .map(|(name, _)| name)
            .into_iter()
            .chain(logs.map(|(name, _)| name))
            .chain(locator.map(|(name, _)| name))
            .chain(release.packs.map(|part| part.name))
            .chain(release.open.map(|part| part.name))
            .chain(corpus.bundles.into_iter().map(|bundle| bundle.name))
            .map(|name| (name, whole)),
    );
    Ok(names)
}

/// Whether the server sends `name` byte for byte as the file at `path`
/// holds it: whole, or above `piece` bytes as pieces of that size named
/// `<name>.0000` on, the last one shorter.
fn served_alike(
    server: &Server<'_>,
    path: &std::path::Path,
    name: &str,
    piece: u64,
) -> Result<bool, ArchiveError> {
    let io = |error: std::io::Error| ArchiveError::Invalid(format!("{}: {error}", path.display()));
    let mut file = std::io::BufReader::new(std::fs::File::open(path).map_err(io)?);
    let size = file.get_ref().metadata().map_err(io)?.len();
    if size <= piece {
        return server.sends(name, &mut file, size);
    }
    for n in 0..size.div_ceil(piece) {
        let bytes = piece.min(size - n * piece);
        if !server.sends(&piece_name(name, n), &mut file, bytes)? {
            return Ok(false);
        }
    }
    Ok(true)
}

/// The files a periods manifest lists, each opened sized as listed: its
/// periods and bases, and its address index and key indexes, which a server
/// stores in pieces as it does any large file.
fn period_listing(periods: &Periods) -> Vec<ManifestFile> {
    periods
        .files
        .iter()
        .chain(&periods.address_indexes)
        .chain(&periods.keys)
        .cloned()
        .collect()
}

/// Opens a remote archive's files: from a local directory that holds them,
/// else over HTTP, sized as the manifest lists them so no request asks.
struct RemoteFiles {
    clients: Clients,
    runtime: Handle,
    requests: Arc<Requests>,
    directory: Url,
    local: Option<PathBuf>,
    sizes: HashMap<String, u64>,
    /// Each file's root, which names its ranges in `cache`: a file under
    /// one name can be rewritten with another root.
    roots: HashMap<String, B256>,
    index: Option<Arc<Bundle>>,
    cache: Option<Arc<DiskCache>>,
    /// The size of the pieces the server stores files above it in.
    piece_bytes: u64,
}

impl RemoteFiles {
    fn open(&self, name: &str) -> std::io::Result<Arc<dyn RangeRead>> {
        if let Some(path) = self.local.as_ref().map(|local| local.join(name))
            && path.is_file()
        {
            let file: Arc<dyn RangeRead> = Arc::new(std::fs::File::open(path)?);
            return Ok(file);
        }
        let url = self.directory.join(name).map_err(std::io::Error::other)?;
        let mut file = HttpFile::new(
            self.clients.clone(),
            url,
            self.runtime.clone(),
            self.requests.clone(),
        );
        if let Some(size) = self.sizes.get(name) {
            let _ = file.size.set(*size);
            if *size > self.piece_bytes {
                file.piece_bytes = Some(self.piece_bytes);
            }
        }
        let file: Arc<dyn RangeRead> = Arc::new(file);
        let pack = std::path::Path::new(name).extension() == Some("pack".as_ref());
        let file = match (&self.cache, self.roots.get(name)) {
            (Some(cache), Some(root)) if pack => cache.wrap_pack(*root, file),
            (Some(cache), Some(root)) => cache.wrap(*root, file),
            _ => Arc::new(crate::disk_cache::Cached::transient(file)),
        };
        // A bundle kept from before the file was published again at another
        // size holds bytes that no longer fit it.
        Ok(match &self.index {
            Some(bundle)
                if self
                    .sizes
                    .get(name)
                    .is_none_or(|size| bundle.size_of(name) == Some(*size)) =>
            {
                bundle.overlay(name, file)
            }
            _ => file,
        })
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use super::*;

    /// A file above the piece size goes up as pieces of exactly that size,
    /// the last one shorter, under the names a node reads them by.
    #[test]
    fn a_file_is_laid_out_in_the_pieces_a_node_reads() {
        let directory = tempfile::tempdir().expect("tempdir");
        let file = directory.path().join("era.erarb");
        std::fs::write(&file, b"0123456789").expect("file");
        let out = directory.path().join("out");
        std::fs::create_dir_all(&out).expect("out");
        write_pieces(&file, &out.join("era.erarb"), 4).expect("pieces");
        let piece = |n| std::fs::read(out.join(piece_name("era.erarb", n))).expect("piece");
        assert_eq!(
            [piece(0), piece(1), piece(2)],
            [b"0123".to_vec(), b"4567".to_vec(), b"89".to_vec()]
        );
        assert_eq!(std::fs::read_dir(&out).expect("listing").count(), 3);
    }

    /// No server is opened under a URL that holds a secret, and the refusal
    /// does not repeat it.
    #[test]
    fn an_archive_url_with_a_secret_is_refused_unread() {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .build()
            .expect("runtime");
        let mut login = Url::parse("https://archive.example/corpus/").expect("url");
        login.set_username("reader").expect("username");
        login.set_password(Some("secret")).expect("password");
        let token = Url::parse("https://archive.example/corpus/?token=secret").expect("url");
        for url in [login, token] {
            let Err(error) = Server::new(&url, runtime.handle()) else {
                panic!("{url} is refused");
            };
            assert!(!error.to_string().contains("secret"), "{error}");
        }
    }

    /// A node that exits drops its runtime while threads still read: their
    /// requests fail, with a stop to watch or without.
    #[test]
    fn a_read_the_runtime_shuts_down_under_fails() {
        use std::io::Read as _;

        for stop in [None, Some(crate::Stop::at(None))] {
            let runtime = tokio::runtime::Builder::new_multi_thread()
                .enable_all()
                .build()
                .expect("runtime");
            let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("listener");
            let address = listener.local_addr().expect("address");
            let client = reqwest::Client::builder()
                .timeout(Duration::from_secs(60))
                .build()
                .expect("client");
            let file = HttpFile::new(
                Clients::of(client),
                Url::parse(&format!("http://{address}/file")).expect("url"),
                runtime.handle().clone(),
                Requests::new(),
            );
            let reading = std::thread::spawn(move || {
                let read = || file.read_exact_at(&mut [0; 4], 0);
                stop.map_or_else(read, |stop| stop.enter(read))
            });
            let (mut asked, _) = listener.accept().expect("connection");
            asked.read_exact(&mut [0; 16]).expect("a request");
            runtime.shutdown_background();
            let read = reading.join().expect("the read ends without a panic");
            assert!(read.is_err());
        }
    }

    /// A range request the server fails with 503 is tried again and
    /// answered; one it answers 404 is not tried again.
    #[test]
    fn a_failing_range_request_is_tried_again_and_a_missing_file_is_not() {
        use std::io::{Read as _, Write as _};

        let runtime = tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .build()
            .expect("runtime");
        let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("listener");
        let address = listener.local_addr().expect("address");
        let served = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let answers = [
            "HTTP/1.1 503 Service Unavailable\r\ncontent-length: 0\r\n\r\n",
            "HTTP/1.1 206 Partial Content\r\ncontent-range: bytes 0-3/4\r\ncontent-length: 4\r\n\r\nabcd",
            "HTTP/1.1 404 Not Found\r\ncontent-length: 0\r\n\r\n",
            "HTTP/1.1 503 Service Unavailable\r\ncontent-length: 0\r\n\r\n",
            "HTTP/1.1 206 Partial Content\r\ncontent-range: bytes 0-3/4\r\ncontent-length: 4\r\n\r\nabcd",
        ];
        let counter = served.clone();
        std::thread::spawn(move || {
            for (answer, stream) in answers.iter().zip(listener.incoming()) {
                let mut stream = stream.expect("connection");
                let mut request = [0; 1024];
                let _ = stream.read(&mut request);
                counter.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                stream.write_all(answer.as_bytes()).expect("answer");
            }
        });
        let client = reqwest::Client::builder()
            .pool_max_idle_per_host(0)
            .build()
            .expect("client");
        let url = |name: &str| Url::parse(&format!("http://{address}/{name}")).expect("url");
        let requests = Requests::new();
        let clients = Clients::of(client);
        let file = HttpFile::new(
            clients.clone(),
            url("file"),
            runtime.handle().clone(),
            requests.clone(),
        );
        let mut bytes = [0; 4];
        file.read_exact_at(&mut bytes, 0).expect("read after a 503");
        assert_eq!(&bytes, b"abcd");
        assert_eq!(served.load(std::sync::atomic::Ordering::Relaxed), 2);
        let busy = HttpFile::new(
            clients.clone(),
            url("file"),
            runtime.handle().clone(),
            Requests::of(0),
        );
        assert!(
            !busy.read_later(0, 4, Box::new(|_| ())),
            "no request ahead while the archive's requests are taken"
        );
        let missing = HttpFile::new(clients, url("missing"), runtime.handle().clone(), requests);
        let error = missing
            .read_exact_at(&mut bytes, 0)
            .expect_err("a missing file");
        assert_eq!(error.kind(), std::io::ErrorKind::NotFound);
        assert_eq!(
            served.load(std::sync::atomic::Ordering::Relaxed),
            3,
            "a 404 is not tried again"
        );
        let stop = crate::Stop::at(None);
        stop.stop();
        assert!(stop.enter(|| file.read_exact_at(&mut bytes, 0)).is_err());
        assert_eq!(
            served.load(std::sync::atomic::Ordering::Relaxed),
            4,
            "a read whose job stopped is not tried again"
        );
        let kept = crate::without_waiting(|| file.read_exact_at(&mut bytes, 0));
        assert_eq!(
            kept.expect_err("a request").kind(),
            std::io::ErrorKind::WouldBlock
        );
        assert_eq!(
            served.load(std::sync::atomic::Ordering::Relaxed),
            4,
            "a read that may not wait asks for nothing"
        );
    }

    #[test]
    fn a_range_must_fit_the_reported_file_size() {
        let url = Url::parse("http://localhost/data").expect("url");
        for size in ["", "abc", "+8", "4", "7", "8/8", "18446744073709551616"] {
            let reply = (Some(format!("bytes 4-7/{size}")), vec![0; 4]);
            assert!(checked_range(&url, reply, 4, 4).is_err(), "{size}");
        }
        for size in ["*", "8", "99"] {
            let reply = (Some(format!("bytes 4-7/{size}")), vec![0; 4]);
            assert!(checked_range(&url, reply, 4, 4).is_ok(), "{size}");
        }
    }

    /// A range the server answers with other bytes than it asked for, at
    /// the length asked for, is refused rather than cached as the file's.
    #[test]
    fn a_range_answered_for_other_bytes_is_refused() {
        use std::io::{Read as _, Write as _};

        let runtime = tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .build()
            .expect("runtime");
        let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("listener");
        let address = listener.local_addr().expect("address");
        std::thread::spawn(move || {
            for stream in listener.incoming().take(2) {
                let mut stream = stream.expect("connection");
                let mut request = [0; 1024];
                let _ = stream.read(&mut request);
                stream
                    .write_all(
                        b"HTTP/1.1 206 Partial Content\r\ncontent-range: bytes 4-7/8\r\ncontent-length: 4\r\n\r\nefgh",
                    )
                    .expect("answer");
            }
        });
        let client = reqwest::Client::builder()
            .pool_max_idle_per_host(0)
            .build()
            .expect("client");
        let url = Url::parse(&format!("http://{address}/file")).expect("url");
        let file = HttpFile::new(
            Clients::of(client),
            url,
            runtime.handle().clone(),
            Requests::new(),
        );
        let mut bytes = [0; 4];
        let error = file
            .read_exact_at(&mut bytes, 0)
            .expect_err("bytes 4-7 for bytes 0-3");
        assert_eq!(error.kind(), std::io::ErrorKind::UnexpectedEof);
        assert!(error.to_string().contains("bytes 4-7/8"), "{error}");
        assert_eq!(bytes, [0; 4], "nothing is copied from the other bytes");
        let (send, receive) = std::sync::mpsc::channel();
        assert!(file.read_later(
            0,
            4,
            Box::new(move |read| send.send(read).expect("receiver"))
        ));
        let ahead = receive
            .recv_timeout(Duration::from_secs(5))
            .expect("read ahead")
            .expect_err("read ahead must check the same range");
        assert_eq!(ahead.kind(), std::io::ErrorKind::UnexpectedEof);
        assert!(!file.read_later(u64::MAX, 4, Box::new(|_| ())));
        assert_eq!(
            file.read_exact_at(&mut bytes, u64::MAX)
                .expect_err("past end")
                .kind(),
            std::io::ErrorKind::InvalidInput,
        );
    }

    /// A read under a stop whose deadline passes while the server stalls
    /// returns at once instead of waiting out the request's timeout, and
    /// the request it gave up on frees its permit for the next read.
    #[test]
    fn a_read_under_a_passed_deadline_stops_waiting_on_a_stalled_server() {
        use std::io::{Read as _, Write as _};

        let runtime = tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .build()
            .expect("runtime");
        let stalled = std::net::TcpListener::bind("127.0.0.1:0").expect("listener");
        let stalled_address = stalled.local_addr().expect("address");
        let (release, held) = std::sync::mpsc::channel::<()>();
        std::thread::spawn(move || {
            let mut stream = stalled
                .incoming()
                .next()
                .expect("connection")
                .expect("stream");
            let mut request = [0; 1024];
            let _ = stream.read(&mut request);
            // Never answers: the connection stays open until the test is done.
            let _ = held.recv();
        });
        let healthy = std::net::TcpListener::bind("127.0.0.1:0").expect("listener");
        let healthy_address = healthy.local_addr().expect("address");
        std::thread::spawn(move || {
            let mut stream = healthy
                .incoming()
                .next()
                .expect("connection")
                .expect("stream");
            let mut request = [0; 1024];
            let _ = stream.read(&mut request);
            stream
                .write_all(
                    b"HTTP/1.1 206 Partial Content\r\ncontent-range: bytes 0-3/4\r\ncontent-length: 4\r\n\r\nabcd",
                )
                .expect("answer");
        });
        let client = reqwest::Client::builder()
            .pool_max_idle_per_host(0)
            .build()
            .expect("client");
        let clients = Clients::of(client);
        let requests = Requests::of(1);
        let url = |address: std::net::SocketAddr| {
            Url::parse(&format!("http://{address}/file")).expect("url")
        };
        let stalling = HttpFile::new(
            clients.clone(),
            url(stalled_address),
            runtime.handle().clone(),
            requests.clone(),
        );
        let stop = crate::Stop::at(Some(std::time::Instant::now() + Duration::from_millis(300)));
        let started = std::time::Instant::now();
        let mut bytes = [0; 4];
        let error = stop
            .enter(|| stalling.read_exact_at(&mut bytes, 0))
            .expect_err("a read past its deadline");
        assert!(
            started.elapsed() < Duration::from_secs(5),
            "waited {:?} on a stalled server",
            started.elapsed()
        );
        assert_eq!(error.kind(), std::io::ErrorKind::Other, "{error}");
        let healthy = HttpFile::new(
            clients,
            url(healthy_address),
            runtime.handle().clone(),
            requests,
        );
        healthy
            .read_exact_at(&mut bytes, 0)
            .expect("the permit the stalled read held is free");
        assert_eq!(&bytes, b"abcd");
        let _ = release.send(());
    }

    /// A file's sidecar, which holds its key filters, opens sized as the
    /// manifest lists it, and its ranges stay in the disk cache as the
    /// file's do.
    #[test]
    fn a_sidecar_is_sized_and_cached_as_its_file_is() {
        use std::io::{Read as _, Write as _};

        let runtime = tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .build()
            .expect("runtime");
        let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("listener");
        let address = listener.local_addr().expect("address");
        let answered = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let counter = answered.clone();
        std::thread::spawn(move || {
            for stream in listener.incoming() {
                let mut stream = stream.expect("connection");
                let mut request = [0; 1024];
                let _ = stream.read(&mut request);
                counter.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                let answer = "HTTP/1.1 206 Partial Content\r\ncontent-range: bytes 0-3/4\r\ncontent-length: 4\r\n\r\nabcd";
                let _ = stream.write_all(answer.as_bytes());
            }
        });
        let directory = tempfile::tempdir().expect("tempdir");
        let cache = DiskCache::open(directory.path(), 1 << 20).expect("cache");
        let base = Url::parse(&format!("http://{address}/")).expect("url");
        let server = Server::new(&base, runtime.handle()).expect("server");
        let listed = [ManifestFile {
            name: "mainnet-00000-00000000.erarb".to_owned(),
            first_block: 0,
            last_block: 8191,
            last_hash: B256::ZERO,
            bytes: 4,
            root: B256::repeat_byte(1),
            content_root: None,
            sidecar: Some(leani_retro_bal::ManifestSidecar {
                name: "mainnet-00000-00000000.erarbs".to_owned(),
                bytes: 4,
                root: B256::repeat_byte(2),
            }),
            reads: None,
        }];
        let files = server.files(
            base.clone(),
            &listed,
            None,
            None,
            Some(cache),
            Requests::new(),
            PIECE_BYTES,
        );
        let read = || {
            let sidecar = files.open("mainnet-00000-00000000.erarbs").expect("open");
            assert_eq!(sidecar.size().expect("size"), 4);
            let mut bytes = [0; 4];
            sidecar.read_exact_at(&mut bytes, 0).expect("read");
            assert_eq!(&bytes, b"abcd");
        };
        read();
        assert_eq!(answered.load(std::sync::atomic::Ordering::Relaxed), 1);
        read();
        assert_eq!(
            answered.load(std::sync::atomic::Ordering::Relaxed),
            1,
            "the second read comes from the disk cache"
        );
    }

    /// A bundle kept from before a file was published again with another
    /// size is passed over for that file: its bytes no longer fit it.
    #[test]
    fn a_bundle_of_a_files_older_size_is_passed_over() {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .build()
            .expect("runtime");
        let directory = tempfile::tempdir().expect("tempdir");
        let old = directory.path().join("old");
        std::fs::write(&old, b"abcd").expect("old file");
        let source: Arc<dyn RangeRead> = Arc::new(std::fs::File::open(&old).expect("open"));
        let kept = directory.path().join("index.bundle");
        crate::write_bundle(&[("f".to_owned(), source, vec![(0, 4)])], &kept).expect("bundle");
        let bundle = Arc::new(Bundle::read(&kept).expect("read"));
        let base = Url::parse("http://127.0.0.1:9/").expect("url");
        let server = Server::new(&base, runtime.handle()).expect("server");
        let listed = [ManifestFile {
            name: "f".to_owned(),
            first_block: 0,
            last_block: 0,
            last_hash: B256::ZERO,
            bytes: 6,
            root: B256::repeat_byte(4),
            content_root: None,
            sidecar: None,
            reads: None,
        }];
        let files = server.files(
            base.clone(),
            &listed,
            None,
            Some(bundle),
            None,
            Requests::new(),
            PIECE_BYTES,
        );
        assert_eq!(files.open("f").expect("open").size().expect("size"), 6);
    }

    /// A periods manifest's address index and key indexes open sized as
    /// listed, like its periods: one above [`PIECE_BYTES`] is read from its
    /// pieces, which is how the server stores it.
    #[test]
    fn the_address_index_opens_sized_as_its_manifest_lists_it() {
        use std::io::{BufRead as _, Write as _};

        let runtime = tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .build()
            .expect("runtime");
        let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("listener");
        let address = listener.local_addr().expect("address");
        let paths = Arc::new(std::sync::Mutex::new(Vec::new()));
        let seen = paths.clone();
        std::thread::spawn(move || {
            for stream in listener.incoming() {
                let mut stream = stream.expect("connection");
                let mut line = String::new();
                let _ = std::io::BufReader::new(&stream).read_line(&mut line);
                seen.lock().expect("paths").push(
                    line.split_whitespace()
                        .nth(1)
                        .unwrap_or_default()
                        .to_owned(),
                );
                let answer = "HTTP/1.1 206 Partial Content\r\ncontent-range: bytes 0-3/4\r\ncontent-length: 4\r\n\r\nabcd";
                let _ = stream.write_all(answer.as_bytes());
            }
        });
        let base = Url::parse(&format!("http://{address}/")).expect("url");
        let server = Server::new(&base, runtime.handle()).expect("server");
        let index = ManifestFile {
            name: "mainnet-addresses-03222.index".to_owned(),
            first_block: 0,
            last_block: 26_402_815,
            last_hash: B256::ZERO,
            bytes: PIECE_BYTES + 4,
            root: B256::repeat_byte(3),
            content_root: None,
            sidecar: None,
            reads: None,
        };
        let periods = Periods {
            format: crate::PERIODS_FORMAT.to_owned(),
            chain_id: 1,
            sequence: 0,
            piece_bytes: None,
            files: Vec::new(),
            keys: vec![ManifestFile {
                name: "mainnet-keys-03200-03231.index".to_owned(),
                bytes: 7,
                ..index.clone()
            }],
            address_indexes: vec![index],
            checked: Vec::new(),
        };
        let files = server.files(
            base.clone(),
            &period_listing(&periods),
            None,
            None,
            None,
            Requests::new(),
            PIECE_BYTES,
        );
        let file = files.open("mainnet-addresses-03222.index").expect("open");
        assert_eq!(file.size().expect("size"), PIECE_BYTES + 4);
        let mut bytes = [0; 4];
        file.read_exact_at(&mut bytes, 0).expect("read");
        assert_eq!(
            paths.lock().expect("paths").as_slice(),
            ["/mainnet-addresses-03222.index.0000"],
            "the size came from the manifest, the bytes from the first piece"
        );
        let keys = files.open("mainnet-keys-03200-03231.index").expect("open");
        assert_eq!(keys.size().expect("size"), 7);
    }

    /// A file the manifest lists above its piece size is read from its
    /// pieces, a range across two from both; one of exactly that size is
    /// read whole. A range read while no caller waits comes from its piece
    /// too.
    #[test]
    #[allow(clippy::too_many_lines)]
    fn a_file_above_a_piece_is_read_from_its_pieces() {
        use std::io::{BufRead as _, Write as _};

        const PIECE: u64 = 1 << 20;
        fn byte(offset: u64) -> u8 {
            u8::try_from(offset % 251).expect("byte")
        }
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .build()
            .expect("runtime");
        let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("listener");
        let address = listener.local_addr().expect("address");
        let asked = Arc::new(std::sync::Mutex::new(Vec::new()));
        let log = asked.clone();
        // Serves "/big.0000" and "/big.0001", the pieces of a file one piece
        // and 6 bytes long, and "/whole", one piece long, each byte its offset
        // in the file mod 251.
        std::thread::spawn(move || {
            for stream in listener.incoming() {
                let mut stream = stream.expect("connection");
                let mut reader = std::io::BufReader::new(stream.try_clone().expect("clone"));
                let (mut path, mut range, mut line) = (String::new(), (0, 0), String::new());
                while reader.read_line(&mut line).expect("read") > 2 {
                    if let Some(rest) = line.strip_prefix("GET ") {
                        path = rest.split(' ').next().expect("path").to_owned();
                    }
                    let lower = line.to_ascii_lowercase();
                    if let Some((first, last)) = lower
                        .strip_prefix("range: bytes=")
                        .and_then(|rest| rest.trim().split_once('-'))
                    {
                        range = (first.parse().expect("first"), last.parse().expect("last"));
                    }
                    line.clear();
                }
                log.lock()
                    .expect("log")
                    .push(format!("{path} {}-{}", range.0, range.1));
                let piece = match path.as_str() {
                    "/big.0000" | "/whole" => Some((0, PIECE)),
                    "/big.0001" => Some((PIECE, 6)),
                    _ => None,
                };
                let answer = if let Some((start, size)) = piece.filter(|(_, size)| range.1 < *size)
                {
                    let body: Vec<u8> = (range.0..=range.1).map(|at| byte(start + at)).collect();
                    let head = format!(
                        "HTTP/1.1 206 Partial Content\r\nconnection: close\r\ncontent-range: bytes {}-{}/{size}\r\ncontent-length: {}\r\n\r\n",
                        range.0,
                        range.1,
                        body.len()
                    );
                    [head.into_bytes(), body].concat()
                } else {
                    b"HTTP/1.1 404 Not Found\r\nconnection: close\r\ncontent-length: 0\r\n\r\n"
                        .to_vec()
                };
                let _ = stream.write_all(&answer);
            }
        });
        let base = Url::parse(&format!("http://{address}/")).expect("url");
        let server = Server::new(&base, runtime.handle()).expect("server");
        let listed = |name: &str, bytes| ManifestFile {
            name: name.to_owned(),
            first_block: 0,
            last_block: 8191,
            last_hash: B256::ZERO,
            bytes,
            root: B256::repeat_byte(1),
            content_root: None,
            sidecar: None,
            reads: None,
        };
        let files = server.files(
            base.clone(),
            &[listed("big", PIECE + 6), listed("whole", PIECE)],
            None,
            None,
            None,
            Requests::new(),
            PIECE,
        );
        let mut bytes = [0; 5];
        files
            .open("big")
            .expect("open")
            .read_exact_at(&mut bytes, PIECE - 2)
            .expect("read across pieces");
        assert_eq!(bytes, [0, 1, 2, 3, 4].map(|n| byte(PIECE - 2 + n)));
        files
            .open("whole")
            .expect("open")
            .read_exact_at(&mut bytes[..1], 7)
            .expect("read whole");
        assert_eq!(bytes[0], byte(7));
        assert_eq!(
            *asked.lock().expect("log"),
            [
                format!("/big.0000 {}-{}", PIECE - 2, PIECE - 1),
                "/big.0001 0-2".to_owned(),
                "/whole 7-7".to_owned(),
            ]
        );
        // A range read later comes from its piece while no caller waits; one
        // across two pieces is left to a read.
        let big = files.open("big").expect("open");
        let (send, come) = std::sync::mpsc::channel();
        assert!(big.read_later(
            PIECE + 1,
            3,
            Box::new(move |read| send.send(read).expect("send"))
        ));
        assert_eq!(
            come.recv().expect("answer").expect("read later"),
            [1, 2, 3].map(|n| byte(PIECE + n))
        );
        assert_eq!(
            asked.lock().expect("log").last().map(String::as_str),
            Some("/big.0001 1-3")
        );
        assert!(!big.read_later(PIECE - 2, 5, Box::new(|_| ())));
    }

    /// A manifest names the size of the pieces its server stores files in,
    /// 256 MiB without one; a size a request cannot cover sensibly is
    /// refused.
    #[test]
    fn a_manifests_piece_size_is_taken_within_bounds() {
        let sized = |bytes| ManifestFile {
            name: String::new(),
            first_block: 0,
            last_block: 0,
            last_hash: B256::ZERO,
            bytes,
            root: B256::ZERO,
            content_root: None,
            sidecar: None,
            reads: None,
        };
        let small = [sized(1 << 20)];
        assert_eq!(piece_bytes(None, &small).expect("default"), PIECE_BYTES);
        assert_eq!(
            piece_bytes(Some(64 << 20), &small).expect("listed"),
            64 << 20
        );
        assert!(piece_bytes(Some(0), &small).is_err());
        assert!(piece_bytes(Some(8 << 30), &small).is_err());
        // Piece names have four digits: a file past 10,000 pieces would
        // need a fifth.
        let mib = 1 << 20;
        assert!(piece_bytes(Some(mib), &[sized(10_000 * mib)]).is_ok());
        assert!(piece_bytes(Some(mib), &[sized(10_000 * mib + 1)]).is_err());
    }

    /// A web server of `files` by path, which a test changes as it goes: a
    /// `GET` of a path it holds answers the bytes, of another 404.
    fn serve_files(files: Arc<std::sync::Mutex<BTreeMap<String, Vec<u8>>>>) -> Url {
        serve_with(move |path| files.lock().expect("files").get(path).cloned())
    }

    /// A web server answering a `GET` of `path` with what `respond` gives,
    /// and 404 for `None`.
    fn serve_with(mut respond: impl FnMut(&str) -> Option<Vec<u8>> + Send + 'static) -> Url {
        use std::io::{BufRead as _, Write as _};

        let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("listener");
        let address = listener.local_addr().expect("address");
        std::thread::spawn(move || {
            for stream in listener.incoming() {
                let mut stream = stream.expect("connection");
                let mut reader = std::io::BufReader::new(stream.try_clone().expect("clone"));
                let (mut path, mut line) = (String::new(), String::new());
                while reader.read_line(&mut line).expect("read") > 2 {
                    if let Some(rest) = line.strip_prefix("GET ") {
                        path = rest.split(' ').next().expect("path").to_owned();
                    }
                    line.clear();
                }
                let served = respond(&path);
                let answer = match served {
                    Some(body) => [
                        format!(
                            "HTTP/1.1 200 OK\r\nconnection: close\r\ncontent-length: {}\r\n\r\n",
                            body.len()
                        )
                        .into_bytes(),
                        body,
                    ]
                    .concat(),
                    None => {
                        b"HTTP/1.1 404 Not Found\r\nconnection: close\r\ncontent-length: 0\r\n\r\n"
                            .to_vec()
                    }
                };
                let _ = stream.write_all(&answer);
            }
        });
        Url::parse(&format!("http://{address}/")).expect("url")
    }

    /// The release of `sequence` for a corpus of one era ending at
    /// `head_hash`, with `files` holding it and its manifests, signed by
    /// `keys`; `periods` names a periods manifest that the server holds when
    /// `served`.
    struct Published {
        files: Arc<std::sync::Mutex<BTreeMap<String, Vec<u8>>>>,
        url: Url,
    }

    impl Published {
        fn new() -> Self {
            let files = Arc::new(std::sync::Mutex::new(BTreeMap::new()));
            Self {
                url: serve_files(files.clone()),
                files,
            }
        }

        fn corpus(head_hash: B256) -> Vec<u8> {
            let root = B256::repeat_byte(1);
            let side = B256::repeat_byte(2);
            serde_json::to_vec(&serde_json::json!({
                "format": leani_retro_bal::FORMAT,
                "chain_id": 1,
                "owners": [],
                "contracts": [],
                "files": [{
                    "name": leani_retro_bal::rooted_name("mainnet-00000", &root, "erarb"),
                    "first_block": 0,
                    "last_block": leani_retro_bal::BLOCKS_PER_ERA - 1,
                    "last_hash": head_hash,
                    "bytes": 1,
                    "root": root,
                    "content_root": B256::repeat_byte(3),
                    "sidecar": {
                        "name": leani_retro_bal::rooted_name("mainnet-00000", &side, "erarbs"),
                        "bytes": 1,
                        "root": side,
                    },
                }],
            }))
            .expect("json")
        }

        /// Publish the release `edit` makes of one for `sequence`, signed
        /// by `keys`, its corpus manifest `corpus`.
        fn release(&self, sequence: u64, keys: &[[u8; 32]], edit: impl FnOnce(&mut Release)) {
            self.release_on(sequence, keys, B256::repeat_byte(9), edit);
        }

        /// [`Self::release`] of a head and corpus that end at `head`.
        fn release_on(
            &self,
            sequence: u64,
            keys: &[[u8; 32]],
            head: B256,
            edit: impl FnOnce(&mut Release),
        ) {
            let corpus = Self::corpus(head);
            let digest = leani_retro_bal::digest(&corpus);
            let mut release = Release {
                format: crate::RELEASE_FORMAT.to_owned(),
                chain_id: 1,
                genesis_hash: B256::repeat_byte(0xd4),
                sequence,
                created: 1_795_000_000,
                head: crate::ReleaseHead {
                    block: leani_retro_bal::BLOCKS_PER_ERA - 1,
                    hash: head,
                },
                corpus: ReleasePart {
                    name: crate::PartKind::Corpus.name(&digest),
                    bytes: corpus.len() as u64,
                    digest,
                },
                periods: None,
                logs: None,
                locator: None,
                packs: None,
                open: None,
                open_blocks: Vec::new(),
                provenance: BTreeMap::new(),
            };
            let mut files = self.files.lock().expect("files");
            files.insert(format!("/{}", release.corpus.name), corpus);
            edit(&mut release);
            let bytes = serde_json::to_vec(&release).expect("json");
            let lines: Vec<String> = keys
                .iter()
                .map(|key| sign_manifest(&bytes, key).expect("sign").1)
                .collect();
            files.insert(format!("/{RELEASE}"), bytes);
            files.insert(
                format!("/{RELEASE}{SIGNATURE_SUFFIX}"),
                lines.join("\n").into_bytes(),
            );
        }

        fn read(
            &self,
            trust: &Trust,
            releases: Option<&Releases>,
        ) -> Result<VerifiedRelease, ArchiveError> {
            let runtime = tokio::runtime::Builder::new_multi_thread()
                .enable_all()
                .build()
                .expect("runtime");
            read_release(
                &self.url,
                trust,
                crate::Expected {
                    chain_id: 1,
                    genesis_hash: Some(B256::repeat_byte(0xd4)),
                },
                runtime.handle(),
                releases,
            )
        }
    }

    /// A mirror is compared with its local copy file by file, a file above
    /// its listing's piece size piece by piece: a piece sent otherwise and a
    /// file the server lacks are named, and nothing when they match.
    #[test]
    fn a_mirror_is_compared_with_its_local_copy_piece_by_piece() {
        use leani_retro_bal::{BLOCKS_PER_ERA, FORMAT, digest, rooted_name};

        let local = tempfile::tempdir().expect("tempdir");
        let era: Vec<u8> = (0..5_u32 << 19).map(|n| n.to_le_bytes()[0]).collect();
        let (root, side) = (B256::repeat_byte(1), B256::repeat_byte(2));
        let era_name = rooted_name("mainnet-00000", &root, "erarb");
        let side_name = rooted_name("mainnet-00000", &side, "erarbs");
        let corpus = serde_json::to_vec(&serde_json::json!({
            "format": FORMAT,
            "chain_id": 1,
            "piece_bytes": 1 << 20,
            "owners": [],
            "contracts": [],
            "files": [{
                "name": era_name,
                "first_block": 0,
                "last_block": BLOCKS_PER_ERA - 1,
                "last_hash": B256::repeat_byte(9),
                "bytes": era.len(),
                "root": root,
                "content_root": B256::repeat_byte(3),
                "sidecar": { "name": side_name, "bytes": 1, "root": side },
            }],
        }))
        .expect("json");
        let release = Release {
            format: crate::RELEASE_FORMAT.to_owned(),
            chain_id: 1,
            genesis_hash: B256::repeat_byte(0xd4),
            sequence: 1,
            created: 1_795_000_000,
            head: crate::ReleaseHead {
                block: BLOCKS_PER_ERA - 1,
                hash: B256::repeat_byte(9),
            },
            corpus: ReleasePart {
                name: crate::PartKind::Corpus.name(&digest(&corpus)),
                bytes: corpus.len() as u64,
                digest: digest(&corpus),
            },
            periods: None,
            logs: None,
            locator: None,
            packs: None,
            open: None,
            open_blocks: Vec::new(),
            provenance: BTreeMap::new(),
        };
        let held = BTreeMap::from([
            (
                RELEASE.to_owned(),
                serde_json::to_vec(&release).expect("json"),
            ),
            (
                format!("{RELEASE}{SIGNATURE_SUFFIX}"),
                b"signatures".to_vec(),
            ),
            (release.corpus.name.clone(), corpus),
            (era_name.clone(), era.clone()),
            (side_name.clone(), vec![7]),
        ]);
        let mut served = BTreeMap::new();
        for (name, bytes) in &held {
            std::fs::write(local.path().join(name), bytes).expect("local copy");
            if *name != era_name {
                served.insert(format!("/{name}"), bytes.clone());
            }
        }
        for (n, piece) in era.chunks(1 << 20).enumerate() {
            served.insert(format!("/{era_name}.{n:04}"), piece.to_vec());
        }
        let files = Arc::new(std::sync::Mutex::new(served));
        let url = serve_files(files.clone());
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .build()
            .expect("runtime");
        let layout = Layout {
            corpus: local.path(),
            periods: None,
            logs: None,
            locator: None,
        };
        let compare = || compare_served(&url, layout, runtime.handle()).expect("compares");
        assert_eq!(compare(), (5, Vec::new()));
        {
            let mut files = files.lock().expect("files");
            files.get_mut(&format!("/{era_name}.0001")).expect("piece")[7] ^= 1;
            files.remove(&format!("/{side_name}"));
        }
        assert_eq!(compare(), (5, vec![era_name, side_name]));
    }

    fn signer(key: &[u8; 32]) -> Address {
        sign_manifest(b"", key).expect("sign").0
    }

    #[test]
    fn a_restart_refuses_an_invalid_threshold_even_without_a_kept_release() {
        let directory = tempfile::tempdir().expect("directory");
        let releases = Releases::open(&directory.path().join("releases.json")).expect("releases");
        let runtime = tokio::runtime::Runtime::new().expect("runtime");
        let base = Url::parse("https://archive.example/").expect("url");
        let expected = Expected {
            chain_id: 1,
            genesis_hash: None,
        };
        for threshold in [0, 2] {
            let trust = Trust {
                signers: vec![signer(&[7; 32])],
                threshold,
            };
            assert!(
                read_kept_release(&base, &trust, expected, runtime.handle(), &releases).is_err()
            );
        }
    }

    #[test]
    fn a_rotated_reader_keeps_the_checkpoint_across_signer_sets_and_restarts() {
        let directory = tempfile::tempdir().expect("directory");
        let path = directory.path().join("releases.json");
        let published = Published::new();
        let old = Trust {
            signers: vec![signer(&[7; 32])],
            threshold: 1,
        };
        let new = Trust {
            signers: vec![signer(&[8; 32])],
            threshold: 1,
        };
        let read = |trust| published.read(trust, Some(&Releases::open(&path).expect("reopen")));
        published.release(10, &[[7; 32]], |_| {});
        let previous = read(&old).expect("initial release");

        let runtime = tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .build()
            .expect("runtime");
        let checkpoint = || {
            let pair = {
                let files = published.files.lock().expect("files");
                (
                    files["/release.json"].clone(),
                    files["/release.json.sig"].clone(),
                )
            };
            Releases::open(&path).expect("reopen").record_checkpoint(
                &published.url,
                &new,
                Expected {
                    chain_id: 1,
                    genesis_hash: Some(B256::repeat_byte(0xd4)),
                },
                runtime.handle(),
                pair,
            )
        };
        published.release(9, &[[8; 32]], |_| {});
        assert!(checkpoint().is_err(), "rollback on a new signer set");
        published.release(10, &[[8; 32]], |release| release.created += 1);
        assert!(
            checkpoint().is_err(),
            "different bytes at the same sequence"
        );
        published.release_on(11, &[[8; 32]], B256::repeat_byte(3), |_| {});
        assert!(checkpoint().is_err(), "different hash at the same height");
        published.release(11, &[[7; 32]], |_| {});
        assert!(checkpoint().is_err(), "retired signer");
        published.release(11, &[[8; 32]], |release| release.chain_id = 2);
        assert!(checkpoint().is_err(), "another network");
        published.release(11, &[[8; 32]], |release| release.corpus.bytes += 1);
        assert!(checkpoint().is_err(), "manifest does not check");
        published.release(10, &[[8; 32]], |_| {});
        checkpoint().expect("same bytes signed by the replacement");
        assert_eq!(read(&new).expect("replacement").digest, previous.digest);
        published.release(11, &[[8; 32]], |_| {});
        checkpoint().expect("advance");
        published.release(10, &[[8; 32]], |_| {});
        assert!(read(&new).is_err(), "mirror replay after the checkpoint");
        published.files.lock().expect("files").clear();
        assert_eq!(read(&new).expect("kept").release.sequence, 11);
    }

    #[test]
    fn retiring_a_key_excludes_its_releases_online_and_after_restart() {
        let directory = tempfile::tempdir().expect("directory");
        let path = directory.path().join("releases.json");
        let published = Published::new();
        let old = Trust {
            signers: vec![signer(&[7; 32])],
            threshold: 1,
        };
        let new = Trust {
            signers: vec![signer(&[8; 32])],
            threshold: 1,
        };
        let read = |trust| published.read(trust, Some(&Releases::open(&path).expect("reopen")));
        published.release(10, &[[7; 32]], |_| {});
        read(&old).expect("initial release");
        assert!(
            read(&new).is_err(),
            "the old cache cannot establish the new trust"
        );
        published.release(10, &[[7; 32], [8; 32]], |_| {});
        let previous = read(&old).expect("old signer");
        let current = read(&new).expect("new signer");
        assert_eq!(current.digest, previous.digest);
        published.release(11, &[[7; 32]], |_| {});
        assert!(
            published.read(&new, None).is_err(),
            "a fresh node refuses the retired signer"
        );
        assert_eq!(read(&new).expect("kept").digest, current.digest);
        published.release(11, &[[8; 32]], |_| {});
        assert_eq!(read(&new).expect("advance").release.sequence, 11);
        assert!(published.read(&old, None).is_err());
        published.files.lock().expect("files").clear();
        assert_eq!(read(&new).expect("restart").release.sequence, 11);
    }

    /// A release counts once `threshold` distinct trusted signers signed its
    /// bytes: one fewer, or an untrusted signer in place of one, is refused.
    #[test]
    fn a_release_counts_once_its_threshold_of_trusted_signers_signed_it() {
        let published = Published::new();
        let trust = Trust {
            signers: vec![signer(&[7; 32]), signer(&[8; 32])],
            threshold: 2,
        };
        published.release(10, &[[7; 32]], |_| {});
        assert!(published.read(&trust, None).is_err(), "one of two");
        published.release(10, &[[7; 32], [9; 32]], |_| {});
        assert!(published.read(&trust, None).is_err(), "an untrusted second");
        published.release(10, &[[7; 32], [8; 32]], |_| {});
        let release = published.read(&trust, None).expect("both");
        assert_eq!(release.corpus.files.len(), 1);
    }

    /// A node keeps the newest release it read, by chain and trust, across
    /// restarts: an older one is refused, and so is another of the same
    /// sequence, which its signers should never have signed.
    #[test]
    fn a_release_older_than_or_other_than_one_read_before_is_refused() {
        let directory = tempfile::tempdir().expect("tempdir");
        let kept = directory.path().join("releases.json");
        let published = Published::new();
        let trust = Trust {
            signers: vec![signer(&[7; 32])],
            threshold: 1,
        };
        // Each read is a restart: what it read before comes from the file.
        let read = || {
            let releases = Releases::open(&kept).expect("releases");
            published.read(&trust, Some(&releases)).map(|_| ())
        };
        published.release(10, &[[7; 32]], |_| {});
        read().expect("the first");
        published.release(5, &[[7; 32]], |_| {});
        assert!(read().is_err(), "an older generation");
        published.release(10, &[[7; 32]], |release| release.created += 1);
        assert!(read().is_err(), "another release of the same sequence");
        published.release(10, &[[7; 32]], |_| {});
        read().expect("the same release again");
        published.release(11, &[[7; 32]], |_| {});
        read().expect("a newer one");
        published.release(10, &[[7; 32]], |_| {});
        assert!(read().is_err(), "the one before is refused now");
    }

    /// A node reads the release it read last while the server cannot give
    /// it one, checked as when it was fetched, so it restarts through an
    /// outage of the server; bytes changed on its disk are refused, and a
    /// node that never read one has none to read.
    #[test]
    fn a_release_read_before_is_read_again_while_the_server_is_unreachable() {
        let directory = tempfile::tempdir().expect("tempdir");
        let kept = directory.path().join("releases.json");
        let published = Published::new();
        let trust = Trust {
            signers: vec![signer(&[7; 32])],
            threshold: 1,
        };
        published.release(10, &[[7; 32]], |_| {});
        published
            .read(&trust, Some(&Releases::open(&kept).expect("releases")))
            .expect("read");
        published.files.lock().expect("files").clear();
        let again = published
            .read(&trust, Some(&Releases::open(&kept).expect("releases")))
            .expect("the release read before, from a server that has none");
        assert_eq!(again.release.sequence, 10);
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .build()
            .expect("runtime");
        let down = Url::parse("http://127.0.0.1:1/").expect("url");
        let expected = crate::Expected {
            chain_id: 1,
            genesis_hash: Some(B256::repeat_byte(0xd4)),
        };
        let releases = Releases::open(&kept).expect("releases");
        let offline = read_release(&down, &trust, expected, runtime.handle(), Some(&releases))
            .expect("the release read before, from a server that is down");
        assert_eq!(offline.corpus, again.corpus);
        let fresh = Releases::open(&directory.path().join("fresh.json")).expect("releases");
        assert!(
            read_release(&down, &trust, expected, runtime.handle(), Some(&fresh)).is_err(),
            "a node that read none"
        );
        let only = |directory: std::path::PathBuf| {
            std::fs::read_dir(directory)
                .expect("kept")
                .next()
                .expect("one")
                .expect("entry")
                .path()
        };
        let held = only(only(directory.path().join("releases.kept"))).join(RELEASE);
        let mut bytes = std::fs::read(&held).expect("bytes");
        bytes[3] ^= 1;
        std::fs::write(&held, bytes).expect("spoil");
        assert!(
            read_release(&down, &trust, expected, runtime.handle(), Some(&releases)).is_err(),
            "kept bytes changed on disk"
        );
    }

    /// A release under another release's signature, as a cache or an upload
    /// cut short pairs them while the two objects change one after the
    /// other, counts as none: a node that kept a release reads that one,
    /// and one that kept none is refused.
    #[test]
    fn a_release_under_another_releases_signature_reads_the_kept_one() {
        let directory = tempfile::tempdir().expect("tempdir");
        let kept = directory.path().join("releases.json");
        let published = Published::new();
        let trust = Trust {
            signers: vec![signer(&[7; 32])],
            threshold: 1,
        };
        published.release(10, &[[7; 32]], |_| {});
        published
            .read(&trust, Some(&Releases::open(&kept).expect("releases")))
            .expect("read");
        let signature = format!("/{RELEASE}{SIGNATURE_SUFFIX}");
        let earlier = published.files.lock().expect("files")[&signature].clone();
        published.release(11, &[[7; 32]], |_| {});
        published
            .files
            .lock()
            .expect("files")
            .insert(signature, earlier);
        let read = published
            .read(&trust, Some(&Releases::open(&kept).expect("releases")))
            .expect("the kept release");
        assert_eq!(read.release.sequence, 10);
        assert!(
            published.read(&trust, None).is_err(),
            "a node that kept none"
        );
    }

    /// Reads the release at `url` as a node that kept none starts.
    fn read_at(url: &Url, trust: &Trust) -> Result<VerifiedRelease, ArchiveError> {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .build()
            .expect("runtime");
        let expected = crate::Expected {
            chain_id: 1,
            genesis_hash: Some(B256::repeat_byte(0xd4)),
        };
        read_release(url, trust, expected, runtime.handle(), None)
    }

    /// A server of `files` that counts the requests for each path; the
    /// `n`th request for a path gets what `answer` gives for it, when it
    /// gives something, and `files` otherwise.
    fn counting_server(
        files: BTreeMap<String, Vec<u8>>,
        answer: impl Fn(&str, usize) -> Option<Vec<u8>> + Send + 'static,
    ) -> (Url, Arc<std::sync::Mutex<BTreeMap<String, usize>>>) {
        let requests = Arc::new(std::sync::Mutex::new(BTreeMap::new()));
        let counted = requests.clone();
        let url = serve_with(move |path| {
            let n = {
                let mut counted = counted.lock().expect("requests");
                let count = counted.entry(path.to_owned()).or_insert(0);
                *count += 1;
                *count
            };
            answer(path, n).or_else(|| files.get(path).cloned())
        });
        (url, requests)
    }

    /// A node that kept a release takes a manifest of a newer one from the
    /// bytes it kept when the digest is the same, and from the server when
    /// those bytes are not that digest's.
    #[test]
    fn a_newer_release_fetches_only_the_manifests_the_node_does_not_keep() {
        let directory = tempfile::tempdir().expect("tempdir");
        let releases = Releases::open(&directory.path().join("releases.json")).expect("releases");
        let published = Published::new();
        let files = published.files.clone();
        let (url, requests) = counting_server(BTreeMap::new(), move |path, _| {
            files.lock().expect("files").get(path).cloned()
        });
        let trust = Trust {
            signers: vec![signer(&[7; 32])],
            threshold: 1,
        };
        let expected = crate::Expected {
            chain_id: 1,
            genesis_hash: Some(B256::repeat_byte(0xd4)),
        };
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .build()
            .expect("runtime");
        let newer = |after: u64| {
            read_newer_release(
                &url,
                &trust,
                expected,
                runtime.handle(),
                Some(&releases),
                Some(after),
            )
            .expect("read")
            .expect("a newer release")
        };

        published.release(10, &[[7; 32]], |_| {});
        let first = read_release(&url, &trust, expected, runtime.handle(), Some(&releases))
            .expect("the first release");
        let corpus = format!("/{}", first.release.corpus.name);
        let fetched = || requests.lock().expect("requests")[&corpus];
        assert_eq!(fetched(), 1);

        published.release(11, &[[7; 32]], |_| {});
        let second = newer(10);
        assert_eq!(second.release.corpus, first.release.corpus);
        assert_eq!(fetched(), 1, "the corpus manifest the node keeps");

        let kept = walk(&directory.path().join("releases.kept"))
            .into_iter()
            .find(|path| {
                path.extension()
                    .is_some_and(|extension| extension == "part")
            })
            .expect("the kept corpus manifest");
        let mut other = std::fs::read(&kept).expect("read");
        other[0] ^= 1;
        std::fs::write(&kept, other).expect("write");
        assert_eq!(newer(10).release.sequence, 11);
        assert_eq!(fetched(), 2, "kept bytes of another digest");
    }

    /// Every file under `directory`.
    fn walk(directory: &std::path::Path) -> Vec<PathBuf> {
        std::fs::read_dir(directory)
            .expect("directory")
            .flat_map(|entry| {
                let path = entry.expect("entry").path();
                if path.is_dir() {
                    walk(&path)
                } else {
                    vec![path]
                }
            })
            .collect()
    }

    /// A release published while its signature is another release's is
    /// fetched again with both files: the second pair is read.
    #[test]
    fn a_release_whose_signature_is_another_one_is_fetched_again() {
        let published = Published::new();
        published.release(10, &[[7; 32]], |_| {});
        let files = published.files.lock().expect("files").clone();
        let signature = format!("/{RELEASE}{SIGNATURE_SUFFIX}");
        let stale = sign_manifest(b"an earlier release", &[7; 32])
            .expect("sign")
            .1
            .into_bytes();
        let first = signature.clone();
        let (url, requests) = counting_server(files, move |path, n| {
            (path == first && n == 1).then(|| stale.clone())
        });
        let trust = Trust {
            signers: vec![signer(&[7; 32])],
            threshold: 1,
        };
        if let Err(error) = read_at(&url, &trust) {
            panic!("the release fetched again: {error}");
        }
        let requests = requests.lock().expect("requests");
        assert_eq!(requests.get(&format!("/{RELEASE}")), Some(&2));
        assert_eq!(requests.get(&signature), Some(&2));
    }

    /// A signature that matches the release in neither fetch is refused as
    /// it is when fetched once, after one more fetch of each file.
    #[test]
    fn a_signature_that_never_matches_is_refused_after_one_more_fetch() {
        let published = Published::new();
        published.release(10, &[[7; 32]], |_| {});
        let files = published.files.lock().expect("files").clone();
        let signature = format!("/{RELEASE}{SIGNATURE_SUFFIX}");
        let stale = sign_manifest(b"an earlier release", &[7; 32])
            .expect("sign")
            .1
            .into_bytes();
        let first = signature.clone();
        let (url, requests) =
            counting_server(files, move |path, _| (path == first).then(|| stale.clone()));
        let trust = Trust {
            signers: vec![signer(&[7; 32])],
            threshold: 1,
        };
        let Err(error) = read_at(&url, &trust) else {
            panic!("a signature of other bytes");
        };
        assert!(
            error.to_string().contains("signed by 0 trusted signers"),
            "{error}"
        );
        let requests = requests.lock().expect("requests");
        assert_eq!(requests.get(&format!("/{RELEASE}")), Some(&2));
        assert_eq!(requests.get(&signature), Some(&2));
    }

    /// A release that does not parse, under a signature that verifies, is
    /// refused at once: its signature is not a mismatch to fetch again.
    #[test]
    fn a_malformed_release_is_refused_without_a_second_fetch() {
        let release = b"not a release".to_vec();
        let signature = format!("/{RELEASE}{SIGNATURE_SUFFIX}");
        let mut files = BTreeMap::new();
        files.insert(format!("/{RELEASE}"), release.clone());
        files.insert(
            signature.clone(),
            sign_manifest(&release, &[7; 32])
                .expect("sign")
                .1
                .into_bytes(),
        );
        let (url, requests) = counting_server(files, |_, _| None);
        let trust = Trust {
            signers: vec![signer(&[7; 32])],
            threshold: 1,
        };
        assert!(read_at(&url, &trust).is_err(), "a malformed release");
        let requests = requests.lock().expect("requests");
        assert_eq!(requests.get(&format!("/{RELEASE}")), Some(&1));
        assert_eq!(requests.get(&signature), Some(&1));
    }

    /// A newer release that names another block at the height of the head
    /// the node read is refused, after a restart too, and one on that head
    /// is read.
    #[test]
    fn a_newer_release_off_the_head_read_before_is_refused() {
        let directory = tempfile::tempdir().expect("tempdir");
        let kept = directory.path().join("releases.json");
        let published = Published::new();
        let trust = Trust {
            signers: vec![signer(&[7; 32])],
            threshold: 1,
        };
        let read = || {
            let releases = Releases::open(&kept).expect("releases");
            published.read(&trust, Some(&releases)).map(|_| ())
        };
        published.release(10, &[[7; 32]], |_| {});
        read().expect("the first");
        published.release_on(11, &[[7; 32]], B256::repeat_byte(8), |_| {});
        assert!(read().is_err(), "another block at the head's height");
        published.release(12, &[[7; 32]], |_| {});
        read().expect("a newer release on the head");
    }

    /// A release is kept only once every part of it checks: one whose
    /// corpus manifest is not the bytes it names, or whose periods the
    /// server withholds, or of another chain, is refused and leaves the
    /// node free to read another release of that sequence.
    #[test]
    fn a_release_with_a_part_that_does_not_check_is_refused_and_not_kept() {
        let directory = tempfile::tempdir().expect("tempdir");
        let kept = directory.path().join("releases.json");
        let published = Published::new();
        let trust = Trust {
            signers: vec![signer(&[7; 32])],
            threshold: 1,
        };
        let read = || {
            let releases = Releases::open(&kept).expect("releases");
            published.read(&trust, Some(&releases)).map(|_| ())
        };
        published.release(10, &[[7; 32]], |release| release.corpus.bytes += 1);
        assert!(read().is_err(), "a corpus manifest of another size");
        published.release(10, &[[7; 32]], |release| {
            let digest = B256::repeat_byte(0x77);
            release.periods = Some(ReleasePart {
                name: crate::PartKind::Periods.name(&digest),
                bytes: 2,
                digest,
            });
        });
        assert!(read().is_err(), "withheld periods");
        published.release(10, &[[7; 32]], |release| release.chain_id = 5);
        assert!(read().is_err(), "another chain");
        published.release(10, &[[7; 32]], |release| {
            release.head.hash = B256::repeat_byte(8);
        });
        assert!(read().is_err(), "a corpus that does not end at the head");
        published.release(10, &[[7; 32]], |_| {});
        read().expect("a release of that sequence that checks");
    }

    #[test]
    fn a_first_release_checks_its_logs_against_the_state_corpus() {
        let published = Published::new();
        let trust = Trust {
            signers: vec![signer(&[7; 32])],
            threshold: 1,
        };
        for (hash, agrees) in [(8, false), (9, true)] {
            let mut logs =
                Manifest::parse(&Published::corpus(B256::repeat_byte(hash))).expect("manifest");
            logs.format = leani_retro_bal::LOGS_FORMAT.to_owned();
            let bytes = serde_json::to_vec(&logs).expect("json");
            let digest = leani_retro_bal::digest(&bytes);
            let part = ReleasePart {
                name: crate::PartKind::Logs.name(&digest),
                bytes: bytes.len() as u64,
                digest,
            };
            published
                .files
                .lock()
                .expect("files")
                .insert(format!("/{}", part.name), bytes);
            published.release(10, &[[7; 32]], |release| release.logs = Some(part));
            let read = published.read(&trust, None);
            if agrees {
                read.expect("matching log and state files");
            } else {
                let error = read.expect_err("the log file ends on a different block");
                let last = leani_retro_bal::BLOCKS_PER_ERA - 1;
                assert!(error.to_string().contains(&last.to_string()), "{error}");
            }
        }
    }

    /// A release's open era, the runs of the era its publisher is writing,
    /// is read as the corpus's last files, past the release's head, once it
    /// continues the corpus's last file; one that continues another block
    /// there is refused. The blocks files a release lists are one for each
    /// of those runs, each a file's name.
    #[test]
    fn a_release_reads_its_open_era_after_its_corpus() {
        use leani_retro_bal::{BLOCKS_PER_ERA, rooted_name};

        let published = Published::new();
        let trust = Trust {
            signers: vec![signer(&[7; 32])],
            threshold: 1,
        };
        for (continued, last, piece, blocks, continues) in [
            (8, BLOCKS_PER_ERA + 99, None, &[][..], false),
            (9, BLOCKS_PER_ERA + 99, None, &[], true),
            (9, 2 * BLOCKS_PER_ERA, None, &[], false),
            (9, BLOCKS_PER_ERA + 99, Some(1_u64 << 20), &[], false),
            (9, BLOCKS_PER_ERA + 99, None, &["run.erae"], true),
            (
                9,
                BLOCKS_PER_ERA + 99,
                None,
                &["run.erae", "next.erae"],
                false,
            ),
            (9, BLOCKS_PER_ERA + 99, None, &["../run.erae"], false),
        ] {
            let (root, side) = (B256::repeat_byte(4), B256::repeat_byte(5));
            let bytes = serde_json::to_vec(&serde_json::json!({
                "format": leani_retro_bal::FORMAT,
                "chain_id": 1,
                "owners": [],
                "contracts": [],
                "piece_bytes": piece,
                "base": {
                    "name": rooted_name("mainnet-00000", &B256::repeat_byte(1), "erarb"),
                    "last_block": BLOCKS_PER_ERA - 1,
                    "last_hash": B256::repeat_byte(continued),
                    "content_root": B256::repeat_byte(3),
                },
                "files": [{
                    "name": rooted_name("mainnet-00001", &root, "erarb"),
                    "first_block": BLOCKS_PER_ERA,
                    "last_block": last,
                    "last_hash": B256::repeat_byte(6),
                    "bytes": 1,
                    "root": root,
                    "content_root": B256::repeat_byte(7),
                    "sidecar": {
                        "name": rooted_name("mainnet-00001", &side, "erarbs"),
                        "bytes": 1,
                        "root": side,
                    },
                }],
            }))
            .expect("json");
            let digest = leani_retro_bal::digest(&bytes);
            let part = ReleasePart {
                name: crate::PartKind::Open.name(&digest),
                bytes: bytes.len() as u64,
                digest,
            };
            published
                .files
                .lock()
                .expect("files")
                .insert(format!("/{}", part.name), bytes);
            published.release(10, &[[7; 32]], |release| {
                release.open = Some(part);
                release.open_blocks = blocks
                    .iter()
                    .map(|name| crate::BlocksFile {
                        name: (*name).to_owned(),
                        pieces: 0,
                    })
                    .collect();
            });
            let read = published.read(&trust, None);
            if continues {
                let read = read.expect("an open era that continues the corpus");
                assert_eq!(read.release.head.block, BLOCKS_PER_ERA - 1);
                assert_eq!(
                    read.open_blocks()
                        .map(|(run, file)| (run.last_block, file.name.as_str()))
                        .collect::<Vec<_>>(),
                    blocks.iter().map(|name| (last, *name)).collect::<Vec<_>>()
                );
                assert_eq!(
                    read.corpus.files.last().map(|file| file.last_block),
                    Some(last)
                );
            } else {
                assert!(
                    read.is_err(),
                    "an open era on hash {continued} to block {last} in pieces of {piece:?} \
                     with the blocks files {blocks:?}"
                );
            }
        }
    }

    /// A directory not made yet is none a layout keeps files in, even
    /// beside one of its directories that is not made either.
    #[test]
    fn a_directory_not_made_yet_is_not_held() {
        let directory = tempfile::tempdir().expect("tempdir");
        let locator = directory.path().join("locator");
        let layout = Layout {
            corpus: directory.path(),
            periods: None,
            logs: None,
            locator: Some(&locator),
        };
        assert!(layout.holds(directory.path()));
        assert!(!layout.holds(&directory.path().join("out")));
    }

    /// A release's head ends a whole era, and each part is named by its
    /// digest, so no part takes a name of other bytes.
    #[test]
    fn a_release_names_whole_eras_and_parts_by_their_digests() {
        let digest = B256::repeat_byte(4);
        let release = |block: u64, name: String| {
            serde_json::to_vec(&serde_json::json!({
                "format": crate::RELEASE_FORMAT,
                "chain_id": 1,
                "genesis_hash": B256::ZERO,
                "sequence": 1,
                "created": 1,
                "head": {"block": block, "hash": B256::ZERO},
                "corpus": {"name": name, "bytes": 1, "digest": digest},
            }))
            .expect("json")
        };
        let era = leani_retro_bal::BLOCKS_PER_ERA;
        let named = crate::PartKind::Corpus.name(&digest);
        assert!(Release::parse(&release(era - 1, named.clone())).is_ok());
        assert!(
            Release::parse(&release(era - 2, named.clone())).is_err(),
            "a partial era"
        );
        assert!(
            Release::parse(&release(era - 1, "manifest.json".to_owned())).is_err(),
            "a part not named by its digest"
        );
        assert!(
            Release::parse(&release(u64::MAX, named.clone())).is_err(),
            "a head past which no block is numbered"
        );
    }

    /// A signature file holds a line per signer that names the signer: a
    /// line counts when it is that signer's signature of the manifest, so a
    /// stale or malformed line counts for no one.
    #[test]
    fn a_signature_file_counts_each_line_its_signer_signed() {
        let manifest = br#"{"format":"leani.retro-bal.erarb.v1"}"#;
        let (first, one) = sign_manifest(manifest, &[7; 32]).expect("sign");
        let (second, two) = sign_manifest(manifest, &[9; 32]).expect("sign");
        let (_, stale) = sign_manifest(b"{}", &[5; 32]).expect("sign");
        let lines = format!("{one}\n{two}\n{stale}\nnot a signature\n\n");
        assert_eq!(manifest_signers(manifest, &lines), [first, second]);
        let mut changed = manifest.to_vec();
        changed[2] ^= 1;
        assert!(manifest_signers(&changed, &lines).is_empty());
    }
}

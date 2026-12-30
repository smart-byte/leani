//! Upload a published archive to an S3-compatible bucket, such as
//! Cloudflare R2, with requests signed by AWS Signature Version 4.

use std::{
    collections::{BTreeMap, BTreeSet},
    fmt::Write as _,
    fs,
    path::{Path, PathBuf},
};

use anyhow::{Context as _, Result, bail, ensure};
use hmac::{Hmac, KeyInit as _, Mac as _};
use sha2::{Digest as _, Sha256};
use url::Url;

use super::release::read_pointer;

/// The payload hash a request sends instead of hashing its body, which TLS
/// carries intact.
const UNSIGNED_PAYLOAD: &str = "UNSIGNED-PAYLOAD";
/// Bytes of a file read at once into a request's body.
const BODY_CHUNK_BYTES: u64 = 1 << 20;
/// Tries of a request before it fails.
const TRIES: u32 = 3;
/// Uploads of a run that may fail before it stops sending the others.
const FAILURES: usize = 8;
/// Pieces in a row a replaced file may lack before the rest are taken for
/// gone: a removal that stopped halfway leaves a gap before the pieces still
/// there.
const REPLACED_GAP: u64 = 64;
/// Replaced files a removal takes from the bucket at once.
const REMOVALS: usize = 32;
/// Bytes of a periods manifest read from the bucket at most.
const MAX_MANIFEST_BYTES: u64 = 64 << 20;
/// Lifetime of a cached pointer. A handoff keeps the old signatures for
/// this long on both sides of the head switch.
const POINTER_LIFETIME: std::time::Duration = std::time::Duration::from_secs(60);
/// `Cache-Control` of a content-addressed object, which never changes under
/// its name.
const IMMUTABLE: &str = "public, max-age=31536000, immutable";

/// A bucket's key prefix that credentials write to, at an S3 endpoint.
pub(super) struct Bucket {
    endpoint: Url,
    name: String,
    prefix: String,
    region: String,
    key_id: String,
    secret: String,
    client: reqwest::Client,
    pointer_lifetime: std::time::Duration,
}

struct Object {
    bytes: Vec<u8>,
    etag: Option<reqwest::header::HeaderValue>,
}

impl Bucket {
    /// The bucket and key prefix `to` names as a path-style URL, the S3
    /// endpoint followed by the bucket and the prefix, signed for `region`
    /// with the access key `key_id` and its `secret`.
    ///
    /// # Errors
    ///
    /// Returns an error if `to` has credentials, a query or a fragment,
    /// names no bucket, uses plain HTTP off loopback or the HTTP client
    /// cannot be built.
    pub(super) fn new(to: &Url, region: String, key_id: String, secret: String) -> Result<Self> {
        // The destination is logged and stored in the upload ledger.
        ensure!(
            to.username().is_empty()
                && to.password().is_none()
                && to.query().is_none()
                && to.fragment().is_none(),
            "bucket URL must not contain credentials, a query or a fragment"
        );
        let loopback = to.host().is_some_and(|host| match host {
            url::Host::Domain(name) => name == "localhost",
            url::Host::Ipv4(address) => address.is_loopback(),
            url::Host::Ipv6(address) => address.is_loopback(),
        });
        ensure!(
            to.scheme() == "https" || (to.scheme() == "http" && loopback),
            "bucket URL must use HTTPS except on loopback"
        );
        let mut parts = to.path().split('/').filter(|part| !part.is_empty());
        let name = parts
            .next()
            .context("bucket URL must include /<bucket>/<prefix>/ after the endpoint")?
            .to_owned();
        let mut prefix = parts.collect::<Vec<_>>().join("/");
        if !prefix.is_empty() {
            prefix.push('/');
        }
        let mut endpoint = to.clone();
        endpoint.set_path("/");
        // A redirect would carry the bucket's files and signed requests to
        // another address.
        let client = reqwest::Client::builder()
            .connect_timeout(std::time::Duration::from_secs(30))
            .timeout(std::time::Duration::from_mins(30))
            .redirect(reqwest::redirect::Policy::none())
            .build()?;
        Ok(Self {
            endpoint,
            name,
            prefix,
            region,
            key_id,
            secret,
            client,
            pointer_lifetime: POINTER_LIFETIME,
        })
    }

    /// [`Self::new`] with the access key in `AWS_ACCESS_KEY_ID` and
    /// `AWS_SECRET_ACCESS_KEY`.
    ///
    /// # Errors
    ///
    /// Returns an error when either is unset, or as [`Self::new`] does.
    pub(super) fn from_env(to: &Url, region: String) -> Result<Self> {
        let credential = |name: &str| {
            std::env::var(name).with_context(|| format!("set {name} to the bucket's access key"))
        };
        Self::new(
            to,
            region,
            credential("AWS_ACCESS_KEY_ID")?,
            credential("AWS_SECRET_ACCESS_KEY")?,
        )
    }

    /// The bucket and prefix, as the path-style URL [`Self::new`] takes.
    pub(super) fn url(&self) -> String {
        format!("{}{}/{}", self.endpoint, self.name, self.prefix)
    }

    /// The path of `key` at the endpoint, URI-encoded as S3 signs it.
    fn path(&self, key: &str) -> String {
        let base = self.endpoint.path().trim_end_matches('/');
        format!(
            "{base}/{}/{}",
            encode(&self.name),
            encode(&format!("{}{key}", self.prefix))
        )
    }

    /// Include write conditions in the signature alongside the cache policy.
    fn request(
        &self,
        method: reqwest::Method,
        key: &str,
        condition: Option<(&'static str, &str)>,
    ) -> Result<reqwest::RequestBuilder> {
        let path = self.path(key);
        let mut url = self.endpoint.clone();
        url.set_path(&path);
        let host = match url.port() {
            Some(port) => format!("{}:{port}", url.host_str().context("an endpoint host")?),
            None => url.host_str().context("an endpoint host")?.to_owned(),
        };
        let date = chrono::Utc::now().format("%Y%m%dT%H%M%SZ").to_string();
        // Signed headers are in lowercase name order, as the signature takes them.
        let cache_control =
            (method == reqwest::Method::PUT).then(|| cache_control(key, self.pointer_lifetime));
        let mut headers = Vec::with_capacity(5);
        if let Some(cache_control) = cache_control.as_deref() {
            headers.push(("cache-control", cache_control));
        }
        headers.push(("host", host.as_str()));
        headers.extend(condition);
        headers.extend([
            ("x-amz-content-sha256", UNSIGNED_PAYLOAD),
            ("x-amz-date", date.as_str()),
        ]);
        let authorization = authorization(
            &Credentials {
                key_id: &self.key_id,
                secret: &self.secret,
                region: &self.region,
            },
            method.as_str(),
            &path,
            &headers,
            UNSIGNED_PAYLOAD,
            &date,
        );
        let mut request = self
            .client
            .request(method, url)
            .header("x-amz-content-sha256", UNSIGNED_PAYLOAD)
            .header("x-amz-date", date.as_str())
            .header(reqwest::header::AUTHORIZATION, authorization);
        if let Some(cache_control) = cache_control {
            request = request.header(reqwest::header::CACHE_CONTROL, cache_control);
        }
        if let Some((name, value)) = condition {
            request = request.header(name, value);
        }
        Ok(request)
    }

    /// The size of the object at `key`, `None` when the bucket holds none,
    /// asked again after a failure.
    async fn size(&self, key: &str) -> Result<Option<u64>> {
        retried("a lookup", key, || self.size_once(key)).await
    }

    async fn size_once(&self, key: &str) -> Result<Option<u64>> {
        let response = self
            .request(reqwest::Method::HEAD, key, None)?
            .send()
            .await?;
        if response.status() == reqwest::StatusCode::NOT_FOUND {
            return Ok(None);
        }
        let response = succeeded(response).with_context(|| format!("look up {key}"))?;
        // A response to HEAD has no body, so its size is the header's alone.
        Ok(response
            .headers()
            .get(reqwest::header::CONTENT_LENGTH)
            .and_then(|length| length.to_str().ok()?.parse().ok()))
    }

    /// The bytes of the object at `key`, `None` when the bucket holds none,
    /// asked again after a failure.
    ///
    /// # Errors
    ///
    /// Returns why the request failed, and that the object is larger than
    /// `limit` bytes.
    async fn get(&self, key: &str, limit: u64) -> Result<Option<Vec<u8>>> {
        Ok(self.version(key, limit).await?.map(|object| object.bytes))
    }

    async fn version(&self, key: &str, limit: u64) -> Result<Option<Object>> {
        retried("a read", key, || self.get_once(key, limit)).await
    }

    async fn get_once(&self, key: &str, limit: u64) -> Result<Option<Object>> {
        let response = self
            .request(reqwest::Method::GET, key, None)?
            .send()
            .await?;
        if response.status() == reqwest::StatusCode::NOT_FOUND {
            return Ok(None);
        }
        let mut response = succeeded(response).with_context(|| format!("read {key}"))?;
        let etag = response.headers().get(reqwest::header::ETAG).cloned();
        let mut bytes = Vec::new();
        while let Some(chunk) = response.chunk().await? {
            ensure!(
                u64::try_from(bytes.len() + chunk.len()).unwrap_or(u64::MAX) <= limit,
                "{key} is larger than {limit} bytes"
            );
            bytes.extend_from_slice(&chunk);
        }
        Ok(Some(Object { bytes, etag }))
    }

    /// A publisher can lose ownership between the read and the write even
    /// with the local directory locked. Only replace the version we checked.
    async fn replace(&self, key: &str, held: Option<&Object>, bytes: Vec<u8>) -> Result<()> {
        let condition = match held {
            None => ("if-none-match", "*"),
            Some(object) => {
                let tag = object
                    .etag
                    .as_ref()
                    .and_then(|value| value.to_str().ok())
                    .with_context(|| format!("missing ETag for {key}"))?;
                let quoted = tag
                    .strip_prefix('"')
                    .and_then(|value| value.strip_suffix('"'));
                ensure!(
                    quoted.is_some_and(|value| !value.is_empty() && !value.contains(['"', ' '])),
                    "invalid ETag for {key}"
                );
                ("if-match", tag)
            }
        };
        let body = axum::body::Bytes::from(bytes);
        retried("a conditional upload", key, || async {
            let response = self
                .request(reqwest::Method::PUT, key, Some(condition))?
                .body(body.clone())
                .send()
                .await?;
            // The first PUT can succeed while its response is lost.
            if matches!(
                response.status(),
                reqwest::StatusCode::PRECONDITION_FAILED | reqwest::StatusCode::CONFLICT
            ) && matches!(
                self.get_once(key, body.len() as u64).await,
                Ok(Some(object)) if object.bytes == body
            ) {
                return Ok(());
            }
            succeeded(response).with_context(|| format!("replace {key}"))?;
            Ok(())
        })
        .await
    }

    async fn confirm(&self, key: &str, expected: &[u8]) -> Result<Object> {
        let read = self
            .version(key, expected.len() as u64)
            .await?
            .with_context(|| format!("{key} is missing at the origin"))?;
        ensure!(
            read.bytes == expected,
            "{key} does not match the expected bytes"
        );
        Ok(read)
    }

    /// Remove the object at `key`, trying again after a failure. A bucket
    /// that holds none answers as one that removed it.
    async fn delete(&self, key: &str) -> Result<()> {
        retried("a removal", key, || async {
            succeeded(
                self.request(reqwest::Method::DELETE, key, None)?
                    .send()
                    .await?,
            )
            .with_context(|| format!("remove {key}"))?;
            Ok(())
        })
        .await
    }

    /// Write bytes `range` of the file at `path` to the object at `key`,
    /// read as they go out, trying again after a failure.
    async fn put(&self, key: &str, path: &Path, range: std::ops::Range<u64>) -> Result<()> {
        retried("an upload", key, || self.put_once(key, path, range.clone()))
            .await
            .with_context(|| format!("upload {key}"))
    }

    async fn put_once(&self, key: &str, path: &Path, range: std::ops::Range<u64>) -> Result<()> {
        use tokio::io::{AsyncReadExt as _, AsyncSeekExt as _};

        let mut file = tokio::fs::File::open(path)
            .await
            .with_context(|| format!("read {}", path.display()))?;
        file.seek(std::io::SeekFrom::Start(range.start)).await?;
        let length = range.end - range.start;
        let body = futures::stream::try_unfold((file, length), |(mut file, left)| async move {
            if left == 0 {
                return Ok(None);
            }
            let mut chunk = vec![0; usize::try_from(left.min(BODY_CHUNK_BYTES)).unwrap_or(0)];
            file.read_exact(&mut chunk).await?;
            let read = chunk.len() as u64;
            Ok::<_, std::io::Error>(Some((chunk, (file, left - read))))
        });
        succeeded(
            self.request(reqwest::Method::PUT, key, None)?
                .header(reqwest::header::CONTENT_LENGTH, length)
                .body(reqwest::Body::wrap_stream(body))
                .send()
                .await?,
        )?;
        Ok(())
    }
}

/// `response` when the bucket answered with success: a redirect, which the
/// client does not follow, is a failure as an error status is.
fn succeeded(response: reqwest::Response) -> Result<reqwest::Response> {
    let response = response.error_for_status()?;
    ensure!(
        response.status().is_success(),
        "the bucket answered {}",
        response.status()
    );
    Ok(response)
}

/// What `request` on `key` answers, made again after a failure, [`TRIES`]
/// times in all: a bucket's front drops a connection or answers a server
/// error now and then, and one failed request would end an upload of hours.
async fn retried<T, F>(what: &str, key: &str, request: impl Fn() -> F) -> Result<T>
where
    F: Future<Output = Result<T>>,
{
    let mut tries = 0;
    loop {
        tries += 1;
        match request().await {
            Ok(answer) => return Ok(answer),
            Err(error)
                if tries == TRIES
                    || error.downcast_ref::<reqwest::Error>().is_some_and(|error| {
                        matches!(
                            error.status(),
                            Some(
                                reqwest::StatusCode::PRECONDITION_FAILED
                                    | reqwest::StatusCode::CONFLICT
                            )
                        )
                    }) =>
            {
                return Err(error);
            }
            Err(error) => {
                tracing::warn!(
                    key,
                    tries,
                    error = format!("{error:#}"),
                    "{what} failed: trying again"
                );
                tokio::time::sleep(std::time::Duration::from_secs(u64::from(tries * tries))).await;
            }
        }
    }
}

/// What a request is signed with.
struct Credentials<'a> {
    key_id: &'a str,
    secret: &'a str,
    region: &'a str,
}

/// Hands `keep` what each of `uploads` sent, `jobs` of them running at once.
/// One that fails does not end the others: a bucket fails a file now and
/// then, and a later run sends only what the bucket lacks. More than
/// [`FAILURES`] end them, as a bucket that refuses every request would.
///
/// # Errors
///
/// Returns the first failure once the others ran, and a failure of `keep`
/// at once.
async fn send_all<T>(
    uploads: impl futures::Stream<Item = impl Future<Output = Result<T>>>,
    jobs: usize,
    mut keep: impl FnMut(T) -> Result<()>,
) -> Result<()> {
    use futures::StreamExt as _;

    let mut uploads = std::pin::pin!(uploads.buffer_unordered(jobs.max(1)));
    let mut first = None;
    let mut failures = 0;
    while let Some(upload) = uploads.next().await {
        match upload {
            Ok(sent) => keep(sent)?,
            Err(error) => {
                tracing::warn!(
                    error = format!("{error:#}"),
                    "a request to the bucket failed: going on with the others"
                );
                failures += 1;
                first.get_or_insert(error);
                if failures > FAILURES {
                    break;
                }
            }
        }
    }
    first.map_or(Ok(()), Err)
}

/// The `Authorization` header AWS Signature Version 4 gives an S3 request of
/// `method` on `path`, with no query, signing `headers` (lowercase names in
/// order) and `payload_hash`, at `amz_date` (`YYYYMMDDTHHMMSSZ`).
fn authorization(
    credentials: &Credentials<'_>,
    method: &str,
    path: &str,
    headers: &[(&str, &str)],
    payload_hash: &str,
    amz_date: &str,
) -> String {
    let date = &amz_date[..8];
    let canonical_headers = headers
        .iter()
        .fold(String::new(), |mut out, (name, value)| {
            let _ = writeln!(out, "{name}:{}", value.trim());
            out
        });
    let signed = headers
        .iter()
        .map(|(name, _)| *name)
        .collect::<Vec<_>>()
        .join(";");
    let canonical = format!("{method}\n{path}\n\n{canonical_headers}\n{signed}\n{payload_hash}");
    let scope = format!("{date}/{}/s3/aws4_request", credentials.region);
    let to_sign = format!(
        "AWS4-HMAC-SHA256\n{amz_date}\n{scope}\n{}",
        hex::encode(Sha256::digest(canonical.as_bytes()))
    );
    let key = [date, credentials.region, "s3", "aws4_request"]
        .iter()
        .fold(
            format!("AWS4{}", credentials.secret).into_bytes(),
            |key, part| hmac(&key, part.as_bytes()),
        );
    format!(
        "AWS4-HMAC-SHA256 Credential={}/{scope}, SignedHeaders={signed}, Signature={}",
        credentials.key_id,
        hex::encode(hmac(&key, to_sign.as_bytes()))
    )
}

fn hmac(key: &[u8], data: &[u8]) -> Vec<u8> {
    let mut mac = Hmac::<Sha256>::new_from_slice(key).expect("HMAC takes a key of any length");
    mac.update(data);
    mac.finalize().into_bytes().to_vec()
}

/// `text` URI-encoded as an S3 canonical path is: every byte but the
/// unreserved ones and `/`.
fn encode(text: &str) -> String {
    text.bytes().fold(String::new(), |mut out, byte| {
        if byte.is_ascii_alphanumeric() || b"-_.~/".contains(&byte) {
            out.push(char::from(byte));
        } else {
            let _ = write!(out, "%{byte:02X}");
        }
        out
    })
}

/// The files under `directory`, by their paths relative to it with `/`
/// between parts, in order. A symbolic link is refused: it may lead out of
/// the directory, or back into it.
fn files_under(directory: &Path) -> Result<Vec<(String, PathBuf)>> {
    let mut found = Vec::new();
    let mut pending = vec![directory.to_owned()];
    while let Some(next) = pending.pop() {
        for entry in std::fs::read_dir(&next).with_context(|| format!("read {}", next.display()))? {
            let entry = entry?;
            let (path, kind) = (entry.path(), entry.file_type()?);
            anyhow::ensure!(
                !kind.is_symlink(),
                "{} is a symbolic link: an upload takes a directory's own files",
                path.display()
            );
            if kind.is_dir() {
                pending.push(path);
            } else {
                let relative = path
                    .strip_prefix(directory)
                    .context("a file under the directory")?
                    .components()
                    .map(|part| part.as_os_str().to_string_lossy().into_owned())
                    .collect::<Vec<_>>()
                    .join("/");
                found.push((relative, path));
            }
        }
    }
    found.sort();
    Ok(found)
}

/// Upload the files under `directory`, as `archive publish --out` lays them
/// out, then `release.json` and its signature from `release`, a corpus
/// directory: a node reads a release only once every file it names is
/// there. A file the bucket holds at its size is kept, since a published
/// name holds the root or digest of its bytes; the release is written each
/// time. `jobs` files go up at once. What it uploaded and kept.
///
/// # Errors
///
/// A failed data upload leaves the signed head untouched. An interrupted
/// head switch can leave signatures for both releases at the origin.
pub(super) async fn upload(
    bucket: &Bucket,
    directory: &Path,
    release: Option<&Path>,
    jobs: usize,
) -> Result<(usize, usize)> {
    use futures::StreamExt as _;

    let _lock = release.map(super::generate::lock_archive).transpose()?;
    if let Some(corpus) = release
        && corpus.join(PENDING).try_exists()?
    {
        let bytes = read_pointer(
            &corpus.join(leani_archive::RELEASE),
            leani_archive::RELEASE_LIMIT,
        )?;
        Pending::open(corpus, bucket, &bytes, false)?;
    }
    let files = files_under(directory)?;
    if let Some(name) = files.iter().map(|(name, _)| name.as_str()).find(|name| {
        *name == leani_archive::RELEASE
            || name.trim_end_matches(leani_archive::SIGNATURE_SUFFIX) == leani_archive::RELEASE
    }) {
        bail!("{name} goes up last from --release, not from --dir");
    }
    let mut uploaded = Vec::new();
    send_all(
        futures::stream::iter(files).map(|(key, path)| async move {
            let size = tokio::fs::metadata(&path)
                .await
                .with_context(|| format!("read {}", path.display()))?
                .len();
            if bucket.size(&key).await? == Some(size) {
                return Ok::<_, anyhow::Error>(false);
            }
            bucket.put(&key, &path, 0..size).await?;
            Ok(true)
        }),
        jobs,
        |written| {
            uploaded.push(written);
            Ok(())
        },
    )
    .await?;
    let written = uploaded.iter().filter(|written| **written).count();
    let mut counts = (written, uploaded.len() - written);
    if let Some(release) = release {
        counts.0 += put_release(bucket, release, false).await?.0;
    }
    Ok(counts)
}

/// The names of a release and its signature.
fn release_names() -> [String; 2] {
    [
        leani_archive::RELEASE.to_owned(),
        format!(
            "{}{}",
            leani_archive::RELEASE,
            leani_archive::SIGNATURE_SUFFIX
        ),
    ]
}

/// Mutable pointers must expire. Everything else is content-addressed.
fn cache_control(key: &str, lifetime: std::time::Duration) -> String {
    let catalog = format!("{ERAE}{}", leani_source_erae::CATALOG_FILE);
    if key == catalog || release_names().iter().any(|name| name == key) {
        format!("public, max-age={}, must-revalidate", lifetime.as_secs())
    } else {
        IMMUTABLE.to_owned()
    }
}

/// Refuse to replace the release `held` in the bucket with `bytes`, the
/// release being published, unless `bytes` is of a greater sequence. A node
/// reads one sequence once, so a release of an older or the same sequence
/// would be refused by the nodes that read the held one. The sequence
/// alone cannot identify a chain or prove its replay has caught up.
fn check_sequence(held: &[u8], bytes: &[u8]) -> Result<()> {
    if held == bytes {
        return Ok(());
    }
    let held = leani_archive::Release::parse(held)
        .map_err(|reason| anyhow::anyhow!("invalid release in the bucket: {reason}"))?;
    let release = leani_archive::Release::parse(bytes)
        .map_err(|reason| anyhow::anyhow!("{} is no release: {reason}", leani_archive::RELEASE))?;
    ensure!(
        release.chain_id == held.chain_id && release.genesis_hash == held.genesis_hash,
        "the bucket holds a release of another chain"
    );
    release.head.check_previous(held.head)?;
    ensure!(
        release.sequence > held.sequence,
        "the bucket holds the release of sequence {}, not older than the release of sequence {} being published",
        held.sequence,
        release.sequence
    );
    Ok(())
}

/// Refuse to replace the release `held` in the bucket with `bytes`, a
/// release of the same head read from `corpus`, when its open era ends
/// before the one `held` names: a node that read `held` would lose blocks
/// it answered. The bucket's copy of that open era decides, as a corpus
/// directory may not hold one. An open era the bucket lacks is one no node
/// read.
async fn check_open(bucket: &Bucket, corpus: &Path, held: &[u8], bytes: &[u8]) -> Result<()> {
    let (Ok(held), Ok(release)) = (
        leani_archive::Release::parse(held),
        leani_archive::Release::parse(bytes),
    ) else {
        return Ok(());
    };
    let Some(part) = held
        .open
        .as_ref()
        .filter(|part| held.head == release.head && part.bytes <= MAX_MANIFEST_BYTES)
    else {
        return Ok(());
    };
    let Some(reached) = bucket
        .get(&part.name, MAX_MANIFEST_BYTES)
        .await?
        .filter(|manifest| part.matches(manifest))
        .and_then(|manifest| leani_retro_bal::Manifest::parse(&manifest).ok())
        .and_then(|manifest| manifest.files.last().map(|file| file.last_block))
    else {
        return Ok(());
    };
    let ends = release
        .open
        .as_ref()
        .and_then(|part| super::release::last_block_of(corpus, part));
    ensure!(
        ends.is_some_and(|ends| ends >= reached),
        "the release ends its open era before block {reached}, where the release in the bucket \
         ends its own: replay the corpus to that block"
    );
    Ok(())
}

/// The periods indexes the release `bytes` names, read from the bucket's
/// periods manifest. A missing or mismatched manifest cannot justify
/// deleting any of the previous release's indexes. With them, the corpus
/// and locator files and packs it names, where the bucket's manifests give
/// them.
async fn named_indexes(bucket: &Bucket, bytes: &[u8]) -> Result<Option<BTreeSet<String>>> {
    let Ok(release) = leani_archive::Release::parse(bytes) else {
        return Ok(None);
    };
    let mut names = BTreeSet::new();
    if let Some(part) = &release.periods {
        if part.bytes > MAX_MANIFEST_BYTES {
            return Ok(None);
        }
        let Some(manifest) = bucket.get(&part.name, MAX_MANIFEST_BYTES).await? else {
            return Ok(None);
        };
        if !part.matches(&manifest) {
            return Ok(None);
        }
        let Ok(periods) = leani_archive::Periods::parse(&manifest) else {
            return Ok(None);
        };
        if periods.chain_id != release.chain_id {
            return Ok(None);
        }
        names.extend(
            periods
                .files
                .iter()
                .chain(&periods.address_indexes)
                .chain(&periods.keys)
                .flat_map(leani_retro_bal::ManifestFile::names)
                .map(|name| format!("periods/{name}")),
        );
    }
    names.extend(named_corpus(bucket, &release).await?.unwrap_or_default());
    names.extend(named_locator(bucket, &release).await?);
    names.extend(named_packs(bucket, &release).await?);
    names.extend(blocks_names(&release));
    Ok(Some(names))
}

/// The packs `release` names and the manifest that lists them, read from
/// the bucket: none when the manifest is missing or mismatched, which cannot
/// justify deleting a pack.
async fn named_packs(
    bucket: &Bucket,
    release: &leani_archive::Release,
) -> Result<BTreeSet<String>> {
    let Some(part) = release
        .packs
        .as_ref()
        .filter(|part| part.bytes <= MAX_MANIFEST_BYTES)
    else {
        return Ok(BTreeSet::new());
    };
    let packs = bucket
        .get(&part.name, MAX_MANIFEST_BYTES)
        .await?
        .filter(|bytes| part.matches(bytes))
        .and_then(|bytes| leani_archive::Packs::parse(&bytes).ok());
    Ok(packs.map_or_else(BTreeSet::new, |packs| {
        (packs
            .files
            .iter()
            .flat_map(leani_retro_bal::ManifestFile::names))
        .map(|name| format!("packs/{name}"))
        .chain([part.name.clone()])
        .collect()
    }))
}

/// The locator files `release` names and the manifest that lists them, read
/// from the bucket: none when the manifest is missing or mismatched, which
/// cannot justify deleting a locator file.
async fn named_locator(
    bucket: &Bucket,
    release: &leani_archive::Release,
) -> Result<BTreeSet<String>> {
    let mut names = BTreeSet::new();
    let Some(part) = release
        .locator
        .as_ref()
        .filter(|part| part.bytes <= MAX_MANIFEST_BYTES)
    else {
        return Ok(names);
    };
    let Some(bytes) = bucket.get(&part.name, MAX_MANIFEST_BYTES).await? else {
        return Ok(names);
    };
    if let Some(locator) = part
        .matches(&bytes)
        .then(|| leani_archive::LocatorManifest::parse(&bytes).ok())
        .flatten()
    {
        names.insert(part.name.clone());
        names.extend(
            locator
                .segments
                .iter()
                .flat_map(|segment| segment.buckets.iter().chain([&segment.hashes]))
                .map(|file| format!("locator/{}", file.name)),
        );
    }
    Ok(names)
}

/// The corpus files `release` names, the runs of its open era among them,
/// read from the bucket's manifests: `None` when one is missing or
/// mismatched, which cannot justify deleting a run.
async fn named_corpus(
    bucket: &Bucket,
    release: &leani_archive::Release,
) -> Result<Option<BTreeSet<String>>> {
    let mut names = BTreeSet::new();
    for part in [Some(&release.corpus), release.open.as_ref()]
        .into_iter()
        .flatten()
    {
        if part.bytes > MAX_MANIFEST_BYTES {
            return Ok(None);
        }
        let Some(bytes) = bucket.get(&part.name, MAX_MANIFEST_BYTES).await? else {
            return Ok(None);
        };
        let Some(manifest) = part
            .matches(&bytes)
            .then(|| leani_retro_bal::Manifest::parse(&bytes).ok())
            .flatten()
            .filter(|manifest| manifest.chain_id == release.chain_id)
        else {
            return Ok(None);
        };
        names.extend(
            manifest
                .files
                .iter()
                .flat_map(leani_retro_bal::ManifestFile::names)
                .map(str::to_owned),
        );
    }
    Ok(Some(names))
}

/// The era in the name of a corpus file at a bucket's root, as a corpus's
/// writer names an era's file and its runs: `None` for another object.
fn corpus_era(name: &str) -> Option<u64> {
    let kind = Path::new(name).extension()?.to_str()?;
    if name.contains('/') || !matches!(kind, "erarb" | "erarbs" | "erarbr") {
        return None;
    }
    name.rsplit('-').nth(1)?.parse().ok()
}

/// Preserve the signatures of the previous release across the switch.
/// An unrelated line can belong to a concurrent writer between its two PUTs.
fn transition_signatures(
    bytes: &[u8],
    signatures: &[u8],
    previous: Option<&[u8]>,
    remote: Option<&Object>,
) -> Result<Vec<u8>> {
    let mut combined = signatures.to_vec();
    let Some(remote) = remote else {
        return Ok(combined);
    };
    let text =
        std::str::from_utf8(&remote.bytes).context("invalid signature file in the bucket")?;
    for line in text.lines().filter(|line| !line.trim().is_empty()) {
        if !leani_archive::manifest_signers(bytes, line).is_empty() {
            continue;
        }
        ensure!(
            previous.is_some_and(|prior| !leani_archive::manifest_signers(prior, line).is_empty()),
            "the bucket holds signatures of another release in progress"
        );
        if !combined.ends_with(b"\n") {
            combined.push(b'\n');
        }
        combined.extend_from_slice(line.as_bytes());
        combined.push(b'\n');
    }
    ensure!(
        combined.len() <= leani_archive::SIGNATURE_LIMIT,
        "the signatures of both releases exceed the reader's limit"
    );
    Ok(combined)
}

/// A switch can outlive a process, a signer or a manual upload with no
/// follow receipt. Keep the prior bytes until the last signature is trimmed.
pub(super) const PENDING: &str = ".publishing-release.json";

#[derive(serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct Pending {
    version: u8,
    destination: alloy_primitives::B256,
    candidate: alloy_primitives::B256,
    follow: bool,
    previous: Option<String>,
}

impl Pending {
    fn open(
        corpus: &Path,
        bucket: &Bucket,
        candidate: &[u8],
        follow: bool,
    ) -> Result<Option<Self>> {
        let path = corpus.join(PENDING);
        if !path.try_exists()? {
            return Ok(None);
        }
        // A JSON string can encode one input byte in six bytes.
        let bytes = read_pointer(&path, leani_archive::RELEASE_LIMIT * 6 + 512)?;
        let plan: Self = serde_json::from_slice(&bytes).context("invalid pending release")?;
        ensure!(
            plan.version == 1
                && plan.follow == follow
                && plan.destination == leani_retro_bal::digest(bucket.url().as_bytes())
                && plan.candidate == leani_retro_bal::digest(candidate),
            "resume the pending publication with the same command, bucket and release first"
        );
        if let Some(prior) = &plan.previous {
            ensure!(
                prior.len() <= leani_archive::RELEASE_LIMIT,
                "oversized pending release"
            );
            check_sequence(prior.as_bytes(), candidate)?;
        }
        Ok(Some(plan))
    }

    fn begin(
        corpus: &Path,
        bucket: &Bucket,
        candidate: &[u8],
        previous: Option<&[u8]>,
        follow: bool,
    ) -> Result<()> {
        let value = Self {
            version: 1,
            destination: leani_retro_bal::digest(bucket.url().as_bytes()),
            candidate: leani_retro_bal::digest(candidate),
            follow,
            previous: previous
                .map(std::str::from_utf8)
                .transpose()?
                .map(str::to_owned),
        };
        super::release::replace_synced(&corpus.join(PENDING), &serde_json::to_vec(&value)?)?;
        fs::File::open(corpus)?.sync_all()?;
        Ok(())
    }

    fn previous(&self) -> Option<&[u8]> {
        self.previous.as_deref().map(str::as_bytes)
    }
}

/// A later era may be ready by the time a writer restarts. Finish its
/// interrupted switch before generating a release that would overwrite the
/// only local copy of the pending head. Our signature at the origin means
/// the upload reached the switch after publishing the files it names.
pub(super) async fn finish_switch(bucket: &Bucket, corpus: &Path, key: &Path) -> Result<()> {
    use leani_archive::{RELEASE_LIMIT, SIGNATURE_LIMIT};

    let receipt = corpus.join(RECEIPT);
    let path = corpus.join(leani_archive::RELEASE);
    if !receipt.try_exists()? && !corpus.join(PENDING).try_exists()? {
        return Ok(());
    }
    let release = read_pointer(&path, RELEASE_LIMIT)?;
    if Pending::open(corpus, bucket, &release, true)?.is_some() {
        super::sign::sign_held(key, &[path])?;
        put_release(bucket, corpus, true).await?;
        return Ok(());
    }
    let previous = read_pointer(&receipt, RELEASE_LIMIT)?;
    if release == previous {
        return Ok(());
    }
    check_sequence(&previous, &release)?;
    let Some(signed) = bucket
        .get(&release_names()[1], SIGNATURE_LIMIT as u64)
        .await?
    else {
        return Ok(());
    };
    let signatures =
        std::str::from_utf8(&signed).context("invalid signature file in the bucket")?;
    let (writer, _) = leani_archive::sign_manifest(&release, &super::sign::read_key(key)?)?;
    if leani_archive::manifest_signers(&release, signatures).contains(&writer) {
        super::sign::sign_held(key, &[path])?;
        put_release(bucket, corpus, true).await?;
    }
    Ok(())
}

fn checked_release(path: &Path) -> Result<(Vec<u8>, Vec<u8>)> {
    let [release, signature] = release_names();
    let (bytes, signatures) = super::sign::signed_file(path)?;
    leani_archive::Release::parse(&bytes)
        .map_err(|reason| anyhow::anyhow!("invalid {release}: {reason}"))?;
    let lines = std::str::from_utf8(&signatures).context("invalid signature file")?;
    let mut lines = lines
        .lines()
        .filter(|line| !line.trim().is_empty())
        .peekable();
    ensure!(
        lines.peek().is_some()
            && lines.all(|line| !leani_archive::manifest_signers(&bytes, line).is_empty()),
        "{signature} must contain only signatures of {release}: sign the release again"
    );
    Ok((bytes, signatures))
}

/// Replace only the signatures of an unchanged release after the prior
/// writer has been fenced. Refuse a different origin, sidecar or signer set.
pub(super) async fn repair_signatures(
    bucket: &Bucket,
    corpus: &Path,
    previous: &Path,
    trust: &leani_archive::Trust,
    network: &str,
) -> Result<()> {
    let _lock = super::generate::lock_archive(corpus)?;
    ensure!(
        !corpus.join(PENDING).try_exists()?,
        "resume the pending publication before repairing signatures"
    );
    let [release, signature] = release_names();
    let (bytes, signatures) = checked_release(&corpus.join(&release))?;
    trust
        .verify_signatures(&bytes, &signatures)
        .map_err(anyhow::Error::msg)?;
    super::sign::network_release(network, &bytes)?;
    let lines = std::str::from_utf8(&signatures)?;
    ensure!(
        leani_archive::manifest_signers(&bytes, lines)
            .iter()
            .all(|who| trust.signers.contains(who)),
        "a replacement signature is from an unlisted signer"
    );

    let observed = read_pointer(previous, leani_archive::SIGNATURE_LIMIT)?;
    let held = bucket.confirm(&signature, &observed).await?;
    bucket.confirm(&release, &bytes).await?;
    if signatures != observed {
        // A cache may still hold the previous head from an abandoned switch.
        tokio::time::sleep(bucket.pointer_lifetime).await;
        bucket.confirm(&release, &bytes).await?;
        bucket
            .replace(&signature, Some(&held), signatures.clone())
            .await?;
        bucket.confirm(&release, &bytes).await?;
        bucket.confirm(&signature, &signatures).await?;
    }
    Ok(())
}

/// Write the two mutable objects and confirm their contents at the origin.
/// A follow run also checks its last receipt and skips unchanged objects.
/// Returns the number of writes and the previous indexes when safe to prune.
async fn put_release(
    bucket: &Bucket,
    corpus: &Path,
    follow: bool,
) -> Result<(usize, Option<BTreeSet<String>>)> {
    use leani_archive::{RELEASE_LIMIT, SIGNATURE_LIMIT};

    let [release, signature] = release_names();
    let (bytes, signatures) = checked_release(&corpus.join(&release))?;

    let mut signed = bucket.version(&signature, SIGNATURE_LIMIT as u64).await?;
    let held = bucket.version(&release, RELEASE_LIMIT as u64).await?;
    let current = held.as_ref().map(|object| object.bytes.as_slice());
    let unchanged = current == Some(&bytes);
    let pending = Pending::open(corpus, bucket, &bytes, follow)?;
    if let Some(plan) = &pending {
        ensure!(
            unchanged || current == plan.previous(),
            "the bucket no longer holds either side of the pending release"
        );
    }
    let receipt = corpus.join(RECEIPT);
    let last = if follow && receipt.try_exists()? {
        Some(read_pointer(&receipt, RELEASE_LIMIT)?)
    } else {
        None
    };
    if let Some(last) = &last {
        let current = current.context("the bucket lost its published release")?;
        check_sequence(last, current)?;
        ensure!(
            current == last || unchanged,
            "the bucket advanced outside this writer"
        );
    }
    let previous = if let Some(current) = current
        && !unchanged
    {
        check_sequence(current, &bytes)?;
        check_open(bucket, corpus, current, &bytes).await?;
        let indexes = named_indexes(bucket, current).await?;
        if indexes.is_none() {
            tracing::warn!("cannot verify the previous periods manifest, keeping its indexes");
        }
        indexes
    } else {
        None
    };

    let prior = if unchanged {
        pending
            .as_ref()
            .and_then(Pending::previous)
            .or(last.as_deref())
    } else {
        current
    };
    let both = transition_signatures(&bytes, &signatures, prior, signed.as_ref())?;
    if !unchanged && pending.is_none() {
        Pending::begin(corpus, bucket, &bytes, current, follow)?;
    }
    let mut written = 0;
    if !follow || signed.as_ref().is_none_or(|object| object.bytes != both) {
        bucket
            .replace(&signature, signed.as_ref(), both.clone())
            .await?;
        signed = Some(bucket.confirm(&signature, &both).await?);
        written += 1;
    }
    if !follow || !unchanged {
        // An edge may have fetched just the old signatures immediately before the PUT.
        if current.is_some() && !unchanged {
            tokio::time::sleep(bucket.pointer_lifetime).await;
            bucket.confirm(&signature, &both).await?;
        }
        bucket
            .replace(&release, held.as_ref(), bytes.clone())
            .await?;
        written += 1;
    }
    if both != signatures {
        // An edge can retain the old head for a full lifetime after the switch.
        tokio::time::sleep(bucket.pointer_lifetime).await;
        bucket.confirm(&release, &bytes).await?;
        bucket
            .replace(&signature, signed.as_ref(), signatures.clone())
            .await?;
        written += 1;
    }
    if written > 0 {
        bucket.confirm(&release, &bytes).await?;
        bucket.confirm(&signature, &signatures).await?;
    }
    if follow && last.as_deref() != Some(&bytes) {
        super::release::replace_synced(&receipt, &bytes)?;
    }
    if !unchanged || pending.is_some() {
        // Persist the receipt before forgetting which switch made it.
        let directory = fs::File::open(corpus)?;
        directory.sync_all()?;
        fs::remove_file(corpus.join(PENDING))?;
        directory.sync_all()?;
    }
    Ok((written, previous))
}

/// The file in an archive's directory naming what `leani archive generate`
/// uploaded of it: the bucket on its first line, then a published name a
/// line, each holding the root or digest of its bytes.
const UPLOADED: &str = ".uploaded";
/// The exact release last confirmed at the origin.
const RECEIPT: &str = ".uploaded-release.json";

/// The published names an archive's directory uploaded to one bucket.
pub(super) struct Uploaded {
    path: PathBuf,
    file: fs::File,
    names: BTreeSet<String>,
}

impl Uploaded {
    /// What the archive in `directory` uploaded to `bucket`. One that
    /// uploaded to another bucket is refused: the files it pruned are there.
    ///
    /// # Errors
    ///
    /// Returns an error for a directory that uploaded to another bucket,
    /// and when the file cannot be read or written.
    pub(super) fn open(directory: &Path, bucket: &Bucket) -> Result<Self> {
        let path = directory.join(UPLOADED);
        let first = format!("# {}", bucket.url());
        let names = match fs::read_to_string(&path) {
            Ok(text) => {
                let mut lines = text.lines();
                let held = lines.next().unwrap_or_default();
                ensure!(
                    held == first,
                    "{} uploaded to {}, not {}: the files it pruned are there",
                    directory.display(),
                    held.trim_start_matches("# "),
                    bucket.url()
                );
                lines.map(str::to_owned).collect()
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                fs::write(&path, format!("{first}\n"))
                    .with_context(|| format!("write {}", path.display()))?;
                BTreeSet::new()
            }
            Err(error) => return Err(error).with_context(|| format!("read {}", path.display())),
        };
        let file = fs::OpenOptions::new()
            .append(true)
            .open(&path)
            .with_context(|| format!("open {}", path.display()))?;
        Ok(Self { path, file, names })
    }

    /// Whether the bucket holds the published `name`.
    pub(super) fn holds(&self, name: &str) -> bool {
        self.names.contains(name)
    }

    /// The published names the bucket holds.
    pub(super) fn names(&self) -> &BTreeSet<String> {
        &self.names
    }

    /// Note that the bucket holds `name`, on disk before in memory.
    fn add(&mut self, name: String) -> Result<()> {
        use std::io::Write as _;

        writeln!(self.file, "{name}")?;
        self.file.sync_data()?;
        self.names.insert(name);
        Ok(())
    }

    /// Note that the bucket no longer holds `name`: the file is written
    /// again without it and takes the old one's place.
    fn forget(&mut self, name: &str) -> Result<()> {
        if !self.names.contains(name) {
            return Ok(());
        }
        let text = fs::read_to_string(&self.path)
            .with_context(|| format!("read {}", self.path.display()))?;
        let kept: String = text
            .lines()
            .filter(|line| *line != name)
            .flat_map(|line| [line, "\n"])
            .collect();
        super::release::replace_synced(&self.path, kept.as_bytes())?;
        self.file = fs::OpenOptions::new()
            .append(true)
            .open(&self.path)
            .with_context(|| format!("open {}", self.path.display()))?;
        self.names.remove(name);
        Ok(())
    }
}

/// Remove from `bucket` the address and key indexes, the runs of an era with
/// their blocks files, and the locator files and packs it holds that neither
/// `named`, the names of the release just written, nor `previous`, those of
/// the release it replaced, names: a newer index, a longer run or the era's
/// file, or a segment or pack written again replaced each, and a node still
/// on the previous release reads it until its next poll. A job that runs for
/// hours reads the release it started with, so packs go only as a release
/// brings others than the one before it, which an era does. A file's object
/// or pieces go before the ledger forgets it, so a removal that stops halfway
/// is finished by the next.
async fn remove_replaced(
    bucket: &Bucket,
    named: &BTreeSet<String>,
    previous: &BTreeSet<String>,
    uploaded: &mut Uploaded,
) -> Result<()> {
    use futures::StreamExt as _;

    // A corpus file goes only from the eras the release lists, and only
    // when the previous release's corpus files are known.
    let first = named
        .iter()
        .filter_map(|name| corpus_era(name))
        .min()
        .filter(|_| previous.iter().any(|name| corpus_era(name).is_some()));
    // As a corpus file, a locator file or pack goes only when the previous
    // release's are known.
    let located = previous.iter().any(|name| name.starts_with("locator/"));
    let packs = |names: &BTreeSet<String>| -> Vec<String> {
        let packs = names.iter().filter(|name| name.starts_with("packs/"));
        packs.cloned().collect()
    };
    let packed = !packs(previous).is_empty() && packs(previous) != packs(named);
    let replaced: Vec<String> = uploaded
        .names()
        .iter()
        .filter(|name| {
            let index = name.starts_with("periods/")
                && Path::new(name)
                    .extension()
                    .is_some_and(|kind| kind == "index");
            let run = corpus_era(name)
                .zip(first)
                .is_some_and(|(era, first)| era >= first);
            let locator = located && name.starts_with("locator/");
            let pack = packed && name.starts_with("packs/");
            let blocks = name.starts_with(&format!("{ERAE}{OPEN_BLOCKS}/"));
            (index || run || locator || pack || blocks)
                && !named.contains(*name)
                && !previous.contains(*name)
        })
        .cloned()
        .collect();
    let removed = replaced.len();
    send_all(
        futures::stream::iter(replaced).map(|name| async move {
            // The bucket holds a file whole or as its pieces.
            if bucket.size(&name).await?.is_some() {
                bucket.delete(&name).await?;
                return Ok(name);
            }
            let mut found = Vec::new();
            let mut missed = 0;
            for n in 0..leani_archive::MAX_PIECES {
                if missed == REPLACED_GAP {
                    break;
                }
                if bucket
                    .size(&leani_archive::piece_name(&name, n))
                    .await?
                    .is_some()
                {
                    found.push(n);
                    missed = 0;
                } else {
                    missed += 1;
                }
            }
            // From the last piece down, so a removal that stops halfway
            // leaves the pieces before it.
            for n in found.into_iter().rev() {
                bucket.delete(&leani_archive::piece_name(&name, n)).await?;
            }
            Ok(name)
        }),
        REMOVALS,
        |name| uploaded.forget(&name),
    )
    .await?;
    if removed > 0 {
        tracing::info!(
            removed,
            "removed from the bucket the files newer ones replaced"
        );
    }
    Ok(())
}

/// Upload what the release `layout` holds names that `uploaded` lacks,
/// `jobs` files at once, each above its listing's piece size as its pieces,
/// read from the archive's own files, then reconcile the corpus's
/// `release.json` and its signature. A file or piece the bucket holds at
/// its size is kept, since a published name holds the root or digest of its
/// bytes. Once the release is up, the address and key indexes and the runs
/// the bucket holds that neither it nor the release it replaces names are
/// removed there. Returns the upload count, the files already held and whether
/// either release object was written.
///
/// # Errors
///
/// A failed data upload leaves the signed head untouched. A later pass
/// can resume a head switch interrupted after publishing the signatures.
pub(super) async fn upload_release(
    bucket: &Bucket,
    layout: leani_archive::Layout<'_>,
    uploaded: &mut Uploaded,
    jobs: usize,
) -> Result<(usize, usize, bool)> {
    use futures::StreamExt as _;

    let releases = release_names();
    let published = leani_archive::published(layout)?;
    let mut named: BTreeSet<String> = published.iter().map(|(name, _)| name.clone()).collect();
    named.extend(blocks_names(&held_release(layout.corpus)?));
    let (held, missing): (Vec<_>, Vec<_>) = published
        .into_iter()
        .filter(|(name, _)| !releases.contains(name))
        .partition(|(name, _)| uploaded.holds(name));
    let mut count = 0;
    send_all(
        futures::stream::iter(missing).map(|(name, piece)| async move {
            let path = layout.local(&name);
            if let Some(digest) = locator_digest(&name) {
                ensure_digest(&name, &path, digest).await?;
            }
            put_pieces(bucket, &name, &path, piece).await?;
            Ok::<_, anyhow::Error>(name)
        }),
        jobs,
        |name| {
            uploaded.add(name)?;
            count += 1;
            Ok(())
        },
    )
    .await?;
    let (written, previous) = put_release(bucket, layout.corpus, true).await?;
    if let Some(previous) = previous
        && let Err(error) = remove_replaced(bucket, &named, &previous, uploaded).await
    {
        tracing::warn!(
            error = format!("{error:#}"),
            "could not remove the files a newer one replaced"
        );
    }
    Ok((count + written, held.len(), written > 0))
}

/// Put the file at `path` under `key` in `bucket`, as its pieces when above
/// `piece` bytes, each only where the bucket lacks it at its size; the
/// file's size.
async fn put_pieces(bucket: &Bucket, key: &str, path: &Path, piece: u64) -> Result<u64> {
    let size = tokio::fs::metadata(path)
        .await
        .with_context(|| format!("read {}", path.display()))?
        .len();
    let parts = if size > piece {
        (0..size.div_ceil(piece))
            .map(|n| {
                let start = n * piece;
                (
                    leani_archive::piece_name(key, n),
                    start..size.min(start + piece),
                )
            })
            .collect()
    } else {
        vec![(key.to_owned(), 0..size)]
    };
    for (key, range) in parts {
        if bucket.size(&key).await? != Some(range.end - range.start) {
            bucket.put(&key, path, range).await?;
        }
    }
    Ok(size)
}

/// The digest a locator file's published `name` carries:
/// `locator/<segment>/<bucket>-<digest>.loc`, or `hashes-<digest>.loc` for a
/// segment's hashes. `None` for another name.
fn locator_digest(name: &str) -> Option<&str> {
    let (_, _, digest) = leani_archive::locator_bucket(name.strip_prefix("locator/")?)?;
    Some(digest)
}

/// Refuse a file at `path` whose bytes are not the ones the published `name`
/// carries the BLAKE3 `digest` of, hex as the names write it: a locator that
/// changed after a release named it would otherwise go up under the old name.
async fn ensure_digest(name: &str, path: &Path, digest: &str) -> Result<()> {
    use tokio::io::AsyncReadExt as _;

    let mut file = tokio::fs::File::open(path)
        .await
        .with_context(|| format!("read {}", path.display()))?;
    let mut hasher = blake3::Hasher::new();
    let mut buffer = vec![0; usize::try_from(BODY_CHUNK_BYTES).unwrap_or(0)];
    loop {
        let read = file
            .read(&mut buffer)
            .await
            .with_context(|| format!("read {}", path.display()))?;
        if read == 0 {
            break;
        }
        hasher.update(&buffer[..read]);
    }
    ensure!(
        hasher.finalize().to_hex().as_str() == digest,
        "{name}: the locator changed after the release named it: release it again"
    );
    Ok(())
}

/// Where a bucket keeps the eraE files of the archive's chain, a mirror
/// with its catalog beside the archive's files.
const ERAE: &str = "erae/";

/// The folder of an eraE export folder, and of a bucket's `erae/`, that
/// holds the eraE files of the runs of the era being written.
pub(super) const OPEN_BLOCKS: &str = "open";

/// The release `corpus` holds.
fn held_release(corpus: &Path) -> Result<leani_archive::Release> {
    let path = corpus.join(leani_archive::RELEASE);
    let bytes = super::release::read_pointer(&path, leani_archive::RELEASE_LIMIT)?;
    leani_archive::Release::parse(&bytes)
        .map_err(|reason| anyhow::anyhow!("{}: {reason}", path.display()))
}

/// The names a bucket holds the blocks files `release` lists under.
fn blocks_names(release: &leani_archive::Release) -> impl Iterator<Item = String> {
    release
        .open_blocks
        .iter()
        .map(|file| format!("{ERAE}{OPEN_BLOCKS}/{}", file.name))
}

/// Upload from `folder` the blocks files the release in `corpus` lists that
/// `uploaded` lacks, each above a piece's size as its pieces.
pub(super) async fn upload_blocks(
    bucket: &Bucket,
    corpus: &Path,
    folder: &Path,
    uploaded: &mut Uploaded,
) -> Result<()> {
    let release = held_release(corpus)?;
    for (file, name) in release.open_blocks.iter().zip(blocks_names(&release)) {
        if !uploaded.holds(&name) {
            put_pieces(
                bucket,
                &name,
                &folder.join(&file.name),
                leani_archive::PIECE_BYTES,
            )
            .await?;
            uploaded.add(name)?;
        }
    }
    Ok(())
}

/// Upload the eraE files the export folder `folder` of `network`'s eras
/// holds and the bucket's `erae/` catalog lacks, each once its bytes are the
/// ones the folder's catalog names and each above `piece` bytes as its
/// pieces, `<file>.0000` on, then the bucket's catalog with them added, a
/// file in pieces as its pieces' hashes. An era the folder lists without its
/// file, as an export seeds its first, stays out. Returns how many files the
/// catalog gained.
///
/// # Errors
///
/// Returns why a catalog could not be read, a file that is not the one its
/// catalog names, an era both catalogs list as different files, and an
/// upload that failed; the bucket's catalog then lists nothing new.
pub(super) async fn upload_erae(
    bucket: &Bucket,
    folder: &Path,
    network: &str,
    piece: u64,
    jobs: usize,
) -> Result<usize> {
    use futures::StreamExt as _;

    let catalog = format!("{ERAE}{}", leani_source_erae::CATALOG_FILE);
    let local = folder.join(leani_source_erae::CATALOG_FILE);
    ensure!(
        fs::metadata(&local)
            .with_context(|| format!("read {}", local.display()))?
            .len()
            <= leani_source_erae::MAX_CATALOG_BYTES,
        "{} is larger than {} bytes",
        local.display(),
        leani_source_erae::MAX_CATALOG_BYTES
    );
    let local = leani_source_erae::catalog_files(
        network,
        &fs::read(&local).with_context(|| format!("read {}", local.display()))?,
    )
    .with_context(|| format!("read {}", local.display()))?;
    let held = bucket
        .version(&catalog, leani_source_erae::MAX_CATALOG_BYTES)
        .await?;
    let mut listed = match &held {
        Some(object) => leani_source_erae::catalog_files(network, &object.bytes)
            .with_context(|| format!("read the bucket's {catalog}"))?,
        None => Vec::new(),
    }
    .into_iter()
    .map(|file| (file.era, file))
    .collect::<BTreeMap<_, _>>();
    let mut added = Vec::new();
    for file in local {
        match listed.get(&file.era) {
            Some(held) if held.filename == file.filename => {}
            Some(held) => bail!(
                "the bucket's eraE catalog lists era {} as {}, the folder's as {}",
                file.era,
                held.filename,
                file.filename
            ),
            None if folder.join(&file.filename).is_file() => added.push(file),
            None => {}
        }
    }
    if added.is_empty() {
        return Ok(0);
    }
    let mut sent = Vec::new();
    send_all(
        futures::stream::iter(added).map(|file| put_erae(bucket, folder, file, piece)),
        jobs,
        |file| {
            sent.push(file);
            Ok(())
        },
    )
    .await?;
    let count = sent.len();
    listed.extend(sent.into_iter().map(|file| (file.era, file)));
    let text = listed
        .values()
        .map(leani_source_erae::CatalogFile::lines)
        .collect::<String>();
    ensure!(
        text.len() as u64 <= leani_source_erae::MAX_CATALOG_BYTES,
        "the combined eraE catalog exceeds the reader limit"
    );
    bucket
        .replace(&catalog, held.as_ref(), text.into_bytes())
        .await?;
    Ok(count)
}

/// Upload the eraE `file` of the export folder `folder` under `erae/` once
/// its bytes are the ones its catalog names, as its pieces when above `piece`
/// bytes: its entry in the bucket's catalog.
async fn put_erae(
    bucket: &Bucket,
    folder: &Path,
    file: leani_source_erae::CatalogFile,
    piece: u64,
) -> Result<leani_source_erae::CatalogFile> {
    let path = folder.join(&file.filename);
    ensure!(
        !file.pieces,
        "the catalog of {} lists {} in pieces",
        folder.display(),
        file.filename
    );
    let hashed = path.clone();
    let (sha256, pieces) = tokio::task::spawn_blocking(move || hashes_of(&hashed, piece)).await??;
    ensure!(
        file.sha256 == [sha256],
        "{} is not the file its catalog names",
        path.display()
    );
    let size = put_pieces(bucket, &format!("{ERAE}{}", file.filename), &path, piece).await?;
    Ok(if size > piece {
        leani_source_erae::CatalogFile {
            sha256: pieces,
            pieces: true,
            ..file
        }
    } else {
        file
    })
}

/// The SHA-256 of the file at `path`, and of each `piece` bytes of it in
/// order.
fn hashes_of(path: &Path, piece: u64) -> Result<([u8; 32], Vec<[u8; 32]>)> {
    use std::io::Read as _;

    let mut file = fs::File::open(path).with_context(|| format!("read {}", path.display()))?;
    let (mut whole, mut current, mut pieces) = (Sha256::new(), Sha256::new(), Vec::new());
    let mut in_piece = 0;
    let mut buffer = vec![0; 1 << 20];
    loop {
        let read = file
            .read(&mut buffer)
            .with_context(|| format!("read {}", path.display()))?;
        if read == 0 {
            break;
        }
        whole.update(&buffer[..read]);
        let mut rest = &buffer[..read];
        while !rest.is_empty() {
            let take = rest
                .len()
                .min(usize::try_from(piece - in_piece).unwrap_or(usize::MAX));
            current.update(&rest[..take]);
            in_piece += take as u64;
            rest = &rest[take..];
            if in_piece == piece {
                pieces.push(std::mem::take(&mut current).finalize().into());
                in_piece = 0;
            }
        }
    }
    if in_piece > 0 {
        pieces.push(current.finalize().into());
    }
    Ok((whole.finalize().into(), pieces))
}

#[cfg(test)]
pub(super) mod tests {
    use std::{
        collections::BTreeMap,
        sync::{Arc, Mutex},
    };

    use super::*;

    #[test]
    fn bucket_urls_never_copy_credentials_to_receipts_or_diagnostics() {
        let base = Url::parse("https://example.invalid/bucket").expect("url");
        let mut user = base.clone();
        user.set_username("hidden").expect("username");
        let mut password = base.clone();
        password.set_password(Some("hidden")).expect("password");
        for to in [
            user,
            password,
            base.join("?token=hidden").expect("query"),
            base.join("#hidden").expect("fragment"),
            Url::parse("http://example.invalid/bucket?hidden").expect("http"),
        ] {
            let result = Bucket::new(&to, "auto".into(), "key".into(), "secret".into());
            let Err(error) = result else {
                panic!("unsafe bucket URL was accepted");
            };
            assert!(!format!("{error:#}").contains("hidden"));
        }
    }

    /// The signature of AWS's documented example request (GET of
    /// `test.txt` with a range, in `us-east-1`). The access key ID is not
    /// signed, so a neutral one stands in for the example's.
    #[test]
    fn requests_are_signed_as_aws_signs_its_example() {
        let empty = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855";
        let signed = authorization(
            &Credentials {
                key_id: "EXAMPLE-KEY-ID",
                secret: "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY",
                region: "us-east-1",
            },
            "GET",
            "/test.txt",
            &[
                ("host", "examplebucket.s3.amazonaws.com"),
                ("range", "bytes=0-9"),
                ("x-amz-content-sha256", empty),
                ("x-amz-date", "20130524T000000Z"),
            ],
            empty,
            "20130524T000000Z",
        );
        assert_eq!(
            signed,
            "AWS4-HMAC-SHA256 Credential=EXAMPLE-KEY-ID/20130524/us-east-1/s3/aws4_request, \
             SignedHeaders=host;range;x-amz-content-sha256;x-amz-date, \
             Signature=f0e8bdb87c964420e857bd35b5d6ed310bd44f0170aba48dd91039c6036bdb41"
        );
    }

    /// The pointers a publish overwrites in place are kept a minute by a
    /// cache, and a content-addressed object for good; a PUT's `Cache-Control` is part
    /// of what its signature covers.
    #[test]
    fn a_put_says_how_long_a_cache_keeps_its_object() {
        const BRIEFLY: &str = "public, max-age=60, must-revalidate";
        let cache_control = |key| super::cache_control(key, POINTER_LIFETIME);
        assert_eq!(cache_control("release.json"), BRIEFLY);
        assert_eq!(cache_control("release.json.sig"), BRIEFLY);
        assert_eq!(cache_control("erae/checksums_sha256.txt"), BRIEFLY);
        assert_eq!(
            cache_control("periods/sepolia-addresses-00001-aa.index"),
            IMMUTABLE
        );
        let url = Url::parse("http://127.0.0.1:9/").expect("url");
        let mut bucket = sepolia(&url);
        bucket.pointer_lifetime = POINTER_LIFETIME;
        let request = bucket
            .request(reqwest::Method::PUT, "release.json", None)
            .expect("request")
            .build()
            .expect("built");
        assert_eq!(request.headers()["cache-control"], BRIEFLY);
        let authorization = request.headers()[reqwest::header::AUTHORIZATION]
            .to_str()
            .expect("authorization");
        assert!(
            authorization
                .contains("SignedHeaders=cache-control;host;x-amz-content-sha256;x-amz-date,"),
            "{authorization}"
        );
    }

    /// A locator file whose bytes are not the ones its published name carries
    /// is refused, so a locator that changed after a release named it does
    /// not go up under the old name.
    #[tokio::test]
    async fn a_locator_file_that_changed_after_its_name_is_refused() {
        let directory = tempfile::tempdir().expect("tempdir");
        let path = directory.path().join("00.loc");
        std::fs::write(&path, b"changed").expect("locator");
        let name = "locator/00000-00319/00-0123.loc";
        assert_eq!(locator_digest(name), Some("0123"));
        assert_eq!(locator_digest("locator/manifest-0123.json"), None);
        let changed = blake3::hash(b"changed").to_hex();
        assert!(
            ensure_digest(name, &path, blake3::hash(b"released").to_hex().as_str())
                .await
                .is_err()
        );
        assert!(ensure_digest(name, &path, changed.as_str()).await.is_ok());
    }

    /// What a [`bucket`] holds, by path, and the paths it was written in
    /// order.
    pub(in crate::process) type Objects = Arc<Mutex<BTreeMap<String, Vec<u8>>>>;
    pub(in crate::process) type Puts = Arc<Mutex<Vec<String>>>;

    /// An S3 bucket on loopback, at the URL it returns: it keeps what
    /// signed PUTs write, answers HEAD with sizes and GET with the bytes,
    /// and refuses a request not signed with the access key `key` for the
    /// region `auto`.
    pub(in crate::process) async fn bucket() -> (Url, Objects, Puts) {
        bucket_with_race(None).await
    }

    async fn bucket_with_race(race: Option<(&'static str, Vec<u8>)>) -> (Url, Objects, Puts) {
        observed_bucket(race, |_, _| {}).await
    }

    /// [`bucket`] that passes each write's path and bytes to `observe`, and
    /// at the first to `race`'s path holds its bytes already.
    pub(in crate::process) async fn observed_bucket(
        race: Option<(&'static str, Vec<u8>)>,
        observe: impl Fn(&str, &[u8]) + Clone + Send + Sync + 'static,
    ) -> (Url, Objects, Puts) {
        use axum::http::{HeaderMap, Method, StatusCode};

        let objects = Objects::default();
        let puts = Puts::default();
        let race = Arc::new(Mutex::new(race));
        let router = axum::Router::new().route(
            "/{*key}",
            axum::routing::any({
                let (objects, puts) = (objects.clone(), puts.clone());
                move |method: Method,
                      axum::extract::Path(key): axum::extract::Path<String>,
                      headers: HeaderMap,
                      body: axum::body::Bytes| {
                    let observe = observe.clone();
                    let (objects, puts, race) = (objects.clone(), puts.clone(), race.clone());
                    async move {
                        let signed = headers
                            .get("authorization")
                            .and_then(|value| value.to_str().ok())
                            .is_some_and(|value| {
                                value.starts_with("AWS4-HMAC-SHA256 Credential=key/")
                                    && value.contains("/auto/s3/aws4_request")
                            });
                        if !signed {
                            return (StatusCode::FORBIDDEN, HeaderMap::new(), Vec::new());
                        }
                        let mut objects = objects.lock().expect("objects");
                        let tag = |bytes: &[u8]| format!("\"{}\"", blake3::hash(bytes));
                        if method == Method::PUT {
                            let mut race = race.lock().expect("race");
                            if race.as_ref().is_some_and(|(path, _)| *path == key) {
                                objects.insert(key.clone(), race.take().expect("race").1);
                            }
                            let held = objects.get(&key).map(|bytes| tag(bytes));
                            if headers
                                .get("if-match")
                                .is_some_and(|value| value.to_str().ok() != held.as_deref())
                                || (headers.get("if-none-match").is_some_and(|v| v == "*")
                                    && held.is_some())
                            {
                                return (
                                    StatusCode::PRECONDITION_FAILED,
                                    HeaderMap::new(),
                                    Vec::new(),
                                );
                            }
                            observe(&key, &body);
                            objects.insert(key.clone(), body.to_vec());
                            puts.lock().expect("puts").push(key);
                            return (StatusCode::OK, HeaderMap::new(), Vec::new());
                        }
                        if method == Method::DELETE {
                            objects.remove(&key);
                            return (StatusCode::NO_CONTENT, HeaderMap::new(), Vec::new());
                        }
                        match objects.get(&key) {
                            Some(bytes) => {
                                let mut answer = HeaderMap::new();
                                answer.insert(
                                    axum::http::header::ETAG,
                                    tag(bytes).parse().expect("tag"),
                                );
                                answer
                                    .insert(axum::http::header::CONTENT_LENGTH, bytes.len().into());
                                (StatusCode::OK, answer, bytes.clone())
                            }
                            None => (StatusCode::NOT_FOUND, HeaderMap::new(), Vec::new()),
                        }
                    }
                }
            }),
        );
        // A pack of a test's few eras is past the 2 MB axum takes by default.
        let router = router.layer(axum::extract::DefaultBodyLimit::disable());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind");
        let endpoint = Url::parse(&format!(
            "http://{}/",
            listener.local_addr().expect("address")
        ))
        .expect("url");
        tokio::spawn(async move { axum::serve(listener, router).await });
        (endpoint, objects, puts)
    }

    /// A [`Bucket`] of `endpoint`'s bucket `leani-archive`, prefix
    /// `v1/ethereum-sepolia/`, as [`bucket`] takes it.
    pub(in crate::process) fn sepolia(endpoint: &Url) -> Bucket {
        let mut bucket = Bucket::new(
            &endpoint
                .join("leani-archive/v1/ethereum-sepolia")
                .expect("to"),
            "auto".to_owned(),
            "key".to_owned(),
            "secret".to_owned(),
        )
        .expect("bucket");
        bucket.pointer_lifetime = std::time::Duration::ZERO;
        bucket
    }

    /// A server on loopback that closes the first connection made to it
    /// without an answer, then answers every request as a bucket holding
    /// five bytes at each key does.
    async fn dropping_once() -> Url {
        use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind");
        let endpoint = Url::parse(&format!(
            "http://{}/",
            listener.local_addr().expect("address")
        ))
        .expect("url");
        tokio::spawn(async move {
            drop(listener.accept().await);
            while let Ok((mut stream, _)) = listener.accept().await {
                let mut request = [0; 4096];
                let read = stream.read(&mut request).await.unwrap_or(0);
                let body: &[u8] = if request[..read].starts_with(b"HEAD") {
                    b""
                } else {
                    b"bytes"
                };
                let head = b"HTTP/1.1 200 OK\r\ncontent-length: 5\r\nconnection: close\r\n\r\n";
                let _ = stream.write_all(&[head, body].concat()).await;
            }
        });
        endpoint
    }

    /// A bucket's front drops a connection now and then. A size lookup it
    /// dropped is asked again: failing it would end an upload of hours over
    /// one request.
    #[tokio::test]
    async fn a_size_lookup_the_bucket_drops_is_asked_again() {
        let endpoint = dropping_once().await;
        let size = sepolia(&endpoint).size("file").await.expect("size");
        assert_eq!(size, Some(5));
    }

    /// As a size lookup, a read the bucket dropped is asked again.
    #[tokio::test]
    async fn a_read_the_bucket_drops_is_asked_again() {
        let endpoint = dropping_once().await;
        let bytes = sepolia(&endpoint).get("file", 16).await.expect("read");
        assert_eq!(bytes.as_deref(), Some(&b"bytes"[..]));
    }

    /// An index the bucket holds that the release does not name goes, whole
    /// or in pieces, and the ledger forgets it, also when opened again; what
    /// the release names stays, and so does a file that is no index. The
    /// pieces a removal that stopped halfway left go too, whichever it
    /// had removed.
    #[tokio::test]
    async fn an_index_no_release_names_leaves_the_bucket() {
        let (endpoint, objects, _) = bucket().await;
        let directory = tempfile::tempdir().expect("tempdir");
        let bucket = sepolia(&endpoint);
        let prefix = "leani-archive/v1/ethereum-sepolia/";
        let [in_pieces, stopped, named, keys, period] = [
            "periods/sepolia-addresses-00001-aa.index",
            "periods/sepolia-addresses-00001-ee.index",
            "periods/sepolia-addresses-00002-bb.index",
            "periods/sepolia-keys-00032-00033-cc.index",
            "periods/sepolia-period-00000-00031-dd.erarb",
        ];
        let mut uploaded = Uploaded::open(directory.path(), &bucket).expect("ledger");
        for name in [in_pieces, stopped, named, keys, period] {
            uploaded.add(name.to_owned()).expect("add");
        }
        objects.lock().expect("objects").extend(
            [
                format!("{in_pieces}.0000"),
                format!("{in_pieces}.0001"),
                format!("{stopped}.0001"),
                format!("{stopped}.0002"),
                named.to_owned(),
                keys.to_owned(),
                period.to_owned(),
            ]
            .map(|key| (format!("{prefix}{key}"), b"bytes".to_vec())),
        );

        let release = BTreeSet::from([named.to_owned()]);
        remove_replaced(&bucket, &release, &BTreeSet::new(), &mut uploaded)
            .await
            .expect("remove");
        let left: Vec<String> = objects.lock().expect("objects").keys().cloned().collect();
        assert_eq!(left, [named, period].map(|key| format!("{prefix}{key}")));
        let held = BTreeSet::from([named.to_owned(), period.to_owned()]);
        assert_eq!(*uploaded.names(), held);
        let again = Uploaded::open(directory.path(), &bucket).expect("ledger");
        assert_eq!(*again.names(), held);
    }

    /// An index the release before the one being published names stays in
    /// the bucket, since a node still on that release reads it; one that
    /// neither names goes.
    #[tokio::test]
    async fn an_index_the_previous_release_names_stays_one_publish() {
        let (endpoint, objects, _) = bucket().await;
        let directory = tempfile::tempdir().expect("tempdir");
        let bucket = sepolia(&endpoint);
        let prefix = "leani-archive/v1/ethereum-sepolia/";
        let [previous, replaced] = [
            "periods/sepolia-addresses-00001-aa.index",
            "periods/sepolia-addresses-00002-bb.index",
        ];
        let mut uploaded = Uploaded::open(directory.path(), &bucket).expect("ledger");
        for name in [previous, replaced] {
            uploaded.add(name.to_owned()).expect("add");
        }
        objects
            .lock()
            .expect("objects")
            .extend([previous, replaced].map(|key| (format!("{prefix}{key}"), b"bytes".to_vec())));

        remove_replaced(
            &bucket,
            &BTreeSet::new(),
            &BTreeSet::from([previous.to_owned()]),
            &mut uploaded,
        )
        .await
        .expect("remove");
        let left: Vec<String> = objects.lock().expect("objects").keys().cloned().collect();
        assert_eq!(left, [format!("{prefix}{previous}")]);
        assert_eq!(*uploaded.names(), BTreeSet::from([previous.to_owned()]));
    }

    /// A run of the era being written that neither the release being
    /// published nor the one before names leaves the bucket, as a file of
    /// another root for an era they list does; files of eras before the
    /// release's first stay, and all stay while the previous release's
    /// corpus files are unknown.
    #[tokio::test]
    async fn a_run_no_release_names_leaves_the_bucket() {
        let (endpoint, objects, _) = bucket().await;
        let directory = tempfile::tempdir().expect("tempdir");
        let bucket = sepolia(&endpoint);
        let prefix = "leani-archive/v1/ethereum-sepolia/";
        let [before, era, shorter, sidecar, run, longer] = [
            "sepolia-00001-aa.erarb",
            "sepolia-00002-bb.erarb",
            "sepolia-00003-cc.erarb",
            "sepolia-00003-cc.erarbs",
            "sepolia-00003-dd.erarb",
            "sepolia-00003-ee.erarb",
        ];
        let all = [before, era, shorter, sidecar, run, longer];
        let mut uploaded = Uploaded::open(directory.path(), &bucket).expect("ledger");
        for name in all {
            uploaded.add(name.to_owned()).expect("add");
        }
        objects
            .lock()
            .expect("objects")
            .extend(all.map(|key| (format!("{prefix}{key}"), b"bytes".to_vec())));
        let left = || -> Vec<String> { objects.lock().expect("objects").keys().cloned().collect() };

        let named = BTreeSet::from([era.to_owned(), longer.to_owned()]);
        remove_replaced(&bucket, &named, &BTreeSet::new(), &mut uploaded)
            .await
            .expect("remove");
        assert_eq!(left().len(), all.len(), "the previous corpus is unknown");

        let previous = BTreeSet::from([era.to_owned(), run.to_owned()]);
        remove_replaced(&bucket, &named, &previous, &mut uploaded)
            .await
            .expect("remove");
        let kept = [before, era, run, longer];
        assert_eq!(left(), kept.map(|key| format!("{prefix}{key}")));
        assert_eq!(*uploaded.names(), kept.map(str::to_owned).into());
    }

    /// A locator file that neither the release being published nor the one
    /// before names leaves the bucket; all stay while the previous
    /// release's locator files are unknown.
    #[tokio::test]
    async fn a_locator_file_no_release_names_leaves_the_bucket() {
        let (endpoint, objects, _) = bucket().await;
        let directory = tempfile::tempdir().expect("tempdir");
        let bucket = sepolia(&endpoint);
        let prefix = "leani-archive/v1/ethereum-sepolia/";
        let all = [
            "locator/00003-00003/00-aa.loc",
            "locator/00003-00003/00-bb.loc",
            "locator/00003-00003/00-cc.loc",
            "locator/manifest-aa.json",
            "locator/manifest-cc.json",
            "logs/manifest-aa.json",
        ];
        let mut uploaded = Uploaded::open(directory.path(), &bucket).expect("ledger");
        for name in all {
            uploaded.add(name.to_owned()).expect("add");
        }
        objects
            .lock()
            .expect("objects")
            .extend(all.map(|key| (format!("{prefix}{key}"), b"bytes".to_vec())));
        let left = || -> Vec<String> { objects.lock().expect("objects").keys().cloned().collect() };

        let named = BTreeSet::from([all[2].to_owned(), all[4].to_owned()]);
        remove_replaced(&bucket, &named, &BTreeSet::new(), &mut uploaded)
            .await
            .expect("remove");
        assert_eq!(left().len(), all.len(), "the previous locator is unknown");

        let previous = BTreeSet::from([all[1].to_owned()]);
        remove_replaced(&bucket, &named, &previous, &mut uploaded)
            .await
            .expect("remove");
        let kept = [all[1], all[2], all[4], all[5]];
        assert_eq!(left(), kept.map(|key| format!("{prefix}{key}")));
        assert_eq!(*uploaded.names(), kept.map(str::to_owned).into());
    }

    /// A pack stays through the releases that name the packs which replaced
    /// it, for jobs that read an older one, and leaves the bucket with the
    /// first that names others.
    #[tokio::test]
    async fn a_replaced_pack_stays_until_the_packs_change_again() {
        let (endpoint, objects, _) = bucket().await;
        let directory = tempfile::tempdir().expect("tempdir");
        let bucket = sepolia(&endpoint);
        let prefix = "leani-archive/v1/ethereum-sepolia/";
        let mut uploaded = Uploaded::open(directory.path(), &bucket).expect("ledger");
        let files_of = |of: &str| {
            BTreeSet::from([
                format!("packs/packs-{of}.json"),
                format!("packs/sepolia-pack-00000-00003-{of}.pack"),
            ])
        };
        let left = || -> Vec<String> { objects.lock().expect("objects").keys().cloned().collect() };
        let mut previous = BTreeSet::new();
        // The second release's packs go on through two more of an open era.
        for (packs, kept) in [
            ("aa", vec!["aa"]),
            ("bb", vec!["aa", "bb"]),
            ("bb", vec!["aa", "bb"]),
            ("bb", vec!["aa", "bb"]),
            ("cc", vec!["bb", "cc"]),
        ] {
            let named = files_of(packs);
            for name in &named {
                uploaded.add(name.clone()).expect("add");
                let mut objects = objects.lock().expect("objects");
                objects.insert(format!("{prefix}{name}"), b"bytes".to_vec());
            }
            remove_replaced(&bucket, &named, &previous, &mut uploaded)
                .await
                .expect("remove");
            let kept: BTreeSet<String> = kept.into_iter().flat_map(files_of).collect();
            assert_eq!(*uploaded.names(), kept);
            let stored = kept.iter().map(|name| format!("{prefix}{name}"));
            assert_eq!(left(), stored.collect::<Vec<_>>());
            previous = named;
        }
    }

    /// A blocks file of a run that neither the release being published nor
    /// the one before lists leaves the bucket; an era's eraE file stays.
    #[tokio::test]
    async fn a_blocks_file_no_release_lists_leaves_the_bucket() {
        let (endpoint, objects, _) = bucket().await;
        let directory = tempfile::tempdir().expect("tempdir");
        let bucket = sepolia(&endpoint);
        let prefix = "leani-archive/v1/ethereum-sepolia/";
        let all = [
            "erae/open/sepolia-00008192-00008291-aaaaaaaa.erae",
            "erae/open/sepolia-00008192-00008391-bbbbbbbb.erae",
            "erae/open/sepolia-00008192-00008491-cccccccc.erae",
            "erae/sepolia-00000-dddddddd.erae",
        ];
        let mut uploaded = Uploaded::open(directory.path(), &bucket).expect("ledger");
        for name in all {
            uploaded.add(name.to_owned()).expect("add");
        }
        objects
            .lock()
            .expect("objects")
            .extend(all.map(|key| (format!("{prefix}{key}"), b"bytes".to_vec())));
        let release = |name: &str| leani_archive::Release {
            open_blocks: vec![leani_archive::BlocksFile {
                name: name.strip_prefix("erae/open/").expect("name").to_owned(),
                pieces: 0,
            }],
            ..serde_json::from_value(serde_json::json!({
                "format": leani_archive::RELEASE_FORMAT,
                "chain_id": 11_155_111,
                "genesis_hash": alloy_primitives::B256::ZERO,
                "sequence": 1,
                "created": 1,
                "head": { "block": 8_191, "hash": alloy_primitives::B256::ZERO },
                "corpus": {
                    "name": "manifest.json",
                    "bytes": 1,
                    "digest": alloy_primitives::B256::ZERO,
                },
            }))
            .expect("release")
        };
        let named = blocks_names(&release(all[2])).collect();
        let previous = blocks_names(&release(all[1])).collect();
        remove_replaced(&bucket, &named, &previous, &mut uploaded)
            .await
            .expect("remove");
        let kept = [all[1], all[2], all[3]];
        let left: Vec<String> = objects.lock().expect("objects").keys().cloned().collect();
        assert_eq!(left, kept.map(|key| format!("{prefix}{key}")));
        assert_eq!(*uploaded.names(), kept.map(str::to_owned).into());
    }

    /// A bucket's redirect is not followed: its requests carry the bucket's
    /// signature and its files, which go to the bucket's endpoint alone.
    #[tokio::test]
    async fn a_redirect_from_the_bucket_is_not_followed() {
        use axum::http::{StatusCode, header::LOCATION};

        let serve = async |router: axum::Router| {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
                .await
                .expect("bind");
            let url = format!("http://{}/", listener.local_addr().expect("address"));
            tokio::spawn(async move { axum::serve(listener, router).await });
            url
        };
        let hits = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let counted = hits.clone();
        let elsewhere = serve(axum::Router::new().fallback(move || {
            counted.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            async { StatusCode::OK }
        }))
        .await;
        let redirecting = serve(axum::Router::new().fallback(move || {
            let to = elsewhere.clone();
            async move { (StatusCode::TEMPORARY_REDIRECT, [(LOCATION, to)]) }
        }))
        .await;
        let bucket = sepolia(&redirecting.parse().expect("url"));
        assert!(bucket.size_once("key").await.is_err());
        assert_eq!(hits.load(std::sync::atomic::Ordering::Relaxed), 0);
    }

    /// A symbolic link under the directory is refused: an upload sends the
    /// directory's own files, not what a link reaches outside it.
    #[tokio::test]
    async fn a_symbolic_link_under_the_directory_is_refused() {
        let (endpoint, objects, _) = bucket().await;
        let directory = tempfile::tempdir().expect("tempdir");
        let out = directory.path().join("out");
        std::fs::create_dir_all(&out).expect("out");
        std::fs::write(directory.path().join("outside"), b"private").expect("outside");
        std::os::unix::fs::symlink(directory.path().join("outside"), out.join("linked"))
            .expect("link");
        assert!(upload(&sepolia(&endpoint), &out, None, 4).await.is_err());
        assert!(objects.lock().expect("objects").is_empty());
    }

    /// A release without its signature, or with one of other bytes as a
    /// release written again leaves it, is not uploaded: a release the
    /// bucket held would then be replaced by one no node can trust.
    #[tokio::test]
    async fn a_release_without_its_signature_uploads_nothing() {
        let (endpoint, objects, _) = bucket().await;
        let directory = tempfile::tempdir().expect("tempdir");
        let release = directory.path().join(leani_archive::RELEASE);
        let (bytes, line) = signed_release(1, 1);
        std::fs::write(&release, &bytes).expect("release");
        let refused = async || {
            put_release(&sepolia(&endpoint), directory.path(), false)
                .await
                .is_err()
                && objects.lock().expect("objects").is_empty()
        };
        assert!(refused().await);
        std::fs::write(
            directory.path().join(&release_names()[1]),
            format!("{line}\n"),
        )
        .expect("signature");
        std::fs::write(&release, signed_release(2, 1).0).expect("the release written again");
        assert!(refused().await);
        std::fs::write(&release, &bytes).expect("release");
        assert_eq!(
            put_release(&sepolia(&endpoint), directory.path(), false)
                .await
                .expect("uploaded")
                .0,
            2
        );
    }

    /// The release of `sequence` and `created` with the signature line its
    /// bytes take from the test signer.
    fn signed_release(sequence: u64, created: u64) -> (Vec<u8>, String) {
        let release = leani_archive::Release {
            format: leani_archive::RELEASE_FORMAT.to_owned(),
            chain_id: 11_155_111,
            genesis_hash: leani_chain::ChainRegistry::standard()
                .get("sepolia")
                .expect("chain")
                .genesis_hash,
            sequence,
            created,
            head: leani_archive::ReleaseHead {
                block: leani_archive::BLOCKS_PER_ERA - 1,
                hash: alloy_primitives::B256::ZERO,
            },
            corpus: leani_archive::ReleasePart {
                name: leani_archive::PartKind::Corpus.name(&alloy_primitives::B256::ZERO),
                bytes: 0,
                digest: alloy_primitives::B256::ZERO,
            },
            periods: None,
            logs: None,
            locator: None,
            packs: None,
            open: None,
            open_blocks: Vec::new(),
            provenance: BTreeMap::new(),
        };
        let bytes = serde_json::to_vec(&release).expect("release");
        let (_, line) = leani_archive::sign_manifest(&bytes, &[0x42; 32]).expect("signed");
        (bytes, line)
    }

    /// Writes the signed release `(bytes, line)` into `directory`.
    fn write_release(directory: &Path, (bytes, line): &(Vec<u8>, String)) {
        fs::write(directory.join(leani_archive::RELEASE), bytes).expect("release");
        fs::write(directory.join(&release_names()[1]), format!("{line}\n")).expect("signature");
    }

    #[test]
    fn a_new_sequence_cannot_replace_the_chain_or_its_finalized_head() {
        let (held, _) = signed_release(3, 1);
        let (next, _) = signed_release(4, 2);
        let mut release = leani_archive::Release::parse(&next).expect("next");
        let previous = leani_archive::Release::parse(&held).expect("held");
        let refused = |release: &leani_archive::Release| {
            check_sequence(&held, &serde_json::to_vec(release).expect("release")).is_err()
        };
        assert!(check_sequence(&held, &next).is_ok());
        release.chain_id = 1;
        assert!(refused(&release), "a different network");
        release.chain_id = previous.chain_id;
        release.genesis_hash = alloy_primitives::B256::repeat_byte(1);
        assert!(refused(&release), "a different genesis");
        release.genesis_hash = previous.genesis_hash;
        release.head.hash = alloy_primitives::B256::repeat_byte(2);
        assert!(refused(&release), "a conflicting finalized hash");
        let newer = leani_archive::Release {
            head: leani_archive::ReleaseHead {
                block: previous.head.block + leani_archive::BLOCKS_PER_ERA,
                ..previous.head
            },
            ..previous
        };
        assert!(
            check_sequence(&serde_json::to_vec(&newer).expect("held"), &next).is_err(),
            "a stale replay with a faster clock"
        );
    }

    #[tokio::test]
    async fn a_substituted_periods_manifest_cannot_authorize_pruning() {
        let (endpoint, objects, _) = bucket().await;
        let bucket = sepolia(&endpoint);
        let mut release = leani_archive::Release::parse(&signed_release(2, 1).0).expect("release");
        let manifest = serde_json::to_vec(&serde_json::json!({
            "format": leani_archive::PERIODS_FORMAT, "chain_id": release.chain_id,
            "sequence": 1, "files": []
        }))
        .expect("manifest");
        let digest = leani_retro_bal::digest(&manifest);
        let name = leani_archive::PartKind::Periods.name(&digest);
        let key = format!("leani-archive/v1/ethereum-sepolia/{name}");
        release.periods = Some(leani_archive::ReleasePart {
            name,
            digest,
            bytes: manifest.len() as u64,
        });
        let bytes = serde_json::to_vec(&release).expect("release");
        objects
            .lock()
            .expect("objects")
            .insert(key.clone(), manifest.clone());
        assert_eq!(
            named_indexes(&bucket, &bytes).await.expect("indexes"),
            Some(BTreeSet::new())
        );
        let changed = String::from_utf8(manifest)
            .expect("json")
            .replace("\"sequence\":1", "\"sequence\":2");
        objects
            .lock()
            .expect("objects")
            .insert(key, changed.into_bytes());
        assert!(
            named_indexes(&bucket, &bytes)
                .await
                .expect("indexes")
                .is_none()
        );
    }

    /// A release of the head the bucket's release has does not end its open
    /// era before the bucket's, whatever the corpus directory holds of it.
    #[tokio::test]
    async fn an_open_era_shorter_than_the_buckets_is_refused() {
        use alloy_primitives::B256;
        use leani_archive::BLOCKS_PER_ERA;

        let (endpoint, objects, _) = bucket().await;
        let bucket = sepolia(&endpoint);
        let directory = tempfile::tempdir().expect("tempdir");
        let open = |last: u64| {
            let (root, side) = (B256::repeat_byte(4), B256::repeat_byte(5));
            let bytes = serde_json::to_vec(&serde_json::json!({
                "format": leani_retro_bal::FORMAT,
                "chain_id": 11_155_111,
                "owners": [],
                "contracts": [],
                "files": [{
                    "name": leani_retro_bal::rooted_name("sepolia-00001", &root, "erarb"),
                    "first_block": BLOCKS_PER_ERA,
                    "last_block": last,
                    "last_hash": B256::repeat_byte(6),
                    "bytes": 1,
                    "root": root,
                    "content_root": B256::repeat_byte(7),
                    "sidecar": {
                        "name": leani_retro_bal::rooted_name("sepolia-00001", &side, "erarbs"),
                        "bytes": 1,
                        "root": side,
                    },
                }],
            }))
            .expect("json");
            let digest = leani_retro_bal::digest(&bytes);
            let part = leani_archive::ReleasePart {
                name: leani_archive::PartKind::Open.name(&digest),
                bytes: bytes.len() as u64,
                digest,
            };
            (part, bytes)
        };
        let release = |sequence: u64, part: Option<&leani_archive::ReleasePart>| {
            let mut release =
                leani_archive::Release::parse(&signed_release(sequence, 1).0).expect("release");
            release.open = part.cloned();
            serde_json::to_vec(&release).expect("release")
        };
        let (held, manifest) = open(BLOCKS_PER_ERA + 99);
        objects.lock().expect("objects").insert(
            format!("leani-archive/v1/ethereum-sepolia/{}", held.name),
            manifest,
        );
        let held = release(2, Some(&held));
        for (last, passes) in [(98, false), (99, true), (100, true)] {
            let (part, manifest) = open(BLOCKS_PER_ERA + last);
            fs::write(directory.path().join(&part.name), manifest).expect("manifest");
            let checked =
                check_open(&bucket, directory.path(), &held, &release(3, Some(&part))).await;
            assert_eq!(checked.is_ok(), passes, "an open era to block {last}");
        }
        assert!(
            check_open(&bucket, directory.path(), &held, &release(3, None))
                .await
                .is_err(),
            "no open era"
        );
    }

    /// A release without a periods part still names its locator's files, so
    /// the files it replaces can leave the bucket.
    #[tokio::test]
    async fn a_release_without_periods_names_its_locator_files() {
        let (endpoint, objects, _) = bucket().await;
        let bucket = sepolia(&endpoint);
        let directory = tempfile::tempdir().expect("tempdir");
        let locator = leani_archive::Locator::open(directory.path());
        let mut adding = locator.adding(1 << 20).expect("adding");
        adding
            .add(&[(3, alloy_primitives::B256::repeat_byte(1), Vec::new())])
            .expect("add");
        adding.finish().expect("finish");
        let manifest = serde_json::to_vec(&locator.manifest().expect("manifest")).expect("json");
        let digest = leani_retro_bal::digest(&manifest);
        let name = leani_archive::PartKind::Locator.name(&digest);
        objects.lock().expect("objects").insert(
            format!("leani-archive/v1/ethereum-sepolia/{name}"),
            manifest.clone(),
        );
        let mut release = leani_archive::Release::parse(&signed_release(2, 1).0).expect("release");
        assert!(release.periods.is_none());
        release.locator = Some(leani_archive::ReleasePart {
            name: name.clone(),
            digest,
            bytes: manifest.len() as u64,
        });
        let names = named_indexes(&bucket, &serde_json::to_vec(&release).expect("release"))
            .await
            .expect("names")
            .expect("known");
        assert!(names.contains(&name), "{names:?}");
        assert!(
            names
                .iter()
                .any(|listed| listed.starts_with("locator/") && *listed != name),
            "{names:?}"
        );
    }

    #[tokio::test]
    async fn a_publisher_with_a_receipt_refuses_a_lost_or_rolled_back_head() {
        let (endpoint, objects, puts) = bucket().await;
        let bucket = sepolia(&endpoint);
        let dir = tempfile::tempdir().expect("directory");
        write_release(dir.path(), &signed_release(4, 1));
        put_release(&bucket, dir.path(), true)
            .await
            .expect("publish");
        puts.lock().expect("puts").clear();
        let key = "leani-archive/v1/ethereum-sepolia/release.json";
        objects.lock().expect("objects").remove(key);
        write_release(dir.path(), &signed_release(5, 1));
        assert!(put_release(&bucket, dir.path(), true).await.is_err());
        objects
            .lock()
            .expect("objects")
            .insert(key.into(), signed_release(3, 1).0);
        assert!(put_release(&bucket, dir.path(), true).await.is_err());
        assert!(puts.lock().expect("puts").is_empty());
    }

    #[tokio::test]
    async fn a_follower_cannot_skip_past_another_writers_release() {
        let (endpoint, objects, puts) = bucket().await;
        let bucket = sepolia(&endpoint);
        let dir = tempfile::tempdir().expect("directory");
        write_release(dir.path(), &signed_release(4, 1));
        put_release(&bucket, dir.path(), true).await.expect("first");
        puts.lock().expect("puts").clear();
        let other = signed_release(5, 1);
        let key = "leani-archive/v1/ethereum-sepolia/release.json";
        objects.lock().expect("objects").extend([
            (key.to_owned(), other.0.clone()),
            (format!("{key}.sig"), other.1.into_bytes()),
        ]);
        write_release(dir.path(), &signed_release(6, 1));
        assert!(put_release(&bucket, dir.path(), true).await.is_err());
        assert!(puts.lock().expect("puts").is_empty());
        assert_eq!(objects.lock().expect("objects")[key], other.0);
    }

    #[tokio::test]
    async fn another_writer_cannot_remove_a_pending_signature_even_at_the_old_head() {
        let key = "leani-archive/v1/ethereum-sepolia/release.json";
        let previous = signed_release(4, 1);
        let pending = signed_release(5, 1);
        let overlap = format!("{}\n{}\n", pending.1, previous.1).into_bytes();
        for local in [&previous, &signed_release(6, 1)] {
            let (endpoint, objects, puts) = bucket().await;
            let dir = tempfile::tempdir().expect("directory");
            write_release(dir.path(), local);
            objects.lock().expect("objects").extend([
                (key.to_owned(), previous.0.clone()),
                (format!("{key}.sig"), overlap.clone()),
            ]);
            assert!(
                put_release(&sepolia(&endpoint), dir.path(), true)
                    .await
                    .is_err()
            );
            assert!(puts.lock().expect("puts").is_empty());
            assert_eq!(
                objects.lock().expect("objects")[&format!("{key}.sig")],
                overlap
            );
        }
    }

    fn replacement() -> (Vec<u8>, String, leani_archive::Trust) {
        let (head, _) = signed_release(4, 1);
        let (address, new) = leani_archive::sign_manifest(&head, &[0x43; 32]).expect("new");
        let trust = leani_archive::Trust {
            signers: vec![address],
            threshold: 1,
        };
        (head, new, trust)
    }

    #[tokio::test]
    async fn a_lost_writer_can_be_replaced_without_republishing_the_head() {
        let key = "leani-archive/v1/ethereum-sepolia/release.json";
        let (endpoint, objects, puts) = bucket().await;
        let dir = tempfile::tempdir().expect("directory");
        let (head, new, trust) = replacement();
        let (_, old) = leani_archive::sign_manifest(&head, &[0x42; 32]).expect("old");
        let pending = signed_release(5, 1).1;
        let previous = dir.path().join("observed.sig");
        let overlap = format!("{old}\n{pending}\n").into_bytes();
        fs::write(&previous, &overlap).expect("save");
        objects.lock().expect("objects").extend([
            (key.to_owned(), head.clone()),
            (format!("{key}.sig"), overlap),
        ]);
        write_release(dir.path(), &(head.clone(), new.clone()));
        let bucket = sepolia(&endpoint);
        assert!(put_release(&bucket, dir.path(), false).await.is_err());
        assert!(puts.lock().expect("puts").is_empty());
        repair_signatures(&bucket, dir.path(), &previous, &trust, "sepolia")
            .await
            .expect("repair");
        let objects = objects.lock().expect("objects");
        assert_eq!(objects[key], head);
        assert_eq!(
            objects[&format!("{key}.sig")],
            format!("{new}\n").as_bytes()
        );
        assert_eq!(*puts.lock().expect("puts"), [format!("{key}.sig")]);
        assert!(!dir.path().join(RECEIPT).exists());
        assert!(!dir.path().join(PENDING).exists());
    }

    #[tokio::test]
    async fn a_signature_repair_refuses_stale_evidence_or_an_untrusted_replacement() {
        let key = "leani-archive/v1/ethereum-sepolia/release.json";
        let signature = "leani-archive/v1/ethereum-sepolia/release.json.sig";
        let (endpoint, objects, puts) =
            bucket_with_race(Some((signature, b"other".to_vec()))).await;
        let bucket = sepolia(&endpoint);
        let dir = tempfile::tempdir().expect("directory");
        let (head, new, trust) = replacement();
        let previous = dir.path().join("observed.sig");
        write_release(dir.path(), &(head.clone(), new.clone()));
        fs::write(&previous, b"old").expect("save");
        objects.lock().expect("objects").extend([
            (key.to_owned(), signed_release(3, 1).0),
            (signature.to_owned(), b"old".to_vec()),
        ]);
        let repair = || repair_signatures(&bucket, dir.path(), &previous, &trust, "sepolia");
        assert!(repair().await.is_err());
        objects
            .lock()
            .expect("objects")
            .insert(key.to_owned(), head.clone());
        fs::write(&previous, b"stale").expect("stale");
        assert!(repair().await.is_err());
        fs::write(&previous, b"old").expect("save");
        assert!(
            repair_signatures(&bucket, dir.path(), &previous, &trust, "mainnet")
                .await
                .is_err()
        );
        let (_, other) = leani_archive::sign_manifest(&head, &[0x42; 32]).expect("old");
        write_release(dir.path(), &(head.clone(), other.clone()));
        assert!(repair().await.is_err());
        write_release(dir.path(), &(head.clone(), format!("{new}\n{other}")));
        assert!(repair().await.is_err());
        write_release(dir.path(), &(head.clone(), new));
        assert_eq!(objects.lock().expect("objects")[signature], b"old");
        assert!(repair().await.is_err());
        assert_eq!(objects.lock().expect("objects")[signature], b"other");
        assert_eq!(objects.lock().expect("objects")[key], head);
        assert!(puts.lock().expect("puts").is_empty());
    }

    #[tokio::test]
    async fn every_head_is_signed_before_readers_can_request_it() {
        let key = "leani-archive/v1/ethereum-sepolia/release.json";
        for missing in [false, true] {
            let (endpoint, objects, puts) = bucket().await;
            let dir = tempfile::tempdir().expect("directory");
            if missing {
                objects
                    .lock()
                    .expect("objects")
                    .insert(key.into(), signed_release(3, 1).0);
            }
            write_release(dir.path(), &signed_release(4, 1));
            put_release(&sepolia(&endpoint), dir.path(), true)
                .await
                .expect("publish");
            assert_eq!(
                *puts.lock().expect("puts"),
                [format!("{key}.sig"), key.to_owned()]
            );
        }
    }

    #[tokio::test]
    async fn a_follower_finishes_an_interrupted_signature_overlap_on_either_side_of_the_switch() {
        let key = "leani-archive/v1/ethereum-sepolia/release.json";
        let previous = signed_release(4, 1);
        let next = signed_release(5, 1);
        let overlap = format!("{}\n{}\n", next.1, previous.1).into_bytes();
        for held in [&previous, &next] {
            let (endpoint, objects, puts) = bucket().await;
            let dir = tempfile::tempdir().expect("directory");
            fs::write(dir.path().join(".uploaded-release.json"), &previous.0).expect("receipt");
            write_release(dir.path(), &next);
            objects.lock().expect("objects").extend([
                (key.to_owned(), held.0.clone()),
                (format!("{key}.sig"), overlap.clone()),
            ]);
            put_release(&sepolia(&endpoint), dir.path(), true)
                .await
                .expect("resume");
            let writes = puts.lock().expect("puts");
            let signature = format!("{key}.sig");
            assert_eq!(writes.iter().filter(|name| **name == signature).count(), 1);
            assert_eq!(
                writes.iter().filter(|name| **name == key).count(),
                usize::from(held == &previous)
            );
            assert_eq!(objects.lock().expect("objects")[key], next.0);
            assert_eq!(
                objects.lock().expect("objects")[&format!("{key}.sig")],
                format!("{}\n", next.1).as_bytes()
            );
            assert_eq!(
                fs::read(dir.path().join(".uploaded-release.json")).expect("receipt"),
                next.0
            );
        }
    }

    /// Interrupt a real switch between two PUTs, leaving the archive and
    /// bucket exactly as the next invocation will find them.
    async fn interrupt_switch(dir: &Path, follow: bool, switched: bool) -> (Bucket, Objects, Puts) {
        let key = "leani-archive/v1/ethereum-sepolia/release.json";
        let arrived = Arc::new(tokio::sync::Notify::new());
        let notify = Arc::clone(&arrived);
        let (endpoint, objects, puts) = observed_bucket(None, move |name, _| {
            if (name == key) == switched {
                notify.notify_one();
            }
        })
        .await;
        let mut bucket = sepolia(&endpoint);
        bucket.pointer_lifetime = std::time::Duration::from_millis(100);
        let previous = signed_release(4, 1);
        objects.lock().expect("objects").extend([
            (key.to_owned(), previous.0),
            (format!("{key}.sig"), previous.1.into_bytes()),
        ]);
        write_release(dir, &signed_release(5, 1));
        tokio::select! {
            biased;
            () = arrived.notified() => {}
            result = put_release(&bucket, dir, follow) => panic!("no interruption: {result:?}"),
            () = tokio::time::sleep(std::time::Duration::from_secs(5)) => panic!("switch timed out"),
        }
        let expected = signed_release(if switched { 5 } else { 4 }, 1);
        assert_eq!(objects.lock().expect("objects")[key], expected.0);
        puts.lock().expect("puts").clear();
        (sepolia(&endpoint), objects, puts)
    }

    #[tokio::test]
    async fn an_interrupted_first_switch_needs_no_previous_receipt_to_finish() {
        let key = "leani-archive/v1/ethereum-sepolia/release.json";
        for follow in [false, true] {
            let dir = tempfile::tempdir().expect("directory");
            let (bucket, objects, _) = interrupt_switch(dir.path(), follow, true).await;
            put_release(&bucket, dir.path(), follow)
                .await
                .expect("finish");
            let next = signed_release(5, 1);
            let held = objects.lock().expect("objects");
            assert_eq!(held[key], next.0);
            assert_eq!(
                held[&format!("{key}.sig")],
                format!("{}\n", next.1).as_bytes()
            );
        }
    }

    #[tokio::test]
    async fn a_key_change_or_lost_sidecar_cannot_discard_a_pending_head() {
        use std::os::unix::fs::PermissionsExt as _;
        let key = "leani-archive/v1/ethereum-sepolia/release.json";
        for (switched, lost) in [(false, false), (true, false), (true, true)] {
            let dir = tempfile::tempdir().expect("directory");
            let path = dir.path();
            let receipt = path.join(RECEIPT);
            fs::write(&receipt, signed_release(4, 1).0).expect("receipt");
            let (bucket, objects, _) = interrupt_switch(path, true, switched).await;
            if lost {
                objects
                    .lock()
                    .expect("objects")
                    .remove(&format!("{key}.sig"));
            }
            let private = path.join("signing.key");
            fs::write(&private, alloy_primitives::hex::encode([9; 32])).expect("rotate");
            fs::set_permissions(&private, fs::Permissions::from_mode(0o600)).expect("mode");
            finish_switch(&bucket, path, &private)
                .await
                .expect("resume");
            let next = signed_release(5, 1);
            assert_eq!(fs::read(&receipt).expect("receipt"), next.0);
            let held = objects.lock().expect("objects");
            assert_eq!(held[key], next.0);
            let signatures = std::str::from_utf8(&held[&format!("{key}.sig")]).expect("utf-8");
            let (new, _) = leani_archive::sign_manifest(&next.0, &[9; 32]).expect("signer");
            assert!(leani_archive::manifest_signers(&next.0, signatures).contains(&new));
        }
    }

    #[tokio::test]
    async fn a_pending_switch_must_resume_with_its_original_receipt_policy() {
        for follow in [true, false] {
            let dir = tempfile::tempdir().expect("directory");
            let (bucket, _, puts) = interrupt_switch(dir.path(), follow, true).await;
            assert!(put_release(&bucket, dir.path(), !follow).await.is_err());
            assert!(puts.lock().expect("puts").is_empty());
            assert!(dir.path().join(PENDING).exists());
            put_release(&bucket, dir.path(), follow)
                .await
                .expect("resume");
            assert_eq!(dir.path().join(RECEIPT).exists(), follow);
        }
    }

    #[tokio::test]
    async fn a_pending_switch_finishes_even_when_the_next_export_fails() {
        use super::super::generate::{Publish, Run};
        use std::os::unix::fs::PermissionsExt as _;
        for switched in [false, true] {
            let dir = tempfile::tempdir().expect("directory");
            let path = dir.path();
            let receipt = path.join(RECEIPT);
            fs::write(&receipt, signed_release(4, 1).0).expect("receipt");
            let (bucket, objects, puts) = interrupt_switch(path, true, switched).await;
            let key_file = path.join("signing.key");
            fs::write(&key_file, alloy_primitives::hex::encode([0x42; 32])).expect("key");
            fs::set_permissions(&key_file, fs::Permissions::from_mode(0o600)).expect("mode");
            let config = path.join("bad.toml");
            fs::write(&config, b"[").expect("invalid config");
            let registry = leani_chain::ChainRegistry::standard();
            let mut run = Run {
                dir: path.to_owned(),
                state: path.join("state"),
                to_block: None,
                endpoint: None,
                exports: Some(path.join("mirror")),
                config,
                chain: registry.get("mainnet").expect("mainnet"),
                publish: Some(Publish {
                    bucket,
                    key_file,
                    long_runs: Vec::new(),
                }),
                packing: tokio::sync::Mutex::default(),
            };
            assert!(run.pass().await.is_err());
            assert!(puts.lock().expect("puts").is_empty());
            run.chain = registry.get("sepolia").expect("sepolia");
            let error = run.pass().await.expect_err("bad export configuration");
            let next = signed_release(5, 1);
            assert_eq!(fs::read(&receipt).expect("receipt"), next.0);
            assert!(!path.join(PENDING).exists());
            assert!(error.to_string().contains("load configuration"));
            let key = "leani-archive/v1/ethereum-sepolia/release.json";
            let held = objects.lock().expect("objects");
            assert_eq!(held[key], next.0);
            assert_eq!(
                held[&format!("{key}.sig")],
                format!("{}\n", next.1).as_bytes()
            );
        }
    }

    #[tokio::test]
    async fn another_candidate_cannot_claim_an_interrupted_switch() {
        let dir = tempfile::tempdir().expect("directory");
        let (bucket, _, puts) = interrupt_switch(dir.path(), true, false).await;
        write_release(dir.path(), &signed_release(6, 1));
        assert!(put_release(&bucket, dir.path(), true).await.is_err());
        assert!(puts.lock().expect("puts").is_empty());
        write_release(dir.path(), &signed_release(5, 1));
        let (other, _, writes) = bucket_with_race(None).await;
        assert!(
            put_release(&sepolia(&other), dir.path(), true)
                .await
                .is_err()
        );
        assert!(writes.lock().expect("puts").is_empty());
    }

    #[tokio::test]
    async fn a_conditional_retry_recognizes_the_exact_bytes_already_written() {
        let key = "leani-archive/v1/ethereum-sepolia/release.json.sig";
        let release = signed_release(4, 1);
        let sent = format!("{}\n", release.1).into_bytes();
        let (endpoint, objects, puts) = bucket_with_race(Some((key, sent.clone()))).await;
        let dir = tempfile::tempdir().expect("directory");
        write_release(dir.path(), &release);
        put_release(&sepolia(&endpoint), dir.path(), true)
            .await
            .expect("retry after lost acknowledgement");
        assert_eq!(objects.lock().expect("objects")[key], sent);
        assert_eq!(
            puts.lock().expect("puts").as_slice(),
            [key.trim_end_matches(".sig")]
        );
        assert_eq!(
            fs::read(dir.path().join(".uploaded-release.json")).expect("receipt"),
            release.0
        );
    }

    #[tokio::test]
    async fn both_cache_windows_leave_readers_a_valid_signature() {
        use std::time::{Duration, Instant};

        let key = "leani-archive/v1/ethereum-sepolia/release.json";
        let signature = format!("{key}.sig");
        let (tx, rx) = std::sync::mpsc::sync_channel(3);
        let (endpoint, objects, _) = observed_bucket(None, move |name, bytes| {
            tx.try_send((Instant::now(), name.to_owned(), bytes.to_vec()))
                .expect("three writes");
        })
        .await;
        let mut bucket = sepolia(&endpoint);
        bucket.pointer_lifetime = Duration::from_secs(1);
        let previous = signed_release(4, 1);
        let next = signed_release(5, 1);
        let dir = tempfile::tempdir().expect("directory");
        objects.lock().expect("objects").extend([
            (key.to_owned(), previous.0.clone()),
            (signature.clone(), previous.1.into_bytes()),
        ]);
        write_release(dir.path(), &next);
        put_release(&bucket, dir.path(), true)
            .await
            .expect("switch");
        let (start, name, both) = rx.try_recv().expect("overlap");
        assert_eq!(name, signature);
        let lines = std::str::from_utf8(&both).expect("signature lines");
        for head in [&previous.0, &next.0] {
            assert_eq!(leani_archive::manifest_signers(head, lines).len(), 1);
        }
        let (switch, name, head) = rx.try_recv().expect("head");
        assert_eq!(name, key);
        assert_eq!(head, next.0);
        assert!(switch.duration_since(start) >= bucket.pointer_lifetime);
        let (end, name, single) = rx.try_recv().expect("trim");
        assert_eq!(name, signature);
        assert_eq!(single, format!("{}\n", next.1).as_bytes());
        assert!(end.duration_since(switch) >= bucket.pointer_lifetime);
    }

    #[tokio::test]
    async fn a_signature_changed_by_a_cosigner_survives_a_stale_upload() {
        let key = "leani-archive/v1/ethereum-sepolia/release.json";
        let signature = "leani-archive/v1/ethereum-sepolia/release.json.sig";
        let local = signed_release(4, 1);
        let other = leani_archive::sign_manifest(&local.0, &[9; 32])
            .expect("sign")
            .1
            .into_bytes();
        let (endpoint, objects, puts) = bucket_with_race(Some((signature, other.clone()))).await;
        let dir = tempfile::tempdir().expect("directory");
        objects
            .lock()
            .expect("objects")
            .insert(key.into(), local.0.clone());
        write_release(dir.path(), &local);
        assert!(
            put_release(&sepolia(&endpoint), dir.path(), true)
                .await
                .is_err()
        );
        assert_eq!(objects.lock().expect("objects")[signature], other);
        assert!(puts.lock().expect("puts").is_empty());
    }

    #[tokio::test]
    async fn a_bad_remote_pointer_cannot_be_overwritten_implicitly() {
        let (endpoint, objects, puts) = bucket().await;
        let dir = tempfile::tempdir().expect("directory");
        let key = "leani-archive/v1/ethereum-sepolia/release.json";
        objects
            .lock()
            .expect("objects")
            .insert(key.into(), b"{".to_vec());
        write_release(dir.path(), &signed_release(4, 1));
        assert!(
            put_release(&sepolia(&endpoint), dir.path(), false)
                .await
                .is_err()
        );
        assert!(puts.lock().expect("puts").is_empty());
        assert_eq!(objects.lock().expect("objects")[key], b"{");
    }

    #[tokio::test]
    async fn a_signed_release_must_fit_the_reader_and_parse_before_upload() {
        let (endpoint, objects, _) = bucket().await;
        let dir = tempfile::tempdir().expect("directory");
        let (release, line) = signed_release(4, 1);
        let too_long = format!("{line}\n").repeat(leani_archive::SIGNATURE_LIMIT / line.len() + 1);
        write_release(dir.path(), &(release, too_long));
        assert!(
            put_release(&sepolia(&endpoint), dir.path(), false)
                .await
                .is_err()
        );
        for bytes in [b"{}".to_vec(), vec![b' '; leani_archive::RELEASE_LIMIT + 1]] {
            let (_, signature) = leani_archive::sign_manifest(&bytes, &[7; 32]).expect("sign");
            write_release(dir.path(), &(bytes, signature));
            assert!(
                put_release(&sepolia(&endpoint), dir.path(), false)
                    .await
                    .is_err()
            );
        }
        assert!(objects.lock().expect("objects").is_empty());
    }

    #[tokio::test]
    async fn replacing_a_release_keeps_both_heads_verifiable_across_the_two_writes() {
        let key = "leani-archive/v1/ethereum-sepolia/release.json";
        let signature = "leani-archive/v1/ethereum-sepolia/release.json.sig";
        let (endpoint, objects, puts) = bucket_with_race(Some((key, signed_release(6, 1).0))).await;
        let dir = tempfile::tempdir().expect("directory");
        let bucket = sepolia(&endpoint);
        let previous = signed_release(4, 1);
        let next = signed_release(5, 1);
        objects
            .lock()
            .expect("objects")
            .insert(key.into(), previous.0.clone());
        objects
            .lock()
            .expect("objects")
            .insert(signature.into(), previous.1.as_bytes().to_vec());
        write_release(dir.path(), &next);
        assert!(put_release(&bucket, dir.path(), false).await.is_err());
        assert_eq!(puts.lock().expect("puts").as_slice(), [signature]);
        let held = objects.lock().expect("objects");
        let lines = std::str::from_utf8(&held[signature]).expect("lines");
        for release in [previous, next] {
            assert_eq!(leani_archive::manifest_signers(&release.0, lines).len(), 1);
        }
    }

    #[tokio::test]
    async fn a_publisher_that_lost_the_race_cannot_roll_back_the_bucket() {
        let key = "leani-archive/v1/ethereum-sepolia/release.json";
        for existing in [false, true] {
            let winner = signed_release(5, 1);
            let (endpoint, objects, _) = bucket_with_race(Some((key, winner.0.clone()))).await;
            if existing {
                objects
                    .lock()
                    .expect("objects")
                    .insert(key.into(), signed_release(3, 1).0);
            }
            let dir = tempfile::tempdir().expect("directory");
            write_release(dir.path(), &signed_release(4, 1));
            assert!(
                put_release(&sepolia(&endpoint), dir.path(), false)
                    .await
                    .is_err()
            );
            assert_eq!(objects.lock().expect("objects")[key], winner.0);
        }
    }

    /// A release the bucket holds of a greater sequence, or of the same one
    /// with other bytes, is not replaced: nodes read a sequence once and
    /// refuse another of it, so an older release would break them. A release
    /// of a lesser sequence replaces it.
    #[tokio::test]
    async fn a_release_the_bucket_holds_newer_or_as_new_is_not_replaced() {
        let (endpoint, objects, _) = bucket().await;
        let directory = tempfile::tempdir().expect("tempdir");
        let key = format!(
            "leani-archive/v1/ethereum-sepolia/{}",
            leani_archive::RELEASE
        );
        let refused = async |held: (Vec<u8>, String)| {
            objects
                .lock()
                .expect("objects")
                .insert(key.clone(), held.0.clone());
            put_release(&sepolia(&endpoint), directory.path(), false)
                .await
                .is_err()
                && objects.lock().expect("objects")[&key] == held.0
        };

        write_release(directory.path(), &signed_release(4, 1));
        assert!(refused(signed_release(5, 1)).await);
        assert!(refused(signed_release(4, 2)).await);

        let local = signed_release(4, 1);
        write_release(directory.path(), &local);
        objects
            .lock()
            .expect("objects")
            .insert(key.clone(), signed_release(3, 1).0);
        put_release(&sepolia(&endpoint), directory.path(), false)
            .await
            .expect("uploaded");
        assert_eq!(objects.lock().expect("objects")[&key], local.0);
    }

    /// The eraE files an export folder holds go up under `erae/` before the
    /// bucket's catalog, which then lists what it listed before and them. An
    /// era the folder lists without its file, as an export seeds its first,
    /// stays out, and one the bucket lists is not sent again.
    #[tokio::test]
    async fn erae_files_go_up_before_the_catalog_that_lists_them() {
        let (endpoint, objects, puts) = bucket().await;
        let folder = tempfile::tempdir().expect("tempdir");
        let file = |era: u64, bytes: &[u8]| {
            let name = format!("sepolia-{era:05}-0000000{era}.erae");
            std::fs::write(folder.path().join(&name), bytes).expect("era");
            format!("{}  {name}\n", hex::encode(Sha256::digest(bytes)))
        };
        let seed = format!("{}  sepolia-00001-00000001.erae\n", hex::encode([1; 32]));
        let (held, new) = (file(2, b"two"), file(3, b"three"));
        std::fs::write(
            folder.path().join("checksums_sha256.txt"),
            format!("{seed}{held}{new}"),
        )
        .expect("catalog");
        let prefix = "leani-archive/v1/ethereum-sepolia/erae/";
        objects.lock().expect("objects").extend([
            (
                format!("{prefix}checksums_sha256.txt"),
                held.clone().into_bytes(),
            ),
            (
                format!("{prefix}sepolia-00002-00000002.erae"),
                b"two".to_vec(),
            ),
        ]);

        let went_up = upload_erae(&sepolia(&endpoint), folder.path(), "sepolia", 1 << 20, 4)
            .await
            .expect("upload");

        assert_eq!(went_up, 1);
        assert_eq!(
            *puts.lock().expect("puts"),
            [
                format!("{prefix}sepolia-00003-00000003.erae"),
                format!("{prefix}checksums_sha256.txt")
            ],
            "the catalog after the file it lists"
        );
        assert_eq!(
            objects.lock().expect("objects")[&format!("{prefix}checksums_sha256.txt")],
            format!("{held}{new}").into_bytes()
        );
    }

    #[tokio::test]
    async fn an_erae_export_cannot_overwrite_a_concurrently_extended_catalog() {
        let key = "leani-archive/v1/ethereum-sepolia/erae/checksums_sha256.txt";
        let newer = format!("{}  sepolia-00002-00000002.erae\n", hex::encode([1; 32])).into_bytes();
        let (endpoint, objects, _) = bucket_with_race(Some((key, newer.clone()))).await;
        let folder = tempfile::tempdir().expect("folder");
        let name = "sepolia-00001-00000001.erae";
        fs::write(folder.path().join(name), b"one").expect("era");
        fs::write(
            folder.path().join(leani_source_erae::CATALOG_FILE),
            format!("{}  {name}\n", hex::encode(Sha256::digest(b"one"))),
        )
        .expect("catalog");
        assert!(
            upload_erae(&sepolia(&endpoint), folder.path(), "sepolia", 1 << 20, 4)
                .await
                .is_err()
        );
        assert_eq!(objects.lock().expect("objects")[key], newer);
    }

    /// An eraE file above the piece size goes up as its pieces, `<file>.0000`
    /// on, each listed with its own SHA-256 as the reader takes an object in
    /// pieces: a CDN caches no object above 512 MB.
    #[tokio::test]
    async fn an_erae_file_above_the_piece_size_goes_up_in_pieces() {
        let (endpoint, objects, puts) = bucket().await;
        let folder = tempfile::tempdir().expect("tempdir");
        let name = "sepolia-00002-00000002.erae";
        std::fs::write(folder.path().join(name), b"0123456789").expect("era");
        std::fs::write(
            folder.path().join("checksums_sha256.txt"),
            format!("{}  {name}\n", hex::encode(Sha256::digest(b"0123456789"))),
        )
        .expect("catalog");

        let went_up = upload_erae(&sepolia(&endpoint), folder.path(), "sepolia", 4, 4)
            .await
            .expect("upload");

        let prefix = "leani-archive/v1/ethereum-sepolia/erae/";
        assert_eq!(went_up, 1);
        assert_eq!(
            *puts.lock().expect("puts"),
            [
                format!("{prefix}{name}.0000"),
                format!("{prefix}{name}.0001"),
                format!("{prefix}{name}.0002"),
                format!("{prefix}checksums_sha256.txt"),
            ]
        );
        let objects = objects.lock().expect("objects");
        assert_eq!(objects[&format!("{prefix}{name}.0002")], b"89");
        let catalog = [&b"0123"[..], b"4567", b"89"].iter().enumerate().fold(
            String::new(),
            |mut lines, (n, piece)| {
                let _ = writeln!(
                    lines,
                    "{}  {name}.{n:04}",
                    hex::encode(Sha256::digest(piece))
                );
                lines
            },
        );
        assert_eq!(
            objects[&format!("{prefix}checksums_sha256.txt")],
            catalog.into_bytes()
        );
    }

    /// An era the bucket's catalog lists in pieces is the folder's file of
    /// the same name: it is not sent again, and the catalog that lists a new
    /// era keeps its pieces' lines as they were.
    #[tokio::test]
    async fn an_era_the_bucket_holds_in_pieces_keeps_its_lines() {
        let (endpoint, objects, puts) = bucket().await;
        let folder = tempfile::tempdir().expect("tempdir");
        let file = |era: u64, bytes: &[u8]| {
            let name = format!("sepolia-{era:05}-0000000{era}.erae");
            std::fs::write(folder.path().join(&name), bytes).expect("era");
            format!("{}  {name}\n", hex::encode(Sha256::digest(bytes)))
        };
        let (two, three) = (file(2, b"0123456789"), file(3, b"abc"));
        std::fs::write(
            folder.path().join("checksums_sha256.txt"),
            format!("{two}{three}"),
        )
        .expect("catalog");
        let held = format!(
            "{}  sepolia-00002-00000002.erae.0000\n{}  sepolia-00002-00000002.erae.0001\n",
            hex::encode(Sha256::digest(b"01234")),
            hex::encode(Sha256::digest(b"56789"))
        );
        let prefix = "leani-archive/v1/ethereum-sepolia/erae/";
        objects.lock().expect("objects").insert(
            format!("{prefix}checksums_sha256.txt"),
            held.clone().into_bytes(),
        );

        let went_up = upload_erae(&sepolia(&endpoint), folder.path(), "sepolia", 4, 4)
            .await
            .expect("upload");

        assert_eq!(went_up, 1);
        assert_eq!(
            *puts.lock().expect("puts"),
            [
                format!("{prefix}sepolia-00003-00000003.erae"),
                format!("{prefix}checksums_sha256.txt")
            ]
        );
        assert_eq!(
            objects.lock().expect("objects")[&format!("{prefix}checksums_sha256.txt")],
            format!("{held}{three}").into_bytes()
        );
    }

    /// An eraE file whose bytes are not the ones its catalog names goes up
    /// nowhere, and the bucket's catalog stays as it was.
    #[tokio::test]
    async fn an_erae_file_unlike_its_catalog_is_not_published() {
        let (endpoint, objects, puts) = bucket().await;
        let folder = tempfile::tempdir().expect("tempdir");
        std::fs::write(folder.path().join("sepolia-00002-00000002.erae"), b"two").expect("era");
        std::fs::write(
            folder.path().join("checksums_sha256.txt"),
            format!(
                "{}  sepolia-00002-00000002.erae\n",
                hex::encode(Sha256::digest(b"other"))
            ),
        )
        .expect("catalog");

        let refused = upload_erae(&sepolia(&endpoint), folder.path(), "sepolia", 1 << 20, 4)
            .await
            .expect_err("a file unlike its catalog");

        assert!(
            refused.to_string().contains("sepolia-00002-00000002.erae"),
            "{refused:#}"
        );
        assert!(puts.lock().expect("puts").is_empty());
        assert!(objects.lock().expect("objects").is_empty());
    }

    /// An eraE file that cannot go up does not end the upload of the others,
    /// which a later run then finds in the bucket; the bucket's catalog still
    /// lists nothing new.
    #[tokio::test]
    async fn an_erae_file_that_fails_leaves_the_others_going_up() {
        let (endpoint, objects, _) = bucket().await;
        let folder = tempfile::tempdir().expect("tempdir");
        std::fs::write(folder.path().join("sepolia-00002-00000002.erae"), b"two").expect("era");
        std::fs::write(folder.path().join("sepolia-00003-00000003.erae"), b"three").expect("era");
        std::fs::write(
            folder.path().join("checksums_sha256.txt"),
            format!(
                "{}  sepolia-00002-00000002.erae\n{}  sepolia-00003-00000003.erae\n",
                hex::encode(Sha256::digest(b"other")),
                hex::encode(Sha256::digest(b"three"))
            ),
        )
        .expect("catalog");

        let failed = upload_erae(&sepolia(&endpoint), folder.path(), "sepolia", 1 << 20, 1)
            .await
            .expect_err("a file unlike its catalog");

        assert!(
            failed.to_string().contains("sepolia-00002-00000002.erae"),
            "{failed:#}"
        );
        let keys: Vec<String> = objects.lock().expect("objects").keys().cloned().collect();
        assert_eq!(
            keys,
            ["leani-archive/v1/ethereum-sepolia/erae/sepolia-00003-00000003.erae"]
        );
    }

    /// One upload that fails does not end the others, and its failure is
    /// the run's.
    #[tokio::test]
    async fn an_upload_that_fails_does_not_end_the_others() {
        use futures::StreamExt as _;

        let mut kept = Vec::new();
        let uploads = futures::stream::iter(0..4).map(|n| async move {
            ensure!(n != 1, "upload {n}");
            Ok(n)
        });

        let failed = send_all(uploads, 1, |n| {
            kept.push(n);
            Ok(())
        })
        .await
        .expect_err("an upload failed");

        assert_eq!(kept, [0, 2, 3]);
        assert_eq!(failed.to_string(), "upload 1");
    }

    /// A bucket that fails every upload is not asked for each file in turn.
    #[tokio::test]
    async fn uploads_end_once_too_many_of_them_failed() {
        use futures::StreamExt as _;

        let ran = std::sync::atomic::AtomicUsize::new(0);
        let uploads = futures::stream::iter(0..100).map(|n| {
            ran.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            async move { Err::<(), _>(anyhow::anyhow!("upload {n}")) }
        });

        let failed = send_all(uploads, 1, |()| Ok(()))
            .await
            .expect_err("every upload failed");

        assert_eq!(failed.to_string(), "upload 0");
        assert_eq!(ran.load(std::sync::atomic::Ordering::Relaxed), FAILURES + 1);
    }

    /// An upload writes every file under its prefix with signed requests,
    /// the release last; again, it writes only the release.
    #[tokio::test]
    async fn an_upload_writes_files_then_the_release_and_resumes() {
        let (endpoint, objects, puts) = bucket().await;
        let directory = tempfile::tempdir().expect("tempdir");
        let out = directory.path().join("out");
        std::fs::create_dir_all(out.join("periods")).expect("periods");
        std::fs::write(out.join("sepolia-00000-aa.erarb"), b"era").expect("era");
        std::fs::write(out.join("periods/sepolia-base-00009-bb.erarb"), b"base").expect("base");
        let corpus = directory.path().join("corpus");
        std::fs::create_dir_all(&corpus).expect("corpus");
        write_release(&corpus, &signed_release(1, 1));
        let bucket = sepolia(&endpoint);

        assert_eq!(
            upload(&bucket, &out, Some(&corpus), 4)
                .await
                .expect("upload"),
            (4, 0)
        );
        let prefix = "leani-archive/v1/ethereum-sepolia/";
        let keys: Vec<String> = objects.lock().expect("objects").keys().cloned().collect();
        assert_eq!(
            keys,
            [
                "periods/sepolia-base-00009-bb.erarb",
                "release.json",
                "release.json.sig",
                "sepolia-00000-aa.erarb"
            ]
            .map(|key| format!("{prefix}{key}"))
        );
        let order = puts.lock().expect("puts").clone();
        assert_eq!(
            order[2..],
            [
                format!("{prefix}release.json.sig"),
                format!("{prefix}release.json")
            ],
            "the release last"
        );
        puts.lock().expect("puts").clear();
        assert_eq!(
            upload(&bucket, &out, Some(&corpus), 4)
                .await
                .expect("again"),
            (2, 2)
        );
        assert_eq!(
            puts.lock().expect("puts").len(),
            2,
            "only the release again"
        );
    }
}

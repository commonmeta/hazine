//! `hazine orcid`: import the ORCID Public Data File summaries into the lake,
//! and point a stable `orcid` schema at the newest import.
//!
//! ORCID publishes the summaries once a year on figshare, as a tar.gz of one
//! XML record per iD (`ORCID_2026_10_summaries.tar.gz`, about 50 GB; locked
//! records are `<error:error>` stubs). `import` converts the archive to
//! Parquet, one row per entry: the iD, the error code of a stub, the person
//! as commonmeta reads it, and the record's XML unchanged. It stores the
//! original archive and the Parquet parts in the lake's bucket under
//! `sources/orcid/<version>/`, then creates a schema named after the version
//! (`orcid_2026_10`) with the tables `people` (the persons, without the XML)
//! and `release`. `setup` creates views in the `orcid` schema on the tables of
//! the newest (or a chosen) version.
//!
//! Without `--file`, the newest archive in commonmeta's cache is used (root's,
//! and the sudo user's), else the latest on figshare is downloaded into it.
//! The figshare lookup, the download and the XML reader are commonmeta's.

use std::collections::BTreeMap;
use std::io::{BufReader, Read};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Instant;

use arrow_schema::{DataType, Field, Fields, Schema};
use commonmeta::{Entity, Person};
use rayon::prelude::*;
use serde::{Deserialize, Serialize};

use crate::Error;
use crate::cache;
use crate::lake::{CSV, Limits, Runner, last_count, pairs};
use crate::parts::{Layout, Part, Parts};
use crate::s3::Bucket;
use crate::setup;
use crate::tempdir::TempDir;

/// The schema with views on the tables of the version in use.
pub const VIEW_SCHEMA: &str = "orcid";

/// The prefix of the schemas holding one version each.
const RELEASE_PREFIX: &str = "orcid_";

/// Where in the lake's bucket the original archive and the Parquet parts
/// go, one directory per version.
const SOURCES: &str = "sources/orcid";

/// The tables of a version.
const PEOPLE: &str = "people";
const RELEASE: &str = "release";

/// Records parsed at once, and per Parquet row group.
const BATCH: usize = 10_000;

/// Records per Parquet part: about 1–2 GB with the XML.
const PART_RECORDS: u64 = 1_000_000;

/// Seconds a downloaded archive stays in commonmeta's cache. Long: it is
/// big, and a new one comes once a year.
const CACHE_TTL: u64 = 400 * 24 * 60 * 60;

const LINUX_ONLY: &str = "hazine orcid needs Linux (use --output to convert elsewhere)";

/// An ORCID release, by year and batch: `ORCID_2026_10_summaries.tar.gz` is
/// 2026_10.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Version {
    pub year: u16,
    pub batch: u8,
}

impl Version {
    /// `2026_10` or `2026-10`.
    pub fn parse(value: &str) -> Result<Self, Error> {
        let invalid = || Error::InvalidSetting {
            name: "ORCID version",
            reason: format!("{value:?} is not like 2026_10"),
        };
        let (year, batch) = value.split_once(['_', '-']).ok_or_else(invalid)?;
        let digits = |s: &str, n: usize| s.len() == n && s.bytes().all(|b| b.is_ascii_digit());
        if !digits(year, 4) || !digits(batch, 2) {
            return Err(invalid());
        }
        Ok(Version {
            year: year.parse().map_err(|_| invalid())?,
            batch: batch.parse().map_err(|_| invalid())?,
        })
    }

    /// The version of a summaries archive, from its file name.
    pub fn from_filename(name: &str) -> Result<Self, Error> {
        name.strip_prefix("ORCID_")
            .and_then(|rest| rest.strip_suffix("_summaries.tar.gz"))
            .ok_or_else(|| Error::InvalidSetting {
                name: "ORCID file",
                reason: format!("{name:?} is not like ORCID_2026_10_summaries.tar.gz"),
            })
            .and_then(Version::parse)
    }

    fn from_schema(schema: &str) -> Option<Self> {
        Version::parse(schema.strip_prefix(RELEASE_PREFIX)?).ok()
    }

    /// `orcid_2026_10`.
    pub fn schema(&self) -> String {
        format!("{RELEASE_PREFIX}{self}")
    }

    /// `ORCID_2026_10_summaries.tar.gz`.
    pub fn filename(&self) -> String {
        format!("ORCID_{self}_summaries.tar.gz")
    }

    /// The directory of the Parquet parts: `ORCID_2026_10_summaries`.
    fn stem(&self) -> String {
        format!("ORCID_{self}_summaries")
    }
}

impl std::fmt::Display for Version {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}_{:02}", self.year, self.batch)
    }
}

/// A summaries archive on this host.
#[derive(Debug, Clone)]
struct Source {
    version: Version,
    path: PathBuf,
    size: u64,
    /// Downloaded by this run, so it may be removed once imported.
    downloaded: bool,
}

/// ORCID's figshare group: one article per year's Public Data File.
const FIGSHARE_GROUP: u64 = 8907;

/// The oldest year whose summaries archive hazine reads: 2019's is named
/// otherwise, and earlier years' hold other formats.
const OLDEST_YEAR: u16 = 2020;

/// A release's summaries archive on figshare.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Remote {
    version: Version,
    url: String,
    size: u64,
    /// The article's DOI.
    doi: String,
}

#[derive(Deserialize)]
struct Article {
    id: u64,
    title: String,
    #[serde(default)]
    doi: String,
    #[serde(default)]
    files: Vec<ArticleFile>,
}

#[derive(Deserialize)]
struct ArticleFile {
    name: String,
    size: u64,
    download_url: String,
}

fn figshare(url: &str) -> Result<String, Error> {
    crate::tls::init();
    commonmeta::blocking_client_builder()
        .user_agent(concat!("hazine/", env!("CARGO_PKG_VERSION")))
        .build()
        .and_then(|client| client.get(url).send())
        .and_then(|response| response.error_for_status())
        .and_then(|response| response.text())
        .map_err(|e| Error::Import(format!("figshare: {url}: {e}")))
}

/// The year of each "ORCID Public Data File <year>" article in a page of the
/// group's articles, with its id.
fn parse_articles(json: &str) -> Result<Vec<(u16, u64)>, Error> {
    let articles: Vec<Article> = serde_json::from_str(json)
        .map_err(|e| Error::Import(format!("figshare's list of ORCID articles: {e}")))?;
    Ok(articles
        .into_iter()
        .filter_map(|article| {
            let year = article
                .title
                .trim()
                .strip_prefix("ORCID Public Data File ")?;
            Some((year.parse().ok()?, article.id))
        })
        .collect())
}

/// The years ORCID has published from [`OLDEST_YEAR`] on, oldest first,
/// with their articles.
fn articles() -> Result<Vec<(u16, u64)>, Error> {
    let mut found = Vec::new();
    for page in 1..=20 {
        let json = figshare(&format!(
            "https://api.figshare.com/v2/articles?group={FIGSHARE_GROUP}&page_size=100&page={page}"
        ))?;
        let articles = parse_articles(&json)?;
        let empty = serde_json::from_str::<Vec<serde_json::Value>>(&json)
            .map(|page| page.is_empty())
            .unwrap_or(true);
        found.extend(articles);
        if empty {
            break;
        }
    }
    found.retain(|(year, _)| *year >= OLDEST_YEAR);
    found.sort();
    found.dedup_by_key(|(year, _)| *year);
    Ok(found)
}

/// The summaries archive of an article.
fn parse_article(json: &str) -> Result<Remote, Error> {
    let article: Article = serde_json::from_str(json)
        .map_err(|e| Error::Import(format!("a figshare article: {e}")))?;
    let file = article
        .files
        .into_iter()
        .find(|file| Version::from_filename(&file.name).is_ok())
        .ok_or_else(|| {
            Error::Import(format!(
                "{:?} has no ORCID_<year>_<batch>_summaries.tar.gz",
                article.title
            ))
        })?;
    Ok(Remote {
        version: Version::from_filename(&file.name)?,
        url: file.download_url,
        size: file.size,
        doi: article.doi,
    })
}

fn remote(article: u64) -> Result<Remote, Error> {
    parse_article(&figshare(&format!(
        "https://api.figshare.com/v2/articles/{article}"
    ))?)
}

/// Which ORCID releases to import.
#[derive(Debug, Clone, Default)]
pub enum Selection {
    /// The newest archive in the cache, unless figshare has a newer one.
    #[default]
    Latest,
    /// These, e.g. `2024_10`.
    Releases(Vec<String>),
    /// This one and every later one.
    Since(String),
}

/// A release to import: an archive on this host, or one to download.
#[derive(Debug, Clone)]
enum Planned {
    Local(Source),
    Remote(Remote),
}

impl Planned {
    fn version(&self) -> Version {
        match self {
            Planned::Local(source) => source.version,
            Planned::Remote(remote) => remote.version,
        }
    }
}

fn too_old(version: Version) -> Error {
    Error::InvalidSetting {
        name: "ORCID version",
        reason: format!(
            "{version} is older than {OLDEST_YEAR}: earlier archives are named or laid out \
             otherwise, and hazine doesn't import them"
        ),
    }
}

/// What `selection` asks for, among versions.
fn selects(selection: &Selection) -> Result<Box<dyn Fn(Version) -> bool>, Error> {
    match selection {
        Selection::Latest => Ok(Box::new(|_| true)),
        Selection::Since(since) => {
            let since = Version::parse(since)?;
            if since.year < OLDEST_YEAR {
                return Err(too_old(since));
            }
            Ok(Box::new(move |v| v >= since))
        }
        Selection::Releases(versions) => {
            let versions = versions
                .iter()
                .map(|v| Version::parse(v))
                .collect::<Result<Vec<_>, _>>()?;
            if let Some(old) = versions.iter().find(|v| v.year < OLDEST_YEAR) {
                return Err(too_old(*old));
            }
            Ok(Box::new(move |v| versions.contains(&v)))
        }
    }
}

/// The releases to import, oldest first: `file`, or what `selection` asks
/// for, each found in a cache when it is there.
fn plan(selection: &Selection, file: Option<&Path>) -> Result<Vec<Planned>, Error> {
    if let Some(file) = file {
        let name = file
            .file_name()
            .and_then(|n| n.to_str())
            .unwrap_or_default();
        return Ok(vec![Planned::Local(local(
            Version::from_filename(name)?,
            file.to_path_buf(),
        )?)]);
    }
    let wanted = selects(selection)?;
    let dirs = cache::dirs("orcid");
    let cached = |remote: &Remote| -> Result<Planned, Error> {
        match dirs
            .iter()
            .map(|dir| dir.join(remote.version.filename()))
            .find(|path| path.is_file())
        {
            Some(path) => {
                let found = local(remote.version, path)?;
                check_size(&found, remote.size)?;
                Ok(Planned::Local(found))
            }
            None => Ok(Planned::Remote(remote.clone())),
        }
    };
    let years = match articles() {
        Ok(years) => years,
        // figshare refuses some servers' requests (403): what the cache has
        // will do, unchecked against figshare's sizes.
        Err(error) => return offline(selection, &dirs, error),
    };
    if let Selection::Latest = selection {
        let latest = years.last().map(|(_, id)| remote(*id)).transpose()?;
        // The newest archive in a cache, unless figshare has a newer one.
        if let Some((version, path)) = newest_archive(&dirs)
            && latest.as_ref().is_none_or(|l| l.version <= version)
        {
            let found = local(version, path)?;
            if let Some(latest) = latest.filter(|l| l.version == version) {
                // (A truncated copy also fails the conversion, at its end.)
                check_size(&found, latest.size)?;
            }
            return Ok(vec![Planned::Local(found)]);
        }
        let latest = latest
            .ok_or_else(|| Error::Import("figshare lists no ORCID Public Data File".into()))?;
        return Ok(vec![cached(&latest)?]);
    }
    let mut planned = Vec::new();
    for (year, article) in &years {
        // An article holds its year's archive: fetch only the years wanted.
        if !(1..=12).any(|batch| wanted(Version { year: *year, batch })) {
            continue;
        }
        let remote = remote(*article)?;
        if wanted(remote.version) {
            planned.push(cached(&remote)?);
        }
    }
    let published = || {
        years
            .iter()
            .map(|(year, _)| year.to_string())
            .collect::<Vec<_>>()
            .join(", ")
    };
    if let Selection::Releases(versions) = selection {
        for version in versions {
            let version = Version::parse(version)?;
            if !planned.iter().any(|p| p.version() == version) {
                return Err(Error::InvalidSetting {
                    name: "--release",
                    reason: format!("{version} is not on figshare, which has {}", published()),
                });
            }
        }
    }
    if planned.is_empty() {
        return Err(Error::InvalidSetting {
            name: "--since",
            reason: format!("figshare has no release that late; it has {}", published()),
        });
    }
    planned.sort_by_key(Planned::version);
    Ok(planned)
}

fn local(version: Version, path: PathBuf) -> Result<Source, Error> {
    let size = std::fs::metadata(&path)?.len();
    Ok(Source {
        version,
        path,
        size,
        downloaded: false,
    })
}

/// The archive of `planned`: on this host, or downloaded into commonmeta's
/// cache.
fn obtain(planned: &Planned) -> Result<Source, Error> {
    let remote = match planned {
        Planned::Local(source) => return Ok(source.clone()),
        Planned::Remote(remote) => remote,
    };
    let filename = remote.version.filename();
    tracing::info!(
        %filename,
        gb = format!("{:.0}", remote.size as f64 / 1e9),
        "downloading from figshare"
    );
    let (path, _) = commonmeta::io_utils::ensure_cached_path(
        &remote.url,
        "orcid",
        &filename,
        std::time::Duration::from_secs(CACHE_TTL),
    )
    .map_err(|error| Error::Import(format!("downloading {filename}: {error}")))?;
    let mut found = local(remote.version, path)?;
    found.downloaded = true;
    check_size(&found, remote.size)?;
    Ok(found)
}

/// Remove an archive this run downloaded, unless asked to keep it: its
/// original is in the lake's bucket now.
fn discard(source: &Source, keep: bool) {
    if source.downloaded && !keep {
        match std::fs::remove_file(&source.path) {
            Ok(()) => tracing::info!(file = %source.path.display(), "removed the download"),
            Err(error) => {
                tracing::warn!(file = %source.path.display(), %error, "cannot remove the download")
            }
        }
    }
}

/// The newest summaries archive in `dirs`, by version. In-progress
/// downloads (`.part`) don't count.
fn newest_archive(dirs: &[PathBuf]) -> Option<(Version, PathBuf)> {
    cached_archives(dirs).pop_last()
}

/// The archives in the caches under their names, by version (the first
/// cache's, when several have one).
fn cached_archives(dirs: &[PathBuf]) -> BTreeMap<Version, PathBuf> {
    let mut found = BTreeMap::new();
    for entry in dirs
        .iter()
        .filter_map(|dir| std::fs::read_dir(dir).ok())
        .flatten()
        .flatten()
    {
        let Some(version) = entry
            .file_name()
            .to_str()
            .and_then(|name| Version::from_filename(name).ok())
        else {
            continue;
        };
        if entry.file_type().is_ok_and(|kind| kind.is_file()) {
            found.entry(version).or_insert_with(|| entry.path());
        }
    }
    found
}

/// The releases `selection` asks for from the caches alone, when figshare
/// can't be asked (`error`): their sizes go unchecked, but a truncated
/// archive still fails at the end of its conversion (the gzip checksum).
fn offline(selection: &Selection, dirs: &[PathBuf], error: Error) -> Result<Vec<Planned>, Error> {
    let archives = cached_archives(dirs);
    let planned: Vec<(Version, PathBuf)> = match selection {
        Selection::Latest => archives.into_iter().next_back().into_iter().collect(),
        Selection::Releases(versions) => {
            let mut planned = Vec::new();
            let mut missing = Vec::new();
            for version in versions {
                let version = Version::parse(version)?;
                match archives.get(&version) {
                    Some(path) => planned.push((version, path.clone())),
                    None => missing.push(version.filename()),
                }
            }
            if !missing.is_empty() {
                return Err(Error::Import(format!(
                    "{error}; and the cache has no {}: download it where figshare answers, \
                     and import it with --file",
                    missing.join(", ")
                )));
            }
            planned.sort();
            planned
        }
        Selection::Since(_) => {
            let wanted = selects(selection)?;
            archives.into_iter().filter(|(v, _)| wanted(*v)).collect()
        }
    };
    if planned.is_empty() {
        return Err(Error::Import(format!(
            "{error}; and the cache has no archive for it: download one where figshare \
             answers, and import it with --file"
        )));
    }
    tracing::warn!(
        %error,
        releases = %planned.iter().map(|(v, _)| v.to_string()).collect::<Vec<_>>().join(", "),
        "cannot ask figshare; using the cached archives, their sizes unchecked"
    );
    planned
        .into_iter()
        .map(|(version, path)| Ok(Planned::Local(local(version, path)?)))
        .collect()
}

/// `source` has the size figshare lists (when it lists one).
fn check_size(source: &Source, expected: u64) -> Result<(), Error> {
    if expected > 0 && source.size != expected {
        return Err(Error::Import(format!(
            "{} has {} bytes, figshare lists {expected}: an incomplete download? \
             Remove it to download it again, or give another with --file",
            source.path.display(),
            source.size
        )));
    }
    Ok(())
}

/// The bare iD of an entry: `.../000/0000-0002-1825-0097.xml` is
/// `0000-0002-1825-0097`. None for anything else.
fn orcid_of(path: &Path) -> Option<String> {
    if path.extension()? != "xml" {
        return None;
    }
    let id = path.file_stem()?.to_str()?;
    let bytes = id.as_bytes();
    let valid = bytes.len() == 19
        && bytes.iter().enumerate().all(|(i, b)| match i {
            4 | 9 | 14 => *b == b'-',
            18 => b.is_ascii_digit() || *b == b'X',
            _ => b.is_ascii_digit(),
        });
    valid.then(|| id.to_string())
}

/// The response code of an `<error:error>` stub; none for a record.
fn error_code(xml: &str) -> Option<i32> {
    let head = &xml[..xml.len().min(400)];
    if !head.contains("<error:error") {
        return None;
    }
    let code = xml
        .split_once("<error:response-code>")
        .and_then(|(_, rest)| rest.split_once("</error:response-code>"))
        .and_then(|(code, _)| code.trim().parse().ok());
    Some(code.unwrap_or(0))
}

/// One Parquet row: an archive entry.
#[derive(Serialize)]
struct Row<'a> {
    orcid: &'a str,
    error_code: Option<i32>,
    #[serde(flatten)]
    person: Option<Person>,
    xml: &'a str,
}

fn row<'a>(orcid: &'a str, xml: &'a str) -> Row<'a> {
    let error_code = error_code(xml);
    let person = match error_code {
        Some(_) => None,
        None => match commonmeta::read("orcid_xml", xml) {
            Ok(Entity::Person(person)) => Some(person),
            _ => None,
        },
    };
    Row {
        orcid,
        error_code,
        person,
        xml,
    }
}

/// The Arrow schema of a row: commonmeta's person fields between the iD and
/// the XML.
pub fn schema() -> Schema {
    let utf8 = |name: &str| Field::new(name, DataType::Utf8, true);
    let list_of = |name: &str, fields: Vec<Field>| {
        Field::new(
            name,
            DataType::List(Arc::new(Field::new(
                "item",
                DataType::Struct(Fields::from(fields)),
                true,
            ))),
            true,
        )
    };
    Schema::new(vec![
        Field::new("orcid", DataType::Utf8, false),
        Field::new("error_code", DataType::Int32, true),
        utf8("id"),
        utf8("given_name"),
        utf8("family_name"),
        utf8("name"),
        Field::new(
            "additional_names",
            DataType::List(Arc::new(Field::new("item", DataType::Utf8, true))),
            true,
        ),
        utf8("description"),
        list_of(
            "affiliations",
            vec![
                utf8("identifier"),
                utf8("identifier_type"),
                utf8("name"),
                utf8("role"),
                utf8("start_date"),
                utf8("end_date"),
                utf8("asserted_by"),
            ],
        ),
        list_of(
            "identifiers",
            vec![
                utf8("identifier"),
                utf8("identifier_type"),
                utf8("scheme"),
                utf8("asserted_by"),
            ],
        ),
        list_of("urls", vec![utf8("name"), utf8("url")]),
        utf8("country"),
        utf8("date_updated"),
        utf8("asserted_by"),
        Field::new("xml", DataType::Utf8, false),
    ])
}

/// What the archive held.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Counts {
    /// XML entries: every row.
    pub records: u64,
    /// Records commonmeta read as a person.
    pub people: u64,
    /// `<error:error>` stubs (locked records).
    pub errors: u64,
    /// Records commonmeta could not read (kept, with their XML).
    pub unparsed: u64,
    /// Entries that are not an iD's XML, not converted.
    pub skipped: u64,
}

fn convert_error(error: impl std::fmt::Display) -> Error {
    Error::Import(format!("converting the ORCID archive: {error}"))
}

/// Convert the summaries archive at `tar_gz` to Parquet parts in `dir`,
/// parsing on `threads` threads, and hand each finished part to `on_part`
/// (which may move or delete it). A damaged or truncated archive is an
/// error, not a shorter import.
pub fn convert(
    tar_gz: &Path,
    dir: &Path,
    version: Version,
    threads: usize,
    on_part: impl FnMut(Part) -> Result<(), Error>,
) -> Result<Counts, Error> {
    let pool = rayon::ThreadPoolBuilder::new()
        .num_threads(threads.max(1))
        .build()
        .map_err(convert_error)?;
    let mut parts = Parts::new(
        dir,
        schema(),
        Layout {
            batch: BATCH,
            part_rows: PART_RECORDS,
            metadata: vec![("orcid_version".into(), version.to_string())],
        },
        "converting the ORCID archive",
        on_part,
    )?;

    let file = std::fs::File::open(tar_gz)?;
    let gz = flate2::read::GzDecoder::new(BufReader::with_capacity(1 << 20, file));
    let mut archive = tar::Archive::new(gz);
    let mut counts = Counts::default();
    let mut chunk: Vec<(String, String)> = Vec::with_capacity(BATCH);
    let started = Instant::now();

    let flush = |chunk: &mut Vec<(String, String)>,
                 counts: &mut Counts,
                 parts: &mut Parts<'_, _>|
     -> Result<(), Error> {
        let rows: Vec<Row<'_>> =
            pool.install(|| chunk.par_iter().map(|(id, xml)| row(id, xml)).collect());
        for row in &rows {
            counts.records += 1;
            match (&row.error_code, &row.person) {
                (Some(_), _) => counts.errors += 1,
                (None, Some(_)) => counts.people += 1,
                (None, None) => counts.unparsed += 1,
            }
        }
        parts.write(&rows)?;
        chunk.clear();
        if counts.records % (10 * BATCH as u64) == 0 {
            tracing::info!(
                records = counts.records,
                per_s = format!(
                    "{:.0}",
                    counts.records as f64 / started.elapsed().as_secs_f64()
                ),
                "converting"
            );
        }
        Ok(())
    };

    for entry in archive.entries().map_err(convert_error)? {
        let mut entry = entry.map_err(convert_error)?;
        if entry.header().entry_type().is_dir() {
            continue;
        }
        let path = entry.path().map_err(convert_error)?.into_owned();
        let Some(orcid) = orcid_of(&path) else {
            // Read through it: the next entry starts after it.
            std::io::copy(&mut entry, &mut std::io::sink()).map_err(convert_error)?;
            counts.skipped += 1;
            tracing::debug!(path = %path.display(), "not an ORCID record; skipped");
            continue;
        };
        let mut bytes = Vec::with_capacity(entry.size() as usize);
        entry.read_to_end(&mut bytes).map_err(convert_error)?;
        let xml = String::from_utf8(bytes)
            .unwrap_or_else(|error| String::from_utf8_lossy(error.as_bytes()).into_owned());
        chunk.push((orcid, xml));
        if chunk.len() == BATCH {
            flush(&mut chunk, &mut counts, &mut parts)?;
        }
    }
    if !chunk.is_empty() {
        flush(&mut chunk, &mut counts, &mut parts)?;
    }
    // Read to the end of the gzip stream, past tar's end marker, so that its
    // checksum and length are checked.
    std::io::copy(&mut archive.into_inner(), &mut std::io::sink()).map_err(convert_error)?;
    parts.finish()?;
    Ok(counts)
}

fn sql_str(value: &str) -> String {
    value.replace('\'', "''")
}

/// SQL that (re)creates the version's tables from the uploaded parts in one
/// transaction, and prints the row count of `people`.
fn import_sql(
    limits: &Limits,
    secret: &str,
    version: Version,
    source_file: &str,
    part_files: &[String],
    counts: &Counts,
) -> String {
    let schema = version.schema();
    let files = part_files
        .iter()
        .map(|url| format!("'{}'", sql_str(url)))
        .collect::<Vec<_>>()
        .join(",\n    ");
    format!(
        "{CSV}SET threads = {threads};\n\
         SET memory_limit = '{memory}';\n\
         SET preserve_insertion_order = false;\n\
         SET temp_directory = '{home}/tmp';\n\
         LOAD httpfs;\n\
         {secret}\n\
         CREATE SCHEMA IF NOT EXISTS {schema};\n\
         BEGIN;\n\
         DROP TABLE IF EXISTS {schema}.{PEOPLE};\n\
         DROP TABLE IF EXISTS {schema}.{RELEASE};\n\
         CREATE TABLE {schema}.{PEOPLE} AS\n  \
           SELECT * EXCLUDE (error_code, xml)\n  \
           FROM read_parquet([\n    {files}\n  ])\n  \
           WHERE error_code IS NULL AND id IS NOT NULL\n  \
           ORDER BY orcid;\n\
         CREATE TABLE {schema}.{RELEASE} AS SELECT\n  \
           '{version}' AS version,\n  \
           {year} AS year,\n  \
           {batch} AS batch,\n  \
           {records}::BIGINT AS records,\n  \
           {people}::BIGINT AS people,\n  \
           {errors}::BIGINT AS errors,\n  \
           {unparsed}::BIGINT AS unparsed,\n  \
           '{source}' AS source_file,\n  \
           [\n    {files}\n  ] AS parquet_files,\n  \
           now() AS imported_at;\n\
         COMMIT;\n\
         SELECT count(*) FROM {schema}.{PEOPLE};\n",
        threads = limits.threads,
        memory = sql_str(&limits.memory_limit),
        home = setup::HOME,
        year = version.year,
        batch = version.batch,
        records = counts.records,
        people = counts.people,
        errors = counts.errors,
        unparsed = counts.unparsed,
        source = sql_str(source_file),
    )
}

/// SQL that prints `schema,table` for every table in a version schema, and
/// `orcid,view` for every view in [`VIEW_SCHEMA`].
fn catalog_sql() -> String {
    format!(
        "{CSV}SELECT table_schema, table_name FROM information_schema.tables\n\
         WHERE (table_schema LIKE '{RELEASE_PREFIX}%' AND table_type = 'BASE TABLE')\n   \
            OR (table_schema = '{VIEW_SCHEMA}' AND table_type = 'VIEW');\n"
    )
}

/// The complete versions in the catalog, newest first: those with their
/// `release` table, which the import creates with the data.
fn parse_catalog(output: &str) -> Vec<Version> {
    let mut tables: BTreeMap<Version, Vec<String>> = BTreeMap::new();
    for (schema, table) in pairs(output) {
        if let Some(version) = Version::from_schema(&schema)
            && version.schema() == schema
        {
            tables.entry(version).or_default().push(table);
        }
    }
    tables
        .into_iter()
        .rev()
        .filter(|(_, tables)| tables.iter().any(|t| t == RELEASE))
        .map(|(version, _)| version)
        .collect()
}

/// SQL that points the views in [`VIEW_SCHEMA`] at `version`'s tables.
fn views_sql(version: Version, imported: &[Version]) -> String {
    let schema = version.schema();
    let mut sql = format!("BEGIN;\nCREATE SCHEMA IF NOT EXISTS {VIEW_SCHEMA};\n");
    for table in [PEOPLE, RELEASE] {
        sql.push_str(&format!(
            "CREATE OR REPLACE VIEW {VIEW_SCHEMA}.{table} AS FROM {schema}.{table};\n"
        ));
    }
    // Every imported version, oldest first, to compare them.
    let mut all = imported.to_vec();
    all.sort();
    let union = |select: &dyn Fn(&str) -> String| {
        all.iter()
            .map(|v| select(&v.schema()))
            .collect::<Vec<_>>()
            .join("\n  UNION ALL BY NAME ")
    };
    sql.push_str(&format!(
        "CREATE OR REPLACE VIEW {VIEW_SCHEMA}.releases AS\n  {};\n",
        union(&|s| format!("FROM {s}.{RELEASE}"))
    ));
    sql.push_str(&format!(
        "CREATE OR REPLACE VIEW {VIEW_SCHEMA}.history AS\n  {};\n",
        union(&|s| format!("SELECT r.version, o.* FROM {s}.{PEOPLE} AS o, {s}.{RELEASE} AS r"))
    ));
    sql.push_str("COMMIT;\n");
    sql
}

/// What `hazine orcid import` was asked to do.
#[derive(Debug, Clone, Default)]
pub struct ImportOptions {
    /// The summaries archive; without, what `selection` asks for.
    pub file: Option<PathBuf>,
    /// Which releases, without `file`.
    pub selection: Selection,
    /// Keep the archives this run downloads (they are removed once
    /// imported, their originals being in the lake's bucket).
    pub keep_downloads: bool,
    /// Import again, though this version is imported.
    pub force: bool,
    pub threads: Option<usize>,
    pub memory_limit: Option<String>,
    /// Only write the Parquet parts here; no lake.
    pub output: Option<PathBuf>,
    pub dry_run: bool,
}

fn log_counts(counts: &Counts, started: Instant) {
    tracing::info!(
        records = counts.records,
        people = counts.people,
        errors = counts.errors,
        unparsed = counts.unparsed,
        skipped = counts.skipped,
        minutes = format!("{:.1}", started.elapsed().as_secs_f64() / 60.0),
        "converted"
    );
}

/// Import ORCID summaries archives into the lake: `file`, or the releases
/// `selection` asks for, oldest first. Blocking: call it in `spawn_blocking`
/// (the S3 client needs the Tokio runtime around it).
pub fn import(options: ImportOptions) -> Result<(), Error> {
    let threads = Limits::threads(options.threads)?;
    let planned = plan(&options.selection, options.file.as_deref())?;
    if planned.len() > 1 {
        tracing::info!(
            count = planned.len(),
            from = %planned[0].version(),
            to = %planned[planned.len() - 1].version(),
            "ORCID releases"
        );
    }

    if options.dry_run {
        for planned in &planned {
            let version = planned.version();
            match planned {
                Planned::Local(source) => println!(
                    "{version}: {} ({:.1} GB)",
                    source.path.display(),
                    source.size as f64 / 1e9
                ),
                Planned::Remote(remote) => println!(
                    "{version}: not on this host; would download {} ({:.1} GB, {}) from figshare",
                    version.filename(),
                    remote.size as f64 / 1e9,
                    remote.doi
                ),
            }
            println!(
                "    would store it and its Parquet parts in <bucket>/{SOURCES}/{version}/, \
                 and create {schema}.{PEOPLE} and {schema}.{RELEASE}",
                schema = version.schema()
            );
        }
        println!("then: hazine orcid setup  (views in the {VIEW_SCHEMA} schema)");
        return Ok(());
    }

    if let Some(output) = &options.output {
        for planned in &planned {
            let source = obtain(planned)?;
            let dir = output.join(source.version.stem());
            std::fs::create_dir_all(&dir)?;
            tracing::info!(file = %source.path.display(), version = %source.version, threads, "converting");
            let started = Instant::now();
            let counts = convert(&source.path, &dir, source.version, threads, |part| {
                tracing::info!(part = %part.path.display(), rows = part.rows, "wrote");
                Ok(())
            })?;
            log_counts(&counts, started);
            discard(&source, options.keep_downloads);
        }
        return Ok(());
    }

    let runner = Runner::service(LINUX_ONLY)?;
    let limits = Limits::new(options.threads, options.memory_limit.clone())?;
    let imported = parse_catalog(&runner.run(true, &catalog_sql())?);
    let secret = crate::lake::installed_data_secret()?;
    let bucket = Bucket::from_env(
        |name| runner.env(name).map(str::to_string),
        crate::lake::installed_use_ssl()?,
    )?;
    for planned in &planned {
        let version = planned.version();
        if imported.contains(&version) && !options.force {
            tracing::info!(
                schema = %version.schema(),
                "this version is imported already (--force imports it again)"
            );
            continue;
        }
        let source = obtain(planned)?;
        import_one(&runner, &limits, &secret, &bucket, &source)?;
        discard(&source, options.keep_downloads);
    }
    tracing::info!("point the {VIEW_SCHEMA} views at the newest with: hazine orcid setup");
    Ok(())
}

/// Convert, store and import one archive.
fn import_one(
    runner: &Runner,
    limits: &Limits,
    secret: &str,
    bucket: &Bucket,
    source: &Source,
) -> Result<(), Error> {
    let version = source.version;
    let schema = version.schema();
    let prefix = format!("{SOURCES}/{version}");

    // The Parquet parts, each uploaded and removed as soon as it is done.
    let dir = TempDir::new_in(&Path::new(setup::HOME).join("tmp"))?;
    let mut part_urls = Vec::new();
    tracing::info!(file = %source.path.display(), %version, threads = limits.threads, "converting");
    let started = Instant::now();
    let counts = convert(&source.path, dir.path(), version, limits.threads, |part| {
        let key = format!(
            "{prefix}/{}/{}",
            version.stem(),
            part.path
                .file_name()
                .and_then(|n| n.to_str())
                .unwrap_or_default()
        );
        let size = bucket.upload(&part.path, &key)?;
        verify_size(bucket, &key, size)?;
        std::fs::remove_file(&part.path)?;
        tracing::info!(part = part.index, rows = part.rows, to = %bucket.url(&key), "uploaded");
        part_urls.push(bucket.url(&key));
        Ok(())
    })?;
    log_counts(&counts, started);
    if counts.records == 0 {
        return Err(Error::Import(format!(
            "{} holds no ORCID records",
            source.path.display()
        )));
    }

    // The original archive, once the conversion has read all of it intact;
    // unless it is stored already.
    let source_key = format!("{prefix}/{}", version.filename());
    let source_url = bucket.url(&source_key);
    if bucket.size(&source_key)? == Some(source.size) {
        tracing::info!(file = %source_url, "the archive is stored already");
    } else {
        tracing::info!(
            file = %source.path.display(),
            to = %source_url,
            gb = format!("{:.1}", source.size as f64 / 1e9),
            "uploading the archive"
        );
        let begun = Instant::now();
        bucket.upload(&source.path, &source_key)?;
        verify_size(bucket, &source_key, source.size)?;
        tracing::info!(
            mb_per_s = format!(
                "{:.0}",
                source.size as f64 / 1e6 / begun.elapsed().as_secs_f64().max(0.001)
            ),
            "uploaded the archive"
        );
    }

    tracing::info!(%schema, parts = part_urls.len(), "creating the tables");
    let output = runner.run(
        true,
        &import_sql(limits, secret, version, &source_url, &part_urls, &counts),
    )?;
    let rows = last_count(&output);
    if rows != Some(counts.people) {
        return Err(Error::Import(format!(
            "{schema}.{PEOPLE} has {} rows, the archive {} people; rerun with --force",
            rows.map_or("no".into(), |r| r.to_string()),
            counts.people
        )));
    }
    tracing::info!(%schema, people = counts.people, "ORCID release imported");
    Ok(())
}

/// The object at `key` has `size` bytes.
fn verify_size(bucket: &Bucket, key: &str, size: u64) -> Result<(), Error> {
    match bucket.size(key)? {
        Some(stored) if stored == size => Ok(()),
        stored => Err(Error::Import(format!(
            "{} has {} bytes after the upload, the file {size}",
            bucket.url(key),
            stored.map_or("no".into(), |s| s.to_string())
        ))),
    }
}

/// What `hazine orcid setup` was asked to do.
#[derive(Debug, Clone, Default)]
pub struct SetupOptions {
    /// The version to use, e.g. `2026_10`; the newest imported without.
    pub release: Option<String>,
    pub dry_run: bool,
}

/// Point the views in the `orcid` schema at an imported version.
pub fn setup(options: SetupOptions) -> Result<(), Error> {
    let runner = Runner::service(LINUX_ONLY)?;
    let versions = parse_catalog(&runner.run(true, &catalog_sql())?);
    let Some(&newest) = versions.first() else {
        return Err(Error::InvalidSetting {
            name: "ORCID",
            reason: "no version is imported; run hazine orcid import first".into(),
        });
    };
    let version = match &options.release {
        Some(wanted) => {
            let wanted = Version::parse(wanted)?;
            if !versions.contains(&wanted) {
                return Err(Error::InvalidSetting {
                    name: "--release",
                    reason: format!(
                        "{wanted} is not imported; imported: {}",
                        versions
                            .iter()
                            .map(Version::to_string)
                            .collect::<Vec<_>>()
                            .join(", ")
                    ),
                });
            }
            wanted
        }
        None => newest,
    };
    let sql = views_sql(version, &versions);
    if options.dry_run {
        print!("{sql}");
        return Ok(());
    }
    runner.run(true, &sql)?;
    tracing::info!(
        %version,
        schema = %version.schema(),
        imported = versions.len(),
        "the {VIEW_SCHEMA} schema now shows this version, e.g. FROM {VIEW_SCHEMA}.{PEOPLE}; \
         {VIEW_SCHEMA}.history and {VIEW_SCHEMA}.releases hold every imported version"
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn without_figshare_the_cached_archives_are_used() {
        let dir = tempfile::tempdir().unwrap();
        let dirs = vec![dir.path().to_path_buf()];
        for year in [2024, 2025, 2026] {
            std::fs::write(
                dir.path().join(format!("ORCID_{year}_10_summaries.tar.gz")),
                "x",
            )
            .unwrap();
        }
        std::fs::write(dir.path().join("58834837.tar.gz"), "x").unwrap();
        let refused = || Error::Import("figshare: 403 Forbidden".into());
        let versions = |planned: Vec<Planned>| -> Vec<String> {
            planned.iter().map(|p| p.version().to_string()).collect()
        };
        let releases = Selection::Releases(vec!["2025_10".into(), "2024_10".into()]);
        assert_eq!(
            versions(offline(&releases, &dirs, refused()).unwrap()),
            ["2024_10", "2025_10"]
        );
        assert_eq!(
            versions(offline(&Selection::Since("2025_10".into()), &dirs, refused()).unwrap()),
            ["2025_10", "2026_10"]
        );
        assert_eq!(
            versions(offline(&Selection::Latest, &dirs, refused()).unwrap()),
            ["2026_10"]
        );
        let missing = offline(
            &Selection::Releases(vec!["2023_10".into()]),
            &dirs,
            refused(),
        )
        .unwrap_err()
        .to_string();
        assert!(missing.contains("403 Forbidden"), "{missing}");
        assert!(
            missing.contains("ORCID_2023_10_summaries.tar.gz"),
            "{missing}"
        );
        assert!(offline(&Selection::Since("2027_10".into()), &dirs, refused()).is_err());
    }

    #[test]
    fn versions_come_from_file_names_and_sort_by_date() {
        let v = Version::from_filename("ORCID_2026_10_summaries.tar.gz").unwrap();
        assert_eq!(
            v,
            Version {
                year: 2026,
                batch: 10
            }
        );
        assert_eq!(v.to_string(), "2026_10");
        assert_eq!(v.schema(), "orcid_2026_10");
        assert_eq!(v.filename(), "ORCID_2026_10_summaries.tar.gz");
        assert_eq!(Version::parse("2026-10").unwrap(), v);
        assert!(Version::parse("2027_01").unwrap() > v);
        assert_eq!(Version::from_schema("orcid_2026_10"), Some(v));
        for bad in [
            "ORCID_2026_10.tar.gz",
            "orcid_summaries.tar.gz",
            "ORCID_26_10_summaries.tar.gz",
        ] {
            assert!(Version::from_filename(bad).is_err(), "{bad}");
        }
        assert_eq!(Version::from_schema("orcid_scratch"), None);
    }

    #[test]
    fn entries_are_named_by_their_id() {
        let id = |p: &str| orcid_of(Path::new(p));
        assert_eq!(
            id("ORCID_2026_10_summaries/097/0000-0002-1825-0097.xml").as_deref(),
            Some("0000-0002-1825-0097")
        );
        assert_eq!(
            id("x/0000-0002-1694-233X.xml").as_deref(),
            Some("0000-0002-1694-233X")
        );
        assert_eq!(id("x/README.txt"), None);
        assert_eq!(id("x/0000-0002-1825.xml"), None);
        assert_eq!(id("x/0000-0002-1825-0097.json"), None);
    }

    #[test]
    fn the_newest_cached_archive_is_found() {
        let a = tempfile::tempdir().unwrap();
        let b = tempfile::tempdir().unwrap();
        for name in [
            "ORCID_2025_10_summaries.tar.gz",
            "ORCID_2027_10_summaries.tar.gz.part",
            "orcid_summaries.tar.gz",
        ] {
            std::fs::write(a.path().join(name), "").unwrap();
        }
        std::fs::write(b.path().join("ORCID_2026_10_summaries.tar.gz"), "").unwrap();
        let dirs = [
            a.path().to_path_buf(),
            b.path().join("missing"),
            b.path().to_path_buf(),
        ];
        let (version, path) = newest_archive(&dirs).unwrap();
        assert_eq!(version.to_string(), "2026_10");
        assert_eq!(path, b.path().join("ORCID_2026_10_summaries.tar.gz"));
        assert_eq!(newest_archive(&[b.path().join("missing")]), None);
    }

    const RECORD: &str = r#"<?xml version="1.0" encoding="UTF-8" standalone="yes"?>
<record:record xmlns:record="http://www.orcid.org/ns/record" xmlns:common="http://www.orcid.org/ns/common" xmlns:person="http://www.orcid.org/ns/person" xmlns:personal-details="http://www.orcid.org/ns/personal-details" xmlns:activities="http://www.orcid.org/ns/activities" xmlns:employment="http://www.orcid.org/ns/employment" path="/0000-0002-1825-0097">
  <common:orcid-identifier>
    <common:uri>https://orcid.org/0000-0002-1825-0097</common:uri>
    <common:path>0000-0002-1825-0097</common:path>
    <common:host>orcid.org</common:host>
  </common:orcid-identifier>
  <person:person path="/0000-0002-1825-0097/person">
    <person:name visibility="public" path="0000-0002-1825-0097">
      <personal-details:given-names>Josiah</personal-details:given-names>
      <personal-details:family-name>Carberry</personal-details:family-name>
    </person:name>
  </person:person>
  <activities:activities-summary path="/0000-0002-1825-0097/activities">
    <activities:employments path="/0000-0002-1825-0097/employments">
      <activities:affiliation-group>
        <employment:employment-summary put-code="1" visibility="public">
          <common:start-date><common:year>1992</common:year></common:start-date>
          <common:organization>
            <common:name>Brown University</common:name>
            <common:disambiguated-organization>
              <common:disambiguated-organization-identifier>https://ror.org/05gq02987</common:disambiguated-organization-identifier>
              <common:disambiguation-source>ROR</common:disambiguation-source>
            </common:disambiguated-organization>
          </common:organization>
        </employment:employment-summary>
      </activities:affiliation-group>
    </activities:employments>
  </activities:activities-summary>
</record:record>
"#;

    const LOCKED: &str = r#"<?xml version="1.0" encoding="UTF-8" standalone="yes"?>
<error:error xmlns:error="http://www.orcid.org/ns/error">
    <error:response-code>409</error:response-code>
    <error:developer-message>409 Conflict: The ORCID record is locked and cannot be edited. ORCID 0009-0009-8592-7000</error:developer-message>
</error:error>
"#;

    #[test]
    fn figshare_lists_the_years_and_their_archives() {
        let page = r#"[
          {"id": 34697766, "title": "ORCID Public Data File 2026", "doi": "10.23640/07243.34697766.v1"},
          {"id": 8340689, "title": "ORCID Public Data File 2014", "doi": ""},
          {"id": 1, "title": "ORCID Annual Report", "doi": ""}
        ]"#;
        assert_eq!(
            parse_articles(page).unwrap(),
            [(2026, 34697766), (2014, 8340689)]
        );
        let article = r#"{"id": 34697766, "title": "ORCID Public Data File 2026",
          "doi": "10.23640/07243.34697766.v1", "files": [
            {"name": "ORCID_2026_10_activities_0.tar.gz", "size": 1, "download_url": "https://x/1"},
            {"name": "ORCID_2026_10_summaries.tar.gz", "size": 57300000000, "download_url": "https://ndownloader.figshare.com/files/2"}
          ]}"#;
        let remote = parse_article(article).unwrap();
        assert_eq!(remote.version.to_string(), "2026_10");
        assert_eq!(remote.size, 57_300_000_000);
        assert_eq!(remote.url, "https://ndownloader.figshare.com/files/2");
        let old = r#"{"id": 9988322, "title": "ORCID Public Data File 2019", "doi": "",
          "files": [{"name": "ORCID_2019_summaries.tar.gz", "size": 1, "download_url": "https://x"}]}"#;
        assert!(
            parse_article(old).is_err(),
            "2019's archive is named otherwise"
        );
    }

    #[test]
    fn releases_before_2020_are_refused() {
        let error = |selection: Selection| selects(&selection).err().unwrap().to_string();
        assert!(error(Selection::Since("2019_10".into())).contains("older than 2020"));
        assert!(
            error(Selection::Releases(vec![
                "2024_10".into(),
                "2018_10".into()
            ]))
            .contains("older than 2020")
        );
        let since = selects(&Selection::Since("2023_10".into())).unwrap();
        assert!(
            since(Version::parse("2024_10").unwrap()) && !since(Version::parse("2022_10").unwrap())
        );
        let these = selects(&Selection::Releases(vec!["2021_10".into()])).unwrap();
        assert!(
            these(Version::parse("2021_10").unwrap()) && !these(Version::parse("2022_10").unwrap())
        );
    }

    #[test]
    fn records_are_read_and_stubs_recognized() {
        let person = row("0000-0002-1825-0097", RECORD);
        assert_eq!(person.error_code, None);
        let p = person.person.expect("a person");
        assert_eq!(p.id, "https://orcid.org/0000-0002-1825-0097");
        assert_eq!(p.family_name, "Carberry");
        let locked = row("0009-0009-8592-7000", LOCKED);
        assert_eq!(locked.error_code, Some(409));
        assert!(locked.person.is_none());
        let broken = row("0000-0000-0000-0000", "<record:record");
        assert_eq!((broken.error_code, broken.person.is_none()), (None, true));
    }

    /// A tar.gz of `entries` (path, content), as ORCID packs them.
    fn archive(entries: &[(&str, &str)], truncate: bool) -> Vec<u8> {
        let mut builder = tar::Builder::new(flate2::write::GzEncoder::new(
            Vec::new(),
            flate2::Compression::fast(),
        ));
        for (path, content) in entries {
            let mut header = tar::Header::new_gnu();
            header.set_size(content.len() as u64);
            header.set_mode(0o644);
            header.set_cksum();
            builder
                .append_data(&mut header, path, content.as_bytes())
                .unwrap();
        }
        let mut bytes = builder.into_inner().unwrap().finish().unwrap();
        if truncate {
            bytes.truncate(bytes.len() * 2 / 3);
        }
        bytes
    }

    #[test]
    fn archives_become_parquet_parts() {
        use parquet::file::reader::{FileReader, SerializedFileReader};

        let dir = tempfile::tempdir().unwrap();
        let tar_gz = dir.path().join("ORCID_2026_10_summaries.tar.gz");
        let s = "ORCID_2026_10_summaries";
        std::fs::write(
            &tar_gz,
            archive(
                &[
                    (&format!("{s}/097/0000-0002-1825-0097.xml"), RECORD),
                    (&format!("{s}/000/0009-0009-8592-7000.xml"), LOCKED),
                    (
                        &format!("{s}/000/0000-0000-0000-0000.xml"),
                        "<record:record",
                    ),
                    (&format!("{s}/README.txt"), "not a record"),
                ],
                false,
            ),
        )
        .unwrap();
        let out = dir.path().join("out");
        std::fs::create_dir(&out).unwrap();
        let mut parts = Vec::new();
        let version = Version::parse("2026_10").unwrap();
        let counts = convert(&tar_gz, &out, version, 2, |part| {
            parts.push((part.index, part.rows));
            Ok(())
        })
        .unwrap();
        assert_eq!(
            counts,
            Counts {
                records: 3,
                people: 1,
                errors: 1,
                unparsed: 1,
                skipped: 1
            }
        );
        assert_eq!(parts, [(0, 3)]);
        let reader =
            SerializedFileReader::new(std::fs::File::open(out.join("part-00000.parquet")).unwrap())
                .unwrap();
        let metadata = reader.metadata().file_metadata();
        assert_eq!(metadata.num_rows(), 3);
        let columns: Vec<String> = metadata
            .schema_descr()
            .columns()
            .iter()
            .map(|c| c.path().string())
            .collect();
        for column in [
            "orcid",
            "error_code",
            "family_name",
            "affiliations.list.item.identifier",
            "xml",
        ] {
            assert!(
                columns.iter().any(|c| c == column),
                "{column} in {columns:?}"
            );
        }
    }

    #[test]
    fn truncated_archives_are_refused() {
        let dir = tempfile::tempdir().unwrap();
        let tar_gz = dir.path().join("ORCID_2026_10_summaries.tar.gz");
        let big = RECORD.repeat(50);
        let entries: Vec<(String, &str)> = (0..20)
            .map(|i| (format!("x/0000-0002-1825-{i:04}.xml"), big.as_str()))
            .collect();
        let refs: Vec<(&str, &str)> = entries.iter().map(|(p, c)| (p.as_str(), *c)).collect();
        std::fs::write(&tar_gz, archive(&refs, true)).unwrap();
        let version = Version::parse("2026_10").unwrap();
        let result = convert(&tar_gz, dir.path(), version, 1, |_| Ok(()));
        assert!(result.is_err(), "{result:?}");
    }

    #[test]
    fn the_import_creates_people_and_release_from_the_parts() {
        let limits = Limits {
            threads: 8,
            memory_limit: "30GB".into(),
        };
        let counts = Counts {
            records: 3,
            people: 1,
            errors: 1,
            unparsed: 1,
            skipped: 0,
        };
        let version = Version::parse("2026_10").unwrap();
        let sql = import_sql(
            &limits,
            "CREATE SECRET hazine_data (TYPE s3);",
            version,
            "s3://lake/sources/orcid/2026_10/ORCID_2026_10_summaries.tar.gz",
            &["s3://lake/sources/orcid/2026_10/ORCID_2026_10_summaries/part-00000.parquet".into()],
            &counts,
        );
        for part in [
            "SET threads = 8;",
            "CREATE SECRET hazine_data (TYPE s3);",
            "BEGIN;\nDROP TABLE IF EXISTS orcid_2026_10.people;",
            "SELECT * EXCLUDE (error_code, xml)",
            "'s3://lake/sources/orcid/2026_10/ORCID_2026_10_summaries/part-00000.parquet'",
            "WHERE error_code IS NULL AND id IS NOT NULL\n  ORDER BY orcid;",
            "'2026_10' AS version,",
            "1::BIGINT AS people,",
            "COMMIT;\nSELECT count(*) FROM orcid_2026_10.people;",
        ] {
            assert!(sql.contains(part), "{part} missing from\n{sql}");
        }
    }

    #[test]
    fn complete_versions_are_found_newest_first() {
        let versions = parse_catalog(
            "orcid_2025_10,people\norcid_2025_10,release\norcid_2026_10,people\n\
             orcid_2026_10,release\norcid_2027_10,people\norcid,people\norcid_scratch,x\n",
        );
        let names: Vec<String> = versions.iter().map(Version::to_string).collect();
        assert_eq!(
            names,
            ["2026_10", "2025_10"],
            "2027_10 lacks its release table"
        );
        let sql = views_sql(versions[0], &versions);
        assert!(sql.contains(
            "CREATE OR REPLACE VIEW orcid.releases AS\n  FROM orcid_2025_10.release\n  UNION ALL BY NAME FROM orcid_2026_10.release;"
        ), "oldest first:\n{sql}");
        assert!(sql.contains(
            "SELECT r.version, o.* FROM orcid_2026_10.people AS o, orcid_2026_10.release AS r;"
        ));
        assert!(sql.contains("CREATE OR REPLACE VIEW orcid.people AS FROM orcid_2026_10.people;"));
        assert!(
            sql.contains("CREATE OR REPLACE VIEW orcid.release AS FROM orcid_2026_10.release;")
        );
    }
}

//! `hazine retractionwatch`: import the Retraction Watch database into the
//! lake once a month, and point a stable `retractionwatch` schema at the
//! newest import.
//!
//! Crossref publishes the database as one CSV, updated every working day, in
//! <https://gitlab.com/crossref/retraction-watch-data>, without versions. So a
//! version is the date of the last commit that changed the CSV
//! (`2026_11_27`), which GitLab's API reports with the file's SHA-256, and
//! `import` makes one a month: it skips while that commit is less than
//! in a later calendar month than the newest import (`--force` imports anyway).
//! Daily updates (`hazine update --every day`) import every new commit.
//!
//! `import` uses the CSV in commonmeta's cache
//! (`~/.cache/commonmeta/retractionwatch/retraction_watch.csv`, root's and
//! the sudo user's) when it has that commit's SHA-256, or downloads that
//! commit's CSV there. It stores the CSV and its Parquet in the lake's bucket
//! under `sources/retractionwatch/<version>/`, and creates a schema named
//! after the version (`retractionwatch_2026_11_27`) with the tables `notices`
//! (one row per notice: retraction, correction, expression of concern or
//! reinstatement) and `release`. `setup` creates views in the
//! `retractionwatch` schema on the newest (or a chosen) version, and
//! `releases` and `history` views over every imported version.

use std::collections::BTreeMap;
use std::io::BufRead;
use std::path::{Path, PathBuf};
use std::time::Duration;

use serde::Deserialize;

use crate::Error;
use crate::cache;
use crate::day;
use crate::lake::{CSV, Limits, ROW_GROUP_SIZE, Runner, last_count, pairs, register_sql};
use crate::s3::Bucket;
use crate::setup;
use crate::tempdir::TempDir;

/// The schema with views on the tables of the version in use.
pub const VIEW_SCHEMA: &str = "retractionwatch";

/// The prefix of the schemas holding one version each.
const RELEASE_PREFIX: &str = "retractionwatch_";

/// Where in the lake's bucket the CSV and its Parquet go.
const SOURCES: &str = "sources/retractionwatch";

/// The GitLab project, and the CSV's entry in commonmeta's cache (as
/// commonmeta has them).
const PROJECT: &str = "https://gitlab.com/crossref/retraction-watch-data";
const API: &str = "https://gitlab.com/api/v4/projects/crossref%2Fretraction-watch-data";
const CACHE: &str = "retractionwatch";
const FILE: &str = "retraction_watch.csv";

/// How long a downloaded CSV stays in commonmeta's cache, as commonmeta has
/// it: the database changes every working day.
const CACHE_TTL: Duration = Duration::from_secs(24 * 60 * 60);

/// The tables of a version.
const NOTICES: &str = "notices";
const RELEASE: &str = "release";

/// The CSV's columns. Another header is an error, so that a change of the
/// format is noticed rather than lost. (Each line ends in a comma.)
const COLUMNS: [&str; 20] = [
    "Record ID",
    "Title",
    "Subject",
    "Institution",
    "Journal",
    "Publisher",
    "Country",
    "Author",
    "URLS",
    "ArticleType",
    "RetractionDate",
    "RetractionDOI",
    "RetractionPubMedID",
    "OriginalPaperDate",
    "OriginalPaperDOI",
    "OriginalPaperPubMedID",
    "RetractionNature",
    "Reason",
    "Paywalled",
    "Notes",
];

const LINUX_ONLY: &str = "hazine retractionwatch needs Linux (use --output to convert elsewhere)";

/// A version: the day (UTC) of the last commit that changed the CSV.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Version {
    /// Days since 1970-01-01.
    days: i64,
}

impl Version {
    /// `2026_11_30`, as [`Version`] displays (or `2026-11-30`).
    pub fn parse(value: &str) -> Result<Self, Error> {
        let days = day::parse(value).ok_or_else(|| Error::InvalidSetting {
            name: "Retraction Watch version",
            reason: format!("{value:?} is not like 2026_11_30"),
        })?;
        Ok(Version { days })
    }

    fn from_schema(schema: &str) -> Option<Self> {
        Version::parse(schema.strip_prefix(RELEASE_PREFIX)?).ok()
    }

    /// `retractionwatch_2026_11_30`.
    pub fn schema(&self) -> String {
        format!("{RELEASE_PREFIX}{self}")
    }

    /// `2026-11-30`.
    fn iso(&self) -> String {
        day::format(self.days, '-')
    }
}

impl std::fmt::Display for Version {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&day::format(self.days, '_'))
    }
}

/// The CSV as the newest commit that changed it has it.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Remote {
    version: Version,
    commit: String,
    /// `2026-11-27T23:00:10.000+00:00`
    committed: String,
    size: u64,
    sha256: String,
}

impl Remote {
    /// The CSV at this commit.
    fn url(&self) -> String {
        format!("{PROJECT}/-/raw/{}/{FILE}", self.commit)
    }
}

#[derive(Deserialize)]
struct Commit {
    id: String,
    committed_date: String,
}

/// The newest commit from GitLab's list of the CSV's commits.
fn parse_commits(json: &str) -> Result<(String, String, Version), Error> {
    let invalid = |reason: String| Error::Import(format!("GitLab's commits of {FILE}: {reason}"));
    let commits: Vec<Commit> = serde_json::from_str(json).map_err(|e| invalid(e.to_string()))?;
    let commit = commits
        .into_iter()
        .next()
        .ok_or_else(|| invalid("there are none".into()))?;
    let version = commit
        .committed_date
        .get(..10)
        .and_then(|day| Version::parse(day).ok())
        .ok_or_else(|| invalid(format!("the date {:?}", commit.committed_date)))?;
    if commit.id.len() != 40 || !commit.id.bytes().all(|b| b.is_ascii_hexdigit()) {
        return Err(invalid(format!("the id {:?}", commit.id)));
    }
    Ok((commit.id, commit.committed_date, version))
}

/// The newest commit that changed the CSV, and the CSV's size and SHA-256
/// there, from GitLab's API.
fn remote() -> Result<Remote, Error> {
    let failed = |e: &dyn std::fmt::Display| Error::Import(format!("asking GitLab: {e}"));
    crate::tls::init();
    let client = commonmeta::blocking_client_builder()
        .user_agent(concat!("hazine/", env!("CARGO_PKG_VERSION")))
        .build()
        .map_err(|e| failed(&e))?;
    let json = client
        .get(format!(
            "{API}/repository/commits?path={FILE}&ref_name=main&per_page=1"
        ))
        .send()
        .and_then(|response| response.error_for_status())
        .and_then(|response| response.text())
        .map_err(|e| failed(&e))?;
    let (commit, committed, version) = parse_commits(&json)?;
    // The file's metadata only: its content comes base64-encoded otherwise.
    let response = client
        .head(format!("{API}/repository/files/{FILE}?ref={commit}"))
        .send()
        .and_then(|response| response.error_for_status())
        .map_err(|e| failed(&e))?;
    let header = |name: &str| {
        response
            .headers()
            .get(name)
            .and_then(|value| value.to_str().ok())
            .map(str::to_string)
            .ok_or_else(|| failed(&format!("{FILE} at {commit} has no {name}")))
    };
    let size = header("x-gitlab-size")?
        .parse()
        .map_err(|e| failed(&format!("x-gitlab-size: {e}")))?;
    let sha256 = header("x-gitlab-content-sha256")?.to_ascii_lowercase();
    Ok(Remote {
        version,
        commit,
        committed,
        size,
        sha256,
    })
}

fn sha256_of(path: &Path) -> Result<String, Error> {
    let mut context = ring::digest::Context::new(&ring::digest::SHA256);
    let mut reader = std::io::BufReader::with_capacity(1 << 20, std::fs::File::open(path)?);
    loop {
        let buffer = reader.fill_buf()?;
        if buffer.is_empty() {
            break;
        }
        context.update(buffer);
        let read = buffer.len();
        reader.consume(read);
    }
    Ok(context
        .finish()
        .as_ref()
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect())
}

/// Whether the file at `path` is the remote CSV.
fn is_remote(path: &Path, remote: &Remote) -> Result<bool, Error> {
    Ok(std::fs::metadata(path)?.len() == remote.size && sha256_of(path)? == remote.sha256)
}

/// The CSV on this host.
#[derive(Debug, Clone)]
struct Local {
    path: PathBuf,
    size: u64,
}

/// The remote CSV on this host: `file`, which must be it; or a copy in a
/// cache that is it, else (with `download`) downloaded into commonmeta's
/// cache. `None` when no copy is it and `download` is off.
fn find_file(remote: &Remote, file: Option<&Path>, download: bool) -> Result<Option<Local>, Error> {
    let found = |path: PathBuf| Local {
        size: remote.size,
        path,
    };
    if let Some(file) = file {
        if !file.is_file() || !is_remote(file, remote)? {
            return Err(Error::InvalidSetting {
                name: "--file",
                reason: format!(
                    "{} is not the CSV of the newest commit ({}, {}); hazine imports only that",
                    file.display(),
                    &remote.commit[..8],
                    remote.version.iso()
                ),
            });
        }
        return Ok(Some(found(file.to_path_buf())));
    }
    for path in cache::dirs(CACHE).into_iter().map(|dir| dir.join(FILE)) {
        if path.is_file() && is_remote(&path, remote)? {
            return Ok(Some(found(path)));
        }
    }
    if !download {
        return Ok(None);
    }
    // Another day's copy in commonmeta's cache would be taken as fresh.
    let cached = commonmeta::io_utils::cache_dir(CACHE).join(FILE);
    if cached.is_file() {
        std::fs::remove_file(&cached)?;
    }
    tracing::info!(url = %remote.url(), "downloading the Retraction Watch database");
    let (path, _) = commonmeta::io_utils::ensure_cached_path(&remote.url(), CACHE, FILE, CACHE_TTL)
        .map_err(|e| Error::Import(format!("downloading {FILE}: {e}")))?;
    if !is_remote(&path, remote)? {
        return Err(Error::Import(format!(
            "{} from GitLab does not have the SHA-256 GitLab lists; try again",
            path.display()
        )));
    }
    Ok(Some(found(path)))
}

/// The CSV has the header hazine knows.
fn check_header(path: &Path) -> Result<(), Error> {
    let mut header = String::new();
    std::io::BufReader::new(std::fs::File::open(path)?).read_line(&mut header)?;
    let header = header.trim_start_matches('\u{feff}').trim_end();
    let columns: Vec<&str> = header.trim_end_matches(',').split(',').collect();
    if columns != COLUMNS {
        return Err(Error::Import(format!(
            "{} has the columns {header:?}, not those hazine knows ({}): has the format changed?",
            path.display(),
            COLUMNS.join(",")
        )));
    }
    Ok(())
}

fn sql_str(value: &str) -> String {
    value.replace('\'', "''")
}

/// SQL that converts the CSV at `csv` to the Parquet file `parquet` (a URL or
/// a path): snake_case names, lists for the `;`-separated cells, dates,
/// lowercased DOIs (none for `unavailable`), no PubMed id for 0, and
/// `paywalled` as a boolean (none for `Unknown`).
fn convert_sql(csv: &Path, parquet: &str) -> String {
    let list = |column: &str, name: &str| {
        format!(
            "list_filter(list_transform(string_split(\"{column}\", ';'), lambda s: trim(s)), \
             lambda s: s <> '') AS {name}"
        )
    };
    let doi = |column: &str, name: &str| {
        format!(
            "CASE WHEN regexp_matches(lower(trim(\"{column}\")), '^10\\.\\d{{4,9}}/\\S+$') \
             THEN lower(trim(\"{column}\")) END AS {name}"
        )
    };
    let date = |column: &str, name: &str| {
        format!("strptime(\"{column}\", '%m/%d/%Y %H:%M')::DATE AS {name}")
    };
    let pubmed = |column: &str, name: &str| format!("nullif(\"{column}\"::BIGINT, 0) AS {name}");
    let text = |column: &str, name: &str| format!("nullif(trim(\"{column}\"), '') AS {name}");
    let columns = [
        "\"Record ID\"::BIGINT AS record_id".to_string(),
        text("Title", "title"),
        list("Subject", "subjects"),
        list("Institution", "institutions"),
        text("Journal", "journal"),
        text("Publisher", "publisher"),
        list("Country", "countries"),
        list("Author", "authors"),
        list("URLS", "urls"),
        list("ArticleType", "article_types"),
        date("RetractionDate", "retraction_date"),
        doi("RetractionDOI", "retraction_doi"),
        pubmed("RetractionPubMedID", "retraction_pubmed_id"),
        date("OriginalPaperDate", "original_paper_date"),
        doi("OriginalPaperDOI", "original_paper_doi"),
        pubmed("OriginalPaperPubMedID", "original_paper_pubmed_id"),
        text("RetractionNature", "nature"),
        "list_filter(list_transform(string_split(\"Reason\", ';'), \
             lambda s: trim(ltrim(trim(s), '+'))), lambda s: s <> '') AS reasons"
            .to_string(),
        "CASE \"Paywalled\" WHEN 'Yes' THEN true WHEN 'No' THEN false END AS paywalled".to_string(),
        text("Notes", "notes"),
    ];
    format!(
        "COPY (\n  SELECT\n    {}\n  FROM read_csv('{}', header = true, all_varchar = true)\n  \
         ORDER BY original_paper_doi, record_id\n\
         ) TO '{}' (FORMAT parquet, COMPRESSION zstd, ROW_GROUP_SIZE {ROW_GROUP_SIZE});\n",
        columns.join(",\n    "),
        sql_str(&csv.display().to_string()),
        sql_str(parquet)
    )
}

/// What an import stored, for the `release` table.
struct Imported {
    remote: Remote,
    /// The CSV the service account reads.
    csv: PathBuf,
    source: String,
    parquet: String,
}

/// SQL that converts the CSV to Parquet in the bucket, (re)creates the
/// version's tables from it in one transaction, and prints the row count of
/// `notices`.
fn import_sql(limits: &Limits, secret: &str, imported: &Imported) -> String {
    let version = imported.remote.version;
    let schema = version.schema();
    format!(
        "{CSV}SET threads = {threads};\n\
         SET memory_limit = '{memory}';\n\
         SET temp_directory = '{home}/tmp';\n\
         LOAD httpfs;\n\
         {secret}\n\
         {convert}\
         CREATE SCHEMA IF NOT EXISTS {schema};\n\
         BEGIN;\n\
         DROP TABLE IF EXISTS {schema}.{NOTICES};\n\
         DROP TABLE IF EXISTS {schema}.{RELEASE};\n\
         {register}\
         CREATE TABLE {schema}.{RELEASE} AS SELECT\n  \
           '{version}' AS version,\n  \
           '{commit}' AS commit,\n  \
           '{committed}'::TIMESTAMPTZ AS committed_at,\n  \
           '{url}' AS source,\n  \
           count(*) AS notices,\n  \
           count(*) FILTER (WHERE nature = 'Retraction') AS retractions,\n  \
           count(*) FILTER (WHERE nature = 'Correction') AS corrections,\n  \
           count(*) FILTER (WHERE nature = 'Expression of concern') AS expressions_of_concern,\n  \
           count(*) FILTER (WHERE nature = 'Reinstatement') AS reinstatements,\n  \
           max(retraction_date) AS latest_notice,\n  \
           ['{source}'] AS source_files,\n  \
           ['{parquet}'] AS parquet_files,\n  \
           now() AS imported_at\n  \
           FROM {schema}.{NOTICES};\n\
         COMMIT;\n\
         SELECT count(*) FROM {schema}.{NOTICES};\n",
        threads = limits.threads,
        memory = sql_str(&limits.memory_limit),
        home = setup::HOME,
        convert = convert_sql(&imported.csv, &imported.parquet),
        register = register_sql(&schema, NOTICES, &imported.parquet),
        commit = imported.remote.commit,
        committed = sql_str(&imported.remote.committed),
        url = sql_str(&imported.remote.url()),
        source = sql_str(&imported.source),
        parquet = sql_str(&imported.parquet),
    )
}

/// SQL that prints `schema,table` for every table in a version schema.
fn catalog_sql() -> String {
    format!(
        "{CSV}SELECT table_schema, table_name FROM information_schema.tables\n\
         WHERE table_schema LIKE '{RELEASE_PREFIX}%' AND table_type = 'BASE TABLE';\n"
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

/// Whether `version` is due: none is imported, or it is from a later
/// calendar month than the newest import, or updates run daily. Otherwise
/// the day the next one is.
fn due(
    newest: Option<Version>,
    version: Version,
    every: crate::update::Every,
) -> Result<(), Version> {
    match newest {
        _ if every == crate::update::Every::Day => Ok(()),
        Some(newest) if day::month_of(version.days) <= day::month_of(newest.days) => Err(Version {
            days: day::next_month(newest.days),
        }),
        _ => Ok(()),
    }
}

/// SQL that points the views in [`VIEW_SCHEMA`] at `version`'s tables, and
/// unions every imported version in `releases` and `history`.
fn views_sql(version: &Version, imported: &[Version]) -> String {
    let schema = version.schema();
    let mut sql = format!("BEGIN;\nCREATE SCHEMA IF NOT EXISTS {VIEW_SCHEMA};\n");
    for table in [NOTICES, RELEASE] {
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
        union(&|s| format!(
            "SELECT r.version, r.committed_at, n.* FROM {s}.{NOTICES} AS n, {s}.{RELEASE} AS r"
        ))
    ));
    sql.push_str("COMMIT;\n");
    sql
}

/// What `hazine retractionwatch import` was asked to do.
#[derive(Debug, Clone, Default)]
pub struct ImportOptions {
    /// A CSV to import, which must be the newest commit's. Without,
    /// commonmeta's cache.
    pub file: Option<PathBuf>,
    /// Import, though the newest commit is from the newest import's calendar
    /// month, or is imported.
    pub force: bool,
    /// How often updates run: monthly, one commit a month; daily, every new
    /// commit.
    pub every: crate::update::Every,
    /// Only write the Parquet file here; no lake.
    pub output: Option<PathBuf>,
    pub dry_run: bool,
}

/// Import the Retraction Watch database into the lake, once a month (or, for
/// daily updates, each new commit).
/// Blocking: call it in `spawn_blocking` (the S3 client needs the Tokio
/// runtime around it).
pub fn import(options: ImportOptions) -> Result<(), Error> {
    let remote = remote()?;
    let version = remote.version;
    let schema = version.schema();
    tracing::info!(%version, commit = %remote.commit, %schema, "Retraction Watch database");

    if options.dry_run {
        match find_file(&remote, options.file.as_deref(), false)? {
            Some(local) => {
                check_header(&local.path)?;
                println!(
                    "version {version}: {} ({:.1} MB)",
                    local.path.display(),
                    local.size as f64 / 1e6
                );
            }
            None => println!(
                "version {version}: not on this host; would download {}",
                remote.url()
            ),
        }
        println!(
            "would store it and its Parquet in <bucket>/{SOURCES}/{version}/, and create \
             {schema}.{NOTICES} and {schema}.{RELEASE}, unless the newest import is from the \
             same calendar month (--force imports anyway); then: hazine retractionwatch setup"
        );
        return Ok(());
    }

    if let Some(output) = &options.output {
        let local = find_file(&remote, options.file.as_deref(), true)?.expect("downloads");
        check_header(&local.path)?;
        let dir = output.join(version.to_string());
        std::fs::create_dir_all(&dir)?;
        let parquet = dir.join(format!("{NOTICES}.parquet"));
        Runner::Local.run(
            false,
            &convert_sql(&local.path, &parquet.display().to_string()),
        )?;
        tracing::info!(%version, file = %parquet.display(), "wrote");
        return Ok(());
    }

    let runner = Runner::service(LINUX_ONLY)?;
    let imported = parse_catalog(&runner.run(true, &catalog_sql())?);
    if imported.contains(&version) && !options.force {
        tracing::info!(%schema, "this version is imported already (--force imports it again)");
        return Ok(());
    }
    if !options.force
        && let Err(next) = due(imported.first().copied(), version, options.every)
    {
        tracing::info!(
            newest = %imported[0],
            next = %next.iso(),
            "the newest import is from this calendar month; the next is due from then \
             (--force imports now)"
        );
        return Ok(());
    }
    let local = find_file(&remote, options.file.as_deref(), true)?.expect("downloads");
    check_header(&local.path)?;

    let limits = Limits::new(None, None)?;
    let secret = crate::lake::installed_data_secret()?;
    let bucket = Bucket::from_env(
        |name| runner.env(name).map(str::to_string),
        crate::lake::installed_use_ssl()?,
    )?;
    let prefix = format!("{SOURCES}/{version}");
    let key = format!("{prefix}/{FILE}");
    if bucket.size(&key)? != Some(local.size) {
        bucket.upload(&local.path, &key)?;
        verify_size(&bucket, &key, local.size)?;
    }
    tracing::info!(file = %local.path.display(), to = %bucket.url(&key), "stored the original");

    // The service account reads a copy in a directory of its own, and DuckDB
    // writes the Parquet to the bucket.
    let account = runner.account().ok_or(Error::Unsupported(LINUX_ONLY))?;
    let dir = TempDir::new_in(&Path::new(setup::HOME).join("tmp"))?;
    let csv = dir.path().join(FILE);
    std::fs::copy(&local.path, &csv)?;
    for path in [dir.path(), &csv] {
        account.chown(path)?;
    }
    let stored = Imported {
        remote: remote.clone(),
        csv,
        source: bucket.url(&key),
        // A new name each import: DuckLake owns the file it registers.
        parquet: bucket.url(&format!(
            "{prefix}/{NOTICES}-{}.parquet",
            crate::day::stamp(std::time::SystemTime::now())
        )),
    };
    tracing::info!(%schema, "converting and creating the tables");
    let output = runner.run(true, &import_sql(&limits, &secret, &stored))?;
    let rows = last_count(&output)
        .filter(|rows| *rows > 0)
        .ok_or_else(|| {
            Error::Import(format!(
                "{schema}.{NOTICES} has no rows; is {} empty? Rerun with --force",
                local.path.display()
            ))
        })?;
    tracing::info!(
        %schema,
        notices = rows,
        "Retraction Watch imported; point the {VIEW_SCHEMA} views at it with: \
         hazine retractionwatch setup"
    );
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

/// What `hazine retractionwatch setup` was asked to do.
#[derive(Debug, Clone, Default)]
pub struct SetupOptions {
    /// The version to use, e.g. `2026_11_30`; the newest imported without.
    pub release: Option<String>,
    pub dry_run: bool,
}

/// Point the views in the `retractionwatch` schema at an imported version.
pub fn setup(options: SetupOptions) -> Result<(), Error> {
    let runner = Runner::service(LINUX_ONLY)?;
    let versions = parse_catalog(&runner.run(true, &catalog_sql())?);
    let Some(newest) = versions.first() else {
        return Err(Error::InvalidSetting {
            name: "Retraction Watch",
            reason: "no version is imported; run hazine retractionwatch import first".into(),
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
        None => *newest,
    };
    let sql = views_sql(&version, &versions);
    if options.dry_run {
        print!("{sql}");
        return Ok(());
    }
    runner.run(true, &sql)?;
    tracing::info!(
        %version,
        schema = %version.schema(),
        imported = versions.len(),
        "the {VIEW_SCHEMA} schema now shows this version, e.g. FROM {VIEW_SCHEMA}.{NOTICES}; \
         {VIEW_SCHEMA}.history and {VIEW_SCHEMA}.releases hold every imported version"
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn versions_are_commit_days() {
        let v = Version::parse("2026_11_27").unwrap();
        assert_eq!(Version::parse("2026-11-27").unwrap(), v);
        assert_eq!(v.to_string(), "2026_11_27");
        assert_eq!(v.schema(), "retractionwatch_2026_11_27");
        assert_eq!(v.iso(), "2026-11-27");
        assert_eq!(Version::from_schema("retractionwatch_2026_11_27"), Some(v));
        assert_eq!(
            Version::parse("2000_02_29").unwrap().to_string(),
            "2000_02_29"
        );
        for bad in [
            "2026_02_30",
            "2026_13_01",
            "2026_11",
            "26_11_27",
            "2026_11_27_x",
        ] {
            assert!(Version::parse(bad).is_err(), "{bad}");
        }
        assert_eq!(Version::from_schema("retractionwatch"), None);
    }

    #[test]
    fn imports_are_monthly() {
        let day = |s| Version::parse(s).unwrap();
        assert_eq!(due(None, day("2026_11_27"), Default::default()), Ok(()));
        assert_eq!(
            due(
                Some(day("2026_11_10")),
                day("2026_11_27"),
                Default::default()
            ),
            Err(day("2026_12_01")),
            "the same month"
        );
        assert_eq!(
            due(
                Some(day("2026_10_28")),
                day("2026_11_02"),
                Default::default()
            ),
            Ok(())
        );
        assert_eq!(
            due(
                Some(day("2027_02_02")),
                day("2027_03_02"),
                Default::default()
            ),
            Ok(()),
            "a 28-day February is a month"
        );
        assert_eq!(
            due(
                Some(day("2026_11_10")),
                day("2026_11_27"),
                crate::update::Every::Day
            ),
            Ok(()),
            "daily updates import every commit"
        );
    }

    const COMMITS: &str = r#"[{"id": "4f07abf128fccab0bf2810a59d24dc20ebfe03a7",
        "short_id": "4f07abf1", "title": "Retraction Watch data for 2026-11-27",
        "committed_date": "2026-11-27T23:00:10.000+00:00"}]"#;

    fn remote(sha256: &str, size: u64) -> Remote {
        let (commit, committed, version) = parse_commits(COMMITS).unwrap();
        Remote {
            version,
            commit,
            committed,
            size,
            sha256: sha256.into(),
        }
    }

    #[test]
    fn the_version_is_the_newest_commit() {
        let remote = remote("", 0);
        assert_eq!(remote.version.to_string(), "2026_11_27");
        assert_eq!(
            remote.url(),
            "https://gitlab.com/crossref/retraction-watch-data/-/raw/\
             4f07abf128fccab0bf2810a59d24dc20ebfe03a7/retraction_watch.csv"
        );
        assert!(parse_commits("[]").is_err());
        assert!(
            parse_commits(r#"[{"id": "x", "committed_date": "2026-11-27T23:00:10Z"}]"#).is_err()
        );
        assert!(parse_commits(r#"{"message": "404 Project Not Found"}"#).is_err());
    }

    const HEADER: &str = "Record ID,Title,Subject,Institution,Journal,Publisher,Country,Author,\
                          URLS,ArticleType,RetractionDate,RetractionDOI,RetractionPubMedID,\
                          OriginalPaperDate,OriginalPaperDOI,OriginalPaperPubMedID,\
                          RetractionNature,Reason,Paywalled,Notes,";

    #[test]
    fn a_file_must_be_the_newest_commits_with_the_known_header() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join(FILE);
        let content = format!("{HEADER}\r\n1,x\n");
        std::fs::write(&path, &content).unwrap();
        check_header(&path).unwrap();
        let sha256 = sha256_of(&path).unwrap();
        assert_eq!(sha256_of(&path).unwrap().len(), 64);
        let found = find_file(&remote(&sha256, content.len() as u64), Some(&path), false)
            .unwrap()
            .unwrap();
        assert_eq!(found.path, path);
        assert!(
            find_file(
                &remote(&"0".repeat(64), content.len() as u64),
                Some(&path),
                false
            )
            .is_err(),
            "another commit's"
        );
        assert!(
            find_file(
                &remote(&sha256, 1),
                Some(&dir.path().join("none.csv")),
                false
            )
            .is_err()
        );
        std::fs::write(&path, format!("{HEADER}NewColumn,\n")).unwrap();
        assert!(check_header(&path).is_err());
        let empty = dir.path().join("empty");
        std::fs::write(&empty, "").unwrap();
        assert_eq!(
            sha256_of(&empty).unwrap(),
            "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
        );
    }

    #[test]
    fn the_import_converts_then_creates_the_tables() {
        let limits = Limits {
            threads: 2,
            memory_limit: "2GB".into(),
        };
        let url = |name: &str| format!("s3://lake/sources/retractionwatch/2026_11_27/{name}");
        let imported = Imported {
            remote: remote("ab", 1),
            csv: "/var/lib/hazine/tmp/hazine-x/retraction_watch.csv".into(),
            source: url(FILE),
            parquet: url("notices.parquet"),
        };
        let sql = import_sql(&limits, "CREATE SECRET hazine_data (TYPE s3);", &imported);
        assert!(sql.find("COPY (").unwrap() < sql.find("BEGIN;").unwrap());
        for part in [
            "FROM read_csv('/var/lib/hazine/tmp/hazine-x/retraction_watch.csv', header = true, all_varchar = true)",
            "TO 's3://lake/sources/retractionwatch/2026_11_27/notices.parquet' (FORMAT parquet",
            "strptime(\"RetractionDate\", '%m/%d/%Y %H:%M')::DATE AS retraction_date",
            "'^10\\.\\d{4,9}/\\S+$') THEN lower(trim(\"OriginalPaperDOI\")) END AS original_paper_doi",
            "nullif(\"RetractionPubMedID\"::BIGINT, 0) AS retraction_pubmed_id",
            "ORDER BY original_paper_doi, record_id\n) TO 's3://lake/sources/retractionwatch/\
             2026_11_27/notices.parquet' (FORMAT parquet, COMPRESSION zstd, ROW_GROUP_SIZE 100000);",
            "CREATE TABLE retractionwatch_2026_11_27.notices AS FROM read_parquet(\
             's3://lake/sources/retractionwatch/2026_11_27/notices.parquet') LIMIT 0;\n\
             CALL ducklake_add_data_files(current_database(), 'notices', \
             's3://lake/sources/retractionwatch/2026_11_27/notices.parquet', \
             schema => 'retractionwatch_2026_11_27');",
            "'2026_11_27' AS version,",
            "'4f07abf128fccab0bf2810a59d24dc20ebfe03a7' AS commit,",
            "'2026-11-27T23:00:10.000+00:00'::TIMESTAMPTZ AS committed_at,",
            "COMMIT;\nSELECT count(*) FROM retractionwatch_2026_11_27.notices;",
        ] {
            assert!(sql.contains(part), "{part} missing from\n{sql}");
        }
    }

    #[test]
    fn complete_versions_are_found_newest_first() {
        let versions = parse_catalog(
            "retractionwatch_2026_11_27,notices\nretractionwatch_2026_11_27,release\n\
             retractionwatch_2026_10_28,notices\nretractionwatch_2026_10_28,release\n\
             retractionwatch_2026_12_01,notices\nretractionwatch,notices\n",
        );
        let names: Vec<String> = versions.iter().map(Version::to_string).collect();
        assert_eq!(names, ["2026_11_27", "2026_10_28"]);
        let sql = views_sql(&versions[0], &versions);
        assert!(sql.contains(
            "CREATE OR REPLACE VIEW retractionwatch.notices AS FROM retractionwatch_2026_11_27.notices;"
        ));
        assert!(sql.contains(
            "SELECT r.version, r.committed_at, n.* FROM retractionwatch_2026_10_28.notices AS n, \
             retractionwatch_2026_10_28.release AS r\n  UNION ALL BY NAME SELECT"
        ));
    }
}

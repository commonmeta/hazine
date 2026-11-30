//! `hazine pubmed`: import NCBI's PMC article ids (`PMC-ids.csv.gz`) into
//! the lake, and point a stable `pubmed` schema at the newest import.
//!
//! NCBI publishes the file daily (<https://pmc.ncbi.nlm.nih.gov/tools/ftp/>),
//! one row per PMC article with its PMCID, PMID, DOI, manuscript id and
//! citation, and without versions. So a version is the day the file was last
//! modified, as NCBI's server reports it (`2026_11_29`).
//!
//! `import` uses the file in commonmeta's cache
//! (`~/.cache/commonmeta/pubmed/PMC-ids.csv.gz`, root's and the sudo user's)
//! when it is that version's (by size and date), or downloads it there. It
//! stores the file and its Parquet in the lake's bucket under
//! `sources/pubmed/<version>/`, and creates a schema named after the version
//! (`pubmed_2026_11_29`) with the tables `articles` and `release`. `setup`
//! creates views in the `pubmed` schema on the newest (or a chosen) version,
//! and `releases` and `history` views over every imported version.

use std::collections::BTreeMap;
use std::io::BufRead;
use std::path::{Path, PathBuf};

use commonmeta::pubmed::{PMC_IDS_CACHE_KEY as FILE, PMC_IDS_URL as URL};

use crate::Error;
use crate::cache;
use crate::day;
use crate::lake::{CSV, Limits, ROW_GROUP_SIZE, Runner, last_count, pairs, register_sql};
use crate::s3::Bucket;
use crate::setup;
use crate::tempdir::TempDir;

/// The schema with views on the tables of the version in use.
pub const VIEW_SCHEMA: &str = "pubmed";

/// The prefix of the schemas holding one version each.
const RELEASE_PREFIX: &str = "pubmed_";

/// Where in the lake's bucket the file and its Parquet go.
const SOURCES: &str = "sources/pubmed";

/// commonmeta's cache namespace for the file.
const CACHE: &str = "pubmed";

/// The tables of a version.
const ARTICLES: &str = "articles";
const RELEASE: &str = "release";

/// The file's columns. Another header is an error, so that a change of the
/// format is noticed rather than lost.
const COLUMNS: [&str; 12] = [
    "Journal Title",
    "ISSN",
    "eISSN",
    "Year",
    "Volume",
    "Issue",
    "Page",
    "DOI",
    "PMCID",
    "PMID",
    "Manuscript Id",
    "Release Date",
];

const LINUX_ONLY: &str = "hazine pubmed needs Linux (use --output to convert elsewhere)";

/// A version: the day (UTC) NCBI last modified the file.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Version {
    /// Days since 1970-01-01.
    days: i64,
}

impl Version {
    /// `2026_11_29`, as [`Version`] displays (or `2026-11-29`).
    pub fn parse(value: &str) -> Result<Self, Error> {
        let days = day::parse(value).ok_or_else(|| Error::InvalidSetting {
            name: "PubMed version",
            reason: format!("{value:?} is not like 2026_11_29"),
        })?;
        Ok(Version { days })
    }

    fn from_schema(schema: &str) -> Option<Self> {
        Version::parse(schema.strip_prefix(RELEASE_PREFIX)?).ok()
    }

    /// `pubmed_2026_11_29`.
    pub fn schema(&self) -> String {
        format!("{RELEASE_PREFIX}{self}")
    }

    /// `2026-11-29`.
    fn iso(&self) -> String {
        day::format(self.days, '-')
    }
}

impl std::fmt::Display for Version {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&day::format(self.days, '_'))
    }
}

/// The file as NCBI's server has it now.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Remote {
    version: Version,
    /// `Sun, 29 Nov 2026 10:03:36 GMT`
    last_modified: String,
    size: u64,
}

/// The remote file from the `Last-Modified` and `Content-Length` of a HEAD
/// request.
fn parse_remote(last_modified: Option<&str>, length: Option<&str>) -> Result<Remote, Error> {
    let invalid = |what: &str, value: Option<&str>| {
        Error::Import(format!("NCBI's {what} of {FILE}: {value:?}"))
    };
    let days = last_modified
        .and_then(day::from_http_date)
        .ok_or_else(|| invalid("Last-Modified", last_modified))?;
    let size = length
        .and_then(|length| length.parse().ok())
        .filter(|size| *size > 0)
        .ok_or_else(|| invalid("Content-Length", length))?;
    Ok(Remote {
        version: Version { days },
        last_modified: last_modified.unwrap_or_default().to_string(),
        size,
    })
}

/// The file as NCBI's server has it now.
fn remote() -> Result<Remote, Error> {
    let failed = |e: &dyn std::fmt::Display| Error::Import(format!("asking NCBI for {URL}: {e}"));
    crate::tls::init();
    let response = commonmeta::blocking_client_builder()
        .user_agent(concat!("hazine/", env!("CARGO_PKG_VERSION")))
        .build()
        .and_then(|client| client.head(URL).send())
        .and_then(|response| response.error_for_status())
        .map_err(|e| failed(&e))?;
    let header = |name: &str| {
        response
            .headers()
            .get(name)
            .and_then(|value| value.to_str().ok())
    };
    parse_remote(header("last-modified"), header("content-length"))
}

/// The file on this host.
#[derive(Debug, Clone)]
struct Local {
    path: PathBuf,
    size: u64,
}

/// Whether the file at `path` is the remote one: its size, and written on
/// or after the day NCBI modified it.
fn is_remote(path: &Path, remote: &Remote) -> Result<bool, Error> {
    let metadata = std::fs::metadata(path)?;
    let written = metadata
        .modified()?
        .duration_since(std::time::UNIX_EPOCH)
        .map(|age| (age.as_secs() / 86_400) as i64)
        .unwrap_or(0);
    Ok(metadata.len() == remote.size && written >= remote.version.days)
}

/// The remote file on this host: `file`, which must have its size; or a copy
/// in a cache that is it, else (with `download`) downloaded into
/// commonmeta's cache. `None` when no copy is it and `download` is off.
fn find_file(remote: &Remote, file: Option<&Path>, download: bool) -> Result<Option<Local>, Error> {
    let found = |path: PathBuf| Local {
        size: remote.size,
        path,
    };
    if let Some(file) = file {
        let size = std::fs::metadata(file).map(|m| m.len()).ok();
        if size != Some(remote.size) {
            return Err(Error::InvalidSetting {
                name: "--file",
                reason: format!(
                    "{} has {} bytes, NCBI's {FILE} of {} has {}: hazine imports only that",
                    file.display(),
                    size.map_or("no".into(), |s| s.to_string()),
                    remote.version.iso(),
                    remote.size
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
    let dir = commonmeta::io_utils::cache_dir(CACHE);
    std::fs::create_dir_all(&dir)?;
    let path = dir.join(FILE);
    let partial = dir.join(format!("{FILE}.part"));
    tracing::info!(
        url = URL,
        mb = format!("{:.0}", remote.size as f64 / 1e6),
        "downloading from NCBI"
    );
    commonmeta::io_utils::download_file_to_path(URL, &partial)
        .map_err(|e| Error::Import(format!("downloading {FILE}: {e}")))?;
    let size = std::fs::metadata(&partial)?.len();
    if size != remote.size {
        std::fs::remove_file(&partial)?;
        return Err(Error::Import(format!(
            "{URL} gave {size} bytes, not the {} it listed: changed meanwhile? Try again",
            remote.size
        )));
    }
    std::fs::rename(&partial, &path)?;
    Ok(Some(found(path)))
}

/// The file has the header hazine knows.
fn check_header(path: &Path) -> Result<(), Error> {
    let mut header = String::new();
    std::io::BufReader::new(flate2::read::GzDecoder::new(std::fs::File::open(path)?))
        .read_line(&mut header)
        .map_err(|e| Error::Import(format!("{}: {e}", path.display())))?;
    let header = header.trim_start_matches('\u{feff}').trim_end();
    let columns: Vec<&str> = header.split(',').collect();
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

/// SQL that converts the gzipped CSV at `csv` to the Parquet file `parquet`
/// (a URL or a path): snake_case names, the year and PMID as numbers, the
/// DOI lowercased (none when it isn't one), and `Release Date` split into
/// `live` and the embargo's `release_date`.
fn convert_sql(csv: &Path, parquet: &str) -> String {
    let text = |column: &str, name: &str| format!("nullif(trim(\"{column}\"), '') AS {name}");
    let columns = [
        text("Journal Title", "journal"),
        text("ISSN", "issn"),
        text("eISSN", "eissn"),
        "\"Year\"::INTEGER AS year".to_string(),
        text("Volume", "volume"),
        text("Issue", "issue"),
        text("Page", "page"),
        "CASE WHEN regexp_matches(lower(trim(\"DOI\")), '^10\\.\\d{4,9}/\\S+$') \
         THEN lower(trim(\"DOI\")) END AS doi"
            .to_string(),
        "\"PMCID\" AS pmcid".to_string(),
        "\"PMID\"::BIGINT AS pmid".to_string(),
        text("Manuscript Id", "manuscript_id"),
        "\"Release Date\" = 'live' AS live".to_string(),
        "TRY_CAST(\"Release Date\" AS DATE) AS release_date".to_string(),
    ];
    format!(
        "COPY (\n  SELECT\n    {}\n  FROM read_csv('{}', header = true, all_varchar = true, \
         delim = ',', quote = '\"', escape = '\"', compression = 'gzip')\n  \
         ORDER BY doi, pmcid\n\
         ) TO '{}' (FORMAT parquet, COMPRESSION zstd, ROW_GROUP_SIZE {ROW_GROUP_SIZE});\n",
        columns.join(",\n    "),
        sql_str(&csv.display().to_string()),
        sql_str(parquet)
    )
}

/// What an import stored, for the `release` table.
struct Imported {
    remote: Remote,
    /// The file the service account reads.
    csv: PathBuf,
    source: String,
    parquet: String,
}

/// SQL that converts the file to Parquet in the bucket, (re)creates the
/// version's tables from it in one transaction, and prints the row count of
/// `articles`.
fn import_sql(limits: &Limits, secret: &str, imported: &Imported) -> String {
    let version = imported.remote.version;
    let schema = version.schema();
    format!(
        "{CSV}SET threads = {threads};\n\
         SET memory_limit = '{memory}';\n\
         SET preserve_insertion_order = false;\n\
         SET temp_directory = '{home}/tmp';\n\
         LOAD httpfs;\n\
         {secret}\n\
         {convert}\
         CREATE SCHEMA IF NOT EXISTS {schema};\n\
         BEGIN;\n\
         DROP TABLE IF EXISTS {schema}.{ARTICLES};\n\
         DROP TABLE IF EXISTS {schema}.{RELEASE};\n\
         {register}\
         CREATE TABLE {schema}.{RELEASE} AS SELECT\n  \
           '{version}' AS version,\n  \
           DATE '{date}' AS modified_date,\n  \
           '{last_modified}' AS last_modified,\n  \
           '{URL}' AS source,\n  \
           count(*) AS articles,\n  \
           count(pmid) AS with_pmid,\n  \
           count(doi) AS with_doi,\n  \
           count(manuscript_id) AS with_manuscript_id,\n  \
           count(*) FILTER (WHERE NOT live) AS embargoed,\n  \
           ['{source}'] AS source_files,\n  \
           ['{parquet}'] AS parquet_files,\n  \
           now() AS imported_at\n  \
           FROM {schema}.{ARTICLES};\n\
         COMMIT;\n\
         SELECT count(*) FROM {schema}.{ARTICLES};\n",
        threads = limits.threads,
        memory = sql_str(&limits.memory_limit),
        home = setup::HOME,
        convert = convert_sql(&imported.csv, &imported.parquet),
        register = register_sql(&schema, ARTICLES, &imported.parquet),
        date = version.iso(),
        last_modified = sql_str(&imported.remote.last_modified),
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

/// SQL that points the views in [`VIEW_SCHEMA`] at `version`'s tables, and
/// unions every imported version in `releases` and `history`.
fn views_sql(version: &Version, imported: &[Version]) -> String {
    let schema = version.schema();
    let mut sql = format!("BEGIN;\nCREATE SCHEMA IF NOT EXISTS {VIEW_SCHEMA};\n");
    for table in [ARTICLES, RELEASE] {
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
            "SELECT r.version, r.modified_date, a.* FROM {s}.{ARTICLES} AS a, {s}.{RELEASE} AS r"
        ))
    ));
    sql.push_str("COMMIT;\n");
    sql
}

/// What `hazine pubmed import` was asked to do.
#[derive(Debug, Clone, Default)]
pub struct ImportOptions {
    /// A PMC-ids.csv.gz to import, which must be NCBI's current one (by
    /// size). Without, commonmeta's cache.
    pub file: Option<PathBuf>,
    /// Import again, though this version is imported.
    pub force: bool,
    pub threads: Option<usize>,
    pub memory_limit: Option<String>,
    /// Only write the Parquet file here; no lake.
    pub output: Option<PathBuf>,
    pub dry_run: bool,
}

/// Import NCBI's PMC ids into the lake. Blocking: call it in
/// `spawn_blocking` (the S3 client needs the Tokio runtime around it).
pub fn import(options: ImportOptions) -> Result<(), Error> {
    let remote = remote()?;
    let version = remote.version;
    let schema = version.schema();
    tracing::info!(%version, last_modified = %remote.last_modified, %schema, "PMC ids");

    if options.dry_run {
        match find_file(&remote, options.file.as_deref(), false)? {
            Some(local) => {
                check_header(&local.path)?;
                println!(
                    "version {version}: {} ({:.0} MB)",
                    local.path.display(),
                    local.size as f64 / 1e6
                );
            }
            None => println!(
                "version {version}: not on this host; would download {URL} ({:.0} MB)",
                remote.size as f64 / 1e6
            ),
        }
        println!(
            "would store it and its Parquet in <bucket>/{SOURCES}/{version}/, and create \
             {schema}.{ARTICLES} and {schema}.{RELEASE}; then: hazine pubmed setup"
        );
        return Ok(());
    }

    if let Some(output) = &options.output {
        let local = find_file(&remote, options.file.as_deref(), true)?.expect("downloads");
        check_header(&local.path)?;
        let dir = output.join(version.to_string());
        std::fs::create_dir_all(&dir)?;
        let parquet = dir.join(format!("{ARTICLES}.parquet"));
        Runner::Local.run(
            false,
            &convert_sql(&local.path, &parquet.display().to_string()),
        )?;
        tracing::info!(%version, file = %parquet.display(), "wrote");
        return Ok(());
    }

    let runner = Runner::service(LINUX_ONLY)?;
    if parse_catalog(&runner.run(true, &catalog_sql())?).contains(&version) && !options.force {
        tracing::info!(%schema, "this version is imported already (--force imports it again)");
        return Ok(());
    }
    let local = find_file(&remote, options.file.as_deref(), true)?.expect("downloads");
    check_header(&local.path)?;

    let limits = Limits::new(options.threads, options.memory_limit.clone())?;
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
            "{prefix}/{ARTICLES}-{}.parquet",
            crate::day::stamp(std::time::SystemTime::now())
        )),
    };
    tracing::info!(%schema, threads = limits.threads, "converting and creating the tables");
    let output = runner.run(true, &import_sql(&limits, &secret, &stored))?;
    let rows = last_count(&output)
        .filter(|rows| *rows > 0)
        .ok_or_else(|| {
            Error::Import(format!(
                "{schema}.{ARTICLES} has no rows; is {} empty? Rerun with --force",
                local.path.display()
            ))
        })?;
    tracing::info!(
        %schema,
        articles = rows,
        "PMC ids imported; point the {VIEW_SCHEMA} views at them with: hazine pubmed setup"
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

/// What `hazine pubmed setup` was asked to do.
#[derive(Debug, Clone, Default)]
pub struct SetupOptions {
    /// The version to use, e.g. `2026_11_29`; the newest imported without.
    pub release: Option<String>,
    pub dry_run: bool,
}

/// Point the views in the `pubmed` schema at an imported version.
pub fn setup(options: SetupOptions) -> Result<(), Error> {
    let runner = Runner::service(LINUX_ONLY)?;
    let versions = parse_catalog(&runner.run(true, &catalog_sql())?);
    let Some(newest) = versions.first() else {
        return Err(Error::InvalidSetting {
            name: "PubMed",
            reason: "no version is imported; run hazine pubmed import first".into(),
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
        "the {VIEW_SCHEMA} schema now shows this version, e.g. FROM {VIEW_SCHEMA}.{ARTICLES}; \
         {VIEW_SCHEMA}.history and {VIEW_SCHEMA}.releases hold every imported version"
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn remote(size: u64) -> Remote {
        parse_remote(
            Some("Sun, 29 Nov 2026 10:03:36 GMT"),
            Some(&size.to_string()),
        )
        .unwrap()
    }

    #[test]
    fn the_version_is_the_day_ncbi_modified_the_file() {
        let remote = remote(259_328_759);
        assert_eq!(remote.version.to_string(), "2026_11_29");
        assert_eq!(remote.version.schema(), "pubmed_2026_11_29");
        assert_eq!(remote.version.iso(), "2026-11-29");
        assert_eq!(remote.size, 259_328_759);
        assert_eq!(
            Version::from_schema("pubmed_2026_11_29"),
            Some(remote.version)
        );
        assert_eq!(Version::from_schema("pubmed"), None);
        assert!(parse_remote(None, Some("1")).is_err());
        assert!(parse_remote(Some("Sun, 29 Nov 2026 10:03:36 GMT"), Some("0")).is_err());
        assert!(parse_remote(Some("yesterday"), Some("1")).is_err());
    }

    const HEADER: &str = "Journal Title,ISSN,eISSN,Year,Volume,Issue,Page,DOI,PMCID,PMID,\
                          Manuscript Id,Release Date";

    fn gzip(path: &Path, content: &str) {
        use std::io::Write;
        let mut encoder = flate2::write::GzEncoder::new(
            std::fs::File::create(path).unwrap(),
            flate2::Compression::fast(),
        );
        encoder.write_all(content.as_bytes()).unwrap();
        encoder.finish().unwrap();
    }

    #[test]
    fn a_file_must_be_the_current_one_with_the_known_header() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join(FILE);
        gzip(
            &path,
            &format!(
                "{HEADER}\nBreast Cancer Res,1465-5411,1465-542X,2000,3,1,55,10.1186/bcr271,PMC13900,11250746,,live\n"
            ),
        );
        check_header(&path).unwrap();
        let size = std::fs::metadata(&path).unwrap().len();
        let found = find_file(&remote(size), Some(&path), false)
            .unwrap()
            .unwrap();
        assert_eq!(found.path, path);
        assert!(is_remote(&path, &remote(size)).unwrap(), "written today");
        assert!(find_file(&remote(size + 1), Some(&path), false).is_err());
        assert!(find_file(&remote(size), Some(&dir.path().join("none")), false).is_err());
        gzip(&path, &format!("{HEADER},New\n"));
        assert!(check_header(&path).is_err());
        std::fs::write(&path, "not gzip").unwrap();
        assert!(check_header(&path).is_err());
    }

    #[test]
    fn the_import_converts_then_creates_the_tables() {
        let limits = Limits {
            threads: 2,
            memory_limit: "2GB".into(),
        };
        let url = |name: &str| format!("s3://lake/sources/pubmed/2026_11_29/{name}");
        let imported = Imported {
            remote: remote(1),
            csv: "/var/lib/hazine/tmp/hazine-x/PMC-ids.csv.gz".into(),
            source: url(FILE),
            parquet: url("articles.parquet"),
        };
        let sql = import_sql(&limits, "CREATE SECRET hazine_data (TYPE s3);", &imported);
        assert!(sql.find("COPY (").unwrap() < sql.find("BEGIN;").unwrap());
        for part in [
            "FROM read_csv('/var/lib/hazine/tmp/hazine-x/PMC-ids.csv.gz', header = true, \
             all_varchar = true, delim = ',', quote = '\"', escape = '\"', compression = 'gzip')",
            "TO 's3://lake/sources/pubmed/2026_11_29/articles.parquet' (FORMAT parquet",
            "\"PMID\"::BIGINT AS pmid",
            "THEN lower(trim(\"DOI\")) END AS doi",
            "\"Release Date\" = 'live' AS live",
            "ORDER BY doi, pmcid\n) TO 's3://lake/sources/pubmed/2026_11_29/articles.parquet' \
             (FORMAT parquet, COMPRESSION zstd, ROW_GROUP_SIZE 100000);",
            "CREATE TABLE pubmed_2026_11_29.articles AS FROM read_parquet(\
             's3://lake/sources/pubmed/2026_11_29/articles.parquet') LIMIT 0;\n\
             CALL ducklake_add_data_files(current_database(), 'articles', \
             's3://lake/sources/pubmed/2026_11_29/articles.parquet', schema => 'pubmed_2026_11_29');",
            "DATE '2026-11-29' AS modified_date,",
            "'Sun, 29 Nov 2026 10:03:36 GMT' AS last_modified,",
            "'s3://lake/sources/pubmed/2026_11_29/PMC-ids.csv.gz'",
            "COMMIT;\nSELECT count(*) FROM pubmed_2026_11_29.articles;",
        ] {
            assert!(sql.contains(part), "{part} missing from\n{sql}");
        }
    }

    #[test]
    fn complete_versions_are_found_newest_first() {
        let versions = parse_catalog(
            "pubmed_2026_11_29,articles\npubmed_2026_11_29,release\n\
             pubmed_2026_10_01,articles\npubmed_2026_10_01,release\n\
             pubmed_2026_12_01,articles\npubmed,articles\n",
        );
        let names: Vec<String> = versions.iter().map(Version::to_string).collect();
        assert_eq!(names, ["2026_11_29", "2026_10_01"]);
        let sql = views_sql(&versions[0], &versions);
        assert!(sql.contains(
            "CREATE OR REPLACE VIEW pubmed.articles AS FROM pubmed_2026_11_29.articles;"
        ));
        assert!(sql.contains(
            "SELECT r.version, r.modified_date, a.* FROM pubmed_2026_10_01.articles AS a, \
             pubmed_2026_10_01.release AS r\n  UNION ALL BY NAME SELECT"
        ));
    }
}

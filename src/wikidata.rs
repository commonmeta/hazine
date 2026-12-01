//! `hazine wikidata`: import Wikidata's organization identifiers (ROR,
//! Ringgold, OpenAlex) into the lake, and point a stable `wikidata` schema at
//! the newest import.
//!
//! Wikidata has no dumps of just these, so hazine asks its SPARQL endpoint
//! for each property, one query each: ROR (P6782), Ringgold (P3500), and
//! OpenAlex (P10283) for institutions, funders and publishers. Each answer
//! is a CSV of `item,id`, kept as Wikidata sent it. The three CSVs are
//! cached in commonmeta's Wikidata cache (`~/.cache/commonmeta/wikidata`,
//! root's and the sudo user's) for the rest of the calendar month (the day,
//! for daily updates), and a
//! version is the day they were fetched (`2026_11_30`): so `import` makes one
//! a month unless asked to `--refresh`.
//!
//! The import stores the CSVs and the Parquet in the lake's bucket under
//! `sources/wikidata/<version>/`, and creates a schema named after the
//! version (`wikidata_2026_11_30`) with the tables `identifiers` (one row per
//! statement: item, scheme, id), `organizations` (one row per item, a list of
//! ids per scheme) and `release`. `setup` creates views in the `wikidata`
//! schema on the newest (or a chosen) version, and `releases` and `history`
//! views over every imported version.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use crate::Error;
use crate::cache;
use crate::day;
use crate::lake::{CSV, Limits, ROW_GROUP_SIZE, Runner, last_count, pairs, register_sql};
use crate::s3::Bucket;
use crate::setup;
use crate::tempdir::TempDir;

/// The schema with views on the tables of the version in use.
pub const VIEW_SCHEMA: &str = "wikidata";

/// The prefix of the schemas holding one version each.
const RELEASE_PREFIX: &str = "wikidata_";

/// Where in the lake's bucket the CSVs and the Parquet go.
const SOURCES: &str = "sources/wikidata";

/// commonmeta's cache namespace for Wikidata.
const CACHE: &str = "wikidata";

const ENDPOINT: &str = "https://query.wikidata.org/sparql";

/// Seconds to wait before asking again after a failed query.
const RETRY_WAITS: [u64; 2] = [10, 30];

/// The identifiers: scheme, Wikidata property, and the SPARQL filter on its
/// values. OpenAlex ids name works and authors too; only institutions (I),
/// funders (F) and publishers (P) are organizations.
const SCHEMES: [(&str, &str, &str); 3] = [
    ("ror", "P6782", ""),
    ("ringgold", "P3500", ""),
    (
        "openalex",
        "P10283",
        "FILTER(REGEX(?id, \"^[IFPifp][0-9]+$\"))",
    ),
];

/// The tables of a version.
const IDENTIFIERS: &str = "identifiers";
const ORGANIZATIONS: &str = "organizations";
const RELEASE: &str = "release";

const LINUX_ONLY: &str = "hazine wikidata needs Linux (use --output to convert elsewhere)";

/// The SPARQL query for a scheme.
fn sparql(property: &str, filter: &str) -> String {
    format!("SELECT ?item ?id WHERE {{ ?item wdt:{property} ?id . {filter} }}")
}

/// The cached CSV of a scheme.
fn file_name(scheme: &str) -> String {
    format!("wikidata-{scheme}.csv")
}

/// A version: the day (UTC) the identifiers were fetched.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Version {
    /// Days since 1970-01-01.
    days: i64,
}

impl Version {
    fn of(time: SystemTime) -> Self {
        let seconds = time
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_secs())
            .unwrap_or(0);
        Version {
            days: (seconds / 86_400) as i64,
        }
    }

    /// `2026_11_30`, as [`Version`] displays (or `2026-11-30`).
    pub fn parse(value: &str) -> Result<Self, Error> {
        let days = day::parse(value).ok_or_else(|| Error::InvalidSetting {
            name: "Wikidata version",
            reason: format!("{value:?} is not like 2026_11_30"),
        })?;
        Ok(Version { days })
    }

    fn from_schema(schema: &str) -> Option<Self> {
        Version::parse(schema.strip_prefix(RELEASE_PREFIX)?).ok()
    }

    /// `wikidata_2026_11_30`.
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

/// The CSV of one scheme on this host.
#[derive(Debug, Clone)]
struct Local {
    scheme: &'static str,
    path: PathBuf,
    size: u64,
    modified: SystemTime,
}

/// The three CSVs, and their version: the day the oldest was fetched.
#[derive(Debug, Clone)]
struct Fetched {
    version: Version,
    files: Vec<Local>,
}

/// A CSV from Wikidata: the header `item,id` and at least one row.
fn check_csv(path: &Path) -> Result<usize, Error> {
    let text = std::fs::read_to_string(path)?;
    check_answer(&text).map_err(|reason| {
        Error::Import(format!(
            "{} is not a complete answer from Wikidata: {reason}; \
             hazine wikidata import --refresh asks again",
            path.display()
        ))
    })
}

/// How Wikidata's CSV names an item.
const ENTITY: &str = "http://www.wikidata.org/entity/Q";

/// Whether a CSV answer is complete: the header `item,id`, rows of an item
/// and an id, and a line break at the end. The query service sometimes ends
/// a long answer early, mid-row, and closes the connection as if it were
/// done. Returns the number of rows.
fn check_answer(text: &str) -> Result<usize, String> {
    let mut lines = text.split('\n');
    let header = lines.next().unwrap_or_default().trim_end_matches('\r');
    if header != "item,id" {
        return Err(format!("its header is {header:?}, not item,id"));
    }
    if !text.ends_with('\n') {
        return Err(format!(
            "it stops mid-row after {} bytes: the answer was cut short",
            text.len()
        ));
    }
    let mut rows = 0;
    for (index, line) in lines.enumerate() {
        let line = line.trim_end_matches('\r');
        if line.is_empty() {
            continue;
        }
        let row = line
            .strip_prefix(ENTITY)
            .and_then(|rest| rest.split_once(','))
            .filter(|(q, id)| {
                !q.is_empty() && q.bytes().all(|b| b.is_ascii_digit()) && !id.trim().is_empty()
            });
        if row.is_none() {
            return Err(format!("line {} is {line:?}", index + 2));
        }
        rows += 1;
    }
    if rows == 0 {
        return Err("it has no rows".into());
    }
    Ok(rows)
}

fn local(scheme: &'static str, path: PathBuf) -> Result<Local, Error> {
    let metadata = std::fs::metadata(&path)?;
    Ok(Local {
        scheme,
        size: metadata.len(),
        modified: metadata.modified()?,
        path,
    })
}

fn fetched(files: Vec<Local>) -> Fetched {
    let oldest = files.iter().map(|f| f.modified).min().unwrap_or(UNIX_EPOCH);
    Fetched {
        version: Version::of(oldest),
        files,
    }
}

/// The three CSVs in `dir`, when all are there and younger than `ttl`.
fn complete_in(dir: &Path, ttl: Option<Duration>) -> Result<Option<Vec<Local>>, Error> {
    let mut files = Vec::new();
    for (scheme, _, _) in SCHEMES {
        let path = dir.join(file_name(scheme));
        if !path.is_file() {
            return Ok(None);
        }
        let found = local(scheme, path)?;
        let age = SystemTime::now()
            .duration_since(found.modified)
            .unwrap_or_default();
        if ttl.is_some_and(|ttl| age > ttl) {
            return Ok(None);
        }
        // A cached answer that was cut short is asked for again. (Files
        // given with --dir are checked by the import, which says what's
        // wrong.)
        if ttl.is_some()
            && let Err(error) = check_csv(&found.path)
        {
            tracing::warn!(%error, "asking Wikidata again");
            return Ok(None);
        }
        files.push(found);
    }
    Ok(Some(files))
}

/// Ask Wikidata for one scheme, into `path` (via a `.part` file).
fn fetch(scheme: &str, property: &str, filter: &str, path: &Path) -> Result<(), Error> {
    let failed = |e: &dyn std::error::Error| {
        // reqwest's message leaves out the cause (a timeout, a reset stream).
        let mut message = e.to_string();
        let mut source = e.source();
        while let Some(cause) = source {
            message.push_str(&format!(": {cause}"));
            source = cause.source();
        }
        Error::Import(format!(
            "asking Wikidata for {scheme} ({property}): {message}; Wikidata's query service \
             is sometimes busy, so try again later"
        ))
    };
    crate::tls::init();
    let client = commonmeta::blocking_client_builder()
        .timeout(Duration::from_secs(300))
        .user_agent(concat!(
            "hazine/",
            env!("CARGO_PKG_VERSION"),
            " (https://github.com/commonmeta/hazine)"
        ))
        .build()
        .map_err(|e| failed(&e))?;
    let ask = || {
        client
            .post(ENDPOINT)
            .header("content-type", "application/sparql-query")
            .header("accept", "text/csv")
            .body(sparql(property, filter))
            .send()
            .and_then(|response| response.error_for_status())
            .and_then(|response| response.bytes())
    };
    // The query service drops a request now and then, or cuts an answer
    // short: retry, waiting longer each time.
    let mut waits = RETRY_WAITS.iter();
    let body = loop {
        let error = match ask() {
            Ok(body) => match check_answer(&String::from_utf8_lossy(&body)) {
                Ok(rows) => {
                    tracing::info!(scheme, rows, "Wikidata answered");
                    break body;
                }
                Err(reason) => Error::Import(format!(
                    "asking Wikidata for {scheme} ({property}): an incomplete answer, {reason}"
                )),
            },
            Err(error) => failed(&error),
        };
        match waits.next() {
            Some(wait) => {
                tracing::warn!(scheme, %error, seconds = wait, "retrying");
                std::thread::sleep(Duration::from_secs(*wait));
            }
            None => return Err(error),
        }
    };
    let partial = path.with_extension("csv.part");
    std::fs::write(&partial, &body)?;
    std::fs::rename(&partial, path)?;
    Ok(())
}

/// The three CSVs: in `dir`; or, unless `refresh`, from a cache when all are
/// there and fresh; else (with `download`) fetched into commonmeta's cache.
/// `None` when they would have to be fetched and `download` is off.
fn find_files(
    dir: Option<&Path>,
    refresh: bool,
    download: bool,
    every: crate::update::Every,
) -> Result<Option<Fetched>, Error> {
    if let Some(dir) = dir {
        let files = complete_in(dir, None)?.ok_or_else(|| Error::InvalidSetting {
            name: "--dir",
            reason: format!(
                "{} lacks one of {}",
                dir.display(),
                SCHEMES.map(|(scheme, _, _)| file_name(scheme)).join(", ")
            ),
        })?;
        return Ok(Some(fetched(files)));
    }
    if !refresh {
        let mut cached = Vec::new();
        for dir in cache::dirs(CACHE) {
            if let Some(files) = complete_in(&dir, Some(every.cache_age_limit()))? {
                cached.push(fetched(files));
            }
        }
        if let Some(newest) = cached.into_iter().max_by_key(|f| f.version) {
            return Ok(Some(newest));
        }
    }
    if !download {
        return Ok(None);
    }
    let dir = commonmeta::io_utils::cache_dir(CACHE);
    std::fs::create_dir_all(&dir)?;
    let mut files = Vec::new();
    for (scheme, property, filter) in SCHEMES {
        let path = dir.join(file_name(scheme));
        tracing::info!(scheme, property, "asking Wikidata");
        fetch(scheme, property, filter, &path)?;
        files.push(local(scheme, path)?);
    }
    Ok(Some(fetched(files)))
}

fn sql_str(value: &str) -> String {
    value.replace('\'', "''")
}

/// SQL that converts the CSVs (by scheme) to the Parquet files `identifiers`
/// and `organizations` (URLs or paths): the item as its Q-id, ROR ids
/// lowercased, OpenAlex ids uppercased.
fn convert_sql(csvs: &[(&str, PathBuf)], identifiers: &str, organizations: &str) -> String {
    let normalize = |scheme: &str| match scheme {
        "ror" => "lower(trim(id))",
        "openalex" => "upper(trim(id))",
        _ => "trim(id)",
    };
    let union = csvs
        .iter()
        .map(|(scheme, path)| {
            format!(
                "SELECT regexp_extract(item, 'Q[0-9]+$') AS wikidata, '{scheme}' AS scheme, \
                 {} AS id\n    FROM read_csv('{}', header = true, all_varchar = true, \
                 delim = ',', quote = '\"', escape = '\"', \
                 columns = {{'item': 'VARCHAR', 'id': 'VARCHAR'}})",
                normalize(scheme),
                sql_str(&path.display().to_string())
            )
        })
        .collect::<Vec<_>>()
        .join("\n    UNION ALL ");
    let lists = SCHEMES
        .iter()
        .map(|(scheme, _, _)| {
            format!("list(DISTINCT id ORDER BY id) FILTER (WHERE scheme = '{scheme}') AS {scheme}")
        })
        .collect::<Vec<_>>()
        .join(",\n    ");
    format!(
        "CREATE OR REPLACE TEMP TABLE wikidata_ids AS\n  \
           SELECT DISTINCT * FROM (\n    {union}\n  )\n  \
           WHERE wikidata <> '' AND id <> ''\n  ORDER BY scheme, id, wikidata;\n\
         COPY wikidata_ids TO '{identifiers}'\n  \
           (FORMAT parquet, COMPRESSION zstd, ROW_GROUP_SIZE {ROW_GROUP_SIZE});\n\
         COPY (SELECT wikidata,\n    {lists}\n  FROM wikidata_ids GROUP BY wikidata \
           ORDER BY wikidata)\n  \
           TO '{organizations}' (FORMAT parquet, COMPRESSION zstd, ROW_GROUP_SIZE {ROW_GROUP_SIZE});\n",
        identifiers = sql_str(identifiers),
        organizations = sql_str(organizations),
    )
}

/// What an import stored, for the `release` table.
struct Imported {
    version: Version,
    /// The CSVs the service account reads, by scheme.
    csvs: Vec<(&'static str, PathBuf)>,
    source_files: Vec<String>,
    identifiers: String,
    organizations: String,
}

/// SQL that converts the CSVs to Parquet in the bucket, (re)creates the
/// version's tables from it in one transaction, and prints the row count of
/// `identifiers`.
fn import_sql(limits: &Limits, secret: &str, imported: &Imported) -> String {
    let schema = imported.version.schema();
    let counts = SCHEMES
        .iter()
        .map(|(scheme, _, _)| format!("count(*) FILTER (WHERE scheme = '{scheme}') AS {scheme}"))
        .collect::<Vec<_>>()
        .join(",\n  ");
    let sources = imported
        .source_files
        .iter()
        .map(|url| format!("'{}'", sql_str(url)))
        .collect::<Vec<_>>()
        .join(", ");
    format!(
        "{CSV}SET threads = {threads};\n\
         SET memory_limit = '{memory}';\n\
         SET temp_directory = '{home}/tmp';\n\
         LOAD httpfs;\n\
         {secret}\n\
         {convert}\
         CREATE SCHEMA IF NOT EXISTS {schema};\n\
         BEGIN;\n\
         DROP TABLE IF EXISTS {schema}.{IDENTIFIERS};\n\
         DROP TABLE IF EXISTS {schema}.{ORGANIZATIONS};\n\
         DROP TABLE IF EXISTS {schema}.{RELEASE};\n\
         {register_identifiers}\
         {register_organizations}\
         CREATE TABLE {schema}.{RELEASE} AS SELECT\n  \
           '{version}' AS version,\n  \
           DATE '{date}' AS fetched_date,\n  \
           '{ENDPOINT}' AS source,\n  \
           count(DISTINCT wikidata) AS organizations,\n  \
           count(*) AS identifiers,\n  \
           {counts},\n  \
           [{sources}] AS source_files,\n  \
           ['{identifiers}', '{organizations}'] AS parquet_files,\n  \
           now() AS imported_at\n  \
           FROM {schema}.{IDENTIFIERS};\n\
         COMMIT;\n\
         SELECT count(*) FROM {schema}.{IDENTIFIERS};\n",
        threads = limits.threads,
        memory = sql_str(&limits.memory_limit),
        home = setup::HOME,
        convert = convert_sql(
            &imported.csvs,
            &imported.identifiers,
            &imported.organizations
        ),
        register_identifiers = register_sql(&schema, IDENTIFIERS, &imported.identifiers),
        register_organizations = register_sql(&schema, ORGANIZATIONS, &imported.organizations),
        version = imported.version,
        date = imported.version.iso(),
        identifiers = sql_str(&imported.identifiers),
        organizations = sql_str(&imported.organizations),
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
    for table in [IDENTIFIERS, ORGANIZATIONS, RELEASE] {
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
            "SELECT r.version, r.fetched_date, i.* FROM {s}.{IDENTIFIERS} AS i, {s}.{RELEASE} AS r"
        ))
    ));
    sql.push_str("COMMIT;\n");
    sql
}

/// What `hazine wikidata import` was asked to do.
#[derive(Debug, Clone, Default)]
pub struct ImportOptions {
    /// A directory with the three CSVs; their version is the day the oldest
    /// was written. Without, commonmeta's cache.
    pub dir: Option<PathBuf>,
    /// Ask Wikidata again, though the cache has answers from this month.
    pub refresh: bool,
    /// How often updates run: a cached snapshot counts if from this day or
    /// calendar month.
    pub every: crate::update::Every,
    /// Import again, though this version is imported.
    pub force: bool,
    /// Only write the Parquet files here; no lake.
    pub output: Option<PathBuf>,
    pub dry_run: bool,
}

/// Import Wikidata's organization identifiers into the lake. Blocking: call
/// it in `spawn_blocking` (the S3 client needs the Tokio runtime around it).
pub fn import(options: ImportOptions) -> Result<(), Error> {
    if options.dry_run {
        match find_files(
            options.dir.as_deref(),
            options.refresh,
            false,
            options.every,
        )? {
            Some(found) => {
                println!("version {}:", found.version);
                for file in &found.files {
                    println!(
                        "  {:<9} {} ({:.1} MB)",
                        file.scheme,
                        file.path.display(),
                        file.size as f64 / 1e6
                    );
                }
            }
            None => println!(
                "would ask {ENDPOINT} for {}, and name the version after today",
                SCHEMES
                    .map(|(scheme, property, _)| format!("{scheme} ({property})"))
                    .join(", ")
            ),
        }
        println!(
            "would store them and their Parquet in <bucket>/{SOURCES}/<version>/, and create \
             wikidata_<version>.{IDENTIFIERS}, .{ORGANIZATIONS} and .{RELEASE}; \
             then: hazine wikidata setup"
        );
        return Ok(());
    }

    let found =
        find_files(options.dir.as_deref(), options.refresh, true, options.every)?.expect("fetches");
    for file in &found.files {
        check_csv(&file.path)?;
    }
    let version = found.version;
    let schema = version.schema();
    tracing::info!(%version, %schema, "Wikidata organization identifiers");

    if let Some(output) = &options.output {
        let dir = output.join(version.to_string());
        std::fs::create_dir_all(&dir)?;
        let out = |table: &str| dir.join(format!("{table}.parquet")).display().to_string();
        let csvs: Vec<_> = found
            .files
            .iter()
            .map(|f| (f.scheme, f.path.clone()))
            .collect();
        Runner::Local.run(
            false,
            &convert_sql(&csvs, &out(IDENTIFIERS), &out(ORGANIZATIONS)),
        )?;
        tracing::info!(%version, dir = %dir.display(), "wrote");
        return Ok(());
    }

    let runner = Runner::service(LINUX_ONLY)?;
    if parse_catalog(&runner.run(true, &catalog_sql())?).contains(&version) && !options.force {
        tracing::info!(
            %schema,
            "this version is imported already (--refresh asks Wikidata again, \
             --force imports it again)"
        );
        return Ok(());
    }
    let limits = Limits::new(None, None)?;
    let secret = crate::lake::installed_data_secret()?;
    let bucket = Bucket::from_env(
        |name| runner.env(name).map(str::to_string),
        crate::lake::installed_use_ssl()?,
    )?;
    let prefix = format!("{SOURCES}/{version}");
    let stamp = crate::day::stamp(SystemTime::now());
    // The service account reads copies in a directory of its own, and DuckDB
    // writes the Parquet to the bucket.
    let account = runner.account().ok_or(Error::Unsupported(LINUX_ONLY))?;
    let dir = TempDir::new_in(&Path::new(setup::HOME).join("tmp"))?;
    account.chown(dir.path())?;
    let mut imported = Imported {
        version,
        csvs: Vec::new(),
        source_files: Vec::new(),
        // New names each import: DuckLake owns the files it registers.
        identifiers: bucket.url(&format!("{prefix}/{IDENTIFIERS}-{stamp}.parquet")),
        organizations: bucket.url(&format!("{prefix}/{ORGANIZATIONS}-{stamp}.parquet")),
    };
    for file in &found.files {
        let name = file_name(file.scheme);
        let key = format!("{prefix}/{name}");
        if bucket.size(&key)? != Some(file.size) {
            bucket.upload(&file.path, &key)?;
            verify_size(&bucket, &key, file.size)?;
        }
        tracing::info!(file = %file.path.display(), to = %bucket.url(&key), "stored the original");
        imported.source_files.push(bucket.url(&key));
        let copy = dir.path().join(&name);
        std::fs::copy(&file.path, &copy)?;
        account.chown(&copy)?;
        imported.csvs.push((file.scheme, copy));
    }
    tracing::info!(%schema, "converting and creating the tables");
    let output = runner.run(true, &import_sql(&limits, &secret, &imported))?;
    let rows = last_count(&output)
        .filter(|rows| *rows > 0)
        .ok_or_else(|| Error::Import(format!("{schema}.{IDENTIFIERS} has no rows")))?;
    tracing::info!(
        %schema,
        identifiers = rows,
        "Wikidata identifiers imported; point the {VIEW_SCHEMA} views at them with: \
         hazine wikidata setup"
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

/// What `hazine wikidata setup` was asked to do.
#[derive(Debug, Clone, Default)]
pub struct SetupOptions {
    /// The version to use, e.g. `2026_11_30`; the newest imported without.
    pub release: Option<String>,
    pub dry_run: bool,
}

/// Point the views in the `wikidata` schema at an imported version.
pub fn setup(options: SetupOptions) -> Result<(), Error> {
    let runner = Runner::service(LINUX_ONLY)?;
    let versions = parse_catalog(&runner.run(true, &catalog_sql())?);
    let Some(newest) = versions.first() else {
        return Err(Error::InvalidSetting {
            name: "Wikidata",
            reason: "no version is imported; run hazine wikidata import first".into(),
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
        "the {VIEW_SCHEMA} schema now shows this version, e.g. FROM {VIEW_SCHEMA}.{ORGANIZATIONS}; \
         {VIEW_SCHEMA}.history and {VIEW_SCHEMA}.releases hold every imported version"
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn versions_are_fetch_days() {
        let v = Version::parse("2026_11_30").unwrap();
        assert_eq!(v.schema(), "wikidata_2026_11_30");
        assert_eq!(v.iso(), "2026-11-30");
        assert_eq!(Version::from_schema("wikidata_2026_11_30"), Some(v));
        assert_eq!(
            Version::of(UNIX_EPOCH + Duration::from_secs(1_796_083_199)),
            v,
            "the last second of the day, UTC"
        );
        assert!(Version::parse("2026_02_30").is_err());
        assert_eq!(Version::from_schema("wikidata"), None);
    }

    #[test]
    fn each_scheme_is_one_query() {
        assert_eq!(
            sparql("P6782", ""),
            "SELECT ?item ?id WHERE { ?item wdt:P6782 ?id .  }"
        );
        assert!(
            sparql(SCHEMES[2].1, SCHEMES[2].2).contains("FILTER(REGEX(?id, \"^[IFPifp][0-9]+$\"))")
        );
    }

    fn write_csvs(dir: &Path) {
        for (scheme, _, _) in SCHEMES {
            std::fs::write(
                dir.join(file_name(scheme)),
                "item,id\nhttp://www.wikidata.org/entity/Q1,x\n",
            )
            .unwrap();
        }
    }

    #[test]
    fn answers_cut_short_are_refused() {
        let good = "item,id\r\nhttp://www.wikidata.org/entity/Q1,52995\r\n\
                    http://www.wikidata.org/entity/Q15909358,53016\r\n";
        assert_eq!(check_answer(good), Ok(2));
        assert_eq!(
            check_answer("item,id\nhttp://www.wikidata.org/entity/Q1,x\n"),
            Ok(1)
        );
        // As seen on a server: 1 MiB, then nothing, in the middle of a row.
        let cut = "item,id\r\nhttp://www.wikidata.org/entity/Q1,52995\r\nhttp://www.wikidata.org/entity/Q";
        assert!(check_answer(cut).unwrap_err().contains("cut short"));
        let row = "item,id\nhttp://www.wikidata.org/entity/Q\n184\n";
        assert!(check_answer(row).unwrap_err().starts_with("line 2 is"));
        assert!(check_answer("item,id\n").is_err(), "no rows");
        assert!(check_answer("error\n").is_err(), "not CSV");
        assert!(
            check_answer("item,id\nhttp://www.wikidata.org/entity/Q1,\n").is_err(),
            "no id"
        );
    }

    #[test]
    fn a_cached_answer_cut_short_is_asked_for_again() {
        let dir = tempfile::tempdir().unwrap();
        write_csvs(dir.path());
        let ttl = Some(Duration::from_secs(3600));
        assert!(complete_in(dir.path(), ttl).unwrap().is_some());
        std::fs::write(
            dir.path().join(file_name("ringgold")),
            "item,id\nhttp://www.wikidata.org/entity/Q",
        )
        .unwrap();
        assert!(complete_in(dir.path(), ttl).unwrap().is_none(), "cache");
        let error = find_files(Some(dir.path()), false, false, Default::default())
            .unwrap()
            .map(|found| {
                found
                    .files
                    .iter()
                    .map(|f| check_csv(&f.path))
                    .collect::<Result<Vec<_>, _>>()
            });
        assert!(
            matches!(error, Some(Err(_))),
            "--dir: the import says what's wrong"
        );
    }

    #[test]
    fn a_directory_must_have_all_three_csvs() {
        let dir = tempfile::tempdir().unwrap();
        write_csvs(dir.path());
        let found = find_files(Some(dir.path()), false, false, Default::default())
            .unwrap()
            .unwrap();
        assert_eq!(found.files.len(), 3);
        assert_eq!(found.version, Version::of(SystemTime::now()));
        for file in &found.files {
            check_csv(&file.path).unwrap();
        }
        std::fs::write(dir.path().join(file_name("ringgold")), "error\n").unwrap();
        assert!(check_csv(&dir.path().join(file_name("ringgold"))).is_err());
        std::fs::remove_file(dir.path().join(file_name("openalex"))).unwrap();
        assert!(find_files(Some(dir.path()), false, false, Default::default()).is_err());
    }

    #[test]
    fn the_import_converts_then_creates_the_tables() {
        let limits = Limits {
            threads: 2,
            memory_limit: "2GB".into(),
        };
        let url = |name: &str| format!("s3://lake/sources/wikidata/2026_11_30/{name}");
        let imported = Imported {
            version: Version::parse("2026_11_30").unwrap(),
            csvs: SCHEMES
                .iter()
                .map(|(scheme, _, _)| (*scheme, PathBuf::from(format!("/tmp/x/{scheme}.csv"))))
                .collect(),
            source_files: vec![url("wikidata-ror.csv")],
            identifiers: url("identifiers.parquet"),
            organizations: url("organizations.parquet"),
        };
        let sql = import_sql(&limits, "CREATE SECRET hazine_data (TYPE s3);", &imported);
        assert!(sql.find("COPY wikidata_ids").unwrap() < sql.find("BEGIN;").unwrap());
        for part in [
            "SELECT regexp_extract(item, 'Q[0-9]+$') AS wikidata, 'ror' AS scheme, lower(trim(id)) AS id",
            "'openalex' AS scheme, upper(trim(id)) AS id",
            "FROM read_csv('/tmp/x/ringgold.csv', header = true, all_varchar = true",
            "list(DISTINCT id ORDER BY id) FILTER (WHERE scheme = 'ringgold') AS ringgold",
            "TO 's3://lake/sources/wikidata/2026_11_30/organizations.parquet'",
            "ORDER BY scheme, id, wikidata;",
            "CREATE TABLE wikidata_2026_11_30.identifiers AS FROM read_parquet(\
             's3://lake/sources/wikidata/2026_11_30/identifiers.parquet') LIMIT 0;\n\
             CALL ducklake_add_data_files(current_database(), 'identifiers', \
             's3://lake/sources/wikidata/2026_11_30/identifiers.parquet', schema => 'wikidata_2026_11_30');",
            "count(*) FILTER (WHERE scheme = 'openalex') AS openalex,",
            "DATE '2026-11-30' AS fetched_date,",
            "COMMIT;\nSELECT count(*) FROM wikidata_2026_11_30.identifiers;",
        ] {
            assert!(sql.contains(part), "{part} missing from\n{sql}");
        }
    }

    #[test]
    fn complete_versions_are_found_newest_first() {
        let versions = parse_catalog(
            "wikidata_2026_11_30,identifiers\nwikidata_2026_11_30,release\n\
             wikidata_2026_10_01,identifiers\nwikidata_2026_10_01,release\n\
             wikidata_2026_12_01,identifiers\nwikidata,identifiers\n",
        );
        let names: Vec<String> = versions.iter().map(Version::to_string).collect();
        assert_eq!(names, ["2026_11_30", "2026_10_01"]);
        let sql = views_sql(&versions[0], &versions);
        assert!(sql.contains(
            "CREATE OR REPLACE VIEW wikidata.organizations AS FROM wikidata_2026_11_30.organizations;"
        ));
        assert!(sql.contains(
            "SELECT r.version, r.fetched_date, i.* FROM wikidata_2026_10_01.identifiers AS i, \
             wikidata_2026_10_01.release AS r\n  UNION ALL BY NAME SELECT"
        ));
    }
}

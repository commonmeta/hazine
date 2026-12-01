//! `hazine openalex`: import the OpenAlex snapshot into the lake, and point
//! a stable `openalex` schema at the newest import.
//!
//! OpenAlex publishes its snapshot as Parquet in the public bucket
//! `s3://openalex/data/parquet/`, once a quarter, replacing the previous
//! release. `import` copies the current release, exactly the files its
//! manifest lists, unchanged into the lake's bucket under
//! `sources/openalex/<version>/` (`2026_10_14`), so that it outlives
//! OpenAlex's. It registers the copies as the data of a schema named after
//! the release date (`openalex_2026_10_14`), one table per entity, with
//! `ducklake_add_data_files`, so the release is stored once; and last
//! creates the table `release` (counts and file paths), which marks the
//! release complete. DuckLake owns the registered copies: dropping the
//! release's schema deletes them, with DuckLake's cleanup. `setup` creates views in the `openalex` schema on the tables of
//! the newest (or a chosen) release, and a `releases` view over every
//! imported release.
//!
//! Both run on the server as root, like `hazine setup`, and run DuckDB as
//! the service account on the lake, with the settings `hazine setup` wrote.

use std::collections::BTreeMap;
use std::time::Instant;

use crate::Error;
use crate::lake::{CSV, Runner, last_count, pairs};
use crate::s3::{Bucket, FileCopy};
use crate::setup;

pub use crate::lake::{Limits, data_secret};

/// The manifest of the current Parquet release.
const MANIFEST: &str = "https://openalex.s3.amazonaws.com/data/parquet/manifest.json";

/// The schema with views on the tables of the release in use.
pub const VIEW_SCHEMA: &str = "openalex";

/// The prefix of the schemas holding one release each.
const RELEASE_PREFIX: &str = "openalex_";

/// The table of a release schema that describes the release, created last.
const RELEASE: &str = "release";

/// OpenAlex's public bucket, and where in it the Parquet release is.
const OPENALEX_BUCKET: &str = "openalex";
const OPENALEX_REGION: &str = "us-east-1";
const PARQUET_PREFIX: &str = "data/parquet/";

/// Where in the lake's bucket the copies of a release's files go, one
/// directory per version.
const SOURCES: &str = "sources/openalex";

/// One OpenAlex release, as its manifest describes it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Release {
    /// `2026-10-14`
    pub date: String,
    /// Smallest first.
    pub entities: Vec<Entity>,
}

/// One entity of a release: a table's worth of Parquet files.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Entity {
    /// As OpenAlex names it, e.g. `institution-types`.
    pub name: String,
    pub records: u64,
    pub bytes: u64,
    /// Sorted by URL.
    pub files: Vec<File>,
}

/// One Parquet file of an entity.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct File {
    /// `s3://openalex/data/parquet/works/updated_date=2026-10-14/part_0001.parquet`
    pub url: String,
    pub bytes: u64,
}

impl File {
    /// Its key in OpenAlex's bucket: `data/parquet/works/...`.
    fn key(&self) -> &str {
        self.url
            .strip_prefix(&format!("s3://{OPENALEX_BUCKET}/"))
            .unwrap_or(&self.url)
    }

    /// The key of its copy in the lake's bucket:
    /// `sources/openalex/2026_10_14/works/updated_date=2026-10-14/part_0001.parquet`.
    fn copy_key(&self, version: &str) -> String {
        let key = self.key();
        format!(
            "{SOURCES}/{version}/{}",
            key.strip_prefix(PARQUET_PREFIX).unwrap_or(key)
        )
    }
}

impl Release {
    /// The schema this release is imported into, e.g. `openalex_2026_10_14`.
    pub fn schema(&self) -> String {
        format!("{RELEASE_PREFIX}{}", self.version())
    }

    /// `2026_10_14`, as the copies' directory and the `release` table name it.
    pub fn version(&self) -> String {
        self.date.replace('-', "_")
    }

    /// Records and bytes over all entities.
    pub fn totals(&self) -> (u64, u64) {
        self.entities
            .iter()
            .fold((0, 0), |(r, b), e| (r + e.records, b + e.bytes))
    }
}

/// The table an entity becomes: `institution-types` is `institution_types`.
pub fn table_name(entity: &str) -> String {
    entity.replace('-', "_")
}

/// The release in the manifest, from the lines of [`manifest_sql`]'s output:
/// `date,entity,records,bytes,file_bytes,url`. Other output lines are
/// ignored.
pub fn parse_manifest(output: &str) -> Result<Release, Error> {
    let invalid = |reason: String| Error::InvalidSetting {
        name: "OpenAlex manifest",
        reason,
    };
    let mut date: Option<String> = None;
    let mut entities: BTreeMap<String, Entity> = BTreeMap::new();
    for line in output.lines() {
        let fields: Vec<&str> = line.trim().split(',').collect();
        let [d, name, records, bytes, file_bytes, url] = fields[..] else {
            continue;
        };
        if !is_date(d) || !url.starts_with("s3://openalex/") {
            continue;
        }
        if !is_entity(name) {
            return Err(invalid(format!("unexpected entity name {name:?}")));
        }
        match &date {
            None => date = Some(d.to_string()),
            Some(seen) if seen != d => {
                return Err(invalid(format!("two release dates, {seen} and {d}")));
            }
            Some(_) => {}
        }
        let (records, bytes, file_bytes) =
            match (records.parse(), bytes.parse(), file_bytes.parse()) {
                (Ok(r), Ok(b), Ok(f)) => (r, b, f),
                _ => return Err(invalid(format!("bad counts in {line:?}"))),
            };
        entities
            .entry(name.to_string())
            .or_insert_with(|| Entity {
                name: name.to_string(),
                records,
                bytes,
                files: Vec::new(),
            })
            .files
            .push(File {
                url: url.to_string(),
                bytes: file_bytes,
            });
    }
    let date = date.ok_or_else(|| invalid("no files listed".into()))?;
    let mut entities: Vec<Entity> = entities.into_values().collect();
    for entity in &mut entities {
        entity.files.sort_by(|a, b| a.url.cmp(&b.url));
    }
    entities.sort_by_key(|e| (e.bytes, e.name.clone()));
    Ok(Release { date, entities })
}

/// `YYYY-MM-DD`.
fn is_date(value: &str) -> bool {
    let bytes = value.as_bytes();
    bytes.len() == 10
        && bytes.iter().enumerate().all(|(i, b)| match i {
            4 | 7 => *b == b'-',
            _ => b.is_ascii_digit(),
        })
}

/// Lowercase letters and `-`, like `institution-types`.
fn is_entity(value: &str) -> bool {
    !value.is_empty() && value.chars().all(|c| c.is_ascii_lowercase() || c == '-')
}

/// SQL that prints the manifest as `date,entity,records,bytes,file_bytes,url`
/// lines.
fn manifest_sql() -> String {
    format!(
        "{CSV}LOAD httpfs;\n\
         SELECT m.date, e.entity, e.record_count, e.content_length,\n       \
                f.meta.content_length, f.url\n\
         FROM read_json('{MANIFEST}') AS m,\n     \
              unnest(m.entities) AS t(e), unnest(e.files) AS u(f);\n"
    )
}

fn sql_list(urls: &[String]) -> String {
    urls.iter()
        .map(|url| format!("'{}'", sql_str(url)))
        .collect::<Vec<_>>()
        .join(",\n    ")
}

/// SQL that (re)creates one entity's table with exactly `files` (the copies
/// of its files in the lake's bucket) registered as its data, and prints its
/// row count. All in one transaction, which fails unless the table has
/// `records` rows: so a table of the copies is complete, or isn't there.
/// (Never drop and register again a table of the copies: DuckLake's cleanup
/// would delete the files the new one has too.) The files are one entity's,
/// with one schema; the table takes its columns from the first. Not as
/// Hive partitions: `updated_date=2026-10-14` in a path is no column, and
/// `works` has its own `updated_date`.
fn import_sql(
    limits: &Limits,
    secret: &str,
    schema: &str,
    table: &str,
    files: &[String],
    records: u64,
) -> String {
    let first = files.first().map(String::as_str).unwrap_or_default();
    let register: String = files
        .iter()
        .map(|url| {
            format!(
                "CALL ducklake_add_data_files(current_database(), '{table}', '{}', \
                 schema => '{schema}', hive_partitioning => false);\n",
                sql_str(url)
            )
        })
        .collect();
    format!(
        "{CSV}SET threads = {threads};\n\
         SET memory_limit = '{memory}';\n\
         SET temp_directory = '{home}/tmp';\n\
         LOAD httpfs;\n\
         {secret}\n\
         CREATE SCHEMA IF NOT EXISTS {schema};\n\
         BEGIN;\n\
         DROP TABLE IF EXISTS {schema}.{table};\n\
         CREATE TABLE {schema}.{table} AS FROM read_parquet('{first}', \
         hive_partitioning = false) LIMIT 0;\n\
         {register}\
         SELECT CASE WHEN count(*) <> {records} THEN error('{schema}.{table} has ' || count(*) || \
         ' rows, the manifest {records}') END FROM {schema}.{table};\n\
         COMMIT;\n\
         SELECT count(*) FROM {schema}.{table};\n",
        threads = limits.threads,
        memory = sql_str(&limits.memory_limit),
        home = setup::HOME,
        first = sql_str(first),
    )
}

fn sql_str(value: &str) -> String {
    value.replace('\'', "''")
}

/// SQL that creates the release's `release` table, once all its entities'
/// tables are complete: one row, with the counts and the copies' paths.
fn release_sql(schema: &str, release: &Release, files: &[String]) -> String {
    let (records, bytes) = release.totals();
    let works = release
        .entities
        .iter()
        .find(|e| e.name == "works")
        .map_or(0, |e| e.records);
    let entities = release
        .entities
        .iter()
        .map(|e| {
            format!(
                "{{'entity': '{}', 'table_name': '{}', 'records': {}::BIGINT, 'bytes': {}::BIGINT, \
                 'files': {}}}",
                e.name,
                table_name(&e.name),
                e.records,
                e.bytes,
                e.files.len()
            )
        })
        .collect::<Vec<_>>()
        .join(",\n    ");
    format!(
        "BEGIN;\n\
         CREATE OR REPLACE TABLE {schema}.{RELEASE} AS SELECT\n  \
           '{version}' AS version,\n  \
           DATE '{date}' AS release_date,\n  \
           {works}::BIGINT AS works,\n  \
           {records}::BIGINT AS records,\n  \
           {bytes}::BIGINT AS bytes,\n  \
           [\n    {entities}\n  ] AS entities,\n  \
           [\n    {files}\n  ] AS parquet_files,\n  \
           now() AS imported_at;\n\
         COMMIT;\n",
        version = release.version(),
        date = release.date,
        files = sql_list(files),
    )
}

/// What an entity's table holds: its rows, and its data files, of which
/// `others` are not copies under `copies` (an import before hazine kept
/// copies wrote its own).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct TableState {
    rows: u64,
    files: u64,
    others: u64,
}

/// SQL that prints `table,rows,files,others` for each table in `schema`
/// ([`TableState`]); `copies` is the URL of the release's copies,
/// `s3://bucket/sources/openalex/2026_10_14/`.
fn state_sql(schema: &str, tables: &[String], copies: &str) -> String {
    if tables.is_empty() {
        return String::new();
    }
    let copies = sql_str(copies);
    let selects = tables
        .iter()
        .map(|table| {
            format!(
                "SELECT '{table}' AS t, (SELECT count(*) FROM {schema}.{table}) AS n, \
                 count(*) AS files, count(*) FILTER (WHERE NOT starts_with(data_file, '{copies}')) \
                 AS others FROM ducklake_list_files(current_database(), '{table}', \
                 schema => '{schema}')"
            )
        })
        .collect::<Vec<_>>()
        .join("\n  UNION ALL ");
    format!("{CSV}{selects};\n")
}

/// [`state_sql`]'s output; other lines are ignored.
fn parse_state(output: &str) -> BTreeMap<String, TableState> {
    output
        .lines()
        .filter_map(|line| {
            let fields: Vec<&str> = line.trim().split(',').collect();
            let [table, rows, files, others] = fields[..] else {
                return None;
            };
            Some((
                table.to_string(),
                TableState {
                    rows: rows.parse().ok()?,
                    files: files.parse().ok()?,
                    others: others.parse().ok()?,
                },
            ))
        })
        .collect()
}

/// SQL that prints `schema,table` for every table in a release schema, and
/// `openalex,view` for every view in [`VIEW_SCHEMA`].
fn catalog_sql() -> String {
    format!(
        "{CSV}SELECT table_schema, table_name FROM information_schema.tables\n\
         WHERE (table_schema LIKE '{RELEASE_PREFIX}%' AND table_type = 'BASE TABLE')\n   \
            OR (table_schema = '{VIEW_SCHEMA}' AND table_type = 'VIEW');\n"
    )
}

/// The release schemas in the catalog, newest first, with their tables; and
/// the views in [`VIEW_SCHEMA`].
fn parse_catalog(output: &str) -> (Vec<(String, Vec<String>)>, Vec<String>) {
    let mut releases: BTreeMap<String, Vec<String>> = BTreeMap::new();
    let mut views = Vec::new();
    for (schema, table) in pairs(output) {
        if schema == VIEW_SCHEMA {
            views.push(table);
        } else if schema
            .strip_prefix(RELEASE_PREFIX)
            .is_some_and(|date| is_date(&date.replace('_', "-")))
        {
            releases.entry(schema).or_default().push(table);
        }
    }
    let mut releases: Vec<_> = releases.into_iter().collect();
    releases.reverse();
    for (_, tables) in &mut releases {
        tables.sort();
    }
    views.sort();
    (releases, views)
}

/// SQL that points the views in [`VIEW_SCHEMA`] at `tables` in `schema`, in
/// one transaction: views for tables the release lacks are dropped.
/// `openalex.release` is the release's `release` table when it has one (an
/// import before hazine copied the files has none: then only its date), and
/// `openalex.releases` is the `release` tables of every release in
/// `complete`, newest first.
fn views_sql(
    schema: &str,
    date: &str,
    tables: &[String],
    old_views: &[String],
    complete: &[String],
) -> String {
    let mut sql = format!("BEGIN;\nCREATE SCHEMA IF NOT EXISTS {VIEW_SCHEMA};\n");
    let own = ["release", "releases"];
    for view in old_views {
        if !tables.contains(view) && !own.contains(&view.as_str()) {
            sql.push_str(&format!("DROP VIEW {VIEW_SCHEMA}.{view};\n"));
        }
    }
    for table in tables.iter().filter(|t| *t != RELEASE) {
        sql.push_str(&format!(
            "CREATE OR REPLACE VIEW {VIEW_SCHEMA}.{table} AS FROM {schema}.{table};\n"
        ));
    }
    if tables.iter().any(|t| t == RELEASE) {
        sql.push_str(&format!(
            "CREATE OR REPLACE VIEW {VIEW_SCHEMA}.release AS \
             SELECT *, '{schema}' AS schema_name FROM {schema}.{RELEASE};\n"
        ));
    } else {
        sql.push_str(&format!(
            "CREATE OR REPLACE VIEW {VIEW_SCHEMA}.release AS SELECT DATE '{date}' AS release_date, \
             '{schema}' AS schema_name;\n"
        ));
    }
    if complete.is_empty() {
        sql.push_str(&format!("DROP VIEW IF EXISTS {VIEW_SCHEMA}.releases;\n"));
    } else {
        let selects = complete
            .iter()
            .map(|s| format!("FROM {s}.{RELEASE}"))
            .collect::<Vec<_>>()
            .join("\n  UNION ALL BY NAME ");
        sql.push_str(&format!(
            "CREATE OR REPLACE VIEW {VIEW_SCHEMA}.releases AS\n  {selects}\n  \
             ORDER BY release_date DESC;\n"
        ));
    }
    sql.push_str("COMMIT;\n");
    sql
}

/// The release the manifest lists now.
pub(crate) fn current_release(runner: &Runner) -> Result<Release, Error> {
    parse_manifest(&runner.run(false, &manifest_sql())?)
}

/// What `hazine openalex import` was asked to do.
#[derive(Debug, Clone, Default)]
pub struct ImportOptions {
    /// Only these entities (OpenAlex names, e.g. `works`); all without.
    pub entities: Vec<String>,
    pub threads: Option<usize>,
    pub memory_limit: Option<String>,
    pub dry_run: bool,
}

/// Import the current OpenAlex release into the lake.
pub fn import(options: ImportOptions) -> Result<(), Error> {
    let runner = if options.dry_run {
        Runner::Local
    } else {
        Runner::service("hazine openalex needs Linux")?
    };
    let full = current_release(&runner)?;
    let mut release = full.clone();
    if !options.entities.is_empty() {
        for name in &options.entities {
            if !release.entities.iter().any(|e| &e.name == name) {
                return Err(Error::InvalidSetting {
                    name: "--entities",
                    reason: format!(
                        "{name:?} is not in release {}; it has: {}",
                        release.date,
                        release
                            .entities
                            .iter()
                            .map(|e| e.name.as_str())
                            .collect::<Vec<_>>()
                            .join(", ")
                    ),
                });
            }
        }
        release
            .entities
            .retain(|e| options.entities.contains(&e.name));
    }
    let schema = release.schema();
    let version = release.version();
    let (records, bytes) = release.totals();
    tracing::info!(
        release = %release.date,
        %schema,
        entities = release.entities.len(),
        records,
        gb = format!("{:.1}", gb(bytes)),
        "OpenAlex release"
    );
    if options.dry_run {
        for entity in &release.entities {
            println!(
                "{schema}.{:<18} {:>12} rows {:>9.2} GB {:>5} files",
                table_name(&entity.name),
                entity.records,
                gb(entity.bytes),
                entity.files.len()
            );
        }
        println!(
            "copying the files unchanged to <bucket>/{SOURCES}/{version}/ first (those \
             there already are kept), and registering the copies as the tables' data \
             (replacing tables imported before); then {schema}.{RELEASE}"
        );
        println!("then: hazine openalex setup  (views in the {VIEW_SCHEMA} schema)");
        return Ok(());
    }

    let limits = Limits::new(options.threads, options.memory_limit.clone())?;
    let secret = crate::lake::installed_data_secret()?;
    tracing::info!(threads = limits.threads, memory_limit = %limits.memory_limit, "import limits");

    // Tables already complete are kept, so an interrupted import resumes;
    // a release with its release table is complete.
    let (catalog, _) = parse_catalog(&runner.run(true, &catalog_sql())?);
    let existing = catalog
        .into_iter()
        .find(|(name, _)| *name == schema)
        .map(|(_, tables)| tables)
        .unwrap_or_default();
    if existing.iter().any(|t| t == RELEASE) {
        tracing::info!(%schema, "this release is imported already");
        return Ok(());
    }
    let bucket = Bucket::from_env(
        |name| runner.env(name).map(str::to_string),
        crate::lake::installed_use_ssl()?,
    )?;
    let openalex = Bucket::public(OPENALEX_BUCKET, OPENALEX_REGION)?;
    let copies_url = bucket.url(&format!("{SOURCES}/{version}/"));
    let states = parse_state(&runner.run(true, &state_sql(&schema, &existing, &copies_url))?);

    let started = Instant::now();
    for (n, entity) in release.entities.iter().enumerate() {
        let table = table_name(&entity.name);
        let step = format!("{}/{}", n + 1, release.entities.len());
        // The bucket holds one release; a new one replaces its files.
        let current = current_release(&runner)?.date;
        if current != release.date {
            return Err(Error::InvalidSetting {
                name: "OpenAlex release",
                reason: format!(
                    "OpenAlex published {current} during the import of {}; rerun to import {current}",
                    release.date
                ),
            });
        }

        // The copies first: they become the table's data. (A table imported
        // before hazine kept copies is replaced by them.)
        let copies: Vec<FileCopy> = entity
            .files
            .iter()
            .map(|file| FileCopy {
                from: file.key().to_string(),
                to: file.copy_key(&version),
                size: file.bytes,
            })
            .collect();
        tracing::info!(
            %step,
            entity = %entity.name,
            files = copies.len(),
            gb = format!("{:.2}", gb(entity.bytes)),
            to = %bucket.url(&format!("{SOURCES}/{version}/{}/", entity.name)),
            "copying"
        );
        let begun = Instant::now();
        let (mut done, mut kept, mut done_bytes) = (0usize, 0usize, 0u64);
        let copied = bucket.copy_from(&openalex, &copies, |file, copied| {
            done += 1;
            done_bytes += file.size;
            if !copied {
                kept += 1;
            }
            if done % 100 == 0 && done < copies.len() {
                tracing::info!(
                    %step,
                    entity = %entity.name,
                    files = format!("{done}/{}", copies.len()),
                    gb = format!("{:.1}/{:.1}", gb(done_bytes), gb(entity.bytes)),
                    "copying"
                );
            }
        })?;
        let seconds = begun.elapsed().as_secs_f64().max(0.001);
        tracing::info!(
            %step,
            entity = %entity.name,
            files = copies.len(),
            kept,
            gb = format!("{:.2}", gb(copied)),
            mb_per_s = format!("{:.0}", copied as f64 / 1e6 / seconds),
            "copied"
        );

        match states.get(&table) {
            Some(state) if state.others == 0 && state.files > 0 => {
                // The copies, registered: complete, since the registration
                // checks the rows. Never registered again (see import_sql).
                if state.rows != entity.records {
                    return Err(Error::InvalidSetting {
                        name: "import",
                        reason: format!(
                            "{schema}.{table} has the copies registered, but {} rows, the \
                             manifest {}; drop the schema {schema} (DuckLake's cleanup then \
                             deletes the copies) and import again",
                            state.rows, entity.records
                        ),
                    });
                }
                tracing::info!(%step, table = %format!("{schema}.{table}"), rows = entity.records, "already imported");
                continue;
            }
            Some(state) => tracing::info!(
                %step,
                table = %format!("{schema}.{table}"),
                rows = state.rows,
                files = state.files,
                "replacing the table with the copies registered; DuckLake's cleanup deletes its \
                 own files a week on (hazine prune, or the daily update)"
            ),
            None => {}
        }
        tracing::info!(
            %step,
            table = %format!("{schema}.{table}"),
            rows = entity.records,
            files = copies.len(),
            "registering"
        );
        let begun = Instant::now();
        let urls: Vec<String> = copies.iter().map(|c| bucket.url(&c.to)).collect();
        let output = runner.run(
            true,
            &import_sql(&limits, &secret, &schema, &table, &urls, entity.records),
        )?;
        let rows = last_count(&output);
        if rows != Some(entity.records) {
            return Err(Error::InvalidSetting {
                name: "import",
                reason: format!(
                    "{schema}.{table} has {} rows, the manifest says {}; rerun to retry it",
                    rows.map_or("no".into(), |r| r.to_string()),
                    entity.records
                ),
            });
        }
        tracing::info!(
            %step,
            table = %format!("{schema}.{table}"),
            rows = entity.records,
            seconds = format!("{:.0}", begun.elapsed().as_secs_f64()),
            "imported"
        );
    }

    if release.entities.len() < full.entities.len() {
        tracing::info!(
            %schema,
            "imported the entities asked for; an import of all creates {schema}.{RELEASE}"
        );
        return Ok(());
    }
    let urls: Vec<String> = full
        .entities
        .iter()
        .flat_map(|e| &e.files)
        .map(|file| bucket.url(&file.copy_key(&version)))
        .collect();
    runner.run(true, &release_sql(&schema, &full, &urls))?;
    tracing::info!(
        %schema,
        minutes = format!("{:.0}", started.elapsed().as_secs_f64() / 60.0),
        "OpenAlex release imported; point the {VIEW_SCHEMA} views at it with: hazine openalex setup"
    );
    Ok(())
}

fn gb(bytes: u64) -> f64 {
    bytes as f64 / 1e9
}

/// What `hazine openalex setup` was asked to do.
#[derive(Debug, Clone, Default)]
pub struct SetupOptions {
    /// The release to use, e.g. `2026-10-14`; the newest imported without.
    pub release: Option<String>,
    pub dry_run: bool,
}

/// Point the views in the `openalex` schema at an imported release.
pub fn setup(options: SetupOptions) -> Result<(), Error> {
    let runner = Runner::service("hazine openalex needs Linux")?;
    let (releases, views) = parse_catalog(&runner.run(true, &catalog_sql())?);
    if releases.is_empty() {
        return Err(Error::InvalidSetting {
            name: "OpenAlex",
            reason: "no release is imported; run hazine openalex import first".into(),
        });
    }
    let (schema, tables) = match &options.release {
        Some(date) => {
            let schema = format!("{RELEASE_PREFIX}{}", date.replace('-', "_"));
            releases
                .iter()
                .find(|(name, _)| *name == schema)
                .cloned()
                .ok_or_else(|| Error::InvalidSetting {
                    name: "--release",
                    reason: format!(
                        "{date} is not imported; imported: {}",
                        releases
                            .iter()
                            .map(|(name, _)| release_date(name))
                            .collect::<Vec<_>>()
                            .join(", ")
                    ),
                })?
        }
        None => releases[0].clone(),
    };
    let date = release_date(&schema);
    if !tables.iter().any(|t| t == "works") {
        tracing::warn!(%schema, "this release has no works table; is its import finished?");
    }
    let complete: Vec<String> = releases
        .iter()
        .filter(|(_, tables)| tables.iter().any(|t| t == RELEASE))
        .map(|(name, _)| name.clone())
        .collect();
    let sql = views_sql(&schema, &date, &tables, &views, &complete);
    if options.dry_run {
        print!("{sql}");
        return Ok(());
    }
    runner.run(true, &sql)?;
    tracing::info!(
        release = %date,
        %schema,
        views = tables.len(),
        "the {VIEW_SCHEMA} schema now shows this release, e.g. FROM {VIEW_SCHEMA}.works"
    );
    Ok(())
}

/// `2026-10-14` from `openalex_2026_10_14`.
fn release_date(schema: &str) -> String {
    schema
        .strip_prefix(RELEASE_PREFIX)
        .unwrap_or(schema)
        .replace('_', "-")
}

#[cfg(test)]
mod tests {
    use super::*;

    const MANIFEST_OUTPUT: &str = "\
┌─────────┐
│ Success │
└─────────┘
2026-10-14,works,464765485,744042462611,746100581,s3://openalex/data/parquet/works/updated_date=2026-10-14/part_0001.parquet
2026-10-14,institution-types,8,1000,1000,s3://openalex/data/parquet/institution-types/updated_date=2026-10-14/part_0000.parquet
2026-10-14,works,464765485,744042462611,322063,s3://openalex/data/parquet/works/updated_date=2016-06-24/part_0000.parquet
";

    #[test]
    fn the_manifest_becomes_a_release_smallest_first() {
        let release = parse_manifest(MANIFEST_OUTPUT).unwrap();
        assert_eq!(release.date, "2026-10-14");
        assert_eq!(release.schema(), "openalex_2026_10_14");
        let names: Vec<_> = release.entities.iter().map(|e| e.name.as_str()).collect();
        assert_eq!(names, ["institution-types", "works"]);
        let works = &release.entities[1];
        assert_eq!(works.records, 464_765_485);
        assert_eq!(works.files.len(), 2);
        assert!(
            works.files[0].url.contains("2016-06-24"),
            "files are sorted"
        );
        assert_eq!(works.files[0].bytes, 322_063);
        assert_eq!(release.totals(), (464_765_493, 744_042_463_611));
        assert_eq!(release.version(), "2026_10_14");
    }

    #[test]
    fn the_copies_keep_openalex_paths_under_the_version() {
        let release = parse_manifest(MANIFEST_OUTPUT).unwrap();
        let file = &release.entities[1].files[1];
        assert_eq!(
            file.key(),
            "data/parquet/works/updated_date=2026-10-14/part_0001.parquet"
        );
        assert_eq!(
            file.copy_key(&release.version()),
            "sources/openalex/2026_10_14/works/updated_date=2026-10-14/part_0001.parquet"
        );
    }

    #[test]
    fn mixed_releases_and_bad_names_are_refused() {
        let mixed = "2026-10-14,works,1,1,1,s3://openalex/a.parquet\n\
                     2027-01-13,works,1,1,1,s3://openalex/b.parquet\n";
        assert!(parse_manifest(mixed).is_err());
        let bad = "2026-10-14,Works;drop,1,1,1,s3://openalex/a.parquet\n";
        assert!(parse_manifest(bad).is_err());
        assert!(parse_manifest("nothing here\n").is_err());
    }

    #[test]
    fn entity_names_become_table_names() {
        assert_eq!(table_name("institution-types"), "institution_types");
        assert_eq!(table_name("works"), "works");
    }

    #[test]
    fn the_import_reads_exactly_the_copies() {
        let release = parse_manifest(MANIFEST_OUTPUT).unwrap();
        let limits = Limits {
            threads: 8,
            memory_limit: "30GB".into(),
        };
        let urls: Vec<String> = release.entities[1]
            .files
            .iter()
            .map(|f| format!("s3://lake/{}", f.copy_key(&release.version())))
            .collect();
        let sql = import_sql(
            &limits,
            "CREATE SECRET hazine_data (TYPE s3);",
            "openalex_2026_10_14",
            "works",
            &urls,
            464_765_485,
        );
        let first =
            "s3://lake/sources/openalex/2026_10_14/works/updated_date=2016-06-24/part_0000.parquet";
        for part in [
            "SET threads = 8;".to_string(),
            "SET memory_limit = '30GB';".into(),
            "CREATE SECRET hazine_data (TYPE s3);".into(),
            "CREATE SCHEMA IF NOT EXISTS openalex_2026_10_14;\nBEGIN;\n".into(),
            "DROP TABLE IF EXISTS openalex_2026_10_14.works;".into(),
            format!(
                "CREATE TABLE openalex_2026_10_14.works AS FROM read_parquet('{first}', \
                 hive_partitioning = false) LIMIT 0;"
            ),
            format!(
                "CALL ducklake_add_data_files(current_database(), 'works', '{first}', \
                 schema => 'openalex_2026_10_14', hive_partitioning => false);"
            ),
            "SELECT CASE WHEN count(*) <> 464765485 THEN error(".into(),
            "END FROM openalex_2026_10_14.works;\nCOMMIT;\n".into(),
            "SELECT count(*) FROM openalex_2026_10_14.works;".into(),
        ] {
            assert!(sql.contains(&part), "{part} missing from\n{sql}");
        }
        assert_eq!(
            sql.matches("ducklake_add_data_files").count(),
            2,
            "each copy"
        );
        assert!(!sql.contains("s3://openalex"), "not OpenAlex's bucket");
        assert!(!sql.contains("*.parquet"), "no globs");
    }

    #[test]
    fn the_release_table_counts_the_whole_release() {
        let release = parse_manifest(MANIFEST_OUTPUT).unwrap();
        let sql = release_sql(
            "openalex_2026_10_14",
            &release,
            &["s3://lake/sources/openalex/2026_10_14/works/a.parquet".into()],
        );
        for part in [
            "BEGIN;\nCREATE OR REPLACE TABLE openalex_2026_10_14.release AS SELECT",
            "'2026_10_14' AS version,",
            "DATE '2026-10-14' AS release_date,",
            "464765485::BIGINT AS works,",
            "464765493::BIGINT AS records,",
            "744042463611::BIGINT AS bytes,",
            "{'entity': 'institution-types', 'table_name': 'institution_types', \
             'records': 8::BIGINT, 'bytes': 1000::BIGINT, 'files': 1}",
            "'s3://lake/sources/openalex/2026_10_14/works/a.parquet'",
            "] AS parquet_files,",
            "COMMIT;\n",
        ] {
            assert!(sql.contains(part), "{part} missing from\n{sql}");
        }
    }

    #[test]
    fn catalogs_are_parsed_from_output() {
        let (releases, views) = parse_catalog(
            "openalex_2026_10_14,works\nopenalex_2026_10_14,authors\n\
             openalex_2027_01_13,works\nopenalex,works\nopenalex,release\n\
             openalex_scratch,x\n│ junk │\n",
        );
        assert_eq!(releases[0].0, "openalex_2027_01_13", "newest first");
        assert_eq!(releases[1].1, ["authors", "works"]);
        assert_eq!(releases.len(), 2, "openalex_scratch is not a release");
        assert_eq!(views, ["release", "works"]);
        assert_eq!(state_sql("s", &[], "s3://lake/c/"), "");
        let state = state_sql("s", &["works".into()], "s3://lake/c/");
        assert!(state.starts_with(".mode csv\n"));
        assert!(state.contains("(SELECT count(*) FROM s.works) AS n"));
        assert!(state.contains("NOT starts_with(data_file, 's3://lake/c/')"));
        assert!(
            state.contains("FROM ducklake_list_files(current_database(), 'works', schema => 's');")
        );
        let states = parse_state("│ junk │\nworks,10,2,0\nauthors,5,1,1\n");
        assert_eq!(
            states["works"],
            TableState {
                rows: 10,
                files: 2,
                others: 0
            }
        );
        assert_eq!(states["authors"].others, 1);
        assert_eq!(states.len(), 2);
    }

    #[test]
    fn views_follow_the_release() {
        let sql = views_sql(
            "openalex_2027_01_13",
            "2027-01-13",
            &["authors".into(), "release".into(), "works".into()],
            &[
                "concepts".into(),
                "release".into(),
                "releases".into(),
                "works".into(),
            ],
            &["openalex_2027_01_13".into(), "openalex_2026_10_14".into()],
        );
        assert!(sql.starts_with("BEGIN;\nCREATE SCHEMA IF NOT EXISTS openalex;\n"));
        assert!(sql.contains("DROP VIEW openalex.concepts;"));
        assert!(!sql.contains("DROP VIEW openalex.release;"));
        assert!(!sql.contains("DROP VIEW openalex.releases;"));
        assert!(
            sql.contains(
                "CREATE OR REPLACE VIEW openalex.works AS FROM openalex_2027_01_13.works;"
            )
        );
        assert!(sql.contains(
            "CREATE OR REPLACE VIEW openalex.release AS SELECT *, 'openalex_2027_01_13' \
             AS schema_name FROM openalex_2027_01_13.release;"
        ));
        assert!(sql.contains(
            "CREATE OR REPLACE VIEW openalex.releases AS\n  \
             FROM openalex_2027_01_13.release\n  \
             UNION ALL BY NAME FROM openalex_2026_10_14.release\n  \
             ORDER BY release_date DESC;"
        ));
        assert!(sql.ends_with("COMMIT;\n"));
        assert_eq!(release_date("openalex_2027_01_13"), "2027-01-13");

        // A release imported before hazine kept the files has no release
        // table: its date only, and no releases.
        let old = views_sql(
            "openalex_2026_10_14",
            "2026-10-14",
            &["works".into()],
            &[],
            &[],
        );
        assert!(old.contains("SELECT DATE '2026-10-14' AS release_date"));
        assert!(old.contains("DROP VIEW IF EXISTS openalex.releases;"));
    }
}

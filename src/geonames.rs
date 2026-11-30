//! `hazine geonames`: import the GeoNames populated places into the lake, and
//! point a stable `geonames` schema at the newest import.
//!
//! GeoNames (<https://www.geonames.org>, CC BY 4.0) publishes its dumps daily
//! without releases, so a version is the dump's date: the latest
//! modification date of a place in it (`2026_11_30`). hazine imports three
//! files, read with commonmeta's GeoNames parsers: `cities500.zip` (the
//! places with a population of at least 500), `admin1CodesASCII.txt` (the
//! names of states and provinces) and `countryInfo.txt`.
//!
//! `import` uses the files in commonmeta's cache
//! (`~/.cache/commonmeta/geonames`, root's and the sudo user's) when they
//! were downloaded this calendar month (today, for daily updates), or
//! downloads them there. It
//! converts each to Parquet and stores the original files and the Parquet
//! files in the lake's bucket under `sources/geonames/<version>/`. It then
//! creates a schema named after the version (`geonames_2026_11_30`) with
//! the tables `places`, `admin1`, `countries` and `release`. `setup` creates
//! views in the `geonames` schema on the tables of the newest (or a chosen)
//! version, and `releases` and `history` views over every imported version.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime};

use arrow_schema::{DataType, Field, Schema};
use commonmeta::geonames::{Admin1, CountryInfo, GeoName};
use serde::Serialize;

use crate::Error;
use crate::cache;
use crate::geolite2::{self, Geolite2};
use crate::lake::{CSV, Limits, Runner, last_count, pairs, register_sql};
use crate::parts::{Layout, Part, Parts};
use crate::s3::Bucket;
use crate::setup;
use crate::tempdir::TempDir;

/// The schema with views on the tables of the version in use.
pub const VIEW_SCHEMA: &str = "geonames";

/// The prefix of the schemas holding one version each.
const RELEASE_PREFIX: &str = "geonames_";

/// Where in the lake's bucket the original files and the Parquet files go.
const SOURCES: &str = "sources/geonames";

/// commonmeta's cache namespace for the files.
const CACHE: &str = "geonames";

/// GeoNames' dump directory.
const DUMP: &str = "https://download.geonames.org/export/dump";

/// The files, by table.
const PLACES_FILE: &str = "cities500.zip";
const ADMIN1_FILE: &str = "admin1CodesASCII.txt";
const COUNTRIES_FILE: &str = "countryInfo.txt";
const FILES: [&str; 3] = [PLACES_FILE, ADMIN1_FILE, COUNTRIES_FILE];

/// The tables of a version.
const PLACES: &str = "places";
const ADMIN1: &str = "admin1";
const COUNTRIES: &str = "countries";
const RELEASE: &str = "release";

/// Rows per Parquet row group; a table is one Parquet file.
const BATCH: usize = 50_000;

const LINUX_ONLY: &str = "hazine geonames needs Linux (use --output to convert elsewhere)";

/// A version: the date of a dump.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Version {
    /// `2026_11_30`
    date: String,
}

impl Version {
    /// From an ISO date, `2026-11-30`.
    fn from_date(date: &str) -> Result<Self, Error> {
        let bytes = date.as_bytes();
        let is_day = bytes.len() == 10
            && bytes.iter().enumerate().all(|(i, b)| match i {
                4 | 7 => *b == b'-',
                _ => b.is_ascii_digit(),
            });
        if !is_day {
            return Err(Error::InvalidSetting {
                name: "GeoNames version",
                reason: format!("{date:?} is not a date like 2026-11-30"),
            });
        }
        Ok(Version {
            date: date.replace('-', "_"),
        })
    }

    /// `2026_11_30`, as [`Version`] displays (or `2026-11-30`).
    pub fn parse(value: &str) -> Result<Self, Error> {
        Version::from_date(&value.replace('_', "-")).map_err(|_| Error::InvalidSetting {
            name: "GeoNames version",
            reason: format!("{value:?} is not like 2026_11_30"),
        })
    }

    fn from_schema(schema: &str) -> Option<Self> {
        Version::parse(schema.strip_prefix(RELEASE_PREFIX)?).ok()
    }

    /// `geonames_2026_11_30`.
    pub fn schema(&self) -> String {
        format!("{RELEASE_PREFIX}{self}")
    }

    /// `2026-11-30`.
    fn iso(&self) -> String {
        self.date.replace('_', "-")
    }
}

impl std::fmt::Display for Version {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.date)
    }
}

/// A file on this host.
#[derive(Debug, Clone)]
struct Local {
    name: &'static str,
    path: PathBuf,
    size: u64,
}

fn age(path: &Path) -> Option<Duration> {
    let modified = std::fs::metadata(path).ok()?.modified().ok()?;
    Some(
        SystemTime::now()
            .duration_since(modified)
            .unwrap_or_default(),
    )
}

/// The three files: in `dir`; or the newest copy of each in a cache while it
/// is fresh, else (with `download`) downloaded into commonmeta's cache, the
/// cached copy first removed with `refresh`. `None` when a file is not on
/// this host and `download` is off.
fn find_files(
    dir: Option<&Path>,
    download: bool,
    refresh: bool,
    every: crate::update::Every,
) -> Result<Option<Vec<Local>>, Error> {
    let mut found = Vec::new();
    for name in FILES {
        let path = match dir {
            Some(dir) => {
                let path = dir.join(name);
                if !path.is_file() {
                    return Err(Error::InvalidSetting {
                        name: "--dir",
                        reason: format!("{} has no {name}", dir.display()),
                    });
                }
                path
            }
            None => {
                let cached = if refresh {
                    None
                } else {
                    cache::dirs(CACHE)
                        .into_iter()
                        .map(|dir| dir.join(name))
                        .filter(|path| path.is_file())
                        .filter_map(|path| Some((age(&path)?, path)))
                        .filter(|(age, _)| *age <= every.cache_age_limit())
                        .min_by_key(|(age, _)| *age)
                        .map(|(_, path)| path)
                };
                match cached {
                    Some(path) => path,
                    None if download => {
                        if refresh {
                            let stale = commonmeta::io_utils::cache_dir(CACHE).join(name);
                            if stale.is_file() {
                                std::fs::remove_file(&stale)?;
                            }
                        }
                        tracing::info!(file = name, "downloading from GeoNames");
                        commonmeta::io_utils::ensure_cached_path(
                            &format!("{DUMP}/{name}"),
                            CACHE,
                            name,
                            every.cache_age_limit(),
                        )
                        .map_err(|e| Error::Import(format!("downloading {name}: {e}")))?
                        .0
                    }
                    None => return Ok(None),
                }
            }
        };
        let size = std::fs::metadata(&path)?.len();
        found.push(Local { name, path, size });
    }
    Ok(Some(found))
}

/// The three files, parsed.
struct Dump {
    version: Version,
    places: Vec<GeoName>,
    admin1: Vec<Admin1>,
    countries: Vec<CountryInfo>,
}

fn read(files: &[Local], name: &str) -> Result<Vec<u8>, Error> {
    let local = files
        .iter()
        .find(|local| local.name == name)
        .expect("find_files finds every file");
    Ok(std::fs::read(&local.path)?)
}

/// Parse the files with commonmeta's parsers. The version is the latest
/// modification date of a place.
fn parse(files: &[Local]) -> Result<Dump, Error> {
    let zip = read(files, PLACES_FILE)?;
    let txt = commonmeta::io_utils::unzip_first_txt(&zip)
        .map_err(|e| Error::Import(format!("{PLACES_FILE}: {e}")))?;
    let places = commonmeta::geonames::parse_txt(&txt);
    let admin1 = commonmeta::geonames::parse_admin1_txt(&read(files, ADMIN1_FILE)?);
    let countries = commonmeta::geonames::parse_country_info_txt(&read(files, COUNTRIES_FILE)?);
    for (name, empty) in [
        (PLACES_FILE, places.is_empty()),
        (ADMIN1_FILE, admin1.is_empty()),
        (COUNTRIES_FILE, countries.is_empty()),
    ] {
        if empty {
            return Err(Error::Import(format!("{name} holds no GeoNames records")));
        }
    }
    let latest = places
        .iter()
        .map(|place| place.date_modified.as_str())
        .filter(|date| Version::from_date(date).is_ok())
        .max()
        .ok_or_else(|| Error::Import(format!("{PLACES_FILE} has no modification dates")))?;
    Ok(Dump {
        version: Version::from_date(latest)?,
        places,
        admin1,
        countries,
    })
}

/// A place, as a Parquet row.
#[derive(Serialize)]
struct PlaceRow<'a> {
    id: i64,
    name: &'a str,
    latitude: f64,
    longitude: f64,
    feature_class: &'a str,
    feature_code: &'a str,
    country_code: &'a str,
    admin1_code: Option<&'a str>,
    admin2_code: Option<&'a str>,
    population: i64,
    timezone: &'a str,
    date_modified: Option<&'a str>,
}

impl<'a> From<&'a GeoName> for PlaceRow<'a> {
    fn from(place: &'a GeoName) -> Self {
        let some = |value: &'a str| (!value.is_empty()).then_some(value);
        PlaceRow {
            id: place.id,
            name: &place.name,
            latitude: place.latitude,
            longitude: place.longitude,
            feature_class: &place.feature_class,
            feature_code: &place.feature_code,
            country_code: &place.country_code,
            admin1_code: some(&place.admin1_code),
            admin2_code: some(&place.admin2_code),
            population: place.population,
            timezone: &place.timezone,
            date_modified: some(&place.date_modified)
                .filter(|date| Version::from_date(date).is_ok()),
        }
    }
}

#[derive(Serialize)]
struct Admin1Row<'a> {
    /// `US.CA`
    code: &'a str,
    country_code: &'a str,
    name: &'a str,
}

impl<'a> From<&'a Admin1> for Admin1Row<'a> {
    fn from(admin1: &'a Admin1) -> Self {
        Admin1Row {
            code: &admin1.key,
            country_code: admin1.key.split('.').next().unwrap_or_default(),
            name: &admin1.name,
        }
    }
}

#[derive(Serialize)]
struct CountryRow<'a> {
    iso: &'a str,
    name: &'a str,
    continent_code: &'a str,
    continent: Option<&'static str>,
}

/// The name of a GeoNames continent code.
fn continent(code: &str) -> Option<&'static str> {
    Some(match code {
        "AF" => "Africa",
        "AN" => "Antarctica",
        "AS" => "Asia",
        "EU" => "Europe",
        "NA" => "North America",
        "OC" => "Oceania",
        "SA" => "South America",
        _ => return None,
    })
}

impl<'a> From<&'a CountryInfo> for CountryRow<'a> {
    fn from(country: &'a CountryInfo) -> Self {
        CountryRow {
            iso: &country.iso,
            name: &country.country_name,
            continent_code: &country.continent_code,
            continent: continent(&country.continent_code),
        }
    }
}

fn utf8(name: &str, nullable: bool) -> Field {
    Field::new(name, DataType::Utf8, nullable)
}

fn places_schema() -> Schema {
    Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        utf8("name", false),
        Field::new("latitude", DataType::Float64, false),
        Field::new("longitude", DataType::Float64, false),
        utf8("feature_class", false),
        utf8("feature_code", false),
        utf8("country_code", false),
        utf8("admin1_code", true),
        utf8("admin2_code", true),
        Field::new("population", DataType::Int64, false),
        utf8("timezone", false),
        Field::new("date_modified", DataType::Date32, true),
    ])
}

fn admin1_schema() -> Schema {
    Schema::new(vec![
        utf8("code", false),
        utf8("country_code", false),
        utf8("name", false),
    ])
}

fn countries_schema() -> Schema {
    Schema::new(vec![
        utf8("iso", false),
        utf8("name", false),
        utf8("continent_code", false),
        utf8("continent", true),
    ])
}

/// Write `rows` as the Parquet file of `table` in `dir/<table>/`, and hand it
/// to `on_part`.
fn write_table<R: Serialize>(
    dir: &Path,
    table: &str,
    schema: Schema,
    rows: &[R],
    version: &Version,
    on_part: impl FnMut(Part) -> Result<(), Error>,
) -> Result<(), Error> {
    let dir = dir.join(table);
    std::fs::create_dir_all(&dir)?;
    let mut parts = Parts::new(
        &dir,
        schema,
        Layout {
            batch: BATCH,
            part_rows: u64::MAX,
            metadata: vec![
                ("geonames_version".into(), version.to_string()),
                ("geonames_table".into(), table.to_string()),
            ],
        },
        "converting the GeoNames dump",
        on_part,
    )?;
    for chunk in rows.chunks(BATCH) {
        parts.write(chunk)?;
    }
    parts.finish()
}

/// Write the three tables' Parquet files under `dir`, handing each to
/// `on_part` with its table.
fn convert(
    dump: &Dump,
    dir: &Path,
    mut on_part: impl FnMut(&'static str, Part) -> Result<(), Error>,
) -> Result<(), Error> {
    let places: Vec<PlaceRow> = dump.places.iter().map(PlaceRow::from).collect();
    write_table(
        dir,
        PLACES,
        places_schema(),
        &places,
        &dump.version,
        |part| on_part(PLACES, part),
    )?;
    let admin1: Vec<Admin1Row> = dump.admin1.iter().map(Admin1Row::from).collect();
    write_table(
        dir,
        ADMIN1,
        admin1_schema(),
        &admin1,
        &dump.version,
        |part| on_part(ADMIN1, part),
    )?;
    let countries: Vec<CountryRow> = dump.countries.iter().map(CountryRow::from).collect();
    write_table(
        dir,
        COUNTRIES,
        countries_schema(),
        &countries,
        &dump.version,
        |part| on_part(COUNTRIES, part),
    )
}

fn sql_str(value: &str) -> String {
    value.replace('\'', "''")
}

fn sql_list(urls: &[String]) -> String {
    urls.iter()
        .map(|url| format!("'{}'", sql_str(url)))
        .collect::<Vec<_>>()
        .join(",\n    ")
}

/// What an import stored, for the tables and the `release` table.
struct Imported {
    version: Version,
    /// Rows by table: places, admin1, countries.
    rows: [u64; 3],
    /// The Parquet file of each table, by URL.
    parquet: BTreeMap<&'static str, String>,
    source_files: Vec<String>,
    geolite2: Option<StoredGeolite2>,
}

/// MaxMind's GeoLite2 City archive, stored, and its CSV files on this host.
struct StoredGeolite2 {
    archive: geolite2::Archive,
    /// The archive in the bucket.
    source: String,
    csv_dir: PathBuf,
    /// The Parquet files DuckDB writes, by URL.
    locations: String,
    blocks: String,
}

/// SQL that (re)creates the version's tables from the uploaded Parquet in
/// one transaction, and prints the row count of `places`. `places` carries
/// the names of its admin1 area, country and continent. With GeoLite2, its
/// CSV files are first converted to Parquet in the bucket, and its tables
/// created with the others.
fn import_sql(limits: &Limits, secret: &str, imported: &Imported) -> String {
    let schema = imported.version.schema();
    let file = |table: &str| imported.parquet[table].clone();
    let [places, admin1, countries] = imported.rows;
    let (locations, blocks) = (geolite2::LOCATIONS, geolite2::BLOCKS);
    let mut sources = imported.source_files.clone();
    let mut parquet = vec![file(PLACES), file(ADMIN1), file(COUNTRIES)];
    let (convert, create, release) = match &imported.geolite2 {
        Some(g) => {
            sources.push(g.source.clone());
            parquet.extend([g.locations.clone(), g.blocks.clone()]);
            (
                geolite2::copy_sql(&g.csv_dir, &g.locations, &g.blocks),
                register_sql(&schema, locations, &g.locations)
                    + &register_sql(&schema, blocks, &g.blocks),
                format!(
                    "'{}' AS geolite2_file,\n  \
                     DATE '{}' AS geolite2_date,\n  \
                     (SELECT count(*) FROM {schema}.{locations}) AS geolite2_locations,\n  \
                     (SELECT count(*) FROM {schema}.{blocks}) AS geolite2_blocks,\n  ",
                    sql_str(&g.archive.name),
                    g.archive.date,
                ),
            )
        }
        None => (
            String::new(),
            String::new(),
            "NULL::VARCHAR AS geolite2_file,\n  NULL::DATE AS geolite2_date,\n  \
             NULL::BIGINT AS geolite2_locations,\n  NULL::BIGINT AS geolite2_blocks,\n  "
                .to_string(),
        ),
    };
    format!(
        "{CSV}SET threads = {threads};\n\
         SET memory_limit = '{memory}';\n\
         SET temp_directory = '{home}/tmp';\n\
         LOAD httpfs;\n\
         {secret}\n\
         {convert}\
         CREATE SCHEMA IF NOT EXISTS {schema};\n\
         BEGIN;\n\
         DROP TABLE IF EXISTS {schema}.{locations};\n\
         DROP TABLE IF EXISTS {schema}.{blocks};\n\
         DROP TABLE IF EXISTS {schema}.{PLACES};\n\
         DROP TABLE IF EXISTS {schema}.{ADMIN1};\n\
         DROP TABLE IF EXISTS {schema}.{COUNTRIES};\n\
         DROP TABLE IF EXISTS {schema}.{RELEASE};\n\
         {register_admin1}\
         {register_countries}\
         CREATE TABLE {schema}.{PLACES} AS\n  \
           SELECT p.*, a.name AS admin1_name, c.name AS country_name, c.continent_code, c.continent\n  \
           FROM read_parquet('{places_file}') AS p\n  \
           LEFT JOIN {schema}.{ADMIN1} AS a ON a.code = p.country_code || '.' || p.admin1_code\n  \
           LEFT JOIN {schema}.{COUNTRIES} AS c ON c.iso = p.country_code\n  \
           ORDER BY p.id;\n\
         {create}\
         CREATE TABLE {schema}.{RELEASE} AS SELECT\n  \
           '{version}' AS version,\n  \
           DATE '{date}' AS dump_date,\n  \
           '{DUMP}' AS source,\n  \
           {places}::BIGINT AS places,\n  \
           {admin1}::BIGINT AS admin1,\n  \
           {countries}::BIGINT AS countries,\n  \
           {release}\
           [\n    {sources}\n  ] AS source_files,\n  \
           [\n    {parquet}\n  ] AS parquet_files,\n  \
           now() AS imported_at;\n\
         COMMIT;\n\
         SELECT count(*) FROM {schema}.{PLACES};\n",
        threads = limits.threads,
        memory = sql_str(&limits.memory_limit),
        home = setup::HOME,
        version = imported.version,
        date = imported.version.iso(),
        places_file = sql_str(&file(PLACES)),
        register_admin1 = register_sql(&schema, ADMIN1, &file(ADMIN1)),
        register_countries = register_sql(&schema, COUNTRIES, &file(COUNTRIES)),
        sources = sql_list(&sources),
        parquet = sql_list(&parquet),
    )
}

/// SQL that prints `schema,table` for every table in a version schema.
fn catalog_sql() -> String {
    format!(
        "{CSV}SELECT table_schema, table_name FROM information_schema.tables\n\
         WHERE table_schema LIKE '{RELEASE_PREFIX}%' AND table_type = 'BASE TABLE';\n"
    )
}

/// The tables of each complete version: those with their `release` table,
/// which the import creates with the data.
fn catalog(output: &str) -> BTreeMap<Version, Vec<String>> {
    let mut tables: BTreeMap<Version, Vec<String>> = BTreeMap::new();
    for (schema, table) in pairs(output) {
        if let Some(version) = Version::from_schema(&schema)
            && version.schema() == schema
        {
            tables.entry(version).or_default().push(table);
        }
    }
    tables.retain(|_, tables| tables.iter().any(|t| t == RELEASE));
    tables
}

/// SQL that points the views in [`VIEW_SCHEMA`] at `version`'s tables, and
/// unions every imported version in `releases` and `history`.
/// The GeoLite2 views are made when the version has its tables, and dropped
/// when it hasn't.
fn views_sql(version: &Version, imported: &[Version], geolite2: bool) -> String {
    let schema = version.schema();
    let mut sql = format!("BEGIN;\nCREATE SCHEMA IF NOT EXISTS {VIEW_SCHEMA};\n");
    for table in [PLACES, ADMIN1, COUNTRIES, RELEASE] {
        sql.push_str(&format!(
            "CREATE OR REPLACE VIEW {VIEW_SCHEMA}.{table} AS FROM {schema}.{table};\n"
        ));
    }
    for table in [geolite2::LOCATIONS, geolite2::BLOCKS] {
        sql.push_str(&if geolite2 {
            format!("CREATE OR REPLACE VIEW {VIEW_SCHEMA}.{table} AS FROM {schema}.{table};\n")
        } else {
            format!("DROP VIEW IF EXISTS {VIEW_SCHEMA}.{table};\n")
        });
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
            "SELECT r.version, r.dump_date, p.* FROM {s}.{PLACES} AS p, {s}.{RELEASE} AS r"
        ))
    ));
    sql.push_str("COMMIT;\n");
    sql
}

/// What `hazine geonames import` was asked to do.
#[derive(Debug, Clone, Default)]
pub struct ImportOptions {
    /// A directory with the three files; without, commonmeta's cache.
    pub dir: Option<PathBuf>,
    /// Download the files again, though the cache has fresh ones.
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

/// Import the GeoNames dump into the lake. Blocking: call it in
/// `spawn_blocking` (the S3 client needs the Tokio runtime around it).
pub fn import(options: ImportOptions) -> Result<(), Error> {
    if options.dry_run {
        match find_files(
            options.dir.as_deref(),
            false,
            options.refresh,
            options.every,
        )? {
            Some(files) => {
                let dump = parse(&files)?;
                let schema = dump.version.schema();
                println!("version {} ({} places)", dump.version, dump.places.len());
                for local in &files {
                    println!(
                        "{:<22} {} ({:.1} MB)",
                        local.name,
                        local.path.display(),
                        local.size as f64 / 1e6
                    );
                }
                println!(
                    "would store them and their Parquet files in <bucket>/{SOURCES}/{}/, \
                     and create {schema}.{PLACES}, .{ADMIN1}, .{COUNTRIES} and .{RELEASE}",
                    dump.version
                );
            }
            None => println!(
                "files: not all fresh on this host; would download them from {DUMP}, \
                 and name the version after the dump's date"
            ),
        }
        let key = geolite2::license_key();
        match geolite2::find(options.dir.as_deref(), key.as_deref(), false)? {
            Geolite2::Off(reason) => println!("GeoLite2 City: skipped, {reason}"),
            Geolite2::Remote { name } => {
                println!("GeoLite2 City: would download {name} from MaxMind")
            }
            Geolite2::Local(archive) => println!(
                "GeoLite2 City: {} ({:.1} MB)",
                archive.path.display(),
                archive.size as f64 / 1e6
            ),
        }
        println!("then: hazine geonames setup  (views in the {VIEW_SCHEMA} schema)");
        return Ok(());
    }

    let files = find_files(options.dir.as_deref(), true, options.refresh, options.every)?
        .expect("find_files downloads when asked to");
    let dump = parse(&files)?;
    let version = dump.version.clone();
    let schema = version.schema();
    tracing::info!(%version, places = dump.places.len(), %schema, "GeoNames dump");

    if let Some(output) = &options.output {
        let dir = output.join(version.to_string());
        convert(&dump, &dir, |table, part| {
            tracing::info!(table, part = %part.path.display(), rows = part.rows, "wrote");
            Ok(())
        })?;
        let key = geolite2::license_key();
        match geolite2::find(options.dir.as_deref(), key.as_deref(), true)? {
            Geolite2::Local(archive) => {
                // DuckDB converts the CSV files: hazine has no CSV reader.
                let csv = TempDir::new()?;
                geolite2::extract(&archive, csv.path())?;
                let out = |table: &str| dir.join(format!("{table}.parquet")).display().to_string();
                Runner::Local.run(
                    false,
                    &geolite2::copy_sql(
                        csv.path(),
                        &out(geolite2::LOCATIONS),
                        &out(geolite2::BLOCKS),
                    ),
                )?;
                tracing::info!(file = %archive.name, dir = %dir.display(), "wrote GeoLite2 City");
            }
            Geolite2::Off(reason) => tracing::info!(%reason, "GeoLite2 City skipped"),
            Geolite2::Remote { .. } => unreachable!("find downloads when asked to"),
        }
        return Ok(());
    }

    let runner = Runner::service(LINUX_ONLY)?;
    let key = geolite2::license_key();
    if let Some(tables) = catalog(&runner.run(true, &catalog_sql())?).get(&version)
        && !options.force
    {
        if key.is_some() && !tables.iter().any(|t| t == geolite2::BLOCKS) {
            tracing::info!(
                %schema,
                "this version is imported already, without GeoLite2 City; \
                 --force imports it again with it"
            );
        } else {
            tracing::info!(%schema, "this version is imported already (--force imports it again)");
        }
        return Ok(());
    }
    let found = geolite2::find(options.dir.as_deref(), key.as_deref(), true)?;
    let limits = Limits::new(None, None)?;
    let secret = crate::lake::installed_data_secret()?;
    let bucket = Bucket::from_env(
        |name| runner.env(name).map(str::to_string),
        crate::lake::installed_use_ssl()?,
    )?;
    let prefix = format!("{SOURCES}/{version}");
    let dir = TempDir::new_in(&Path::new(setup::HOME).join("tmp"))?;
    let mut imported = Imported {
        version: version.clone(),
        rows: [
            dump.places.len() as u64,
            dump.admin1.len() as u64,
            dump.countries.len() as u64,
        ],
        parquet: BTreeMap::new(),
        source_files: Vec::new(),
        geolite2: None,
    };
    // New names each import: DuckLake owns the files it registers.
    let stamp = crate::day::stamp(std::time::SystemTime::now());
    convert(&dump, dir.path(), |table, part| {
        let key = format!("{prefix}/{table}-{stamp}.parquet");
        let size = bucket.upload(&part.path, &key)?;
        verify_size(&bucket, &key, size)?;
        std::fs::remove_file(&part.path)?;
        tracing::info!(table, rows = part.rows, to = %bucket.url(&key), "uploaded");
        imported.parquet.insert(table, bucket.url(&key));
        Ok(())
    })?;
    for local in &files {
        let key = format!("{prefix}/{}", local.name);
        if bucket.size(&key)? != Some(local.size) {
            bucket.upload(&local.path, &key)?;
            verify_size(&bucket, &key, local.size)?;
        }
        tracing::info!(file = %local.path.display(), to = %bucket.url(&key), "stored the original");
        imported.source_files.push(bucket.url(&key));
    }
    match found {
        Geolite2::Local(archive) => {
            let key = format!("{prefix}/{}", archive.name);
            if bucket.size(&key)? != Some(archive.size) {
                bucket.upload(&archive.path, &key)?;
                verify_size(&bucket, &key, archive.size)?;
            }
            tracing::info!(file = %archive.path.display(), to = %bucket.url(&key), "stored the original");
            // The service account reads the CSV files from a directory of
            // its own, and DuckDB writes their Parquet to the bucket.
            let csv_dir = dir.path().join("geolite2");
            std::fs::create_dir(&csv_dir)?;
            let account = runner.account().ok_or(Error::Unsupported(LINUX_ONLY))?;
            for path in [dir.path(), &csv_dir] {
                account.chown(path)?;
            }
            for path in geolite2::extract(&archive, &csv_dir)? {
                account.chown(&path)?;
            }
            let parquet = |table: &str| bucket.url(&format!("{prefix}/{table}-{stamp}.parquet"));
            imported.geolite2 = Some(StoredGeolite2 {
                locations: parquet(geolite2::LOCATIONS),
                blocks: parquet(geolite2::BLOCKS),
                source: bucket.url(&key),
                csv_dir,
                archive,
            });
        }
        Geolite2::Off(reason) => tracing::info!(%reason, "GeoLite2 City skipped"),
        Geolite2::Remote { .. } => unreachable!("find downloads when asked to"),
    }

    tracing::info!(%schema, "creating the tables");
    let output = runner.run(true, &import_sql(&limits, &secret, &imported))?;
    let rows = last_count(&output);
    if rows != Some(imported.rows[0]) {
        return Err(Error::Import(format!(
            "{schema}.{PLACES} has {} rows, {PLACES_FILE} {}; rerun with --force",
            rows.map_or("no".into(), |r| r.to_string()),
            imported.rows[0]
        )));
    }
    tracing::info!(
        %schema,
        places = imported.rows[0],
        "GeoNames imported; point the {VIEW_SCHEMA} views at it with: hazine geonames setup"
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

/// What `hazine geonames setup` was asked to do.
#[derive(Debug, Clone, Default)]
pub struct SetupOptions {
    /// The version to use, e.g. `2026_11_30`; the newest imported without.
    pub release: Option<String>,
    pub dry_run: bool,
}

/// Point the views in the `geonames` schema at an imported version.
pub fn setup(options: SetupOptions) -> Result<(), Error> {
    let runner = Runner::service(LINUX_ONLY)?;
    let catalog = catalog(&runner.run(true, &catalog_sql())?);
    let versions: Vec<Version> = catalog.keys().rev().cloned().collect();
    let Some(newest) = versions.first() else {
        return Err(Error::InvalidSetting {
            name: "GeoNames",
            reason: "no version is imported; run hazine geonames import first".into(),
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
        None => newest.clone(),
    };
    let has_geolite2 = catalog[&version].iter().any(|t| t == geolite2::BLOCKS);
    let sql = views_sql(&version, &versions, has_geolite2);
    if options.dry_run {
        print!("{sql}");
        return Ok(());
    }
    runner.run(true, &sql)?;
    tracing::info!(
        %version,
        schema = %version.schema(),
        imported = versions.len(),
        "the {VIEW_SCHEMA} schema now shows this version, e.g. FROM {VIEW_SCHEMA}.{PLACES}; \
         {VIEW_SCHEMA}.history and {VIEW_SCHEMA}.releases hold every imported version"
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn versions_are_dump_dates() {
        let v = Version::parse("2026_11_30").unwrap();
        assert_eq!(Version::parse("2026-11-30").unwrap(), v);
        assert_eq!(v.to_string(), "2026_11_30");
        assert_eq!(v.schema(), "geonames_2026_11_30");
        assert_eq!(v.iso(), "2026-11-30");
        assert_eq!(Version::from_schema("geonames_2026_11_30"), Some(v.clone()));
        assert!(Version::parse("2027_01_02").unwrap() > v);
        for bad in ["2026_11", "2026_11_30_x", "v2.16", "26_11_30"] {
            assert!(Version::parse(bad).is_err(), "{bad}");
        }
        assert_eq!(Version::from_schema("geonames"), None);
    }

    const PASADENA: &str = "5381396\tPasadena\tPasadena\t\t34.14778\t-118.14452\tP\tPPL\tUS\t\tCA\t037\t\t\t141371\t\t236\tAmerica/Los_Angeles\t2019-09-05";
    const BERLIN: &str = "2950159\tBerlin\tBerlin\tBerlin\t52.52437\t13.41053\tP\tPPLC\tDE\t\t16\t00\t11000\t11000000\t3426354\t\t74\tEurope/Berlin\t2026-11-29";

    fn write_dump(dir: &Path, places: &str) {
        commonmeta::io_utils::write_zip_archive(
            dir.join(PLACES_FILE),
            &[("cities500.txt".into(), places.as_bytes().to_vec())],
        )
        .unwrap();
        std::fs::write(
            dir.join(ADMIN1_FILE),
            "US.CA\tCalifornia\tCalifornia\t5332921\nDE.16\tBerlin\tBerlin\t2950157\n",
        )
        .unwrap();
        std::fs::write(
            dir.join(COUNTRIES_FILE),
            "#ISO\tISO3\n\
             US\tUSA\t840\tUS\tUnited States\tWashington\t9629091\t327167434\tNA\t.us\n\
             DE\tDEU\t276\tGM\tGermany\tBerlin\t357021\t82927922\tEU\t.de\n",
        )
        .unwrap();
    }

    #[test]
    fn the_version_is_the_latest_modification() {
        let dir = tempfile::tempdir().unwrap();
        write_dump(dir.path(), &format!("{PASADENA}\n{BERLIN}\n"));
        let files = find_files(Some(dir.path()), false, false, Default::default())
            .unwrap()
            .unwrap();
        assert_eq!(files.len(), 3);
        let dump = parse(&files).unwrap();
        assert_eq!(dump.version.to_string(), "2026_11_29");
        assert_eq!(
            (dump.places.len(), dump.admin1.len(), dump.countries.len()),
            (2, 2, 2)
        );
        std::fs::remove_file(dir.path().join(ADMIN1_FILE)).unwrap();
        assert!(
            find_files(Some(dir.path()), false, false, Default::default()).is_err(),
            "missing in --dir"
        );
    }

    #[test]
    fn rows_drop_empty_codes() {
        let dir = tempfile::tempdir().unwrap();
        write_dump(dir.path(), PASADENA);
        let dump = parse(
            &find_files(Some(dir.path()), false, false, Default::default())
                .unwrap()
                .unwrap(),
        )
        .unwrap();
        let row = PlaceRow::from(&dump.places[0]);
        assert_eq!(row.admin1_code, Some("CA"));
        assert_eq!(row.date_modified, Some("2019-09-05"));
        let admin1 = Admin1Row::from(&dump.admin1[0]);
        assert_eq!((admin1.code, admin1.country_code), ("US.CA", "US"));
        let country = CountryRow::from(&dump.countries[0]);
        assert_eq!(
            (country.iso, country.name, country.continent),
            ("US", "United States", Some("North America"))
        );
    }

    #[test]
    fn tables_become_parquet_files() {
        use parquet::file::reader::{FileReader, SerializedFileReader};

        let dir = tempfile::tempdir().unwrap();
        write_dump(dir.path(), &format!("{PASADENA}\n{BERLIN}\n"));
        let dump = parse(
            &find_files(Some(dir.path()), false, false, Default::default())
                .unwrap()
                .unwrap(),
        )
        .unwrap();
        let out = dir.path().join("out");
        let mut parts = Vec::new();
        convert(&dump, &out, |table, part| {
            parts.push((table, part.rows));
            Ok(())
        })
        .unwrap();
        assert_eq!(parts, [(PLACES, 2), (ADMIN1, 2), (COUNTRIES, 2)]);
        let reader = SerializedFileReader::new(
            std::fs::File::open(out.join(PLACES).join("part-00000.parquet")).unwrap(),
        )
        .unwrap();
        assert_eq!(reader.metadata().file_metadata().num_rows(), 2);
    }

    #[test]
    fn the_import_joins_names_onto_places() {
        let limits = Limits {
            threads: 2,
            memory_limit: "2GB".into(),
        };
        let url = |name: &str| format!("s3://lake/sources/geonames/2026_11_30/{name}");
        let mut imported = Imported {
            version: Version::parse("2026_11_30").unwrap(),
            rows: [237_527, 3_862, 252],
            parquet: [PLACES, ADMIN1, COUNTRIES]
                .into_iter()
                .map(|table| (table, url(&format!("{table}.parquet"))))
                .collect(),
            source_files: vec![url(PLACES_FILE)],
            geolite2: None,
        };
        let secret = "CREATE SECRET hazine_data (TYPE s3);";
        let sql = import_sql(&limits, secret, &imported);
        assert!(sql.contains("NULL::DATE AS geolite2_date,"));
        assert!(!sql.contains("COPY"));
        for part in [
            "DROP TABLE IF EXISTS geonames_2026_11_30.places;",
            "FROM read_parquet('s3://lake/sources/geonames/2026_11_30/places.parquet') AS p",
            "LEFT JOIN geonames_2026_11_30.admin1 AS a ON a.code = p.country_code || '.' || p.admin1_code",
            "DATE '2026-11-30' AS dump_date,",
            "237527::BIGINT AS places,",
            "'s3://lake/sources/geonames/2026_11_30/cities500.zip'",
            "COMMIT;\nSELECT count(*) FROM geonames_2026_11_30.places;",
        ] {
            assert!(sql.contains(part), "{part} missing from\n{sql}");
        }

        imported.geolite2 = Some(StoredGeolite2 {
            archive: geolite2::Archive {
                name: "GeoLite2-City-CSV_20261127.zip".into(),
                date: "2026-11-27".into(),
                path: "/var/cache/GeoLite2-City-CSV_20261127.zip".into(),
                size: 1,
            },
            source: url("GeoLite2-City-CSV_20261127.zip"),
            csv_dir: "/var/lib/hazine/tmp/hazine-x/geolite2".into(),
            locations: url("geolite2_city_locations.parquet"),
            blocks: url("geolite2_city_blocks.parquet"),
        });
        let sql = import_sql(&limits, secret, &imported);
        let copy = sql.find("COPY (").expect("GeoLite2 is converted");
        assert!(copy < sql.find("BEGIN;").unwrap(), "before the transaction");
        for part in [
            "TO 's3://lake/sources/geonames/2026_11_30/geolite2_city_blocks.parquet' (FORMAT parquet",
            "DROP TABLE IF EXISTS geonames_2026_11_30.geolite2_city_blocks;",
            "CREATE TABLE geonames_2026_11_30.geolite2_city_locations AS FROM read_parquet(\
             's3://lake/sources/geonames/2026_11_30/geolite2_city_locations.parquet') LIMIT 0;\n\
             CALL ducklake_add_data_files(current_database(), 'geolite2_city_locations', \
             's3://lake/sources/geonames/2026_11_30/geolite2_city_locations.parquet', \
             schema => 'geonames_2026_11_30');",
            "DATE '2026-11-27' AS geolite2_date,",
            "(SELECT count(*) FROM geonames_2026_11_30.geolite2_city_blocks) AS geolite2_blocks,",
            "'s3://lake/sources/geonames/2026_11_30/GeoLite2-City-CSV_20261127.zip'",
        ] {
            assert!(sql.contains(part), "{part} missing from\n{sql}");
        }
    }

    #[test]
    fn complete_versions_are_found_newest_first() {
        let versions: Vec<Version> = catalog(
            "geonames_2026_11_30,places\ngeonames_2026_11_30,release\n\
             geonames_2026_10_01,places\ngeonames_2026_10_01,release\n\
             geonames_2026_12_01,places\ngeonames,places\ngeonames_scratch,x\n",
        )
        .into_keys()
        .rev()
        .collect();
        let names: Vec<String> = versions.iter().map(Version::to_string).collect();
        assert_eq!(
            names,
            ["2026_11_30", "2026_10_01"],
            "2026_12_01 lacks its release table"
        );
        assert!(views_sql(&versions[0], &versions, true).contains(
            "CREATE OR REPLACE VIEW geonames.geolite2_city_blocks AS \
                 FROM geonames_2026_11_30.geolite2_city_blocks;"
        ));
        let sql = views_sql(&versions[0], &versions, false);
        assert!(sql.contains("DROP VIEW IF EXISTS geonames.geolite2_city_blocks;"));
        assert!(sql.contains(
            "CREATE OR REPLACE VIEW geonames.places AS FROM geonames_2026_11_30.places;"
        ));
        assert!(sql.contains(
            "SELECT r.version, r.dump_date, p.* FROM geonames_2026_10_01.places AS p, \
             geonames_2026_10_01.release AS r\n  UNION ALL BY NAME SELECT"
        ));
    }
}

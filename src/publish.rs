//! `hazine publish`: put releases of the lake's open sources into a public
//! bucket (e.g. Cloudflare R2 behind `https://data.commonmeta.org`), with a
//! manifest each, and a read-only DuckLake catalog over them and OpenAlex's
//! own Parquet files on AWS, which anyone attaches with DuckDB:
//!
//! ```sql
//! CREATE SECRET openalex (TYPE s3, KEY_ID '', SECRET '', REGION 'us-east-1', SCOPE 's3://openalex');
//! ATTACH 'ducklake:https://data.commonmeta.org/catalog.ducklake' AS commonmeta (READ_ONLY);
//! ```
//!
//! A source's version is written table by table with DuckDB's `COPY`, as
//! `<source>/<version>/<table>/part_N.parquet`, its row counts checked
//! against the lake; then `manifests/<source>/<version>.json`, `index.json`
//! (the version of each source in the catalog) and `catalog.ducklake`,
//! which names every file by its public URL. Only sources whose licence
//! allows it can be published, and never GeoLite2. The public bucket's
//! settings are in `/etc/hazine/public.env`, apart from `hazine.env`, which
//! `hazine setup` rewrites.

use std::collections::BTreeMap;
use std::path::Path;

use serde_json::{Value, json};

use crate::Error;
use crate::lake::{CSV, Limits, Runner, pairs};
use crate::s3::Bucket;
use crate::setup;

/// The public bucket's settings, beside `hazine.env`.
const PUBLIC_ENV: &str = "public.env";

/// What a source may be published as: its licence, a title, and the tables
/// never to publish (GeoLite2's licence forbids passing it on).
struct Source {
    name: &'static str,
    title: &'static str,
    license: &'static str,
    excluded: &'static [&'static str],
}

const SOURCES: [Source; 7] = [
    Source {
        name: "ror",
        title: "Research Organization Registry (ROR)",
        license: "CC0-1.0",
        excluded: &[],
    },
    Source {
        name: "orcid",
        title: "ORCID public data file",
        license: "CC0-1.0",
        excluded: &[],
    },
    Source {
        name: "comet",
        title: "COMET enrichments of DataCite records",
        license: "CC0-1.0",
        excluded: &[],
    },
    Source {
        name: "wikidata",
        title: "Wikidata organization identifiers",
        license: "CC0-1.0",
        excluded: &[],
    },
    Source {
        name: "crossref",
        title: "Crossref journals (commonmeta)",
        license: "CC0-1.0",
        excluded: &[],
    },
    Source {
        name: "datacite",
        title: "DataCite clients (commonmeta)",
        license: "CC0-1.0",
        excluded: &[],
    },
    Source {
        name: "geonames",
        title: "GeoNames countries, places and first-level divisions",
        license: "CC-BY-4.0",
        excluded: &["geolite2_"],
    },
];

/// Cache-Control of the files that change: manifests, the index, the
/// catalog. (The Parquet files, written by DuckDB, carry none.)
const SHORT: &str = "public, max-age=300";

/// Parquet files at most this big; bigger tables get several.
const FILE_SIZE: &str = "256MB";

/// What `hazine publish` was asked to do.
#[derive(Debug, Clone, Default)]
pub struct Options {
    /// The source to publish; none: only rebuild the catalog.
    pub source: Option<String>,
    /// Its version [default: the one its `release` view shows].
    pub version: Option<String>,
    /// Leave OpenAlex out of the catalog.
    pub no_openalex: bool,
    /// Show what would be published; write nothing.
    pub dry_run: bool,
}

/// The public bucket, as `public.env` describes it.
struct Public {
    /// `https://<account>.eu.r2.cloudflarestorage.com`
    endpoint: String,
    bucket: String,
    /// `https://data.commonmeta.org`, where the bucket is read.
    url: String,
    env: Vec<(String, String)>,
}

impl Public {
    fn read() -> Result<Self, Error> {
        let path = Path::new(setup::ETC).join(PUBLIC_ENV);
        let env = setup::read_env(&path, false)?;
        let get = |name: &str| {
            env.get(name)
                .filter(|v| !v.is_empty())
                .cloned()
                .ok_or_else(|| Error::InvalidSetting {
                    name: "public.env",
                    reason: format!(
                        "{} has no {name}; it needs HAZINE_PUBLIC_S3_ENDPOINT, \
                         HAZINE_PUBLIC_S3_KEY_ID, HAZINE_PUBLIC_S3_SECRET, \
                         HAZINE_PUBLIC_BUCKET and HAZINE_PUBLIC_URL",
                        path.display()
                    ),
                })
        };
        let public = Public {
            endpoint: get("HAZINE_PUBLIC_S3_ENDPOINT")?
                .trim_end_matches('/')
                .to_string(),
            bucket: get("HAZINE_PUBLIC_BUCKET")?,
            url: get("HAZINE_PUBLIC_URL")?.trim_end_matches('/').to_string(),
            env: Vec::new(),
        };
        // The keys reach DuckDB only through its environment.
        get("HAZINE_PUBLIC_S3_KEY_ID")?;
        get("HAZINE_PUBLIC_S3_SECRET")?;
        Ok(Public {
            env: env.into_iter().collect(),
            ..public
        })
    }

    fn bucket(&self) -> Result<Bucket, Error> {
        let get = |name: &str| {
            self.env
                .iter()
                .find(|(k, _)| k == name)
                .map(|(_, v)| v.as_str())
                .unwrap_or_default()
        };
        Bucket::with_keys(
            &self.endpoint,
            &self.bucket,
            get("HAZINE_PUBLIC_S3_KEY_ID"),
            get("HAZINE_PUBLIC_S3_SECRET"),
        )
    }

    /// The secret that lets DuckDB write to the bucket, keys from its env.
    fn secret_sql(&self) -> String {
        let host = self
            .endpoint
            .trim_start_matches("https://")
            .trim_start_matches("http://");
        format!(
            "CREATE SECRET hazine_public (TYPE s3, KEY_ID getenv('HAZINE_PUBLIC_S3_KEY_ID'), \
             SECRET getenv('HAZINE_PUBLIC_S3_SECRET'), ENDPOINT '{}', REGION 'auto', \
             URL_STYLE 'path', SCOPE 's3://{}');\n",
            sql_str(host),
            sql_str(&self.bucket)
        )
    }

    fn public_url(&self, key: &str) -> String {
        format!("{}/{key}", self.url)
    }
}

/// `value` inside single quotes in SQL.
fn sql_str(value: &str) -> String {
    value.replace('\'', "''")
}

/// `key,number` lines of DuckDB's CSV output (a URL or `schema.table`
/// key, which [`pairs`] doesn't take), other lines ignored.
fn counts(output: &str) -> BTreeMap<String, u64> {
    output
        .lines()
        .filter_map(|line| {
            let (key, n) = line.trim().rsplit_once(',')?;
            Some((key.trim_matches('"').to_string(), n.trim().parse().ok()?))
        })
        .collect()
}

/// The schema of `source`'s `version`: `ror` `v2.16` is `ror_v2_16`.
fn schema_of(source: &str, version: &str) -> String {
    let version: String = version
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() {
                c.to_ascii_lowercase()
            } else {
                '_'
            }
        })
        .collect();
    format!("{source}_{version}")
}

/// Whether `source` publishes `table`.
fn published_table(source: &Source, table: &str) -> bool {
    !source
        .excluded
        .iter()
        .any(|prefix| table.starts_with(prefix))
}

/// The release row as JSON, without the lake's own file paths (`s3://`),
/// which mean nothing outside it.
fn public_release(release: Value) -> Value {
    let private = |v: &Value| match v {
        Value::String(s) => s.starts_with("s3://"),
        Value::Array(items) => {
            !items.is_empty()
                && items
                    .iter()
                    .all(|i| i.as_str().is_some_and(|s| s.starts_with("s3://")))
        }
        _ => false,
    };
    match release {
        Value::Object(map) => Value::Object(map.into_iter().filter(|(_, v)| !private(v)).collect()),
        other => other,
    }
}

/// One published table: its rows, and its files with their sizes and rows.
#[derive(Debug, Clone, PartialEq)]
struct Table {
    rows: u64,
    files: Vec<(String, u64, u64)>,
}

/// The manifest of one published version.
fn manifest(
    source: &Source,
    version: &str,
    release: Value,
    tables: &BTreeMap<String, Table>,
    public: &Public,
    published_at: &str,
) -> Value {
    let tables: serde_json::Map<String, Value> = tables
        .iter()
        .map(|(name, table)| {
            let files: Vec<Value> = table
                .files
                .iter()
                .map(|(url, bytes, rows)| json!({"url": url, "bytes": bytes, "rows": rows}))
                .collect();
            (
                format!("{}.{name}", source.name),
                json!({"rows": table.rows, "files": files}),
            )
        })
        .collect();
    json!({
        "source": source.name,
        "title": source.title,
        "version": version,
        "license": source.license,
        "published_at": published_at,
        "published_by": "hazine",
        "release": public_release(release),
        "tables": tables,
        "catalog": public.public_url("catalog.ducklake"),
    })
}

/// The SQL that writes `tables` of `schema` to the public bucket under
/// `prefix`, a file per 256 MB.
fn copy_sql(
    limits: &Limits,
    data_secret: &str,
    public: &Public,
    schema: &str,
    tables: &[String],
    prefix: &str,
) -> String {
    let mut sql = format!(
        "{CSV}SET threads = {};\nSET memory_limit = '{}';\nSET temp_directory = '{}/tmp';\n\
         LOAD httpfs;\n{data_secret}\n{}",
        limits.threads,
        sql_str(&limits.memory_limit),
        setup::HOME,
        public.secret_sql(),
    );
    for table in tables {
        sql.push_str(&format!(
            "COPY (FROM {schema}.{table}) TO 's3://{}/{prefix}{table}' \
             (FORMAT parquet, COMPRESSION zstd, FILE_SIZE_BYTES '{FILE_SIZE}', \
             FILENAME_PATTERN 'part_{{i}}');\n",
            sql_str(&public.bucket)
        ));
    }
    sql
}

/// The SQL that builds the catalog at `path` over the published `sources`
/// (source → table → its file URLs) and, if given, OpenAlex's entities
/// (table, entity), then prints each table's rows. DuckLake can't create a
/// catalog on an `https://` data path (it checks that the folder exists),
/// so it's built on the bucket's and then given the public one: every file
/// is named by its full URL anyway, and readers only read.
fn catalog_sql(
    path: &str,
    public: &Public,
    sources: &BTreeMap<String, BTreeMap<String, Vec<String>>>,
    openalex: &[(String, String)],
) -> String {
    let mut sql = format!(
        "{CSV}LOAD httpfs;\nLOAD ducklake;\n{}\
         CREATE SECRET openalex (TYPE s3, KEY_ID '', SECRET '', REGION 'us-east-1', \
         SCOPE 's3://openalex');\n\
         ATTACH 'ducklake:{}' AS pub (DATA_PATH 's3://{}/');\n",
        public.secret_sql(),
        sql_str(path),
        sql_str(&public.bucket)
    );
    let mut counts = Vec::new();
    for (source, tables) in sources {
        sql.push_str(&format!("CREATE SCHEMA pub.{source};\n"));
        for (table, urls) in tables {
            let Some(first) = urls.first() else { continue };
            sql.push_str(&format!(
                "CREATE TABLE pub.{source}.{table} AS FROM read_parquet('{}') LIMIT 0;\n",
                sql_str(first)
            ));
            for url in urls {
                sql.push_str(&format!(
                    "CALL ducklake_add_data_files('pub', '{table}', '{}', schema => '{source}');\n",
                    sql_str(url)
                ));
            }
            counts.push(format!(
                "SELECT '{source}.{table}', count(*) FROM pub.{source}.{table}"
            ));
        }
    }
    if !openalex.is_empty() {
        sql.push_str("CREATE SCHEMA pub.openalex;\n");
        for (table, entity) in openalex {
            let glob = format!("s3://openalex/data/parquet/{entity}/**/*.parquet");
            sql.push_str(&format!(
                "CREATE TABLE pub.openalex.{table} AS FROM read_parquet('{glob}', \
                 hive_partitioning = false) LIMIT 0;\n\
                 CALL ducklake_add_data_files('pub', '{table}', '{glob}', schema => 'openalex', \
                 hive_partitioning => false);\n"
            ));
            counts.push(format!(
                "SELECT 'openalex.{table}', count(*) FROM pub.openalex.{table}"
            ));
        }
    }
    if !counts.is_empty() {
        sql.push_str(&counts.join("\nUNION ALL "));
        sql.push_str(";\n");
    }
    sql.push_str(&format!(
        "DETACH pub;\nATTACH '{}' AS meta;\n\
         UPDATE meta.ducklake_metadata SET value = '{}/' WHERE key = 'data_path';\n\
         DETACH meta;\n",
        sql_str(path),
        sql_str(&public.url)
    ));
    sql
}

/// The runner, with the public bucket's settings in its environment too.
fn runner_with(public: &Public) -> Result<Runner, Error> {
    let mut runner = Runner::service("hazine publish needs Linux")?;
    if let Runner::Service { env, .. } = &mut runner {
        env.extend(public.env.iter().cloned());
    }
    Ok(runner)
}

/// Publish a source's version (if one is given), then rebuild the catalog.
pub fn run(options: Options) -> Result<(), Error> {
    let public = Public::read()?;
    let runner = runner_with(&public)?;
    let bucket = public.bucket()?;
    let published_at = crate::day::minute(std::time::SystemTime::now());

    let mut index: Value = match bucket.get_bytes("index.json")? {
        Some(bytes) => serde_json::from_slice(&bytes)
            .map_err(|e| Error::Import(format!("index.json in the public bucket: {e}")))?,
        None => json!({"sources": {}}),
    };

    if let Some(name) = &options.source {
        let source =
            SOURCES
                .iter()
                .find(|s| s.name == name)
                .ok_or_else(|| Error::InvalidSetting {
                    name: "source",
                    reason: format!(
                        "{name:?} can't be published; these can: {}",
                        SOURCES
                            .iter()
                            .map(|s| s.name)
                            .collect::<Vec<_>>()
                            .join(", ")
                    ),
                })?;
        let entry = publish_source(&runner, &public, &bucket, source, &options, &published_at)?;
        if let Some(entry) = entry {
            index["sources"][source.name] = entry;
        } else {
            return Ok(()); // A dry run.
        }
    }

    // The catalog: every source in the index, and OpenAlex as AWS has it now.
    let mut sources: BTreeMap<String, BTreeMap<String, Vec<String>>> = BTreeMap::new();
    if let Some(entries) = index["sources"].as_object() {
        for (source, entry) in entries {
            let tables = entry["tables"].as_object().cloned().unwrap_or_default();
            for (table, urls) in tables {
                let urls = urls
                    .as_array()
                    .map(|a| {
                        a.iter()
                            .filter_map(|u| u.as_str().map(str::to_string))
                            .collect()
                    })
                    .unwrap_or_default();
                sources
                    .entry(source.clone())
                    .or_default()
                    .insert(table, urls);
            }
        }
    }
    let (openalex, expected) = if options.no_openalex {
        (Vec::new(), BTreeMap::new())
    } else {
        let release = crate::openalex::current_release(&runner)?;
        index["openalex"] = json!({"release": release.date});
        let tables: Vec<(String, String)> = release
            .entities
            .iter()
            .map(|e| (crate::openalex::table_name(&e.name), e.name.clone()))
            .collect();
        let expected: BTreeMap<String, u64> = release
            .entities
            .iter()
            .map(|e| {
                (
                    format!("openalex.{}", crate::openalex::table_name(&e.name)),
                    e.records,
                )
            })
            .collect();
        (tables, expected)
    };
    if options.dry_run {
        println!("catalog: {}", public.public_url("catalog.ducklake"));
        for (source, tables) in &sources {
            for (table, urls) in tables {
                println!("  {source}.{table}: {} files on {}", urls.len(), public.url);
            }
        }
        for (table, entity) in &openalex {
            println!("  openalex.{table}: s3://openalex/data/parquet/{entity}/");
        }
        return Ok(());
    }

    let path = format!(
        "{}/tmp/publish-{}.ducklake",
        setup::HOME,
        crate::day::stamp(std::time::SystemTime::now())
    );
    tracing::info!(
        sources = sources.len(),
        openalex = openalex.len(),
        "building the public catalog"
    );
    let built = runner.run(false, &catalog_sql(&path, &public, &sources, &openalex));
    let result = built.and_then(|output| {
        // The rows of every table, against what was published.
        let mut want: BTreeMap<String, u64> = expected;
        if let Some(entries) = index["sources"].as_object() {
            for (source, entry) in entries {
                if let Some(rows) = entry["rows"].as_object() {
                    for (table, n) in rows {
                        want.insert(format!("{source}.{table}"), n.as_u64().unwrap_or(0));
                    }
                }
            }
        }
        let got = counts(&output);
        for (table, wanted) in &want {
            if got.get(table) != Some(wanted) {
                return Err(Error::Import(format!(
                    "the public catalog's {table} has {} rows, {wanted} expected; not published",
                    got.get(table).map_or("no".to_string(), |n| n.to_string())
                )));
            }
        }
        let bytes = std::fs::read(&path)?;
        bucket.put_bytes("catalog.ducklake", bytes, "application/octet-stream", SHORT)
    });
    for leftover in [path.clone(), format!("{path}.wal")] {
        let _ = std::fs::remove_file(&leftover); // Gone already, or never written.
    }
    result?;
    index["catalog"] = json!(public.public_url("catalog.ducklake"));
    index["updated_at"] = json!(published_at);
    let index_bytes =
        serde_json::to_vec_pretty(&index).map_err(|e| Error::Import(format!("index.json: {e}")))?;
    bucket.put_bytes("index.json", index_bytes, "application/json", SHORT)?;
    tracing::info!(
        catalog = %public.public_url("catalog.ducklake"),
        "published; attach it with DuckDB (READ_ONLY)"
    );
    Ok(())
}

/// Publish `source`'s version; returns its entry for `index.json` (none for
/// a dry run).
fn publish_source(
    runner: &Runner,
    public: &Public,
    bucket: &Bucket,
    source: &Source,
    options: &Options,
    published_at: &str,
) -> Result<Option<Value>, Error> {
    let version = match &options.version {
        Some(version) => version.clone(),
        None => runner
            .run(
                true,
                &format!("{CSV}SELECT version FROM {}.release;\n", source.name),
            )?
            .lines()
            .map(str::trim)
            .rfind(|l| !l.is_empty())
            .map(|l| l.trim_matches('"').to_string())
            .ok_or_else(|| Error::Import(format!("{}.release shows no version", source.name)))?,
    };
    let schema = schema_of(source.name, &version);
    let listed = runner.run(
        true,
        &format!(
            "{CSV}SELECT table_name FROM information_schema.tables WHERE table_schema = '{}' \
             AND table_type = 'BASE TABLE' ORDER BY 1;\n",
            sql_str(&schema)
        ),
    )?;
    let tables: Vec<String> = listed
        .lines()
        .map(|l| l.trim().trim_matches('"').to_string())
        .filter(|t| crate::lake::is_identifier(t) && published_table(source, t))
        .collect();
    if tables.is_empty() {
        return Err(Error::InvalidSetting {
            name: "version",
            reason: format!(
                "the lake has no tables in {schema} (source {}, version {version})",
                source.name
            ),
        });
    }
    let counted = runner.run(
        true,
        &format!(
            "{CSV}{};\n",
            tables
                .iter()
                .map(|t| format!("SELECT '{t}', count(*) FROM {schema}.{t}"))
                .collect::<Vec<_>>()
                .join("\nUNION ALL ")
        ),
    )?;
    let rows: BTreeMap<String, u64> = pairs(&counted)
        .into_iter()
        .filter_map(|(t, n)| Some((t, n.parse().ok()?)))
        .collect();
    let prefix = format!("{}/{version}/", source.name);
    tracing::info!(source = source.name, %version, %schema, tables = ?tables, "publishing");
    if options.dry_run {
        for table in &tables {
            println!(
                "{schema}.{table}: {} rows -> {}{table}/part_N.parquet",
                rows.get(table).copied().unwrap_or(0),
                public.public_url(&prefix)
            );
        }
        println!(
            "then {}, index.json and catalog.ducklake",
            public.public_url(&format!("manifests/{}/{version}.json", source.name))
        );
        return Ok(None);
    }

    // What was published of these tables before goes: table by table, as
    // the bucket never deletes a whole source or version at once.
    for table in &tables {
        let (removed, _) = bucket.delete_prefix(&format!("{prefix}{table}"))?;
        if removed > 0 {
            tracing::info!(%prefix, %table, files = removed, "removed what was published before");
        }
    }
    let limits = Limits::new(None, None)?;
    let data_secret = crate::lake::installed_data_secret()?;
    runner.run(
        true,
        &copy_sql(&limits, &data_secret, public, &schema, &tables, &prefix),
    )?;

    // What was written: each file's size, and rows from its footer.
    let objects = bucket.list(&prefix)?;
    let footers = runner.run(
        false,
        &format!(
            "{CSV}LOAD httpfs;\n{}SELECT file_name, num_rows FROM parquet_file_metadata('s3://{}/{prefix}**/*.parquet');\n",
            public.secret_sql(),
            sql_str(&public.bucket)
        ),
    )?;
    let file_rows: BTreeMap<String, u64> = counts(&footers)
        .into_iter()
        .filter_map(|(file, n)| {
            let key = file
                .strip_prefix(&format!("s3://{}/", public.bucket))?
                .to_string();
            Some((key, n))
        })
        .collect();
    let mut published: BTreeMap<String, Table> = BTreeMap::new();
    for (key, size) in &objects {
        // Only the tables just written: the version's folder may hold others.
        let Some(table) = key
            .strip_prefix(&prefix)
            .and_then(|rest| rest.split_once('/'))
            .map(|(table, _)| table)
            .filter(|table| tables.iter().any(|t| t == table))
        else {
            continue;
        };
        let entry = published.entry(table.to_string()).or_insert(Table {
            rows: 0,
            files: Vec::new(),
        });
        let n = file_rows.get(key).copied().unwrap_or(0);
        entry.rows += n;
        entry.files.push((public.public_url(key), *size, n));
    }
    for table in &tables {
        let want = rows.get(table).copied().unwrap_or(0);
        let got = published.get(table).map_or(0, |t| t.rows);
        if want != got {
            return Err(Error::Import(format!(
                "{schema}.{table} has {want} rows, its published files {got}; rerun to retry"
            )));
        }
    }

    let release = runner
        .run(
            true,
            &format!(".mode list\n.headers off\nSELECT to_json(r) FROM {schema}.release AS r;\n"),
        )
        .ok()
        .and_then(|out| {
            out.lines()
                .rfind(|l| l.starts_with('{'))
                .map(str::to_string)
        })
        .and_then(|line| serde_json::from_str(&line).ok())
        .unwrap_or(Value::Null);
    let manifest = manifest(source, &version, release, &published, public, published_at);
    let manifest_key = format!("manifests/{}/{version}.json", source.name);
    let manifest_bytes = serde_json::to_vec_pretty(&manifest)
        .map_err(|e| Error::Import(format!("manifest: {e}")))?;
    bucket.put_bytes(&manifest_key, manifest_bytes, "application/json", SHORT)?;
    tracing::info!(
        source = source.name,
        %version,
        manifest = %public.public_url(&manifest_key),
        "published"
    );

    let tables_entry: serde_json::Map<String, Value> = published
        .iter()
        .map(|(t, table)| {
            (
                t.clone(),
                Value::Array(table.files.iter().map(|(u, _, _)| json!(u)).collect()),
            )
        })
        .collect();
    let rows_entry: serde_json::Map<String, Value> = published
        .iter()
        .map(|(t, table)| (t.clone(), json!(table.rows)))
        .collect();
    Ok(Some(json!({
        "version": version,
        "manifest": public.public_url(&manifest_key),
        "published_at": published_at,
        "license": source.license,
        "tables": tables_entry,
        "rows": rows_entry,
    })))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn public() -> Public {
        Public {
            endpoint: "https://acct.eu.r2.cloudflarestorage.com".into(),
            bucket: "commonmeta-open".into(),
            url: "https://data.commonmeta.org".into(),
            env: Vec::new(),
        }
    }

    #[test]
    fn counts_take_urls_and_dotted_names() {
        let output =
            "s3://b/ror/v2.16/organizations/part_0.parquet,152297\n\"ror.release\",1\nnoise\n";
        let got = counts(output);
        assert_eq!(got["s3://b/ror/v2.16/organizations/part_0.parquet"], 152297);
        assert_eq!(got["ror.release"], 1);
        assert_eq!(got.len(), 2);
    }

    #[test]
    fn versions_name_their_schemas() {
        assert_eq!(schema_of("ror", "v2.16"), "ror_v2_16");
        assert_eq!(
            schema_of("comet", "2026_02_06_6f4066e"),
            "comet_2026_02_06_6f4066e"
        );
        assert_eq!(schema_of("orcid", "2026_10"), "orcid_2026_10");
    }

    #[test]
    fn geolite2_is_never_published() {
        let geonames = SOURCES.iter().find(|s| s.name == "geonames").unwrap();
        assert!(published_table(geonames, "places"));
        assert!(!published_table(geonames, "geolite2_city_blocks"));
        assert!(!published_table(geonames, "geolite2_city_locations"));
        assert!(
            SOURCES
                .iter()
                .all(|s| s.name != "geolite2" && s.name != "openalex")
        );
    }

    #[test]
    fn the_lakes_paths_stay_private() {
        let release = json!({
            "version": "v2.16",
            "doi": "https://doi.org/10.5281/zenodo.1",
            "source_file": "s3://hazine/sources/ror/v2.16/x.zip",
            "parquet_files": ["s3://hazine/a.parquet", "s3://hazine/b.parquet"],
            "records": 3
        });
        let public = public_release(release);
        assert_eq!(
            public,
            json!({"version": "v2.16", "doi": "https://doi.org/10.5281/zenodo.1", "records": 3})
        );
    }

    #[test]
    fn copies_write_parts_with_the_public_secret_from_the_env() {
        let limits = Limits {
            threads: 4,
            memory_limit: "8GB".into(),
        };
        let sql = copy_sql(
            &limits,
            "CREATE SECRET hazine_data (TYPE s3);",
            &public(),
            "ror_v2_16",
            &["organizations".into(), "release".into()],
            "ror/v2.16/",
        );
        assert!(
            sql.contains("KEY_ID getenv('HAZINE_PUBLIC_S3_KEY_ID')"),
            "{sql}"
        );
        assert!(
            sql.contains("ENDPOINT 'acct.eu.r2.cloudflarestorage.com'"),
            "{sql}"
        );
        assert!(sql.contains(
            "COPY (FROM ror_v2_16.organizations) TO 's3://commonmeta-open/ror/v2.16/organizations' \
             (FORMAT parquet, COMPRESSION zstd, FILE_SIZE_BYTES '256MB', FILENAME_PATTERN 'part_{i}');"
        ), "{sql}");
    }

    #[test]
    fn the_catalog_names_files_by_their_public_urls() {
        let mut sources = BTreeMap::new();
        sources.insert(
            "ror".to_string(),
            BTreeMap::from([(
                "organizations".to_string(),
                vec![
                    "https://data.commonmeta.org/ror/v2.16/organizations/part_0.parquet"
                        .to_string(),
                ],
            )]),
        );
        let sql = catalog_sql(
            "/var/lib/hazine/tmp/p.ducklake",
            &public(),
            &sources,
            &[("institution_types".into(), "institution-types".into())],
        );
        assert!(sql.contains(
            "ATTACH 'ducklake:/var/lib/hazine/tmp/p.ducklake' AS pub (DATA_PATH 's3://commonmeta-open/');"
        ), "{sql}");
        assert!(sql.contains(
            "UPDATE meta.ducklake_metadata SET value = 'https://data.commonmeta.org/' WHERE key = 'data_path';"
        ), "{sql}");
        assert!(sql.contains(
            "CALL ducklake_add_data_files('pub', 'organizations', \
             'https://data.commonmeta.org/ror/v2.16/organizations/part_0.parquet', schema => 'ror');"
        ), "{sql}");
        assert!(sql.contains(
            "read_parquet('s3://openalex/data/parquet/institution-types/**/*.parquet', hive_partitioning = false)"
        ), "{sql}");
        assert!(
            sql.contains("SELECT 'openalex.institution_types', count(*)"),
            "{sql}"
        );
        assert!(sql.trim_end().ends_with("DETACH meta;"), "{sql}");
    }

    #[test]
    fn manifests_list_files_with_sizes_and_rows() {
        let ror = &SOURCES[0];
        let tables = BTreeMap::from([(
            "organizations".to_string(),
            Table {
                rows: 3,
                files: vec![(
                    "https://data.commonmeta.org/ror/v2.16/organizations/part_0.parquet".into(),
                    100,
                    3,
                )],
            },
        )]);
        let m = manifest(
            ror,
            "v2.16",
            json!({"version": "v2.16"}),
            &tables,
            &public(),
            "2026-12-01 10:00 UTC",
        );
        assert_eq!(m["license"], "CC0-1.0");
        assert_eq!(m["tables"]["ror.organizations"]["rows"], 3);
        assert_eq!(m["tables"]["ror.organizations"]["files"][0]["bytes"], 100);
        assert_eq!(m["catalog"], "https://data.commonmeta.org/catalog.ducklake");
    }
}

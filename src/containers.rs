//! `hazine crossref` and `hazine datacite`: register the registries of
//! containers that commonmeta prepares, Crossref's journals and DataCite's
//! clients, in the lake, and point a stable schema at the newest of each.
//!
//! commonmeta (`commonmeta import --from crossref --journals`, `commonmeta
//! import --from datacite --clients`) fetches each registry once a month
//! and keeps two files in the lake's bucket, replaced on each fetch: the
//! records as the API sent them (`sources/crossref/journals.json`,
//! `sources/datacite/clients.json`) and one row per container in flat
//! columns (`journals.parquet`, `clients.parquet`: title, publisher, ISSNs,
//! DOI, identifiers; the same columns for both). A version is the day
//! commonmeta last wrote the Parquet file (`2026_12_01`).
//!
//! `import` copies both files, unchanged, into `sources/<source>/<version>/`
//! in the bucket, and registers the copied Parquet as the table of a schema
//! named after the version (`crossref_2026_12_01.journals`,
//! `datacite_2026_12_01.clients`), next to the table `release`. It
//! registers a copy, not commonmeta's file: DuckLake owns a file it
//! registers, and commonmeta replaces its own. `setup` creates views in the
//! source's schema (`crossref`, `datacite`) on the newest (or a chosen)
//! version, and `releases` and `history` views over every imported version.

use std::collections::BTreeMap;

use crate::Error;
use crate::day;
use crate::lake::{CSV, Runner, last_count, pairs, register_sql};
use crate::s3::Bucket;

/// A registry of containers, as commonmeta keeps it in the lake's bucket.
#[derive(Debug)]
pub struct Registry {
    /// What the log calls it.
    pub label: &'static str,
    /// The schema with views on the version in use (`crossref`), the
    /// prefix of the version schemas (`crossref_`), the folder in the
    /// bucket (`sources/crossref`) and the hazine command.
    pub source: &'static str,
    /// commonmeta's file names without extension, and the table: `journals`.
    pub stem: &'static str,
    /// The commonmeta command that writes the files.
    pub writer: &'static str,
}

/// Crossref's journals.
pub const CROSSREF: Registry = Registry {
    label: "Crossref journals",
    source: "crossref",
    stem: "journals",
    writer: "commonmeta import --from crossref --journals",
};

/// DataCite's clients (the repositories that register DOIs).
pub const DATACITE: Registry = Registry {
    label: "DataCite clients",
    source: "datacite",
    stem: "clients",
    writer: "commonmeta import --from datacite --clients",
};

/// The registries, by the name of their source.
pub fn registry(source: &str) -> Option<&'static Registry> {
    [&CROSSREF, &DATACITE]
        .into_iter()
        .find(|r| r.source == source)
}

/// The table of a version that describes it.
const RELEASE: &str = "release";

const LINUX_ONLY: &str = "hazine crossref and hazine datacite need Linux";

impl Registry {
    /// `crossref_`.
    fn prefix(&self) -> String {
        format!("{}_", self.source)
    }

    /// `crossref_2026_12_01`.
    fn schema(&self, version: Version) -> String {
        format!("{}{version}", self.prefix())
    }

    fn version_of(&self, schema: &str) -> Option<Version> {
        Version::parse(schema.strip_prefix(&self.prefix())?).ok()
    }

    /// `sources/crossref`.
    fn folder(&self) -> String {
        format!("sources/{}", self.source)
    }
}

/// A version: the day (UTC) commonmeta last wrote the Parquet file.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Version {
    /// Days since 1970-01-01.
    days: i64,
}

impl Version {
    /// `2026_12_01`, as [`Version`] displays (or `2026-12-01`).
    pub fn parse(value: &str) -> Result<Self, Error> {
        let days = day::parse(value).ok_or_else(|| Error::InvalidSetting {
            name: "version",
            reason: format!("{value:?} is not like 2026_12_01"),
        })?;
        Ok(Version { days })
    }

    /// `2026-12-01`.
    fn iso(&self) -> String {
        day::format(self.days, '-')
    }
}

impl std::fmt::Display for Version {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&day::format(self.days, '_'))
    }
}

fn sql_str(value: &str) -> String {
    value.replace('\'', "''")
}

/// What an import stored, for the `release` table.
struct Imported {
    version: Version,
    /// The copy of the JSON; none when commonmeta kept none.
    json: Option<String>,
    /// The copy of the Parquet file, registered.
    parquet: String,
}

/// SQL that (re)creates the version's tables in one transaction, the copy
/// of the Parquet file registered as the registry's table, and prints its
/// row count.
fn import_sql(registry: &Registry, secret: &str, imported: &Imported) -> String {
    let version = imported.version;
    let schema = registry.schema(version);
    let table = registry.stem;
    let json = imported
        .json
        .as_deref()
        .map_or("[]::VARCHAR[]".to_string(), |url| {
            format!("['{}']", sql_str(url))
        });
    format!(
        "{CSV}LOAD httpfs;\n\
         {secret}\n\
         CREATE SCHEMA IF NOT EXISTS {schema};\n\
         BEGIN;\n\
         DROP TABLE IF EXISTS {schema}.{table};\n\
         DROP TABLE IF EXISTS {schema}.{RELEASE};\n\
         {register}\
         CREATE TABLE {schema}.{RELEASE} AS SELECT\n  \
           '{version}' AS version,\n  \
           DATE '{date}' AS modified_date,\n  \
           count(*) AS {table},\n  \
           count(*) FILTER (WHERE len(issns) > 0) AS with_issn,\n  \
           count(doi) AS with_doi,\n  \
           count(publisher) AS with_publisher,\n  \
           {json} AS source_files,\n  \
           ['{parquet}'] AS parquet_files,\n  \
           now() AS imported_at\n  \
           FROM {schema}.{table};\n\
         COMMIT;\n\
         SELECT count(*) FROM {schema}.{table};\n",
        register = register_sql(&schema, table, &imported.parquet),
        date = version.iso(),
        parquet = sql_str(&imported.parquet),
    )
}

/// SQL that prints `schema,table` for every table in a version schema.
fn catalog_sql(registry: &Registry) -> String {
    format!(
        "{CSV}SELECT table_schema, table_name FROM information_schema.tables\n\
         WHERE table_schema LIKE '{}%' AND table_type = 'BASE TABLE';\n",
        registry.prefix()
    )
}

/// The complete versions in the catalog, newest first: those with their
/// `release` table, which the import creates with the data.
fn parse_catalog(registry: &Registry, output: &str) -> Vec<Version> {
    let mut tables: BTreeMap<Version, Vec<String>> = BTreeMap::new();
    for (schema, table) in pairs(output) {
        if let Some(version) = registry.version_of(&schema)
            && registry.schema(version) == schema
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

/// SQL that points the views in the registry's schema at `version`'s
/// tables, and unions every imported version in `releases` and `history`.
fn views_sql(registry: &Registry, version: Version, imported: &[Version]) -> String {
    let view = registry.source;
    let schema = registry.schema(version);
    let mut sql = format!("BEGIN;\nCREATE SCHEMA IF NOT EXISTS {view};\n");
    for table in [registry.stem, RELEASE] {
        sql.push_str(&format!(
            "CREATE OR REPLACE VIEW {view}.{table} AS FROM {schema}.{table};\n"
        ));
    }
    // Every imported version, oldest first, to compare them.
    let mut all = imported.to_vec();
    all.sort();
    let union = |select: &dyn Fn(&str) -> String| {
        all.iter()
            .map(|v| select(&registry.schema(*v)))
            .collect::<Vec<_>>()
            .join("\n  UNION ALL BY NAME ")
    };
    sql.push_str(&format!(
        "CREATE OR REPLACE VIEW {view}.releases AS\n  {};\n",
        union(&|s| format!("FROM {s}.{RELEASE}"))
    ));
    sql.push_str(&format!(
        "CREATE OR REPLACE VIEW {view}.history AS\n  {};\n",
        union(&|s| format!(
            "SELECT r.version, r.modified_date, c.* FROM {s}.{} AS c, {s}.{RELEASE} AS r",
            registry.stem
        ))
    ));
    sql.push_str("COMMIT;\n");
    sql
}

/// What `hazine crossref import` (or `datacite`) was asked to do.
#[derive(Debug, Clone, Default)]
pub struct ImportOptions {
    /// Import again, though this version is imported.
    pub force: bool,
    /// Without commonmeta's file, warn and do nothing, rather than fail:
    /// for the scheduled updates, until commonmeta has written it.
    pub missing_ok: bool,
    pub dry_run: bool,
}

/// Register commonmeta's newest file of `registry` in the lake. Blocking:
/// call it in `spawn_blocking` (the S3 client needs the Tokio runtime
/// around it).
pub fn import(registry: &Registry, options: ImportOptions) -> Result<(), Error> {
    let runner = Runner::service(LINUX_ONLY)?;
    let bucket = Bucket::from_env(
        |name| runner.env(name).map(str::to_string),
        crate::lake::installed_use_ssl()?,
    )?;
    let stem = registry.stem;
    let folder = registry.folder();
    let parquet_key = format!("{folder}/{stem}.parquet");
    let json_key = format!("{folder}/{stem}.json");
    let Some((size, days)) = bucket.stat(&parquet_key)? else {
        let missing = format!(
            "{} isn't there: commonmeta writes it with {}",
            bucket.url(&parquet_key),
            registry.writer
        );
        if options.missing_ok {
            tracing::warn!("{missing}; nothing to import");
            return Ok(());
        }
        return Err(Error::Import(missing));
    };
    let version = Version { days };
    let schema = registry.schema(version);
    let json = bucket.stat(&json_key)?;
    tracing::info!(
        %version,
        file = %bucket.url(&parquet_key),
        mb = format!("{:.1}", size as f64 / 1e6),
        %schema,
        "{}",
        registry.label
    );
    let imported =
        parse_catalog(registry, &runner.run(true, &catalog_sql(registry))?).contains(&version);

    let prefix = format!("{folder}/{version}");
    if options.dry_run {
        if imported && !options.force {
            println!("version {version}: imported already (--force imports it again)");
        } else {
            println!(
                "version {version}: would copy {stem}.parquet{} to <bucket>/{prefix}/, and \
                 create {schema}.{stem} (the copy, registered) and {schema}.{RELEASE}; \
                 then: hazine {} setup",
                if json.is_some() {
                    format!(" and {stem}.json")
                } else {
                    String::new()
                },
                registry.source
            );
        }
        return Ok(());
    }
    if imported && !options.force {
        tracing::info!(%schema, "this version is imported already (--force imports it again)");
        return Ok(());
    }

    // The JSON as it is; the Parquet under a new name each import, since
    // DuckLake owns the file it registers.
    let json = match json {
        Some((json_size, _)) => {
            let key = format!("{prefix}/{stem}.json");
            if bucket.stat(&key)?.map(|(s, _)| s) != Some(json_size) {
                bucket.copy(&json_key, &key)?;
            }
            Some(bucket.url(&key))
        }
        None => None,
    };
    let copy = format!(
        "{prefix}/{stem}-{}.parquet",
        day::stamp(std::time::SystemTime::now())
    );
    bucket.copy(&parquet_key, &copy)?;
    match bucket.stat(&copy)? {
        Some((copied, _)) if copied == size => {}
        // commonmeta replaced it meanwhile: the next import takes that one.
        other => {
            return Err(Error::Import(format!(
                "{} has {} bytes, {} had {size} when the import began: replaced meanwhile? \
                 Try again",
                bucket.url(&copy),
                other.map_or("no".into(), |(s, _)| s.to_string()),
                bucket.url(&parquet_key)
            )));
        }
    }
    tracing::info!(from = %bucket.url(&parquet_key), to = %bucket.url(&copy), "copied");

    let stored = Imported {
        version,
        json,
        parquet: bucket.url(&copy),
    };
    let secret = crate::lake::installed_data_secret()?;
    let output = runner.run(true, &import_sql(registry, &secret, &stored))?;
    let rows = last_count(&output)
        .filter(|rows| *rows > 0)
        .ok_or_else(|| {
            Error::Import(format!(
                "{schema}.{stem} has no rows; is {} empty?",
                bucket.url(&parquet_key)
            ))
        })?;
    tracing::info!(
        %schema,
        rows,
        "{} imported; point the {} views at them with: hazine {} setup",
        registry.label,
        registry.source,
        registry.source
    );
    Ok(())
}

/// Whether any version of `registry` is imported.
pub fn any_imported(registry: &Registry) -> Result<bool, Error> {
    let runner = Runner::service(LINUX_ONLY)?;
    Ok(!parse_catalog(registry, &runner.run(true, &catalog_sql(registry))?).is_empty())
}

/// What `hazine crossref setup` (or `datacite`) was asked to do.
#[derive(Debug, Clone, Default)]
pub struct SetupOptions {
    /// The version to use, e.g. `2026_12_01`; the newest imported without.
    pub release: Option<String>,
    pub dry_run: bool,
}

/// Point the views in the registry's schema at an imported version.
pub fn setup(registry: &Registry, options: SetupOptions) -> Result<(), Error> {
    let runner = Runner::service(LINUX_ONLY)?;
    let versions = parse_catalog(registry, &runner.run(true, &catalog_sql(registry))?);
    let Some(newest) = versions.first() else {
        return Err(Error::InvalidSetting {
            name: registry.label,
            reason: format!(
                "no version is imported; run hazine {} import first",
                registry.source
            ),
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
    let sql = views_sql(registry, version, &versions);
    if options.dry_run {
        print!("{sql}");
        return Ok(());
    }
    runner.run(true, &sql)?;
    tracing::info!(
        %version,
        schema = %registry.schema(version),
        imported = versions.len(),
        "the {view} schema now shows this version, e.g. FROM {view}.{stem}; {view}.history \
         and {view}.releases hold every imported version",
        view = registry.source,
        stem = registry.stem,
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn version() -> Version {
        Version::parse("2026_12_01").unwrap()
    }

    #[test]
    fn the_version_is_the_day_commonmeta_wrote_the_file() {
        let v = version();
        assert_eq!(v.to_string(), "2026_12_01");
        assert_eq!(v.iso(), "2026-12-01");
        assert_eq!(Version::parse("2026-12-01").unwrap(), v);
        assert!(Version::parse("journals").is_err());
        assert_eq!(CROSSREF.schema(v), "crossref_2026_12_01");
        assert_eq!(DATACITE.schema(v), "datacite_2026_12_01");
        assert_eq!(CROSSREF.version_of("crossref_2026_12_01"), Some(v));
        assert_eq!(CROSSREF.version_of("datacite_2026_12_01"), None);
        assert_eq!(CROSSREF.version_of("crossref"), None);
        assert_eq!(DATACITE.folder(), "sources/datacite");
        assert_eq!(registry("datacite").unwrap().stem, "clients");
        assert!(registry("openalex").is_none());
    }

    #[test]
    fn the_import_registers_the_copy() {
        let imported = Imported {
            version: version(),
            json: Some("s3://lake/sources/crossref/2026_12_01/journals.json".into()),
            parquet: "s3://lake/sources/crossref/2026_12_01/journals-20261201T030000Z.parquet"
                .into(),
        };
        let sql = import_sql(&CROSSREF, "CREATE SECRET hazine_data (TYPE s3);", &imported);
        for part in [
            "CREATE SECRET hazine_data (TYPE s3);",
            "CREATE SCHEMA IF NOT EXISTS crossref_2026_12_01;\nBEGIN;\n",
            "DROP TABLE IF EXISTS crossref_2026_12_01.journals;",
            "CREATE TABLE crossref_2026_12_01.journals AS FROM read_parquet(\
             's3://lake/sources/crossref/2026_12_01/journals-20261201T030000Z.parquet') LIMIT 0;",
            "CALL ducklake_add_data_files(current_database(), 'journals', \
             's3://lake/sources/crossref/2026_12_01/journals-20261201T030000Z.parquet', \
             schema => 'crossref_2026_12_01');",
            "'2026_12_01' AS version,",
            "DATE '2026-12-01' AS modified_date,",
            "count(*) AS journals,",
            "count(*) FILTER (WHERE len(issns) > 0) AS with_issn,",
            "['s3://lake/sources/crossref/2026_12_01/journals.json'] AS source_files,",
            "FROM crossref_2026_12_01.journals;\nCOMMIT;\n",
            "SELECT count(*) FROM crossref_2026_12_01.journals;",
        ] {
            assert!(sql.contains(part), "{part} missing from\n{sql}");
        }
        assert!(
            !sql.contains("sources/crossref/journals.parquet"),
            "never commonmeta's own file"
        );
        let clients = import_sql(
            &DATACITE,
            "",
            &Imported {
                json: None,
                parquet: "s3://lake/sources/datacite/2026_12_01/clients-1.parquet".into(),
                ..imported
            },
        );
        for part in [
            "CREATE TABLE datacite_2026_12_01.clients AS FROM read_parquet(",
            "count(*) AS clients,",
            "[]::VARCHAR[] AS source_files,",
            "SELECT count(*) FROM datacite_2026_12_01.clients;",
        ] {
            assert!(clients.contains(part), "{part} missing from\n{clients}");
        }
    }

    #[test]
    fn catalogs_and_views() {
        let output = "crossref_2026_11_01,journals\ncrossref_2026_11_01,release\n\
                      crossref_2026_12_01,journals\ncrossref_2026_12_01,release\n\
                      crossref_2027_01_01,journals\ncrossref_scratch,release\n\
                      datacite_2026_12_01,clients\ndatacite_2026_12_01,release\n│ junk │\n";
        let versions = parse_catalog(&CROSSREF, output);
        assert_eq!(
            versions,
            [
                Version::parse("2026_12_01").unwrap(),
                Version::parse("2026_11_01").unwrap()
            ],
            "complete versions, newest first"
        );
        assert_eq!(parse_catalog(&DATACITE, output), [version()]);
        assert!(catalog_sql(&DATACITE).contains("LIKE 'datacite_%'"));
        let sql = views_sql(&CROSSREF, versions[0], &versions);
        assert!(sql.starts_with("BEGIN;\nCREATE SCHEMA IF NOT EXISTS crossref;\n"));
        assert!(sql.contains(
            "CREATE OR REPLACE VIEW crossref.journals AS FROM crossref_2026_12_01.journals;"
        ));
        assert!(sql.contains(
            "CREATE OR REPLACE VIEW crossref.releases AS\n  FROM crossref_2026_11_01.release\n  \
             UNION ALL BY NAME FROM crossref_2026_12_01.release;"
        ));
        assert!(
            sql.contains(
                "SELECT r.version, r.modified_date, c.* FROM crossref_2026_11_01.journals"
            )
        );
        assert!(sql.ends_with("COMMIT;\n"));
        let clients = views_sql(&DATACITE, version(), &[version()]);
        assert!(clients.contains(
            "CREATE OR REPLACE VIEW datacite.clients AS FROM datacite_2026_12_01.clients;"
        ));
    }
}

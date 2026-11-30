//! `hazine prune`: the retention of daily versions. The sources whose
//! versions are days (Retraction Watch, PubMed, GeoNames, Wikidata) keep a
//! version per day for a year; older ones are thinned to the first version
//! of each calendar month, which is kept for good, so that the `history`
//! views still reach back.
//!
//! Removing a version drops its schema from the lake, deletes its original
//! download and Parquet under `sources/<source>/<version>/` in the bucket,
//! and rebuilds the source's views. DuckLake's cleanup then deletes the
//! files it wrote for the dropped tables, once their snapshots are older
//! than a week. The daily updates prune their sources after importing.

use std::collections::BTreeSet;

use crate::Error;
use crate::day;
use crate::lake::{CSV, Runner};
use crate::s3::Bucket;

/// How long a daily version is kept, in days.
pub const KEEP_DAYS: i64 = 365;

/// How long DuckLake keeps snapshots (time travel) before its cleanup
/// deletes the files only they still use.
const SNAPSHOT_DAYS: i64 = 7;

/// The sources whose versions are days, with the prefix of their schemas
/// and their directory in the bucket.
const DAILY_VERSIONED: [(&str, &str, &str); 4] = [
    (
        "retractionwatch",
        "retractionwatch_",
        "sources/retractionwatch",
    ),
    ("pubmed", "pubmed_", "sources/pubmed"),
    ("geonames", "geonames_", "sources/geonames"),
    ("wikidata", "wikidata_", "sources/wikidata"),
];

const LINUX_ONLY: &str = "hazine prune needs Linux";

/// Whether a source's versions are days, so that it can be pruned.
pub fn prunable(source: &str) -> bool {
    DAILY_VERSIONED.iter().any(|(name, _, _)| *name == source)
}

/// The versions (days since 1970) to remove on `today`: those older than
/// `keep_days`, except the first version of each calendar month.
pub fn expired(versions: &[i64], today: i64, keep_days: i64) -> Vec<i64> {
    let mut sorted = versions.to_vec();
    sorted.sort_unstable();
    sorted.dedup();
    let mut months = BTreeSet::new();
    sorted
        .into_iter()
        .filter(|version| {
            // In order, the first of a month is the one inserted.
            let first_of_month = months.insert(day::month_of(*version));
            today - version >= keep_days && !first_of_month
        })
        .collect()
}

/// SQL that prints every schema of a source's versions.
fn schemas_sql(prefix: &str) -> String {
    format!(
        "{CSV}SELECT DISTINCT table_schema FROM information_schema.tables\n\
         WHERE starts_with(table_schema, '{prefix}');\n"
    )
}

/// A source's versions in the catalog, by day, with their schemas.
fn parse_schemas(output: &str, prefix: &str) -> Vec<(i64, String)> {
    let mut versions: Vec<(i64, String)> = output
        .lines()
        .map(str::trim)
        .filter_map(|schema| {
            let days = day::parse(schema.strip_prefix(prefix)?)?;
            // Only names hazine makes: `pubmed_2026_11_29`.
            (format!("{prefix}{}", day::format(days, '_')) == schema)
                .then(|| (days, schema.to_string()))
        })
        .collect();
    versions.sort();
    versions
}

/// Point a source's views at what is left.
fn setup(source: &str) -> Result<(), Error> {
    match source {
        "retractionwatch" => {
            crate::retractionwatch::setup(crate::retractionwatch::SetupOptions::default())
        }
        "pubmed" => crate::pubmed::setup(crate::pubmed::SetupOptions::default()),
        "geonames" => crate::geonames::setup(crate::geonames::SetupOptions::default()),
        "wikidata" => crate::wikidata::setup(crate::wikidata::SetupOptions::default()),
        other => Err(Error::InvalidSetting {
            name: "prune sources",
            reason: format!("{other:?} has no daily versions"),
        }),
    }
}

/// What `hazine prune` was asked to do.
#[derive(Debug, Clone)]
pub struct Options {
    /// The sources; those without daily versions are skipped.
    pub sources: Vec<String>,
    pub keep_days: i64,
    /// Show what would be removed; change nothing.
    pub dry_run: bool,
}

/// Remove the expired versions of each source. Blocking: call it in
/// `spawn_blocking` (the S3 client needs the Tokio runtime around it).
pub fn run(options: Options) -> Result<(), Error> {
    let runner = Runner::service(LINUX_ONLY)?;
    let bucket = Bucket::from_env(
        |name| runner.env(name).map(str::to_string),
        crate::lake::installed_use_ssl()?,
    )?;
    let today = day::today();
    let mut removed = 0;
    for source in &options.sources {
        let Some((_, prefix, sources)) = DAILY_VERSIONED.iter().find(|(name, _, _)| name == source)
        else {
            tracing::info!(source, "no daily versions; nothing to prune");
            continue;
        };
        let versions = parse_schemas(&runner.run(true, &schemas_sql(prefix))?, prefix);
        let days: Vec<i64> = versions.iter().map(|(days, _)| *days).collect();
        let expired = expired(&days, today, options.keep_days);
        tracing::info!(
            source,
            versions = versions.len(),
            expired = expired.len(),
            keep_days = options.keep_days,
            "retention"
        );
        for (days, schema) in versions.iter().filter(|(days, _)| expired.contains(days)) {
            let directory = format!("{sources}/{}", day::format(*days, '_'));
            if options.dry_run {
                println!("would remove {schema} and {}", bucket.url(&directory));
                continue;
            }
            runner.run(true, &format!("DROP SCHEMA IF EXISTS {schema} CASCADE;\n"))?;
            let (objects, bytes) = bucket.delete_prefix(&directory)?;
            tracing::info!(
                %schema,
                objects,
                mb = format!("{:.0}", bytes as f64 / 1e6),
                "removed the version"
            );
            removed += 1;
        }
        if !expired.is_empty() && !options.dry_run {
            setup(source)?;
        }
    }
    if !options.dry_run {
        // The files of dropped tables go once no snapshot of the last week
        // needs them: those of the versions removed now, a week from now,
        // and those of tables dropped otherwise (an OpenAlex table replaced
        // by its registered copies).
        runner.run(
            true,
            &format!(
                "CALL ducklake_expire_snapshots(current_database(), \
                 older_than => now() - INTERVAL {SNAPSHOT_DAYS} DAYS);\n\
                 CALL ducklake_cleanup_old_files(current_database(), cleanup_all => true);\n"
            ),
        )?;
        tracing::info!(removed, "pruned; DuckLake's cleanup ran");
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn days(values: &[&str]) -> Vec<i64> {
        values.iter().map(|v| day::parse(v).unwrap()).collect()
    }

    #[test]
    fn a_year_of_days_then_the_first_of_each_month() {
        let today = day::parse("2027_12_01").unwrap();
        let versions = days(&[
            "2026_10_10",
            "2026_10_20",
            "2026_11_29",
            "2026_11_30",
            "2026_12_01",
            "2026_12_02",
            "2026_12_15",
            "2027_01_05",
            "2027_06_01",
            "2027_06_02",
            "2027_11_30",
        ]);
        let expired: Vec<String> = expired(&versions, today, 365)
            .into_iter()
            .map(|d| day::format(d, '_'))
            .collect();
        // A year or older (up to 2026-12-01): all but the first of each
        // month. 2026-12-02 is 364 days old and stays, as do younger ones.
        assert_eq!(expired, ["2026_10_20", "2026_11_30"]);
        assert!(super::expired(&versions, today, 10_000).is_empty());
        assert!(super::expired(&[], today, 365).is_empty());
    }

    #[test]
    fn versions_come_from_the_schemas() {
        let output =
            "pubmed_2026_11_29\npubmed\npubmed_scratch\npubmed_2026_1_1\npubmed_2026_10_01\n";
        let versions = parse_schemas(output, "pubmed_");
        assert_eq!(
            versions.iter().map(|(_, s)| s.as_str()).collect::<Vec<_>>(),
            ["pubmed_2026_10_01", "pubmed_2026_11_29"]
        );
        assert!(schemas_sql("pubmed_").contains("starts_with(table_schema, 'pubmed_')"));
        assert!(prunable("pubmed") && prunable("wikidata") && !prunable("ror"));
    }
}

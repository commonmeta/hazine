//! `hazine update`: import whatever is new in each data source, and point its
//! views at the newest version. `hazine setup` runs it with two systemd
//! timers: daily for the sources that change every day
//! (`hazine-update-daily.timer`), monthly for the others
//! (`hazine-update-monthly.timer`).
//!
//! Sources with releases (ROR, COMET, OpenAlex) are imported only when they
//! have a release newer than the one imported: an update with nothing new
//! only asks for the newest release. The others (GeoNames, Wikidata,
//! Retraction Watch, PubMed) have no releases, and a new snapshot is taken
//! once per day or month, as the update runs. ORCID publishes once a year, so
//! it isn't updated here: import it with `hazine orcid import`.
//!
//! A source that fails doesn't stop the others; the update fails at the end,
//! naming them, so that systemd records the failure. Daily updates then prune
//! their sources' versions older than a year (see [`crate::retention`]).

use std::time::Duration;

use crate::Error;
use crate::day;

/// The sources, in the order they are updated: the small ones first, so
/// that a long OpenAlex import doesn't hold them up.
pub const SOURCES: [&str; 9] = [
    "ror",
    "geonames",
    "wikidata",
    "retractionwatch",
    "pubmed",
    "comet",
    "crossref",
    "datacite",
    "openalex",
];

/// How often an update runs, and so how new a snapshot must be.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum Every {
    Day,
    #[default]
    Month,
}

impl Every {
    /// `day` or `month`.
    pub fn parse(value: &str) -> Result<Self, Error> {
        match value.trim().to_ascii_lowercase().as_str() {
            "day" | "daily" => Ok(Every::Day),
            "month" | "monthly" => Ok(Every::Month),
            _ => Err(Error::InvalidSetting {
                name: "--every",
                reason: format!("{value:?} is not day or month"),
            }),
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Every::Day => "day",
            Every::Month => "month",
        }
    }

    /// The sources `all` stands for: those that change daily, or the others.
    pub fn default_sources(self) -> &'static [&'static str] {
        match self {
            Every::Day => &["retractionwatch", "pubmed"],
            Every::Month => &[
                "ror", "geonames", "wikidata", "comet", "crossref", "datacite", "openalex",
            ],
        }
    }

    /// The oldest a cached snapshot may be to count as this period's: from
    /// today, or from this calendar month (not 30 days: February has 28).
    pub(crate) fn cache_age_limit(self) -> Duration {
        match self {
            Every::Day => day::since_day_start(),
            Every::Month => day::since_month_start(),
        }
    }
}

/// The sources a comma-separated list names, checked; for `all`, those
/// `every` updates by default.
pub fn parse_sources(list: &str, every: Every) -> Result<Vec<String>, Error> {
    let names: Vec<String> = list
        .split(',')
        .map(|name| name.trim().to_ascii_lowercase())
        .filter(|name| !name.is_empty())
        .collect();
    let names = if names.is_empty() || names == ["all"] {
        every
            .default_sources()
            .iter()
            .map(|s| s.to_string())
            .collect()
    } else {
        names
    };
    if let Some(unknown) = names.iter().find(|name| !SOURCES.contains(&name.as_str())) {
        return Err(Error::InvalidSetting {
            name: "update sources",
            reason: format!("{unknown:?} is not one of: all, {}", SOURCES.join(", ")),
        });
    }
    // In SOURCES' order, once each.
    Ok(SOURCES
        .iter()
        .filter(|source| names.iter().any(|name| name == *source))
        .map(|s| s.to_string())
        .collect())
}

/// Import the newest version of a source, and point its views at it.
fn update(source: &str, every: Every, dry_run: bool) -> Result<(), Error> {
    macro_rules! import_then_setup {
        ($module:ident $(, $field:ident: $value:expr)?) => {{
            crate::$module::import(crate::$module::ImportOptions {
                dry_run,
                $($field: $value,)?
                ..Default::default()
            })?;
            if !dry_run {
                crate::$module::setup(crate::$module::SetupOptions::default())?;
            }
            Ok(())
        }};
    }
    match source {
        "ror" => import_then_setup!(ror),
        "geonames" => import_then_setup!(geonames, every: every),
        "wikidata" => import_then_setup!(wikidata, every: every),
        "retractionwatch" => import_then_setup!(retractionwatch, every: every),
        "pubmed" => import_then_setup!(pubmed),
        "comet" => import_then_setup!(comet),
        // Until commonmeta has written a registry, there is nothing to
        // import, nor to point the views at.
        "crossref" | "datacite" => {
            let registry = crate::containers::registry(source).expect("a registry");
            crate::containers::import(
                registry,
                crate::containers::ImportOptions {
                    missing_ok: true,
                    dry_run,
                    ..Default::default()
                },
            )?;
            if !dry_run && crate::containers::any_imported(registry)? {
                crate::containers::setup(registry, crate::containers::SetupOptions::default())?;
            }
            Ok(())
        }
        "openalex" => import_then_setup!(openalex),
        other => Err(Error::InvalidSetting {
            name: "update sources",
            reason: format!("{other:?} is not a source"),
        }),
    }
}

/// What `hazine update` was asked to do.
#[derive(Debug, Clone, Default)]
pub struct Options {
    /// The sources, from [`parse_sources`].
    pub sources: Vec<String>,
    pub every: Every,
    /// Show what each import would do; change nothing.
    pub dry_run: bool,
}

/// Update each source in turn. Blocking: call it in `spawn_blocking` (the S3
/// client needs the Tokio runtime around it).
pub fn run(options: Options) -> Result<(), Error> {
    let every = options.every.as_str();
    let mut failed = Vec::new();
    for source in &options.sources {
        tracing::info!(source, every, "updating");
        let begun = std::time::Instant::now();
        match update(source, options.every, options.dry_run) {
            Ok(()) => tracing::info!(
                source,
                minutes = format!("{:.1}", begun.elapsed().as_secs_f64() / 60.0),
                "updated"
            ),
            Err(error) => {
                tracing::error!(source, %error, "update failed; going on with the others");
                failed.push(source.as_str());
            }
        }
    }
    // A daily update keeps a version a day: thin out those older than a
    // year.
    if options.every == Every::Day {
        let sources: Vec<String> = options
            .sources
            .iter()
            .filter(|source| crate::retention::prunable(source))
            .cloned()
            .collect();
        if !sources.is_empty()
            && let Err(error) = crate::retention::run(crate::retention::Options {
                sources,
                keep_days: crate::retention::KEEP_DAYS,
                dry_run: options.dry_run,
            })
        {
            tracing::error!(%error, "pruning old versions failed");
            failed.push("pruning");
        }
    }
    if failed.is_empty() {
        Ok(())
    } else {
        Err(Error::Import(format!(
            "updating {} failed (see above); rerun with: hazine update --every {every} \
             --sources {}",
            failed.join(", "),
            failed.join(",")
        )))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sources_are_checked_and_ordered() {
        assert_eq!(
            parse_sources("all", Every::Month).unwrap(),
            [
                "ror", "geonames", "wikidata", "comet", "crossref", "datacite", "openalex"
            ]
        );
        assert_eq!(
            parse_sources("", Every::Day).unwrap(),
            ["retractionwatch", "pubmed"]
        );
        assert_eq!(
            parse_sources("openalex, ROR,ror", Every::Day).unwrap(),
            ["ror", "openalex"]
        );
        assert_eq!(
            parse_sources("crossref,ror", Every::Month).unwrap(),
            ["ror", "crossref"]
        );
        assert!(parse_sources("ror,figshare", Every::Month).is_err());
        assert!(parse_sources("orcid", Every::Month).is_err());
        assert_eq!(Every::parse("Daily").unwrap(), Every::Day);
        assert!(Every::parse("weekly").is_err());
        assert!(Every::Day.cache_age_limit() <= Every::Month.cache_age_limit());
    }
}

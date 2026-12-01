use std::net::SocketAddr;
use std::path::PathBuf;
use std::process::ExitCode;
use std::time::Duration;

use clap::{ArgGroup, Args, Parser, Subcommand, ValueEnum};
use tracing_subscriber::EnvFilter;

use hazine::setup::{self, Catalog, SslMode, Storage, UrlStyle};
use hazine::update::Every;
use hazine::{Config, supervisor, token};

/// Run a DuckDB Quack server for DuckLake on localhost.
///
/// Settings come from flags, then HAZINE_* environment variables, then
/// defaults. Quack listens on a loopback address only: connect through an SSH
/// tunnel (ssh -N -L 1294:127.0.0.1:1294 <host>).
#[derive(Parser)]
#[command(version, about)]
struct Cli {
    /// Log format.
    #[arg(
        long,
        env = "HAZINE_LOG_FORMAT",
        value_enum,
        default_value_t,
        global = true
    )]
    log_format: LogFormat,

    #[command(subcommand)]
    command: Command,
}

#[derive(Clone, Copy, Default, ValueEnum)]
enum LogFormat {
    #[default]
    Text,
    Json,
}

#[derive(Subcommand)]
enum Command {
    /// Start DuckDB with the init file and keep it serving Quack.
    Serve(ServeArgs),
    /// Install and configure hazine, DuckDB and the systemd service (as root,
    /// on Linux). Rerun to change settings; existing secrets are kept.
    ///
    /// Give secrets through environment variables rather than flags, which
    /// other users can see in the process list; missing ones are asked for.
    Setup(Box<SetupArgs>),
    /// Open a hazine server in the DuckDB UI on this machine, connected
    /// directly over a tailnet (or, with --tunnel, through an SSH tunnel).
    /// Quit DuckDB (.exit or Ctrl-D) to end the session.
    ///
    /// The token is read from the server's /etc/hazine/hazine.env with
    /// `sudo -n`, unless HAZINE_TOKEN is set.
    Ui(UiArgs),
    /// Open the marimo notebooks (notebooks/ in a clone of the hazine
    /// repository) connected to a hazine server, directly over a tailnet
    /// (or, with --tunnel, through an SSH tunnel). Quit marimo (Ctrl-C) to
    /// end the session. With --export, write them as static pages into the
    /// notebooks site (site/) instead.
    ///
    /// Needs uv, which runs marimo, DuckDB, Polars and Altair from the
    /// notebooks' own project. The token is read from the server's
    /// /etc/hazine/hazine.env with `sudo -n`, unless HAZINE_TOKEN is set; it
    /// reaches the notebooks only through their environment.
    Notebook(NotebookArgs),
    /// Import the OpenAlex snapshot into the lake, and query it (on the
    /// server, as root).
    #[command(subcommand)]
    Openalex(OpenalexCommand),
    /// Import the ROR data dump from Zenodo into the lake, and query it (on
    /// the server, as root).
    #[command(subcommand)]
    Ror(RorCommand),
    /// Import the ORCID Public Data File summaries into the lake, and query
    /// them (on the server, as root).
    #[command(subcommand)]
    Orcid(OrcidCommand),
    /// Import the COMET enrichments of DataCite records into the lake, and
    /// query them (on the server, as root).
    #[command(subcommand)]
    Comet(CometCommand),
    /// Import the GeoNames populated places into the lake, and query them
    /// (on the server, as root).
    #[command(subcommand)]
    Geonames(GeonamesCommand),
    /// Import the Retraction Watch database into the lake once a month, and
    /// query it (on the server, as root).
    #[command(subcommand)]
    Retractionwatch(RetractionwatchCommand),
    /// Import NCBI's PMC article ids (PMC-ids.csv.gz) into the lake, and
    /// query them (on the server, as root).
    #[command(subcommand)]
    Pubmed(PubmedCommand),
    /// Register Crossref's journals, as commonmeta prepares them in the
    /// lake's bucket, in the lake, and query them (on the server, as root).
    #[command(subcommand)]
    Crossref(ContainersCommand),
    /// Register DataCite's clients (the repositories that register DOIs),
    /// as commonmeta prepares them in the lake's bucket, in the lake, and
    /// query them (on the server, as root).
    #[command(subcommand)]
    Datacite(ContainersCommand),
    /// Import Wikidata's organization identifiers (ROR, Ringgold, OpenAlex)
    /// into the lake, and query them (on the server, as root).
    #[command(subcommand)]
    Wikidata(WikidataCommand),
    /// Import whatever is new in each source, and point its views at it (on
    /// the server, as root): what hazine-update-daily.timer and
    /// hazine-update-monthly.timer run.
    ///
    /// Sources with releases (ror, comet, openalex) are imported only when
    /// they have a release newer than the one imported, and Crossref's
    /// journals and DataCite's clients only when commonmeta has written
    /// them anew; the others
    /// (geonames, retractionwatch, pubmed, wikidata) have no releases, and a
    /// new snapshot is taken, once per day or month (--every). ORCID
    /// publishes yearly and is left out: use hazine orcid import. A failing
    /// source doesn't stop the others.
    Update {
        /// How often updates run: day or month. A snapshot counts as current
        /// if it is from this day or calendar month.
        #[arg(long, default_value = "month")]
        every: String,

        /// Comma-separated: ror, geonames, wikidata, retractionwatch, pubmed,
        /// comet, crossref, datacite, openalex, or all [default: HAZINE_DAILY_SOURCES or
        /// HAZINE_MONTHLY_SOURCES (from hazine.env), else all: retractionwatch
        /// and pubmed daily; ror, geonames, wikidata, comet, crossref, datacite and
        /// openalex monthly].
        #[arg(long)]
        sources: Option<String>,

        /// Show what each import would do; change nothing.
        #[arg(long)]
        dry_run: bool,
    },
    /// Publish a source's version as open Parquet files, with a manifest,
    /// in the public bucket of /etc/hazine/public.env (on the server, as
    /// root), and rebuild the read-only DuckLake catalog over everything
    /// published there and OpenAlex's own files on AWS. Without a source,
    /// only rebuild the catalog (e.g. after a new OpenAlex release).
    ///
    /// Only sources whose licence allows it: ror, orcid, comet, wikidata,
    /// crossref, datacite (CC0) and geonames (CC BY 4.0, without GeoLite2).
    /// Anyone then reads them with DuckDB: ATTACH
    /// 'ducklake:<HAZINE_PUBLIC_URL>/catalog.ducklake' (READ_ONLY).
    Publish {
        /// The source to publish, e.g. ror.
        source: Option<String>,

        /// Its version, e.g. v2.16 [default: the one its release view shows].
        #[arg(long, requires = "source")]
        version: Option<String>,

        /// Leave OpenAlex out of the catalog.
        #[arg(long)]
        no_openalex: bool,

        /// Show what would be published; write nothing.
        #[arg(long)]
        dry_run: bool,
    },
    /// Remove daily versions older than a year, but the first of each
    /// calendar month (on the server, as root): their schemas, their
    /// originals and Parquet in the bucket. The daily updates run it.
    Prune {
        /// Comma-separated: retractionwatch, pubmed, geonames, wikidata (the
        /// sources with daily versions), or all.
        #[arg(long, default_value = "all")]
        sources: String,

        /// Keep every version younger than this many days.
        #[arg(long, default_value_t = hazine::retention::KEEP_DAYS)]
        keep_days: i64,

        /// Show what would be removed; change nothing.
        #[arg(long)]
        dry_run: bool,
    },
    /// Print a new random access token, for QUACK_TOKEN.
    Token {
        /// Characters in the token.
        #[arg(long, default_value_t = 40)]
        length: usize,
    },
}

#[derive(Args)]
struct ServeArgs {
    /// The DuckDB CLI (≥ 2.0, with the quack extension installed): a path,
    /// or a name looked up in PATH.
    #[arg(long, env = "HAZINE_DUCKDB", default_value = "duckdb")]
    duckdb: PathBuf,

    /// SQL run at start: settings, extensions, the DuckLake attach and
    /// quack_serve, which should listen on getenv('HAZINE_QUACK_ADDR').
    #[arg(long, env = "HAZINE_INIT", default_value = "/etc/hazine/init.sql")]
    init: PathBuf,

    /// The main database: a DuckDB file, or a DuckLake such as
    /// ducklake:postgres: (what hazine setup configures); in memory without
    /// one. Every Quack session uses it by default.
    #[arg(long, env = "HAZINE_DATABASE")]
    database: Option<PathBuf>,

    /// Where Quack listens; handed to the init file as HAZINE_QUACK_ADDR.
    /// Must be a loopback address.
    #[arg(long, env = "HAZINE_QUACK_ADDR", default_value = "127.0.0.1:1294")]
    quack_addr: SocketAddr,

    /// Seconds DuckDB may take to start listening before hazine warns.
    #[arg(long, env = "HAZINE_READY_TIMEOUT", default_value_t = 60)]
    ready_timeout: u64,

    /// Seconds DuckDB has to exit on shutdown before it is killed.
    #[arg(long, env = "HAZINE_STOP_TIMEOUT", default_value_t = 30)]
    stop_timeout: u64,

    /// Exits in a row before Quack was listening after which hazine gives up
    /// (and exits non-zero, for the service manager to see).
    #[arg(long, env = "HAZINE_MAX_FAILURES", default_value_t = 5)]
    max_failures: u32,
}

#[derive(Subcommand)]
enum CometCommand {
    /// Import the current COMET enrichments (Hugging Face,
    /// cometadata/comet-datacite-enrichment-layer-ingest-format) into the
    /// lake, as schema comet_<date>_<commit>, e.g. comet_2026_02_06_6f4066e.
    ///
    /// The version is the dataset's latest commit that changed a data file.
    /// Its three JSON Lines files are taken from commonmeta's cache (root's,
    /// and the sudo user's ~/.cache/commonmeta/comet) when they have that
    /// version's sizes, or downloaded there. Each is converted to Parquet; the
    /// files and the Parquet parts are stored in the lake's bucket, under
    /// sources/comet/<version>/. A version already imported is skipped.
    Import {
        /// A directory with the three files [default: commonmeta's cache].
        #[arg(long, value_name = "DIR")]
        dir: Option<PathBuf>,

        /// Import again, though this version is imported.
        #[arg(long)]
        force: bool,

        /// Threads for parsing and for DuckDB [default: half the CPUs].
        #[arg(long)]
        threads: Option<usize>,

        /// DuckDB memory_limit for creating the tables, e.g. 30GB [default: a
        /// fifth of RAM].
        #[arg(long)]
        memory_limit: Option<String>,

        /// Only write the Parquet parts to this directory; no lake, no root,
        /// any OS.
        #[arg(long, value_name = "DIR", conflicts_with_all = ["force", "dry_run"])]
        output: Option<PathBuf>,

        /// Show the version, the files found and what would be imported;
        /// change nothing.
        #[arg(long)]
        dry_run: bool,
    },
    /// Point the views in the comet schema (comet.enrichments, comet.release)
    /// at an imported version.
    Setup {
        /// The version, e.g. 2026_02_06_6f4066e [default: the newest
        /// imported].
        #[arg(long)]
        release: Option<String>,

        /// Print the SQL; change nothing.
        #[arg(long)]
        dry_run: bool,
    },
}

#[derive(Subcommand)]
enum WikidataCommand {
    /// Import Wikidata's organization identifiers into the lake, as schema
    /// wikidata_<date>, e.g. wikidata_2026_11_30: the ROR (P6782), Ringgold
    /// (P3500) and OpenAlex (P10283: institutions, funders, publishers) ids
    /// of every Wikidata item, mapped through the item.
    ///
    /// hazine asks Wikidata's SPARQL endpoint once per identifier, and keeps
    /// the three CSV answers in commonmeta's cache (root's, and the sudo
    /// user's ~/.cache/commonmeta/wikidata) for the month; a version is the day
    /// they were fetched. They and the Parquet are stored in the lake's
    /// bucket, under sources/wikidata/<version>/. A version already imported
    /// is skipped.
    Import {
        /// A directory with wikidata-ror.csv, wikidata-ringgold.csv and
        /// wikidata-openalex.csv [default: commonmeta's cache].
        #[arg(long, value_name = "DIR")]
        dir: Option<PathBuf>,

        /// Ask Wikidata again, though the cache has answers younger than 30
        /// days.
        #[arg(long, conflicts_with = "dir")]
        refresh: bool,

        /// Import again, though this version is imported.
        #[arg(long)]
        force: bool,

        /// Only write the Parquet files to this directory (needs the duckdb
        /// CLI); no lake, no root, any OS.
        #[arg(long, value_name = "DIR", conflicts_with_all = ["force", "dry_run"])]
        output: Option<PathBuf>,

        /// Show the version and the files found; change nothing.
        #[arg(long)]
        dry_run: bool,
    },
    /// Point the views in the wikidata schema (wikidata.identifiers,
    /// .organizations, .release; .releases and .history over every version)
    /// at an imported version.
    Setup {
        /// The version, e.g. 2026_11_30 [default: the newest imported].
        #[arg(long)]
        release: Option<String>,

        /// Print the SQL; change nothing.
        #[arg(long)]
        dry_run: bool,
    },
}

#[derive(Subcommand)]
enum PubmedCommand {
    /// Import NCBI's PMC-ids.csv.gz (https://pmc.ncbi.nlm.nih.gov/tools/ftp/:
    /// PMCID, PMID, DOI and citation of every PMC article) into the lake, as
    /// schema pubmed_<date>, e.g. pubmed_2026_11_29.
    ///
    /// NCBI publishes the file daily without versions, so a version is the
    /// day it was last modified, as NCBI's server reports. The file is taken
    /// from commonmeta's cache (root's, and the sudo user's
    /// ~/.cache/commonmeta/pubmed) when it is that version's, or downloaded
    /// there. It and its Parquet are stored in the lake's bucket, under
    /// sources/pubmed/<version>/. A version already imported is skipped.
    Import {
        /// A PMC-ids.csv.gz to import, which must be NCBI's current one (by
        /// size) [default: commonmeta's cache].
        #[arg(long, value_name = "FILE")]
        file: Option<PathBuf>,

        /// Import again, though this version is imported.
        #[arg(long)]
        force: bool,

        /// Threads for DuckDB [default: half the CPUs].
        #[arg(long)]
        threads: Option<usize>,

        /// DuckDB memory_limit for the conversion, e.g. 8GB [default: a fifth
        /// of RAM].
        #[arg(long)]
        memory_limit: Option<String>,

        /// Only write the Parquet file to this directory (needs the duckdb
        /// CLI); no lake, no root, any OS.
        #[arg(long, value_name = "DIR", conflicts_with_all = ["force", "dry_run"])]
        output: Option<PathBuf>,

        /// Show the version and the file found; change nothing.
        #[arg(long)]
        dry_run: bool,
    },
    /// Point the views in the pubmed schema (pubmed.articles, .release;
    /// .releases and .history over every version) at an imported version.
    Setup {
        /// The version, e.g. 2026_11_29 [default: the newest imported].
        #[arg(long)]
        release: Option<String>,

        /// Print the SQL; change nothing.
        #[arg(long)]
        dry_run: bool,
    },
}

#[derive(Subcommand)]
enum ContainersCommand {
    /// Register the registry in the lake, as schema <source>_<date>, e.g.
    /// crossref_2026_12_01 or datacite_2026_12_01.
    ///
    /// commonmeta (commonmeta import --from crossref --journals, or --from
    /// datacite --clients) keeps it in the lake's bucket as
    /// sources/<source>/<journals|clients>.parquet (one row per container)
    /// and .json (the API's records), replaced monthly; a version is the
    /// day it last wrote the Parquet file. Both are copied, unchanged, to
    /// sources/<source>/<version>/, and the copy of the Parquet file is
    /// registered as the table journals (or clients). A version already
    /// imported is skipped.
    Import {
        /// Import again, though this version is imported.
        #[arg(long)]
        force: bool,

        /// Show the version found; change nothing.
        #[arg(long)]
        dry_run: bool,
    },
    /// Point the views in the source's schema (crossref.journals or
    /// datacite.clients, .release; .releases and .history over every
    /// version) at an imported version.
    Setup {
        /// The version, e.g. 2026_12_01 [default: the newest imported].
        #[arg(long)]
        release: Option<String>,

        /// Print the SQL; change nothing.
        #[arg(long)]
        dry_run: bool,
    },
}

#[derive(Subcommand)]
enum RetractionwatchCommand {
    /// Import the Retraction Watch database (Crossref's retraction_watch.csv,
    /// gitlab.com/crossref/retraction-watch-data) into the lake, as schema
    /// retractionwatch_<date>, e.g. retractionwatch_2026_11_27.
    ///
    /// The CSV has no versions, so a version is the date of the last commit
    /// that changed it (from GitLab's API), and one is imported a month:
    /// nothing happens while that commit is from the newest import's calendar
    /// month. The CSV is taken from commonmeta's cache (root's, and
    /// the sudo user's ~/.cache/commonmeta/retractionwatch) when it has that
    /// commit's SHA-256, or that commit's CSV is downloaded there. It and its
    /// Parquet are stored in the lake's bucket, under
    /// sources/retractionwatch/<version>/.
    Import {
        /// A retraction_watch.csv to import, which must be the newest
        /// commit's (by SHA-256) [default: commonmeta's cache].
        #[arg(long, value_name = "FILE")]
        file: Option<PathBuf>,

        /// Import now, though the newest commit is from the newest import's
        /// calendar month, or is imported.
        #[arg(long)]
        force: bool,

        /// Only write the Parquet file to this directory (needs the duckdb
        /// CLI); no lake, no root, any OS.
        #[arg(long, value_name = "DIR", conflicts_with_all = ["force", "dry_run"])]
        output: Option<PathBuf>,

        /// Show the version and the file found; change nothing.
        #[arg(long)]
        dry_run: bool,
    },
    /// Point the views in the retractionwatch schema (retractionwatch.notices,
    /// .release; .releases and .history over every version) at an imported
    /// version.
    Setup {
        /// The version, e.g. 2026_11_27 [default: the newest imported].
        #[arg(long)]
        release: Option<String>,

        /// Print the SQL; change nothing.
        #[arg(long)]
        dry_run: bool,
    },
}

#[derive(Subcommand)]
enum GeonamesCommand {
    /// Import the GeoNames dump (cities500.zip, admin1CodesASCII.txt,
    /// countryInfo.txt) into the lake, as schema geonames_<date>, e.g.
    /// geonames_2026_11_30.
    ///
    /// GeoNames has no releases: the version is the dump's date, the latest
    /// modification of a place in it. The files are taken from commonmeta's
    /// cache (root's, and the sudo user's ~/.cache/commonmeta/geonames) when
    /// downloaded this calendar month, or downloaded there. Each is converted to
    /// Parquet; the files and the Parquet files are stored in the lake's
    /// bucket, under sources/geonames/<version>/. A version already imported
    /// is skipped.
    Import {
        /// A directory with the three files [default: commonmeta's cache].
        #[arg(long, value_name = "DIR")]
        dir: Option<PathBuf>,

        /// Download the files again, though the cache has fresh ones.
        #[arg(long, conflicts_with = "dir")]
        refresh: bool,

        /// Import again, though this version is imported.
        #[arg(long)]
        force: bool,

        /// Only write the Parquet files to this directory; no lake, no root,
        /// any OS.
        #[arg(long, value_name = "DIR", conflicts_with_all = ["force", "dry_run"])]
        output: Option<PathBuf>,

        /// Show the version, the files found and what would be imported;
        /// change nothing.
        #[arg(long)]
        dry_run: bool,
    },
    /// Point the views in the geonames schema (geonames.places, .admin1,
    /// .countries, .release; .releases and .history over every version) at
    /// an imported version.
    Setup {
        /// The version, e.g. 2026_11_30 [default: the newest imported].
        #[arg(long)]
        release: Option<String>,

        /// Print the SQL; change nothing.
        #[arg(long)]
        dry_run: bool,
    },
}

#[derive(Subcommand)]
enum OrcidCommand {
    /// Import an ORCID summaries archive (ORCID_<year>_<batch>_summaries.tar.gz)
    /// into the lake, as schema orcid_<year>_<batch>, e.g. orcid_2026_10.
    ///
    /// The archive and its Parquet version (parts of 1M records, with each
    /// record's XML) are both stored in the lake's bucket, under
    /// sources/orcid/<version>/. Without --file, the newest archive in
    /// commonmeta's cache (root's, and the sudo user's
    /// ~/.cache/commonmeta/orcid) is imported, unless figshare has a newer
    /// one; --release and --since import earlier years (from 2020_10), from
    /// the cache or downloaded. Takes hours for a full release (about 50 GB);
    /// run it in tmux. A version already imported is skipped.
    Import {
        /// The summaries archive [default: the latest release, from the
        /// cache].
        #[arg(long, conflicts_with_all = ["release", "since"])]
        file: Option<PathBuf>,

        /// These releases, comma-separated, e.g. 2024_10,2025_10 [default:
        /// the latest]. 2020_10 is the oldest hazine imports.
        #[arg(long, value_delimiter = ',', conflicts_with = "since")]
        release: Vec<String>,

        /// This release and every later one, e.g. 2020_10, oldest first.
        #[arg(long, value_name = "VERSION")]
        since: Option<String>,

        /// Keep the archives downloaded from figshare (they are removed once
        /// imported: their originals are in the lake's bucket).
        #[arg(long)]
        keep_downloads: bool,

        /// Import again, though this version is imported.
        #[arg(long)]
        force: bool,

        /// Threads for parsing and for DuckDB [default: half the CPUs].
        #[arg(long)]
        threads: Option<usize>,

        /// DuckDB memory_limit for creating the tables, e.g. 30GB [default: a
        /// fifth of RAM].
        #[arg(long)]
        memory_limit: Option<String>,

        /// Only write the Parquet parts to this directory; no lake, no root,
        /// any OS.
        #[arg(long, value_name = "DIR", conflicts_with_all = ["force", "dry_run"])]
        output: Option<PathBuf>,

        /// Show the archive and what would be imported; change nothing.
        #[arg(long)]
        dry_run: bool,
    },
    /// Point the views in the orcid schema (orcid.people, orcid.release) at
    /// an imported version; orcid.history and orcid.releases show every
    /// imported version, to compare them.
    Setup {
        /// The version, e.g. 2026_10 [default: the newest imported].
        #[arg(long)]
        release: Option<String>,

        /// Print the SQL; change nothing.
        #[arg(long)]
        dry_run: bool,
    },
}

#[derive(Subcommand)]
enum RorCommand {
    /// Import the latest ROR release (Zenodo, 10.5281/zenodo.6347574), or
    /// older ones, into the lake, as schema ror_<version>, e.g. ror_v2_16.
    ///
    /// The JSON in the release's zip is converted to Parquet; the zip and the
    /// Parquet file are both stored in the lake's bucket, under
    /// sources/ror/<version>/. A version already imported is skipped.
    Import {
        /// These versions, comma-separated, e.g. v2.3,v2.7 [default: the
        /// latest]. v2.0 is the oldest hazine imports.
        #[arg(long, value_delimiter = ',', conflicts_with = "since")]
        release: Vec<String>,

        /// This version and every later one, e.g. v2.0, oldest first.
        #[arg(long, value_name = "VERSION")]
        since: Option<String>,

        /// Import again, though this version is imported.
        #[arg(long)]
        force: bool,

        /// Only write the release's zip and its Parquet file to this
        /// directory; no lake, no root, any OS.
        #[arg(long, value_name = "DIR", conflicts_with_all = ["force", "dry_run"])]
        output: Option<PathBuf>,

        /// Show the latest release and what would be imported; change
        /// nothing.
        #[arg(long)]
        dry_run: bool,
    },
    /// Point the views in the ror schema (ror.organizations, ror.release) at
    /// an imported version; ror.history and ror.releases show every imported
    /// version, to compare them.
    Setup {
        /// The version, e.g. v2.16 [default: the newest imported].
        #[arg(long)]
        release: Option<String>,

        /// Print the SQL; change nothing.
        #[arg(long)]
        dry_run: bool,
    },
}

#[derive(Subcommand)]
enum OpenalexCommand {
    /// Import the current OpenAlex release (Parquet, s3://openalex) into the
    /// lake, as schema openalex_<release date>, one table per entity.
    ///
    /// Copies the files unchanged into the lake's bucket first, under
    /// sources/openalex/<version>/, and registers the copies as the tables'
    /// data, so the release is stored once; last the table release, once
    /// every entity is imported. Takes hours for the full release (about
    /// 800 GB); run it in tmux. It resumes: files already copied and tables
    /// already complete are kept. A table imported before is replaced by the
    /// copies. It stops if OpenAlex publishes a new release meanwhile.
    Import {
        /// Only these entities, comma-separated, e.g. works,authors
        /// [default: all].
        #[arg(long, value_delimiter = ',')]
        entities: Vec<String>,

        /// DuckDB threads for the import [default: half the CPUs].
        #[arg(long)]
        threads: Option<usize>,

        /// DuckDB memory_limit for the import, e.g. 30GB [default: a fifth of
        /// RAM].
        #[arg(long)]
        memory_limit: Option<String>,

        /// Show the release and the tables it would import; change nothing.
        #[arg(long)]
        dry_run: bool,
    },
    /// Point the views in the openalex schema (openalex.works, ...) at an
    /// imported release.
    Setup {
        /// The release, e.g. 2026-10-14 [default: the newest imported].
        #[arg(long)]
        release: Option<String>,

        /// Print the SQL; change nothing.
        #[arg(long)]
        dry_run: bool,
    },
}

#[derive(Args)]
struct UiArgs {
    /// The server: its name on the tailnet (e.g. myserver), as for ssh
    /// (host, user@host or an ssh_config alias), which reads the token.
    host: String,

    /// The server's name in DuckDB [default: the first part of the host name,
    /// e.g. myserver].
    #[arg(long)]
    name: Option<String>,

    /// Connect through an SSH tunnel to the server's loopback Quack address,
    /// rather than directly. Without it, hazine connects to the host itself,
    /// over a private network such as a tailnet, where the server forwards
    /// Quack's port (`tailscale serve --tcp 1294 tcp://127.0.0.1:1294`); its
    /// port is read with the token, or 1294 with HAZINE_TOKEN set.
    #[arg(long, env = "HAZINE_TUNNEL")]
    tunnel: bool,

    /// With --tunnel: the local end of the tunnel.
    #[arg(long, default_value_t = 1294, requires = "tunnel")]
    local_port: u16,

    /// Where the DuckDB UI listens.
    #[arg(long, default_value_t = 4213)]
    ui_port: u16,

    /// The Quack token [default: read from the server].
    #[arg(long, env = "HAZINE_TOKEN", hide_env_values = true)]
    token: Option<String>,

    /// The local DuckDB CLI (2.0 or later).
    #[arg(long, env = "HAZINE_DUCKDB", default_value = "duckdb")]
    duckdb: PathBuf,

    /// A local DuckDB database file to open alongside; in memory without one.
    #[arg(long)]
    database: Option<PathBuf>,

    /// Start the UI server but don't open the browser; DuckDB prints the URL.
    #[arg(long)]
    no_open: bool,

    /// The ssh client.
    #[arg(long, default_value = "ssh", hide = true)]
    ssh: PathBuf,
}

#[derive(Args)]
#[command(group(ArgGroup::new("publish").args(["export", "serve"]).multiple(true)))]
struct NotebookArgs {
    /// The server: its name on the tailnet (e.g. myserver), as for ssh
    /// (host, user@host or an ssh_config alias), which reads the token.
    host: String,

    /// One notebook to open, e.g. ror [default: the folder, to pick
    /// one in marimo].
    notebook: Option<PathBuf>,

    /// The notebooks folder: a uv project with lake.py.
    #[arg(long, default_value = "notebooks")]
    dir: PathBuf,

    /// The server's name in DuckDB [default: the first part of the host name,
    /// e.g. myserver].
    #[arg(long)]
    name: Option<String>,

    /// Connect through an SSH tunnel to the server's loopback Quack address,
    /// rather than directly. Without it, hazine connects to the host itself,
    /// over a private network such as a tailnet, where the server forwards
    /// Quack's port (`tailscale serve --tcp 1294 tcp://127.0.0.1:1294`); its
    /// port is read with the token, or 1294 with HAZINE_TOKEN set.
    #[arg(long, env = "HAZINE_TUNNEL")]
    tunnel: bool,

    /// With --tunnel: the local end of the tunnel.
    #[arg(long, default_value_t = 1294, requires = "tunnel")]
    local_port: u16,

    /// Where marimo listens.
    #[arg(long, default_value_t = 2718)]
    port: u16,

    /// The Quack token [default: read from the server].
    #[arg(long, env = "HAZINE_TOKEN", hide_env_values = true)]
    token: Option<String>,

    /// Don't open the browser; marimo (or hugo, with --serve) prints the URL.
    #[arg(long)]
    no_open: bool,

    /// Run the notebooks as apps (marimo run): their outputs and controls,
    /// live against the lake, without the code and without editing.
    #[arg(long, conflicts_with_all = ["export", "serve"])]
    app: bool,

    /// Rather than open the notebooks, run each once and write it as a
    /// static HTML page into the notebooks site, a Hugo site
    /// (static/notebooks/), with a page there that embeds it
    /// (content/); pushing it publishes them at
    /// notebooks.commonmeta.org. A notebook whose cells fail keeps its old
    /// pages [default: site, in the hazine repository].
    #[arg(
        long,
        value_name = "SITE",
        num_args = 0..=1,
        default_missing_value = "site"
    )]
    export: Option<PathBuf>,

    /// Export the notebooks (into site, or the --export folder), then serve
    /// the site locally with `hugo server` (http://localhost:1313/) and edit
    /// them in marimo (http://localhost:2718), opening the browser unless
    /// --no-open, until Ctrl-C. A notebook saved is exported again, and its
    /// page reloads. Not after a failed export.
    #[arg(long)]
    serve: bool,

    /// With --serve: don't also edit the notebooks in marimo
    /// (http://localhost:2718, or --port) meanwhile; only preview the site.
    #[arg(long, requires = "serve")]
    no_edit: bool,

    /// Hugo, which serves the site with --serve.
    #[arg(long, env = "HAZINE_HUGO", default_value = "hugo")]
    hugo: PathBuf,

    /// With --export or --serve: leave the notebooks' code out of the pages.
    #[arg(long, requires = "publish")]
    no_code: bool,

    /// uv, which runs marimo in the notebooks' environment.
    #[arg(long, env = "HAZINE_UV", default_value = "uv")]
    uv: PathBuf,

    /// The ssh client.
    #[arg(long, default_value = "ssh", hide = true)]
    ssh: PathBuf,
}

impl From<NotebookArgs> for hazine::notebook::Options {
    fn from(args: NotebookArgs) -> Self {
        hazine::notebook::Options {
            name: args
                .name
                .unwrap_or_else(|| hazine::ui::default_name(&args.host)),
            host: args.host,
            notebook: args.notebook,
            dir: args.dir,
            local_port: args.local_port,
            direct: !args.tunnel,
            port: args.port,
            token: args.token,
            open: !args.no_open,
            app: args.app,
            // --serve exports too: into the default site without --export.
            export: args
                .export
                .or_else(|| args.serve.then(|| PathBuf::from("site"))),
            include_code: !args.no_code,
            serve: args.serve,
            edit: !args.no_edit,
            hugo: args.hugo,
            uv: args.uv,
            ssh: args.ssh,
        }
    }
}

impl From<UiArgs> for hazine::ui::Options {
    fn from(args: UiArgs) -> Self {
        hazine::ui::Options {
            name: args
                .name
                .unwrap_or_else(|| hazine::ui::default_name(&args.host)),
            host: args.host,
            local_port: args.local_port,
            direct: !args.tunnel,
            ui_port: args.ui_port,
            token: args.token,
            duckdb: args.duckdb,
            database: args.database,
            open: !args.no_open,
            ssh: args.ssh,
        }
    }
}

#[derive(Args)]
struct SetupArgs {
    /// Postgres host holding the DuckLake catalog [asked for if not given].
    #[arg(long, env = "HAZINE_PG_HOST", help_heading = "Catalog (Postgres)")]
    pg_host: Option<String>,

    /// [default: from the last setup, else 5432]
    #[arg(long, env = "HAZINE_PG_PORT", help_heading = "Catalog (Postgres)")]
    pg_port: Option<u16>,

    /// [default: from the last setup, else ducklake]
    #[arg(long, env = "HAZINE_PG_DATABASE", help_heading = "Catalog (Postgres)")]
    pg_database: Option<String>,

    /// [default: from the last setup, else hazine]
    #[arg(long, env = "HAZINE_PG_USER", help_heading = "Catalog (Postgres)")]
    pg_user: Option<String>,

    /// Kept from the existing env file if not given.
    #[arg(
        long,
        env = "HAZINE_PG_PASSWORD",
        hide_env_values = true,
        help_heading = "Catalog (Postgres)"
    )]
    pg_password: Option<String>,

    /// TLS to Postgres (libpq's sslmode) [default: from the last setup, else
    /// require].
    #[arg(
        long,
        env = "HAZINE_PG_SSLMODE",
        value_enum,
        help_heading = "Catalog (Postgres)"
    )]
    pg_sslmode: Option<SslMode>,

    /// Where DuckLake writes Parquet files: s3://bucket/prefix/ [asked for if
    /// not given].
    #[arg(long, env = "HAZINE_DATA_PATH", help_heading = "Data (S3)")]
    data_path: Option<String>,

    /// S3 endpoint, host[:port], e.g. fsn1.your-objectstorage.com for
    /// Hetzner, or "aws" [asked for if not given].
    #[arg(long, env = "HAZINE_S3_ENDPOINT", help_heading = "Data (S3)")]
    s3_endpoint: Option<String>,

    /// S3 region, e.g. fsn1 for Hetzner in Falkenstein [asked for if not
    /// given; default: the Hetzner location, else us-east-1].
    #[arg(long, env = "HAZINE_S3_REGION", help_heading = "Data (S3)")]
    s3_region: Option<String>,

    /// vhost or path [asked for if not given; default: path with an
    /// endpoint, vhost for AWS].
    #[arg(
        long,
        env = "HAZINE_S3_URL_STYLE",
        value_enum,
        help_heading = "Data (S3)"
    )]
    s3_url_style: Option<UrlStyle>,

    /// Use HTTPS to the endpoint.
    #[arg(long, env = "HAZINE_S3_USE_SSL", default_value_t = true, action = clap::ArgAction::Set, help_heading = "Data (S3)")]
    s3_use_ssl: bool,

    /// Kept from the existing env file if not given.
    #[arg(
        long,
        env = "HAZINE_S3_KEY_ID",
        hide_env_values = true,
        help_heading = "Data (S3)"
    )]
    s3_key_id: Option<String>,

    /// Kept from the existing env file if not given.
    #[arg(
        long,
        env = "HAZINE_S3_SECRET",
        hide_env_values = true,
        help_heading = "Data (S3)"
    )]
    s3_secret: Option<String>,

    /// A MaxMind license key, with which hazine geonames import adds the
    /// GeoLite2 City data (IP networks and their GeoNames places). Optional;
    /// kept from the existing env file if not given.
    #[arg(long, env = "MAXMIND_LICENSE_KEY", hide_env_values = true)]
    maxmind_license_key: Option<String>,

    /// The DuckDB CLI release to install (2.0 or later).
    #[arg(long, env = "HAZINE_DUCKDB_VERSION", default_value = "2.0.1")]
    duckdb_version: String,

    /// Where Quack listens. Must be a loopback address.
    #[arg(long, env = "HAZINE_QUACK_ADDR", default_value = "127.0.0.1:1294")]
    quack_addr: SocketAddr,

    /// DuckDB threads [default: the number of CPUs].
    #[arg(long)]
    threads: Option<usize>,

    /// DuckDB memory_limit, e.g. 100GB [default: 80% of RAM].
    #[arg(long)]
    memory_limit: Option<String>,

    /// systemd MemoryMax for the service, e.g. 112G [default: 90% of RAM].
    #[arg(long)]
    memory_max: Option<String>,

    /// When the daily updates run: a systemd OnCalendar expression, or off
    /// [default: from the last setup, else every day at 04:00, "*-*-*
    /// 04:00:00"].
    #[arg(long, value_name = "ONCALENDAR|off", help_heading = "Updates")]
    daily_schedule: Option<String>,

    /// The sources updated daily, comma-separated (see hazine update), or
    /// all: retractionwatch, pubmed [default: from the last setup, else
    /// all].
    #[arg(long, value_name = "SOURCES", help_heading = "Updates")]
    daily_sources: Option<String>,

    /// When the monthly updates run: a systemd OnCalendar expression, or off
    /// [default: from the last setup, else the 3rd of every month at 03:00,
    /// "*-*-03 03:00:00"].
    #[arg(long, value_name = "ONCALENDAR|off", help_heading = "Updates")]
    monthly_schedule: Option<String>,

    /// The sources updated monthly, comma-separated (see hazine update), or
    /// all: ror, geonames, wikidata, comet, crossref, datacite, openalex [default: from the last
    /// setup, else all].
    #[arg(long, value_name = "SOURCES", help_heading = "Updates")]
    monthly_sources: Option<String>,

    /// Configure, but do not enable or restart the service (or the update
    /// timers).
    #[arg(long)]
    no_start: bool,

    /// Print what would be done and the files that would be written (secrets
    /// redacted); change nothing.
    #[arg(long)]
    dry_run: bool,
}

impl SetupArgs {
    fn into_options(self) -> Result<setup::Options, hazine::Error> {
        // Earlier values are offered as defaults when asking.
        let existing = setup::existing_env(self.dry_run)?;
        let pg_host = setup::setting(
            self.pg_host,
            existing.get("PGHOST").map(String::as_str),
            "--pg-host",
            "Postgres host (DuckLake catalog)",
            setup::host,
        )?;
        let data_path = setup::setting(
            self.data_path,
            existing.get("HAZINE_DATA_PATH").map(String::as_str),
            "--data-path",
            "Data path (s3://bucket/prefix/)",
            setup::render::data_path,
        )?;
        // Given, else from the last setup, else the built-in default.
        let port = match self.pg_port {
            Some(port) => port,
            None => existing_or(&existing, "PGPORT", "5432")
                .parse()
                .map_err(|_| hazine::Error::InvalidSetting {
                    name: "PGPORT in hazine.env",
                    reason: "is not a port number; give --pg-port".into(),
                })?,
        };
        let database = self
            .pg_database
            .unwrap_or_else(|| existing_or(&existing, "PGDATABASE", "ducklake").into());
        let user = self
            .pg_user
            .unwrap_or_else(|| existing_or(&existing, "PGUSER", "hazine").into());
        let sslmode = match self.pg_sslmode {
            Some(sslmode) => sslmode,
            None => SslMode::from_str(existing_or(&existing, "PGSSLMODE", "require"), true)
                .map_err(|_| hazine::Error::InvalidSetting {
                    name: "PGSSLMODE in hazine.env",
                    reason: "is not an sslmode; give --pg-sslmode".into(),
                })?,
        };
        let endpoint = setup::setting(
            self.s3_endpoint,
            Some(existing_or(
                &existing,
                "HAZINE_S3_ENDPOINT",
                setup::render::AWS,
            )),
            "--s3-endpoint",
            "S3 endpoint (fsn1.your-objectstorage.com for Hetzner in Falkenstein; aws for AWS)",
            setup::render::endpoint,
        )?;
        let endpoint = (endpoint != setup::render::AWS).then_some(endpoint);
        // A Hetzner endpoint names its region; otherwise offer the last one.
        let region_default = setup::render::region_of(endpoint.as_deref())
            .unwrap_or_else(|| existing_or(&existing, "HAZINE_S3_REGION", "us-east-1").into());
        let region = setup::setting(
            self.s3_region,
            Some(&region_default),
            "--s3-region",
            "S3 region",
            setup::render::region,
        )?;
        let style_default = if endpoint.is_some() { "path" } else { "vhost" };
        let url_style = setup::setting(
            self.s3_url_style.map(|style| style.as_str().to_string()),
            Some(existing_or(&existing, "HAZINE_S3_URL_STYLE", style_default)),
            "--s3-url-style",
            "S3 URL style (vhost or path)",
            |value| setup::render::url_style(value).map(|style| style.as_str().to_string()),
        )?;
        let url_style = setup::render::url_style(&url_style)?;
        let updates = [
            (Every::Day, self.daily_schedule, self.daily_sources),
            (Every::Month, self.monthly_schedule, self.monthly_sources),
        ]
        .map(|(every, schedule, sources)| {
            let (schedule_env, sources_env) = setup::render::update_envs(every);
            let schedule =
                setup::render::update_schedule(schedule.as_deref().unwrap_or(existing_or(
                    &existing,
                    schedule_env,
                    setup::render::default_schedule(every),
                )))?;
            let sources = sources
                .unwrap_or_else(|| existing_or(&existing, sources_env, "all").into())
                .replace(' ', "");
            // Checked, but kept as given: `all` follows new sources.
            hazine::update::parse_sources(&sources, every)?;
            Ok::<_, hazine::Error>(setup::render::Update {
                every,
                schedule,
                sources,
            })
        });
        let [daily, monthly] = updates;
        let (daily, monthly) = (daily?, monthly?);
        Ok(setup::Options {
            catalog: Catalog {
                host: pg_host,
                port,
                database,
                user,
                sslmode,
            },
            storage: Storage {
                data_path,
                endpoint,
                region,
                url_style,
                use_ssl: self.s3_use_ssl,
            },
            pg_password: self.pg_password,
            s3_key_id: self.s3_key_id,
            s3_secret: self.s3_secret,
            maxmind_license_key: self.maxmind_license_key,
            daily,
            monthly,
            duckdb_version: self.duckdb_version,
            quack_addr: self.quack_addr,
            threads: self.threads,
            memory_limit: self.memory_limit,
            memory_max: self.memory_max,
            start: !self.no_start,
            dry_run: self.dry_run,
        })
    }
}

/// The value of `name` in the existing env file, or `fallback`.
fn existing_or<'a>(
    existing: &'a std::collections::HashMap<String, String>,
    name: &str,
    fallback: &'a str,
) -> &'a str {
    existing
        .get(name)
        .map(String::as_str)
        .filter(|value| !value.is_empty())
        .unwrap_or(fallback)
}

impl From<ServeArgs> for Config {
    fn from(args: ServeArgs) -> Self {
        Config {
            duckdb: args.duckdb,
            init: args.init,
            database: args.database,
            quack_addr: args.quack_addr,
            ready_timeout: Duration::from_secs(args.ready_timeout),
            stop_timeout: Duration::from_secs(args.stop_timeout),
            restart_delay: Duration::from_secs(1),
            max_failures: args.max_failures.max(1),
        }
    }
}

fn init_logging(format: LogFormat) {
    let filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info"));
    let builder = tracing_subscriber::fmt()
        .with_env_filter(filter)
        .with_writer(std::io::stderr);
    match format {
        LogFormat::Text => builder.init(),
        LogFormat::Json => builder.json().init(),
    }
}

/// Complete on SIGTERM or Ctrl-C.
async fn shutdown_signal() {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{SignalKind, signal};
        match signal(SignalKind::terminate()) {
            Ok(mut term) => {
                tokio::select! {
                    _ = term.recv() => {}
                    _ = tokio::signal::ctrl_c() => {}
                }
            }
            Err(error) => {
                tracing::warn!(%error, "cannot listen for SIGTERM; only Ctrl-C stops hazine");
                let _ = tokio::signal::ctrl_c().await;
            }
        }
    }
    #[cfg(not(unix))]
    {
        let _ = tokio::signal::ctrl_c().await;
    }
    tracing::info!("shutting down");
}

#[tokio::main]
async fn main() -> ExitCode {
    let cli = Cli::parse();
    init_logging(cli.log_format);
    match cli.command {
        Command::Serve(args) => match supervisor::run(args.into(), shutdown_signal()).await {
            Ok(()) => ExitCode::SUCCESS,
            Err(error) => {
                tracing::error!(%error, "hazine failed");
                ExitCode::FAILURE
            }
        },
        Command::Setup(args) => match args.into_options().and_then(setup::run) {
            Ok(()) => ExitCode::SUCCESS,
            Err(error) => {
                tracing::error!(%error, "setup failed");
                ExitCode::FAILURE
            }
        },
        Command::Notebook(args) => match hazine::notebook::run(args.into()).await {
            Ok(()) => ExitCode::SUCCESS,
            Err(error) => {
                tracing::error!(%error, "hazine notebook failed");
                ExitCode::FAILURE
            }
        },
        Command::Ui(args) => match hazine::ui::run(args.into()).await {
            Ok(()) => ExitCode::SUCCESS,
            Err(error) => {
                tracing::error!(%error, "hazine ui failed");
                ExitCode::FAILURE
            }
        },
        Command::Openalex(command) => {
            // The copies into the bucket block on the S3 client: off the
            // async runtime.
            let result = tokio::task::spawn_blocking(move || match command {
                OpenalexCommand::Import {
                    entities,
                    threads,
                    memory_limit,
                    dry_run,
                } => hazine::openalex::import(hazine::openalex::ImportOptions {
                    entities,
                    threads,
                    memory_limit,
                    dry_run,
                }),
                OpenalexCommand::Setup { release, dry_run } => {
                    hazine::openalex::setup(hazine::openalex::SetupOptions { release, dry_run })
                }
            })
            .await;
            match result {
                Ok(Ok(())) => ExitCode::SUCCESS,
                Ok(Err(error)) => {
                    tracing::error!(%error, "hazine openalex failed");
                    ExitCode::FAILURE
                }
                Err(error) => {
                    tracing::error!(%error, "hazine openalex panicked");
                    ExitCode::FAILURE
                }
            }
        }
        Command::Ror(command) => {
            // commonmeta's HTTP client is blocking: off the async runtime.
            let result = tokio::task::spawn_blocking(move || match command {
                RorCommand::Import {
                    release,
                    since,
                    force,
                    output,
                    dry_run,
                } => hazine::ror::import(hazine::ror::ImportOptions {
                    selection: match (since, release.is_empty()) {
                        (Some(since), _) => hazine::ror::Selection::Since(since),
                        (None, false) => hazine::ror::Selection::Releases(release),
                        (None, true) => hazine::ror::Selection::Latest,
                    },
                    force,
                    output,
                    dry_run,
                }),
                RorCommand::Setup { release, dry_run } => {
                    hazine::ror::setup(hazine::ror::SetupOptions { release, dry_run })
                }
            })
            .await;
            match result {
                Ok(Ok(())) => ExitCode::SUCCESS,
                Ok(Err(error)) => {
                    tracing::error!(%error, "hazine ror failed");
                    ExitCode::FAILURE
                }
                Err(error) => {
                    tracing::error!(%error, "hazine ror panicked");
                    ExitCode::FAILURE
                }
            }
        }
        Command::Orcid(command) => {
            // Blocking: commonmeta's HTTP client, and the S3 uploads wait on
            // the runtime from this thread.
            let result = tokio::task::spawn_blocking(move || match command {
                OrcidCommand::Import {
                    file,
                    release,
                    since,
                    keep_downloads,
                    force,
                    threads,
                    memory_limit,
                    output,
                    dry_run,
                } => hazine::orcid::import(hazine::orcid::ImportOptions {
                    file,
                    selection: match (since, release.is_empty()) {
                        (Some(since), _) => hazine::orcid::Selection::Since(since),
                        (None, false) => hazine::orcid::Selection::Releases(release),
                        (None, true) => hazine::orcid::Selection::Latest,
                    },
                    keep_downloads,
                    force,
                    threads,
                    memory_limit,
                    output,
                    dry_run,
                }),
                OrcidCommand::Setup { release, dry_run } => {
                    hazine::orcid::setup(hazine::orcid::SetupOptions { release, dry_run })
                }
            })
            .await;
            match result {
                Ok(Ok(())) => ExitCode::SUCCESS,
                Ok(Err(error)) => {
                    tracing::error!(%error, "hazine orcid failed");
                    ExitCode::FAILURE
                }
                Err(error) => {
                    tracing::error!(%error, "hazine orcid panicked");
                    ExitCode::FAILURE
                }
            }
        }
        Command::Comet(command) => {
            // Blocking: commonmeta's HTTP client, and the S3 uploads wait on
            // the runtime from this thread.
            let result = tokio::task::spawn_blocking(move || match command {
                CometCommand::Import {
                    dir,
                    force,
                    threads,
                    memory_limit,
                    output,
                    dry_run,
                } => hazine::comet::import(hazine::comet::ImportOptions {
                    dir,
                    force,
                    threads,
                    memory_limit,
                    output,
                    dry_run,
                }),
                CometCommand::Setup { release, dry_run } => {
                    hazine::comet::setup(hazine::comet::SetupOptions { release, dry_run })
                }
            })
            .await;
            match result {
                Ok(Ok(())) => ExitCode::SUCCESS,
                Ok(Err(error)) => {
                    tracing::error!(%error, "hazine comet failed");
                    ExitCode::FAILURE
                }
                Err(error) => {
                    tracing::error!(%error, "hazine comet panicked");
                    ExitCode::FAILURE
                }
            }
        }
        Command::Geonames(command) => {
            // Blocking: commonmeta's HTTP client, and the S3 uploads wait on
            // the runtime from this thread.
            let result = tokio::task::spawn_blocking(move || match command {
                GeonamesCommand::Import {
                    dir,
                    refresh,
                    force,
                    output,
                    dry_run,
                } => hazine::geonames::import(hazine::geonames::ImportOptions {
                    every: Default::default(),
                    dir,
                    refresh,
                    force,
                    output,
                    dry_run,
                }),
                GeonamesCommand::Setup { release, dry_run } => {
                    hazine::geonames::setup(hazine::geonames::SetupOptions { release, dry_run })
                }
            })
            .await;
            match result {
                Ok(Ok(())) => ExitCode::SUCCESS,
                Ok(Err(error)) => {
                    tracing::error!(%error, "hazine geonames failed");
                    ExitCode::FAILURE
                }
                Err(error) => {
                    tracing::error!(%error, "hazine geonames panicked");
                    ExitCode::FAILURE
                }
            }
        }
        Command::Wikidata(command) => {
            // Blocking: commonmeta's HTTP client, and the S3 uploads wait on
            // the runtime from this thread.
            let result = tokio::task::spawn_blocking(move || match command {
                WikidataCommand::Import {
                    dir,
                    refresh,
                    force,
                    output,
                    dry_run,
                } => hazine::wikidata::import(hazine::wikidata::ImportOptions {
                    every: Default::default(),
                    dir,
                    refresh,
                    force,
                    output,
                    dry_run,
                }),
                WikidataCommand::Setup { release, dry_run } => {
                    hazine::wikidata::setup(hazine::wikidata::SetupOptions { release, dry_run })
                }
            })
            .await;
            match result {
                Ok(Ok(())) => ExitCode::SUCCESS,
                Ok(Err(error)) => {
                    tracing::error!(%error, "hazine wikidata failed");
                    ExitCode::FAILURE
                }
                Err(error) => {
                    tracing::error!(%error, "hazine wikidata panicked");
                    ExitCode::FAILURE
                }
            }
        }
        Command::Pubmed(command) => {
            // Blocking: commonmeta's HTTP client, and the S3 uploads wait on
            // the runtime from this thread.
            let result = tokio::task::spawn_blocking(move || match command {
                PubmedCommand::Import {
                    file,
                    force,
                    threads,
                    memory_limit,
                    output,
                    dry_run,
                } => hazine::pubmed::import(hazine::pubmed::ImportOptions {
                    file,
                    force,
                    threads,
                    memory_limit,
                    output,
                    dry_run,
                }),
                PubmedCommand::Setup { release, dry_run } => {
                    hazine::pubmed::setup(hazine::pubmed::SetupOptions { release, dry_run })
                }
            })
            .await;
            match result {
                Ok(Ok(())) => ExitCode::SUCCESS,
                Ok(Err(error)) => {
                    tracing::error!(%error, "hazine pubmed failed");
                    ExitCode::FAILURE
                }
                Err(error) => {
                    tracing::error!(%error, "hazine pubmed panicked");
                    ExitCode::FAILURE
                }
            }
        }
        Command::Crossref(command) => containers(&hazine::containers::CROSSREF, command).await,
        Command::Datacite(command) => containers(&hazine::containers::DATACITE, command).await,
        Command::Retractionwatch(command) => {
            // Blocking: commonmeta's HTTP client, and the S3 uploads wait on
            // the runtime from this thread.
            let result = tokio::task::spawn_blocking(move || match command {
                RetractionwatchCommand::Import {
                    file,
                    force,
                    output,
                    dry_run,
                } => hazine::retractionwatch::import(hazine::retractionwatch::ImportOptions {
                    every: Default::default(),
                    file,
                    force,
                    output,
                    dry_run,
                }),
                RetractionwatchCommand::Setup { release, dry_run } => {
                    hazine::retractionwatch::setup(hazine::retractionwatch::SetupOptions {
                        release,
                        dry_run,
                    })
                }
            })
            .await;
            match result {
                Ok(Ok(())) => ExitCode::SUCCESS,
                Ok(Err(error)) => {
                    tracing::error!(%error, "hazine retractionwatch failed");
                    ExitCode::FAILURE
                }
                Err(error) => {
                    tracing::error!(%error, "hazine retractionwatch panicked");
                    ExitCode::FAILURE
                }
            }
        }
        Command::Update {
            every,
            sources,
            dry_run,
        } => {
            let parsed = Every::parse(&every).and_then(|every| {
                // Unset, the sources setup recorded for this cadence.
                let sources = sources
                    .or_else(|| std::env::var(setup::render::update_envs(every).1).ok())
                    .unwrap_or_else(|| "all".into());
                Ok((every, hazine::update::parse_sources(&sources, every)?))
            });
            let (every, sources) = match parsed {
                Ok(parsed) => parsed,
                Err(error) => {
                    eprintln!("error: {error}");
                    return ExitCode::FAILURE;
                }
            };
            // Blocking: commonmeta's HTTP client, and the S3 uploads wait on
            // the runtime from this thread.
            let result = tokio::task::spawn_blocking(move || {
                hazine::update::run(hazine::update::Options {
                    sources,
                    every,
                    dry_run,
                })
            })
            .await;
            match result {
                Ok(Ok(())) => ExitCode::SUCCESS,
                Ok(Err(error)) => {
                    tracing::error!(%error, "hazine update failed");
                    ExitCode::FAILURE
                }
                Err(error) => {
                    tracing::error!(%error, "hazine update panicked");
                    ExitCode::FAILURE
                }
            }
        }
        Command::Prune {
            sources,
            keep_days,
            dry_run,
        } => {
            let sources: Vec<String> = if sources.trim() == "all" {
                hazine::update::SOURCES
                    .iter()
                    .filter(|s| hazine::retention::prunable(s))
                    .map(|s| s.to_string())
                    .collect()
            } else {
                sources.split(',').map(|s| s.trim().to_string()).collect()
            };
            if let Some(other) = sources.iter().find(|s| !hazine::retention::prunable(s)) {
                eprintln!(
                    "error: {other:?} has no daily versions; prune retractionwatch, pubmed, \
                     geonames or wikidata"
                );
                return ExitCode::FAILURE;
            }
            let result = tokio::task::spawn_blocking(move || {
                hazine::retention::run(hazine::retention::Options {
                    sources,
                    keep_days,
                    dry_run,
                })
            })
            .await;
            match result {
                Ok(Ok(())) => ExitCode::SUCCESS,
                Ok(Err(error)) => {
                    tracing::error!(%error, "hazine prune failed");
                    ExitCode::FAILURE
                }
                Err(error) => {
                    tracing::error!(%error, "hazine prune panicked");
                    ExitCode::FAILURE
                }
            }
        }
        Command::Publish {
            source,
            version,
            no_openalex,
            dry_run,
        } => {
            // Blocking: the S3 requests wait on the runtime from this thread.
            let result = tokio::task::spawn_blocking(move || {
                hazine::publish::run(hazine::publish::Options {
                    source,
                    version,
                    no_openalex,
                    dry_run,
                })
            })
            .await;
            match result {
                Ok(Ok(())) => ExitCode::SUCCESS,
                Ok(Err(error)) => {
                    tracing::error!(%error, "hazine publish failed");
                    ExitCode::FAILURE
                }
                Err(error) => {
                    tracing::error!(%error, "hazine publish panicked");
                    ExitCode::FAILURE
                }
            }
        }
        Command::Token { length } => match token::generate(length) {
            Ok(token) => {
                println!("{token}");
                ExitCode::SUCCESS
            }
            Err(error) => {
                eprintln!("error: generating a token: {error}");
                ExitCode::FAILURE
            }
        },
    }
}

/// `hazine crossref` and `hazine datacite`.
async fn containers(
    registry: &'static hazine::containers::Registry,
    command: ContainersCommand,
) -> ExitCode {
    // Blocking: the S3 client waits on the runtime from this thread.
    let result = tokio::task::spawn_blocking(move || match command {
        ContainersCommand::Import { force, dry_run } => hazine::containers::import(
            registry,
            hazine::containers::ImportOptions {
                force,
                missing_ok: false,
                dry_run,
            },
        ),
        ContainersCommand::Setup { release, dry_run } => hazine::containers::setup(
            registry,
            hazine::containers::SetupOptions { release, dry_run },
        ),
    })
    .await;
    match result {
        Ok(Ok(())) => ExitCode::SUCCESS,
        Ok(Err(error)) => {
            tracing::error!(%error, source = registry.source, "hazine {} failed", registry.source);
            ExitCode::FAILURE
        }
        Err(error) => {
            tracing::error!(%error, "hazine {} panicked", registry.source);
            ExitCode::FAILURE
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn notebook(args: &[&str]) -> Result<hazine::notebook::Options, clap::Error> {
        let cli = Cli::try_parse_from(["hazine", "notebook", "myserver"].iter().chain(args))?;
        match cli.command {
            Command::Notebook(args) => Ok(args.into()),
            _ => unreachable!("a notebook command"),
        }
    }

    #[test]
    fn serve_exports_into_the_site() {
        let options = notebook(&["--serve"]).unwrap();
        assert_eq!(
            options.export.as_deref(),
            Some(std::path::Path::new("site"))
        );
        assert!(options.serve);
        let options = notebook(&["--serve", "--export", "/tmp/s"]).unwrap();
        assert_eq!(
            options.export.as_deref(),
            Some(std::path::Path::new("/tmp/s"))
        );
        let options = notebook(&["--export"]).unwrap();
        assert_eq!(
            options.export.as_deref(),
            Some(std::path::Path::new("site"))
        );
        assert!(!options.serve);
        assert!(notebook(&[]).unwrap().export.is_none());
        assert!(notebook(&["--serve", "--no-code"]).is_ok());
        assert!(notebook(&["--serve"]).unwrap().edit);
        assert!(!notebook(&["--serve", "--no-edit"]).unwrap().edit);
        assert!(
            notebook(&["--export", "--no-edit"]).is_err(),
            "--no-edit needs --serve"
        );
        assert!(
            notebook(&["--no-code"]).is_err(),
            "--no-code needs an export"
        );
        assert!(notebook(&["--app", "--serve"]).is_err());
        assert!(notebook(&["--app", "--export"]).is_err());
    }

    #[test]
    fn direct_unless_a_tunnel_is_asked_for() {
        let direct = notebook(&[]).unwrap();
        assert!(direct.direct);
        let tunnel = notebook(&["--tunnel", "--local-port", "1300"]).unwrap();
        assert!(!tunnel.direct);
        assert_eq!(tunnel.local_port, 1300);
        assert!(
            notebook(&["--local-port", "1300"]).is_err(),
            "no tunnel, so no local port"
        );
    }
}

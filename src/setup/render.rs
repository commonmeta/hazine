//! The files `hazine setup` writes, rendered from embedded templates.
//!
//! Everything here is pure: no file system, no processes.

use std::collections::HashMap;
use std::net::SocketAddr;

use crate::Error;
use crate::update::Every;

const INIT_SQL: &str = include_str!("../../templates/init.sql");
const SERVE_SQL: &str = include_str!("../../templates/serve.sql");
const ENV_FILE: &str = include_str!("../../templates/hazine.env");
const UNIT_FILE: &str = include_str!("../../templates/hazine.service");
const UPDATE_SERVICE_FILE: &str = include_str!("../../templates/hazine-update.service");
const UPDATE_TIMER_FILE: &str = include_str!("../../templates/hazine-update.timer");

/// When `hazine update` runs, by default: every day at 04:00, and on the 3rd
/// of every month at 03:00.
pub const DAILY_SCHEDULE: &str = "*-*-* 04:00:00";
pub const MONTHLY_SCHEDULE: &str = "*-*-03 03:00:00";

/// The default schedule of updates that run `every` day or month.
pub fn default_schedule(every: Every) -> &'static str {
    match every {
        Every::Day => DAILY_SCHEDULE,
        Every::Month => MONTHLY_SCHEDULE,
    }
}

/// The variables of `hazine.env` with the schedule and the sources of the
/// updates that run `every` day or month.
pub fn update_envs(every: Every) -> (&'static str, &'static str) {
    match every {
        Every::Day => ("HAZINE_DAILY_SCHEDULE", "HAZINE_DAILY_SOURCES"),
        Every::Month => ("HAZINE_MONTHLY_SCHEDULE", "HAZINE_MONTHLY_SOURCES"),
    }
}

/// The systemd units of the updates that run `every` day or month, without
/// `.service` or `.timer`.
pub fn update_unit(every: Every) -> &'static str {
    match every {
        Every::Day => "hazine-update-daily",
        Every::Month => "hazine-update-monthly",
    }
}

/// Imports of updated sources, daily or monthly.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Update {
    pub every: Every,
    /// A systemd `OnCalendar` expression; none when these updates are off.
    pub schedule: Option<String>,
    /// The sources, or `all`.
    pub sources: String,
}

impl Update {
    fn adverb(&self) -> &'static str {
        match self.every {
            Every::Day => "daily",
            Every::Month => "monthly",
        }
    }
}

/// An update schedule: `off`, or a systemd `OnCalendar` expression (which
/// setup checks with `systemd-analyze calendar` on the host).
pub fn update_schedule(value: &str) -> Result<Option<String>, Error> {
    let value = value.trim();
    if value.eq_ignore_ascii_case("off") {
        return Ok(None);
    }
    if value.is_empty()
        || value
            .chars()
            .any(|c| c.is_control() || matches!(c, '\'' | '"' | '%' | '\\'))
    {
        return Err(Error::InvalidSetting {
            name: "update schedule",
            reason: format!(
                "{value:?} is not a systemd OnCalendar expression such as \
                 {MONTHLY_SCHEDULE:?}, or off"
            ),
        });
    }
    Ok(Some(value.to_string()))
}

/// How Postgres connections negotiate TLS (libpq's `PGSSLMODE`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, clap::ValueEnum)]
pub enum SslMode {
    Disable,
    Allow,
    Prefer,
    Require,
    VerifyCa,
    VerifyFull,
}

impl SslMode {
    /// The value libpq expects.
    pub fn as_str(self) -> &'static str {
        match self {
            SslMode::Disable => "disable",
            SslMode::Allow => "allow",
            SslMode::Prefer => "prefer",
            SslMode::Require => "require",
            SslMode::VerifyCa => "verify-ca",
            SslMode::VerifyFull => "verify-full",
        }
    }
}

/// How S3 object URLs are built.
#[derive(Debug, Clone, Copy, PartialEq, Eq, clap::ValueEnum)]
pub enum UrlStyle {
    /// `https://bucket.endpoint/key` (AWS and most providers).
    Vhost,
    /// `https://endpoint/bucket/key` (MinIO, SeaweedFS and others).
    Path,
}

impl UrlStyle {
    /// The name DuckDB uses.
    pub fn as_str(self) -> &'static str {
        match self {
            UrlStyle::Vhost => "vhost",
            UrlStyle::Path => "path",
        }
    }
}

/// The Postgres server holding the DuckLake catalog. The password is a secret
/// and lives in the env file, not here.
#[derive(Debug, Clone)]
pub struct Catalog {
    pub host: String,
    pub port: u16,
    pub database: String,
    pub user: String,
    pub sslmode: SslMode,
}

/// The S3-compatible object storage holding the DuckLake data. The keys are
/// secrets and live in the env file, not here.
#[derive(Debug, Clone)]
pub struct Storage {
    /// `s3://bucket/prefix/`
    pub data_path: String,
    /// `host[:port]`; AWS when unset.
    pub endpoint: Option<String>,
    pub region: String,
    pub url_style: UrlStyle,
    pub use_ssl: bool,
}

/// What DuckDB may use.
#[derive(Debug, Clone)]
pub struct Resources {
    pub threads: usize,
    /// DuckDB's `memory_limit`, e.g. `100GB`.
    pub memory_limit: String,
    /// systemd's `MemoryMax`, e.g. `112G`.
    pub memory_max: String,
}

/// The values of `/etc/hazine/hazine.env`.
#[derive(Clone)]
pub struct Secrets {
    pub quack_token: String,
    pub pg_password: String,
    pub s3_key_id: String,
    pub s3_secret: String,
    /// Optional: empty without a MaxMind account.
    pub maxmind_license_key: String,
}

impl std::fmt::Debug for Secrets {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Secrets([REDACTED])")
    }
}

/// The names of the env file's secrets, as hazine serve sees them.
pub const SECRET_ENVS: [&str; 5] = [
    "QUACK_TOKEN",
    "PGPASSWORD",
    "HAZINE_S3_KEY_ID",
    "HAZINE_S3_SECRET",
    "MAXMIND_LICENSE_KEY",
];

/// The main database hazine serve opens: the DuckLake catalog in the Postgres
/// that the `PG*` variables describe.
pub const DATABASE: &str = "ducklake:postgres:";

/// `s3://bucket/prefix` checked and given a trailing slash, as DuckLake wants.
pub fn data_path(path: &str) -> Result<String, Error> {
    let invalid = |reason: &str| Error::InvalidSetting {
        name: "data path",
        reason: format!("{path:?} {reason}"),
    };
    let rest = path
        .strip_prefix("s3://")
        .ok_or_else(|| invalid("does not start with s3://"))?;
    if rest.split('/').next().unwrap_or_default().is_empty() {
        return Err(invalid("has no bucket"));
    }
    if path.chars().any(char::is_control) {
        return Err(invalid("contains control characters"));
    }
    let bucket = rest.split('/').next().unwrap_or_default();
    if bucket.ends_with(HETZNER_SUFFIX) || bucket.contains("amazonaws.com") {
        return Err(invalid(
            "names an endpoint, not a bucket: give the endpoint as the S3 endpoint \
             and the path as s3://<bucket>/<prefix>/",
        ));
    }
    Ok(if path.ends_with('/') {
        path.to_string()
    } else {
        format!("{path}/")
    })
}

/// Hetzner Object Storage endpoints are `<location>.your-objectstorage.com`.
const HETZNER_SUFFIX: &str = ".your-objectstorage.com";

/// What to answer for the S3 endpoint to use AWS.
pub const AWS: &str = "aws";

/// An S3 endpoint, `host[:port]`, or [`AWS`]. A pasted `https://` URL is
/// reduced to its host.
pub fn endpoint(value: &str) -> Result<String, Error> {
    let invalid = |reason: &str| Error::InvalidSetting {
        name: "S3 endpoint",
        reason: format!("{value:?} {reason}"),
    };
    let value = value.trim();
    if value.eq_ignore_ascii_case(AWS) {
        return Ok(AWS.to_string());
    }
    if value.starts_with("http://") {
        return Err(invalid(
            "uses plain HTTP: give the host only, and --s3-use-ssl false",
        ));
    }
    let host = value
        .strip_prefix("https://")
        .unwrap_or(value)
        .trim_end_matches('/');
    if host.is_empty()
        || host
            .chars()
            .any(|c| c.is_whitespace() || c.is_control() || c == '\'' || c == '/')
    {
        return Err(invalid("is not a host[:port]"));
    }
    Ok(host.to_string())
}

/// The region an endpoint implies: the location for Hetzner
/// (`fsn1.your-objectstorage.com` is `fsn1`); none for others.
pub fn region_of(endpoint: Option<&str>) -> Option<String> {
    let location = endpoint?.split(':').next()?.strip_suffix(HETZNER_SUFFIX)?;
    (!location.is_empty() && !location.contains('.')).then(|| location.to_string())
}

/// A region: a single word.
pub fn region(value: &str) -> Result<String, Error> {
    let value = value.trim();
    if value.is_empty()
        || !value
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_')
    {
        return Err(Error::InvalidSetting {
            name: "S3 region",
            reason: format!("{value:?} is not a region name"),
        });
    }
    Ok(value.to_string())
}

/// `vhost` or `path`.
pub fn url_style(value: &str) -> Result<UrlStyle, Error> {
    match value.trim().to_ascii_lowercase().as_str() {
        "vhost" => Ok(UrlStyle::Vhost),
        "path" => Ok(UrlStyle::Path),
        other => Err(Error::InvalidSetting {
            name: "S3 URL style",
            reason: format!("{other:?} is neither vhost nor path"),
        }),
    }
}

/// The bucket part of a checked data path, as the S3 secret's scope.
pub(crate) fn scope(data_path: &str) -> &str {
    let rest = &data_path["s3://".len()..];
    let bucket = rest.split('/').next().unwrap_or_default();
    &data_path[.."s3://".len() + bucket.len()]
}

/// `value` as a SQL string literal body: single quotes doubled.
fn sql_str(value: &str) -> String {
    value.replace('\'', "''")
}

/// `value` single-quoted for a systemd `EnvironmentFile`, which takes it
/// verbatim. A value with a single quote or a control character cannot be
/// written that way and is refused.
fn env_value(name: &'static str, value: &str) -> Result<String, Error> {
    if value.contains('\'') || value.chars().any(char::is_control) {
        return Err(Error::InvalidSetting {
            name,
            reason: "must not contain single quotes or control characters".into(),
        });
    }
    Ok(format!("'{value}'"))
}

/// The variables in an env file `hazine setup` wrote, quotes removed.
pub fn parse_env(content: &str) -> HashMap<String, String> {
    content
        .lines()
        .map(str::trim)
        .filter(|line| !line.is_empty() && !line.starts_with('#'))
        .filter_map(|line| line.split_once('='))
        .map(|(name, value)| {
            let value = value.trim();
            let unquoted = ['\'', '"']
                .iter()
                .find_map(|&q| value.strip_prefix(q)?.strip_suffix(q))
                .unwrap_or(value);
            (name.trim().to_string(), unquoted.to_string())
        })
        .collect()
}

/// `template` with each `{{name}}` replaced by its value.
fn fill(template: &str, values: &[(&str, &str)]) -> String {
    values
        .iter()
        .fold(template.to_string(), |text, (name, value)| {
            text.replace(&format!("{{{{{name}}}}}"), value)
        })
}

/// The `CREATE SECRET` for the data's object storage; the keys come from the
/// environment.
fn data_secret(storage: &Storage) -> String {
    let endpoint = storage
        .endpoint
        .as_deref()
        .map(|endpoint| format!("    ENDPOINT '{}',\n", sql_str(endpoint)))
        .unwrap_or_default();
    format!(
        "CREATE SECRET hazine_data (\n    \
         TYPE s3,\n    \
         SCOPE '{scope}',\n    \
         KEY_ID getenv('HAZINE_S3_KEY_ID'),\n    \
         SECRET getenv('HAZINE_S3_SECRET'),\n\
         {endpoint}    \
         REGION '{region}',\n    \
         URL_STYLE '{url_style}',\n    \
         USE_SSL {use_ssl}\n\
         );",
        scope = sql_str(scope(&storage.data_path)),
        region = sql_str(&storage.region),
        url_style = storage.url_style.as_str(),
        use_ssl = storage.use_ssl,
    )
}

/// `init.sql`.
pub fn init_sql(storage: &Storage, resources: &Resources) -> String {
    let body = fill(
        INIT_SQL,
        &[
            ("threads", &resources.threads.to_string()),
            ("memory_limit", &sql_str(&resources.memory_limit)),
            ("data_secret", &data_secret(storage)),
        ],
    );
    format!("{body}{SERVE_SQL}")
}

/// SQL that attaches the lake the way hazine serve opens it, and lists the
/// data path: setup runs it to find bad settings before the service starts.
/// The first time, it also creates the DuckLake catalog with its data path.
pub fn check_sql(storage: &Storage) -> String {
    format!(
        "LOAD ducklake;\nLOAD postgres;\nLOAD httpfs;\n{secret}\n\
         ATTACH '{DATABASE}' AS lake (DATA_PATH '{data_path}');\n\
         SELECT count(*) AS files FROM glob('{data_path}*');\n",
        secret = data_secret(storage),
        data_path = sql_str(&storage.data_path),
    )
}

/// `hazine.env`.
pub fn env_file(
    secrets: &Secrets,
    catalog: &Catalog,
    storage: &Storage,
    quack_addr: SocketAddr,
    daily: &Update,
    monthly: &Update,
) -> Result<String, Error> {
    let schedule = |update: &Update| {
        env_value(
            "update schedule",
            update.schedule.as_deref().unwrap_or("off"),
        )
    };
    let sources = |update: &Update| env_value("update sources", &update.sources);
    Ok(fill(
        ENV_FILE,
        &[
            ("daily_schedule", &schedule(daily)?),
            ("daily_sources", &sources(daily)?),
            ("monthly_schedule", &schedule(monthly)?),
            ("monthly_sources", &sources(monthly)?),
            (
                "quack_token",
                &env_value("Quack token", &secrets.quack_token)?,
            ),
            ("quack_addr", &quack_addr.to_string()),
            ("pg_host", &env_value("Postgres host", &catalog.host)?),
            ("pg_port", &catalog.port.to_string()),
            (
                "pg_database",
                &env_value("Postgres database", &catalog.database)?,
            ),
            ("pg_user", &env_value("Postgres user", &catalog.user)?),
            (
                "pg_password",
                &env_value("Postgres password", &secrets.pg_password)?,
            ),
            ("pg_sslmode", catalog.sslmode.as_str()),
            ("data_path", &env_value("data path", &storage.data_path)?),
            (
                "s3_endpoint",
                &env_value("S3 endpoint", storage.endpoint.as_deref().unwrap_or(AWS))?,
            ),
            ("s3_region", &env_value("S3 region", &storage.region)?),
            ("s3_url_style", storage.url_style.as_str()),
            ("s3_key_id", &env_value("S3 key id", &secrets.s3_key_id)?),
            ("s3_secret", &env_value("S3 secret", &secrets.s3_secret)?),
            (
                "maxmind_license_key",
                &env_value("MaxMind license key", &secrets.maxmind_license_key)?,
            ),
        ],
    ))
}

/// `hazine.service`.
pub fn unit_file(resources: &Resources) -> String {
    fill(UNIT_FILE, &[("memory_max", &resources.memory_max)])
}

/// `hazine-update-daily.service` or `hazine-update-monthly.service`.
pub fn update_service(update: &Update) -> String {
    fill(
        UPDATE_SERVICE_FILE,
        &[
            ("unit", update_unit(update.every)),
            ("adverb", update.adverb()),
            ("every", update.every.as_str()),
        ],
    )
}

/// `hazine-update-daily.timer` or `hazine-update-monthly.timer`, for the
/// schedule (the default when the updates are off: the timer is then
/// disabled, not removed).
pub fn update_timer(update: &Update) -> String {
    fill(
        UPDATE_TIMER_FILE,
        &[
            ("unit", update_unit(update.every)),
            ("adverb", update.adverb()),
            (
                "schedule",
                update
                    .schedule
                    .as_deref()
                    .unwrap_or(default_schedule(update.every)),
            ),
        ],
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    fn catalog() -> Catalog {
        Catalog {
            host: "pg.example.org".into(),
            port: 5433,
            database: "ducklake".into(),
            user: "hazine".into(),
            sslmode: SslMode::VerifyFull,
        }
    }

    fn storage(endpoint: Option<&str>) -> Storage {
        Storage {
            data_path: "s3://lake/hazine/".into(),
            endpoint: endpoint.map(Into::into),
            region: "eu-central".into(),
            url_style: UrlStyle::Path,
            use_ssl: true,
        }
    }

    fn resources() -> Resources {
        Resources {
            threads: 8,
            memory_limit: "25GB".into(),
            memory_max: "28G".into(),
        }
    }

    fn update(every: Every) -> Update {
        Update {
            every,
            schedule: Some(default_schedule(every).into()),
            sources: "all".into(),
        }
    }

    #[test]
    fn the_update_timer_takes_the_schedule() {
        assert_eq!(update_schedule(" Off ").unwrap(), None);
        assert_eq!(
            update_schedule("Mon *-*-* 04:00").unwrap().as_deref(),
            Some("Mon *-*-* 04:00")
        );
        for bad in ["", "daily'", "%H", "a\nb"] {
            assert!(update_schedule(bad).is_err(), "{bad:?}");
        }
        let timer = update_timer(&update(Every::Month));
        assert!(timer.contains("\nOnCalendar=*-*-03 03:00:00\n"), "{timer}");
        assert!(timer.contains("\nPersistent=true\n"));
        assert!(timer.contains("hazine-update-monthly.timer"));
        assert!(!timer.contains("{{"));
        let off = Update {
            every: Every::Day,
            schedule: None,
            sources: "ror".into(),
        };
        assert!(update_timer(&off).contains("OnCalendar=*-*-* 04:00:00"));
        let service = update_service(&update(Every::Day));
        assert!(!service.contains("{{"), "{service}");
        assert!(service.contains(
            "\nExecStart=/usr/bin/flock /run/lock/hazine-update.lock \
             /usr/local/bin/hazine update --every day\n"
        ));
        assert!(service.contains("\nEnvironmentFile=/etc/hazine/hazine.env\n"));
        assert!(service.contains("\nTimeoutStartSec=infinity\n"));
    }

    fn secrets() -> Secrets {
        Secrets {
            quack_token: "tok".into(),
            pg_password: "p@ss$word\"".into(),
            s3_key_id: "AKID".into(),
            s3_secret: "s3/secret+key".into(),
            maxmind_license_key: "mm_key_test".into(),
        }
    }

    #[test]
    fn data_paths_are_checked_and_end_in_a_slash() {
        for (path, expected) in [
            ("s3://lake", "s3://lake/"),
            ("s3://lake/hazine", "s3://lake/hazine/"),
            ("s3://lake/hazine/", "s3://lake/hazine/"),
        ] {
            assert_eq!(data_path(path).unwrap(), expected);
            assert_eq!(scope(expected), "s3://lake");
        }
        for path in ["lake/hazine", "s3:///hazine", "gcs://lake/", "s3://la\nke/"] {
            assert!(data_path(path).is_err(), "{path:?}");
        }
    }

    #[test]
    fn endpoints_given_as_buckets_are_refused() {
        for path in [
            "s3://fsn1.your-objectstorage.com/hazine/",
            "s3://s3.eu-central-1.amazonaws.com/hazine/",
        ] {
            let error = data_path(path).unwrap_err().to_string();
            assert!(error.contains("names an endpoint"), "{error}");
        }
        assert!(data_path("s3://my.dotted.bucket/hazine/").is_ok());
    }

    #[test]
    fn endpoints_are_hosts_or_aws() {
        for (value, expected) in [
            ("fsn1.your-objectstorage.com", "fsn1.your-objectstorage.com"),
            (
                "https://nbg1.your-objectstorage.com/",
                "nbg1.your-objectstorage.com",
            ),
            ("minio.local:9000", "minio.local:9000"),
            ("AWS", "aws"),
        ] {
            assert_eq!(endpoint(value).unwrap(), expected, "{value}");
        }
        for bad in ["", "http://minio.local", "a b", "host/path"] {
            assert!(endpoint(bad).is_err(), "{bad:?}");
        }
    }

    #[test]
    fn hetzner_endpoints_imply_their_region() {
        for (endpoint, region) in [
            (Some("fsn1.your-objectstorage.com"), Some("fsn1")),
            (Some("hel1.your-objectstorage.com:443"), Some("hel1")),
            (Some("minio.local:9000"), None),
            (None, None),
        ] {
            assert_eq!(region_of(endpoint).as_deref(), region, "{endpoint:?}");
        }
    }

    #[test]
    fn regions_and_url_styles_are_checked() {
        assert_eq!(region(" fsn1 ").unwrap(), "fsn1");
        assert!(region("eu central").is_err());
        assert_eq!(url_style("PATH").unwrap(), UrlStyle::Path);
        assert_eq!(url_style("vhost").unwrap(), UrlStyle::Vhost);
        assert!(url_style("virtual").is_err());
    }

    #[test]
    fn init_sql_holds_settings_but_no_secrets() {
        let init = init_sql(&storage(Some("fsn1.example.com")), &resources());
        assert!(!init.contains("{{"), "{init}");
        for part in [
            "SET threads = 8;",
            "SET memory_limit = '25GB';",
            "SCOPE 's3://lake',",
            "KEY_ID getenv('HAZINE_S3_KEY_ID'),",
            "SECRET getenv('HAZINE_S3_SECRET'),\n    ENDPOINT 'fsn1.example.com',\n    REGION 'eu-central',",
            "URL_STYLE 'path',",
            "USE_SSL true\n);",
            "FROM quack_serve(",
        ] {
            assert!(init.contains(part), "{part} missing from\n{init}");
        }
        assert!(!init.contains("ATTACH"), "the lake is the main database");
    }

    #[test]
    fn without_an_endpoint_s3_means_aws() {
        let init = init_sql(&storage(None), &resources());
        assert!(!init.contains("ENDPOINT"));
        assert!(init.contains("SECRET getenv('HAZINE_S3_SECRET'),\n    REGION"));
    }

    #[test]
    fn the_check_creates_the_catalog_with_its_data_path() {
        let check = check_sql(&storage(None));
        assert!(
            check.contains("ATTACH 'ducklake:postgres:' AS lake (DATA_PATH 's3://lake/hazine/');")
        );
        assert!(check.contains("FROM glob('s3://lake/hazine/*')"));
        assert!(!check.contains("quack_serve"));
    }

    #[test]
    fn the_env_file_round_trips() {
        let addr = "127.0.0.1:1294".parse().unwrap();
        let content = env_file(
            &secrets(),
            &catalog(),
            &storage(None),
            addr,
            &update(Every::Day),
            &update(Every::Month),
        )
        .unwrap();
        assert!(!content.contains("{{"), "{content}");
        let env = parse_env(&content);
        for (name, value) in [
            ("QUACK_TOKEN", "tok"),
            ("HAZINE_QUACK_ADDR", "127.0.0.1:1294"),
            ("HAZINE_DATABASE", DATABASE),
            ("PGHOST", "pg.example.org"),
            ("PGPORT", "5433"),
            ("PGDATABASE", "ducklake"),
            ("PGUSER", "hazine"),
            ("PGPASSWORD", "p@ss$word\""),
            ("PGSSLMODE", "verify-full"),
            ("PGCONNECT_TIMEOUT", "10"),
            ("HAZINE_DATA_PATH", "s3://lake/hazine/"),
            ("HAZINE_S3_ENDPOINT", "aws"),
            ("HAZINE_S3_REGION", "eu-central"),
            ("HAZINE_S3_URL_STYLE", "path"),
            ("HAZINE_S3_KEY_ID", "AKID"),
            ("HAZINE_S3_SECRET", "s3/secret+key"),
            ("MAXMIND_LICENSE_KEY", "mm_key_test"),
            ("HAZINE_DAILY_SCHEDULE", DAILY_SCHEDULE),
            ("HAZINE_DAILY_SOURCES", "all"),
            ("HAZINE_MONTHLY_SCHEDULE", MONTHLY_SCHEDULE),
            ("HAZINE_MONTHLY_SOURCES", "all"),
        ] {
            assert_eq!(env.get(name).map(String::as_str), Some(value), "{name}");
        }
        for name in SECRET_ENVS {
            assert!(env.contains_key(name), "{name}");
        }
    }

    #[test]
    fn unwritable_secrets_are_refused() {
        let addr = "127.0.0.1:1294".parse().unwrap();
        for bad in ["it's", "two\nlines"] {
            let mut secrets = secrets();
            secrets.pg_password = bad.into();
            assert!(matches!(
                env_file(
                    &secrets,
                    &catalog(),
                    &storage(None),
                    addr,
                    &update(Every::Day),
                    &update(Every::Month),
                ),
                Err(Error::InvalidSetting { .. })
            ));
        }
    }

    #[test]
    fn the_unit_gets_the_memory_cap() {
        let unit = unit_file(&resources());
        assert!(unit.contains("\nMemoryMax=28G\n"));
        assert!(!unit.contains("{{") && !unit.contains("postgresql.service"));
    }
}

//! MaxMind's GeoLite2 City data (CSV), which `hazine geonames import` adds
//! to a GeoNames version when a MaxMind license key is configured. Its
//! locations are GeoNames places, by `geoname_id`, and its blocks map IPv4
//! and IPv6 networks to them.
//!
//! MaxMind publishes the edition twice a week; its archive is named after
//! the date (`GeoLite2-City-CSV_20261127.zip`), which the checksum file
//! names, so a cached archive is reused when its SHA-256 is the newest's.
//! GeoLite2 is under MaxMind's GeoLite2 End User License Agreement: keep it
//! in the private bucket, and credit MaxMind where its data is shown.

use std::path::{Path, PathBuf};

use crate::Error;
use crate::cache;
use crate::lake::ROW_GROUP_SIZE;
use crate::setup;

/// The license key's variable, in the environment or in `hazine.env`.
pub(crate) const KEY_ENV: &str = "MAXMIND_LICENSE_KEY";

/// commonmeta's cache namespace: GeoNames'.
const CACHE: &str = "geonames";

const EDITION: &str = "GeoLite2-City-CSV";
const DOWNLOAD: &str = "https://download.maxmind.com/app/geoip_download";

/// The tables, in a GeoNames version's schema.
pub(crate) const LOCATIONS: &str = "geolite2_city_locations";
pub(crate) const BLOCKS: &str = "geolite2_city_blocks";

/// The CSV files used, in the archive's `GeoLite2-City-CSV_<date>/`.
const LOCATIONS_CSV: &str = "GeoLite2-City-Locations-en.csv";
const IPV4_CSV: &str = "GeoLite2-City-Blocks-IPv4.csv";
const IPV6_CSV: &str = "GeoLite2-City-Blocks-IPv6.csv";
const CSVS: [&str; 3] = [LOCATIONS_CSV, IPV4_CSV, IPV6_CSV];

/// The license key: from the environment, else from `hazine.env` (when
/// readable). None when neither has one.
pub(crate) fn license_key() -> Option<String> {
    std::env::var(KEY_ENV)
        .ok()
        .or_else(|| setup::existing_env(true).ok()?.remove(KEY_ENV))
        .filter(|key| !key.trim().is_empty())
}

/// An archive on this host.
#[derive(Debug, Clone)]
pub(crate) struct Archive {
    /// `GeoLite2-City-CSV_20261127.zip`
    pub name: String,
    /// `2026-11-27`
    pub date: String,
    pub path: PathBuf,
    pub size: u64,
}

/// What an import gets from MaxMind.
#[derive(Debug, Clone)]
pub(crate) enum Geolite2 {
    /// Nothing, and why.
    Off(String),
    /// This archive, to download.
    Remote {
        name: String,
    },
    Local(Archive),
}

/// `2026-11-27` from `GeoLite2-City-CSV_20261127.zip`.
fn date_of(name: &str) -> Option<String> {
    let day = name
        .strip_prefix(EDITION)?
        .strip_prefix('_')?
        .strip_suffix(".zip")?;
    (day.len() == 8 && day.bytes().all(|b| b.is_ascii_digit()))
        .then(|| format!("{}-{}-{}", &day[..4], &day[4..6], &day[6..]))
}

/// The hash and the archive's name from a checksum file, `<sha256>  <name>`.
fn parse_sha256(body: &str) -> Result<(String, String), Error> {
    let invalid = || Error::Import(format!("MaxMind's checksum of {EDITION}: {body:?}"));
    let mut fields = body.split_whitespace();
    let (Some(hash), Some(name)) = (fields.next(), fields.next()) else {
        return Err(invalid());
    };
    if hash.len() != 64 || !hash.bytes().all(|b| b.is_ascii_hexdigit()) || date_of(name).is_none() {
        return Err(invalid());
    }
    Ok((hash.to_ascii_lowercase(), name.to_string()))
}

fn sha256_hex(bytes: &[u8]) -> String {
    ring::digest::digest(&ring::digest::SHA256, bytes)
        .as_ref()
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect()
}

/// Download the edition's file with `suffix` (`zip`, `zip.sha256`). Errors
/// leave out the URL, which holds the key.
fn get(key: &str, suffix: &str) -> Result<Vec<u8>, Error> {
    crate::tls::init();
    let failed = |e: &dyn std::fmt::Display| {
        Error::Import(format!(
            "downloading {EDITION} ({suffix}) from MaxMind: {e}"
        ))
    };
    let client = commonmeta::blocking_client_builder()
        .user_agent(concat!("hazine/", env!("CARGO_PKG_VERSION")))
        .build()
        .map_err(|e| failed(&e.without_url()))?;
    // Keys are letters, digits and underscores: nothing to escape.
    if key.is_empty() || !key.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_') {
        return Err(Error::InvalidSetting {
            name: KEY_ENV,
            reason: "a MaxMind license key has only letters, digits and underscores".into(),
        });
    }
    let response = client
        .get(format!(
            "{DOWNLOAD}?edition_id={EDITION}&license_key={key}&suffix={suffix}"
        ))
        .send()
        .map_err(|e| failed(&e.without_url()))?;
    let status = response.status();
    if status.as_u16() == 401 {
        return Err(failed(
            &"the license key is invalid (hazine setup --maxmind-license-key sets another)",
        ));
    }
    if !status.is_success() {
        return Err(failed(&status));
    }
    Ok(response
        .bytes()
        .map_err(|e| failed(&e.without_url()))?
        .to_vec())
}

fn local(name: &str, path: PathBuf) -> Result<Archive, Error> {
    Ok(Archive {
        name: name.to_string(),
        date: date_of(name).expect("checked names"),
        size: std::fs::metadata(&path)?.len(),
        path,
    })
}

/// The newest archive in `dir`, by name.
fn newest_in(dir: &Path) -> Result<Option<Archive>, Error> {
    let mut names: Vec<String> = std::fs::read_dir(dir)?
        .filter_map(|entry| entry.ok()?.file_name().into_string().ok())
        .filter(|name| date_of(name).is_some())
        .collect();
    names.sort();
    names
        .pop()
        .map(|name| local(&name, dir.join(&name)))
        .transpose()
}

/// The archive to import: the newest in `dir` (no key needed); else, with
/// `key`, MaxMind's newest, from a cache when a cached copy has its SHA-256,
/// or (with `download`) downloaded into commonmeta's cache.
pub(crate) fn find(
    dir: Option<&Path>,
    key: Option<&str>,
    download: bool,
) -> Result<Geolite2, Error> {
    if let Some(dir) = dir {
        return Ok(match newest_in(dir)? {
            Some(archive) => Geolite2::Local(archive),
            None => Geolite2::Off(format!("{} has no {EDITION}_<date>.zip", dir.display())),
        });
    }
    let Some(key) = key else {
        return Ok(Geolite2::Off(format!(
            "no {KEY_ENV} (hazine setup --maxmind-license-key sets one)"
        )));
    };
    let checksum = get(key, "zip.sha256")?;
    let (hash, name) = parse_sha256(&String::from_utf8_lossy(&checksum))?;
    for dir in cache::dirs(CACHE) {
        let path = dir.join(&name);
        if path.is_file() && sha256_hex(&std::fs::read(&path)?) == hash {
            return Ok(Geolite2::Local(local(&name, path)?));
        }
    }
    if !download {
        return Ok(Geolite2::Remote { name });
    }
    tracing::info!(file = %name, "downloading from MaxMind");
    let bytes = get(key, "zip")?;
    if sha256_hex(&bytes) != hash {
        return Err(Error::Import(format!(
            "{name} from MaxMind does not have its SHA-256; try again"
        )));
    }
    let dir = commonmeta::io_utils::cache_dir(CACHE);
    std::fs::create_dir_all(&dir)?;
    let path = dir.join(&name);
    let partial = dir.join(format!("{name}.part"));
    std::fs::write(&partial, &bytes)?;
    std::fs::rename(&partial, &path)?;
    Ok(Geolite2::Local(local(&name, path)?))
}

/// Extract the CSV files of `archive` into `dir`.
pub(crate) fn extract(archive: &Archive, dir: &Path) -> Result<Vec<PathBuf>, Error> {
    let zip = std::fs::read(&archive.path)?;
    let folder = archive.name.trim_end_matches(".zip");
    let mut paths = Vec::new();
    for csv in CSVS {
        let content = commonmeta::io_utils::unzip_content(&zip, &format!("{folder}/{csv}"))
            .map_err(|e| Error::Import(format!("{}: {e}", archive.name)))?;
        if content.is_empty() {
            return Err(Error::Import(format!(
                "{} has no {folder}/{csv}",
                archive.name
            )));
        }
        let path = dir.join(csv);
        std::fs::write(&path, content)?;
        paths.push(path);
    }
    Ok(paths)
}

fn sql_str(value: &str) -> String {
    value.replace('\'', "''")
}

/// SQL that converts the CSV files in `csv_dir` to the Parquet files
/// `locations` and `blocks` (URLs or paths). Unknown columns of MaxMind's
/// are kept; a typed one that is gone is an error.
pub(crate) fn copy_sql(csv_dir: &Path, locations: &str, blocks: &str) -> String {
    let csv = |name: &str| sql_str(&csv_dir.join(name).display().to_string());
    let blocks_csv = |name: &str, ip: u8| {
        format!(
            "SELECT {ip}::UTINYINT AS ip_version, * FROM read_csv('{}', header = true, types = {{\
             'network': 'VARCHAR', 'geoname_id': 'BIGINT', \
             'registered_country_geoname_id': 'BIGINT', 'represented_country_geoname_id': 'BIGINT', \
             'is_anonymous_proxy': 'BOOLEAN', 'is_satellite_provider': 'BOOLEAN', \
             'postal_code': 'VARCHAR', 'latitude': 'DOUBLE', 'longitude': 'DOUBLE', \
             'accuracy_radius': 'INTEGER', 'is_anycast': 'BOOLEAN'}})",
            csv(name)
        )
    };
    format!(
        "COPY (FROM read_csv('{locations_csv}', header = true, all_varchar = true)\n  \
           SELECT * REPLACE (geoname_id::BIGINT AS geoname_id, \
           is_in_european_union::BOOLEAN AS is_in_european_union)\n  \
           ORDER BY geoname_id)\n  \
           TO '{locations}' (FORMAT parquet, COMPRESSION zstd, ROW_GROUP_SIZE {ROW_GROUP_SIZE});\n\
         COPY ({ipv4}\n  UNION ALL BY NAME {ipv6})\n  \
           TO '{blocks}' (FORMAT parquet, COMPRESSION zstd, ROW_GROUP_SIZE {ROW_GROUP_SIZE});\n",
        locations_csv = csv(LOCATIONS_CSV),
        ipv4 = blocks_csv(IPV4_CSV, 4),
        ipv6 = blocks_csv(IPV6_CSV, 6),
        locations = sql_str(locations),
        blocks = sql_str(blocks),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn archives_are_named_after_their_date() {
        assert_eq!(
            date_of("GeoLite2-City-CSV_20261127.zip").as_deref(),
            Some("2026-11-27")
        );
        for bad in [
            "GeoLite2-City-CSV_2026112.zip",
            "GeoLite2-Country-CSV_20261127.zip",
            "GeoLite2-City-CSV_20261127.tar.gz",
        ] {
            assert_eq!(date_of(bad), None, "{bad}");
        }
        let hash = "ab".repeat(32);
        assert_eq!(
            parse_sha256(&format!("{hash}  GeoLite2-City-CSV_20261127.zip\n")).unwrap(),
            (hash.clone(), "GeoLite2-City-CSV_20261127.zip".to_string())
        );
        assert!(parse_sha256("Invalid license key").is_err());
        assert!(parse_sha256(&format!("{hash}  other.zip")).is_err());
        assert_eq!(
            sha256_hex(b"abc"),
            "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
        );
    }

    #[test]
    fn the_newest_archive_in_a_directory_is_used() {
        let dir = tempfile::tempdir().unwrap();
        for name in [
            "GeoLite2-City-CSV_20261120.zip",
            "GeoLite2-City-CSV_20261127.zip",
            "notes.txt",
        ] {
            std::fs::write(dir.path().join(name), "x").unwrap();
        }
        match find(Some(dir.path()), None, false).unwrap() {
            Geolite2::Local(archive) => {
                assert_eq!(archive.date, "2026-11-27");
                assert_eq!(archive.size, 1);
            }
            other => panic!("{other:?}"),
        }
        let empty = tempfile::tempdir().unwrap();
        assert!(matches!(
            find(Some(empty.path()), None, false).unwrap(),
            Geolite2::Off(_)
        ));
    }

    #[test]
    fn the_csv_files_are_extracted_and_converted() {
        let dir = tempfile::tempdir().unwrap();
        let folder = "GeoLite2-City-CSV_20261127";
        let entries: Vec<(String, Vec<u8>)> = CSVS
            .iter()
            .map(|csv| (format!("{folder}/{csv}"), b"a,b\n1,2\n".to_vec()))
            .collect();
        let path = dir.path().join(format!("{folder}.zip"));
        commonmeta::io_utils::write_zip_archive(&path, &entries).unwrap();
        let archive = local(&format!("{folder}.zip"), path).unwrap();
        let out = dir.path().join("csv");
        std::fs::create_dir(&out).unwrap();
        let paths = extract(&archive, &out).unwrap();
        assert_eq!(paths.len(), 3);
        assert_eq!(std::fs::read(&paths[1]).unwrap(), b"a,b\n1,2\n");

        let sql = copy_sql(&out, "s3://lake/l.parquet", "s3://lake/b.parquet");
        assert!(sql.contains("SELECT 6::UTINYINT AS ip_version, * FROM read_csv('"));
        assert!(sql.contains("GeoLite2-City-Blocks-IPv6.csv', header = true"));
        assert!(sql.contains(
            "TO 's3://lake/b.parquet' (FORMAT parquet, COMPRESSION zstd, ROW_GROUP_SIZE 100000);"
        ));
        assert!(sql.contains("ORDER BY geoname_id)"));
    }
}

-- /etc/hazine/init.sql
-- Run by hazine as: duckdb -no-agent -batch -bail -init /etc/hazine/init.sql
-- Needs DuckDB >= 2.0. hazine sets HAZINE_QUACK_ADDR (loopback only); QUACK_TOKEN
-- comes from /etc/hazine/hazine.env. getenv() only works in the DuckDB CLI.

-- Resources: match `nproc` and leave RAM for Postgres, commonmeta/dragoman and the OS
SET threads = 36;                      -- W-2295: 36; W-2145: 16
SET memory_limit = '140GB';
SET temp_directory = '/var/lib/hazine/tmp';
SET preserve_insertion_order = false;

-- Extensions are installed at setup time, as the hazine user:
--   duckdb -c "INSTALL quack; INSTALL ducklake; INSTALL postgres; INSTALL httpfs;"
-- Don't download anything at runtime
SET autoinstall_known_extensions = false;
LOAD quack;
LOAD ducklake;
LOAD postgres;
LOAD httpfs;

-- Catalog: local Postgres over the Unix socket with peer auth
-- (OS user hazine = PG role hazine), so no database password is needed
ATTACH 'ducklake:postgres:dbname=ducklake host=/var/run/postgresql' AS lake (
    DATA_PATH '/var/lib/hazine/data/'
);
USE lake;

-- Quack listens on the loopback address hazine hands over; clients use an SSH
-- tunnel, which already encrypts, so Quack itself speaks plain HTTP.
-- Select only these columns: quack_serve also returns the token, which would
-- otherwise end up in the log.
SET VARIABLE quack_addr = 'quack:' || getenv('HAZINE_QUACK_ADDR');
SELECT listen_uri, listen_url
FROM quack_serve(getvariable('quack_addr'), token = getenv('QUACK_TOKEN'), disable_ssl = true);

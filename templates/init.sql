-- /etc/hazine/init.sql, written by `hazine setup`: rerun it to change this file.
-- Run by hazine as: duckdb -no-agent -batch -bail -init /etc/hazine/init.sql ducklake:postgres:
--
-- The DuckLake catalog is DuckDB's main database, so that every Quack session
-- uses it by default. It is opened before this file runs, with the Postgres
-- connection from the PG* variables in /etc/hazine/hazine.env (read by libpq),
-- and keeps its data path in the catalog.
--
-- Secrets are not stored here: getenv() reads them from hazine.env, which
-- systemd loads. getenv() only works in the DuckDB CLI.

-- Resources
SET threads = {{threads}};
SET memory_limit = '{{memory_limit}}';
SET temp_directory = '/var/lib/hazine/tmp';
SET preserve_insertion_order = false;

-- Extensions are installed by `hazine setup`; don't download anything at runtime
SET autoinstall_known_extensions = false;
LOAD quack;
LOAD httpfs;

-- Data: Parquet files in object storage
{{data_secret}}

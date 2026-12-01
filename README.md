<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="assets/hazine-bus-dark.png">
    <img src="assets/hazine-bus.png" alt="hazine: a double-decker bus" width="200">
  </picture>
</p>

# hazine

hazine runs a [DuckDB](https://duckdb.org) server that speaks the Quack
protocol, for a DuckLake catalog, on **localhost only**. Clients reach it
over a Tailscale tailnet, where the server forwards its port, or through an
SSH tunnel.

It follows the pattern of DuckDB's own Quack deployment
([duckdb-quack-infra](https://github.com/duckdb/duckdb-quack-infra)): the
DuckDB CLI runs an init file that ends in `quack_serve`, and keeps serving for
as long as its stdin stays open. hazine replaces `sleep infinity | duckdb
-init init.sql` with a supervisor that:

- refuses any non-loopback listen address,
- checks that the CLI is DuckDB 2.0 or later,
- holds DuckDB's stdin open, and closes it to stop DuckDB cleanly on SIGTERM
  (killing it after `--stop-timeout`),
- forwards DuckDB's output to its log (text or JSON), with the token and
  other secrets redacted,
- restarts DuckDB with backoff, and exits non-zero after `--max-failures`
  failed starts in a row, so systemd sees the failure.

nginx and TLS are not needed: the tailnet (WireGuard) or the SSH tunnel
provides authentication and encryption, and Quack checks a token on top.

The DuckLake catalog lives in a Postgres server and the data in
S3-compatible object storage, both elsewhere. The catalog is DuckDB's main
database, so every Quack session uses it without `USE` or qualified names.

## Requirements

- Linux with systemd, for `hazine setup`
- A Postgres database for the catalog, and an S3 bucket for the data
- Rust ≥ 1.85 to build (`cargo install hazine`)

## Server setup

`hazine setup` does everything as root:

1. installs hazine as `/usr/local/bin/hazine`
2. downloads the DuckDB CLI (2.0.1 by default) as `/usr/local/bin/duckdb`
3. creates the `hazine` system user, home `/var/lib/hazine`
4. installs the `quack`, `ducklake`, `postgres` and `httpfs` extensions for it
5. attaches the lake once, to check the settings, creating the DuckLake
   catalog with its data path the first time
6. writes `/etc/hazine/init.sql`, `/etc/hazine/hazine.env` (secrets, `0640
   root:hazine`) and `/etc/systemd/system/hazine.service`, sized to the
   machine's CPUs and RAM
7. enables and starts the service

Setup asks for anything it needs that isn't given as a flag:

- the Postgres host
- the data path
- the S3 endpoint, region and URL style
- the Postgres password and the S3 keys, without echoing them

It offers the values from the last run as defaults. For Hetzner Object
Storage, the endpoint is `<location>.your-objectstorage.com`; setup then
suggests the location as the region (e.g. `fsn1`) and `path` as the URL style.
For unattended runs, pass the secrets as `HAZINE_PG_PASSWORD`,
`HAZINE_S3_KEY_ID` and `HAZINE_S3_SECRET` (and the optional
`MAXMIND_LICENSE_KEY`, for [GeoLite2](#geonames-and-geolite2)) in the
environment. Flags work too,
but other users can see them in the process list.

```sh
sudo ~/.cargo/bin/hazine setup --pg-database ducklake --pg-user hazine
```

Add `--dry-run` to see the plan and the files first (secrets redacted, no root
needed). Rerun setup to change settings. Secrets and the Quack token are kept
from the existing `hazine.env` unless you give new ones. A changed file is
kept as `<file>.bak`. If the lake check fails, nothing is written. The
service restarts only if something changed.

Postgres connections use `--pg-sslmode require` by default. The data path is
stored in the catalog the first time and cannot be changed by rerunning
setup.

## Connecting

Clients reach Quack over a [Tailscale](https://tailscale.com) tailnet, where
the server forwards its port, or through an SSH tunnel:

```sh
nc -vz <tailnet name> 1294                 # over the tailnet: quack:<tailnet name>:1294
ssh -N -L 1294:127.0.0.1:1294 <host>       # or a tunnel: quack:127.0.0.1:1294
```

```sql
LOAD quack;
FROM quack_query('quack:myserver:1294', 'SELECT count(*) FROM my_table',
                 token = '<QUACK_TOKEN>', disable_ssl = true);
```

Get the token on the server with
`sudo sed -n 's/^QUACK_TOKEN=//p' /etc/hazine/hazine.env` (without the
quotes around it).

### Over Tailscale

The server joins a tailnet and forwards Quack's port there:

```sh
tailscale serve --bg --tcp 1294 tcp://127.0.0.1:1294
```

Quack itself stays on loopback. A firewall that drops incoming traffic must
accept `udp dport 41641` (WireGuard, for direct connections between the
machines) and `iifname "tailscale0" tcp dport 1294`. Quack speaks plain HTTP
there, as through a tunnel: WireGuard encrypts it between the machines, and
the token still guards it, the tailnet only deciding who reaches it.

`hazine ui` and `hazine notebook` connect this way by default, from any
machine of the tailnet: the host is the server's name there (`myserver`),
and DuckDB attaches `quack:myserver:1294`. There's no tunnel process, so a
session survives sleep and a change of network. The token is read from the
server over SSH to the same name (which works over the tailnet; the first
time, accept the host key with `ssh myserver true`), unless `HAZINE_TOKEN`
is set; then no SSH is needed at all, and the port is 1294.

`--tunnel` (or `HAZINE_TUNNEL=true`) connects through an SSH tunnel to the
server's loopback address instead, with `--local-port` its local end
(default 1294): for a server without Tailscale, or a machine off the
tailnet. The host is then as for ssh, e.g. `myserver.example.org`.

### In the DuckDB UI

On your own machine (macOS or Linux, with the DuckDB 2.0 CLI and `cargo
install hazine`):

```sh
hazine ui myserver
hazine ui myserver.example.org --tunnel     # through an SSH tunnel
```

This connects to the server and starts the [DuckDB UI](https://duckdb.org/docs/stable/core_extensions/ui)
in your browser, with the server attached as a database named after the host
(`myserver`). Browse its tables in the UI, or query them as
`myserver.my_table`. Quit DuckDB in the terminal (`.exit` or Ctrl-D) to end
the session; Ctrl-C cancels a running query.

The token is read from the server's `/etc/hazine/hazine.env` over SSH, which
needs `sudo` without a password there; otherwise set `HAZINE_TOKEN`. Options:
`--name`, `--tunnel` and `--local-port` (see above), `--ui-port` (default
4213; use another if a DuckDB UI is already open), `--database` (a local file
to open alongside), `--no-open` (print the UI's URL instead of opening it).

### In marimo notebooks

The [`notebooks/`](notebooks/) folder of this repository holds
[marimo](https://marimo.io) notebooks that query the lake with DuckDB,
[Polars](https://pola.rs) and [Altair](https://altair-viz.github.io). On your
own machine, with [uv](https://docs.astral.sh/uv/) and `cargo install hazine`,
from the root of a clone:

```sh
hazine notebook myserver             # pick a notebook in marimo
hazine notebook myserver ror         # open one
```

This connects like `hazine ui` and runs `marimo edit` in the notebooks' own
uv project, with the connection in its environment: the token reaches the
notebooks only that way, never a file. Quit marimo (Ctrl-C) to end the
session. Options: `--app` (run them as apps, with `marimo run`: outputs and
controls, no code), `--dir` (another notebooks folder), `--name`, `--tunnel`
and `--local-port`, `--port` (marimo, default 2718), `--no-open`.

`--export` runs the notebooks once and writes them as static pages into the
notebooks site, [`site/`](site/) (Hugo with the Hextra theme); `--serve`
exports, then previews the site with `hugo server` while you edit the
notebooks in marimo, exporting each again when it's saved (`--no-edit`:
preview only), and `--no-code` leaves the code out.
Committed and pushed, the site is built and deployed by the `notebooks`
workflow to <https://notebooks.commonmeta.org>. See
[notebooks/README.md](notebooks/README.md) for writing and publishing
notebooks.

## OpenAlex

hazine can import the [OpenAlex](https://openalex.org) snapshot (CC0), which
OpenAlex publishes quarterly as Parquet in the public bucket
`s3://openalex/data/parquet/`. Each release replaces the previous one there,
so import a release to keep it. On the server, as root, in `tmux` (the full
release is about 800 GB and takes hours):

```sh
sudo hazine openalex import --dry-run   # the release, its tables and sizes
sudo hazine openalex import             # all entities, works last
sudo hazine openalex setup              # point the openalex views at it
```

`import` copies exactly the files in the release's manifest, unchanged, into
the lake's bucket, so the release outlives OpenAlex's copy (eight files at a
time, streamed through, each checked against the manifest's size):

```
s3://<bucket>/sources/openalex/2026_10_14/works/updated_date=2026-10-14/part_0001.parquet
```

It registers those copies as the data of the schema `openalex_<release
date>` (e.g. `openalex_2026_10_14`), one table per entity, with
`ducklake_add_data_files` (see [registered files](#storage-lookups-and-retention)),
so the release is stored once, as OpenAlex published it. Each table is
registered in one transaction that checks its row count against the
manifest. Last, once every entity is imported, it creates the table
`release` (the counts per entity, and the copies' paths), which marks the
release complete: a later `import` of it does nothing. It resumes: rerun it
after an interruption, and files already copied and complete tables are
skipped. A release imported before hazine kept the copies gets them the
same way: each of its tables is replaced by one of the copies, and
DuckLake's cleanup deletes the old table's files a week later (with the
next `hazine prune` or daily update), so the bucket holds the release
twice for that week. It stops if OpenAlex publishes a new release
meanwhile. `--entities works,authors` imports only some (and leaves the
`release` table to an import of all); `--threads` and `--memory-limit`
(default: half the CPUs, a fifth of RAM) keep room for hazine serve.
Dropping a release's schema deletes its copies too, with DuckLake's
cleanup.

`setup` creates views in the `openalex` schema on the newest imported release
(or `--release 2026-10-14`), so queries don't name a release, and
`openalex.releases` over every complete release:

```sql
FROM openalex.release;   -- which release the views show
FROM openalex.releases;  -- every release imported, newest first
SELECT publication_year, count(*) FROM openalex.works GROUP BY ALL ORDER BY 1;
```

After importing the next release, run `setup` again to switch; drop old
release schemas when you no longer need them.

## ROR

hazine can import the [Research Organization Registry](https://ror.org)
(CC0), which ROR publishes on [Zenodo](https://doi.org/10.5281/zenodo.6347574)
as a versioned zip about once a month. On the server, as root:

```sh
sudo hazine ror import --dry-run   # the latest version and what would happen
sudo hazine ror import             # about a minute
sudo hazine ror setup              # point the ror views at it
```

Older versions can be imported too, to compare changes over time:
`--release v2.3,v2.7` imports those, and `--since v2.0` imports every
version from v2.0 to the latest (about 3 minutes for all of them). v2.0 is
the oldest: earlier dumps have a different layout (the v1 schema).

`import` takes the latest version, e.g. v2.16, and converts the zip's JSON
(not its CSV) to Parquet. The records keep their nesting (names, locations,
external IDs and relationships as lists of structs), and a field hazine
doesn't know stops the import instead of being dropped. Both the original zip
and the Parquet file go into the lake's bucket, next to the data path:

```
s3://<bucket>/sources/ror/v2.16/v2.16-2026-11-19-ror-data.zip
s3://<bucket>/sources/ror/v2.16/v2.16-2026-11-19-ror-data.parquet
```

The import also creates the schema `ror_<version>` (e.g. `ror_v2_16`) with the
tables `organizations` (with a `name` column, the display name) and
`release`, in one transaction. A version that's already imported is skipped
(`--force` imports it again). Versions sort by number, so v2.16 is newer
than v2.9. `--output <dir>` writes the zip and the Parquet file to a local
directory instead, without a lake, on any OS.

`setup` creates views in the `ror` schema on the newest imported version (or
`--release v2.16`). It also creates `ror.releases` and `ror.history`, which
cover every imported version (`history` is each version's organizations, with
its `version` and `release_date`). Rerun `setup` after importing or dropping
a version.

```sql
FROM ror.release;   -- version, date, DOI, files
SELECT name, locations[1].geonames_details.country_code AS country
FROM ror.organizations WHERE list_contains(types, 'funder') LIMIT 5;

-- what changed between v2.0 and v2.16
WITH a AS (FROM ror.history WHERE version = 'v2.0'),
     b AS (FROM ror.history WHERE version = 'v2.16')
SELECT count(*) FILTER (WHERE a.id IS NULL) AS added,
       count(*) FILTER (WHERE a.status <> b.status) AS status_changed,
       count(*) FILTER (WHERE a.name <> b.name) AS renamed
FROM a FULL JOIN b USING (id);
```

## ORCID

hazine can import the [ORCID Public Data File](https://info.orcid.org/documentation/integration-guide/working-with-bulk-data/)
summaries (CC0), which ORCID publishes once a year on figshare as
`ORCID_<year>_<batch>_summaries.tar.gz` (about 50 GB, one XML record per iD).
On the server, as root, in `tmux` (a full release takes hours):

```sh
sudo hazine orcid import --dry-run   # the archive found and what would happen
sudo hazine orcid import             # or --file /path/to/ORCID_2026_10_summaries.tar.gz
sudo hazine orcid setup              # point the orcid views at it
```

Without `--file`, `import` takes the newest archive in commonmeta's cache
(root's `~/.cache/commonmeta/orcid`, and under sudo the invoking user's),
unless figshare has a newer one. Otherwise it downloads the latest release
from figshare into that cache.

Earlier years can be imported too, to compare them: `--release
2023_10,2024_10` imports those, and `--since 2020_10` imports every year from
2020 on. Each archive is taken from the cache if it's there, otherwise
downloaded (16 GB for 2020, growing to 57 GB for 2026). figshare refuses
requests from some servers (403 Forbidden); then the archives in the cache
under their names are used as they are (a truncated one fails at the end of
its conversion), and `--file` imports one from anywhere. An archive hazine
downloads is removed once it's imported, since its original is in the bucket
then; `--keep-downloads` keeps it. 2020 is the oldest year: 2019's archive is
named otherwise, and earlier years' use other formats. It converts the archive to Parquet, one row per record: the iD, the
error code of a locked record's `<error:error>` stub, the person as
[commonmeta](https://commonmeta.org) reads it (names, affiliations with ROR
IDs, identifiers, URLs, country), and the record's XML unchanged. A damaged
or truncated archive stops the import. The original archive and the Parquet
parts (1M records each) both go into the lake's bucket:

```
s3://<bucket>/sources/orcid/2026_10/ORCID_2026_10_summaries.tar.gz
s3://<bucket>/sources/orcid/2026_10/ORCID_2026_10_summaries/part-00000.parquet
```

The import then creates the schema `orcid_<version>` (e.g. `orcid_2026_10`)
with the tables `people` (the persons, without the XML) and `release`
(counts and file paths), in one transaction. A version that's already
imported is skipped (`--force` imports it again). `--threads` and
`--memory-limit` default to half the CPUs and a fifth of RAM. `--output <dir>`
writes the Parquet parts to a local directory instead, without a lake, on any
OS.

`setup` creates views in the `orcid` schema on the newest imported version
(or `--release 2026_10`). It also creates `orcid.releases` and
`orcid.history` over every imported version (`history` is each version's
people, with its `version`). Rerun `setup` after importing or dropping a
version. The XML (with works, fundings and the rest of the record) stays
queryable in the Parquet parts:

```sql
FROM orcid.release;
SELECT family_name, a.name AS organization
FROM orcid.people, unnest(affiliations) AS t(a)
WHERE a.identifier = 'https://ror.org/05gq02987' LIMIT 5;
SELECT version, count(*) AS people,
       count(*) FILTER (WHERE len(affiliations) > 0) AS with_affiliation
FROM orcid.history GROUP BY ALL ORDER BY version;
SET VARIABLE orcid_files = (SELECT parquet_files FROM orcid.release);
SELECT orcid, xml FROM read_parquet(getvariable('orcid_files'))
WHERE orcid = '0000-0002-1825-0097';
```

## COMET

hazine can import the [COMET](https://cometadata.org) enrichments of DataCite
records (CC0), which COMET publishes on
[Hugging Face](https://huggingface.co/datasets/cometadata/comet-datacite-enrichment-layer-ingest-format)
as three JSON Lines files in DataCite's enrichment ingest format (about
12 GB). There's one line per change to one field of a DataCite record:
author affiliations, preprint matching and resource types. On the server,
as root, in `tmux`:

```sh
sudo hazine comet import --dry-run   # the version and the files found
sudo hazine comet import             # or --dir /path/to/the/three/files
sudo hazine comet setup              # point the comet views at it
```

The dataset has no releases, so a version is the dataset's latest commit that
changed a data file, e.g. `2026_02_06_6f4066e` (edits to its README don't
count). `import` uses the files in commonmeta's cache (root's
`~/.cache/commonmeta/comet`, and under sudo the invoking user's) when they
have that version's sizes, or downloads them there. It converts each file to
Parquet, one row per line, with the original and enriched values as JSON
text, unchanged. A line hazine can't read, or a key it doesn't know, stops
the import. The original files and the Parquet parts both go into the lake's
bucket:

```
s3://<bucket>/sources/comet/2026_02_06_6f4066e/author_affiliations_enrichments_datacite_format.jsonl
s3://<bucket>/sources/comet/2026_02_06_6f4066e/author_affiliations_enrichments_datacite_format/part-00000.parquet
```

The import then creates the schema `comet_<version>` with the tables
`enrichments` (all three kinds, with the values as `JSON`) and `release`
(the commit, counts per kind, file paths), in one transaction. A version
that's already imported is skipped (`--force` imports it again); `--output
<dir>` writes the Parquet parts to a local directory instead.

```sql
FROM comet.release;
SELECT kind, field, action, count(*) FROM comet.enrichments GROUP BY ALL;
SELECT doi, enriched_value->>'$.affiliation[0].name' AS affiliation
FROM comet.enrichments WHERE kind = 'author_affiliations' LIMIT 5;
```

## Wikidata organization identifiers

hazine can import Wikidata's (CC0) organization identifiers: the ROR
(P6782), Ringgold (P3500) and OpenAlex (P10283; institutions, funders and
publishers) ids of every Wikidata item, so that each maps to the others
through the item. On the server, as root:

```sh
sudo hazine wikidata import --dry-run   # the version and the files found
sudo hazine wikidata import             # or --dir /path/to/the/three/csvs
sudo hazine wikidata setup              # point the wikidata views at it
```

Wikidata has no dump of just these, so hazine asks its SPARQL endpoint once
per identifier (a few seconds to a minute each, retried when the service
drops the request) and keeps each answer as the CSV Wikidata sent
(`wikidata-ror.csv`, `wikidata-ringgold.csv`, `wikidata-openalex.csv`) in
commonmeta's cache (root's `~/.cache/commonmeta/wikidata`, and under sudo
the invoking user's) for the rest of the calendar month. A version is the day they were
fetched, e.g. `2026_11_30`, so `import` makes one a month unless `--refresh`
asks Wikidata again. The CSVs and the Parquet go into the lake's bucket:

```
s3://<bucket>/sources/wikidata/2026_11_30/wikidata-ror.csv
s3://<bucket>/sources/wikidata/2026_11_30/identifiers-20261130T040312Z.parquet
s3://<bucket>/sources/wikidata/2026_11_30/organizations-20261130T040312Z.parquet
```

The mappings are many-to-many (some items have several RORs, some RORs are
on several items), so they're stored in long form, not as pairs. The import
creates the schema `wikidata_<version>` with the tables `identifiers` (one
row per statement: `wikidata` Q-id, `scheme`, `id`), `organizations` (one
row per item, with lists `ror`, `ringgold` and `openalex`) and `release`
(counts, file paths), in one transaction. ROR ids are stored bare and
lowercased, OpenAlex ids bare and uppercased. A version that's already
imported is skipped (`--force` imports it again); `--output <dir>` writes the
Parquet files to a local directory instead (with the `duckdb` CLI). `setup`
points the views in `wikidata` at a version, and creates `wikidata.releases`
and `wikidata.history` over every imported version.

```sql
FROM wikidata.release;
-- Ringgold to ROR
SELECT r.id AS ringgold, o.id AS ror
FROM wikidata.identifiers AS r JOIN wikidata.identifiers AS o USING (wikidata)
WHERE r.scheme = 'ringgold' AND o.scheme = 'ror';
-- ROR organizations with their Ringgold and OpenAlex ids
SELECT o.name, w.ringgold, w.openalex
FROM ror.organizations AS o
JOIN wikidata.identifiers AS i ON i.scheme = 'ror' AND 'https://ror.org/' || i.id = o.id
JOIN wikidata.organizations AS w USING (wikidata);
```

## PubMed Central ids

hazine can import NCBI's
[`PMC-ids.csv.gz`](https://pmc.ncbi.nlm.nih.gov/tools/ftp/) (about 250 MB,
12.7 million rows): the PMCID, PMID, DOI, author manuscript id and citation
of every PMC article, which maps between the three ids. On the server, as
root:

```sh
sudo hazine pubmed import --dry-run   # the version and the file found
sudo hazine pubmed import             # or --file /path/to/PMC-ids.csv.gz
sudo hazine pubmed setup              # point the pubmed views at it
```

NCBI updates the file daily without versions, so a version is the day it
was last modified, as NCBI's server reports it, e.g. `2026_11_29`. `import`
uses the file in commonmeta's cache (root's
`~/.cache/commonmeta/pubmed/PMC-ids.csv.gz`, and under sudo the invoking
user's) when it has that version's size and was written since, or downloads
it there; a `--file` must have that size too. A header other than the known
one stops the import. The file and its Parquet go into the lake's bucket:

```
s3://<bucket>/sources/pubmed/2026_11_29/PMC-ids.csv.gz
s3://<bucket>/sources/pubmed/2026_11_29/articles-20261130T040312Z.parquet
```

The import creates the schema `pubmed_<version>` with the tables `articles`
and `release` (the modification date, counts, file paths), in one
transaction. `articles` has snake_case columns, `year` and `pmid` as numbers,
and the DOI lowercased (none when it isn't one). `Release Date` is split
into `live` and, for embargoed articles, `release_date`. A version that's
already imported is skipped (`--force` imports it again); `--output <dir>`
writes the Parquet file to a local directory instead (with the `duckdb`
CLI). `setup` points the views in `pubmed` at a version, and creates
`pubmed.releases` and `pubmed.history` over every imported version.

```sql
FROM pubmed.release;
SELECT pmcid, pmid, doi FROM pubmed.articles WHERE doi = '10.1186/bcr271';
-- Retraction Watch notices about PMC articles
SELECT a.pmcid, n.nature, n.retraction_date
FROM retractionwatch.notices AS n JOIN pubmed.articles AS a ON a.doi = n.original_paper_doi;
```

## Crossref journals and DataCite clients

hazine can register two registries of containers as
[commonmeta](https://github.com/front-matter/commonmeta-rs) prepares them:
Crossref's journals (every Crossref record of type `journal`) and
DataCite's clients (the repositories that register DOIs, about 4,600).
commonmeta fetches each once a month (`commonmeta import --from crossref
--journals`, `commonmeta import --from datacite --clients`) and keeps two
files in the lake's bucket, replaced on each fetch: the records as the API
sent them, and one row per container in flat columns, the same for both
(title, type, publisher, ISSNs, DOI, identifiers):

```
s3://<bucket>/sources/crossref/journals.json
s3://<bucket>/sources/crossref/journals.parquet
s3://<bucket>/sources/datacite/clients.json
s3://<bucket>/sources/datacite/clients.parquet
```

On the server, as root, once commonmeta has written them:

```sh
sudo hazine crossref import --dry-run   # the version found
sudo hazine crossref import
sudo hazine crossref setup              # point the crossref views at it
sudo hazine datacite import             # the same for DataCite's clients
sudo hazine datacite setup
```

A version is the day commonmeta last wrote the Parquet file, e.g.
`2026_12_01`. `import` copies both files, unchanged, to
`sources/<source>/<version>/` (the Parquet under a new name each import,
e.g. `journals-20261203T030000Z.parquet`), and registers the copy of the
Parquet file as the table `journals` (or `clients`) of the schema
`crossref_<version>` (or `datacite_<version>`), with `release` (the
modification date, counts, file paths), in one transaction. It registers a
copy, not commonmeta's file: DuckLake owns a file it registers, and
commonmeta replaces its own. A version that's already imported is skipped
(`--force` imports it again). `setup` points the views in `crossref` (or
`datacite`) at a version, and creates `releases` and `history` views over
every imported version.

```sql
FROM crossref.release;
SELECT title, publisher, issns FROM crossref.journals
WHERE list_contains(issns, '0028-0836');
SELECT id, title, type FROM datacite.clients WHERE type = 'Repository' LIMIT 5;
```

## Retraction Watch

hazine can import the [Retraction Watch](https://retractionwatch.com)
database, which Crossref publishes as one CSV (about 70 MB) in
[crossref/retraction-watch-data](https://gitlab.com/crossref/retraction-watch-data),
updated every working day. Each row is a notice (retraction, correction,
expression of concern or reinstatement) about a paper. On the server, as
root (running `import` daily, e.g. from cron, still imports once a month):

```sh
sudo hazine retractionwatch import --dry-run   # the version and the file found
sudo hazine retractionwatch import             # or --file /path/to/retraction_watch.csv
sudo hazine retractionwatch setup              # point the retractionwatch views at it
```

The CSV has no versions, so a version is the date of the last commit that
changed it, e.g. `2026_11_27`, which hazine asks GitLab's API for along with
the file's SHA-256. `import` makes one a month: while that commit is from the
same calendar month as the newest import, it does nothing (`--force` imports
anyway); the daily updates import every new commit. It uses the CSV in
commonmeta's cache (root's
`~/.cache/commonmeta/retractionwatch/retraction_watch.csv`, and under sudo the
invoking user's) when it has that commit's SHA-256, or downloads that
commit's CSV there; a `--file` must be that commit's too. A header other than
the known one stops the import. The CSV and its Parquet go into the lake's
bucket:

```
s3://<bucket>/sources/retractionwatch/2026_11_27/retraction_watch.csv
s3://<bucket>/sources/retractionwatch/2026_11_27/notices-20261130T040312Z.parquet
```

The import creates the schema `retractionwatch_<version>` with the tables
`notices` and `release` (the commit and its time, counts by kind of notice,
file paths), in one transaction. `notices` has snake_case columns. The cells
separated by `;` (subjects, institutions, countries, authors, URLs, article
types, reasons) become lists, and the dates become `DATE`. DOIs are
lowercased, with none for `unavailable`. A PubMed id of 0 becomes none, and
`paywalled` becomes a boolean (none for `Unknown`). `--output <dir>` writes
the Parquet file to a local directory instead (with the `duckdb` CLI).
`setup` points the views in `retractionwatch` at a version, and creates
`retractionwatch.releases` and `retractionwatch.history` over every imported
version.

```sql
FROM retractionwatch.release;
SELECT nature, count(*) FROM retractionwatch.notices GROUP BY ALL;
SELECT unnest(reasons) AS reason, count(*) FROM retractionwatch.notices
GROUP BY ALL ORDER BY 2 DESC LIMIT 10;
-- notices added since the previous import
SELECT n.* FROM retractionwatch.notices AS n
WHERE n.record_id NOT IN (
  SELECT record_id FROM retractionwatch.history
  WHERE version = (SELECT max(version) FROM retractionwatch.releases
                   WHERE version < (SELECT version FROM retractionwatch.release)));
```

## GeoNames and GeoLite2

hazine can import the [GeoNames](https://www.geonames.org) populated places
(CC BY 4.0): `cities500.zip` (every place of at least 500 people, about
240,000), `admin1CodesASCII.txt` (states and provinces) and
`countryInfo.txt`, read with commonmeta's GeoNames parsers. With a
[MaxMind license key](https://www.maxmind.com/en/accounts/current/license-key)
it adds MaxMind's GeoLite2 City data, whose locations are GeoNames places and
whose blocks map IPv4 and IPv6 networks to them. On the server, as root:

```sh
sudo MAXMIND_LICENSE_KEY=<key> hazine setup     # optional; once, kept on reruns
sudo hazine geonames import --dry-run           # the version and the files found
sudo hazine geonames import                     # or --dir /path/to/the/files
sudo hazine geonames setup                      # point the geonames views at it
```

GeoNames publishes daily without releases, so a version is the dump's date:
the latest modification of a place in it, e.g. `2026_11_30`. `import` uses
the files in commonmeta's cache (root's `~/.cache/commonmeta/geonames`, and
under sudo the invoking user's) when they were downloaded this calendar
month (today, for the daily updates), or downloads them there (`--refresh` downloads them again). The key
comes from `MAXMIND_LICENSE_KEY` in the environment or in `hazine.env`;
MaxMind's newest `GeoLite2-City-CSV_<date>.zip` is reused from the same
cache when its SHA-256 matches, or downloaded there. With `--dir`, the newest
such archive in that directory is used, and no key is needed. The originals
and the Parquet files go into the lake's bucket:

```
s3://<bucket>/sources/geonames/2026_11_30/cities500.zip
s3://<bucket>/sources/geonames/2026_11_30/places-20261130T040312Z.parquet
s3://<bucket>/sources/geonames/2026_11_30/GeoLite2-City-CSV_20261127.zip
s3://<bucket>/sources/geonames/2026_11_30/geolite2_city_blocks-20261130T040312Z.parquet
```

The import creates the schema `geonames_<version>` with the tables `places`
(with the names of its admin1 area, country and continent), `admin1`,
`countries` and `release` (the dump date, the GeoLite2 date, counts, file
paths), plus `geolite2_city_locations` and `geolite2_city_blocks` (with an
`ip_version` column) when there's a key. All of them are created in one
transaction. A version that's already imported is skipped; `--force` imports
it again, e.g. to add GeoLite2 after setting a key. `--output <dir>` writes
the Parquet files to a local directory instead. `setup` points the views in
`geonames` at a version, and creates `geonames.releases` and
`geonames.history` over every imported version.

```sql
FROM geonames.release;
-- ROR's locations that cities500 lacks
SELECT count(DISTINCT l.geonames_id)
FROM ror.organizations, unnest(locations) AS u(l)
WHERE l.geonames_id NOT IN (SELECT id FROM geonames.places);
-- the GeoNames place of an IP address (INSTALL inet; LOAD inet;)
SELECT p.name, p.admin1_name, p.country_name, b.network
FROM geonames.geolite2_city_blocks AS b JOIN geonames.places AS p ON p.id = b.geoname_id
WHERE b.ip_version = 4 AND '134.76.10.46'::INET <<= b.network::INET;
```

GeoLite2 is under MaxMind's
[GeoLite2 End User License Agreement](https://www.maxmind.com/en/geolite2/eula):
keep it in the private bucket, and credit MaxMind wherever its data is shown.

## Publishing open snapshots

hazine can publish releases of the open sources as Parquet files in a
public bucket (e.g. Cloudflare R2, which charges nothing for downloads),
with a read-only DuckLake catalog over them and over OpenAlex's own Parquet
files on AWS, which AWS hosts for free. Anyone then queries them with
DuckDB 2.0 or later (the catalog file is in its storage format, which
DuckDB 1.x can't open), without an account, a token or a server:

```sql
CREATE SECRET openalex (TYPE s3, KEY_ID '', SECRET '', REGION 'us-east-1', SCOPE 's3://openalex');
ATTACH 'ducklake:https://data.example.org/catalog.ducklake' AS open (READ_ONLY);
SELECT o.country_code, count(*)
FROM open.openalex.institutions AS o JOIN open.ror.organizations AS r ON r.id = o.ror
GROUP BY ALL ORDER BY 2 DESC;
```

The bucket's settings go in `/etc/hazine/public.env` (root only; apart from
`hazine.env`, which `hazine setup` rewrites):

```sh
HAZINE_PUBLIC_S3_ENDPOINT=https://<account id>.eu.r2.cloudflarestorage.com
HAZINE_PUBLIC_S3_KEY_ID=...
HAZINE_PUBLIC_S3_SECRET=...
HAZINE_PUBLIC_BUCKET=<bucket>
HAZINE_PUBLIC_URL=https://data.example.org     # where the bucket is read
```

On the server, as root:

```sh
sudo hazine publish ror --dry-run    # the tables, rows and where they'd go
sudo hazine publish ror              # the version ror.release shows; --version v2.16
sudo hazine publish                  # only rebuild the catalog (a new OpenAlex release)
```

A version is written table by table as `<source>/<version>/<table>/part_N.parquet`
(256 MB at most each), replacing what was published there before, and its
rows are checked against the lake. Then `manifests/<source>/<version>.json`
(the release, the licence, each file's URL, size and rows), `index.json`
(the version of each source in the catalog) and `catalog.ducklake`, which
names every file by its public URL. The catalog has the newest published
version of each source, and the OpenAlex release AWS has now: OpenAlex
replaces its files with each release, so `hazine publish` rebuilds the
catalog for the next one (`--no-openalex` leaves it out).

Only sources whose licence allows it can be published: ROR, ORCID, COMET,
Wikidata, Crossref journals and DataCite clients (CC0), and GeoNames (CC BY
4.0), never with MaxMind's GeoLite2, whose licence forbids it.

## Scheduled updates

`hazine setup` also installs two systemd timers that run `hazine update`,
which imports what's new in each source, then points its views at it, one
source after the other:

| Timer | When | Sources (`all`) |
|-------|------|-----------------|
| `hazine-update-daily.timer` | every day at 04:00 | `retractionwatch`, `pubmed` |
| `hazine-update-monthly.timer` | the 3rd of every month at 03:00 | `ror`, `geonames`, `wikidata`, `comet`, `crossref`, `datacite`, `openalex` |

Both start up to 15 minutes late on purpose, and run at the next boot when
the host was off at the time. They take turns (a lock): a daily update waits
for a long monthly OpenAlex import to finish. Imports run below the Quack
server's priority, which keeps serving.

| Source | What an update does |
|--------|---------------------|
| `ror` | imports the newest release, if it isn't imported yet |
| `openalex` | imports the newest snapshot, if it isn't imported yet (currently quarterly) |
| `comet` | imports the newest data commit, if it isn't imported yet |
| `crossref`, `datacite` | registers the journals (clients) commonmeta wrote last, if they aren't imported yet (none written yet: a warning) |
| `wikidata` | asks Wikidata again for a snapshot of the day or month |
| `geonames` | takes the dump of the day or month (and GeoLite2, with a MaxMind key) |
| `retractionwatch` | imports the newest commit's CSV (monthly: one per month) |
| `pubmed` | imports the current `PMC-ids.csv.gz`, if it isn't imported yet |

The daily updates keep a version per day for a year, then one per month
(see [retention](#storage-lookups-and-retention)): about 80 MB a day for
Retraction Watch (working days only) and 400 MB for PubMed (the original
and its Parquet), some 160 GB in the bucket at the most. ORCID publishes once
a year (in October), so it isn't part of the updates: import a new year with
`hazine orcid import`. A source that fails doesn't stop the others; the run
then fails, naming them, and systemd records it.

```sh
sudo hazine setup --daily-sources retractionwatch,geonames  # more daily sources
sudo hazine setup --monthly-schedule 'Sun *-*-1..7 02:00'   # another OnCalendar schedule
sudo hazine setup --daily-schedule off                      # no daily updates
systemctl list-timers 'hazine-update-*'                     # when they run next
sudo systemctl start hazine-update-daily                    # run one now
journalctl -u hazine-update-monthly                         # what it did
sudo hazine update --every month --sources ror --dry-run    # by hand
```

The settings are kept in `hazine.env` (`HAZINE_DAILY_SCHEDULE`,
`HAZINE_DAILY_SOURCES`, `HAZINE_MONTHLY_SCHEDULE`, `HAZINE_MONTHLY_SOURCES`)
and stay the same when setup is run again; changing them doesn't restart the
Quack server. Setup checks the schedules with `systemd-analyze calendar`.

## Storage, lookups and retention

**One copy of the Parquet.** Where a table is the Parquet file hazine
converted, unchanged, hazine doesn't copy it into the lake's data path: it
creates the table and registers the file with DuckLake's
`ducklake_add_data_files`. That is Retraction Watch's `notices`, PubMed's
`articles`, Wikidata's `identifiers` and `organizations`, GeoNames'
`admin1`, `countries` and GeoLite2 tables, Crossref's `journals` and
DataCite's `clients` (copies of commonmeta's files), and OpenAlex's tables
(the copies of its files, as it publishes them). The other tables are built
by SQL (ROR's `name`, ORCID without the XML, COMET's JSON, GeoNames'
`places` with its names) and are copies. DuckLake owns a registered file:
when its table is dropped and the snapshots that use it expire, DuckLake's
cleanup deletes it. So each import names its Parquet anew, e.g.
`articles-20261130T040312Z.parquet`, and a re-import (`--force`) never
reuses a file an earlier table had. The original download stays beside it.

**Fast point lookups.** Parquet has no indexes, but each row group records
the smallest and largest value of each column, and DuckDB skips row groups
that can't hold the value it looks for. So tables are sorted by the
identifier they're looked up by, and the Parquet hazine writes has row groups
of 100,000 rows:

| Table | Sorted by |
|-------|-----------|
| `ror.organizations` | `id` |
| `orcid.people` | `orcid` |
| `comet.enrichments` | `doi` |
| `pubmed.articles` | `doi`, then `pmcid` |
| `retractionwatch.notices` | `original_paper_doi` |
| `wikidata.identifiers` | `scheme`, `id` (e.g. a ROR id) |
| `wikidata.organizations` | `wikidata` |
| `geonames.places`, `geonames.geolite2_city_locations` | `id`, `geoname_id` |

Looking up a DOI in PubMed's 12.7 million `articles` then reads one row group
of 127 instead of all of them (8 ms instead of 63 ms locally, and far less
transferred from S3); sorted, the file is also 28% smaller. A lookup by
another column (`pmid`) still scans. OpenAlex's tables are its files as
OpenAlex publishes them, unsorted.

**Retention.** The daily updates keep a version per day for a year. After
importing, they thin older versions out to the first version of each
calendar month, which is kept for good, so that the `history` views still
reach back. Removing a version drops its schema, deletes its original and
Parquet under `sources/<source>/<version>/`, and rebuilds the source's
views; DuckLake's cleanup, which every prune runs, then deletes the files of
dropped tables once their snapshots are a week old (hazine doesn't rely on
DuckLake's time travel beyond that). By hand, also for the monthly sources with daily
versions (GeoNames, Wikidata), where it changes nothing as long as they run
monthly:

```sh
sudo hazine prune --dry-run                          # what would be removed
sudo hazine prune --sources pubmed --keep-days 180   # keep half a year
```

## Configuration

Precedence: flags > environment > defaults. See `hazine setup --help` and
`hazine serve --help`. These are the `serve` settings; `setup` writes them to
`hazine.env` and the unit.

| Flag              | Environment            | Default                |
|-------------------|------------------------|------------------------|
| `--duckdb`        | `HAZINE_DUCKDB`        | `duckdb` (from `PATH`) |
| `--init`          | `HAZINE_INIT`          | `/etc/hazine/init.sql` |
| `--database`      | `HAZINE_DATABASE`      | in memory; setup: `ducklake:postgres:` |
| `--quack-addr`    | `HAZINE_QUACK_ADDR`    | `127.0.0.1:1294`       |
| `--ready-timeout` | `HAZINE_READY_TIMEOUT` | `60` seconds           |
| `--stop-timeout`  | `HAZINE_STOP_TIMEOUT`  | `30` seconds           |
| `--max-failures`  | `HAZINE_MAX_FAILURES`  | `5`                    |
| `--log-format`    | `HAZINE_LOG_FORMAT`    | `text` (or `json`)     |

The log level comes from `RUST_LOG` (default `info`).

## Todo

- Monthly and daily updates for ORCID, which is now imported by hand once
  a year (`hazine orcid import`).
- Crossref and DataCite as sources, with monthly and daily updates.

## License

MIT

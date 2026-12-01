---
title: About
weight: 2
# Not a notebook: keep it out of the notebooks' sidebar (it is in the menu).
sidebar:
  exclude: true
---

The notebooks query [hazine](https://github.com/commonmeta/hazine), a data
lake of the Open Research Information [commonmeta](https://docs.commonmeta.org)
works with, imported version by version and queried with SQL. hazine runs a
[DuckDB](https://duckdb.org) server
([Quack](https://github.com/duckdb/duckdb-quack-infra)) for a
[DuckLake](https://ducklake.select) catalog, with the catalog in Postgres and
the data as Parquet in S3-compatible object storage. Clients reach it
over a Tailscale tailnet, or through an SSH tunnel.

## The sources

Each source keeps one schema per version (e.g. `ror_v2_16`) and a schema of
views on the version in use (`ror.organizations`), with `releases` and
`history` views over every imported version, so that versions can be
compared.

| Source | Schema | What it holds | Updated |
|--------|--------|---------------|---------|
| [OpenAlex](https://openalex.org) | `openalex` | works, authors, sources, institutions and more | monthly, when there's a new snapshot |
| [ROR](https://ror.org) | `ror` | research organizations | monthly, when there's a new release |
| [ORCID](https://orcid.org) | `orcid` | researchers, from the yearly public data file | by hand, yearly |
| [COMET](https://cometadata.org) | `comet` | enrichments of DataCite records | monthly, when there's a new version |
| [Wikidata](https://www.wikidata.org) | `wikidata` | ROR, Ringgold and OpenAlex ids of organizations | monthly |
| [GeoNames](https://www.geonames.org) | `geonames` | places, and MaxMind's GeoLite2 City | monthly |
| [PubMed Central](https://pmc.ncbi.nlm.nih.gov) | `pubmed` | PMCID, PMID and DOI of every article | daily |
| [Retraction Watch](https://retractionwatch.com) | `retractionwatch` | retractions, corrections, expressions of concern | daily |

Daily versions are kept for a year, then thinned to one a month.

## Querying

With access to the server, on your own machine:

```sh
hazine ui <host>         # the DuckDB UI, with the lake attached
hazine notebook <host>   # the marimo notebooks
```

```sql
SELECT t.type, count(*) AS organizations
FROM ror.organizations, unnest(types) AS t(type)
GROUP BY ALL ORDER BY organizations DESC;
```

Setting up a server and importing the sources are described in the
[README](https://github.com/commonmeta/hazine#readme).

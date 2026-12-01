import marimo

__generated_with = "0.26.0"
app = marimo.App(width="full")


@app.cell(hide_code=True)
def _():
    import duckdb
    import marimo as mo
    import polars as pl

    from lake import connect

    con = connect()
    return con, duckdb, mo, pl


@app.cell(hide_code=True)
def _(mo):
    mo.md(
        """
        # Sources

        Every source imported into the data lake keeps one schema per version, and a
        `releases` view over all of them. This lists what is there.
        """
    )
    return


@app.cell(hide_code=True)
def _(con, duckdb, mo, pl):
    # A source not imported yet has no releases view.
    sources = [
        "ror",
        "orcid",
        "openalex",
        "comet",
        "crossref",
        "datacite",
        "wikidata",
        "geonames",
        "pubmed",
        "retractionwatch",
    ]
    rows = []
    missing = []
    # Versions named after a date sort as text; ROR's (v2.9, v2.16) don't.
    order = {"ror": "release_date"}
    # The records of a version, as each source's release table counts them.
    counts = {
        "ror": "records",
        "orcid": "records",
        "openalex": "works",
        "comet": "records",
        "crossref": "journals",
        "datacite": "clients",
        "wikidata": "identifiers",
        "geonames": "places",
        "pubmed": "articles",
        "retractionwatch": "notices",
    }
    for source in sources:
        key = order.get(source, "version")
        count = counts[source]
        try:
            ((versions, oldest, newest, records),) = con.sql(
                f"SELECT count(*), arg_min(version, {key}), arg_max(version, {key}), "
                f"arg_max({count}, {key}) FROM {source}.releases"
            ).fetchall()
        except duckdb.Error:
            missing.append(source)
        else:
            rows.append(
                {
                    "source": source,
                    "versions": versions,
                    "oldest": str(oldest),
                    "newest": str(newest),
                    "records": records,
                }
            )
    imported = pl.DataFrame(rows)
    mo.vstack(
        [
            imported,
            mo.md(
                "Records: in the newest version (ROR organizations, ORCID "
                "records, OpenAlex works, COMET records, Crossref journals, "
                "DataCite clients, Wikidata identifiers, GeoNames places, PubMed "
                "Central articles, Retraction Watch notices). Not imported yet: "
                f"{', '.join(missing) or 'none'}."
            ),
        ]
    )
    return


if __name__ == "__main__":
    app.run()

import marimo

__generated_with = "0.26.0"
app = marimo.App(width="full")


@app.cell(hide_code=True)
def _():
    import altair as alt
    import duckdb
    import marimo as mo
    import polars as pl

    return alt, duckdb, mo, pl


@app.cell(hide_code=True)
def _(mo):
    mo.md(
        """
        # Open catalog

        Everything here comes from a public, read-only DuckLake catalog: ROR
        and COMET as Parquet files on `data.commonmeta.org`, OpenAlex as the
        Parquet files AWS hosts for it. No account, token or server is needed;
        in DuckDB 2.0 or later (the catalog is written in its storage format):

        ```sql
        CREATE SECRET openalex (TYPE s3, KEY_ID '', SECRET '', REGION 'us-east-1',
                                SCOPE 's3://openalex');
        ATTACH 'ducklake:https://data.commonmeta.org/catalog.ducklake' AS open (READ_ONLY);
        ```

        All three are CC0. Each published version has a manifest (files, sizes,
        rows) under `https://data.commonmeta.org/manifests/`, and
        `https://data.commonmeta.org/index.json` lists what the catalog holds.
        """
    )
    return


@app.cell(hide_code=True)
def _(duckdb):
    # A local DuckDB, nothing else: the catalog's files are read over HTTPS
    # (ROR, COMET) and anonymously from S3 (OpenAlex).
    con = duckdb.connect()
    con.sql("INSTALL httpfs; LOAD httpfs; INSTALL ducklake; LOAD ducklake;")
    con.sql(
        "CREATE SECRET openalex (TYPE s3, KEY_ID '', SECRET '', REGION 'us-east-1', "
        "SCOPE 's3://openalex')"
    )
    # (Assigned, so that the cell doesn't show ATTACH's result.)
    _attached = con.sql(
        "ATTACH 'ducklake:https://data.commonmeta.org/catalog.ducklake' AS open "
        "(READ_ONLY)"
    )
    return (con,)


@app.cell(hide_code=True)
def _(con, mo):
    # The tables of the three sources and their rows (DuckLake knows them
    # from the files' metadata: nothing is scanned).
    _tables = con.sql(
        "SELECT table_schema, table_name FROM information_schema.tables "
        "WHERE table_catalog = 'open' AND table_schema IN ('ror', 'comet', 'openalex') "
        "ORDER BY 1, 2"
    ).fetchall()
    contents = mo.sql(
        " UNION ALL ".join(
            f"SELECT '{s}' AS source, '{t}' AS table_name, count(*) AS rows "
            f"FROM open.{s}.{t}"
            for s, t in _tables
        ),
        engine=con,
        output=False,
    )
    versions = con.sql(
        "SELECT (SELECT version FROM open.ror.release) AS ror, "
        "(SELECT version FROM open.comet.release) AS comet"
    ).fetchall()[0]
    mo.vstack(
        [
            mo.md(
                f"ROR **{versions[0]}**, COMET **{versions[1]}**, and the OpenAlex "
                f"release AWS has now: {len(_tables)} tables."
            ),
            mo.ui.table(contents, selection=None, page_size=30, label="The catalog"),
        ]
    )
    return


@app.cell(hide_code=True)
def _(mo):
    mo.md(
        """
        ## ROR organizations in OpenAlex

        Which of ROR's active organizations OpenAlex has as an institution
        (by ROR id), by the organization's first type in ROR.
        """
    )
    return


@app.cell(hide_code=True)
def _(con, mo):
    coverage = mo.sql(
        """
        WITH ror AS (
            SELECT id, types[1] AS type
            FROM open.ror.organizations
            WHERE status = 'active'
        ),
        openalex AS (
            SELECT DISTINCT ror FROM open.openalex.institutions WHERE ror IS NOT NULL
        )
        SELECT ror.type, count(*) AS organizations, count(openalex.ror) AS in_openalex,
               round(100 * count(openalex.ror) / count(*), 1) AS percent
        FROM ror LEFT JOIN openalex ON openalex.ror = ror.id
        GROUP BY ALL
        ORDER BY organizations DESC
        """,
        engine=con,
        output=False,
    )
    return (coverage,)


@app.cell(hide_code=True)
def _(alt, coverage):
    (
        alt.Chart(coverage)
        .mark_bar()
        .encode(
            x=alt.X(
                "percent:Q", title="% in OpenAlex", scale=alt.Scale(domain=[0, 100])
            ),
            y=alt.Y("type:N", sort="-x", title=None),
            tooltip=[
                "type",
                alt.Tooltip("organizations:Q", format=","),
                alt.Tooltip("in_openalex:Q", format=","),
                "percent",
            ],
        )
        .properties(
            title="Active ROR organizations that are OpenAlex institutions, by type",
            width="container",
        )
    )
    return


@app.cell(hide_code=True)
def _(mo):
    mo.md(
        """
        ## COMET's affiliations, by ROR and OpenAlex

        COMET adds affiliations with ROR ids to the authors of arXiv preprints.
        Counted by the country of the organization in ROR, and set against the
        works OpenAlex counts for the same organizations: which countries'
        organizations appear on arXiv more, or less, than their output overall.
        """
    )
    return


@app.cell(hide_code=True)
def _(con, mo):
    # The affiliations' ROR ids, counted per organization (the heaviest step:
    # COMET's JSON, some 9 million author records).
    affiliations = mo.sql(
        """
        SELECT ror, count(*) AS affiliations
        FROM (
            SELECT unnest(from_json(enriched_value->'$.affiliation', '["JSON"]'))
                       ->>'$.affiliationIdentifier' AS ror
            FROM open.comet.enrichments
            WHERE kind = 'author_affiliations'
        )
        WHERE ror IS NOT NULL
        GROUP BY ALL
        """,
        engine=con,
        output=False,
    )
    return (affiliations,)


@app.cell(hide_code=True)
def _(affiliations, con, mo):
    # The counts back into DuckDB, to join with ROR and OpenAlex there.
    con.register("affiliations", affiliations)
    by_country = mo.sql(
        """
        WITH ror AS (
            SELECT id, locations[1].geonames_details.country_code AS country_code,
                   locations[1].geonames_details.country_name AS country,
                   types[1] AS type
            FROM open.ror.organizations
        ),
        works AS (
            SELECT ror, works_count FROM open.openalex.institutions
            WHERE ror IS NOT NULL
        )
        SELECT ror.country, ror.country_code,
               sum(a.affiliations)::BIGINT AS affiliations,
               sum(coalesce(works.works_count, 0))::BIGINT AS works
        FROM affiliations AS a
        JOIN ror ON ror.id = a.ror
        LEFT JOIN works ON works.ror = a.ror
        GROUP BY ALL
        ORDER BY affiliations DESC
        """,
        engine=con,
        output=False,
    )
    by_type = mo.sql(
        """
        SELECT r.types[1] AS type, sum(a.affiliations)::BIGINT AS affiliations,
               count(*) AS organizations
        FROM affiliations AS a JOIN open.ror.organizations AS r ON r.id = a.ror
        GROUP BY ALL
        ORDER BY affiliations DESC
        """,
        engine=con,
        output=False,
    )
    mo.md(
        f"**{int(affiliations['affiliations'].sum()):,}** affiliations with a ROR id, "
        f"of **{affiliations.height:,}** organizations in "
        f"**{by_country.height}** countries."
    )
    return by_country, by_type


@app.cell(hide_code=True)
def _(alt, by_type):
    (
        alt.Chart(by_type)
        .mark_bar()
        .encode(
            x=alt.X("affiliations:Q", title="COMET affiliations"),
            y=alt.Y("type:N", sort="-x", title=None),
            tooltip=[
                "type",
                alt.Tooltip("affiliations:Q", format=","),
                alt.Tooltip("organizations:Q", format=","),
            ],
        )
        .properties(
            title="arXiv affiliations (COMET) by the organization's type in ROR",
            width="container",
        )
    )
    return


@app.cell(hide_code=True)
def _(alt, by_country, pl):
    # Shares, so that the axes compare: a country on the diagonal has the same
    # share of arXiv affiliations as of its organizations' works in OpenAlex.
    _countries = (
        by_country.filter(pl.col("works") > 0)
        .with_columns(
            (100 * pl.col("affiliations") / pl.col("affiliations").sum()).alias(
                "arxiv_share"
            ),
            (100 * pl.col("works") / pl.col("works").sum()).alias("openalex_share"),
        )
        .head(40)
    )
    _points = (
        alt.Chart(_countries)
        .mark_circle(size=80, opacity=0.8)
        .encode(
            x=alt.X(
                "openalex_share:Q",
                scale=alt.Scale(type="log", domain=[0.1, 40]),
                title="% of works in OpenAlex (of these organizations)",
            ),
            y=alt.Y(
                "arxiv_share:Q",
                scale=alt.Scale(type="log", domain=[0.1, 40]),
                title="% of arXiv affiliations (COMET)",
            ),
            tooltip=[
                "country",
                alt.Tooltip("affiliations:Q", format=","),
                alt.Tooltip("works:Q", format=","),
                alt.Tooltip("arxiv_share:Q", format=".2f"),
                alt.Tooltip("openalex_share:Q", format=".2f"),
            ],
        )
    )
    _labels = _points.mark_text(align="left", dx=6, fontSize=10).encode(
        text="country_code:N"
    )
    _diagonal = (
        alt.Chart({"values": [{"x": 0.1, "y": 0.1}, {"x": 40, "y": 40}]})
        .mark_line(strokeDash=[4, 4], color="gray")
        .encode(x="x:Q", y="y:Q")
    )
    (
        (_diagonal + _points + _labels).properties(
            title="The 40 countries with the most arXiv affiliations: "
            "share on arXiv against share of works (log scales)",
            width="container",
            height=520,
        )
    )
    return


if __name__ == "__main__":
    app.run()

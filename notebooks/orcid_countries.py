import marimo

__generated_with = "0.26.0"
app = marimo.App(width="full")


@app.cell(hide_code=True)
def _():
    import altair as alt
    import marimo as mo
    import polars as pl
    import pycountry

    from lake import connect

    con = connect()
    return alt, con, mo, pl, pycountry


@app.cell
def _(mo):
    mo.md(
        """
        # ORCID records by country

        The ORCID records of each imported ORCID version, by the country of
        the first address in the record, with the country's name from
        GeoNames. Records without a country are left out.
        """
    )
    return


@app.cell
def _(con, mo):
    # Counted on the server, every version at once: only the counts come
    # through the tunnel.
    by_country = mo.sql(
        """
        SELECT p.version, p.country, coalesce(c.name, p.country) AS name,
               coalesce(c.continent, 'unknown') AS continent,
               count(*) AS records
        FROM orcid.history AS p
        LEFT JOIN geonames.countries AS c ON c.iso = p.country
        WHERE p.country IS NOT NULL
        GROUP BY ALL
        ORDER BY version, records DESC
        """,
        engine=con,
        output=False,
    )
    totals = mo.sql(
        """
        SELECT version, count(*) AS records, count(country) AS with_country
        FROM orcid.history
        GROUP BY ALL
        ORDER BY version
        """,
        engine=con,
        output=False,
    )
    return by_country, totals


@app.cell
def _(mo, totals):
    versions = totals["version"].to_list()
    version = mo.ui.dropdown(versions, value=versions[-1], label="version")
    version
    return (version,)


@app.cell
def _(by_country, mo, pl, totals, version):
    one = by_country.filter(pl.col("version") == version.value)
    _total = totals.filter(pl.col("version") == version.value).row(0, named=True)
    countries = one.with_columns(
        (100 * pl.col("records") / _total["with_country"]).round(2).alias("percent")
    ).select("country", "name", "continent", "records", "percent")
    mo.vstack(
        [
            mo.md(
                f"**{_total['with_country']:,}** of {_total['records']:,} records "
                f"({100 * _total['with_country'] / _total['records']:.1f}%) name a "
                f"country in {version.value}: {countries.height} countries."
            ),
            mo.ui.table(
                countries,
                selection=None,
                page_size=25,
                label=f"Records by country, {version.value}",
            ),
        ]
    )
    return (countries,)


@app.cell
def _(alt, countries, pl, pycountry, version):
    # The world map identifies countries by their numeric ISO code, ORCID by
    # the two-letter one. (Kosovo, XK, has none, and the map lacks the
    # smallest countries.)
    _numeric = {c.alpha_2: int(c.numeric) for c in pycountry.countries}
    _on_map = countries.with_columns(
        pl.col("country").replace_strict(_numeric, default=None).alias("id")
    ).drop_nulls("id")
    _world = alt.topo_feature(
        "https://cdn.jsdelivr.net/npm/vega-datasets@3.3.1/data/world-110m.json",
        "countries",
    )
    _outline = alt.Chart(_world).mark_geoshape(fill="#e5e7eb", stroke="white")
    _records = (
        alt.Chart(_world)
        .mark_geoshape(stroke="white", strokeWidth=0.5)
        .transform_lookup(
            lookup="id",
            from_=alt.LookupData(_on_map, "id", ["name", "records", "percent"]),
        )
        .transform_filter("isValid(datum.records)")
        .encode(
            color=alt.Color(
                "records:Q",
                scale=alt.Scale(type="log", scheme="reds"),
                title="records",
            ),
            tooltip=[
                alt.Tooltip("name:N"),
                alt.Tooltip("records:Q", format=","),
                alt.Tooltip("percent:Q"),
            ],
        )
    )
    (
        (_outline + _records)
        .project("equalEarth")
        .properties(
            title=f"ORCID records by country, {version.value} (log scale; grey: none)",
            width="container",
            height=520,
        )
    )
    return


@app.cell
def _(alt, countries, version):
    (
        alt.Chart(countries.head(30))
        .mark_bar()
        .encode(
            x=alt.X("records:Q"),
            y=alt.Y("name:N", sort="-x", title=None),
            color=alt.Color("continent:N", title=None),
            tooltip=["name", "country", "continent", "records", "percent"],
        )
        .properties(
            title=f"The 30 countries with the most ORCID records, {version.value}",
            width="container",
        )
    )
    return


@app.cell
def _(alt, by_country, pl):
    # Records per continent in every version, to compare them.
    by_continent = by_country.group_by("version", "continent").agg(
        pl.col("records").sum()
    )
    (
        alt.Chart(by_continent)
        .mark_bar()
        .encode(
            x=alt.X("version:N", title=None),
            y=alt.Y("records:Q", stack=True),
            color=alt.Color("continent:N", title=None),
            tooltip=["version", "continent", "records"],
        )
        .properties(
            title="ORCID records with a country, by continent", width="container"
        )
    )
    return


if __name__ == "__main__":
    app.run()

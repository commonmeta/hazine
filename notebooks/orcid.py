import marimo

__generated_with = "0.26.0"
app = marimo.App(width="full")


@app.cell(hide_code=True)
def _():
    import altair as alt
    import marimo as mo
    import polars as pl

    from lake import connect

    con = connect()
    return alt, con, mo, pl


@app.cell(hide_code=True)
def _(mo):
    mo.md(
        """
        # ORCID

        The ORCID records of each imported ORCID version, by the country of
        the first address in the record, with the country's name and
        population from GeoNames: in all, and per million inhabitants.
        Records without a country are left out.
        """
    )
    return


@app.cell(hide_code=True)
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


@app.cell(hide_code=True)
def _(con):
    # Each country's population and numeric ISO code (which the world map
    # uses), from GeoNames' countryInfo.txt as the newest GeoNames import
    # stored it: the lake's geonames.countries has neither. The file is in
    # the lake's bucket, which only the server can read, so the server reads
    # it (query() runs a query there as it is).
    _lake = con.sql("SELECT current_database()").fetchall()[0][0]
    _version, _url = con.sql(
        "SELECT version, list_filter(source_files, "
        "lambda f: f LIKE '%/countryInfo.txt')[1] FROM geonames.release"
    ).fetchall()[0]
    _names = [
        "iso",
        "iso3",
        "iso_numeric",
        "fips",
        "country",
        "capital",
        "area",
        "population",
        "continent",
        "tld",
        "currency_code",
        "currency_name",
        "phone",
        "postal_code_format",
        "postal_code_regex",
        "languages",
        "geonameid",
        "neighbours",
        "equivalent_fips_code",
        "trailing",
    ]
    _columns = "{" + ", ".join(f"'{n}': 'VARCHAR'" for n in _names) + "}"
    # Tab-separated, the header and notes in # lines.
    _read = (
        "SELECT iso, iso_numeric::INTEGER AS iso_numeric, "
        "population::BIGINT AS population "
        f"FROM read_csv('{_url}', delim = '\t', header = false, comment = '#', "
        f"quote = '', auto_detect = false, null_padding = true, columns = {_columns})"
    )
    population = con.sql(
        f"SELECT * FROM {_lake}.query('{_read.replace(chr(39), chr(39) * 2)}')"
    ).pl()
    population_version = _version
    return population, population_version


@app.cell(hide_code=True)
def _(mo, totals):
    versions = totals["version"].to_list()
    version = mo.ui.dropdown(versions, value=versions[-1], label="version")
    version
    return (version,)


@app.cell(hide_code=True)
def _(by_country, mo, pl, population, population_version, totals, version):
    one = by_country.filter(pl.col("version") == version.value)
    _total = totals.filter(pl.col("version") == version.value).row(0, named=True)
    countries = (
        one.join(population, left_on="country", right_on="iso", how="left")
        .with_columns(
            (100 * pl.col("records") / _total["with_country"])
            .round(2)
            .alias("percent"),
            pl.when(pl.col("population") > 0)
            .then((1e6 * pl.col("records") / pl.col("population")).round(1))
            .alias("per_million"),
        )
        .select(
            "country",
            "name",
            "continent",
            "records",
            "percent",
            "population",
            "per_million",
            "iso_numeric",
        )
    )
    mo.vstack(
        [
            mo.md(
                f"**{_total['with_country']:,}** of {_total['records']:,} records "
                f"({100 * _total['with_country'] / _total['records']:.1f}%) name a "
                f"country in {version.value}: {countries.height} countries. "
                f"Populations: GeoNames, as imported on {population_version}."
            ),
            mo.ui.table(
                countries.drop("iso_numeric"),
                selection=None,
                page_size=25,
                label=f"Records by country, {version.value}",
            ),
        ]
    )
    return (countries,)


@app.cell(hide_code=True)
def _(alt, countries, pl, version):
    # The world map, by records per million inhabitants, and bar charts of
    # records and of records per million.
    _world = alt.topo_feature(
        "https://cdn.jsdelivr.net/npm/vega-datasets@3.3.1/data/world-110m.json",
        "countries",
    )
    _continents = sorted(countries["continent"].unique().to_list())
    # Five classes, from a pale tint of ORCID's green (#A6CE39, the middle
    # one) to a darker shade, so that the most and the fewest records stand
    # apart.
    _greens = [
        "#F1F8E1",
        "#CCE38D",
        "#A6CE39",
        "#78982C",
        "#4A6118",
    ]
    _tooltip = [
        alt.Tooltip("name:N"),
        alt.Tooltip("records:Q", format=","),
        alt.Tooltip("population:Q", format=","),
        alt.Tooltip("per_million:Q", title="per million", format=",.1f"),
    ]

    def world_map(field: str, label: str) -> alt.LayerChart:
        # A classed choropleth: quantile classes, each with about as many
        # countries. The map identifies countries by their numeric ISO code.
        # (It lacks the smallest countries, and Kosovo has no code.)
        outline = alt.Chart(_world).mark_geoshape(fill="#e5e7eb", stroke="white")
        shaded = (
            alt.Chart(_world)
            .mark_geoshape(stroke="white", strokeWidth=0.5)
            .transform_lookup(
                lookup="id",
                from_=alt.LookupData(
                    countries.drop_nulls("iso_numeric").filter(pl.col(field) > 0),
                    "iso_numeric",
                    ["name", "records", "per_million", "population"],
                ),
            )
            .transform_filter(f"isValid(datum.{field})")
            .encode(
                color=alt.Color(
                    f"{field}:Q",
                    scale=alt.Scale(type="quantile", range=_greens),
                    legend=alt.Legend(format=",.0f"),
                    title=label,
                ),
                tooltip=_tooltip,
            )
        )
        return (
            (outline + shaded)
            .project("naturalEarth1")
            .properties(
                title=f"ORCID records by country, {label}, {version.value} "
                "(5 classes of about as many countries each; grey: none)",
                width="container",
                height=520,
            )
        )

    def top_countries(rows, field: str, label: str, title: str) -> alt.Chart:
        return (
            alt.Chart(rows)
            .mark_bar()
            .encode(
                x=alt.X(f"{field}:Q", title=label),
                y=alt.Y("name:N", sort="-x", title=None),
                # Every continent, so each keeps its color in both charts.
                color=alt.Color(
                    "continent:N",
                    scale=alt.Scale(domain=_continents),
                    title=None,
                ),
                tooltip=_tooltip,
            )
            .properties(title=f"{title}, {version.value}", width="container")
        )

    return top_countries, world_map


@app.cell(hide_code=True)
def _(world_map):
    world_map("per_million", "per million inhabitants")
    return


@app.cell(hide_code=True)
def _(countries, top_countries):
    top_countries(
        countries.head(30),
        "records",
        "records",
        "The 30 countries with the most ORCID records",
    )
    return


@app.cell(hide_code=True)
def _(countries, pl, top_countries):
    # Of countries with at least a million inhabitants: small ones would lead
    # with a handful of records.
    top_countries(
        countries.filter(pl.col("population") >= 1_000_000)
        .sort("per_million", descending=True)
        .head(30),
        "per_million",
        "records per million inhabitants",
        "The 30 countries with the most ORCID records per million inhabitants "
        "(of those with at least a million)",
    )
    return


@app.cell(hide_code=True)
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

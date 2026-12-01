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
        # ROR

        The organizations of every imported ROR version, by type. An
        organization can have several types, so the types add up to more
        than the organizations.
        """
    )
    return


@app.cell(hide_code=True)
def _(con, mo):
    by_type = mo.sql(
        """
        SELECT version, release_date, t.type, count(*) AS organizations
        FROM ror.history, unnest(types) AS t(type)
        GROUP BY ALL
        ORDER BY release_date, type
        """,
        engine=con,
    )
    return (by_type,)


@app.cell(hide_code=True)
def _(con):
    # The organizations of each version (fewer than the types add up to).
    totals = con.sql(
        "SELECT version, count(*) AS organizations FROM ror.history GROUP BY ALL"
    ).pl()
    return (totals,)


@app.cell(hide_code=True)
def _(alt, by_type, mo, pl):
    # One area chart per type, in ROR's green (from its logo), fading to
    # white towards the axis; each with its own y scale, so that the growth
    # of the small types shows too. The types by their size, largest first.
    # (Separate charts in a grid rather than a faceted one, which can't take
    # the page's width.)
    _gradient = alt.Gradient(
        gradient="linear",
        stops=[
            alt.GradientStop(color="white", offset=0),
            alt.GradientStop(color="#53BAA1", offset=1),
        ],
        x1=1,
        x2=1,
        y1=1,
        y2=0,
    )
    _types = (
        by_type.group_by("type")
        .agg(pl.col("organizations").max())
        .sort("organizations", descending=True)["type"]
        .to_list()
    )
    _charts = [
        alt.Chart(by_type.filter(pl.col("type") == _type))
        .mark_area(line={"color": "#53BAA1"}, color=_gradient)
        .encode(
            x=alt.X("release_date:T", title=None),
            y=alt.Y("organizations:Q", title=None),
            tooltip=[
                "version",
                "type",
                alt.Tooltip("organizations:Q", format=","),
            ],
        )
        .properties(title=_type, width="container", height=160)
        for _type in _types
    ]
    mo.vstack(
        [
            mo.md("**ROR organizations by type over time**"),
            *(
                mo.hstack(_charts[i : i + 3], widths="equal", gap=1)
                for i in range(0, len(_charts), 3)
            ),
        ]
    )
    return


@app.cell(hide_code=True)
def _(by_type, mo):
    versions = (
        by_type.select("version", "release_date")
        .unique()
        .sort("release_date")["version"]
        .to_list()
    )
    version = mo.ui.dropdown(versions, value=versions[-1], label="version")
    version
    return (version,)


@app.cell(hide_code=True)
def _(alt, by_type, pl, totals, version):
    one = by_type.filter(pl.col("version") == version.value)
    # The organizations of the version, for the middle: fewer than the types
    # add up to, as an organization can have several.
    _total = totals.filter(pl.col("version") == version.value)["organizations"][0]
    _types = one.sort("organizations", descending=True)["type"].to_list()
    _donut = (
        alt.Chart(one)
        .mark_arc(innerRadius=110, outerRadius=170, stroke="white")
        .encode(
            theta=alt.Theta("organizations:Q", stack=True),
            color=alt.Color("type:N", sort=_types, title=None),
            # The largest type first, clockwise from the top.
            order=alt.Order("organizations:Q", sort="descending"),
            tooltip=["type", alt.Tooltip("organizations:Q", format=",")],
        )
    )
    # In ROR's green, which reads on light and dark backgrounds alike.
    _middle = (
        alt.Chart(
            pl.DataFrame(
                {
                    "text": [f"{_total:,}", "organizations"],
                    "dy": [-8, 18],
                    "size": [32, 13],
                }
            )
        )
        .mark_text(fontWeight="bold", color="#53BAA1")
        .encode(
            text="text:N",
            size=alt.Size("size:Q", scale=None, legend=None),
            yOffset=alt.YOffset("dy:Q", scale=None),
        )
    )
    in_version = (_donut + _middle).properties(
        title=f"ROR organizations by type ({version.value})", width="container", height=360
    )
    in_version
    return


@app.cell(hide_code=True)
def _(mo):
    mo.md(
        """
        ## Where in Germany

        The active organizations of the newest version with a location in
        Germany, by the cities of those locations (GeoNames, as ROR has them):
        the more organizations in a city, the larger its circle.
        """
    )
    return


@app.cell(hide_code=True)
def _(con, mo):
    by_city = mo.sql(
        """
        SELECT l.geonames_id,
               any_value(l.geonames_details.name) AS city,
               any_value(l.geonames_details.lat) AS lat,
               any_value(l.geonames_details.lng) AS lng,
               count(DISTINCT id) AS organizations
        FROM ror.organizations, unnest(locations) AS u(l)
        WHERE status = 'active'
          AND l.geonames_details.country_code = 'DE'
          AND l.geonames_details.lat IS NOT NULL
        GROUP BY l.geonames_id
        ORDER BY organizations DESC
        """,
        engine=con,
        output=False,
    )
    return (by_city,)


@app.cell(hide_code=True)
def _(alt, by_city):
    # Germany's outline (ISO 3166 numeric code 276) from a finer world map; the
    # projection fits the map to it and the cities.
    _germany = alt.topo_feature(
        "https://cdn.jsdelivr.net/npm/world-atlas@2.0.2/countries-50m.json",
        "countries",
    )
    _outline = (
        alt.Chart(_germany)
        .mark_geoshape(fill="#e5e7eb", stroke="white")
        .transform_filter("datum.id == '276'")
    )
    _cities = (
        alt.Chart(by_city)
        # ROR's green (from its logo).
        .mark_circle(color="#53BAA1", opacity=0.6)
        .encode(
            longitude="lng:Q",
            latitude="lat:Q",
            # By area, so that a city with four times the organizations has
            # a circle four times as large.
            size=alt.Size(
                "organizations:Q",
                scale=alt.Scale(type="sqrt", range=[4, 1500]),
                legend=alt.Legend(values=[1, 10, 100, 500]),
                title="organizations",
            ),
            # The smallest circles on top, so that the large ones don't hide
            # them.
            order=alt.Order("organizations:Q", sort="descending"),
            tooltip=["city:N", alt.Tooltip("organizations:Q", format=",")],
        )
    )
    # The names of the cities with at least 50 organizations, in ROR's dark
    # grey.
    _labels = (
        alt.Chart(by_city)
        .transform_filter("datum.organizations >= 50")
        .mark_text(align="left", dx=8, fontSize=11, color="#202826")
        .encode(
            longitude="lng:Q",
            latitude="lat:Q",
            text="city:N",
            tooltip=["city:N", alt.Tooltip("organizations:Q", format=",")],
        )
    )
    (
        (_outline + _cities + _labels)
        .project("mercator")
        .properties(
            title="Active ROR organizations in Germany by city "
            f"({by_city.height:,} cities)",
            width=560,
            height=720,
        )
    )
    return


if __name__ == "__main__":
    app.run()

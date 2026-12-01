import marimo

__generated_with = "0.26.0"
app = marimo.App(width="full")


@app.cell(hide_code=True)
def _():
    import altair as alt
    import marimo as mo

    from lake import connect

    con = connect()
    return alt, con, mo


@app.cell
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


@app.cell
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


@app.cell
def _(alt, by_type):
    over_time = (
        alt.Chart(by_type)
        .mark_line(point=True)
        .encode(
            x=alt.X("release_date:T", title="release"),
            y=alt.Y("organizations:Q", title="organizations"),
            color=alt.Color("type:N", sort="-y"),
            tooltip=["version", "type", "organizations"],
        )
        .properties(title="ROR organizations by type over time", width="container")
    )
    over_time
    return


@app.cell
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


@app.cell
def _(alt, by_type, version):
    one = by_type.filter(by_type["version"] == version.value)
    in_version = (
        alt.Chart(one)
        .mark_bar()
        .encode(
            x=alt.X("organizations:Q"),
            y=alt.Y("type:N", sort="-x", title=None),
            tooltip=["type", "organizations"],
        )
        .properties(title=f"ROR {version.value}", width="container")
    )
    in_version
    return


@app.cell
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


@app.cell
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


@app.cell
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


@app.cell
def _(mo):
    mo.md(
        """
        ## By country

        The same, for the organizations in one country: those with a location
        there (a few organizations have locations in several countries).
        """
    )
    return


@app.cell
def _(con, mo):
    # The countries of the newest version, by name.
    _countries = con.sql(
        """
        SELECT DISTINCT l.geonames_details.country_name AS name,
               l.geonames_details.country_code AS code
        FROM ror.organizations, unnest(locations) AS u(l)
        WHERE l.geonames_details.country_code IS NOT NULL
        ORDER BY name
        """
    ).fetchall()
    country = mo.ui.dropdown(
        dict(_countries), value="Germany", label="country", searchable=True
    )
    country
    return (country,)


@app.cell
def _(con, country, mo):
    _code = country.value
    if not (len(_code) == 2 and _code.isalpha()):
        raise ValueError(f"not a country code: {_code!r}")
    by_type_in_country = mo.sql(
        f"""
        SELECT version, release_date, t.type, count(*) AS organizations
        FROM ror.history, unnest(types) AS t(type)
        WHERE list_contains(
            list_transform(locations, lambda l: l.geonames_details.country_code),
            '{_code}'
        )
        GROUP BY ALL
        ORDER BY release_date, type
        """,
        engine=con,
    )
    return (by_type_in_country,)


@app.cell
def _(alt, by_type_in_country, country):
    (
        alt.Chart(by_type_in_country)
        .mark_line(point=True)
        .encode(
            x=alt.X("release_date:T", title="release"),
            y=alt.Y("organizations:Q", title="organizations"),
            color=alt.Color("type:N", sort="-y"),
            tooltip=["version", "type", "organizations"],
        )
        .properties(
            title=f"ROR organizations in {country.selected_key} by type over time",
            width="container",
        )
    )
    return


if __name__ == "__main__":
    app.run()

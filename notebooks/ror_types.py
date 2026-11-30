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
        # ROR organizations by type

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

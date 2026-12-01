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
        # Retraction Watch

        The notices in the newest Retraction Watch version: retractions,
        corrections, expressions of concern and reinstatements, by the year
        of the notice.
        """
    )
    return


@app.cell(hide_code=True)
def _(mo):
    since = mo.ui.slider(1980, 2026, value=2000, label="since")
    since
    return (since,)


@app.cell(hide_code=True)
def _(con, mo, pl, since):
    per_year = mo.sql(
        f"""
        SELECT year(retraction_date)::VARCHAR AS year, nature, count(*) AS notices
        FROM retractionwatch.notices
        WHERE year(retraction_date) BETWEEN {since.value} AND year(current_date)
        GROUP BY ALL
        ORDER BY year
        """,
        engine=con,
        output=False,
    )
    # The chart below has them by year; this table, the totals since then.
    mo.ui.table(
        per_year.group_by("nature")
        .agg(pl.col("notices").sum())
        .sort("notices", descending=True),
        selection=None,
        label=f"Notices since {since.value}",
    )
    return (per_year,)


@app.cell(hide_code=True)
def _(alt, per_year):
    (
        alt.Chart(per_year)
        .mark_bar()
        .encode(
            # Every other year labelled (the even ones), upright.
            x=alt.X(
                "year:O",
                title=None,
                axis=alt.Axis(
                    labelAngle=0,
                    labelExpr="toNumber(datum.value) % 2 == 0 ? datum.value : ''",
                ),
            ),
            y=alt.Y("notices:Q", stack=True, title=None),
            # The legend inside the chart, top left, where the early years'
            # bars leave room.
            color=alt.Color(
                "nature:N",
                title=None,
                legend=alt.Legend(
                    orient="top-left", fillColor="white", padding=6, cornerRadius=4
                ),
            ),
            tooltip=["year", "nature", "notices"],
        )
        .properties(title="Retraction Watch notices per year", width="container")
    )
    return


@app.cell(hide_code=True)
def _(mo):
    mo.md(
        """
        ## Retractions by publisher

        Which publishers the retractions of one year come from. Retraction
        Watch names imprints separately ("Springer - Nature Publishing
        Group"); the switch groups them by the publisher before the " - ".
        Hindawi, which Wiley bought in 2021, is listed under its own name.
        """
    )
    return


@app.cell(hide_code=True)
def _(mo, per_year, pl):
    # The years with retractions, the one with the most first picked. (Years
    # are text, so that tables don't show them as 2.023.)
    retraction_years = per_year.filter(pl.col("nature") == "Retraction").sort(
        "notices", descending=True
    )
    peak = str(retraction_years["year"][0])
    year = mo.ui.dropdown(
        sorted(str(y) for y in retraction_years["year"]), value=peak, label="year"
    )
    parents = mo.ui.switch(label="group imprints by publisher")
    mo.hstack([year, parents], justify="start", gap=2)
    return parents, year


@app.cell(hide_code=True)
def _(con, mo, parents, year):
    # The publisher as charted: with its imprints, or grouped.
    publisher = "coalesce({}, 'unknown')".format(
        "split_part(publisher, ' - ', 1)" if parents.value else "publisher"
    )
    by_publisher = mo.sql(
        f"""
        SELECT {publisher} AS publisher,
               count(*) AS retractions,
               round(100 * count(*) / sum(count(*)) OVER (), 1) AS percent
        FROM retractionwatch.notices
        WHERE nature = 'Retraction' AND year(retraction_date) = {int(year.value)}
        GROUP BY ALL
        ORDER BY retractions DESC
        """,
        engine=con,
    )
    return by_publisher, publisher


@app.cell(hide_code=True)
def _(alt, by_publisher, mo, year):
    _top = by_publisher.head(15)
    _total = by_publisher["retractions"].sum()
    _chart = (
        alt.Chart(_top)
        .mark_bar()
        .encode(
            x=alt.X("retractions:Q"),
            y=alt.Y("publisher:N", sort="-x", title=None),
            tooltip=["publisher", "retractions", "percent"],
        )
        .properties(
            title=f"Retractions in {year.value}: the top 15 of "
            f"{by_publisher.height} publishers",
            width="container",
        )
    )
    mo.vstack(
        [
            mo.md(
                f"**{_total:,}** retractions in {year.value}; "
                f"**{by_publisher['publisher'][0]}** alone has "
                f"{by_publisher['percent'][0]}%."
            ),
            _chart,
        ]
    )
    return


@app.cell(hide_code=True)
def _(con, mo):
    reasons = mo.sql(
        """
        SELECT reason, count(*) AS notices
        FROM retractionwatch.notices, unnest(reasons) AS r(reason)
        WHERE nature = 'Retraction'
        GROUP BY ALL
        ORDER BY notices DESC
        LIMIT 15
        """,
        engine=con,
    )
    return (reasons,)


@app.cell(hide_code=True)
def _(alt, reasons):
    (
        alt.Chart(reasons)
        .mark_bar()
        .encode(
            x=alt.X("notices:Q"),
            y=alt.Y("reason:N", sort="-x", title=None),
            tooltip=["reason", "notices"],
        )
        .properties(title="The most common reasons for a retraction", width="container")
    )
    return


@app.cell(hide_code=True)
def _(mo, year):
    mo.md(
        f"""
        ### Why they were retracted in {year.value}

        A retraction usually gives several reasons, so each bar is the share
        of retractions that cite the reason: those of the year's largest
        publisher, and those of all others.
        """
    )
    return


@app.cell(hide_code=True)
def _(by_publisher, con, mo, publisher, year):
    largest = by_publisher["publisher"][0]
    _name = largest.replace("'", "''")
    year_reasons = mo.sql(
        f"""
        WITH retractions AS (
            SELECT reasons,
                   CASE WHEN {publisher} = '{_name}' THEN '{_name}'
                        ELSE 'other publishers' END AS publishers
            FROM retractionwatch.notices
            WHERE nature = 'Retraction' AND year(retraction_date) = {int(year.value)}
        ),
        sizes AS (SELECT publishers, count(*) AS size FROM retractions GROUP BY ALL)
        SELECT reason, publishers, count(*) AS retractions,
               round(100 * count(*) / any_value(size), 1) AS percent
        FROM (SELECT publishers, unnest(reasons) AS reason FROM retractions)
        JOIN sizes USING (publishers)
        GROUP BY ALL
        """,
        engine=con,
    )
    return largest, year_reasons


@app.cell(hide_code=True)
def _(alt, largest, pl, year, year_reasons):
    # The 15 reasons cited most often that year, by either group.
    _top = (
        year_reasons.group_by("reason")
        .agg(pl.col("retractions").sum())
        .sort("retractions", descending=True)
        .head(15)["reason"]
        .to_list()
    )
    (
        alt.Chart(year_reasons.filter(pl.col("reason").is_in(_top)))
        .mark_bar()
        .encode(
            x=alt.X("percent:Q", title="% of the group's retractions citing it"),
            y=alt.Y("reason:N", sort=_top, title=None),
            yOffset=alt.YOffset("publishers:N", sort=[largest, "other publishers"]),
            color=alt.Color(
                "publishers:N", sort=[largest, "other publishers"], title=None
            ),
            tooltip=["reason", "publishers", "retractions", "percent"],
        )
        .properties(
            title=f"Reasons for the retractions of {year.value}", width="container"
        )
    )
    return


@app.cell(hide_code=True)
def _(mo):
    mo.md(
        """
        ## In PubMed Central

        Notices about articles in PubMed Central, matched by the DOI of the
        original paper (both tables are sorted by DOI). Needs PubMed's ids
        imported (`hazine pubmed import`).
        """
    )
    return


@app.cell(hide_code=True)
def _(con, mo):
    _in_pmc = mo.sql(
        """
        SELECT n.nature,
               count(*) AS notices,
               count(a.pmcid) AS in_pmc,
               round(100 * count(a.pmcid) / count(*), 1) AS percent_in_pmc
        FROM retractionwatch.notices AS n
        LEFT JOIN pubmed.articles AS a ON a.doi = n.original_paper_doi
        WHERE n.original_paper_doi IS NOT NULL
        GROUP BY ALL
        ORDER BY notices DESC
        """,
        engine=con,
    )
    return


if __name__ == "__main__":
    app.run()

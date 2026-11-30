import marimo

__generated_with = "0.26.0"
app = marimo.App(width="medium")


@app.cell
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
        # Retraction Watch

        The notices in the newest Retraction Watch version: retractions,
        corrections, expressions of concern and reinstatements, by the year
        of the notice.
        """
    )
    return


@app.cell
def _(mo):
    since = mo.ui.slider(1980, 2026, value=2000, label="since")
    since
    return (since,)


@app.cell
def _(con, mo, since):
    per_year = mo.sql(
        f"""
        SELECT year(retraction_date) AS year, nature, count(*) AS notices
        FROM retractionwatch.notices
        WHERE year(retraction_date) BETWEEN {since.value} AND year(current_date)
        GROUP BY ALL
        ORDER BY year
        """,
        engine=con,
    )
    return (per_year,)


@app.cell
def _(alt, per_year):
    (
        alt.Chart(per_year)
        .mark_bar()
        .encode(
            x=alt.X("year:O", title=None),
            y=alt.Y("notices:Q", stack=True),
            color=alt.Color("nature:N", title=None),
            tooltip=["year", "nature", "notices"],
        )
        .properties(title="Notices per year", width=640)
    )
    return


@app.cell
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


@app.cell
def _(alt, reasons):
    (
        alt.Chart(reasons)
        .mark_bar()
        .encode(
            x=alt.X("notices:Q"),
            y=alt.Y("reason:N", sort="-x", title=None),
            tooltip=["reason", "notices"],
        )
        .properties(title="The most common reasons for a retraction", width=640)
    )
    return


@app.cell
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


@app.cell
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

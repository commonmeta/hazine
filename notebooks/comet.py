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
        # COMET

        The changes COMET (Collaborative Metadata) proposes to DataCite
        records, in the newest imported version: author affiliations with
        their ROR ids, links from preprints to their published versions, and
        better resource types.
        """
    )
    return


@app.cell(hide_code=True)
def _(con, mo):
    release = mo.sql(
        "SELECT version, commit_date, records FROM comet.release",
        engine=con,
        output=False,
    ).row(0, named=True)
    # One row per change to one field of a record: a record can have several.
    kinds = mo.sql(
        """
        SELECT kind, field, action, count(*) AS changes,
               count(DISTINCT doi) AS records
        FROM comet.enrichments
        GROUP BY ALL
        ORDER BY changes DESC
        """,
        engine=con,
        output=False,
    )
    mo.vstack(
        [
            mo.md(
                f"**{release['records']:,}** changes in version "
                f"`{release['version']}` (the dataset's commit of "
                f"{release['commit_date']})."
            ),
            mo.ui.table(kinds, selection=None, label="Changes by kind"),
        ]
    )
    return


@app.cell(hide_code=True)
def _(mo):
    mo.md(
        """
        ## Author affiliations

        COMET adds affiliations to the authors of arXiv preprints (DOI prefix
        10.48550), most with the organization's ROR id, some with only its
        name as the paper gives it.
        """
    )
    return


@app.cell(hide_code=True)
def _(con, mo):
    # Every affiliation of the enriched authors, with its ROR id if any; on
    # the server, which returns only the counts.
    _affiliations = """
        SELECT unnest(from_json(enriched_value->'$.affiliation', '["JSON"]'))
                   ->>'$.affiliationIdentifier' AS ror
        FROM comet.enrichments
        WHERE kind = 'author_affiliations'
    """
    affiliation_totals = mo.sql(
        f"""
        SELECT count(*) AS affiliations, count(ror) AS with_ror,
               count(DISTINCT ror) AS organizations
        FROM ({_affiliations})
        """,
        engine=con,
        output=False,
    ).row(0, named=True)
    by_organization = mo.sql(
        f"""
        SELECT a.ror, coalesce(o.name, a.ror) AS name,
               coalesce(o.locations[1].geonames_details.country_name, 'unknown')
                   AS country,
               a.affiliations
        FROM (SELECT ror, count(*) AS affiliations FROM ({_affiliations})
              WHERE ror IS NOT NULL GROUP BY ALL) AS a
        LEFT JOIN ror.organizations AS o ON o.id = a.ror
        ORDER BY affiliations DESC
        """,
        engine=con,
        output=False,
    )
    return affiliation_totals, by_organization


@app.cell(hide_code=True)
def _(affiliation_totals, by_organization, mo, pl):
    by_country = (
        by_organization.group_by("country")
        .agg(
            pl.col("affiliations").sum(),
            pl.len().alias("organizations"),
        )
        .sort("affiliations", descending=True)
    )
    _t = affiliation_totals
    mo.md(
        f"**{_t['affiliations']:,}** affiliations, "
        f"{_t['with_ror']:,} ({100 * _t['with_ror'] / _t['affiliations']:.1f}%) "
        f"with a ROR id, of {_t['organizations']:,} organizations in "
        f"{by_country.height} countries."
    )
    return (by_country,)


@app.cell(hide_code=True)
def _(alt, by_organization):
    (
        alt.Chart(by_organization.head(25))
        .mark_bar()
        .encode(
            x=alt.X("affiliations:Q", title="Affiliations"),
            y=alt.Y("name:N", sort="-x", title=None),
            tooltip=[
                "name",
                "country",
                alt.Tooltip("affiliations:Q", format=","),
            ],
        )
        .properties(title="The 25 organizations named most often", width="container")
    )
    return


@app.cell(hide_code=True)
def _(alt, by_country):
    (
        alt.Chart(by_country.head(25))
        .mark_bar()
        .encode(
            x=alt.X("affiliations:Q", title="Affiliations"),
            y=alt.Y("country:N", sort="-x", title=None),
            tooltip=[
                "country",
                alt.Tooltip("affiliations:Q", format=","),
                alt.Tooltip("organizations:Q", format=","),
            ],
        )
        .properties(
            title="The 25 countries of the organizations named most often",
            width="container",
        )
    )
    return


@app.cell(hide_code=True)
def _(mo):
    mo.md(
        """
        ## Preprints and their published versions

        For arXiv preprints, COMET adds the DOI of the published version
        (`IsVersionOf`). Its DOI prefix names the publisher: 10.1109 is IEEE,
        10.1007 Springer, 10.1016 Elsevier.
        """
    )
    return


@app.cell(hide_code=True)
def _(alt, con, mo):
    # The prefixes with regexp_extract: through Quack, split_part(..., '/', 1)
    # breaks the connection after some 100 seconds (DuckDB 2.0.1).
    by_prefix = mo.sql(
        r"""
        SELECT regexp_extract(enriched_value->>'$.relatedIdentifier',
                              '^([^/]+)/', 1) AS prefix,
               count(*) AS preprints
        FROM comet.enrichments
        WHERE kind = 'preprint_matching'
        GROUP BY ALL
        ORDER BY preprints DESC
        """,
        engine=con,
        output=False,
    )
    _total = by_prefix["preprints"].sum()
    mo.vstack(
        [
            mo.md(
                f"**{_total:,}** preprints matched to a published version, "
                f"under {by_prefix.height:,} DOI prefixes."
            ),
            alt.Chart(by_prefix.head(20))
            .mark_bar()
            .encode(
                x=alt.X("preprints:Q", title="Preprints"),
                y=alt.Y("prefix:N", sort="-x", title="DOI prefix"),
                tooltip=["prefix", alt.Tooltip("preprints:Q", format=",")],
            )
            .properties(
                title="Published versions by DOI prefix: the 20 most common",
                width="container",
            ),
        ]
    )
    return


@app.cell(hide_code=True)
def _(mo):
    mo.md(
        """
        ## Resource types

        COMET reclassifies records filed under the general types Text or
        Other: as a journal article, a book, a dissertation and so on.
        """
    )
    return


@app.cell(hide_code=True)
def _(con, mo):
    reclassified = mo.sql(
        """
        SELECT original_value->>'$.resourceTypeGeneral' AS was,
               enriched_value->>'$.resourceTypeGeneral' AS now,
               count(*) AS records
        FROM comet.enrichments
        WHERE kind = 'resource_type'
        GROUP BY ALL
        ORDER BY records DESC
        """,
        engine=con,
        output=False,
    )
    # The repositories they come from, by DOI prefix, and the new types.
    by_repository = mo.sql(
        """
        SELECT regexp_extract(doi, '^([^/]+)/', 1) AS prefix,
               enriched_value->>'$.resourceTypeGeneral' AS now,
               count(*) AS records
        FROM comet.enrichments
        WHERE kind = 'resource_type'
        GROUP BY ALL
        """,
        engine=con,
        output=False,
    )
    return by_repository, reclassified


@app.cell(hide_code=True)
def _(alt, reclassified):
    (
        alt.Chart(reclassified)
        .mark_rect()
        .encode(
            x=alt.X("now:N", sort="-color", title="New type"),
            y=alt.Y("was:N", title="Type before"),
            color=alt.Color("records:Q", scale=alt.Scale(type="log"), title="Records"),
            tooltip=["was", "now", alt.Tooltip("records:Q", format=",")],
        )
        .properties(
            title="Resource types before and after (log scale)", width="container"
        )
    )
    return


@app.cell(hide_code=True)
def _(alt, by_repository, pl):
    _top = (
        by_repository.group_by("prefix")
        .agg(pl.col("records").sum())
        .sort("records", descending=True)
        .head(15)["prefix"]
        .to_list()
    )
    (
        alt.Chart(by_repository.filter(pl.col("prefix").is_in(_top)))
        .mark_bar()
        .encode(
            x=alt.X("records:Q", stack=True, title="Records"),
            y=alt.Y("prefix:N", sort=_top, title="DOI prefix"),
            color=alt.Color("now:N", title="New type"),
            tooltip=["prefix", "now", alt.Tooltip("records:Q", format=",")],
        )
        .properties(
            title="Reclassified records by DOI prefix: the 15 with the most",
            width="container",
        )
    )
    return


if __name__ == "__main__":
    app.run()

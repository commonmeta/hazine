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
        # OpenAlex

        The newest OpenAlex release in the lake: its tables, and its works by
        where their DOIs come from and by type.
        """
    )
    return


@app.cell(hide_code=True)
def _(con, mo):
    # The tables of the release, as the import recorded them: OpenAlex's
    # entities, with their records, Parquet files and size.
    ((version,),) = con.sql("SELECT version FROM openalex.release").fetchall()
    tables = mo.sql(
        """
        SELECT e.table_name, e.records, e.files,
               round(e.bytes / 1e9, 1) AS gigabytes
        FROM openalex.release, unnest(entities) AS u(e)
        ORDER BY e.records DESC
        """,
        engine=con,
        output=False,
    )
    mo.vstack(
        [
            mo.md(
                f"OpenAlex **{version}**: {tables.height} tables, "
                f"{tables['records'].sum():,} records in "
                f"{tables['gigabytes'].sum():,.0f} GB of Parquet."
            ),
            mo.ui.table(
                tables,
                selection=None,
                page_size=30,
                label="Records by table",
            ),
        ]
    )
    return (version,)


@app.cell(hide_code=True)
def _(mo):
    mo.md(
        """
        ## Works

        Where a work's DOI comes from, by the sources OpenAlex has indexed it
        in (`indexed_in`): Crossref, else DataCite, else a DOI from elsewhere
        (e.g. mEDRA or JaLC), else none. And the works by their type.
        """
    )
    return


@app.cell(hide_code=True)
def _(con, mo):
    # One scan of the works (their DOI, sources and type), for both charts.
    works = mo.sql(
        """
        SELECT type,
               CASE WHEN list_contains(indexed_in, 'crossref') THEN 'Crossref'
                    WHEN list_contains(indexed_in, 'datacite') THEN 'DataCite'
                    WHEN doi IS NOT NULL THEN 'other DOI'
                    ELSE 'no DOI' END AS doi,
               count(*) AS works
        FROM openalex.works
        GROUP BY ALL
        """,
        engine=con,
        output=False,
    )
    return (works,)


@app.cell(hide_code=True)
def _(alt, pl):
    # Altair's default colors, and grey for the rest (no DOI, other types).
    palette = [
        "#4C78A8",
        "#F58518",
        "#E45756",
        "#72B7B2",
        "#54A24B",
        "#EECA3B",
        "#B279A2",
        "#FF9DA6",
        "#9D755D",
    ]

    def donut(
        rows: pl.DataFrame,
        field: str,
        title: str,
        total: int,
        label: str,
        rest: str,
        transparent_rest: bool = False,
        order: list[str] | None = None,
        small: bool = False,
    ) -> alt.LayerChart:
        # Shares of the total, largest first clockwise from the top and the
        # rest last (left unfilled, only its outline, with transparent_rest),
        # with the total in the middle (in ROR's green, as in the ROR
        # notebook, which reads on light and dark backgrounds alike). With
        # order, in that order and with those colors, whatever the sizes (so
        # that small multiples match); small: one of them, without legend
        # and shares, the label (e.g. the type) under the total.
        if order is None:
            rows = rows.sort(pl.col(field) == rest, -pl.col("works"))
            names = rows[field].to_list()
        else:
            names = order
            rows = (
                pl.DataFrame({field: order})
                .join(rows, on=field, how="left")
                .with_columns(pl.col("works").fill_null(0))
            )
        rows = rows.with_columns(
            (pl.col("works") / total).alias("share"),
            pl.int_range(pl.len()).alias("rank"),
        )
        colors = [
            "#BAB0AC" if name == rest else palette[i % len(palette)]
            for i, name in enumerate(names)
        ]
        # With transparent_rest, the rest is left unfilled, with a grey
        # outline: on the arcs and in the legend.
        hollow = alt.datum[field] == rest if transparent_rest else alt.datum.rank < 0
        fill = alt.Color(
            f"{field}:N", scale=alt.Scale(domain=names, range=colors), legend=None
        )
        fill_opacity = alt.condition(hollow, alt.value(0), alt.value(1))
        stroke = alt.condition(hollow, alt.value("#BAB0AC"), alt.value("white"))
        stroke_width = alt.condition(hollow, alt.value(1.5), alt.value(1))
        arcs = (
            alt.Chart(rows)
            .mark_arc(
                innerRadius=45 if small else 110, outerRadius=75 if small else 170
            )
            .encode(
                theta=alt.Theta("works:Q", stack=True),
                color=fill,
                fillOpacity=fill_opacity,
                stroke=stroke,
                strokeWidth=stroke_width,
                order=alt.Order("rank:Q"),
                tooltip=[
                    f"{field}:N",
                    alt.Tooltip("works:Q", format=","),
                    alt.Tooltip("share:Q", format=".1%"),
                ],
            )
        )
        # The legend, drawn as its own layer (Vega-Lite's can't leave one
        # symbol unfilled): a circle and a name per row, top right.
        rows_y = alt.Y(
            "rank:O",
            axis=None,
            scale=alt.Scale(type="point", range=[10, 10 + 18 * (len(names) - 1)]),
        )
        legend_symbols = (
            alt.Chart(rows)
            .mark_point(
                shape="circle",
                size=100,
                filled=True,
                opacity=1,
                x=alt.expr("width - 120"),
            )
            .encode(
                y=rows_y,
                color=fill,
                fillOpacity=fill_opacity,
                stroke=alt.condition(
                    hollow, alt.value("#BAB0AC"), alt.value("transparent")
                ),
                strokeWidth=stroke_width,
            )
        )
        legend_names = (
            alt.Chart(rows)
            .mark_text(align="left", dx=12, fontSize=11, x=alt.expr("width - 120"))
            .encode(y=rows_y, text=f"{field}:N", color=alt.value("#8A8A8A"))
        )
        # The share beside the arcs of at least 3%, in a grey that reads on
        # light and dark backgrounds.
        shares = (
            alt.Chart(rows)
            .transform_filter("datum.share >= 0.03")
            .mark_text(radius=200, fontSize=12, color="#8A8A8A")
            .encode(
                theta=alt.Theta("works:Q", stack=True),
                order=alt.Order("rank:Q"),
                text=alt.Text("share:Q", format=".0%"),
            )
        )
        middle = (
            alt.Chart(
                pl.DataFrame(
                    {
                        "text": [f"{total:,}", label],
                        "dy": [-5, 11] if small else [-8, 18],
                        "size": [13, 10] if small else [28, 13],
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
        if small:
            return (arcs + middle).properties(
                title=alt.TitleParams(title, fontSize=12),
                width="container",
                height=170,
            )
        return (arcs + shares + middle + legend_symbols + legend_names).properties(
            title=title,
            width="container",
            height=440,
            # No frame (the legend's layer has a y scale, which draws one).
            view=alt.ViewBackground(stroke=None),
        )

    return donut, palette


@app.cell(hide_code=True)
def _(pl, works):
    # The works by type, the types with less than 1% of them together, as
    # "other types".
    _total = int(works["works"].sum())
    _shares = works.group_by("type").agg(
        (pl.col("works").sum() / _total >= 0.01).alias("large")
    )
    typed = (
        works.join(_shares, on="type", how="left", nulls_equal=True)
        .with_columns(
            pl.when(pl.col("large"))
            .then(pl.col("type").fill_null("none"))
            .otherwise(pl.lit("other types"))
            .alias("type")
        )
        .group_by("type", "doi")
        .agg(pl.col("works").sum())
    )
    return (typed,)


@app.cell(hide_code=True)
def _(mo, version):
    mo.md(
        f"""
        ### By DOI registration agency and content type

        Where the DOIs of the works of OpenAlex {version} come from: of all
        works, then of each type.
        """
    )
    return


@app.cell(hide_code=True)
def _(donut, mo, palette, pl, typed):
    # The agencies in one order, with the same colors in every chart.
    agencies = ["Crossref", "DataCite", "other DOI", "no DOI"]
    # One small donut per type, after one of all types, largest first and
    # "other types" last, four to a row, in the agencies' colors above.
    _sizes = (
        typed.group_by("type")
        .agg(pl.col("works").sum())
        .sort(pl.col("type") == "other types", -pl.col("works"))
    )
    _charts = [
        donut(
            typed.filter(pl.col("type") == _type).select("doi", "works"),
            "doi",
            _type,
            _works,
            "works",
            "no DOI",
            transparent_rest=True,
            order=agencies,
            small=True,
        )
        for _type, _works in _sizes.iter_rows()
    ]
    # First, all types together.
    _charts.insert(
        0,
        donut(
            typed.group_by("doi").agg(pl.col("works").sum()),
            "doi",
            "all types",
            int(typed["works"].sum()),
            "works",
            "no DOI",
            transparent_rest=True,
            order=agencies,
            small=True,
        ),
    )
    # (The last row filled up with empty cells, so that its charts keep the
    # width of the others.)
    _cells = _charts + [mo.md("")] * (-len(_charts) % 4)
    # Their legend, as the charts' own (no DOI hollow, with a grey outline).
    _dot = (
        '<span style="display:inline-flex;align-items:center;gap:5px">'
        '<span style="width:11px;height:11px;border-radius:50%;'
        'box-sizing:border-box;{}"></span>{}</span>'
    )
    _legend = mo.Html(
        '<div style="display:flex;flex-wrap:wrap;gap:16px;font-size:0.85rem">'
        + "".join(
            _dot.format(
                "border:1.5px solid #BAB0AC"
                if agency == "no DOI"
                else f"background:{palette[i]}",
                agency,
            )
            for i, agency in enumerate(agencies)
        )
        + "</div>"
    )
    mo.vstack(
        [
            mo.md("**OpenAlex works by DOI registration agency**"),
            _legend,
            *(
                mo.hstack(_cells[i : i + 4], widths="equal", gap=1)
                for i in range(0, len(_cells), 4)
            ),
        ]
    )
    return


@app.cell(hide_code=True)
def _(alt, palette, pl, typed, version):
    # A polar bar chart: one wedge of the same angle per type, largest first
    # clockwise from the top and "other types" last; its length shows the
    # works, on a square-root scale, so that its area (which grows with the
    # square of its length) does.
    by_type = (
        typed.group_by("type")
        .agg(pl.col("works").sum())
        .sort(pl.col("type") == "other types", -pl.col("works"))
        .with_columns(
            (pl.col("works") / pl.col("works").sum()).alias("share"),
            pl.int_range(pl.len()).alias("rank"),
        )
    )
    _names = by_type["type"].to_list()
    _colors = [
        "#BAB0AC" if name == "other types" else palette[i % len(palette)]
        for i, name in enumerate(_names)
    ]
    _base = alt.Chart(by_type).encode(
        theta=alt.Theta("type:N", sort=_names),
        radius=alt.Radius(
            # (Up to 190 pixels, to leave room for the names.)
            "works:Q",
            scale=alt.Scale(type="sqrt", zero=True, range=[20, 190]),
        ),
        order=alt.Order("rank:Q"),
    )
    _wedges = _base.mark_arc(stroke="white").encode(
        color=alt.Color(
            "type:N",
            scale=alt.Scale(domain=_names, range=_colors),
            # (The names are beside the wedges.)
            legend=None,
        ),
        tooltip=[
            "type",
            alt.Tooltip("works:Q", format=","),
            alt.Tooltip("share:Q", format=".1%"),
        ],
    )
    # Each type's name beyond its wedge, in a grey that reads on light and
    # dark backgrounds.
    _names_text = _base.mark_text(radiusOffset=18, fontSize=11, color="#8A8A8A").encode(
        text="type:N"
    )
    (_wedges + _names_text).properties(
        title=f"OpenAlex works by type ({version})",
        width="container",
        height=480,
    )
    return


@app.cell(hide_code=True)
def _(mo):
    mo.md(
        """
        ### By domain

        The works of each type by the domain of their primary topic (Life,
        Social, Physical or Health Sciences): one domain per work. Works
        without a topic are left out.
        """
    )
    return


@app.cell(hide_code=True)
def _(con, mo):
    # A second scan of the works: their type and their primary topic's
    # domain, a plain aggregate (the domains' names come with it).
    domains = mo.sql(
        """
        SELECT type,
               CAST(regexp_extract(primary_topic.domain.id, '(\\d+)$', 1)
                    AS INTEGER) AS domain_id,
               primary_topic.domain.display_name AS domain,
               count(*) AS works
        FROM openalex.works
        WHERE primary_topic.domain.id IS NOT NULL
        GROUP BY ALL
        """,
        engine=con,
        output=False,
    )
    return (domains,)


@app.cell(hide_code=True)
def _(alt, domains, palette, pl, version):
    # Every type, by its works with a topic, after all works together; each
    # domain's share of them.
    _types = domains.with_columns(pl.col("type").fill_null("none"))
    _all = (
        _types.group_by("domain_id", "domain")
        .agg(pl.col("works").sum())
        .with_columns(pl.lit("all works").alias("type"))
        .select(_types.columns)
    )
    by_domain = pl.concat([_all, _types]).with_columns(
        (pl.col("works") / pl.col("works").sum().over("type")).alias("share")
    )
    _order = ["all works"] + (
        _types.group_by("type")
        .agg(pl.col("works").sum())
        .sort("works", descending=True)["type"]
        .to_list()
    )
    # The domains in OpenAlex's order, each in one of the colors above.
    _domains = by_domain.select("domain_id", "domain").unique().sort("domain_id")
    _names = _domains["domain"].to_list()
    _colors = [palette[i] for i in range(len(_names))]
    # One bar per type, to 100%: its mix of domains, whatever its size, the
    # segments in the domains' order.
    (
        alt.Chart(by_domain)
        .mark_bar()
        .encode(
            x=alt.X(
                "works:Q",
                stack="normalize",
                axis=alt.Axis(format="%"),
                title="share of the type's works with a topic",
            ),
            y=alt.Y("type:N", sort=_order, title=None),
            color=alt.Color(
                "domain:N",
                scale=alt.Scale(domain=_names, range=_colors),
                title="domain",
            ),
            order=alt.Order("domain_id:Q"),
            tooltip=[
                "type",
                "domain",
                alt.Tooltip("works:Q", format=","),
                alt.Tooltip("share:Q", format=".1%"),
            ],
        )
        .properties(
            title=f"OpenAlex works by type and domain ({version})",
            width="container",
            height=30 * len(_order),
        )
    )
    return


if __name__ == "__main__":
    app.run()

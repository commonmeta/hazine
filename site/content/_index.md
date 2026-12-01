---
title: Commonmeta Notebooks
# The docs layout, for the notebooks' sidebar (the menu has no Notebooks).
type: docs
# The notebooks were listed at /notebooks/; keep its links working.
aliases: [/notebooks/]
# No breadcrumbs: the site is one level deep, so they only repeat the title.
breadcrumbs: false
cascade:
  - target:
      kind: page
    type: docs
    breadcrumbs: false
  # The sources notebook first in the sidebar, the others by title. (Here,
  # since the export rewrites the notebooks' pages.)
  - target:
      path: /sources
    weight: 1
---

Analyses of Open Research Information: ROR, ORCID, OpenAlex, Retraction
Watch and more, in the [hazine](/about/) data lake, as
[marimo](https://marimo.io) notebooks with DuckDB,
[Polars](https://pola.rs) and [Altair](https://altair-viz.github.io). Each
page is a snapshot: the notebook run once against the lake, with its tables
and charts (which stay interactive) but without the lake behind them. The
notebooks are in the
[hazine repository](https://github.com/commonmeta/hazine/tree/main/notebooks).
Pick one in the sidebar.

## Running and publishing

With access to a hazine server, from the root of a clone of the hazine
repository, open the notebooks with

```sh
hazine notebook <host>             # pick one in marimo
hazine notebook <host> ror         # or open one
```

and publish them here with

```sh
hazine notebook <host> --export    # all, into site/
git add site && git commit -m "docs: update the notebooks"
git push
```

The export writes each notebook's page to `site/static/notebooks/` and a
page for it to `site/content/`; a notebook whose cells fail keeps its old
pages. The site is built and published when `site/` changes on `main`.

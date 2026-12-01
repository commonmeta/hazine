# hazine notebooks

[marimo](https://marimo.io) notebooks for the data in a hazine lake, using
DuckDB, [Polars](https://pola.rs) and [Altair](https://altair-viz.github.io).
Start them on your own machine with

```sh
hazine notebook myserver             # pick a notebook in marimo
hazine notebook myserver ror         # open one
```

from the root of a clone of this repository, on a machine of the tailnet
(`myserver` is the server's name there; `--tunnel` connects through an SSH
tunnel instead, e.g. `hazine notebook myserver.example.org --tunnel`).
hazine reads the server's token and runs `marimo edit` in this folder's uv
project (`uv run --project notebooks`), so every notebook gets the same
pinned packages from `uv.lock`. Quit marimo (Ctrl-C) to end the session.

| Notebook | What it shows |
|----------|---------------|
| `sources.py` | the versions of each source imported into the lake |
| `ror.py` | ROR organizations by type, across all imported versions |
| `orcid.py` | ORCID records by country (of their first address), in each imported version |
| `comet.py` | COMET enrichments of DataCite records: author affiliations by organization and country, preprints matched to published versions, reclassified resource types |
| `open_catalog.py` | ROR, OpenAlex and COMET from the public catalog at data.commonmeta.org only (no lake, no token): ROR in OpenAlex, COMET's arXiv affiliations by ROR type and country |
| `retractions.py` | Retraction Watch notices by year and kind, their reasons, and those about PubMed Central articles |

## Writing a notebook

Start it like the others, in this folder:

```python
import marimo as mo
from lake import connect

con = connect()
```

`connect()` attaches the server (named after its host, e.g. `myserver`) and
makes it the default, so queries name the schemas directly. Run SQL with
`mo.sql(query, engine=con)`, which returns a Polars DataFrame, or with
`con.sql(query).pl()`. A query that reads only the server's tables runs on the
server, and only its result comes over the connection: aggregate there, then
chart the result with Altair.

The connection comes from the environment `hazine notebook` sets
(`HAZINE_QUACK_URI`, `HAZINE_NAME`, `HAZINE_TOKEN`); the token never appears
in a notebook, so notebooks with their outputs can be committed. Add
packages with `uv add --project notebooks <package>`, and commit
`pyproject.toml` and `uv.lock` with the notebook. Format and lint with
`uvx ruff format notebooks` and `uvx ruff check notebooks`.

## As apps

```sh
hazine notebook myserver --app               # all, as a gallery
hazine notebook myserver retractions --app   # one
```

`--app` runs the notebooks with `marimo run`: their outputs and controls,
live against the lake, without the code and without
editing. Like `hazine notebook` itself, it runs only on your machine.

## Publishing

The notebooks are published at <https://notebooks.commonmeta.org>, a Hugo
site with the Hextra theme (set up like docs.commonmeta.org) in the
repository's [`site/`](../site/) folder. Each notebook there is a static
snapshot: run once against the lake and saved as HTML with its outputs.
Altair charts stay interactive (tooltips, zoom, legends, Altair
selections), marimo's sliders and dropdowns keep the state they were
exported in, and nothing on the page needs the lake or the token. From the
root of the repository:

```sh
hazine notebook myserver --export            # all, into site/
hazine notebook myserver ror --export  # one
hazine notebook myserver --serve             # export, edit, and preview the site
hazine notebook myserver --export --no-code  # without the code
git add site && git commit -m "docs: update the notebooks"
git push
```

`--export` writes each notebook's page to `site/static/notebooks/` and a
page for it to `site/content/` (at `/<name>/` on the site; titled and
described by the notebook's first heading and the paragraph after it),
which embeds the notebook in the site. A notebook whose cells fail keeps its
old pages, and the export fails naming it, so a broken run never replaces a
good page. A notebook can't be named after a page of the site's own (such as
`about`): the export refuses to overwrite a page it didn't write.
`--serve` exports too, then runs `hugo server` on the site
(<http://localhost:1313/>) and `marimo edit` (<http://localhost:2718>) on
the notebooks, through one tunnel, until Ctrl-C. Each notebook you save is
exported again (a few seconds, the time to run it against the lake), and
the browser reloads its page; a notebook whose cells fail keeps its page
until saved again without errors. `--no-edit` serves the site without
marimo. Preview the site without the lake any time with
`cd site && hugo server`.

Pushing changes to `site/` on `main` runs the `notebooks` workflow
(`.github/workflows/notebooks.yml`), which builds the site with Hugo and
deploys it to GitHub Pages; rendering the notebooks stays local, since it
needs the connection to the lake. The rest of the site (the home page, About) is Markdown in
`site/content/`.

Set up once, in the repository's settings under Pages: the source "GitHub
Actions", and the custom domain `notebooks.commonmeta.org`, whose DNS has a
`CNAME` record to `commonmeta.github.io`. Then tick "Enforce HTTPS" once
GitHub has issued the certificate.

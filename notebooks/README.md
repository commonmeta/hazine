# hazine notebooks

[marimo](https://marimo.io) notebooks for the data in a hazine lake, using
DuckDB, [Polars](https://pola.rs) and [Altair](https://altair-viz.github.io).
Start them on your own machine with

```sh
hazine notebook hermione.front-matter.de             # pick a notebook in marimo
hazine notebook hermione.front-matter.de ror_types   # open one
```

from the root of a clone of this repository. hazine opens the SSH tunnel,
reads the server's token, and runs `marimo edit` in this folder's uv project
(`uv run --project notebooks`), so every notebook gets the same pinned
packages from `uv.lock`. Quit marimo (Ctrl-C) to close the tunnel.

| Notebook | What it shows |
|----------|---------------|
| `sources.py` | the versions of each source imported into the lake |
| `ror_types.py` | ROR organizations by type, across all imported versions |
| `retractions.py` | Retraction Watch notices by year and kind, their reasons, and those about PubMed Central articles |

## Writing a notebook

Start it like the others, in this folder:

```python
import marimo as mo
from lake import connect

con = connect()
```

`connect()` attaches the server (named after its host, e.g. `hermione`) and
makes it the default, so queries name the schemas directly. Run SQL with
`mo.sql(query, engine=con)`, which returns a Polars DataFrame, or with
`con.sql(query).pl()`. A query that reads only the server's tables runs on the
server, and only its result comes through the tunnel: aggregate there, then
chart the result with Altair.

The connection comes from the environment `hazine notebook` sets
(`HAZINE_QUACK_URI`, `HAZINE_NAME`, `HAZINE_TOKEN`); the token never appears
in a notebook, so notebooks with their outputs can be committed. Add
packages with `uv add --project notebooks <package>`, and commit
`pyproject.toml` and `uv.lock` with the notebook. Format and lint with
`uvx ruff format notebooks` and `uvx ruff check notebooks`.


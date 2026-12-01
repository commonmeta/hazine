"""Connect a marimo notebook to a hazine server.

`hazine notebook <host>` connects to the server (over the tailnet, or an SSH
tunnel) and starts marimo with the connection in the environment:
HAZINE_QUACK_URI (the server's Quack address, or the tunnel's end),
HAZINE_NAME (the server's name in DuckDB) and HAZINE_TOKEN. The token never
appears in a notebook or its output.
"""

import os

import duckdb


def connect() -> duckdb.DuckDBPyConnection:
    """A DuckDB connection with the server attached and in use.

    Queries then name the server's schemas directly (`ror.organizations`);
    those that read only the server's tables run there, and only their
    results come over the connection.
    """
    uri = os.environ.get("HAZINE_QUACK_URI")
    token = os.environ.get("HAZINE_TOKEN")
    name = os.environ.get("HAZINE_NAME", "hazine")
    if not uri or not token:
        raise RuntimeError(
            "not connected to a hazine server: start the notebooks with "
            "`hazine notebook <host>`"
        )
    if not name.replace("_", "").isalnum() or name[0].isdigit():
        raise ValueError(f"HAZINE_NAME {name!r}: use letters, digits and _")
    con = duckdb.connect()
    con.sql("INSTALL quack; LOAD quack")
    # Python's DuckDB has no getenv(): the token goes into the statement,
    # never into a cell or its output.
    secret = token.replace("'", "''")
    con.sql(f"CREATE SECRET hazine (TYPE quack, SCOPE '{uri}', TOKEN '{secret}')")
    con.sql(f"ATTACH '{uri}' AS {name} (TYPE quack, DISABLE_SSL true)")
    con.sql(f"USE {name}")
    return con

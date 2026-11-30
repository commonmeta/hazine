//! `hazine notebook`: open the marimo notebooks of a hazine repository on
//! this machine, connected to a hazine server.
//!
//! It opens the SSH tunnel to the server's Quack address, like `hazine ui`,
//! and starts `marimo edit` in the notebooks folder (`notebooks/` of the
//! hazine repository, a uv project) with `uv run`. The connection reaches
//! the notebooks through the environment: `HAZINE_QUACK_URI` (the tunnel),
//! `HAZINE_NAME` (the server's name in DuckDB) and `HAZINE_TOKEN`. Their
//! `lake.connect()` attaches the server with it; the token appears in no
//! file.

use std::path::{Path, PathBuf};

use tokio::process::Command;

use crate::Error;
use crate::ui::{TOKEN_ENV, check_name, open_tunnel, port_free, remote};

/// The variables the notebooks connect with, besides [`TOKEN_ENV`].
pub const URI_ENV: &str = "HAZINE_QUACK_URI";
pub const NAME_ENV: &str = "HAZINE_NAME";

/// The files that make a folder hazine's notebooks.
const PROJECT: &str = "pyproject.toml";
const HELPER: &str = "lake.py";

/// How `hazine notebook` connects and what it opens.
#[derive(Debug, Clone)]
pub struct Options {
    /// The server, as given to ssh: `host`, `user@host` or an ssh_config alias.
    pub host: String,
    /// The name the server gets in DuckDB.
    pub name: String,
    /// The local end of the tunnel.
    pub local_port: u16,
    /// Where marimo listens.
    pub port: u16,
    /// The token, if given; else read from the server.
    pub token: Option<String>,
    /// The notebooks folder.
    pub dir: PathBuf,
    /// One notebook to open, in the folder; the folder without.
    pub notebook: Option<PathBuf>,
    /// Open marimo in the browser; else only print its URL.
    pub open: bool,
    /// uv, which runs marimo in the folder's environment.
    pub uv: PathBuf,
    /// The ssh client.
    pub ssh: PathBuf,
}

/// The folder, if it is hazine's notebooks; and what to open in it.
fn target(dir: &Path, notebook: Option<&Path>) -> Result<PathBuf, Error> {
    for file in [PROJECT, HELPER] {
        if !dir.join(file).is_file() {
            return Err(Error::InvalidSetting {
                name: "--dir",
                reason: format!(
                    "{} has no {file}: run hazine notebook in a clone of \
                     github.com/commonmeta/hazine, or give its notebooks folder with --dir",
                    dir.display()
                ),
            });
        }
    }
    let Some(notebook) = notebook else {
        return Ok(dir.to_path_buf());
    };
    // A notebook by its name in the folder, or by a path.
    let path = if notebook.is_file() {
        notebook.to_path_buf()
    } else {
        dir.join(notebook)
    };
    let path = if path.extension().is_none() {
        path.with_extension("py")
    } else {
        path
    };
    if !path.is_file() {
        return Err(Error::InvalidSetting {
            name: "notebook",
            reason: format!("there is no {}", path.display()),
        });
    }
    if path.parent().map(std::fs::canonicalize).transpose()? != Some(std::fs::canonicalize(dir)?) {
        return Err(Error::InvalidSetting {
            name: "notebook",
            reason: format!(
                "{} is not in {}: it imports {HELPER} from there",
                path.display(),
                dir.display()
            ),
        });
    }
    Ok(path)
}

/// The arguments of `uv` that run marimo on `target`.
fn marimo_args(dir: &Path, target: &Path, port: u16, open: bool) -> Vec<String> {
    let mut args: Vec<String> = vec![
        "run".into(),
        "--project".into(),
        dir.display().to_string(),
        "marimo".into(),
        "edit".into(),
        target.display().to_string(),
        "--port".into(),
        port.to_string(),
    ];
    if !open {
        args.push("--headless".into());
    }
    args
}

/// Run marimo connected to the server until marimo exits.
pub async fn run(options: Options) -> Result<(), Error> {
    check_name(&options.name)?;
    let target = target(&options.dir, options.notebook.as_deref())?;
    // Absolute: marimo runs in the folder.
    let dir = std::fs::canonicalize(&options.dir)?;
    let target = std::fs::canonicalize(target)?;
    port_free(options.port).map_err(|_| {
        Error::Tunnel(format!(
            "port {} is in use, perhaps by another marimo; pick another with --port",
            options.port
        ))
    })?;

    let remote = remote(&options.host, &options.ssh, options.token.as_deref()).await?;
    let mut tunnel = open_tunnel(
        &options.host,
        &options.ssh,
        options.local_port,
        remote.quack_addr,
    )
    .await?;
    let uri = format!("quack:127.0.0.1:{}", options.local_port);
    tracing::info!(
        host = %options.host,
        %uri,
        remote = %remote.quack_addr,
        name = %options.name,
        "tunnel open"
    );
    let env = [
        (TOKEN_ENV, remote.token.as_str()),
        (URI_ENV, uri.as_str()),
        (NAME_ENV, options.name.as_str()),
    ];

    let mut marimo = Command::new(&options.uv);
    marimo
        .args(marimo_args(&dir, &target, options.port, options.open))
        .current_dir(&dir)
        .envs(env)
        .kill_on_drop(true);
    let mut marimo = marimo.spawn().map_err(|source| Error::Spawn {
        program: options.uv.clone(),
        source,
    })?;

    // Ctrl-C is for marimo (it asks before quitting), not for hazine:
    // listening for it here keeps the default handler from ending hazine and
    // orphaning the tunnel.
    let ignore_ctrl_c = tokio::spawn(async { while tokio::signal::ctrl_c().await.is_ok() {} });
    let result = tokio::select! {
        status = marimo.wait() => status.map_err(Error::from),
        status = tunnel.wait() => {
            let status = status?;
            Err(Error::Tunnel(format!(
                "ssh exited ({status}); the connection to {} is gone",
                options.host
            )))
        }
    };
    ignore_ctrl_c.abort();
    // kill_on_drop does not wait; wait so the ports are free when we return.
    let _ = tunnel.kill().await; // Already gone if it ended the select.
    let _ = marimo.kill().await; // Already gone if it ended the select.
    let status = result?;
    tracing::info!(%status, "marimo exited; tunnel closed");
    if status.success() {
        Ok(())
    } else {
        Err(Error::Command {
            program: options.uv.display().to_string(),
            status: status.to_string(),
            detail: "marimo did not start or failed; see its output above".into(),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn notebooks() -> tempfile::TempDir {
        let dir = tempfile::tempdir().unwrap();
        for file in [PROJECT, HELPER, "ror_types.py"] {
            std::fs::write(dir.path().join(file), "").unwrap();
        }
        dir
    }

    #[test]
    fn the_folder_must_be_hazines_notebooks() {
        let dir = notebooks();
        assert_eq!(target(dir.path(), None).unwrap(), dir.path());
        let one = target(dir.path(), Some(Path::new("ror_types"))).unwrap();
        assert_eq!(one, dir.path().join("ror_types.py"));
        assert!(target(dir.path(), Some(Path::new("missing.py"))).is_err());
        let elsewhere = tempfile::tempdir().unwrap();
        let outside = elsewhere.path().join("x.py");
        std::fs::write(&outside, "").unwrap();
        assert!(
            target(dir.path(), Some(&outside)).is_err(),
            "it couldn't import lake.py"
        );
        std::fs::remove_file(dir.path().join(HELPER)).unwrap();
        assert!(target(dir.path(), None).is_err());
    }

    #[test]
    fn marimo_runs_in_the_notebooks_project() {
        let args = marimo_args(Path::new("notebooks"), Path::new("notebooks"), 2718, true);
        assert_eq!(
            args.join(" "),
            "run --project notebooks marimo edit notebooks --port 2718"
        );
        assert!(
            marimo_args(Path::new("n"), Path::new("n/a.py"), 2719, false)
                .ends_with(&["--headless".to_string()])
        );
    }
}

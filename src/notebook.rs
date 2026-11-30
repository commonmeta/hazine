//! `hazine notebook`: open the marimo notebooks of a hazine repository on
//! this machine, connected to a hazine server.
//!
//! It opens the SSH tunnel to the server's Quack address, like `hazine ui`,
//! and starts `marimo edit` (or, with `--app`, `marimo run`) in the
//! notebooks folder (`notebooks/` of the hazine repository, a uv project)
//! with `uv run`. The connection reaches
//! the notebooks through the environment: `HAZINE_QUACK_URI` (the tunnel),
//! `HAZINE_NAME` (the server's name in DuckDB) and `HAZINE_TOKEN`. Their
//! `lake.connect()` attaches the server with it; the token appears in no
//! file.
//!
//! With `--export`, it runs each notebook once instead and writes it as a
//! static HTML page (`marimo export html`), with an index page: the outputs
//! (tables, Altair charts, which stay interactive) without the lake behind
//! them, to publish (the GitHub Pages workflow deploys `notebooks/site/`).

use std::path::{Path, PathBuf};

use tokio::process::Command;

use crate::Error;
use crate::tempdir::TempDir;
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
    /// Run the notebooks as apps (`marimo run`: outputs and controls, no
    /// code, no editing) rather than edit them.
    pub app: bool,
    /// Export the notebooks as static HTML pages to this folder, rather than
    /// open them.
    pub export: Option<PathBuf>,
    /// With `export`: include the notebooks' code in the pages.
    pub include_code: bool,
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
fn marimo_args(dir: &Path, target: &Path, port: u16, open: bool, app: bool) -> Vec<String> {
    let mut args: Vec<String> = vec![
        "run".into(),
        "--project".into(),
        dir.display().to_string(),
        "marimo".into(),
        if app { "run" } else { "edit" }.into(),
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
    let notebooks = if target.is_dir() {
        notebooks_in(&dir)?
    } else {
        vec![target.clone()]
    };
    if options.export.is_none() {
        port_free(options.port).map_err(|_| {
            Error::Tunnel(format!(
                "port {} is in use, perhaps by another marimo; pick another with --port",
                options.port
            ))
        })?;
    }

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

    if let Some(out) = &options.export {
        let result = export(&options, &dir, &notebooks, out, &env).await;
        let _ = tunnel.kill().await; // Gone already if ssh failed.
        tracing::info!("tunnel closed");
        return result;
    }

    let mut marimo = Command::new(&options.uv);
    marimo
        .args(marimo_args(
            &dir,
            &target,
            options.port,
            options.open,
            options.app,
        ))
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

/// The notebooks in `dir`: its marimo files, by name.
fn notebooks_in(dir: &Path) -> Result<Vec<PathBuf>, Error> {
    let mut found = Vec::new();
    for entry in std::fs::read_dir(dir)? {
        let path = entry?.path();
        let is_python = path.extension().is_some_and(|e| e == "py");
        let is_helper = path.file_name().is_some_and(|n| n == HELPER);
        if is_python && !is_helper && std::fs::read_to_string(&path)?.contains("marimo.App(") {
            found.push(path);
        }
    }
    found.sort();
    Ok(found)
}

/// A notebook's title: its first Markdown heading, else its file name.
fn title(path: &Path) -> String {
    std::fs::read_to_string(path)
        .ok()
        .and_then(|source| {
            source
                .lines()
                .map(str::trim)
                .find_map(|line| line.strip_prefix("# "))
                .map(|title| title.trim().to_string())
        })
        .filter(|title| !title.is_empty())
        .unwrap_or_else(|| stem(path))
}

fn stem(path: &Path) -> String {
    path.file_stem()
        .and_then(|s| s.to_str())
        .unwrap_or_default()
        .to_string()
}

fn escape(text: &str) -> String {
    text.replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
        .replace('"', "&quot;")
}

/// The index page of the exported notebooks: title, page, when exported.
fn index_html(pages: &[(String, String, String)]) -> String {
    let items: String = pages
        .iter()
        .map(|(title, file, when)| {
            format!(
                "    <li><a href=\"{}\">{}</a> <small>exported {}</small></li>\n",
                escape(file),
                escape(title),
                escape(when)
            )
        })
        .collect();
    format!(
        "<!DOCTYPE html>\n<html lang=\"en\">\n<head>\n  <meta charset=\"utf-8\">\n  \
         <meta name=\"viewport\" content=\"width=device-width, initial-scale=1\">\n  \
         <title>hazine notebooks</title>\n  <style>\n    \
         body {{ font-family: system-ui, sans-serif; max-width: 42rem; margin: 3rem auto; \
         padding: 0 1rem; line-height: 1.5; }}\n    \
         small {{ color: #666; margin-left: .5rem; }}\n  </style>\n</head>\n<body>\n  \
         <h1>hazine notebooks</h1>\n  <p>Static snapshots of the \
         <a href=\"https://github.com/commonmeta/hazine/tree/main/notebooks\">marimo \
         notebooks</a>, run against the hazine lake.</p>\n  <ul>\n{items}  </ul>\n\
         </body>\n</html>\n"
    )
}

/// The arguments of `uv` that export `notebook` to `output`.
fn export_args(dir: &Path, notebook: &Path, output: &Path, include_code: bool) -> Vec<String> {
    let mut args: Vec<String> = vec![
        "run".into(),
        "--project".into(),
        dir.display().to_string(),
        "marimo".into(),
        "export".into(),
        "html".into(),
        notebook.display().to_string(),
        "-o".into(),
        output.display().to_string(),
        "--force".into(),
    ];
    if !include_code {
        args.push("--no-include-code".into());
    }
    args
}

/// Export each notebook to `out` as `<name>.html`, and write the index. A
/// notebook whose cells fail keeps its old page; the export then fails,
/// naming it, after the others.
async fn export(
    options: &Options,
    dir: &Path,
    notebooks: &[PathBuf],
    out: &Path,
    env: &[(&str, &str); 3],
) -> Result<(), Error> {
    std::fs::create_dir_all(out)?;
    // marimo writes the page even when cells fail: only a clean one is
    // moved into the site.
    let scratch = TempDir::new()?;
    let mut failed = Vec::new();
    for notebook in notebooks {
        let name = stem(notebook);
        let page = scratch.path().join(format!("{name}.html"));
        tracing::info!(notebook = %name, "exporting");
        let status = Command::new(&options.uv)
            .args(export_args(dir, notebook, &page, options.include_code))
            .current_dir(dir)
            .envs(env.iter().copied())
            .kill_on_drop(true)
            .status()
            .await
            .map_err(|source| Error::Spawn {
                program: options.uv.clone(),
                source,
            })?;
        if status.success() && page.is_file() {
            std::fs::copy(&page, out.join(format!("{name}.html")))?;
            tracing::info!(notebook = %name, to = %out.join(format!("{name}.html")).display(), "exported");
        } else {
            tracing::error!(notebook = %name, %status, "cells failed; its page is unchanged");
            failed.push(name);
        }
    }
    // The index lists every notebook with a page, new or old.
    let mut pages = Vec::new();
    for notebook in notebooks_in(dir)? {
        let file = format!("{}.html", stem(&notebook));
        if let Ok(modified) = std::fs::metadata(out.join(&file)).and_then(|m| m.modified()) {
            pages.push((title(&notebook), file, crate::day::minute(modified)));
        }
    }
    std::fs::write(out.join("index.html"), index_html(&pages))?;
    tracing::info!(pages = pages.len(), index = %out.join("index.html").display(), "wrote the index");
    if failed.is_empty() {
        Ok(())
    } else {
        Err(Error::Import(format!(
            "exporting {} failed (see marimo's output above)",
            failed.join(", ")
        )))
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
    fn notebooks_are_found_and_titled() {
        let dir = notebooks();
        std::fs::write(
            dir.path().join("ror_types.py"),
            "import marimo\napp = marimo.App()\n    mo.md(\n        \"\"\"\n        # ROR <types>\n",
        )
        .unwrap();
        std::fs::write(
            dir.path().join("b.py"),
            "import marimo\napp = marimo.App()\n",
        )
        .unwrap();
        std::fs::write(
            dir.path().join(HELPER),
            "app = marimo.App(  # not a notebook",
        )
        .unwrap();
        std::fs::write(dir.path().join("util.py"), "x = 1\n").unwrap();
        let found = notebooks_in(dir.path()).unwrap();
        let names: Vec<String> = found.iter().map(|p| stem(p)).collect();
        assert_eq!(names, ["b", "ror_types"]);
        assert_eq!(title(&found[1]), "ROR <types>");
        assert_eq!(title(&found[0]), "b");
        let index = index_html(&[(
            title(&found[1]),
            "ror_types.html".into(),
            "2026-11-30 10:23 UTC".into(),
        )]);
        assert!(index.contains("<li><a href=\"ror_types.html\">ROR &lt;types&gt;</a> <small>exported 2026-11-30 10:23 UTC</small></li>"));
        let args = export_args(
            Path::new("/n"),
            Path::new("/n/a.py"),
            Path::new("/t/a.html"),
            false,
        );
        assert_eq!(
            args.join(" "),
            "run --project /n marimo export html /n/a.py -o /t/a.html --force --no-include-code"
        );
    }

    #[test]
    fn marimo_runs_in_the_notebooks_project() {
        let args = marimo_args(
            Path::new("notebooks"),
            Path::new("notebooks"),
            2718,
            true,
            false,
        );
        assert_eq!(
            args.join(" "),
            "run --project notebooks marimo edit notebooks --port 2718"
        );
        assert!(
            marimo_args(Path::new("n"), Path::new("n/a.py"), 2719, false, false)
                .ends_with(&["--headless".to_string()])
        );
        let app = marimo_args(Path::new("n"), Path::new("n/a.py"), 2718, true, true);
        assert_eq!(
            app.join(" "),
            "run --project n marimo run n/a.py --port 2718"
        );
    }
}

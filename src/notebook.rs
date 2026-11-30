//! `hazine notebook`: open the marimo notebooks of a hazine repository on
//! this machine, connected to a hazine server.
//!
//! It opens the SSH tunnel to the server's Quack address, like `hazine ui`,
//! and starts `marimo edit` (or, with `--app`, `marimo run`) in the
//! notebooks folder (`notebooks/` of the
//! hazine repository, a uv project) with `uv run`. The connection reaches
//! the notebooks through the environment: `HAZINE_QUACK_URI` (the tunnel),
//! `HAZINE_NAME` (the server's name in DuckDB) and `HAZINE_TOKEN`. Their
//! `lake.connect()` attaches the server with it; the token appears in no
//! file.
//!
//! With `--export`, it runs each notebook once instead and writes it as a
//! static HTML page (`marimo export html`) into the notebooks site (`site/`,
//! Hugo with the Hextra theme, published at notebooks.commonmeta.org), with
//! a page there that embeds it: the outputs (tables, Altair charts, which
//! stay interactive) without the lake behind them.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::time::SystemTime;

use tokio::process::Command;

use crate::Error;
use crate::tempdir::TempDir;
use crate::ui::{TOKEN_ENV, check_name, open_tunnel, port_free, remote};

/// The variables the notebooks connect with, besides [`TOKEN_ENV`].
pub const URI_ENV: &str = "HAZINE_QUACK_URI";
pub const NAME_ENV: &str = "HAZINE_NAME";

/// Where the export puts a notebook in the Hugo site: its HTML page, and the
/// site's page that embeds it (at the top of the site, `/<name>/`).
const SITE_HTML: &str = "static/notebooks";
const SITE_PAGES: &str = "content";

/// The first line of every page the export writes: only those it overwrites.
const SITE_PAGE_MARK: &str = "# Written by `hazine notebook --export`";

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
    /// Export the notebooks as static HTML pages into this Hugo site (the
    /// repository's `site/`), rather than open them.
    pub export: Option<PathBuf>,
    /// With `export`: include the notebooks' code in the pages.
    pub include_code: bool,
    /// With `export`: then serve the site locally with `hugo server`, until
    /// Ctrl-C; the browser opens with `open`.
    pub serve: bool,
    /// With `serve`: also edit the notebooks in marimo (on `port`), through
    /// the same tunnel.
    pub edit: bool,
    /// Hugo, which serves the site.
    pub hugo: PathBuf,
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
    // marimo's port: to edit, also while serving.
    if options.export.is_none() || (options.serve && options.edit) {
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
        let mut result = export(&options, &dir, &notebooks, out, &env).await;
        // A preview shows what would be published: not after a failure.
        if options.serve && result.is_ok() {
            // Watch the folder, picking up new notebooks, or the one given.
            let watched = target.is_dir().then_some(dir.as_path());
            let edit = options.edit.then_some(target.as_path());
            result = serve(
                &options,
                out,
                &dir,
                &notebooks,
                watched,
                edit,
                &env,
                &mut tunnel,
            )
            .await;
        }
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

/// A notebook's title and description: its first Markdown heading, and the
/// paragraph after it; else its file name, and none.
fn heading(path: &Path) -> (String, String) {
    let source = std::fs::read_to_string(path).unwrap_or_default();
    let mut lines = source.lines().map(str::trim);
    let title = lines
        .by_ref()
        .find_map(|line| line.strip_prefix("# "))
        .map(|title| title.trim().to_string())
        .filter(|title| !title.is_empty());
    let Some(title) = title else {
        return (stem(path), String::new());
    };
    let description = lines
        .skip_while(|line| line.is_empty())
        .take_while(|line| !line.is_empty() && !line.starts_with(['#', '"']))
        .collect::<Vec<_>>()
        .join(" ");
    (title, description)
}

fn stem(path: &Path) -> String {
    path.file_stem()
        .and_then(|s| s.to_str())
        .unwrap_or_default()
        .to_string()
}

/// `text` as a quoted YAML string.
fn yaml(text: &str) -> String {
    format!("\"{}\"", text.replace('\\', "\\\\").replace('"', "\\\""))
}

/// The Hugo page that embeds an exported notebook (the site's `notebook`
/// shortcode).
fn site_page(name: &str, title: &str, description: &str, exported: &str) -> String {
    format!(
        "---\n\
         {SITE_PAGE_MARK}: edit notebooks/{name}.py in the\n\
         # hazine repository, and export it again.\n\
         title: {}\n\
         description: {}\n\
         width: full\n\
         toc: false\n\
         # Where the page was before the site was flattened.\n\
         aliases: [/notebooks/{name}/]\n\
         params:\n  \
           exported: {}\n\
         ---\n\n\
         {{{{< notebook name=\"{name}\" >}}}}\n",
        yaml(title),
        yaml(description),
        yaml(exported),
    )
}

/// Whether the export may write `page`: it is missing, or the export wrote
/// it. The notebooks' pages share `content/` with the site's own (About).
fn replaceable(page: &Path) -> Result<bool, Error> {
    match std::fs::read_to_string(page) {
        Ok(text) => Ok(text
            .strip_prefix("---\n")
            .is_some_and(|rest| rest.starts_with(SITE_PAGE_MARK))),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(true),
        Err(e) => Err(e.into()),
    }
}

/// The arguments of `hugo` that serve the site, opening the browser with
/// `open`.
fn hugo_args(open: bool) -> Vec<String> {
    let mut args = vec!["server".to_string()];
    if open {
        args.push("--openBrowser".into());
    }
    args
}

/// When each notebook was last saved.
type Saved = HashMap<PathBuf, SystemTime>;

fn saved(notebooks: &[PathBuf]) -> Saved {
    notebooks
        .iter()
        .filter_map(|path| Some((path.clone(), std::fs::metadata(path).ok()?.modified().ok()?)))
        .collect()
}

/// The notebooks saved (or added) since `before`, which is brought up to
/// date. Those in `folder` when given, else those `before` knew.
fn changed(before: &mut Saved, folder: Option<&Path>) -> Vec<PathBuf> {
    let notebooks = match folder.map(notebooks_in) {
        Some(Ok(found)) => found,
        _ => before.keys().cloned().collect(),
    };
    let now = saved(&notebooks);
    let mut changed: Vec<PathBuf> = now
        .iter()
        .filter(|(path, time)| before.get(*path) != Some(*time))
        .map(|(path, _)| path.clone())
        .collect();
    changed.sort();
    *before = now;
    changed
}

/// How often `--serve` looks for saved notebooks.
const WATCH_INTERVAL: std::time::Duration = std::time::Duration::from_secs(1);

/// Serve the exported site with `hugo server` until it is stopped (Ctrl-C),
/// and meanwhile export again each notebook that is saved (those in
/// `folder`, if given, else `notebooks`), through the open `tunnel`: Hugo
/// then reloads its page in the browser. A notebook whose cells fail keeps
/// its page, with a warning. With `edit`, `marimo edit` runs on it
/// meanwhile, through the same tunnel; when it stops, the site is still
/// served.
#[allow(clippy::too_many_arguments)]
async fn serve(
    options: &Options,
    site: &Path,
    dir: &Path,
    notebooks: &[PathBuf],
    folder: Option<&Path>,
    edit: Option<&Path>,
    env: &[(&str, &str); 3],
    tunnel: &mut tokio::process::Child,
) -> Result<(), Error> {
    tracing::info!(
        site = %site.display(),
        "serving the site with hugo, exporting notebooks again when saved; Ctrl-C stops it"
    );
    let mut hugo = Command::new(&options.hugo)
        .args(hugo_args(options.open))
        .current_dir(site)
        .kill_on_drop(true)
        .spawn()
        .map_err(|source| Error::Spawn {
            program: options.hugo.clone(),
            source,
        })?;
    let mut marimo = match edit {
        Some(target) => {
            tracing::info!(port = options.port, "editing in marimo meanwhile");
            Some(
                Command::new(&options.uv)
                    .args(marimo_args(dir, target, options.port, options.open, false))
                    .current_dir(dir)
                    .envs(env.iter().copied())
                    .kill_on_drop(true)
                    .spawn()
                    .map_err(|source| Error::Spawn {
                        program: options.uv.clone(),
                        source,
                    })?,
            )
        }
        None => None,
    };
    // Ctrl-C is for hugo, which stops (and marimo with it); hazine then
    // returns.
    let ignore_ctrl_c = tokio::spawn(async { while tokio::signal::ctrl_c().await.is_ok() {} });
    let mut before = saved(notebooks);
    let mut ticks = tokio::time::interval(WATCH_INTERVAL);
    let status = loop {
        tokio::select! {
            status = hugo.wait() => break status,
            status = async {
                match marimo.as_mut() {
                    Some(marimo) => marimo.wait().await,
                    None => std::future::pending().await,
                }
            } => {
                tracing::info!(
                    status = %status.map_or_else(|e| e.to_string(), |s| s.to_string()),
                    "marimo stopped; the site is still served"
                );
                marimo = None;
            }
            status = tunnel.wait() => {
                ignore_ctrl_c.abort();
                let _ = hugo.kill().await; // The preview can't be updated anymore.
                if let Some(marimo) = marimo.as_mut() {
                    let _ = marimo.kill().await; // Nor can marimo reach the lake.
                }
                return Err(Error::Tunnel(format!(
                    "ssh exited ({}); the connection to {} is gone",
                    status.map_or_else(|e| e.to_string(), |s| s.to_string()),
                    options.host
                )));
            }
            _ = ticks.tick() => {
                for notebook in changed(&mut before, folder) {
                    tracing::info!(notebook = %stem(&notebook), "saved; exporting it again");
                    if let Err(error) = export(options, dir, &[notebook], site, env).await {
                        tracing::warn!(%error, "its page is unchanged; save again once fixed");
                    }
                }
            }
        }
    };
    ignore_ctrl_c.abort();
    if let Some(marimo) = marimo.as_mut() {
        let _ = marimo.kill().await; // Already gone after Ctrl-C.
        tracing::info!("marimo stopped");
    }
    let status = status?;
    // Stopped with Ctrl-C (SIGINT), hugo may exit with a signal's status.
    let interrupted = std::os::unix::process::ExitStatusExt::signal(&status) == Some(2);
    if status.success() || interrupted {
        tracing::info!("hugo stopped");
        Ok(())
    } else {
        Err(Error::Command {
            program: options.hugo.display().to_string(),
            status: status.to_string(),
            detail: "hugo server failed; see its output above".into(),
        })
    }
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
    site: &Path,
    env: &[(&str, &str); 3],
) -> Result<(), Error> {
    let is_hugo = [
        "hugo.yaml",
        "hugo.toml",
        "hugo.json",
        "config.yaml",
        "config.toml",
    ]
    .iter()
    .any(|config| site.join(config).is_file());
    if !is_hugo || !site.join("content").is_dir() {
        return Err(Error::InvalidSetting {
            name: "--export",
            reason: format!(
                "{} is not a Hugo site: give the notebooks site, site/ in the \
                 hazine repository",
                site.display()
            ),
        });
    }
    let (html_dir, page_dir) = (site.join(SITE_HTML), site.join(SITE_PAGES));
    std::fs::create_dir_all(&html_dir)?;
    std::fs::create_dir_all(&page_dir)?;
    // marimo writes the page even when cells fail: only a clean one goes
    // into the site.
    let scratch = TempDir::new()?;
    let mut failed = Vec::new();
    for notebook in notebooks {
        let name = stem(notebook);
        let markdown = page_dir.join(format!("{name}.md"));
        if !replaceable(&markdown)? {
            return Err(Error::InvalidSetting {
                name: "--export",
                reason: format!(
                    "{} is a page of the site, not a notebook's: rename \
                     notebooks/{name}.py",
                    markdown.display()
                ),
            });
        }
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
            let html = html_dir.join(format!("{name}.html"));
            std::fs::copy(&page, &html)?;
            let (title, description) = heading(notebook);
            let exported = crate::day::minute(std::time::SystemTime::now());
            std::fs::write(&markdown, site_page(&name, &title, &description, &exported))?;
            tracing::info!(
                notebook = %name,
                html = %html.display(),
                page = %markdown.display(),
                "exported"
            );
        } else {
            tracing::error!(notebook = %name, %status, "cells failed; its pages are unchanged");
            failed.push(name);
        }
    }
    if failed.is_empty() {
        tracing::info!(
            site = %site.display(),
            "exported; commit and push the site to publish"
        );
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
            "import marimo\napp = marimo.App()\n    mo.md(\n        \"\"\"\n        # ROR \"types\"\n\n        \
             The organizations of\n        every version.\n\n        More.\n        \"\"\"\n",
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
        assert_eq!(
            heading(&found[1]),
            (
                "ROR \"types\"".to_string(),
                "The organizations of every version.".to_string()
            )
        );
        assert_eq!(heading(&found[0]), ("b".to_string(), String::new()));
        let page = site_page(
            "ror_types",
            "ROR \"types\"",
            "The organizations.",
            "2026-11-30 10:23 UTC",
        );
        assert!(page.contains("\ntitle: \"ROR \\\"types\\\"\"\n"), "{page}");
        assert!(page.contains("\nwidth: full\n"));
        assert!(
            page.contains("\naliases: [/notebooks/ror_types/]\n"),
            "{page}"
        );
        assert!(page.contains("  exported: \"2026-11-30 10:23 UTC\"\n"));
        assert!(
            page.ends_with("{{< notebook name=\"ror_types\" >}}\n"),
            "{page}"
        );
        let site = tempfile::tempdir().unwrap();
        let generated = site.path().join("ror_types.md");
        assert!(replaceable(&generated).unwrap(), "a new page");
        std::fs::write(&generated, &page).unwrap();
        assert!(replaceable(&generated).unwrap(), "a page the export wrote");
        let about = site.path().join("about.md");
        std::fs::write(&about, "---\ntitle: About\n---\n").unwrap();
        assert!(!replaceable(&about).unwrap(), "the site's own page");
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
    fn saved_and_new_notebooks_are_noticed() {
        let dir = notebooks();
        let notebook = |name: &str| {
            let path = dir.path().join(name);
            std::fs::write(&path, "import marimo\napp = marimo.App()\n").unwrap();
            path
        };
        let a = notebook("a.py");
        let found = notebooks_in(dir.path()).unwrap();
        let mut before = saved(&found);
        assert!(changed(&mut before, Some(dir.path())).is_empty());
        // Saved: a later modification time.
        let later = SystemTime::now() + std::time::Duration::from_secs(5);
        std::fs::File::options()
            .write(true)
            .open(&a)
            .unwrap()
            .set_modified(later)
            .unwrap();
        assert_eq!(
            changed(&mut before, Some(dir.path())),
            std::slice::from_ref(&a)
        );
        assert!(
            changed(&mut before, Some(dir.path())).is_empty(),
            "noticed once"
        );
        // A new notebook in the folder; not when watching one.
        let b = notebook("b.py");
        assert!(changed(&mut before.clone(), None).is_empty());
        assert_eq!(changed(&mut before, Some(dir.path())), [b]);
    }

    #[test]
    fn hugo_serves_the_site() {
        assert_eq!(hugo_args(true), ["server", "--openBrowser"]);
        assert_eq!(hugo_args(false), ["server"]);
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

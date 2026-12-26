//! Generates the option tables of `docs/cli-reference/index.md` from the
//! executables' clap definitions, so the reference and `--help` say the same
//! thing.
//!
//! The page holds one marked region per command:
//!
//! ```text
//! <!-- generated:start asapdb-cli parallelism -->
//! ...option tables, one per help heading...
//! <!-- generated:end -->
//! ```
//!
//! Each executable's test renders the regions of its own commands
//! ([`check_or_update`]) and fails when the committed page differs; with
//! `UPDATE_CLI_REFERENCE=1` it rewrites them instead. Text outside the
//! regions is written by hand. `asapdb-cli` includes this file with
//! `#[path]`, since no crate may depend on a binary crate.

use std::path::PathBuf;

use clap::{ArgAction, Command};

/// The command reference, relative to the workspace root.
const CLI_REFERENCE: &str = "docs/cli-reference/index.md";

/// The end of every generated region.
const REGION_END: &str = "<!-- generated:end -->";

/// The option tables of one command: one table per help heading, in the
/// order the headings first appear; flags without a heading go under
/// "Options".
fn render_tables(command: &Command) -> String {
    let args: Vec<&clap::Arg> = command
        .get_arguments()
        .filter(|arg| arg.get_long().is_some() && !arg.is_hide_set())
        .filter(|arg| !matches!(arg.get_long(), Some("help" | "version")))
        .collect();
    let heading_of = |arg: &clap::Arg| arg.get_help_heading().unwrap_or("Options").to_owned();
    let mut headings: Vec<String> = Vec::new();
    for arg in &args {
        let heading = heading_of(arg);
        if !headings.contains(&heading) {
            headings.push(heading);
        }
    }
    let mut out = String::new();
    for heading in &headings {
        out.push_str(&format!(
            "\n### {heading}\n\n| Flag | Default | Description |\n|---|---|---|\n"
        ));
        for arg in args.iter().filter(|arg| &heading_of(arg) == heading) {
            out.push_str(&format!(
                "| `{}` | {} | {} |\n",
                flag_with_value(arg),
                default_of(arg),
                cell(&help_of(arg)),
            ));
        }
    }
    out
}

/// `--flag`, followed by its value when it takes one: the possible values
/// (`<csv|json>`) or the value name (`<PLAN>`).
fn flag_with_value(arg: &clap::Arg) -> String {
    let long = format!("--{}", arg.get_long().expect("filtered to long flags"));
    if !arg.get_action().takes_values() {
        return long;
    }
    let possible: Vec<String> = arg
        .get_possible_values()
        .iter()
        .filter(|value| !value.is_hide_set())
        .map(|value| value.get_name().to_owned())
        .collect();
    let value = if possible.is_empty() {
        match arg.get_value_names() {
            Some(names) => names
                .iter()
                .map(|name| name.to_string())
                .collect::<Vec<_>>()
                .join(" "),
            None => arg.get_id().as_str().to_uppercase(),
        }
    } else {
        possible.join("\\|")
    };
    format!("{long} <{value}>")
}

/// The default column: `required`, `off` for a switch, the default value,
/// or empty when there is none or it depends on the host (the description
/// then says).
fn default_of(arg: &clap::Arg) -> String {
    if arg.is_required_set() {
        return "required".to_owned();
    }
    if matches!(arg.get_action(), ArgAction::SetTrue) {
        return "off".to_owned();
    }
    if arg.is_hide_default_value_set() {
        return String::new();
    }
    let values: Vec<String> = arg
        .get_default_values()
        .iter()
        .map(|value| value.to_string_lossy().into_owned())
        .collect();
    if values.is_empty() {
        String::new()
    } else {
        format!("`{}`", values.join(","))
    }
}

/// The flag's doc comment, as `--help` prints it, followed by its possible
/// values' own help when they have any (`window`: ...; `push`: ...).
fn help_of(arg: &clap::Arg) -> String {
    let mut help = arg
        .get_long_help()
        .or(arg.get_help())
        .map(|help| help.to_string())
        .unwrap_or_default();
    let values: Vec<String> = arg
        .get_possible_values()
        .iter()
        .filter(|value| !value.is_hide_set())
        .filter_map(|value| {
            let text = value.get_help()?.to_string();
            Some(format!(
                "`{}`: {}",
                value.get_name(),
                text.trim_end_matches('.')
            ))
        })
        .collect();
    if !values.is_empty() {
        if !help.is_empty() && !help.ends_with('.') {
            help.push('.');
        }
        help.push_str(&format!(" Values: {}.", values.join("; ")));
    }
    help
}

/// `text` as one table cell: one line, `|` escaped.
fn cell(text: &str) -> String {
    text.split_whitespace()
        .collect::<Vec<_>>()
        .join(" ")
        .replace('|', "\\|")
}

/// Each command of the executable `root`, by its path
/// (`asapdb-cli parallelism`): itself and its subcommands.
fn commands(root: &Command) -> Vec<(String, &Command)> {
    let name = root.get_name().to_owned();
    let mut commands = vec![(name.clone(), root)];
    for sub in root
        .get_subcommands()
        .filter(|sub| sub.get_name() != "help")
    {
        commands.push((format!("{name} {}", sub.get_name()), sub));
    }
    commands
}

/// `page` with the regions of `root`'s commands rendered again; errs naming
/// the first command whose region the page lacks.
fn render_page(page: &str, root: &Command) -> Result<String, String> {
    let mut page = page.to_owned();
    for (path, command) in commands(root) {
        let start = format!("<!-- generated:start {path} -->");
        let Some(begin) = page.find(&start) else {
            return Err(format!("{CLI_REFERENCE} has no region `{start}`"));
        };
        let body = begin + start.len();
        let Some(end) = page[body..].find(REGION_END) else {
            return Err(format!(
                "{CLI_REFERENCE}: the region of `{path}` has no `{REGION_END}`"
            ));
        };
        page.replace_range(body..body + end, &format!("{}\n", render_tables(command)));
    }
    Ok(page)
}

/// Checks the committed reference against `root`'s clap definition, or,
/// with `UPDATE_CLI_REFERENCE=1`, rewrites its regions.
pub(crate) fn check_or_update(root: &Command) -> Result<(), String> {
    let path = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../..")
        .join(CLI_REFERENCE);
    let committed =
        std::fs::read_to_string(&path).map_err(|e| format!("reading {CLI_REFERENCE}: {e}"))?;
    let rendered = render_page(&committed, root)?;
    if rendered == committed {
        return Ok(());
    }
    if std::env::var_os("UPDATE_CLI_REFERENCE").is_some_and(|value| value == "1") {
        return std::fs::write(&path, rendered)
            .map_err(|e| format!("writing {CLI_REFERENCE}: {e}"));
    }
    Err(format!(
        "{CLI_REFERENCE} is out of date for `{name}`: run \
         `UPDATE_CLI_REFERENCE=1 cargo test -p {name} --bins cli_reference` and commit it",
        name = root.get_name(),
    ))
}

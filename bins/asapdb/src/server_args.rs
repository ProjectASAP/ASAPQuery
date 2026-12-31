//! The flags of `asapdb serve` and `asapdb check`, and the ones every command
//! that reads the deployment settings shares. They only name files and
//! override settings: what a setting is and its default are
//! [`asap_data_plane_server::settings::Settings`].

use std::path::PathBuf;

use asap_data_plane_server::settings::{SettingOverride, Settings};
use asap_data_plane_server::startup::{check, PlanSourceFile, ServerInputs};

/// The deployment settings of a command.
#[derive(clap::Args, Debug)]
pub struct SettingsArgs {
    /// The configuration file (YAML); a setting it leaves out takes its
    /// default.
    #[arg(long, help_heading = "Settings")]
    pub config: Option<PathBuf>,
    /// Set one setting, named as in the configuration file, over the file:
    /// `threads.ingest=8`. The value is read as YAML. Repeatable.
    #[arg(long, value_name = "KEY=VALUE", help_heading = "Settings")]
    pub set: Vec<SettingOverride>,
}

impl SettingsArgs {
    /// The file's settings, or the defaults, with `--set` over them.
    pub fn settings(&self) -> anyhow::Result<Settings> {
        let settings = match &self.config {
            Some(path) => Settings::read(path)?,
            None => Settings::default(),
        };
        settings.with_overrides(&self.set)
    }
}

/// What a server starts from.
#[derive(clap::Args, Debug)]
pub struct ServerArgs {
    /// The workload file (JSON): the queries to answer and what is known
    /// about the data.
    #[arg(long, conflicts_with = "plan", help_heading = "Input")]
    pub workload: Option<PathBuf>,
    /// The plan file (`asapdb plan --out`), used as it is.
    #[arg(long, help_heading = "Input")]
    pub plan: Option<PathBuf>,
    /// The collector-views file `asapdb plan --collector-views` wrote for
    /// the plan: its views are built by the collector, whose states arrive
    /// over OTLP; every other view is built here, from raw samples. Needs an
    /// `otlp` data source. The metrics the file marks as read raw here must
    /// be written here too, on any data source.
    #[arg(long, help_heading = "Input")]
    pub collector_views: Option<PathBuf>,
    #[command(flatten)]
    pub settings: SettingsArgs,
    /// The address of every HTTP route (`listen.http`).
    #[arg(long, value_name = "ADDRESS", help_heading = "Settings")]
    pub listen: Option<String>,
    /// The directory the server keeps its files in (`storage.data_dir`).
    #[arg(long, value_name = "DIRECTORY", help_heading = "Settings")]
    pub data_dir: Option<PathBuf>,
}

impl ServerArgs {
    /// The settings: the configuration file's, under `--set`, under
    /// `--listen` and `--data-dir`.
    pub fn settings(&self) -> anyhow::Result<Settings> {
        let mut settings = self.settings.settings()?;
        if let Some(address) = &self.listen {
            settings.listen.http = address.clone();
        }
        if let Some(directory) = &self.data_dir {
            settings.storage.data_dir = Some(directory.clone());
        }
        Ok(settings)
    }

    /// `settings` and the files named, read and checked.
    pub fn check(&self, settings: Settings) -> anyhow::Result<ServerInputs> {
        let workload = self.workload.as_deref().map(PlanSourceFile::Workload);
        let plan = self.plan.as_deref().map(PlanSourceFile::Plan);
        check(settings, workload.or(plan), self.collector_views.as_deref())
    }
}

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
    /// The configuration file (YAML). A setting that the file leaves out takes
    /// its default.
    #[arg(long, help_heading = "Settings")]
    pub config: Option<PathBuf>,
    /// Set one setting. This overrides the configuration file. The name is the
    /// one in the file, for example `threads.ingest=8`, and the value is read
    /// as YAML. The name can also be a whole group, such as
    /// `existing_database`: the value then replaces the group, and settings
    /// that it leaves out take their defaults. You can give this flag several
    /// times.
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
    /// The workload file (JSON): the queries that AsapDB must answer, and what
    /// you know about the data.
    #[arg(long, conflicts_with = "plan", help_heading = "Input")]
    pub workload: Option<PathBuf>,
    /// A plan file that `asapdb plan --out` wrote. `serve` uses it as it is and
    /// does not plan.
    #[arg(long, help_heading = "Input")]
    pub plan: Option<PathBuf>,
    /// The file that `asapdb plan --collector-views` wrote. It says which views
    /// of the plan the collector computes and sends over OTLP, so the server
    /// needs an `otlp` data source. The server computes all other views itself
    /// and needs samples for them: send it those of each metric for which the
    /// file says `true` under `backend_reads_raw`. The file fits only the plan
    /// it was written for. With `--plan`, `serve` and `check` compare it with
    /// that plan. With `--workload`, only `serve` can compare it, once it has
    /// planned, and it stops if the plan is another one.
    #[arg(long, help_heading = "Input")]
    pub collector_views: Option<PathBuf>,
    #[command(flatten)]
    pub settings: SettingsArgs,
    /// The address and port of the server (the setting `listen.http`).
    #[arg(long, value_name = "ADDRESS", help_heading = "Settings")]
    pub listen: Option<String>,
    /// The directory in which the server keeps its files (the setting
    /// `storage.data_dir`).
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

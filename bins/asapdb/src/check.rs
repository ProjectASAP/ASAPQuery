//! `asapdb check`: whether the files and settings a server would start from
//! are valid.

use clap::ArgGroup;

use crate::server_args::ServerArgs;

/// Check that a configuration, a workload or a plan can be read and is valid,
/// without starting a server. The flags are those of `asapdb serve`. `check`
/// does not plan, open the data directory, read a `file` data source or contact
/// another server, so `serve` can still fail, for example when planning fails.
#[derive(clap::Args, Debug)]
#[command(group(
    ArgGroup::new("checked").args(["workload", "plan", "config"]).required(true).multiple(true)
))]
pub struct CheckArgs {
    #[command(flatten)]
    server: ServerArgs,
}

/// `asapdb check`: `Err` with what is wrong.
pub fn run(args: &CheckArgs) -> anyhow::Result<()> {
    args.server.check(args.server.settings()?)?;
    println!("ok");
    Ok(())
}

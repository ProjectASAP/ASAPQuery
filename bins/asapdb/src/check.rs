//! `asapdb check`: whether the files and settings a server would start from
//! are valid.

use clap::ArgGroup;

use crate::server_args::ServerArgs;

/// Check that a configuration, a workload or a plan can be parsed and is
/// valid, with the flags of `asapdb serve`. It does not plan, start the
/// engine, open the data directory or a `file` source, or contact another
/// server, so `serve` can still fail, for example when planning fails.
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

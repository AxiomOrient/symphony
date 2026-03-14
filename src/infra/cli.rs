use std::path::PathBuf;

use clap::{Parser, Subcommand};

use crate::{
    app::{orchestrator::Orchestrator, ports::WorkflowSource},
    infra::{
        agent::client::CodexAgentRuntime, linear::LinearTracker, logging,
        workflow_fs::FsWorkflowSource, workspace_fs::FsWorkspaceStore,
    },
};

#[derive(Debug, Parser)]
#[command(name = "symphony-rs")]
#[command(version, about = "Rust implementation of the Symphony orchestrator")]
struct Cli {
    #[arg(value_name = "WORKFLOW_PATH", conflicts_with = "workflow")]
    workflow_path: Option<PathBuf>,

    #[arg(long)]
    workflow: Option<PathBuf>,

    #[command(subcommand)]
    command: Option<Command>,
}

#[derive(Debug, Subcommand)]
enum Command {
    Run,
    PrintWorkflow,
}

pub async fn run() -> anyhow::Result<()> {
    logging::init();
    let cli = Cli::parse();

    let workflow = FsWorkflowSource::new(cli.workflow_path.or(cli.workflow))?;
    match cli.command.unwrap_or(Command::Run) {
        Command::PrintWorkflow => {
            let loaded = workflow.load().await?;
            println!("{}", serde_json::to_string_pretty(&loaded.config)?);
            println!("\n---\n{}", loaded.definition.prompt_template);
            Ok(())
        }
        Command::Run => {
            let tracker = LinearTracker::new();
            let workspaces = FsWorkspaceStore::new();
            let agent = CodexAgentRuntime::new();
            let orchestrator = Orchestrator::new(workflow, tracker, workspaces, agent);
            orchestrator.run_forever().await?;
            Ok(())
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cli_accepts_positional_workflow_path() {
        let cli = Cli::try_parse_from(["symphony-rs", "./WORKFLOW.md", "run"]).unwrap();
        assert_eq!(cli.workflow_path, Some(PathBuf::from("./WORKFLOW.md")));
        assert!(matches!(cli.command, Some(Command::Run)));
    }

    #[test]
    fn cli_keeps_long_workflow_flag_for_compatibility() {
        let cli =
            Cli::try_parse_from(["symphony-rs", "--workflow", "./WORKFLOW.md", "run"]).unwrap();
        assert_eq!(cli.workflow, Some(PathBuf::from("./WORKFLOW.md")));
        assert!(matches!(cli.command, Some(Command::Run)));
    }
}

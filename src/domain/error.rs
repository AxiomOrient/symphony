use thiserror::Error;

#[derive(Debug, Error)]
pub enum SymphonyError {
    #[error("missing workflow file: {path}")]
    MissingWorkflowFile { path: String },

    #[error("workflow parse error: {message}")]
    WorkflowParseError { message: String },

    #[error("workflow front matter is not a map")]
    WorkflowFrontMatterNotAMap,

    #[error("template parse error: {message}")]
    TemplateParseError { message: String },

    #[error("template render error: {message}")]
    TemplateRenderError { message: String },

    #[error("unsupported tracker kind: {kind}")]
    UnsupportedTrackerKind { kind: String },

    #[error("missing tracker api key")]
    MissingTrackerApiKey,

    #[error("missing tracker project slug")]
    MissingTrackerProjectSlug,

    #[error("missing codex command")]
    MissingCodexCommand,

    #[error("linear api request failed: {message}")]
    LinearApiRequest { message: String },

    #[error("linear api returned non-success status: {status}")]
    LinearApiStatus { status: u16 },

    #[error("linear graphql errors: {message}")]
    LinearGraphqlErrors { message: String },

    #[error("linear payload shape was not recognized")]
    LinearUnknownPayload,

    #[error("linear pagination missing end cursor")]
    LinearMissingEndCursor,

    #[error("hook execution failed: {hook} ({message})")]
    HookFailed { hook: String, message: String },

    #[error("workspace path is unsafe: {path}")]
    UnsafeWorkspacePath { path: String },

    #[error("workspace path exists but is not a directory: {path}")]
    WorkspacePathNotDirectory { path: String },

    #[error("codex not found")]
    CodexNotFound,

    #[error("invalid workspace cwd: {path}")]
    InvalidWorkspaceCwd { path: String },

    #[error("response timeout")]
    ResponseTimeout,

    #[error("turn timeout")]
    TurnTimeout,

    #[error("port exited unexpectedly")]
    PortExit,

    #[error("response error: {message}")]
    ResponseError { message: String },

    #[error("turn failed: {message}")]
    TurnFailed { message: String },

    #[error("turn cancelled")]
    TurnCancelled,

    #[error("turn requires user input")]
    TurnInputRequired,

    #[error("io error: {message}")]
    Io { message: String },

    #[error("internal error: {message}")]
    Internal { message: String },
}

impl From<std::io::Error> for SymphonyError {
    fn from(value: std::io::Error) -> Self {
        Self::Io {
            message: value.to_string(),
        }
    }
}

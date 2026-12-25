//! Agent transcript entries shared by the dispatcher and the API.

/// Kind stored in `agent_output.kind`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OutputKind {
    /// Text an operator sent to the agent.
    Prompt,
    /// The agent's reasoning, as far as its harness exposes it.
    Thinking,
    /// A message from the agent, or a plain line of stdout.
    Text,
    /// A tool call.
    Tool,
    /// What a tool call returned.
    ToolResult,
    /// A line of stderr.
    Stderr,
    /// Run lifecycle notes written by the dispatcher.
    Status,
}

impl OutputKind {
    /// Database and JSON spelling of this kind.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Prompt => "prompt",
            Self::Thinking => "thinking",
            Self::Text => "text",
            Self::Tool => "tool",
            Self::ToolResult => "tool_result",
            Self::Stderr => "stderr",
            Self::Status => "status",
        }
    }
}

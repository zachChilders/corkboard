//! Projects, their workspaces, and what a workspace contains.
//!
//! A project has exactly one workspace. The workspace holds the project's
//! artifacts and the agents assigned to it.

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::agents::AgentId;

/// Project identifier.
pub type ProjectId = Uuid;

/// Workspace identifier.
pub type WorkspaceId = Uuid;

/// A project and the id of its workspace.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Project {
    pub id: ProjectId,
    pub name: String,
    pub description: Option<String>,
    pub workspace_id: WorkspaceId,
    pub created_by: AgentId,
    pub created_at: DateTime<Utc>,
}

/// What a workspace artifact points at.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ArtifactKind {
    /// A github.com repository. The locator is lowercase `owner/name`.
    GithubRepo,
    /// Any other artifact reachable at an http(s) URL.
    Url,
}

impl ArtifactKind {
    /// Database and JSON spelling of this kind.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::GithubRepo => "github_repo",
            Self::Url => "url",
        }
    }

    /// Parse the database spelling.
    pub fn parse(value: &str) -> Option<Self> {
        match value {
            "github_repo" => Some(Self::GithubRepo),
            "url" => Some(Self::Url),
            _ => None,
        }
    }

    /// Validate a caller-supplied locator and return the stored form.
    ///
    /// GitHub names are case-insensitive, so repositories are lowercased. That
    /// makes one repository one locator. Errors never repeat the input,
    /// because a rejected URL may contain a credential.
    pub fn normalize_locator(self, value: &str) -> Result<String, &'static str> {
        let value = value.trim();
        match self {
            Self::GithubRepo => normalize_github_repo(value)
                .ok_or("github_repo locator must be owner/name or a github.com repository URL"),
            Self::Url => {
                if is_plain_http_url(value) {
                    Ok(value.to_owned())
                } else {
                    Err("url locator must be an http(s) URL without embedded credentials")
                }
            }
        }
    }
}

fn normalize_github_repo(value: &str) -> Option<String> {
    let path = ["https://github.com/", "git@github.com:"]
        .iter()
        .find_map(|prefix| value.strip_prefix(prefix))
        .unwrap_or(value);
    let path = path.strip_suffix('/').unwrap_or(path);
    let path = path.strip_suffix(".git").unwrap_or(path);
    let (owner, name) = path.split_once('/')?;
    let owner_ok = !owner.is_empty()
        && owner
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_');
    let name_ok = !matches!(name, "" | "." | "..")
        && name
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | '.'));
    (owner_ok && name_ok).then(|| path.to_ascii_lowercase())
}

fn is_plain_http_url(value: &str) -> bool {
    let Some(rest) = value
        .strip_prefix("https://")
        .or_else(|| value.strip_prefix("http://"))
    else {
        return false;
    };
    let authority = rest.split(['/', '?', '#', '\\']).next().unwrap_or_default();
    !authority.is_empty()
        && !authority.starts_with(':')
        && !authority.contains('@')
        && !value.chars().any(|c| c.is_whitespace() || c.is_control())
}

/// One artifact in a workspace.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkspaceArtifact {
    pub id: Uuid,
    pub workspace_id: WorkspaceId,
    pub kind: ArtifactKind,
    pub locator: String,
    pub added_by: AgentId,
    pub created_at: DateTime<Utc>,
}

/// Assignment of one agent to a workspace.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkspaceAgent {
    pub workspace_id: WorkspaceId,
    pub agent_id: AgentId,
    pub assigned_by: AgentId,
    pub assigned_at: DateTime<Utc>,
}

/// A workspace with its artifacts and assigned agents.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Workspace {
    pub id: WorkspaceId,
    pub artifacts: Vec<WorkspaceArtifact>,
    pub agents: Vec<WorkspaceAgent>,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn github_repo_spellings_share_one_locator() {
        for value in [
            "Acme/Board.js",
            " acme/board.js ",
            "https://github.com/acme/board.js",
            "https://github.com/acme/board.js/",
            "https://github.com/Acme/board.js.git",
            "git@github.com:acme/board.js.git",
        ] {
            assert_eq!(
                ArtifactKind::GithubRepo.normalize_locator(value).as_deref(),
                Ok("acme/board.js"),
                "{value}"
            );
        }
    }

    #[test]
    fn github_repo_rejects_other_shapes() {
        for value in [
            "",
            "acme",
            "acme/",
            "/board",
            "acme/..",
            "acme/board/issues",
            "acme/bo ard",
            "https://gitlab.com/acme/board",
            "https://token@github.com/acme/board",
        ] {
            assert!(
                ArtifactKind::GithubRepo.normalize_locator(value).is_err(),
                "{value}"
            );
        }
    }

    #[test]
    fn url_requires_http_and_no_credentials() {
        let url = "https://docs.example.com/Plan?q=a@b";
        assert_eq!(ArtifactKind::Url.normalize_locator(url).as_deref(), Ok(url));
        for value in [
            "",
            "https://",
            "https://:80/",
            "ftp://example.com",
            "javascript:alert(1)",
            "https://user:secret@example.com/",
            "https://example.com/a b",
        ] {
            assert!(
                ArtifactKind::Url.normalize_locator(value).is_err(),
                "{value}"
            );
        }
    }

    #[test]
    fn kinds_round_trip() {
        for kind in [ArtifactKind::GithubRepo, ArtifactKind::Url] {
            assert_eq!(ArtifactKind::parse(kind.as_str()), Some(kind));
            assert_eq!(serde_json::to_value(kind).unwrap(), kind.as_str());
        }
    }
}

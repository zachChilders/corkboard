//! Agent transcripts polled from `GET /v1/output`, and how they are drawn.

use std::collections::{HashMap, VecDeque};

use ratatui::style::{Color, Modifier, Style};
use ratatui::text::{Line, Span};
use serde_json::Value;
use unicode_width::{UnicodeWidthChar, UnicodeWidthStr};

use crate::client::BoardClient;
use crate::error::CliError;

/// Entries kept in memory for each agent.
const KEEP_ENTRIES: usize = 500;
/// Largest page the API serves.
const PAGE: usize = 200;
/// Pages read per refresh, so a busy swarm cannot stall the UI.
const MAX_PAGES: usize = 5;

struct Entry {
    kind: String,
    body: String,
}

#[derive(Default)]
struct Transcript {
    entries: VecDeque<Entry>,
    /// Entries ever received, including ones no longer kept.
    received: usize,
}

/// Every agent's recent output.
#[derive(Default)]
pub struct Transcripts {
    by_agent: HashMap<String, Transcript>,
    cursor: Option<i64>,
}

impl Transcripts {
    /// Fetch entries written since the last poll.
    pub fn poll(&mut self, client: &BoardClient) -> Result<(), CliError> {
        for _ in 0..MAX_PAGES {
            let mut query = vec![("limit", PAGE.to_string())];
            if let Some(cursor) = self.cursor {
                query.push(("after_id", cursor.to_string()));
            }
            let first = self.cursor.is_none();
            let page = client.get("/v1/output", &query)?;
            let received = self.ingest(&page);
            // The first page already holds the newest entries of every agent.
            if first || received < PAGE {
                break;
            }
        }
        Ok(())
    }

    /// Add one API page and return how many entries it held.
    pub fn ingest(&mut self, page: &Value) -> usize {
        let items = page.get("items").and_then(Value::as_array);
        let mut count = 0;
        for item in items.into_iter().flatten() {
            count += 1;
            self.cursor = self.cursor.max(item["id"].as_i64());
            let (Some(agent_id), Some(kind), Some(body)) = (
                item["agent_id"].as_str(),
                item["kind"].as_str(),
                item["body"].as_str(),
            ) else {
                continue;
            };
            let transcript = self.by_agent.entry(agent_id.to_owned()).or_default();
            transcript.received += 1;
            transcript.entries.push_back(Entry {
                kind: kind.to_owned(),
                body: body.to_owned(),
            });
            if transcript.entries.len() > KEEP_ENTRIES {
                transcript.entries.pop_front();
            }
        }
        count
    }

    /// Entries received so far for `agent_id`.
    pub fn received(&self, agent_id: &str) -> usize {
        self.by_agent.get(agent_id).map_or(0, |t| t.received)
    }

    /// Lines taken up by the newest `entries` entries.
    pub fn height_of_newest(&self, agent_id: &str, entries: usize, width: u16) -> usize {
        self.by_agent.get(agent_id).map_or(0, |transcript| {
            transcript
                .entries
                .iter()
                .rev()
                .take(entries)
                .map(|entry| render(entry, width, usize::MAX).len())
                .sum()
        })
    }

    /// The last `height` lines, wrapped to `width`. Each tool result takes at
    /// most `max_result_lines`.
    pub fn tail(
        &self,
        agent_id: &str,
        width: u16,
        height: usize,
        max_result_lines: usize,
    ) -> Vec<Line<'static>> {
        let Some(transcript) = self.by_agent.get(agent_id) else {
            return Vec::new();
        };
        let mut blocks = Vec::new();
        let mut total = 0;
        for entry in transcript.entries.iter().rev() {
            if total >= height {
                break;
            }
            let block = render(entry, width, max_result_lines);
            total += block.len();
            blocks.push(block);
        }
        blocks
            .into_iter()
            .rev()
            .flatten()
            .skip(total.saturating_sub(height))
            .collect()
    }
}

fn render(entry: &Entry, width: u16, max_result_lines: usize) -> Vec<Line<'static>> {
    let (prefix, style) = match entry.kind.as_str() {
        "thinking" => (
            "· ",
            Style::default()
                .fg(Color::Magenta)
                .add_modifier(Modifier::ITALIC),
        ),
        "tool" => ("→ ", Style::default().fg(Color::Cyan)),
        "tool_result" => ("  ", Style::default().fg(Color::DarkGray)),
        "prompt" => (
            "you: ",
            Style::default()
                .fg(Color::Yellow)
                .add_modifier(Modifier::BOLD),
        ),
        "stderr" => ("! ", Style::default().fg(Color::Red)),
        "status" => ("-- ", Style::default().fg(Color::DarkGray)),
        _ => ("", Style::default()),
    };
    let indent = prefix.width();
    let mut rows = wrap(&entry.body, usize::from(width).saturating_sub(indent));
    if entry.kind == "tool_result" && rows.len() > max_result_lines {
        let hidden = rows.len() - max_result_lines;
        rows.truncate(max_result_lines);
        rows.push(format!("… {hidden} more lines"));
    }
    rows.into_iter()
        .enumerate()
        .map(|(row, text)| {
            let lead = if row == 0 {
                prefix.to_owned()
            } else {
                " ".repeat(indent)
            };
            Line::from(vec![Span::styled(lead, style), Span::styled(text, style)])
        })
        .collect()
}

/// Wrap at spaces, or mid-word when a word is longer than `width`. Control
/// characters are dropped so agent output cannot drive the terminal.
fn wrap(text: &str, width: usize) -> Vec<String> {
    let width = width.max(1);
    let mut rows = Vec::new();
    for raw in text.trim_end().split('\n') {
        let mut row = String::new();
        let mut used = 0;
        let mut break_at = None;
        for ch in raw.replace('\t', "    ").chars() {
            let Some(ch_width) = ch.width() else { continue };
            if used + ch_width > width && !row.is_empty() {
                let rest = break_at.map_or_else(String::new, |at| row.split_off(at));
                rows.push(std::mem::replace(&mut row, rest));
                used = row.width();
                break_at = None;
                if ch == ' ' && row.is_empty() {
                    continue;
                }
            }
            row.push(ch);
            used += ch_width;
            if ch == ' ' {
                break_at = Some(row.len());
            }
        }
        rows.push(row);
    }
    rows
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    fn text(lines: &[Line<'_>]) -> Vec<String> {
        lines.iter().map(|line| line.to_string()).collect()
    }

    #[test]
    fn wraps_at_words_and_breaks_long_ones() {
        assert_eq!(wrap("one two three", 8), ["one two ", "three"]);
        assert_eq!(wrap("abcdefgh", 3), ["abc", "def", "gh"]);
        assert_eq!(wrap("日本語", 4), ["日本", "語"]);
        assert_eq!(wrap("a\n\nb\u{1b}", 9), ["a", "", "b"]);
        assert_eq!(wrap("ab", 0), ["a", "b"]);
    }

    #[test]
    fn tail_keeps_the_newest_lines_and_cursor_advances() {
        let mut transcripts = Transcripts::default();
        transcripts.ingest(&json!({"items": [
            {"id": 4, "agent_id": "a", "kind": "thinking", "body": "first second"},
            {"id": 7, "agent_id": "b", "kind": "text", "body": "other"},
            {"id": 9, "agent_id": "a", "kind": "tool_result", "body": "1\n2\n3\n4"},
        ]}));
        assert_eq!(transcripts.cursor, Some(9));
        assert_eq!(transcripts.received("a"), 2);
        assert_eq!(
            text(&transcripts.tail("a", 9, 4, 2)),
            ["  second", "  1", "  2", "  … 2 more lines"]
        );
        assert_eq!(transcripts.height_of_newest("a", 1, 9), 4);
        assert!(transcripts.tail("missing", 9, 4, 2).is_empty());
    }
}

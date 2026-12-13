//! The Nexora ingestion contract: one JSON object per line, as emitted by
//! agent processes running in `--json` mode (currently metis-agent).
//!
//! Wire format (metis-agent `--json`):
//!   {"step":1,"type":"step"}
//!   {"step":1,"type":"text","text":"..."}
//!   {"step":1,"type":"tool_call","tool":"shell","args":{...}}
//!   {"step":1,"type":"tool_result","tool":"shell","result":"...","duration_ms":12}
//!   {"step":3,"type":"done","text":"..."}
//!   {"step":2,"type":"error","error":"..."}
//!   {"step":2,"type":"compact","text":"..."}
//!
//! Unknown event types are preserved as `Other` so future agents can add
//! kinds without breaking ingestion.

use serde::{Deserialize, Serialize};
use serde_json::Value;

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum AgentEvent {
    Step { step: u32 },
    Text { step: u32, text: String },
    ToolCall { step: u32, tool: String, args: Value },
    ToolResult {
        step: u32,
        tool: String,
        result: String,
        duration_ms: u64,
    },
    Done { step: u32, text: String },
    Error { step: u32, error: String },
    Compact { step: u32, text: String },
    /// An event kind this Nexora build does not know yet; kept verbatim.
    Other { kind: String, raw: Value },
}

impl AgentEvent {
    /// Parse one NDJSON line. Returns `None` for blank/malformed lines so a
    /// partially written line can never corrupt a run.
    pub fn parse_line(line: &str) -> Option<AgentEvent> {
        let line = line.trim();
        if line.is_empty() {
            return None;
        }
        let v: Value = serde_json::from_str(line).ok()?;
        let kind = v.get("type")?.as_str()?;
        let step = v.get("step").and_then(Value::as_u64).unwrap_or(0) as u32;
        let s = |key: &str| v.get(key).and_then(Value::as_str).unwrap_or("").to_string();
        Some(match kind {
            "step" => AgentEvent::Step { step },
            "text" => AgentEvent::Text { step, text: s("text") },
            "tool_call" => AgentEvent::ToolCall {
                step,
                tool: s("tool"),
                args: v.get("args").cloned().unwrap_or(Value::Null),
            },
            "tool_result" => AgentEvent::ToolResult {
                step,
                tool: s("tool"),
                result: s("result"),
                duration_ms: v.get("duration_ms").and_then(Value::as_u64).unwrap_or(0),
            },
            "done" => AgentEvent::Done { step, text: s("text") },
            "error" => AgentEvent::Error { step, error: s("error") },
            "compact" => AgentEvent::Compact { step, text: s("text") },
            other => AgentEvent::Other {
                kind: other.to_string(),
                raw: v,
            },
        })
    }

    /// True when the run has reached a terminal state.
    pub fn is_terminal(&self) -> bool {
        matches!(self, AgentEvent::Done { .. } | AgentEvent::Error { .. })
    }

    /// One-line summary for the run list / transcript headers.
    pub fn summary(&self) -> String {
        match self {
            AgentEvent::Step { step } => format!("step {step}"),
            AgentEvent::Text { .. } => "text".into(),
            AgentEvent::ToolCall { tool, .. } => format!("tool {tool}"),
            AgentEvent::ToolResult { tool, duration_ms, .. } => {
                format!("tool {tool} ({duration_ms} ms)")
            }
            AgentEvent::Done { .. } => "done".into(),
            AgentEvent::Error { error, .. } => format!("error: {error}"),
            AgentEvent::Compact { .. } => "compact".into(),
            AgentEvent::Other { kind, .. } => format!("other: {kind}"),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_metis_contract_lines() {
        let ev = AgentEvent::parse_line(r#"{"step":1,"type":"text","text":"hello"}"#).unwrap();
        assert!(matches!(ev, AgentEvent::Text { step: 1, text } if text == "hello"));

        let ev = AgentEvent::parse_line(
            r#"{"step":2,"type":"tool_call","tool":"shell","args":{"cmd":"ls"}}"#,
        )
        .unwrap();
        assert!(matches!(ev, AgentEvent::ToolCall { tool, .. } if tool == "shell"));

        let ev = AgentEvent::parse_line(
            r#"{"step":2,"type":"tool_result","tool":"shell","result":"ok","duration_ms":12}"#,
        )
        .unwrap();
        assert!(
            matches!(ev, AgentEvent::ToolResult { duration_ms: 12, .. }),
            "duration must survive the round trip"
        );

        let ev = AgentEvent::parse_line(r#"{"step":3,"type":"done","text":"finished"}"#).unwrap();
        assert!(ev.is_terminal());

        let ev = AgentEvent::parse_line(r#"{"step":1,"type":"error","error":"boom"}"#).unwrap();
        assert!(ev.is_terminal());
        assert!(!AgentEvent::parse_line(r#"{"step":1,"type":"text","text":"x"}"#).unwrap().is_terminal());
    }

    #[test]
    fn garbage_lines_are_dropped_not_panicked() {
        assert!(AgentEvent::parse_line("").is_none());
        assert!(AgentEvent::parse_line("not json").is_none());
        assert!(AgentEvent::parse_line(r#"{"step":1}"#).is_none()); // no type
    }

    #[test]
    fn unknown_kind_is_preserved() {
        let ev = AgentEvent::parse_line(r#"{"step":1,"type":"future_thing","x":9}"#).unwrap();
        assert!(matches!(ev, AgentEvent::Other { ref kind, .. } if kind == "future_thing"));
    }

    #[test]
    fn round_trips_through_json() {
        let line = r#"{"step":1,"type":"tool_call","tool":"shell","args":{"cmd":"ls"}}"#;
        let ev = AgentEvent::parse_line(line).unwrap();
        let back = serde_json::to_string(&ev).unwrap();
        let ev2 = AgentEvent::parse_line(&back).unwrap();
        assert!(matches!((ev, ev2), (AgentEvent::ToolCall { .. }, AgentEvent::ToolCall { .. })));
    }
}
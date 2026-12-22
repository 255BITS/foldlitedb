//! Chronological pages of reduced versions. Filtering restricts keys on a read,
//! while the caller remains responsible for deciding who can perform that read.
use crate::{
    json::{bounded_limit, page_limit},
    query::Selector,
    state::{version_key, version_value_with_key, Version},
    Engine, EngineError, TypedResult, MAX_PAGE,
};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};

const FORMAT: &str = "foldlite-changes-v1";

struct ChangeSelector {
    selector: Selector,
    digest: String,
}

impl ChangeSelector {
    fn parse(request: &Value, filtered: bool) -> TypedResult<Option<Self>> {
        // A misspelled or unsupported filter must never broaden a change feed.
        let mut selected = false;
        for field in request.as_object().unwrap().keys() {
            match field.as_str() {
                "op" | "since" | "limit" => {}
                "scan_limit" | "inclusive_start" | "inclusive_end" if filtered => {}
                "key" | "start_key" | "end_key" | "prefix" if filtered => selected = true,
                _ => {
                    return Err(EngineError::database(format!(
                        "Unsupported option {field} for {}",
                        if filtered {
                            "filtered_changes"
                        } else {
                            "changes (use filtered_changes to select keys)"
                        }
                    )))
                }
            }
        }
        if filtered && !selected {
            return Err("filtered_changes requires a key, range bounds, or prefix".into());
        }
        if !filtered {
            return Ok(None);
        }
        // Keep continuations small even when the original selector approached
        // the browser transport limit. The digest binds options, not identity.
        let selector = Selector::parse(request)?;
        let digest = format!("{:x}", Sha256::digest(selector.canonical()));
        Ok(Some(Self { selector, digest }))
    }
}

impl Engine {
    pub(super) fn changes(&self, request: &Value, filtered: bool) -> TypedResult<Value> {
        let selection = ChangeSelector::parse(request, filtered)?;
        let selection = selection.as_ref();
        let since = self.change_position(request.get("since"), selection)?;
        let limit = page_limit(request)?;
        let scan_limit = bounded_limit(request, "scan_limit", MAX_PAGE)?;
        let history = &self.state.history;

        if let Some(key) = selection.and_then(|s| s.selector.exact_key()) {
            // Seek directly to this key's first pending version. The index is
            // rebuilt on reopen and kept in sequence order by State::publish.
            let indices = self
                .state
                .query_keys
                .get(key)
                .map(|canonical| self.state.versions[canonical].as_slice())
                .unwrap_or_default();
            let start = indices.partition_point(|&i| history[i].sequence <= since);
            let versions = indices[start..].iter().map(|&i| &history[i]);
            self.change_page(versions, selection, limit, scan_limit)
        } else {
            let start = history.partition_point(|v| v.sequence <= since);
            self.change_page(history[start..].iter(), selection, limit, scan_limit)
        }
    }

    fn change_position(
        &self,
        since: Option<&Value>,
        selection: Option<&ChangeSelector>,
    ) -> TypedResult<u64> {
        if let (Some(Value::String(token)), Some(selection)) = (since, selection) {
            if token.starts_with('[') {
                let (format, cursor, digest): (String, String, String) =
                    serde_json::from_str(token).map_err(|_| "Invalid filtered changes cursor")?;
                if format != FORMAT {
                    return Err("Invalid filtered changes cursor".into());
                }
                if digest != selection.digest {
                    return Err("Filtered changes cursor belongs to a different selector".into());
                }
                return self.parse_cursor(Some(&Value::String(cursor)), true);
            }
        }
        // Initial reads accept the same snapshot or unfiltered position as changes.
        self.parse_cursor(since, true)
    }

    fn change_page<'a>(
        &self,
        mut versions: impl ExactSizeIterator<Item = &'a Version>,
        selection: Option<&ChangeSelector>,
        limit: usize,
        scan_limit: usize,
    ) -> TypedResult<Value> {
        let mut rows = Vec::new();
        let mut scanned = 0;
        let mut position = self.state.sequence;
        for version in versions.by_ref().take(scan_limit) {
            // Advance even when an entire page contains no matching versions.
            position = version.sequence;
            scanned += 1;
            let key = version_key(version)?;
            if selection.is_none_or(|s| s.selector.matches(&key)) {
                rows.push(version_value_with_key(&key.0, version));
                if rows.len() == limit {
                    break;
                }
            }
        }
        let complete = versions.len() == 0;
        // Trailing documents without emissions also advance the database cursor.
        let cursor = self.cursor(if complete {
            self.state.sequence
        } else {
            position
        });
        if let Some(selection) = selection {
            let cursor = json!([FORMAT, cursor, selection.digest]).to_string();
            Ok(json!({"rows":rows,"cursor":cursor,"complete":complete,"scanned":scanned}))
        } else {
            Ok(json!({"rows":rows,"cursor":cursor,"complete":complete}))
        }
    }
}

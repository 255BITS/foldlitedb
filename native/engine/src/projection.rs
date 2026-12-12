//! External projection logs are disposable only when every batch belongs to
//! the materializer. Never infer ownership from a generation mismatch.
use crate::{stage, Engine, EngineError, State, TypedResult};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

const FORMAT: &str = "foldlitedb-jsonl-v1";
const UNOWNED: &str = "Expected a dedicated JSONL projection cache. Use a fresh path and rebuild from the external stream. The existing log was preserved.";

#[derive(Serialize, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
struct Marker {
    projection: String,
    generation: String,
    view: String,
    signature: String,
}

impl Marker {
    fn valid(&self) -> bool {
        self.projection == FORMAT
            && (1..=4096).contains(&self.generation.len())
            && (1..=4096).contains(&(self.view.len() + "_view:".len()))
            && !self.view.is_empty()
            && self.signature.len() == 64
            && self.signature.bytes().all(|byte| byte.is_ascii_hexdigit())
    }

    fn read(state: &State) -> Option<Self> {
        let (first, rest) = state.documents.split_first()?;
        let first = &first.record;
        if first.source != "_meta" || first.id != "_generation" || first.position != 0 {
            return None;
        }
        let marker: Self = serde_json::from_value(first.payload.clone()).ok()?;
        // One marker, then exactly one cursor and its corresponding group
        // checkpoint per atomic batch. Reject even a single unrelated append.
        if !marker.valid()
            || state.batches.len() * 2 != state.documents.len() + 1
            || !state
                .batches
                .iter()
                .enumerate()
                .all(|(i, b)| b.documents == 1 + 2 * i)
        {
            return None;
        }
        let source = format!("_view:{}", marker.view);
        for pair in rest.chunks_exact(2) {
            let progress = &pair[0].record;
            let view = &pair[1].record;
            let payload = &view.payload;
            if progress.source != "projection"
                || progress.id != progress.position.to_string()
                || progress.payload.as_object()?.len() != 1
                || progress.payload.get("cursor").is_none()
                || view.source != source
                || view.id != progress.id
                || view.position != progress.position
                || payload.get("checkpoint")?.as_u64()? != progress.position
                || payload.get("descriptor")?.get("signature")?.as_str()? != marker.signature
                || !payload.get("groups")?.is_array()
                || !payload.as_object()?.keys().all(|key| {
                    matches!(
                        key.as_str(),
                        "descriptor" | "checkpoint" | "groups" | "delta"
                    )
                })
            {
                return None;
            }
        }
        Some(marker)
    }
}

impl Engine {
    pub(super) fn ensure_projection(&mut self, request: &Value) -> TypedResult<Value> {
        let field = |name: &str| {
            request
                .get(name)
                .and_then(Value::as_str)
                .map(str::to_owned)
                .ok_or_else(|| EngineError::database("Missing projection identity"))
        };
        let marker = Marker {
            projection: FORMAT.into(),
            generation: field("generation")?,
            view: field("view")?,
            signature: field("signature")?,
        };
        if !marker.valid() {
            return Err(EngineError::database("Invalid projection identity"));
        }
        let replace = !self.state.documents.is_empty();
        if replace {
            let previous =
                Marker::read(&self.state).ok_or_else(|| EngineError::database(UNOWNED))?;
            if previous == marker {
                return Ok(json!(false));
            }
        }

        // Validate the replacement before touching the file. The same engine
        // holds both ownership locks from the scan through initialization.
        let fresh = State::empty();
        let batch = stage(
            &self.runtime,
            &fresh,
            vec![json!({
                "source":"_meta", "position":0, "id":"_generation", "payload":marker
            })],
        )?;
        self.prepared = None;
        let storage = self.storage.as_mut().ok_or("Database is closed")?;
        if replace {
            storage.reset_owned()?;
            self.cache_status = if matches!(storage, crate::Storage::Disk(_)) {
                "missing"
            } else {
                "memory"
            }
            .into();
            self.cache_bytes = 0;
            self.cache_offset = 0;
            self.replay_batches = 0;
            self.replay_documents = 0;
            self.recovered_tail_bytes = 0;
        }
        self.state = fresh;
        storage.append_records(&[&batch.documents[0].record])?;
        self.state.publish(batch);
        Ok(json!(true))
    }
}

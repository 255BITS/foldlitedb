//! Import-free ABI-v1 Wasm execution with bounded memory, input, output and fuel.
use crate::{
    json::write_wire_json,
    wasm::{compile_module, new_store},
    MAX_JSON_DEPTH,
};
use serde::Serialize;
use serde_json::{json, Value};
use wasmi::{Engine, Instance, Module};

pub const BUFFER_SIZE: usize = 262_144;
// Wasmi 2 meters input Wasm operations, rather than interpreter bytecode. The
// 249,882-byte/1,024-document metrics map fixture consumes 423,077,088 units;
// 500M leaves bounded headroom for requests near the 256 KiB ABI capacity.
// Fuel is an execution limit, so arbitrary views may still exhaust this budget.
const CALL_FUEL: u64 = 500_000_000;

/// Retryable resource limits are distinct from view failures and malformed output.
/// Only the optional group path may split a request after a capacity error.
pub(crate) enum CallError {
    Failure(String),
    Capacity(String),
}

impl From<String> for CallError {
    fn from(message: String) -> Self {
        Self::Failure(message)
    }
}

impl From<&str> for CallError {
    fn from(message: &str) -> Self {
        Self::Failure(message.into())
    }
}

impl CallError {
    fn message(self) -> String {
        match self {
            Self::Failure(message) | Self::Capacity(message) => message,
        }
    }
}

// Keep struct field order strictly alphabetical so serialized JSON matches
// `serde_json::Map` key order byte-for-byte.
#[derive(Serialize)]
struct OpRequest {
    op: &'static str,
}

#[derive(Serialize)]
struct AddRequest<'a> {
    op: &'static str,
    state: &'a Value,
    values: &'a Value,
}

#[derive(Serialize)]
struct FinalizeRequest<'a> {
    op: &'static str,
    state: &'a Value,
}

#[derive(Serialize)]
struct ReduceGroupsRequest<'a> {
    groups: &'a [Value],
    op: &'static str,
}

pub struct Runtime {
    engine: Engine,
    module: Module,
    pub descriptor: Value,
}

impl Runtime {
    pub fn new(bytes: &[u8]) -> Result<Self, String> {
        let (engine, module) = compile_module(
            bytes,
            "Portable view modules must not import host functions or memory",
        )?;
        let mut runtime = Self {
            engine,
            module,
            descriptor: Value::Null,
        };
        let descriptor = runtime.call_serialized("descriptor", &OpRequest { op: "descriptor" })?;
        if !descriptor.is_object()
            || descriptor.get("abi").and_then(Value::as_u64) != Some(1)
            || descriptor
                .get("name")
                .and_then(Value::as_str)
                .is_none_or(str::is_empty)
            || descriptor
                .get("version")
                .and_then(Value::as_str)
                .is_none_or(str::is_empty)
            || descriptor
                .get("state_version")
                .and_then(Value::as_str)
                .is_none_or(str::is_empty)
            || !descriptor.get("mergeable").is_some_and(Value::is_boolean)
            || descriptor
                .get("reduce_groups")
                .is_some_and(|value| !value.is_boolean())
        {
            return Err("Invalid ABI-v1 view descriptor".into());
        }
        runtime.descriptor = descriptor;
        Ok(runtime)
    }

    pub fn call_serialized<T: Serialize>(&self, op: &str, request: &T) -> Result<Value, String> {
        self.call_inner(op, request).map_err(CallError::message)
    }

    fn call_inner<T: Serialize>(&self, op: &str, request: &T) -> Result<Value, CallError> {
        let mut input = Vec::with_capacity(128);
        write_wire_json(&mut input, request).map_err(|e| e.to_string())?;
        if input.len() > BUFFER_SIZE {
            return Err(CallError::Capacity(format!(
                "Wasm {op} request is {} bytes, which exceeds the {BUFFER_SIZE}-byte ABI limit \
                 (ABI_BUFFER_BYTES). Use smaller batches, payloads, or view states.",
                input.len()
            )));
        }
        // A fresh instance makes each operation independent of hidden guest globals.
        let mut store = new_store(&self.engine, CALL_FUEL)?;
        let instance = Instance::new(&mut store, &self.module, &[])
            .map_err(|e| format!("Wasm startup failed: {e}"))?;
        let version = instance
            .get_typed_func::<(), i32>(&store, "abi_version")
            .map_err(|e| format!("Missing abi_version: {e}"))?
            .call(&mut store, ())
            .map_err(|e| e.to_string())?;
        if version != 1 {
            return Err("Unsupported portable view ABI version".into());
        }
        let memory = instance
            .get_memory(&store, "memory")
            .ok_or("Missing memory")?;
        let mut exported = |name: &str| -> Result<usize, String> {
            let address = instance
                .get_typed_func::<(), i32>(&store, name)
                .map_err(|e| format!("Invalid {name} export: {e}"))?
                .call(&mut store, ())
                .map_err(|e| e.to_string())?;
            usize::try_from(address).map_err(|_| format!("Invalid {name} address"))
        };
        let input_ptr = exported("input_ptr")?;
        let capacity = exported("input_capacity")?;
        let output_ptr = exported("output_ptr")?;
        if capacity != BUFFER_SIZE {
            return Err("ABI input capacity must be 262144".into());
        }
        let memory_size = memory.data_size(&store);
        let input_end = input_ptr
            .checked_add(BUFFER_SIZE)
            .ok_or("Input address overflow")?;
        let output_end = output_ptr
            .checked_add(BUFFER_SIZE)
            .ok_or("Output address overflow")?;
        if input_end > memory_size
            || output_end > memory_size
            || (input_ptr < output_end && output_ptr < input_end)
        {
            return Err("Wasm ABI buffers must be in bounds and disjoint".into());
        }
        memory
            .write(&mut store, input_ptr, &input)
            .map_err(|e| e.to_string())?;
        let output_len = instance
            .get_typed_func::<i32, i32>(&store, "execute")
            .map_err(|e| format!("Invalid execute export: {e}"))?
            .call(&mut store, input.len() as i32)
            .map_err(|e| {
                let message = format!("Wasm execution failed: {e}");
                if e.as_trap_code() == Some(wasmi::TrapCode::OutOfFuel) {
                    CallError::Capacity(message)
                } else {
                    CallError::Failure(message)
                }
            })?;
        let output_len = usize::try_from(output_len).map_err(|_| "Negative Wasm output length")?;
        if output_len == 0 || output_len > BUFFER_SIZE {
            return Err(format!(
                "Wasm {op} response length {output_len} must be between 1 and {BUFFER_SIZE} bytes \
                 (ABI_BUFFER_BYTES)"
            )
            .into());
        }
        // Guests may relocate their output while executing (for example after
        // growing memory). Validate the post-execution pointer that is read.
        let output_ptr = instance
            .get_typed_func::<(), i32>(&store, "output_ptr")
            .map_err(|e| format!("Invalid output_ptr export: {e}"))?
            .call(&mut store, ())
            .map_err(|e| e.to_string())?;
        let output_ptr = usize::try_from(output_ptr).map_err(|_| "Invalid output_ptr address")?;
        let output_end = output_ptr
            .checked_add(BUFFER_SIZE)
            .ok_or("Output address overflow")?;
        if output_end > memory.data_size(&store)
            || (input_ptr < output_end && output_ptr < input_end)
        {
            return Err("Wasm output buffer must be in bounds and disjoint from input".into());
        }
        let output = &memory.data(&store)[output_ptr..output_ptr + output_len];
        validate_guest_integers(output)?;
        let mut envelope: Value = serde_json::from_slice(output)
            .map_err(|e| format!("Invalid Wasm response JSON: {e}"))?;
        if op == "reduce_groups" {
            validate_group_response(&envelope)?;
        } else {
            validate_response_json(&envelope, 0)?;
        }
        let object = envelope
            .as_object_mut()
            .filter(|object| object.len() == 1)
            .ok_or("Wasm response must contain exactly one ok or error field")?;
        if let Some(error) = object.get("error") {
            let message = error
                .as_str()
                .ok_or("Wasm error envelope must contain a string")?;
            return Err(format!("View rejected operation: {message}").into());
        }
        object.remove("ok").ok_or_else(|| {
            CallError::Failure("Wasm response requires an ok or error envelope".into())
        })
    }

    /// Inputs are in canonical group order. A missing state requests identity;
    /// JSON null is an ordinary existing state. Every attempt uses a fresh guest.
    pub fn reduce_groups(&self, groups: &[Value]) -> Result<Vec<(Value, Value)>, String> {
        let mut output = Vec::with_capacity(groups.len());
        if self.descriptor.get("reduce_groups") != Some(&Value::Bool(true)) {
            for group in groups {
                output.push(self.reduce_one(group)?);
            }
        } else {
            for chunk in groups.chunks(32) {
                self.reduce_chunk(chunk, &mut output)?;
            }
        }
        Ok(output)
    }

    fn reduce_one(&self, group: &Value) -> Result<(Value, Value), String> {
        let owned_identity;
        let state_ref = match group.get("state") {
            Some(state) => state,
            None => {
                owned_identity = self.call_serialized("identity", &OpRequest { op: "identity" })?;
                &owned_identity
            }
        };
        let state = self.call_serialized(
            "add",
            &AddRequest {
                op: "add",
                state: state_ref,
                values: &group["values"],
            },
        )?;
        let result = self.call_serialized(
            "finalize",
            &FinalizeRequest {
                op: "finalize",
                state: &state,
            },
        )?;
        Ok((state, result))
    }

    fn split_groups(
        &self,
        groups: &[Value],
        output: &mut Vec<(Value, Value)>,
    ) -> Result<(), String> {
        if groups.len() == 1 {
            output.push(self.reduce_one(&groups[0])?);
        } else {
            let middle = groups.len() / 2;
            self.reduce_chunk(&groups[..middle], output)?;
            self.reduce_chunk(&groups[middle..], output)?;
        }
        Ok(())
    }

    fn reduce_chunk(
        &self,
        groups: &[Value],
        output: &mut Vec<(Value, Value)>,
    ) -> Result<(), String> {
        let request = ReduceGroupsRequest {
            groups,
            op: "reduce_groups",
        };
        let mut response = match self.call_inner("reduce_groups", &request) {
            Ok(response) => response,
            Err(CallError::Capacity(_)) => return self.split_groups(groups, output),
            Err(error) => return Err(error.message()),
        };
        if response == json!({"split":true}) {
            return self.split_groups(groups, output);
        }
        let rows = match response
            .as_object_mut()
            .filter(|object| object.len() == 1)
            .and_then(|object| object.remove("groups"))
        {
            Some(Value::Array(rows)) if rows.len() == groups.len() => rows,
            _ => {
                return Err(
                    "reduce_groups must return one state/result per group or an exact split signal"
                        .into(),
                );
            }
        };
        for (mut row, input) in rows.into_iter().zip(groups) {
            let new_group = input.get("state").is_none();
            let object = row
                .as_object_mut()
                .filter(|object| object.len() == if new_group { 3 } else { 2 })
                .filter(|object| object.contains_key("identity") == new_group)
                .ok_or(
                    "A reduced group must contain state/result and identity only for a new group",
                )?;
            let state = object
                .remove("state")
                .ok_or("A reduced group requires state")?;
            let result = object
                .remove("result")
                .ok_or("A reduced group requires result")?;
            output.push((state, result));
        }
        Ok(())
    }
}

// Transport levels must not shrink the legacy per-response data depth budget.
// Shape validation in reduce_chunk rejects any other success payload.
fn validate_group_response(envelope: &Value) -> Result<(), String> {
    let Some(top) = envelope.as_object() else {
        return validate_response_json(envelope, 0);
    };
    let Some(ok_obj) = top.get("ok").and_then(Value::as_object) else {
        return validate_response_json(envelope, 0);
    };
    let Some(groups) = ok_obj.get("groups").and_then(Value::as_array) else {
        return validate_response_json(envelope, 0);
    };
    for group in groups {
        if let Some(obj) = group.as_object() {
            for (key, value) in obj {
                if matches!(key.as_str(), "identity" | "state" | "result") {
                    validate_response_json(value, 1)?;
                } else {
                    validate_response_json(value, 3)?;
                }
            }
        } else {
            validate_response_json(group, 3)?;
        }
    }
    // Validate sibling/unknown fields in place so malformed responses cannot hide
    // invalid values without cloning the entire envelope.
    for (key, value) in top {
        if key != "ok" {
            validate_response_json(value, 1)?;
        }
    }
    for (key, value) in ok_obj {
        if key != "groups" {
            validate_response_json(value, 2)?;
        }
    }
    Ok(())
}

// serde_json converts integers outside i64/u64 to doubles, losing the spelling
// needed to distinguish a JS round-trip representation from a rounded integer.
// Check the original tokens and leave syntax validation to serde_json.
fn validate_guest_integers(raw: &[u8]) -> Result<(), String> {
    let mut at = 0;
    while at < raw.len() {
        match raw[at] {
            b'"' => {
                at += 1;
                while let Some(&byte) = raw.get(at) {
                    at += 1;
                    match byte {
                        b'"' => break,
                        b'\\' => at += 1,
                        _ => {}
                    }
                }
            }
            b'-' | b'0'..=b'9' => {
                let start = at;
                at += usize::from(raw[at] == b'-');
                let digits = at;
                while raw.get(at).is_some_and(u8::is_ascii_digit) {
                    at += 1;
                }
                if matches!(raw.get(at), Some(b'.' | b'e' | b'E')) {
                    // Fraction and exponent forms already denote doubles.
                    while matches!(
                        raw.get(at),
                        Some(b'0'..=b'9' | b'.' | b'e' | b'E' | b'+' | b'-')
                    ) {
                        at += 1;
                    }
                    continue;
                }
                if at - digits < 16 {
                    continue;
                }
                if at - digits > 309 {
                    return Err("Wasm response JSON numbers must be finite".into());
                }
                let token = std::str::from_utf8(&raw[start..at]).expect("ASCII digits");
                let number = token.parse::<f64>().map_err(|e| e.to_string())?;
                // Fixed precision spells the exact integral double even beyond
                // u128. JS serializers can instead emit its shortest decimal.
                if !number.is_finite()
                    || (ryu_js::Buffer::new().format_finite(number) != token
                        && format!("{number:.0}") != token)
                {
                    return Err(format!(
                        "Wasm response JSON integer {token} is not exactly representable as an \
                         IEEE-754 double; views must emit double-valued numbers or strings"
                    ));
                }
            }
            _ => at += 1,
        }
    }
    Ok(())
}

// Match the browser finiteJSON depth convention: the envelope starts at zero,
// and every array element/object property adds one, including primitive leaves.
fn validate_response_json(value: &Value, depth: usize) -> Result<(), String> {
    if depth > MAX_JSON_DEPTH {
        return Err(format!(
            "Wasm response JSON nesting exceeds {MAX_JSON_DEPTH}"
        ));
    }
    match value {
        Value::Number(number) if !number.as_f64().is_some_and(f64::is_finite) => {
            return Err("Wasm response JSON numbers must be finite".into());
        }
        Value::Array(values) => {
            for value in values {
                validate_response_json(value, depth + 1)?;
            }
        }
        Value::Object(values) => {
            for value in values.values() {
                validate_response_json(value, depth + 1)?;
            }
        }
        _ => {}
    }
    Ok(())
}

#[cfg(test)]
#[path = "runtime_tests.rs"]
mod tests;

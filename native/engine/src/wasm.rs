//! Shared Wasmi module validation and bounded store construction.
use wasmi::{Config, Engine, ExternType, Module, Store, StoreLimits, StoreLimitsBuilder};

pub(crate) const MAX_MODULE_BYTES: usize = 16 * 1024 * 1024;
pub(crate) const MAX_MEMORY_BYTES: usize = 16 * 1024 * 1024;
pub(crate) const MAX_MEMORY_PAGES: u64 = 256;
pub(crate) const MAX_TABLE_ELEMENTS: usize = 100_000;

/// Compile and validate an import-free Wasm module with bounded exported memory.
pub(crate) fn compile_module(bytes: &[u8], import_error: &str) -> Result<(Engine, Module), String> {
    if bytes.len() > MAX_MODULE_BYTES {
        return Err("Wasm module exceeds 16 MiB".into());
    }
    let mut config = Config::default();
    config.consume_fuel(true);
    // Lazy translation charges compilation to whichever request first calls
    // each guest function. Replay must have the same budget as live ingestion.
    config.compilation_mode(wasmi::CompilationMode::Eager);
    let engine = Engine::new(&config);
    let module = Module::new(&engine, bytes).map_err(|e| format!("Invalid Wasm module: {e}"))?;
    if module.imports().next().is_some() {
        return Err(import_error.into());
    }
    let memory = module
        .exports()
        .find(|e| e.name() == "memory")
        .ok_or("Wasm module must export memory")?;
    match memory.ty() {
        ExternType::Memory(memory) if memory.maximum().is_some_and(|n| n <= MAX_MEMORY_PAGES) => {}
        _ => return Err("Wasm memory must declare a maximum of at most 16 MiB".into()),
    }
    Ok((engine, module))
}

/// Construct a bounded, fuel-metered store for a single Wasm instance.
pub(crate) fn new_store(engine: &Engine, fuel: u64) -> Result<Store<StoreLimits>, String> {
    let limits = StoreLimitsBuilder::new()
        .memory_size(MAX_MEMORY_BYTES)
        .instances(1)
        .memories(1)
        .tables(1)
        .table_elements(MAX_TABLE_ELEMENTS)
        .build();
    let mut store: Store<StoreLimits> = Store::new(engine, limits);
    store.limiter(|limits| limits);
    store.set_fuel(fuel).map_err(|e| e.to_string())?;
    Ok(store)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn first_and_repeated_calls_pay_the_same_fuel_on_fresh_stores() {
        let bytes = wat::parse_str(
            r#"(module
                (memory (export "memory") 1 1)
                (func (export "input_ptr") (result i32) i32.const 42))"#,
        )
        .unwrap();
        let (engine, module) = compile_module(&bytes, "unexpected imports").unwrap();
        let run = || {
            let mut store = new_store(&engine, 1_000_000).unwrap();
            let instance = wasmi::Instance::new(&mut store, &module, &[]).unwrap();
            let input_ptr = instance
                .get_typed_func::<(), i32>(&store, "input_ptr")
                .unwrap();
            assert_eq!(input_ptr.call(&mut store, ()).unwrap(), 42);
            store.get_fuel().unwrap()
        };
        assert_eq!(run(), run());
    }
}

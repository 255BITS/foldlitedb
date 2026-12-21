// Order-sensitive fan-out view for differential tests; its build is committed as
// tests/fixtures/trace_view.{wasm,json} and checked by views/test/modules.test.mjs.
//   npm run build:view -- test/fixtures/trace_view.ts --out-dir <output-directory>
// {emit:[[key,value],...]} emits literally; {repeat:n,prefix:p,value:v} emits n
// keys p0..p(n-1). State keeps every contribution, so any reordering, loss or
// duplication across batch, chunk or host boundaries is visible.
import { JSON, View, Emission, object, numeric, number, dispatch } from "../../assembly/sdk";
export { abi_version, input_ptr, input_capacity, output_ptr } from "../../assembly/sdk";

class Trace extends View {
  constructor() { super("trace", false, "1", "1", true); }

  map(document: JSON.Value): Emission[] {
    const out: Emission[] = [];
    const doc = object(document);
    if (doc == null) return out;
    const emit = doc.get("emit");
    if (emit != null && emit.type == JSON.Types.Array) {
      const pairs = emit.get<JSON.Arr>();
      for (let i = 0; i < pairs.length; i++) {
        const pair = pairs.at(i);
        if (pair.type != JSON.Types.Array || pair.get<JSON.Arr>().length != 2) continue;
        out.push(new Emission(pair.get<JSON.Arr>().at(0), pair.get<JSON.Arr>().at(1)));
      }
    }
    const repeat = doc.get("repeat");
    const prefix = doc.get("prefix");
    const value = doc.get("value");
    if (numeric(repeat) && prefix != null && prefix.type == JSON.Types.String && value != null) {
      const count = <i32>number(repeat!);
      for (let i = 0; i < count; i++) {
        out.push(new Emission(JSON.Value.from(prefix.get<string>() + i.toString()), value));
      }
    }
    return out;
  }

  identity(): JSON.Value { return JSON.Value.from(new JSON.Arr()); }

  add(state: JSON.Value, values: JSON.Arr): JSON.Value {
    if (state.type != JSON.Types.Array) return this.fail("Trace state must be an array");
    const trace = state.get<JSON.Arr>();
    for (let i = 0; i < values.length; i++) {
      const value = values.at(i);
      if (value.type == JSON.Types.String && value.get<string>() == "reject") return this.fail("Rejected contribution");
      trace.push(value);
    }
    return state;
  }

  finalize(state: JSON.Value): JSON.Value {
    if (state.type != JSON.Types.Array) return this.fail("Trace state must be an array");
    const trace = state.get<JSON.Arr>();
    const out = new JSON.Obj();
    out.set<i32>("count", trace.length);
    out.set<JSON.Value>("last", trace.length ? trace.at(trace.length - 1) : JSON.Value.empty());
    return JSON.Value.from(out);
  }
}

const view = new Trace();
export function execute(length: i32): i32 { return dispatch(view, length); }

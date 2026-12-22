/* Portable view ABI v1. Maps and reductions execute exclusively in WebAssembly. */
const encoder = new TextEncoder();
const decoder = new TextDecoder('utf-8', {fatal: true});
export class ViewError extends Error {}
class ViewCapacityError extends ViewError {}
export const MAX_REQUEST_BYTES = 262144;
export const MAX_MEMORY_BYTES = 16 * 1024 * 1024;
function unicode(value) {
  if (typeof value.isWellFormed === 'function') {
    if (!value.isWellFormed()) throw new ViewError('JSON strings must contain well-formed Unicode');
    return;
  }
  for (let i = 0; i < value.length; i++) {
    const unit = value.charCodeAt(i);
    if (unit >= 0xd800 && unit <= 0xdbff) {
      const next = value.charCodeAt(++i);
      if (!(next >= 0xdc00 && next <= 0xdfff)) throw new ViewError('JSON strings must contain well-formed Unicode');
    } else if (unit >= 0xdc00 && unit <= 0xdfff) throw new ViewError('JSON strings must contain well-formed Unicode');
  }
}
export function finiteJSON(value, depth = 0) {
  if (depth > 64) throw new ViewError('JSON nesting exceeds 64');
  if (typeof value === 'string') { unicode(value); return; }
  if (value === null || typeof value === 'boolean') return;
  if (typeof value === 'number' && Number.isFinite(value)) return;
  if (Array.isArray(value)) {
    for (let i = 0; i < value.length; i++) {
      if (!Object.hasOwn(value, i)) throw new ViewError('Sparse arrays are not finite JSON');
      finiteJSON(value[i], depth + 1);
    }
    return;
  }
  if (value && Object.getPrototypeOf(value) === Object.prototype) {
    for (const key of Object.keys(value)) { unicode(key); finiteJSON(value[key], depth + 1); }
    return;
  }
  throw new ViewError('Expected finite JSON values');
}
// Data budgets are measured from each payload/state/key, independent of the
// transport's request, document-record, and batch-array wrappers.
function jsonFields(value, visit) {
  if (!value || Object.getPrototypeOf(value) !== Object.prototype) throw new ViewError('Expected a JSON request object');
  for (const key of Object.keys(value)) { unicode(key); visit(key, value[key]); }
}
function jsonElements(value, visit) {
  if (!Array.isArray(value)) { finiteJSON(value); return; }
  for (let i = 0; i < value.length; i++) {
    if (!Object.hasOwn(value, i)) throw new ViewError('Sparse arrays are not finite JSON');
    visit(value[i]);
  }
}
export function abiRequestJSON(request) {
  jsonFields(request, (key, value) => {
    if (key === 'groups' && request.op === 'reduce_groups') jsonElements(value, group => jsonFields(group, (field, child) => {
      if (field === 'values') jsonElements(child, value => finiteJSON(value));
      else finiteJSON(child);
    }));
    else if (key === 'documents' || key === 'values') jsonElements(value, child => finiteJSON(child));
    else finiteJSON(value);
  });
}
// Validate on both sides of the worker boundary so a cached older worker
// cannot silently ignore a selector on the unfiltered changes operation.
export const SELECTOR_FIELDS = Object.freeze(['key', 'start_key', 'end_key', 'prefix']);
const CHANGE_OPTIONS = new Set(['op', 'id', 'since', 'limit']); // id belongs to the worker transport
const FILTERED_CHANGE_OPTIONS = new Set([...CHANGE_OPTIONS, ...SELECTOR_FIELDS, 'inclusive_start', 'inclusive_end', 'scan_limit']);
export function databaseRequestJSON(request) {
  jsonFields(request, (key, value) => {
    if (request.op === 'changes' && !CHANGE_OPTIONS.has(key)) throw new ViewError(`Unsupported option ${key} for changes (use filtered_changes to select keys)`);
    if (request.op === 'filtered_changes' && !FILTERED_CHANGE_OPTIONS.has(key)) throw new ViewError(`Unsupported option ${key} for filtered_changes`);
    if (key === 'documents') jsonElements(value, record => jsonFields(record, (_, child) => finiteJSON(child)));
    else if (key === 'request' && request.op === 'view') abiRequestJSON(value);
    else finiteJSON(value);
  });
}
export function canonicalValidated(value) {
  if (Array.isArray(value)) return '[' + value.map(canonicalValidated).join(',') + ']';
  if (value !== null && typeof value === 'object') {
    return '{' + Object.keys(value).sort().map(k => JSON.stringify(k) + ':' + canonicalValidated(value[k])).join(',') + '}';
  }
  return JSON.stringify(value);
}
export function canonical(value) {
  finiteJSON(value);
  return canonicalValidated(value);
}

// Query order is distinct from canonical JSON identity. Keep strings in Unicode
// scalar order in both hosts; JavaScript's default string order uses UTF-16.
export function scalarCompare(left, right) {
  if (left === right) return 0;
  let i = 0, j = 0;
  const leftLen = left.length, rightLen = right.length;
  while (i < leftLen && j < rightLen) {
    const a = left.codePointAt(i), b = right.codePointAt(j);
    if (a !== b) return a - b;
    const step = a > 0xffff ? 2 : 1;
    i += step;
    j += step;
  }
  return i < leftLen ? 1 : j < rightLen ? -1 : 0;
}
function keyType(value) {
  if (value === null) return 0;
  if (typeof value === 'boolean') return 1;
  if (typeof value === 'number') return 2;
  if (typeof value === 'string') return 3;
  return Array.isArray(value) ? 4 : 5;
}
// Callers validate finite JSON before comparing. Objects compare their members
// in scalar-sorted name order, independently of insertion/property enumeration.
export function compareKeys(left, right) {
  const kind = keyType(left), other = keyType(right);
  if (kind !== other) return kind - other;
  if (kind === 0) return 0;
  if (kind === 1 || kind === 2) return left < right ? -1 : left > right ? 1 : 0;
  if (kind === 3) return scalarCompare(left, right);
  if (kind === 4) {
    for (let i = 0; i < Math.min(left.length, right.length); i++) {
      const difference = compareKeys(left[i], right[i]);
      if (difference) return difference;
    }
    return left.length - right.length;
  }
  const a = Object.keys(left).sort(scalarCompare), b = Object.keys(right).sort(scalarCompare);
  for (let i = 0; i < Math.min(a.length, b.length); i++) {
    const difference = scalarCompare(a[i], b[i]) || compareKeys(left[a[i]], right[b[i]]);
    if (difference) return difference;
  }
  return a.length - b.length;
}
const SHA256_K = Uint32Array.of(
  0x428a2f98,0x71374491,0xb5c0fbcf,0xe9b5dba5,0x3956c25b,0x59f111f1,0x923f82a4,0xab1c5ed5,
  0xd807aa98,0x12835b01,0x243185be,0x550c7dc3,0x72be5d74,0x80deb1fe,0x9bdc06a7,0xc19bf174,
  0xe49b69c1,0xefbe4786,0x0fc19dc6,0x240ca1cc,0x2de92c6f,0x4a7484aa,0x5cb0a9dc,0x76f988da,
  0x983e5152,0xa831c66d,0xb00327c8,0xbf597fc7,0xc6e00bf3,0xd5a79147,0x06ca6351,0x14292967,
  0x27b70a85,0x2e1b2138,0x4d2c6dfc,0x53380d13,0x650a7354,0x766a0abb,0x81c2c92e,0x92722c85,
  0xa2bfe8a1,0xa81a664b,0xc24b8b70,0xc76c51a3,0xd192e819,0xd6990624,0xf40e3585,0x106aa070,
  0x19a4c116,0x1e376c08,0x2748774c,0x34b0bcb5,0x391c0cb3,0x4ed8aa4a,0x5b9cca4f,0x682e6ff3,
  0x748f82ee,0x78a5636f,0x84c87814,0x8cc70208,0x90befffa,0xa4506ceb,0xbef9a3f7,0xc67178f2);
export function sha256Hex(data) {
  const input = ArrayBuffer.isView(data)
    ? new Uint8Array(data.buffer, data.byteOffset, data.byteLength) : new Uint8Array(data);
  const padded = new Uint8Array(((input.length + 9 + 63) >>> 6) << 6);
  padded.set(input); padded[input.length] = 0x80;
  const block = new DataView(padded.buffer);
  block.setUint32(padded.length - 8, Math.floor(input.length / 0x20000000));
  block.setUint32(padded.length - 4, (input.length % 0x20000000) * 8);
  const w = new Uint32Array(64);
  let h0=0x6a09e667,h1=0xbb67ae85,h2=0x3c6ef372,h3=0xa54ff53a;
  let h4=0x510e527f,h5=0x9b05688c,h6=0x1f83d9ab,h7=0x5be0cd19;
  for (let at = 0; at < padded.length; at += 64) {
    for (let i = 0; i < 16; i++) w[i] = block.getUint32(at + i * 4);
    for (let i = 16; i < 64; i++) {
      const x = w[i-15], y = w[i-2];
      const s0 = ((x>>>7)|(x<<25)) ^ ((x>>>18)|(x<<14)) ^ (x>>>3);
      const s1 = ((y>>>17)|(y<<15)) ^ ((y>>>19)|(y<<13)) ^ (y>>>10);
      w[i] = (w[i-16] + s0 + w[i-7] + s1) >>> 0;
    }
    let a=h0,b=h1,c=h2,d=h3,e=h4,f=h5,g=h6,h=h7;
    for (let i = 0; i < 64; i++) {
      const S1 = ((e>>>6)|(e<<26)) ^ ((e>>>11)|(e<<21)) ^ ((e>>>25)|(e<<7));
      const t1 = (h + S1 + ((e & f) ^ (~e & g)) + SHA256_K[i] + w[i]) >>> 0;
      const S0 = ((a>>>2)|(a<<30)) ^ ((a>>>13)|(a<<19)) ^ ((a>>>22)|(a<<10));
      const t2 = (S0 + ((a & b) ^ (a & c) ^ (b & c))) >>> 0;
      h=g; g=f; f=e; e=(d+t1)>>>0; d=c; c=b; b=a; a=(t1+t2)>>>0;
    }
    h0=(h0+a)>>>0; h1=(h1+b)>>>0; h2=(h2+c)>>>0; h3=(h3+d)>>>0;
    h4=(h4+e)>>>0; h5=(h5+f)>>>0; h6=(h6+g)>>>0; h7=(h7+h)>>>0;
  }
  return [h0,h1,h2,h3,h4,h5,h6,h7].map(v => v.toString(16).padStart(8, '0')).join('');
}
export async function moduleDigest(binary) {
  const subtle = globalThis.crypto?.subtle;
  if (subtle) {
    try {
      return [...new Uint8Array(await subtle.digest('SHA-256', binary))]
        .map(v => v.toString(16).padStart(2, '0')).join('');
    } catch (error) { /* Web Crypto refused; the portable digest below is authoritative. */ }
  }
  try { return sha256Hex(binary); }
  catch (error) {
    throw new ViewError(`Cannot compute the bundled reducer digest: ${error.message || error}`);
  }
}
/* Reject an unbounded memory before instantiation. The browser API does not expose
   declared limits, so read the standard Wasm memory section directly. */
function memoryLimits(binary) {
  const bytes = new Uint8Array(binary); let at = 8;
  const uint = () => {
    let value = 0, factor = 1;
    for (let i = 0; i < 5; i++) {
      if (at >= bytes.length) throw new ViewError('Truncated WebAssembly module');
      const byte = bytes[at++]; value += (byte & 127) * factor;
      if (!(byte & 128)) {
        if (value > 0xffffffff) throw new ViewError('Invalid WebAssembly integer');
        return value;
      }
      factor *= 128;
    }
    throw new ViewError('Invalid WebAssembly integer');
  };
  let found = false;
  while (at < bytes.length) {
    const section = bytes[at++], length = uint(), end = at + length;
    if (end > bytes.length) throw new ViewError('Truncated WebAssembly section');
    if (section === 5) {
      if (found || uint() !== 1 || uint() !== 1) throw new ViewError('View must declare one bounded, unshared memory');
      const minimum = uint(), maximum = uint();
      if (minimum > maximum || maximum > 256) throw new ViewError('View memory exceeds 16 MiB');
      found = true;
    }
    if (section === 4) {
      const count = uint();
      if (count > 1) throw new ViewError('View may declare at most one bounded table');
      if (count) {
        const element = bytes[at++];
        if ((element !== 0x70 && element !== 0x6f) || uint() !== 1) throw new ViewError('View must declare a bounded table');
        const minimum = uint(), maximum = uint();
        if (minimum > maximum || maximum > 100000) throw new ViewError('View table exceeds 100000 elements');
      }
    }
    at = end;
  }
  if (!found) throw new ViewError('View must declare a bounded memory');
}

function validateGuestIntegers(text) {
  let at = 0;
  while (at < text.length) {
    const ch = text.charCodeAt(at);
    if (ch === 0x22) {
      at++;
      while (at < text.length) {
        const inner = text.charCodeAt(at++);
        if (inner === 0x5c) at++;
        else if (inner === 0x22) break;
      }
      continue;
    }
    if (ch === 0x2d || (ch >= 0x30 && ch <= 0x39)) {
      const start = at;
      if (ch === 0x2d) at++;
      while (at < text.length && text.charCodeAt(at) >= 0x30 && text.charCodeAt(at) <= 0x39) at++;
      let isFloat = false;
      if (at < text.length && text.charCodeAt(at) === 0x2e) {
        isFloat = true;
        at++;
        while (at < text.length && text.charCodeAt(at) >= 0x30 && text.charCodeAt(at) <= 0x39) at++;
      }
      if (at < text.length && (text.charCodeAt(at) === 0x65 || text.charCodeAt(at) === 0x45)) {
        isFloat = true;
        at++;
        if (at < text.length && (text.charCodeAt(at) === 0x2b || text.charCodeAt(at) === 0x2d)) at++;
        while (at < text.length && text.charCodeAt(at) >= 0x30 && text.charCodeAt(at) <= 0x39) at++;
      }
      const digits = at - start - (ch === 0x2d ? 1 : 0);
      if (!isFloat && digits >= 16) {
        // A finite double has at most 309 integer digits. Bound BigInt work
        // before comparing the exact value and the shortest JS spelling.
        if (digits > 309) throw new ViewError('Wasm response JSON numbers must be finite');
        const token = text.slice(start, at);
        const num = Number(token);
        if (!Number.isFinite(num) || (String(num) !== token && BigInt(num) !== BigInt(token))) {
          throw new ViewError(`Wasm response JSON integer ${token} is not exactly representable as an IEEE-754 double; views must emit double-valued numbers or strings`);
        }
      }
      continue;
    }
    at++;
  }
}

export class ViewModule {
  static async load(base = new URL('./', import.meta.url), name = 'metrics') {
    if (!/^[a-zA-Z0-9_.-]+$/.test(name)) throw new ViewError('Invalid module name');
    const response = await fetch(new URL(`${name}.json`, base));
    if (!response.ok) throw new ViewError('Cannot load view manifest');
    const spec = await response.json();
    if (typeof spec.module !== 'string' || !/^[a-zA-Z0-9_.-]+\.wasm$/.test(spec.module)) throw new ViewError('Invalid view module filename');
    const binary = await fetch(new URL(spec.module, base));
    if (!binary.ok) throw new ViewError('Cannot load view module');
    return ViewModule.fromBytes(await binary.arrayBuffer(), spec);
  }
  static async fromBytes(bytes, spec) {
    const binary = bytes instanceof ArrayBuffer ? bytes.slice(0)
      : ArrayBuffer.isView(bytes) ? bytes.buffer.slice(bytes.byteOffset, bytes.byteOffset + bytes.byteLength) : null;
    if (!binary || binary.byteLength > MAX_MEMORY_BYTES) throw new ViewError('Invalid or oversized view binary');
    finiteJSON(spec);
    if (spec.abi !== 1 || !/^[a-f0-9]{64}$/.test(spec.sha256)) throw new ViewError('Unsupported view manifest');
    if (await moduleDigest(binary) !== spec.sha256) throw new ViewError('View module digest mismatch');
    memoryLimits(binary);
    const module = await WebAssembly.compile(binary);
    if (WebAssembly.Module.imports(module).length) throw new ViewError('View must have no host imports');
    const instance = await WebAssembly.instantiate(module, {}), exports = instance.exports;
    for (const name of ['abi_version', 'input_ptr', 'input_capacity', 'output_ptr', 'execute']) {
      if (typeof exports[name] !== 'function') throw new ViewError(`Missing view export: ${name}`);
    }
    if (!(exports.memory instanceof WebAssembly.Memory) || exports.abi_version() !== 1 || exports.input_capacity() !== MAX_REQUEST_BYTES) throw new ViewError('Unsupported view ABI');
    const view = new ViewModule(exports, JSON.parse(JSON.stringify(spec)), module);
    const descriptor = view.request({op: 'descriptor'});
    if (!descriptor || descriptor.abi !== 1 || typeof descriptor.name !== 'string' || !descriptor.name || typeof descriptor.version !== 'string' || !descriptor.version || typeof descriptor.state_version !== 'string' || !descriptor.state_version || typeof descriptor.mergeable !== 'boolean' || (Object.hasOwn(descriptor, 'reduce_groups') && typeof descriptor.reduce_groups !== 'boolean')) throw new ViewError('Invalid view descriptor');
    if (canonical(descriptor) !== canonical(spec.descriptor)) throw new ViewError('View descriptor does not match manifest');
    view.descriptor = descriptor;
    return view;
  }
  constructor(exports, spec, module) { this.exports = exports; this.spec = spec; this.module = module; }
  request(request) {
    abiRequestJSON(request);
    const encoded = encoder.encode(JSON.stringify(request));
    if (encoded.length > MAX_REQUEST_BYTES) throw new ViewCapacityError('Request exceeds 262144 bytes');
    let envelope;
    try {
      // State crosses only the explicit JSON ABI. A fresh instance prevents hidden
      // guest globals from making browser and native replay behave differently.
      this.exports = new WebAssembly.Instance(this.module, {}).exports;
      if (this.exports.memory.buffer.byteLength > MAX_MEMORY_BYTES) throw new ViewError('View memory exceeds 16 MiB');
      const pointer = this.exports.input_ptr(), outputPointer = this.exports.output_ptr();
      if (!Number.isInteger(pointer) || pointer < 0 || pointer + MAX_REQUEST_BYTES > this.exports.memory.buffer.byteLength || !Number.isInteger(outputPointer) || outputPointer < 0 || outputPointer + MAX_REQUEST_BYTES > this.exports.memory.buffer.byteLength || !(pointer + MAX_REQUEST_BYTES <= outputPointer || outputPointer + MAX_REQUEST_BYTES <= pointer)) throw new ViewError('View needs bounded, disjoint input and output buffers');
      new Uint8Array(this.exports.memory.buffer, pointer, encoded.length).set(encoded);
      const length = this.exports.execute(encoded.length), output = this.exports.output_ptr();
      if (!Number.isInteger(length) || length < 1 || length > MAX_REQUEST_BYTES) throw new ViewError('Invalid view response length');
      if (!Number.isInteger(output) || output < 0 || output + MAX_REQUEST_BYTES > this.exports.memory.buffer.byteLength || !(pointer + MAX_REQUEST_BYTES <= output || output + MAX_REQUEST_BYTES <= pointer)) throw new ViewError('View output buffer must be bounded and disjoint from input');
      if (this.exports.memory.buffer.byteLength > MAX_MEMORY_BYTES) throw new ViewError('View memory exceeds 16 MiB');
      const rawResponse = decoder.decode(new Uint8Array(this.exports.memory.buffer, output, length));
      validateGuestIntegers(rawResponse);
      envelope = JSON.parse(rawResponse);
      if (request.op === 'reduce_groups' && Array.isArray(envelope?.ok?.groups)) {
        for (const group of envelope.ok.groups) {
          if (Object.hasOwn(group, 'identity')) finiteJSON(group.identity, 1);
          finiteJSON(group?.state, 1); finiteJSON(group?.result, 1);
        }
        finiteJSON({...envelope, ok: {...envelope.ok, groups: []}});
      } else finiteJSON(envelope);
    } catch (error) {
      throw new ViewError(`View execution failed: ${error.message || error}`);
    }
    if (!envelope || typeof envelope !== 'object' || Array.isArray(envelope) || Object.keys(envelope).length !== 1) throw new ViewError('Invalid view response envelope');
    if (typeof envelope.error === 'string') throw new ViewError(envelope.error);
    if (!Object.hasOwn(envelope, 'ok')) throw new ViewError('Invalid view response envelope');
    return envelope.ok;
  }
  reduceGroups(groups) {
    const legacy = group => {
      const state = this.add(Object.hasOwn(group, 'state') ? group.state : this.identity(), group.values);
      return {state, result: this.finalize(state)};
    };
    if (this.descriptor.reduce_groups !== true) return groups.map(legacy);
    const output = [];
    const split = chunk => {
      if (chunk.length === 1) output.push(legacy(chunk[0]));
      else { const middle = Math.floor(chunk.length / 2); reduce(chunk.slice(0, middle)); reduce(chunk.slice(middle)); }
    };
    const reduce = chunk => {
      let response;
      try { response = this.request({op: 'reduce_groups', groups: chunk}); }
      catch (error) {
        if (error instanceof ViewCapacityError) { split(chunk); return; }
        throw error;
      }
      if (response && Object.keys(response).length === 1 && response.split === true) { split(chunk); return; }
      if (!response || Object.getPrototypeOf(response) !== Object.prototype || Object.keys(response).length !== 1 || !Array.isArray(response.groups) || response.groups.length !== chunk.length) throw new ViewError('reduce_groups must return one state/result per group or an exact split signal');
      for (let index = 0; index < response.groups.length; index++) {
        const row = response.groups[index], newGroup = !Object.hasOwn(chunk[index], 'state');
        if (!row || Object.getPrototypeOf(row) !== Object.prototype || Object.keys(row).length !== (newGroup ? 3 : 2) || Object.hasOwn(row, 'identity') !== newGroup || !Object.hasOwn(row, 'state') || !Object.hasOwn(row, 'result')) throw new ViewError('A reduced group must contain state/result and identity only for a new group');
        output.push({state: row.state, result: row.result});
      }
    };
    for (let index = 0; index < groups.length; index += 32) reduce(groups.slice(index, index + 32));
    return output;
  }
  map(documents) { return this.request({op: 'map', documents}); }
  identity() { return this.request({op: 'identity'}); }
  add(state, values) { return this.request({op: 'add', state, values}); }
  finalize(state) { return this.request({op: 'finalize', state}); }
  merge(left, right) { return this.request({op: 'merge', left, right}); }
}

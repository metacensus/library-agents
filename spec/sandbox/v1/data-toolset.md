# Data Toolset

## Scope

- Moves whole files between the store and the sandbox, named by reference, so the model never reads bytes in order to name them
- Offered with Filesystem and Command, which read and write what it fetches
- Stateless: reads Command Toolset's persisted cwd from the Session's `"cwd"`, never changes it
- Out of scope: listing or searching the store; a reference the charter does not write

## Ontology

- **Reference:** a string naming data, as the Agent's charter writes it; the application gives it meaning
- **Resolver:** the application's `sandbox.v1.Resolvers`, mapping a reference to an object and a deposit to a key; the two applications differ only in it, one resolving to rows and one to repository artifacts
- **Object:** a key in the store, with its sha256 and size

## Toolset

Notation: as in `filesystem-toolset.md`. `Path` resolves against the persisted cwd before any activity sees it.

### fetch

```
fetch(ref: string, path: Path) -> {output: string}
```

- **What:** bring the object a reference names into the sandbox at `path`
- **Class:** write
- **Underlying:** `Resolve(ref)`, then `Grant(key, read)`, on the definition's queue; then `Fetch(url, path, sha256, size)` on the sandbox's
- **Axes:**
  - `path` is replaced whole, only once the object's size and sha256 match, as `Fetch` says
  - `output`: `[fetched rows/2026 to /workspace/in.csv, 4 bytes]`

### deposit

```
deposit(path: Path) -> {output: string}
```

- **What:** store a sandbox file whole
- **Class:** write
- **Underlying:** `Place(path)`, then `Grant(key, write)`, on the definition's queue; then `Deposit(path, url, key)` on the sandbox's
- **Axes:**
  - the resolver names the key; the model never does
  - `output`: `[deposited /workspace/out.csv as runs/op-1/out.csv, 4 bytes, sha256 <hex>]`, the key what a later reference may name

## Conventions

- The definition supplies its resolver as `agent.Data(queue)`: `queue` is where the application's worker registers `Resolvers` and `Grants`, its store credential with them; empty is the Operant's own queue
- The resolver reads the asking Operant from its activity info, so it may resolve a reference against that Operant's charter
- A sandbox type lists `data` in `SANDBOX_TYPE_<NAME>_TOOLSETS` where its sidecar reaches the store, as chart `sealed`'s does once `SANDBOX_STORE_ADDRESS` is set; every sidecar registers `Fetch` and `Deposit`
- Errors: the resolver's non-retryable `ApplicationError` refuses the call, granting nothing, and reaches the model as `ToolOutput.error = true` with its message, as a refusal from `Fetch` or `Deposit` does

## Orchestration

- Three activities per call, each recorded, so the resolver may read anything and the workflow stays deterministic
- History holds references, keys, URLs, digests and sizes, never the bytes

# Data Toolset

## Scope

- Moves whole files between the store and the sandbox, named by reference, so the model never reads bytes in order to name them
- Offered with Filesystem and Command, which read and write what it fetches
- Stateless: reads Command Toolset's persisted cwd from the Session's `"cwd"`, never changes it
- Out of scope: listing or searching the store; a reference the charter does not write

## Ontology

- **Reference:** a string naming data, as the Agent's charter writes it; the application gives it meaning
- **Resolver:** the application's `sandbox.v1.Resolvers`, mapping a reference to an object and a deposit to a key
- **Object:** a key in the store, with its sha256 and size
- **Scope:** a pattern over keys, `/`-separated segments: a key's own segment (`[A-Za-z0-9_~-][A-Za-z0-9._~-]*`) matches itself, `*` any one segment, and `**`, only last, one or more. `papers/*` matches `papers/p-17.pdf` but not `papers/a/b.pdf`; `runs/op-1/**` any key below `runs/op-1/`. Any other pattern, as `p-*.pdf` or `**/x`, is malformed and matches no key, and `Register` refuses it in a blob `Access`. Blob's `Stage` matches in workflow code, so a change to the grammar goes behind a version check in `Stage`

## Toolset

Notation: as in `filesystem-toolset.md`. `Path` resolves against the persisted cwd before any activity sees it.

### fetch

```
fetch(ref: string, path: Path) -> {output: string}
```

- **What:** bring the object a reference names into the sandbox at `path`
- **Class:** write
- **Underlying:** `Resolve(ref)`, then `Grant(key, read, scopes)`, on the definition's queue; then `Fetch(url, path, sha256, size)` on the sandbox's
- **Axes:**
  - `path` is replaced whole, only once the object's size and sha256 match, as `Fetch` says
  - `output`: `[fetched rows/2026 to /workspace/in.csv, 4 bytes]`

### deposit

```
deposit(path: Path) -> {output: string}
```

- **What:** store a sandbox file whole
- **Class:** write
- **Underlying:** `Place(path)`, then `Grant(key, write, scopes)`, on the definition's queue; then `Deposit(path, url, key)` on the sandbox's
- **Axes:**
  - the resolver names the key; the model never does
  - `output`: `[deposited /workspace/out.csv as runs/op-1/out.csv, 4 bytes, sha256 <hex>]`, the key what a later reference may name

## Conventions

- The definition supplies its resolver as `agent.Data(queue)`: `queue` is where the application's worker registers `Resolvers` and `Grants`, its store credential with them; empty is the Operant's own queue. Its `Grant` calls carry no scopes, so `queue`'s `grant.S3` leaves `RequireScopes` unset
- An Operant whose grant holds kind `blob` lists `blob.Kind(queue)` in its `Data`, on the same `queue`: `Tools` offers `agent.DataWithin(queue, read, write)`, `fetch` where the grant holds a `Read` scope on request and `deposit` where it holds a `Write` one, and `Stage` places a recorded asset by `Resolve`, `Grant` and `Fetch`, refusing a key outside its set's `Read` scopes before `Grant`. Neither shows the Agent a scope
- The resolver maps references and paths to keys, and never passes `ref` or `path` through as a key; `grant.S3` is the authority over which keys a granted run reaches, refusing a key that matches none of the scopes a `Grant` call carries with the non-retryable `CODE_PERMISSION_DENIED` `read of key "<key>" is outside the run's grant`, or `write of`, naming the call and never a scope. With `RequireScopes`, `grant.S3` refuses a call that carries no scope with the non-retryable `CODE_PERMISSION_DENIED` `read of key "<key>" carries no scope`, or `write of`, naming the call and never a scope. A caller that sent scopes refuses a URL whose `GrantResult` is not `scoped` with the non-retryable `CODE_FAILED_PRECONDITION` `the granting worker did not check the grant's scope`, so a key-holder that ignores scopes fails closed. Each reaches the model as the call's error output, fetching or depositing nothing. `agent.GrantWithin`, which `DataWithin`'s `fetch` and `deposit` and blob's `Stage` call, refuses a call with no scopes before any `Grant`, with the non-retryable `CODE_INVALID_ARGUMENT` `a scoped grant carries no scope`: the tool call's error output, or a staging failure in `Stage`
- An application sets `RequireScopes` on the `grant.S3` of a queue that serves only `blob.Kind(queue)`, so that queue's `Grants` serve no `agent.Data` toolset. Every `Grant` that `blob` sends carries scopes: `DataWithin` and `Stage` both go through `agent.GrantWithin`, and `Stage` refuses a key outside its set's `Read` scopes before it calls `Grant`. Workflow code that acts on a blob `Access` held by custody calls `agent.GrantWithin` with that `Access`'s `Scope`, so it is served there too
- An application that keeps `agent.Data` gives it its own queue: a second worker that registers `Resolvers` and a `grant.S3` with `RequireScopes` unset, named in `agent.Data(other)`. `Resolvers` sit beside `Grants` on each queue, because both toolsets call `Resolve` and `Place` on the queue they name. The level is enforced only on the queue that requires scopes: any workflow code that names the other queue can still mint any key its credential reaches, so the application gives that key-holder a credential that reaches only what its `agent.Data` definitions may reach, and never the credential of the queue that requires scopes
- The application's `Grants` worker is upgraded to one that reads scopes before any workflow worker lists `blob.Kind`
- `Place`'s path is lexical: it chooses the key, but cannot confine what `Deposit` reads, as through a symlink
- A sandbox type lists `data` in `SANDBOX_TYPE_<NAME>_TOOLSETS` where its sidecar reaches the store, as chart `sealed`'s does once `SANDBOX_STORE_ADDRESS` is set; every sidecar registers `Fetch` and `Deposit`
- Errors: the resolver's non-retryable `ApplicationError` refuses the call, granting nothing, and reaches the model as `ToolOutput.error = true` with its message, as a refusal from `Fetch` or `Deposit` does. Any other failure of `Resolve` or `Place`, a schedule-to-start timeout included, ends the run

## Orchestration

- Three activities per call, each recorded, so the resolver may read anything and the workflow stays deterministic
- History holds references, keys, URLs, digests and sizes, never the bytes

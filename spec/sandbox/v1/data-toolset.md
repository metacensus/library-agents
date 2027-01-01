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
- The resolver maps references and paths to keys, and never passes `ref` or `path` through as a key; `grant.S3` is the authority over which keys a granted run reaches, refusing a key that matches none of the scopes a `Grant` call carries, and with `RequireScopes` a call that carries none, with the non-retryable `CODE_PERMISSION_DENIED` `read is not permitted`, or `write is not permitted`, naming neither a key nor a scope, so a refusal never shows the Agent the resolver's mapping from reference to key, or that a scope exists. Blob's `Stage` refuses a key outside its set's `Read` scopes the same way, naming the asset's `Ref` alone. A caller that sent scopes refuses a URL whose `GrantResult` is not `scoped` with the non-retryable `CODE_FAILED_PRECONDITION` `the granting worker did not check the grant's scope`, so a key-holder that ignores scopes fails closed. Each reaches the model as the call's error output, fetching or depositing nothing, under the rule below. `agent.GrantWithin`, which `DataWithin`'s `fetch` and `deposit` and blob's `Stage` call, refuses a call with no scopes before any `Grant`, with the non-retryable `CODE_INVALID_ARGUMENT` `a scoped grant carries no scope`: the tool call's error output, or a staging failure in `Stage`
- An application sets `RequireScopes` on the `grant.S3` of a queue that serves only `blob.Kind(queue)`; workflow code acting on a custody blob `Access` calls `agent.GrantWithin` with its `Scope`. A key-holder trusts the scopes each call carries, so a queue that requires scopes holds each caller only to the scopes it sends: workflow code that sends its own, such as `**`, mints any key the credential reaches
- An application that keeps `agent.Data` gives it its own queue: a second worker that registers `Resolvers` and a `grant.S3` with `RequireScopes` unset, named in `agent.Data(other)`. Each queue's credential bounds what any caller can reach, so the application gives the other queue's `grant.S3` a credential that reaches only what its `agent.Data` definitions may reach, never the credential of the queue that requires scopes
- The application's `Grants` worker is upgraded to one that reads scopes before any workflow worker lists `blob.Kind`
- `Place`'s path is lexical: it chooses the key, but cannot confine what `Deposit` reads, as through a symlink
- A sandbox type lists `data` in `SANDBOX_TYPE_<NAME>_TOOLSETS` where its sidecar reaches the store, as chart `sealed`'s does once `SANDBOX_STORE_ADDRESS` is set; every sidecar registers `Fetch` and `Deposit`
- Errors: a failure of `fetch` or `deposit`, `Resolve`, `Place`, `Grant`, `Fetch` or `Deposit` alike, a schedule-to-start timeout included, refuses the call, and the model reads its message as `ToolOutput.error = true` only where it is the refusal [staging](../../operant/v1/operant.md#grant) tells: the message of the first `ApplicationError` in the error's chain, where that is non-retryable, of type `CODE_PERMISSION_DENIED`, `CODE_NOT_FOUND`, `CODE_INVALID_ARGUMENT` or `CODE_FAILED_PRECONDITION`, and holds no scope the call carries and no `://`. Any other failure reaches the model as `the fetch call was refused` or `the deposit call was refused`, and reaches operators in full: in the refusal's cause and in one Warn line, `a data tool's call was refused`. A cancellation passes as it is. `Fetch`'s and `Deposit`'s refusals carry no advice, so each reads in a tool call and in a staging note alike

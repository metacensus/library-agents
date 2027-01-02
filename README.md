# library-agents

A Go library for running AI agents on Temporal. An Operant is one Agent harnessed to deliver one Charter: its workflow calls a model, runs the Agent's tool calls in a sandbox pod on Kubernetes, and checks the result against the Operant's gates. An application registers its Operants, picks or builds its sandbox types, and runs the library's workers beside its own. The contracts are the protos under [`proto/`](proto/README.md); the design is declared in [`twf/`](twf/).

![Columns are concerns. An application writes the top row, each arrow names the seam it writes against, and the two rows beneath are the library's API and its core.](docs/figures/architecture.svg)

![One Operant run. The workflow leases a sandbox, then each turn calls the model and runs its tool calls as activities on the sandbox's sidecar, until the Agent calls finish and the gates and After run.](docs/figures/operant-run.svg)

## Names and layout

| Name | Value |
|---|---|
| Pod label keys, published for an operator's policy to select on | `agents.metacensus.org/sandbox-id`, `agents.metacensus.org/sandbox-type` |
| Kubernetes field manager | `library-agents` |
| Default Temporal namespace (`cmd/operant`) and `SANDBOX_NAMESPACE` | `default`; an application sets its own |
| Command output marker | `\0agents:cwd=` |
| Images | `metacensus/worker-agents-sandboxes`, `metacensus/worker-agents-infra`, `metacensus/worker-agents-sidecar`, `metacensus/service-agents-codec`, `metacensus/sandbox-base` |
| Test-only images, never published | `metacensus/e2e-node`, `metacensus/e2e-plugin` |

Image names put the kind first, and name no application.

These stay as they are, so an application's configuration and workflow histories stay valid as it moves onto the module:

- Proto packages `agent.v1`, `execd.v1`, `operant.v1` and `sandbox.v1`, and with them every workflow and activity name.
- Task queues `operant`, `sandboxes`, `infra` and `sandbox-<id>`.
- Env vars `TEMPORAL_*` and `SANDBOX_*`, the sandbox types' `SANDBOX_TYPE_<NAME>_IMAGE`, `_CHART`, `_SIDECAR_IMAGE` and `_TOOLSETS` among them; a dashed type name reads its keys with `-` as `_`.
  - A type's name must be a valid label value: at most 63 characters of `[A-Za-z0-9._-]`, alphanumeric at each end. A worker refuses any other name at startup.
  - The sandboxes worker deploys and rolls back as [Upgrading](#upgrading) says.
    - A sandbox carries `agents.metacensus.org/sandbox-type` only if it started after every sandboxes worker runs a version that sets it.
  - A type leaves `SANDBOX_TYPES` only once the orchestrator has continued as new past the `sandbox-type-spec` change, and every sandbox it started before then has ended. `temporal workflow describe --workflow-id sandboxes` gives its current run's start time.
- Charts `sandbox`, `microvm` and `sealed`.
- Pod labels `app.kubernetes.io/name: sandbox`, `agents.metacensus.org/sandbox-id: <id>` and `agents.metacensus.org/sandbox-type: <type's name>` on every sandbox pod and, in charts `microvm` and `sealed`, `app.kubernetes.io/component: sandbox` or `sidecar`.

## Worker environment

Every worker reads its environment once at start, through `lib/workers/config`. A worker missing any required variable fails at start, naming each. A worker's own code reads none, and `forbidigo` refuses `os.Getenv`, `os.LookupEnv` and `os.Environ` outside that package, the local-dev CLIs and the tests.

| Variable | Read by | |
|---|---|---|
| `TEMPORAL_ADDRESS` | every worker | required, `host:port` to dial |
| `TEMPORAL_NAMESPACE` | every worker | required |
| `TEMPORAL_TASK_QUEUE` | every worker | required |
| `HEALTH_CHECK_ADDRESS` | every worker | required, `host:port` the health endpoint listens on, which also serves Prometheus metrics at `/metrics` |
| `TEMPORAL_TLS_CA_PATH`, `TEMPORAL_TLS_CERT_PATH`, `TEMPORAL_TLS_KEY_PATH`, `TEMPORAL_TLS_SERVER_NAME` | every worker | the three paths are set together or not at all |
| `EXECD_ADDRESS` | sidecar | required |
| `KUBECONFIG` | infra | in-cluster credentials where unset |
| `SANDBOX_*` | sandboxes, infra | `SANDBOX_SIDECAR_IMAGE` is required; `SANDBOX_NAMESPACE` is `default` where unset |
| `MODEL_*` | operant | as [Model providers](#model-providers) says |
| `TRANSCRIPT_*` | operant | as [Transcripts](#transcripts) says |

## Model providers

A Def names its provider and model, or names its job and leaves both empty, for the worker's model config to choose once per run and record, or names its job and a model alone, to run that model on whichever provider the config lists for it; the operant worker calls them.

- `MODEL_PROVIDERS` lists, comma-separated, the providers the worker serves. It is required.
- `MODEL_PROVIDER_<NAME>_KEY_FILE` names each one's key file, `<NAME>` upper-cased with `-` as `_`. It is required, checked readable and non-empty at startup, and read again on each call, so a rotated key takes effect without a restart. No key is read from an environment variable.
- `MODEL_PROVIDER_<NAME>_CONCURRENCY`, a positive integer, caps one worker's model calls in flight on that provider's key, so a burst of sub-runs waits for a slot and does not meet a rate limit. Unset is no cap. A call waits for a slot inside its context, and a wait the context ends fails as the context's error.
- `anthropic`, `openrouter` and `openai` are built in. `openai` serves OpenAI's models through Chat Completions, one stateless request per call, with its key sent as a bearer token; a model is named by its maker's id, as `gpt-5`, sent as it is, `effort` is sent as `reasoning_effort` (`max` as `xhigh`) and `maxOutput` as `max_completion_tokens`. A 429 of `insufficient_quota` fails, unretried, as `SpendLimit`; any other 429 and a 5xx are `Unavailable`, delayed by `Retry-After`; a 401, 403 or 404 is `RouteRejected`. Its reply names a model and no endpoint, so `served.endpoint` is empty, and a `zdr` route is sent without an option, OpenAI's retention being the account's setting. A worker serving it needs egress to `api.openai.com:443`, which the cluster's network policy for that worker allows. `openrouter` serves Anthropic's models through OpenRouter's Messages endpoint, with its key sent as a bearer token and each request held on Anthropic as the upstream, and a model is named by its maker's id, as `claude-opus-5-5`, which is sent as `anthropic/claude-opus-5.5`, or as OpenRouter names it, which is sent as it is. A key at its OpenRouter limit fails, unretried, as `SpendLimit`. A route marked `zdr` asks OpenRouter for strict zero data retention: only the route's `endpoint`, or `anthropic` where it names none, with no fallback and no data collection; a call another endpoint served, or whose reply names none, fails, unretried, as `ModelMismatch`. A second OpenRouter key is a second provider: `agent.NewOpenRouterAs("openrouter-<suffix>")`, provided to the group `providers` and listed in `MODEL_PROVIDERS` with its own key file, so a route of it can be cleared for one data class alone. Any other host serving Chat Completions is a provider the application names: `agent.NewOpenAICompatibleAs("<name>", "https://openrouter.ai/api/v1")` serves, through OpenRouter, any maker's model, named as the host names it, as `meta-llama/llama-4-maverick`. The application provides it to the group `providers` beside its own key file, as `fx.Provide(fx.Annotate(func() (*agent.OpenAI, error) { return agent.NewOpenAICompatibleAs("router", "https://openrouter.ai/api/v1") }, fx.As(new(agent.Provider)), fx.ResultTags(`group:"providers"`)))`, and lists `<name>` in `MODEL_PROVIDERS` with `MODEL_PROVIDER_<NAME>_KEY_FILE`. The constructor refuses an empty or malformed name, `anthropic`, `openai`, `openrouter` and `openrouter-<suffix>` in any case, `-` and `_` alike, and a base URL that is not https or that holds userinfo, a query or a fragment. The call posts to the base URL and `/chat/completions`, with the same request, statuses and failure classes as `openai`, and `served.model` is the model the reply names, `served.endpoint` empty; a reply naming a model other than the requested id, with an optional `-YYYY-MM-DD` snapshot suffix, fails, unretried, as `ModelMismatch`. The key goes to that host alone: a redirect is never followed and fails, unretried, as `Rejected`. A route marked `zdr` fails, unretried, as `BadRoute` before any request, since the adapter cannot know what an arbitrary host retains. A worker serving it needs egress to the base URL's `host:443`, which the cluster's network policy for that worker allows. An application adds any other provider by implementing `agent.Provider` and providing it to the fx group `providers`:

  ```go
  fx.Provide(fx.Annotate(newProvider, fx.As(new(agent.Provider)), fx.ResultTags(`group:"providers"`)))
  ```

- `MODEL_CONFIG` names the model config the worker asks which models a job may use; unset, the worker reads none, and `ChooseModel` fails, unretried, as `NoModelConfig`. A name the worker lacks, or two configs of one name, refuses startup. An application adds a config by implementing `agent.ModelConfig` and providing it to the fx group `model-configs`:

  ```go
  fx.Provide(fx.Annotate(newConfig, fx.As(new(agent.ModelConfig)), fx.ResultTags(`group:"model-configs"`)))
  ```

  `ChooseModel` records the config's routes for the job, kept to the providers the run allows, the worker serves and, where the Def's `Job.Data` names a class, the config clears for it; a job left with none fails, unretried, as `NoRoute`. Where the Def pins a model, only that model's routes are kept, by exact id, and the choice's flex is `same-model`.

  A config answers `Routes(ctx, RouteQuery)` with `Routes`, each `Route` holding `Provider`, `Model` (the maker's id, as in `claude-opus-5-5`; each adapter sends its provider's spelling), `Tier`, `Effort`, `MaxOutput`, `Timeout`, `Endpoint`, `ZDR` and `Price`. `Cleared` lists the data classes the config clears the route for. `ChooseModel` records every field but `Cleared`, so a config backed by a database or a service drives choice exactly as the file does.

  Where a run's data goes is decided once, at the choice, and clearance lives in the worker's config beside the routes: in the file today, a committed and reviewed file in the application's repository, and in any other `ModelConfig` an application provides, which supplies `Cleared` on each `Route` it answers. A Def's `Job.Data` is the class of its data, such as `confidential`; empty is none, and every route is kept. Under a class, a route not cleared for it is never recorded, the choice records the class as `data`, and a job left with no route fails, unretried, as `NoRoute`, before any call. `Job.Allow` stays the outer bound: no config edit widens it, and a later move, which reaches only a recorded route, never widens where the data goes. The worker selects it with `MODEL_CONFIG=<its Name>`.

  A run whose `flex` is not `pinned` moves to the next route of its recorded order that the flex allows when its provider fails as `Unavailable` (transport errors and timeouts included), and to one on another provider when it is refused at a spend limit, and otherwise fails as it did; each move is recorded in the choice (`current`, `moves`), so replay and revive read it and never the config ([spec](spec/operant/v1/operant.md#conventions)).
- A run keeps the provider it started with; one recorded before providers is `anthropic`, so `anthropic` stays in `MODEL_PROVIDERS` while any such run lives. A call to a provider the worker does not serve fails, unretried, as `ProviderNotServed`.
- The worker heartbeats for a provider while its call runs. A call in progress when its worker stops, at a redeploy or a crash, is made again on a live worker within about 30 seconds, and so is billed again. A call and its retries share 10 minutes, or a route's own timeout and one minute where it sets one.

### The file model config

`MODEL_CONFIG=file` selects the built-in config, which reads the YAML file `MODEL_CONFIG_FILE` names. The variable is required there, and a file that does not parse refuses startup. The file is read again on each `ChooseModel`, so an edit reaches the next run without a restart, and the choice records `sha256:` and the hex digest of the bytes read as its revision. A file edited into a refused shape fails the call, retried, until it is fixed.

`jobs` is keyed by the job type a Def names. Each job has a `flex`, one of `pinned`, `same-tier`, `same-model` or `any-capable`, and an `order` of routes, each with a `provider` and a `model`, and optionally a `tier`, `effort` (`low`, `medium`, `high`, `xhigh` or `max`), `max_output`, `timeout` (a Go duration), `endpoint`, `zdr`, `cleared` (the data classes, as `[confidential]`) and a `price` of `in`, `write`, `read` and `out`, USD per million tokens. YAML anchors let two jobs share a route. A route's effort, its `cleared` classes (each of lowercase letters, digits, `_` and `-`, none twice) and, under flex `same-tier`, its tier, which that flex compares, are checked at `ChooseModel` for every config, and a bad one fails the choice, unretried, as `BadRoute`; the file is refused at start and on read for the same. A Def's model pin overrides the config's flex with `same-model`. Any other flex, a route missing a field, an empty order or an unknown key is refused. A job the file does not hold has no routes, so its run fails, unretried, as `NoRoute`.

```yaml
jobs:
  author:
    flex: same-tier
    order:
      - {provider: anthropic, model: claude-opus-5-5, tier: frontier, effort: high}
      - {provider: anthropic, model: claude-sonnet-5-5, tier: frontier}
  check:
    flex: pinned
    order:
      - {provider: anthropic, model: claude-haiku-5-5}
```

[`lib/agent/v1/testdata/model-config.yaml`](lib/agent/v1/testdata/model-config.yaml) is a fuller example, which the tests read.

## Transcripts

The operant worker keeps each Agent's conversation as a transcript in an S3-compatible bucket, and each model call sends only what its turn added ([spec](spec/operant/v1/operant.md#conventions)).

- `TRANSCRIPT_ENDPOINT`, a scheme and host such as `https://s3.us-east-1.amazonaws.com`, and `TRANSCRIPT_BUCKET` are required; `TRANSCRIPT_REGION` is optional. The worker refuses to start without the two, or where it cannot list the bucket.
- `operant transcript <ID>` prints the conversation of an Operant's Agent as of its latest model call, one block per message by role, with tool calls and outputs, from the same `TRANSCRIPT_*` variables; it needs get and list on the bucket. A run recorded before `transcript-v1` has no transcript, and the command says so. Outside the CLI, `transcript.ReadAll(ctx, store, ref)` in `lib/transcript/v1` returns the whole conversation a `Status.transcript` ref names.
- Credentials are the ambient chain's: `AWS_ACCESS_KEY_ID` and `AWS_SECRET_ACCESS_KEY`, then `MINIO_ACCESS_KEY` and `MINIO_SECRET_KEY`, then IAM. The operant worker alone writes; it needs put, get and list on the bucket, and the worker deletes no page.
- A closed Operant's `Archive` is kept in the same bucket under `<workflow ID>/archive/`. The bucket's lifecycle rule bounds how long an archive is kept, and with it how long an Operant can be revived: `operant.Revive` needs both the record and the transcript it names.

## Chart `sealed`

A type takes it with `SANDBOX_TYPE_<NAME>_CHART=sealed`, on the default runtime. Its two pods are the sandbox pod and its sidecar pod, behind a headless Service at execd's port.

- Policy `sandbox-<id>` selects the sandbox pod for ingress and egress: it admits its own sidecar at execd's port, and lets nothing out, DNS included.
- Policy `sandbox-<id>-sidecar` selects the sidecar pod for ingress and egress: it admits nothing, and lets out only cluster DNS (`k8s-app: kube-dns`, port 53), its own sandbox pod at execd's port, Temporal's port at `SANDBOX_TEMPORAL_PEER`, and the store at `SANDBOX_STORE_ADDRESS`, `<ip or CIDR>,…:<port>`, where the sandboxes worker sets each; several IPv6 addresses go inside one bracket pair, `[fd00::1,fd00::2/64]:443`. `SANDBOX_TEMPORAL_PEER` is an IP or CIDR, or, for a Temporal in the cluster, `<namespace>/<label>=<value>,…`, the pods those labels select in that namespace. Unset, the policy lets Temporal's port out to any address, since a name matches no policy.
- The policies render before the pods. A cluster enforces them only through a CNI that enforces NetworkPolicy.
- Teardown deletes the pods, and the policies and Service once the pods are gone. What a failed or terminated run leaves, the infra worker reaps at start and every 10 minutes once its workflow has been closed for 10 minutes: its pods first, then, on a later pass, its NetworkPolicies and Service. A sandbox stays sealed until its pods are gone. A workflow its Temporal namespace no longer holds counts as closed, so a `SANDBOX_NAMESPACE` shared by two Temporal namespaces has each infra worker delete the other's live sandboxes; the deploy keeps them one to one.
- Once its pods are ready, and before any lease, execd tries three ways out from the sandbox pod: a lookup of `kubernetes.default.svc.cluster.local` through the pod's resolver, TCP to the kube API at `KUBERNETES_SERVICE_HOST:KUBERNETES_SERVICE_PORT`, and TCP to `1.1.1.1:443`. Only a timeout, refusal or unreachable network counts as blocked. If any attempt gets out, the sandbox is torn down and its workflow fails with a non-retryable `ApplicationError` of type `SandboxNotSealed`; a holder waiting on it is denied with cause `DENY_CAUSE_NOT_SEALED`, its message naming each attempt that got out. If an attempt fails any other way, or execd cannot run them, the start fails without that type.

A pod any policy allows egress is no longer sealed. A cluster's egress policy on `app.kubernetes.io/name: sandbox`, or on every pod, adds egress to `sandbox-<id>`'s deny-all and unseals the sandbox pod; a policy meant for sidecars selects `app.kubernetes.io/component: sidecar`. Where cluster DNS goes through NodeLocal DNSCache, the sidecar's lookups are answered on its node, at an address no pod selector matches, so such a policy admits that address at port 53.

## Defining an Operant

An Operant is a Go value, registered on the operant worker; [the spec](spec/operant/v1/operant.md#type) holds every field. Its `Conclude` is the stages a finish must pass, in order. This one runs its tests, then has a judge read the work:

```go
operant.Register(w, operant.Operant[*Task, *Report]{
	Name:  "report",
	Agent: agent.Def{Provider: "anthropic", Model: model, Sandbox: "container", Tools: []agent.Toolset{agent.Command, agent.Filesystem}, Prompt: agent.Prompt{Fixed: author, Charter: "{{.Scope}}"}},
	Conclude: []operant.Stage[*Task, *Report]{
		{Gates: []operant.Gate[*Task, *Report]{operant.Command[*Task, *Report]("test", "make test")}},
		{Gates: []operant.Gate[*Task, *Report]{operant.Review(operant.Reviewer[*Task, *Report]{
			Name:  "reader",
			Agent: agent.Def{Provider: "anthropic", Model: model, Tools: []agent.Toolset{agent.FilesystemRead}, Prompt: agent.Prompt{Fixed: reader}},
			Brief: "Read {{.Output.Path}} as the person who asked for {{.Charter.Scope}} would.",
			Judge: true,
		})}},
	},
})
```

A reviewer's findings return to the Agent, which changes the work or declines each with a reason. A judge's finding the Agent declines and the judge holds goes to the Result's `LeftOut` as a known gap, and the Result stands. A finding another reviewer held and the Agent declines again goes there too, as `disputed:`, and also reaches the delegator as an escalation, sent without waiting. `LeftOut` holds only the lines of the conclusion that set the Result.

An Agent starts another Operant through a tool `operant.Offer` makes. The Agent fills only the Charter fields the offer names; the pre-fill sets the rest from the delegator's Charter and the Agent's fill, and the workflow holds each field to its side, so here the Agent names an item and the pre-fill hands that item down:

```go
offered := operant.Offered(operant.Offer(worker, func(lead proto.Message, fill *Item) *Item {
	return itemOf(lead.(*Batch), fill.GetId())
}, "id")) // the tool start_worker, its input {"id": …}

operant.Register(w, operant.Operant[*Batch, *Summary]{
	Name:  "lead",
	Agent: agent.Def{Provider: "anthropic", Model: model, Sandbox: "container", Tools: []agent.Toolset{agent.Command, offered}, Prompt: agent.Prompt{Fixed: lead}},
})
```

The call's output is the sub-Operant's ID, `<delegator ID>/<Name>-<n>`, and its Results come back as signals.

## Reading and stopping Operants

`cmd/operant` starts an Operant with `operant start <Name> <charter.json> [-budget TOKENS]`, prints its Result with `operant result <ID>`, its guard Verdicts with `operant verdicts <ID>`, the [ledger](spec/operant/v1/operant.md#ledger) of its canaries and every call the workflow answered with `operant ledger <ID>`, the [grant](spec/operant/v1/operant.md#grant) it recorded at its start with `operant grant <ID>`, raises its budget with `operant grant <ID> <TOKENS>` (a `BudgetGrant`), and messages it with `operant send <ID> <text>`. `operant tree <ID> [-json]` prints the Operant and every sub-Operant it started, indented by depth, with ID, phase, `waiting`, Result kind, an open escalation's text, and, while the Operant waits on a grant, `requesting:` with the tokens it has spent and the budget it holds. `operant close <ID>` sends it `Close` ([spec](spec/operant/v1/operant.md#closing)): an Operant whose definition sets `Close` or `Idle` wraps up, then archives, and any other ends as a cancel does, which cancels its sub-Operants. `operant revive <ID> <text>` starts a closed Operant again from its latest archive record, under the same ID, in a new sandbox, with `text` as its first Message and told how long it was archived (needs `TRANSCRIPT_*`). `ledger` and `transcript` read the latest archive record when Temporal no longer holds the run (needs `TRANSCRIPT_*`). An escalation with no delegator waits in the tree for a person, who answers it with `send`.

## Reaching a sandbox

Workflow code reaches a leased sandbox through a `sandbox.v1.Handle`, with the functions in `lib/sandbox/v1/handle`: `Run` runs a command to its end, `Put` writes a file and `Get` reads one, each file at most `handle.MaxFileBytes`. A relative path is under `/workspace`. No tool wraps `Put` or `Get`, so no Agent reaches them.

A larger file moves by URL, up to the workspace's size, its bytes never in history. `sandbox.v1.Grant`, on a worker of the application's that holds the store's credential, mints a URL to one object, a read or a write, good for `grant.Expiry`; `grant.S3` in `lib/sandbox/v1/grant` presigns them for an S3-compatible bucket. On the sandbox's queue, `sandbox.v1.Fetch` streams a read URL's object to a path, renaming it in only once its size and sha256 match, which needs GNU `mv -T` and `sha256sum` in the sandbox image, as the base image has; `sandbox.v1.Deposit` uploads a path to a write URL in one PUT, which tops out at 5 GiB, and returns the key, sha256 and size. The sidecar holds no credential. The [Data toolset](spec/sandbox/v1/data-toolset.md), `agent.Data(queue)`, offers both to an Agent, which names the data by a reference its charter writes; the application's resolver, `sandbox.v1.Resolvers` on `queue` beside `Grant`, maps each reference to its object. An Operant whose grant holds kind `blob` lists `blob.Kind(queue)` instead, as the [Data toolset](spec/sandbox/v1/data-toolset.md#conventions) says.

An Operant's definition takes the handle at two points:

- `Prepare` runs on each new sandbox, before the Agent's first turn on it, and, where `PrepareWarm` is set, again on a warm wake's same sandbox.
- `After` runs once a finish passes every stage of `Conclude`, with the sandbox the Agent worked in, and the Result it is about to set; it gets the Result's artifacts out through `handle.Get`. A non-retryable `ApplicationError` from it, one from an activity it calls included, is feedback to the Agent, as a failed gate's is; any other error fails the Operant.

The lease is released once the Agent quits or `After` returns nil, and the sandbox expires on its grace. A [`OneShot`](spec/operant/v1/operant.md#conventions) Operant instead completes once its Result is set, and always ends. A later Message leases a new sandbox of the Def's type and runs `Prepare` on it; the Agent's Session clears, its working directory and process cursors with it, and its next input says the sandbox is new, and a warm wake's says it is the same. A new sandbox denied as leased, closed or failing to start, granted no lease in time, or failing its staging or `Prepare` is released, and the Operant sleeps with its Result until the next Message, which reads the Agent the failure and tries again; one assigned too late, or denied as not sealed, a type not served or a toolset not served, fails the Operant. A Sandbox cancelled while leased tells its holders before its pods go. A lease lost that way, or to a renewal unanswered or undeliverable, never fails the Operant: it cancels what it was running there, answers the Agent's interrupted calls, and sleeps with its Result until the next Message leases a new sandbox and tells the Agent what was cut short. A finish that names no artifacts keeps the last Result's, and after a new sandbox those name files in the released one, so name them again.

An Operant denied a sandbox in a way it does not sleep through fails with a non-retryable `ApplicationError` of type `operant.LeaseDeniedType`, its message the sandbox's reason and its details an `operant.LeaseDenied`, whose `Cause` is a [`sandboxv1.DenyCause`](proto/README.md#sandbox-v1-denycause). A worker reads it from the Operant's failure, falling back to the message when the sandbox sent no cause:

```go
var appErr *temporal.ApplicationError
var denied operant.LeaseDenied
if errors.As(err, &appErr) && appErr.Type() == operant.LeaseDeniedType && appErr.Details(&denied) == nil {
	unsealed := denied.Cause == sandboxv1.DenyCause_DENY_CAUSE_NOT_SEALED
	if denied.Cause == sandboxv1.DenyCause_DENY_CAUSE_UNSPECIFIED {
		unsealed = strings.Contains(appErr.Message(), "sandbox not sealed")
	}
}
```

## Writing a Toolset

A Toolset is built in any package: each `agent.Tool` is a name, a JSON Schema and a Call of workflow code. [`e2e/plugin`](e2e/plugin) is one in a module of its own, which the end-to-end tests run: [`plugin.go`](e2e/plugin/plugin.go) holds the toolset and its activity, [`cmd/operant`](e2e/plugin/cmd/operant/main.go) offers it in a Def, and [`cmd/sidecar`](e2e/plugin/cmd/sidecar/main.go) is the sidecar worker its [`Dockerfile`](e2e/plugin/Dockerfile) puts in the library's sidecar image. An application requires a released version with no `replace`, and passes `metacensus/worker-agents-sidecar:<that release>` as `SIDECAR_IMAGE`.

The godoc of `agent.New`, `agent.Tool` and `agent.Session` holds the rules for its input, output, errors and state. Beyond them:

- Its args are a proto message whose fields its schema names, the toolset's own or, as `Count` takes, the library's.
- The working directory is the `agentv1.WorkingDirectory` under `agent.CwdKey`, for a Call that resolves a relative path.
- A Call bounds its own output: the loop adds it to the Agent's context whole.
- A Tool's Decode and Call are replayed, so changing or dropping one can stick a running Operant; the [Conventions](spec/operant/v1/operant.md#conventions) say how to do either.
- `ReadOnly` declares that no Tool changes the sandbox or anything outside the workflow; the library takes the author's word.
- The proto a toolset saves in the Session stays linked into the operant worker until no run holds it, asleep ones included: a continued run holding a proto the worker lacks fails, even once the Def has dropped the toolset.

A type's `SANDBOX_TYPE_<NAME>_SIDECAR_IMAGE` names that image, and its `SANDBOX_TYPE_<NAME>_TOOLSETS` lists, comma-separated, every toolset that image serves: `command,filesystem,count`. Unset, and always for the built-in types, it is `command,filesystem`. A worker refuses at startup a name no Def could offer.

An Operant names its Def's toolsets each time it asks for a sandbox. One its type does not list is denied with cause `DENY_CAUSE_TOOLSET_NOT_SERVED` and the message `toolset not served: <name>`. The list is trusted: a toolset listed but missing from the image fails at its first call.

## Writing a guard

A guard is a check on one tool's calls, written in Go and listed in `Def.Policy`. The workflow runs it on each call the Agent chose, after the arguments decode and before the call runs. A refusal is the call's error output, and the Operant goes on. This guard, on the library's `write` tool, refuses a path outside the working directory the Session recorded:

```go
var Rules = []agent.Rule{
	agent.Guard("write", func(s agent.Scope, a *sandboxv1.WriteArgs) error {
		var cwd agentv1.WorkingDirectory
		if !s.Load(agent.CwdKey, &cwd) || cwd.GetPath() == "" {
			return agent.Refuse("no working directory recorded")
		}
		if !strings.HasPrefix(path.Clean(a.GetPath()), cwd.GetPath()+"/") {
			return agent.Refuse("write only under %s", cwd.GetPath())
		}
		return nil
	}),
}

// in the Def
Agent: agent.Def{
	Tools:  []agent.Toolset{agent.Command, agent.Filesystem},
	Policy: Rules,
	// Provider, Model, Sandbox and Prompt as before
},
```

The working directory is the shell's last `cd`, which the model steers, so a rule keyed on it confines nothing against the model; [the threat model](#threat-model) says where the boundary lives. A table test runs the rules with `agent.Check` over a scope from `agent.NewScope`, with no Operant and no Temporal:

```go
func TestRules(t *testing.T) {
	session := agent.NewSession(nil, map[string]*anypb.Any{})
	if err := session.Save(agent.CwdKey, &agentv1.WorkingDirectory{Path: "/work"}); err != nil {
		t.Fatal(err)
	}
	scope := agent.NewScope("author", "wf-1", nil, nil, session)
	for _, tt := range []struct {
		name, path string
		refused    bool
	}{
		{"success - under the working directory", "/work/main.go", false},
		{"error - dot-dot out of it", "/work/../etc/passwd", true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			err := agent.Check(Rules, scope, "write", &sandboxv1.WriteArgs{Path: tt.path})
			if (err != nil) != tt.refused {
				t.Fatalf("got %v, want refused %v", err, tt.refused)
			}
		})
	}
}
```

- Rules live in the application's package, or in a toolset's package as an exported `Rules` the application lists in `Def.Policy`, as in `Policy: slices.Concat(plugin.Rules, Rules)`. A `Toolset` carries none, so a rule runs only where the Def lists it. `Def.Validate`, which `operant.Register` runs, refuses a rule that cannot guard its tool, the argument-type check applying to a tool `agent.New` built; [the spec](spec/operant/v1/operant.md#type) lists what it refuses.
- A guard answers from its `Scope` and its arguments alone: the Operant's name and workflow ID, copies of its Charter and Lease, and the Session's keys, read with `Scope.Load`, or `Scope.Read` where a guard must tell an absent key from one it cannot read. A guard must not use a clock, randomness, I/O or process state, and the library cannot stop it: the verdict is recorded, so a replay does not catch one that does, and review of the application's rules is the check. The library gives a guard no way to write.
- A reason is read by the model and recorded in the workflow's history, so it is one sentence and holds no secret.
- A guard that cannot load what it needs refuses, as the one above does: `Load` answers false for a key that is missing or of another type, and a guard that allows then is a guard that is off.
- Any error from a guard refuses, and so does a panic; every rule naming the tool runs, each over its own copies, and the reasons join in `Policy`'s order.

Each decoded call of a guarded tool records one verdict; a call that fails to decode, names an unknown tool or comes after a stop records none. `operant verdicts <ID>` prints them, in call order, as JSON: an allowed one has `"allowed": true`, a refusal omits it and holds its `reason`. An allowed call and a refused one read:

```json
{"verdicts":[{"callId":"c1","tool":"write","allowed":true},{"callId":"c2","tool":"write","reason":"write only under /work"}]}
```

A run records which tools are guarded when it starts. What a later build's rules do to a run in flight:

| The new build | A run in flight |
|---|---|
| edits a guard on a tool recorded guarded | new calls get the new answer; recorded verdicts stand |
| adds a guard on a tool recorded unguarded | not evaluated: the rule guards runs started after the deploy |
| drops every guard on a tool recorded guarded | each new call is refused: "its guard is no longer served" |

A guard is a checker and not a boundary; [the threat model](#threat-model) says what that means for the rules an application writes.

## What an image promises

- In chart `sandbox`, the sidecar's `data` volume outlasts the sidecar's restart.
- The sidecar image has `/bin/worker` and `/bin/execd`, whose `-seal-probe` chart `sealed` runs, and no `git` or `git-http-backend`. The library's charts run it as uid 1001: a chart's `runAsUser` wins over the image's `USER`.
- Every image runs as a user other than root: the three workers and the codec server as 65532:65532, the base image as `sandbox`. The sidecar writes nothing to its image's filesystem, and its `/data` volume is unused.
- The codec image has `/bin/codec`, the server `cmd/codec` builds, which listens on 8081 as 65532:65532. It refuses to start with `CODEC_ALLOWED_ORIGINS` empty. These limits are read from the environment, each with its default:
  - `CODEC_MAX_BODY`: bytes one request body may hold, 16777216 (16 MiB); a larger body is refused.
  - `CODEC_MAX_INFLATED`: bytes one request's compressed payloads may inflate to, together, 33554432 (32 MiB); `/decode` refuses a request that inflates to more.
  - `CODEC_READ_TIMEOUT` and `CODEC_WRITE_TIMEOUT`: Go durations, 30s each, for reading a whole request and writing its response.
  A limit that is not positive, or does not parse, stops the server at startup. `CODEC_ADDR`, default `:8081`, is the listen address.
- The base image's tools: a shell, the GNU tools, perl, python3, curl, jq, make, archivers and Poppler (`pdfinfo` and `pdftoppm`, which read a PDF page). It has no `git` and no `gh`.
- The base image runs as uid and gid 1000 (`sandbox`), with `HOME` at `/home/sandbox`, and holds nothing a command writes, so it runs on a read-only root. A pod running it, or an image built on it, mounts `HOME`, `/tmp` and `/workspace` writable; the library's charts mount each as an `emptyDir` and set `readOnlyRootFilesystem`. `/home/sandbox` starts empty: the `emptyDir` hides whatever an image put there at build time, so an image built on the base installs what it adds into a root-owned prefix.

`scripts/image-check.sh` holds each image to these, before and after each push.

## Using a release

A semver tag is the module's release, and publishes the five images at that version. `latest` of the three worker images and the codec image moves only to the highest release, so neither a prerelease nor a patch to an older line moves it. `sandbox-base` has no `latest`. A scan reads each latest release's content tag, and its release tag or, in that tag's place, its newest daily rebuild; other release tags are not scanned. `sandbox-base` is also pushed, once, under the content tag the built-in `container` and `microvm` sandbox types pull.

- Module: `go get github.com/metacensus/library-agents@<tag>`.
- Images, from the names table, for `linux/amd64` and `linux/arm64`: `docker pull metacensus/<image>:<tag>`. Pin the digest the tag's run prints in its summary.
- Each image's provenance is signed by the run that pushed it: `gh attestation verify oci://docker.io/metacensus/<image>:<tag> -R metacensus/library-agents`.
- A HIGH or CRITICAL finding with a fix on the content tag is fixed by editing `lib/sandbox/v1/Dockerfile`, which mints a new content tag. One on the `sandbox-base` of the newest release, or of a newer prerelease, is fixed by the daily rebuild, which pushes that tag's Dockerfile, built cold and scanned clean, as `<tag>-<YYYYMMDD>` and opens an issue here naming its digest; a cold build still dirty opens an issue instead, to edit the Dockerfile and cut a release.
- The rebuild covers a newer prerelease as well as the newest release because consumers pin either one.

## Upgrading

The [Conventions](spec/operant/v1/operant.md#conventions) say why each rule here holds.

Before an infra worker older than v0.2.8 is replaced, grant its replacement `list` on Pods, Services and NetworkPolicies in the sandboxes worker's `SANDBOX_NAMESPACE`, and set that variable on it too: it [reaps](#chart-sealed) there, and exits where a list is forbidden.

**Stopping everything** takes any version to any later one:

1. Stop whatever starts or messages Operants, and read each Result you need: an operant worker at v0.3.0 or later may not answer `GetResult` for an Operant an older one continued as new.
2. With the operant worker running, close every Operant, asleep ones too.
   1. A closable Operant is one whose definition sets `Close` or `Idle`. `Close` (`operant.Close` or `cmd/operant close`) wraps it up in one model call, then archives it.
   2. Send `Close` to each closable Operant, leaves first: the deepest IDs from `cmd/operant tree`.
   3. Check with `temporal workflow describe` that each is Completed before its delegator is closed.
   4. A delegator's end request-cancels any sub still open, and a cancelled sub keeps no archive.
   5. Once no closable Operant is Running, cancel the rest: `temporal workflow cancel --query 'TaskQueue="operant" AND ExecutionStatus="Running"' --yes`.
   6. Where the operant worker's `TEMPORAL_TASK_QUEUE` is not `operant`, the query names its queue.
   7. They are closed once `temporal workflow count` prints `Total: 0` for that query.
   8. `temporal workflow terminate --query '<the same query>' --yes` closes any that does not cancel.
3. Stop every operant and sandboxes worker, and check that none is left: two minutes after the last one stops, `temporal task-queue describe --task-queue sandboxes --time-format iso`, and the same for the operant worker's queue, lists no poller whose `LastAccessTime` is within the last two minutes, since the server holds a poll open for about a minute. A stopped worker drops off the list five minutes after its last poll. The infra worker may keep running.
4. `temporal workflow terminate --workflow-id sandboxes`. The Sandbox workflows keep running, and the new workers' teardown begins once each last lease and its grace run out, at most 25 minutes after step 2, or as the new sandboxes workers start if that is later. To end one sooner, cancel it once the new sandboxes workers run: a worker older than v0.2.4 sticks on the cancel.
5. Start the new release's workers, the infra worker's replacement among them, in any order. A sandboxes worker starts the orchestrator only as it starts itself.
6. Start Operants once `sandboxes` is running: one started before it fails.

**Upgrading live**, for a deployment that cannot stop:

1. From before v0.2.4, pass through one of v0.2.4 to v0.2.10: consumers bump the library keeping any match on a deny's message, then the sandboxes worker deploys, then consumers match on the cause.
2. To v0.3.0, the sandboxes worker goes first. Stop every older one before the first new one starts, as a Deployment's `Recreate` strategy does: while both run, sandboxes and the orchestrator fail. Where an operant worker at v0.3.0 already runs, the older one also drops each Request that names toolsets, which every run started or continued there sends: those Operants fail on `SandboxLeaseTimeout`, and the orchestrator then needs [Recovering](#upgrading).
3. Let every running Operant finish, or close it after reading its Result, then deploy the operant worker.
   1. A closable Operant is one whose definition sets `Close` or `Idle`. `Close` (`operant.Close` or `cmd/operant close`) wraps it up in one model call, then archives it.
   2. Send `Close` to each closable Operant, leaves first: the deepest IDs from `cmd/operant tree`, each Completed (`temporal workflow describe`) before its delegator is closed.
   3. A delegator's end request-cancels any sub still open, and a cancelled sub keeps no archive.
   4. Close any other with `temporal workflow cancel --workflow-id <id>`.
   5. Use `temporal workflow terminate --workflow-id <id>` where it does not cancel.

A consumer first sets `OneShot` in a deploy after the one that took it to v0.2.6 or later.

**Recovering the orchestrator**, when it has failed, is stuck on `TMPRL1100`, or drops Requests. Each follows an older sandboxes worker running beside or after one at v0.3.0, or an operant worker at v0.3.0 running before the sandboxes worker reached v0.3.0:

1. Stop every sandboxes worker older than v0.3.0.
2. `temporal workflow terminate --workflow-id sandboxes`. Where it errs because the orchestrator has already failed, go on to step 3.
3. Restart a sandboxes worker at v0.3.0 or later.

**Rolling back**

- The sandboxes worker, once one at v0.3.0 or later has run, rolls back no further than v0.3.0. An older one fails the orchestrator and the sandboxes the newer one started.
- The operant worker, once one at v0.2.4, v0.2.6 or v0.3.0 or later has run, rolls back no further than the latest of those it reached; once one carrying `budget-v1`, its version 2, `transcript-v1`, `ledger-v1`, `model-calls-v1`, `route-move-v1`, or `deliver-v1` has run, no further than the first release carrying it.
- The operant worker, once any run has called `Sub.Close`, received a `Close`, or been given a definition that sets `Close` or `Idle`, rolls back no further than the first release carrying `close-v1`.
- The operant worker, once any closable run has been closed, rolls back no further than the first release carrying `closing-v1`.
- The operant worker, once any Operant has been revived, rolls back no further than the first release carrying `revive-v1`.
- The operant worker, once any definition names a job and pins no model, rolls back no further than the first release carrying `model-choice-v1`.

## Threat model

The sandbox runs commands a model chose, so it is treated as hostile.

- **What a sandbox may reach.** Its pod mounts no service account token, and its container runs as uid 1000 on a read-only root, without privilege escalation. In chart `sandbox` it shares its pod with the sidecar: execd answers only the sidecar's uid on their shared socket, and the sandbox reaches whatever network the sidecar can. In chart `microvm` it runs in a microVM pod of its own, whose policy admits only pods carrying its sidecar's two labels, on execd's port. That holds only where the cluster's network plugin enforces NetworkPolicy, since over tcp execd checks no peer. Neither of those charts limits egress. In chart `sealed` it runs in a pod of its own with no egress at all, DNS included; [Chart `sealed`](#chart-sealed) holds the policies.
- **What holds credentials.** The workers, never the sandbox: the operant worker reads each model provider's key from its file, and the infra worker the cluster's credentials. The library puts no credential in a sandbox pod.
- **What an application must supply.** Each model provider's key file and the cluster's credentials, to those workers; Temporal's address and namespace, and access control on it; a network plugin that enforces NetworkPolicy; and the network policy that limits what its sandboxes reach.
- **What a guard is.** A rule in `Def.Policy` checks one tool call the Agent chose, in the workflow, before the call runs. It is a checker, not a boundary. It sees the call's decoded arguments and recorded state, never what the call will do: it cannot read what a shell command means, follow a symlink, or see what a later call does with an earlier call's output, and a tool with no rule is not checked at all. Whatever must hold against a hostile sandbox or a mistaken model is enforced where the authority is: in the activity that holds the credential, in the sandbox's user and mounts, and in network policy. A guard answers sooner and gives a reason. Removing every guard must leave nothing unsafe within reach.

## Building

`make help` lists the targets, and `make check` is the gate.

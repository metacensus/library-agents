# library-agents

A Go library for running AI agents on Temporal. An Operant is one Agent harnessed to deliver one Charter: its workflow calls a model, runs the Agent's tool calls in a sandbox pod on Kubernetes, and checks the result against the Operant's gates. An application registers its Operants, picks or builds its sandbox types, and runs the library's workers beside its own. The contracts are the protos under [`proto/`](proto/README.md); the design is declared in [`twf/`](twf/).

![Columns are concerns. An application writes the top row, each arrow names the seam it writes against, and the two rows beneath are the library's API and its core.](docs/figures/architecture.svg)

![One Operant run. The workflow leases a sandbox, then each turn calls the model and runs its tool calls as activities on the sandbox's sidecar, until the Agent calls finish and the gates run.](docs/figures/operant-run.svg)

## Names and layout

| Name | Value |
|---|---|
| Go module | `github.com/metacensus/library-agents`, laid out as `cmd/`, `lib/`, `gen/`, `mocks/`, `proto/`, `twf/`, `spec/`, `helm/` and `e2e/` |
| `go_package` | `github.com/metacensus/library-agents/gen/<pkg>/v1;<pkg>v1` |
| twf module | `github.com/metacensus/library-agents` |
| `gen.go` package | `agents` |
| Pod label key | `agents.metacensus.org/sandbox-id` |
| Kubernetes field manager | `library-agents` |
| Default Temporal namespace (`cmd/operant`) and `SANDBOX_NAMESPACE` | `default`; an application sets its own |
| Command output marker | `\0agents:cwd=` |
| Images | `metacensus/worker-agents-sandboxes`, `metacensus/worker-agents-infra`, `metacensus/worker-agents-sidecar`, `metacensus/sandbox-base` |
| Test-only image, never published | `metacensus/e2e-node` |

Image names put the kind first, and name no application.

These stay as they are, so an application's configuration and workflow histories stay valid as it moves onto the module:

- Proto packages `agent.v1`, `execd.v1`, `operant.v1` and `sandbox.v1`, and with them every workflow and activity name.
- Task queues `operant`, `sandboxes`, `infra` and `sandbox-<id>`.
- Env vars `TEMPORAL_*` and `SANDBOX_*`, the sandbox types' `SANDBOX_TYPE_<NAME>_IMAGE`, `_CHART`, `_SIDECAR_IMAGE` and `_TOOLSETS` among them.
- Charts `sandbox` and `microvm`.

## What an image promises

- The sidecar's `data` volume outlasts the sidecar's restart.
- The sidecar image has `/bin/worker` and `/bin/execd`. The library's charts run it as uid 1001.
- The base image's tools: a shell, the GNU tools, perl, python3, curl, jq, make and archivers. It has no `git` and no `gh`.

## Threat model

The sandbox runs commands a model chose, so it is treated as hostile.

- **What a sandbox may reach.** Its pod mounts no service account token, and its container runs as uid 1000 without privilege escalation. In chart `sandbox` it shares its pod with the sidecar: execd answers only the sidecar's uid on their shared socket, and the sandbox reaches whatever network the sidecar can. In chart `microvm` it runs in a microVM pod of its own, which admits only its sidecar, on execd's port. Neither chart limits egress.
- **What holds credentials.** The workers, never the sandbox: the operant worker holds the model's API key, and the infra worker the cluster's credentials. The library puts no credential in a sandbox pod.
- **What an application must supply.** The model's API key and the cluster's credentials, to those workers; Temporal's address and namespace, and access control on it; and the network policy that limits what its sandboxes reach.

## Writing a Toolset

A Toolset is built in any package: each `agent.Tool` is a name, a JSON Schema, and a Call of workflow code. `agent.New` decodes the model's input strictly into the Call's proto, refusing an unknown field or one the schema's top-level `required` names but the input lacks. The Call reaches the leased sandbox through `Session.Sandbox`, and keeps its state in the Session under the toolset's own name. A non-retryable error from the Call is the model's error output, and any other fails the Operant.

The proto a toolset saves in the Session must be linked into the operant worker, or a Resume that holds it does not decode.

```go
var Count = agent.Toolset{Name: "count", Tools: []agent.Tool{
	agent.New("count", "Counts the lines, words and bytes of a file.", `{"type":"object","properties":{"path":{"type":"string"}},"required":["path"]}`,
		func(ctx workflow.Context, s *agent.Session, args *countv1.CountArgs) (*agentv1.ToolOutput, error) {
			var cwd agentv1.WorkingDirectory
			if err := s.Load(agent.CwdKey, &cwd); err != nil {
				return nil, err
			}
			r, err := countv1.Count(ctx, &countv1.CountInput{Args: args, Cwd: cwd.GetPath()},
				countv1.NewCountActivityOptions().WithTaskQueue(s.Sandbox.GetTaskQueue()))
			return &agentv1.ToolOutput{Output: r.GetOutput()}, err
		}),
}}
```

An `agent.Def` offers it beside the library's: `Tools: []agent.Toolset{agent.Command, agent.Filesystem, count.Count}`. Its activities run on the sandbox's sidecar, so the package exports their registration too, and the application's sidecar worker adds it beside the library's:

```go
fx.New(workers.Module, sidecar.Module, fx.Invoke(count.RegisterActivities)).Run()
```

The type that sidecar serves lists the toolset in `SANDBOX_TYPE_<NAME>_TOOLSETS`, comma-separated: `SANDBOX_TYPE_APP_TOOLSETS=command,filesystem,count`. Unset, and for the built-in types, it is `command,filesystem`. The orchestrator denies a request whose Def offers a toolset its type does not list, with `toolset not served: <name>`.

## Building

`make help` lists the targets. `make check` is the gate, and CI adds `make test-race`. Build tools are pinned in `tools/go.mod`, so the module's consumers never inherit them.

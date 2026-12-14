# Operant

## Scope

- What a client writes in Go to define an Operant: one Agent, harnessed to deliver one Charter
- What twf cannot declare; the workflow is `twf/operant/v1/operant.twf`
- V0's shape; what follows V0 is marked below
- Out of scope: the wire forms (`operant.v1`), the workflow's Go

## Ontology

- **Operant:** a Go value, bound at registration and never sent; one workflow, registered under its `Name`
- **Agent:** the Operant's one LLM context, an object inside its workflow
- **Charter:** what an Operant is handed: the Task and the choices it owns
- **Result:** what the Operant delivers, read through `GetResult`
- **Gate:** a check the Operant must pass before its Result stands
- **Lease:** the Operant's, taken at creation, renewed asleep, released at its end; the Agent holds a lock under it

## Type

```go
package operant // lib/operant/v1

type Operant[C Charter, O proto.Message] struct {
	Name  string
	Agent agent.Def
	// Prepare runs once, after the lease is granted, under its renewals; nil skips it.
	Prepare func(ctx workflow.Context, charter C, lease *sandboxv1.Lease) error
	Gates   []Gate[C]
}

type Charter = proto.Message

// Quit set, Output and Artifacts are unset.
type Result[O proto.Message] struct {
	Output    O
	LeftOut   []string
	Quit      string
	Artifacts []string // absolute sandbox paths, readable while the lease holds
}

type Gate[C Charter] struct{ /* unexported */ }

// command is a text/template over C, rendered per attempt. It runs from the
// sandbox's default directory, and cds where it needs.
func Command[C Charter](name, command string) Gate[C]

func Register[C Charter, O proto.Message](w worker.WorkflowRegistry, op Operant[C, O])

// GetResult reads an Operant's last Result; nil until its Agent first stops.
func GetResult[O proto.Message](ctx context.Context, c client.Client, workflowID string) (*Result[O], error)
```

```go
package agent // lib/agent/v1

type Def struct {
	Model   string // required: no default
	Sandbox string // required: a type the sandboxes worker serves
	Tools   []Toolset
	Skills  []Skill
	Prompt  Prompt
}

// Fixed is the system prompt, go:embed-ded in the worker, so the commit that
// built it pins it. Charter is a text/template over the Charter, rendered as
// the inbox's first entry.
type Prompt struct {
	Fixed   string
	Charter string
}

// Render fills the Charter template.
func (p Prompt) Render(charter proto.Message) (string, error)

// Tool is a name, a schema, a decoder and workflow code.
type Tool struct {
	Name, Description string
	Schema            string // the input's JSON Schema, an object
	Decode            func(input string) (proto.Message, error)
	// Call is workflow code. A non-retryable ApplicationError is the call's
	// error output; any other error fails the Operant.
	Call func(ctx workflow.Context, s *Session, args proto.Message) (*agentv1.ToolOutput, error)
}

// New builds a Tool whose input decodes strictly into A, with each field in
// schema's top-level "required" present.
func New[A proto.Message](name, description, schema string,
	call func(workflow.Context, *Session, A) (*agentv1.ToolOutput, error)) Tool

// Toolset is tools the Agent calls, named for what a sandbox type lists.
type Toolset struct {
	Name  string // lower case, digits and '-'
	Tools []Tool
}

var Command, Filesystem Toolset // named "command" and "filesystem"

// Session is what a Call sees. Its state is kept in agent.v1.State, through
// continue-as-new.
type Session struct {
	Sandbox *sandboxv1.Handle // the leased sandbox
	// unexported: the run's state
}

// Load fills state from key, or resets it when key holds nothing.
func (s *Session) Load(key string, state proto.Message) error
func (s *Session) Save(key string, state proto.Message) error

const CwdKey = "cwd" // the working directory, shared by every toolset that wants it

// Skill is a skill directory: SKILL.md, whose frontmatter names and
// describes it, and the files it links. Embedded, so the commit that built
// the worker pins it, as it pins Prompt.Fixed.
type Skill struct{ /* unexported */ }

func NewSkill(fsys fs.FS) Skill

// Validate refuses an empty Model, Sandbox or Prompt.Fixed, a Charter
// template that does not parse, a skill without a name or description,
// an empty or duplicate toolset name, a Tool with no name, schema, Decode or
// Call, a tool or skill named twice, and a tool named skill, finish or quit.
func (d Def) Validate() error

// Offered is each toolset's tools, then skill when Skills is not empty.
func (d Def) Offered() *agentv1.Tools

// LoadSkill answers a skill call's input; its error is the call's error output.
func (d Def) LoadSkill(input string) (string, error)
```

## Tools

- The loop sets each output's `tool_call_id`; a decode error is the call's error output
- Dispatch looks each call up in the run's recorded offering, then in the running Def: a call to a recorded tool the Def lacks gets the error output "tool X is no longer served", and does not fail the Operant
- `skill`, `finish` and `quit` are the Operant's, not a Toolset's
- A Session's state is keyed `Any`, kept in `agent.v1.State` and cleared, every key, when a Message leases a new sandbox
- By convention a toolset keeps its state under its own name; `CwdKey` is the one key shared
- `agent.v1.WorkingDirectory{path}` is held under `CwdKey`, and `agent.v1.Cursors{map<string, int64> cursors}` under `"command"`
- Command's Calls load `"cwd"` and `"command"` before each activity, and save the new cwd and each process's cursor after it: `run` saves both, and `output` and `send` save the cursor; Filesystem's Calls load `"cwd"` only
- A toolset's sidecar side is its own: its package exports its activities' registration, which the application's sidecar worker adds; the library's sidecar registers Command's and Filesystem's
- The Def's toolset names ride the sandbox `Request`; the orchestrator denies "toolset not served: X" when the type's recorded spec lacks one

## Stop tools

Notation: as in the sandbox toolsets (`spec/sandbox/v1/filesystem-toolset.md`).

```
finish(output: O, artifacts?: Path[]) -> {}
quit(reason: string) -> {}
```

- `artifacts`: absolute sandbox paths; omitted, the last Result's stand, and `[]` names none

## Skill tool

```
skill(name: string, file?: Path) -> {output: string}
```

- Its description lists each skill's name and description; `name` is an enum of them
- `file`: relative to the skill's `SKILL.md`, which is the default; a path leaving the skill is refused
- A link to a skill the definition lacks, such as `../sdlc/SKILL.md`, answers "not among your skills"

## Conventions

- Before continue-as-new, Go drains pending `Message` signals into the inbox, or they are dropped

## Possible Additions

- Stages of gates, soft gates, and gates that are Go functions
- `LeftOut` from the validation judge: empty in V0
- An Operant offered as a tool, its Charter pre-filled
- Messages to a delegator and to sub-Operants

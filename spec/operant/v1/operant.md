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
- **Lease:** the Operant's, taken at creation and by the Message that wakes it after a release, released once the Result is set; the Agent holds a lock under it
- **Phase:** where a run is: Working, its Agent taking turns; Concluding, its gates and After judging a stop; or Asleep
- **Inbox:** the entries the Agent's next turn reads, each of a [kind](#inbox)
- **One-shot:** an Operant that completes its workflow once its Result is set, where any other sleeps until a Message; it always ends

## Type

```go
package operant // lib/operant/v1

type Operant[C, O proto.Message] struct {
	Name  string
	Agent agent.Def
	// Prepare runs on each new sandbox, after its lease is granted, under its
	// renewals; nil skips it.
	Prepare func(ctx workflow.Context, charter C, sandbox *sandboxv1.Handle) error
	Gates   []Gate[C]
	// After runs once the gates pass, with the sandbox the Agent worked in. Its
	// non-retryable ApplicationError, one from an activity it calls included,
	// is feedback to the Agent, as a gate's failure is; any other error fails
	// the Operant. nil skips it. Where OneShot holds it runs on a quit too, its
	// refusal ignored, and on a quit for a lost sandbox, with Result.Quit set
	// and the handle's sandbox id empty, where handle.Get fails.
	After func(ctx workflow.Context, charter C, result *Result[O], sandbox *sandboxv1.Handle) error
	// OneShot completes the workflow once its Result is set, the workflow's
	// value that Result.
	OneShot bool
}

// Quit set, Output and Artifacts are unset.
type Result[O proto.Message] struct {
	Output    O
	LeftOut   []string
	Quit      string
	Artifacts []string // absolute sandbox paths, readable in After
}

type Gate[C proto.Message] struct{ /* unexported */ }

// command is a text/template over C, rendered per attempt. It runs from the
// sandbox's default directory, and cds where it needs.
func Command[C proto.Message](name, command string) Gate[C]

func Register[C, O proto.Message](w worker.WorkflowRegistry, op Operant[C, O])

// GetResult reads an Operant's last Result; nil until its Agent first stops.
// A completed one-shot Operant's is also its workflow's value, which its
// history holds with no worker running.
func GetResult[O proto.Message](ctx context.Context, c client.Client, workflowID string) (*Result[O], error)
```

```go
package agent // lib/agent/v1

type Def struct {
	Provider string // required: a provider the operant worker serves
	Model    string // required: no default
	Sandbox  string // required: a type the sandboxes worker serves
	Tools    []Toolset
	Skills   []Skill
	Prompt   Prompt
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

type Tool struct {
	Name, Description string
	Schema            string // the input's JSON Schema, an object
	Decode            func(input string) (proto.Message, error)
	// Call is workflow code. A non-retryable ApplicationError is the call's
	// error output; any other error fails the Operant, unless its lease was
	// lost during the call, which cancels ctx. The loop sets each output's
	// tool_call_id.
	Call func(ctx workflow.Context, s *Session, args proto.Message) (*agentv1.ToolOutput, error)
}

// New builds a Tool whose input decodes strictly into A, with each field in
// schema's top-level "required" present.
func New[A proto.Message](name, description, schema string,
	call func(workflow.Context, *Session, A) (*agentv1.ToolOutput, error)) Tool

type Toolset struct {
	Name  string // what a sandbox type lists: lower case, digits and '-'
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

const CwdKey = "cwd"

// Skill is a skill directory: SKILL.md, whose frontmatter names and
// describes it, and the files it links. Embedded, so the commit that built
// the worker pins it, as it pins Prompt.Fixed.
type Skill struct{ /* unexported */ }

func NewSkill(fsys fs.FS) Skill

// Validate refuses an empty Provider, Model, Sandbox or Prompt.Fixed, a Charter
// template that does not parse, a skill without a name or description,
// an empty or duplicate toolset name, a Tool with no name, schema, Decode or
// Call, a tool or skill named twice, and a tool named skill, finish or quit.
func (d Def) Validate() error

// Offered is each toolset's tools, then skill when Skills is not empty.
func (d Def) Offered() *agentv1.Tools

// LoadSkill answers a skill call's input; its error is the call's error output.
func (d Def) LoadSkill(input string) (string, error)
```

## Toolsets

- A toolset keeps its Session state under its own name; `CwdKey` is the one key shared
- `CwdKey` holds `agent.v1.WorkingDirectory`; Command's key `"command"` holds `agent.v1.Cursors`
- A package that ships a Toolset also exports its activities' registration, which the application's sidecar worker adds with `fx.Invoke`; `sidecar.Module` registers Command's and Filesystem's

## Phases

- Asleep → Working: an entry is unread and not held, or a `Message` arrives. A run starts Asleep, its brief unread; a one-shot Operant without a lease waits for neither
- Working → Concluding: a `finish` with nothing unread, or a one-shot Operant's `quit`, which skips the gates. Any other `quit` sets the Result and goes to Asleep
- Concluding → Asleep: the Result is set, or a gate's failure or After's refusal is unread, which wakes the Agent at once
- Any → Asleep: the lease is lost, or a relet fails that the next may not. A run resumed Working relets again at once until it first sleeps

A relet's failure holds the inbox until the next `Message`.

## Inbox

A turn reads every entry, a blank line between two.

| Kind | What it is | Read as |
|---|---|---|
| Brief | the Charter, rendered | its text |
| Message | a `Message` signal | `Message from {from}:`, then its text on the next line |
| Feedback | a gate's failure, After's refusal, or the Operant's own notice: a new sandbox, a lease lost, a relet failed, the reminder to stop | its text |
| SubResult, Escalation, Answer, Influence | declared for sub-Operants; none is sent yet | |

## Stop tools

Notation: as in the sandbox toolsets (`spec/sandbox/v1/filesystem-toolset.md`).

```
finish(output: O, artifacts?: Path[]) -> {}
quit(reason: string) -> {}
```

- `artifacts`: absolute sandbox paths; omitted, the last Result's stand, and `[]` names none

## Skill tool

```
skill(name: string, file?: Path, offset?: int) -> {output: string}
```

- Its description lists each skill's name and description; `name` is an enum of them
- `file`: relative to the skill's `SKILL.md`, which is the default; a path leaving the skill is refused
- `offset`: the first line, from 1. A file within 32 KiB, read from its first line, comes back as it is; otherwise the output is its whole lines from `offset` within 32 KiB, under a status line as `read`'s
- A link to a skill the definition lacks, such as `../sdlc/SKILL.md`, answers "not among your skills"

## Policy

```go
// Rule is one check on one tool's calls. Guard builds it.
type Rule struct{ /* unexported */ }

// Tool is the tool the rule names.
func (r Rule) Tool() string

// Guard is a Rule on tool. check sees each call's decoded arguments and its
// Scope. Nil allows; any other error refuses, and its message is the reason.
func Guard[A proto.Message](tool string, check func(Scope, A) error) Rule

// Scope is what a guard may read: recorded state only.
type Scope struct {
	Operant    string           // the Operant's Name
	WorkflowID string           // the Operant's own workflow
	Charter    proto.Message    // a guard sees a copy
	Lease      *sandboxv1.Lease // a guard sees a copy; Mode is the lock held
	// unexported: the Session's keyed state, read-only
}

// Load fills into from the Session's key and reports whether it held one of into's type.
func (s Scope) Load(key string, into proto.Message) bool

// NewScope is for the Operant's loop and for a guard's own tests; session may be nil.
func NewScope(operant, workflowID string, charter proto.Message, lease *sandboxv1.Lease, session *Session) Scope

// Refuse is a non-retryable ApplicationError of type "Refused".
func Refuse(format string, a ...any) error

// Check runs every rule of policy that names tool, each over its own copy of args and of scope's messages.
func Check(policy []Rule, scope Scope, tool string, args proto.Message) error
```

- A guard that edits its arguments, the Charter or the Lease changes nothing the next rule or the caller sees
- A `Scope` has no setter, and a guard is never a security boundary: whatever must hold is enforced where the authority is, in the activity that holds the credential, the sandbox's user and mounts, and network policy

## Conventions

The deploy order, recovery and rollback floors that follow from these are the README's [Upgrading](../../../README.md#upgrading).

- Before continue-as-new, Go drains pending `Message` signals into the inbox, or they are dropped
- The Result is set once After returns nil; a released sandbox expires on its grace
- A one-shot Operant completes once its Result is set and its lease, where one is still held, released, its workflow's value that Result. After runs on its quit too, `Quit` set and `Output` and `Artifacts` unset, and the quit stands though After refuses it. A lease lost once the Result is set ends it all the same, and one resumed with its Result and no lease completes at once
- A one-shot Operant without a lease, after a loss or a failed relet it sleeps through, waits for no Message: it relets at once, then 1m and 2m later. Past three relets in a row, none followed by a turn the Agent finished, it quits as its Agent would, its `Quit` naming the sandbox lost; After runs on that Result with an empty handle, and whatever error it returns, the workflow completes
- On a new sandbox, every Session key clears, and the Agent's next input says the sandbox is new and, where Prepare is set, that it has run again
- Each run reads the `release-on-finish` version once, past its first lease: a run past its first lease before `release-on-finish` deployed keeps that lease, asleep too, and runs no After until it continues as new
- Each run reads the `relet-sleeps-on-failure` version once, at its start: a run started before it deployed ends on any failed relet, and takes any deny as its answer. Which failures a later run sleeps through is `operant.twf`'s
- The first run reads the `one-shot-completes` version once, past its first lease, and from it records the definition's `OneShot`, which continue-as-new carries in `Resume`, so a later definition never reaches a run in flight or retained; a run past its first lease before it deployed is not one-shot. `Resume.one_shot` fails the run on a worker older than v0.2.6, which added it. Nor can such a worker replay a first run that recorded `OneShot`, whatever its value: the SDK leaves an unknown MutableSideEffect marker out of its count, so later commands' ids are off by one
- Each run reads the `gate-feedback-bounded` version once, at its start: from it, a failed gate's feedback keeps the head and tail of its output across every page, elided as a command's result is; a run started before it deployed feeds back every page whole
- Each run reads the `toolsets` version once, at its start: from it, each sandbox Request names the Def's toolsets, as recorded at that Request; a run started before it deployed names none, and is not checked. A worker older than v0.3.0 cannot replay the names' marker, as it is `OneShot`'s kind
- A sandboxes worker older than v0.3.0 drops a Request that names toolsets, which stays in the orchestrator's history: a newer one decodes it on replay, and the orchestrator sticks on `TMPRL1100`
- The TypeSpec recorded for any Request the orchestrator granted a type to holds that type's toolsets, as does the input of the Sandbox it started. A sandboxes worker older than v0.3.0 decodes neither, and fails both workflows on `unknown field "toolsets"`
- An Operant built before a deny's `cause`, of v0.2.3, or its `sandbox_id`, of v0.2.4, decodes no deny carrying it, and fails denied with an empty reason. A worker older than v0.2.4 decodes no Resume holding `held`. One older than v0.3.0 decodes none holding `entries` or `phase`, which every Resume since carries
- `Resume.inbox` is read for the recorded histories that start from it, and never written. A Resume holding `running`, as one a worker older than v0.3.0 recorded mid-work does, does not decode
- `agent.v1.State` reserves `cwd` and `cursors`, so a Resume that a worker older than v0.3.0 recorded with either does not decode. Nor does such a worker decode a Resume holding `session`
- The offering is recorded, but a Tool's Decode and Call are the running definition's, and are replayed: changing or dropping one sticks a run whose current history already called it. A change takes `workflow.GetVersion` in the Call, or running Operants finished or closed first; a drop, or a Decode refusing what it accepted, takes the latter. "No longer served" answers only calls made after the drop
- Each run reads the `hear-lease-lost` version once, at its start: from it, a lease lost to a deny, an unanswered renewal or a renewal that cannot be sent leaves the run asleep; a run started before it deployed reads a deny only while it awaits an answer, and fails on any of the three

## Possible Additions

- Stages of gates, soft gates, and gates that are Go functions
- `LeftOut` from the validation judge: empty in V0
- An Operant offered as a tool, its Charter pre-filled
- Messages to a delegator and to sub-Operants

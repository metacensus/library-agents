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
- **Gate:** a check a finish must pass before its Result stands: a Command or Check, hard; or a Review, soft
- **Stage:** gates that run together; an Operant's stages run in order
- **Round:** one attempt to conclude, as a gate sees it
- **Finding:** what a gate raises against a Round; a reviewer's carries an id, `<reviewer>-<n>`, while it stands
- **Reviewer:** a soft gate's definition: a cold Agent, one child workflow per attempt, reading the Operant's sandbox on a read lease
- **Lease:** the Operant's, taken at creation and by the Message that wakes it after a release, released once the Result is set; a read lease while its reviewers read, the Agent holding a lock under it otherwise
- **Phase:** where a run is: Working, its Agent taking turns; Concluding, its stages and After judging a stop; or Asleep
- **Inbox:** the entries the Agent's next turn reads, each of a [kind](#inbox)
- **Sub-Operant:** an Operant another Operant or a plain workflow started, as a detached child that outlives a continue-as-new of its delegator
- **Delegator:** the workflow that started a sub-Operant, named by the sub's Origin; a root has none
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
	// PrepareWarm reruns Prepare on a warm wake, on the sandbox the Operant
	// released, before its Agent's next turn. Register refuses it without Prepare.
	PrepareWarm bool
	// Conclude is the stages a finish must pass, in order. Empty, a finish
	// stands at once. quit skips it.
	Conclude []Stage[C, O]
	// After runs once every stage has passed, before the Result is set, with
	// the sandbox the Agent worked in, under the lease the stages ended in. The
	// Result's Output is the passing Round's. Its non-retryable
	// ApplicationError, one from an activity it calls included, is a finding,
	// as a gate's is; any other error fails the Operant. nil skips it. Where
	// OneShot holds it runs on a quit too, its refusal ignored, and on a quit
	// for a lost sandbox, with Result.Quit set and the handle's sandbox id
	// empty, where handle.Get fails.
	After func(ctx workflow.Context, charter C, result *Result[O], sandbox *sandboxv1.Handle) error
	// OneShot completes the workflow once its Result is set, the workflow's
	// value that Result.
	OneShot bool
	// Close, set, or with Idle, makes the Operant take one wrap-up turn and
	// archive on a close rather than end as a cancel; its text is the notice
	// the Agent reads on that turn, which it may use to write down what it
	// would need to come back with its context.
	Close string
	// Idle closes the Operant once it has been asleep with a Result, and none
	// owed, this long; zero never closes it so.
	Idle time.Duration
	// Canaries are what the run detects its Agent's calls by (spec Ledger).
	Canaries []*operantv1.Canary
	// Grants are the sets this Operant may reach, resolved once at a run's start.
	Grants []grant.Set
	// Place picks, from the Charter alone, what is placed before the first turn, within the sets Narrow leaves.
	Place func(charter C) []data.Asset
	// Narrow is, from the Charter alone, what this run holds in place of Grants (spec Grant).
	Narrow func(charter C) []grant.Access
	// Data are the providers of the kinds Grants hold, one per kind.
	Data []data.Kind
}

// Quit set, Output and Artifacts are unset.
type Result[O proto.Message] struct {
	Output    O
	LeftOut   []string // from the conclusion that set it: a judge's held findings and each disagreement, in the order they arose
	Quit      string
	Artifacts []string // absolute sandbox paths, readable in After
	// Provider and Model are the route the run held where After read the
	// Result, as its recorded model choice holds it at current; empty on a Result read
	// from a Sub.
	Provider, Model string
}

// Stage is gates that run together. A stage with a finding ends the attempt:
// every finding of that stage reaches the Agent as one inbox entry, no later
// stage runs, and the Agent's next finish starts again at the first stage.
type Stage[C, O proto.Message] struct {
	Gates []Gate[C, O]
}

// Gate is one thing a finish must pass. Command, Check and Review build
// every Gate there is.
type Gate[C, O proto.Message] struct{ /* unexported */ }

// Command is a hard gate: a shell command, run to its end in the sandbox.
// command is a text/template over the Charter, rendered per attempt; it runs
// from the sandbox's default directory, and cds where it needs. A non-zero
// exit, a non-retryable failure of its activity, or 30 minutes, is its
// finding, carrying its output.
func Command[C, O proto.Message](name, command string) Gate[C, O]

// Check is a hard gate in Go. check is workflow code, may call activities on
// any queue, and may set fields of round.Output. A non-retryable
// ApplicationError is its finding, its message the feedback; any other error
// fails the Operant once its stage's other gates end; nil passes.
func Check[C, O proto.Message](name string, check func(ctx workflow.Context, round *Round[C, O]) error) Gate[C, O]

// Review is a soft gate: r's findings return to the Agent, which changes the
// work or declines each with a reason r reconsiders.
func Review[C, O proto.Message](r Reviewer[C, O]) Gate[C, O]

// Round is one attempt to conclude, as a gate sees it.
type Round[C, O proto.Message] struct {
	Charter C
	// Output is the finish under judgment. A Check may set its fields; the
	// Result carries the Output of the attempt whose stages all passed. Each
	// attempt starts from that attempt's finish.
	Output    O
	Artifacts []string // as the Result would carry them
	Sandbox   *sandboxv1.Handle
	// Provider and Model are the route the run holds at this attempt, as its
	// recorded model choice holds it at current; replay reads the same.
	Provider, Model string
	// N counts attempts since the Result was last set, from 1.
	N int
	// Notes carries one attempt's facts from a stage to the stages after it.
	// A gate reads what earlier stages wrote; what it writes joins Notes once
	// its stage passes, gates in the order the Stage lists them. Notes is
	// empty at stage 1 of every attempt.
	Notes map[string]string
}

// Reviewer is a soft gate's definition. Each attempt starts one, cold: its
// Agent's context is Agent.Prompt.Fixed, then Brief, then what became of the
// findings it raised last attempt. It leases the Operant's sandbox for
// reading, is offered only ReadOnly toolsets and its skills, messages no one,
// and finishes with its findings. Quitting, or 50 turns with no finish, is
// one finding, "could not review: …"; its workflow failing fails the Operant.
type Reviewer[C, O proto.Message] struct {
	// Name is lower case, digits and '-', unique among the Operant's gates.
	Name string
	// Agent.Sandbox and Agent.Prompt.Charter stay empty: the sandbox is the
	// Operant's, and Brief is the reviewer's first input.
	Agent agent.Def
	// Brief is a text/template over Round[C, O].
	Brief string
	// Judge makes a finding the Agent declines and this reviewer holds an
	// entry of Result.LeftOut, where another reviewer's would return as feedback.
	Judge bool
}

func Register[C, O proto.Message](w worker.WorkflowRegistry, op Operant[C, O])

// GetResult reads an Operant's last Result; nil until its Agent first stops.
// A completed one-shot Operant's is also its workflow's value, which its
// history holds with no worker running.
func GetResult[O proto.Message](ctx context.Context, c client.Client, workflowID string) (*Result[O], error)

// GetVerdicts reads every Verdict the Operant's own Agent recorded, in call
// order, through continue-as-new; none before the Agent exists. A reviewer
// records none.
func GetVerdicts(ctx context.Context, c client.Client, workflowID string) ([]*agentv1.Verdict, error)

// LedgerKey is the Session key the Operant keeps its Ledger under.
const LedgerKey = "operant/ledger"

// GetLedger reads the Operant's Ledger, through continue-as-new.
func GetLedger(ctx context.Context, c client.Client, workflowID string) (*operantv1.Ledger, error)

// GetArchivedLedger returns the Ledger an archived Operant closed with, from its
// latest archive record in the transcript store: empty where the record holds
// none, and ErrNotArchived where there is no record.
func GetArchivedLedger(ctx context.Context, store transcript.Store, id string) (*operantv1.Ledger, error)

// LatestArchive reads the latest archive record of the Operant id, which
// GetArchivedLedger and `cmd/operant transcript` read their state from.
func LatestArchive(ctx context.Context, store transcript.Store, id string) (*operantv1.Archive, error)

// ReviveOptions are what a revival adds to the archive it starts from.
type ReviveOptions struct {
	// Text is the Message the revived Agent reads after its notices.
	Text string
	// From is who sent Text, as a Message's from; empty is "operator".
	From string
}

// Revive starts a new run of the closed Operant id, under the same ID, from its
// latest archive record, and returns the new run's ID (spec Closing). It returns
// ErrNotArchived where the ID has no record, ErrTranscriptGone where the
// record's transcript does not read, ErrOneShot for a one-shot Operant's record,
// and ErrReviveRunning where the ID is running.
func Revive(ctx context.Context, c client.Client, store transcript.Store, id string, opts ReviveOptions) (runID string, err error)

// GrantKey is the Session key the Operant keeps its recorded grant under.
const GrantKey = "operant/grant"

// GetGrant reads the Operant's recorded grant, through continue-as-new;
// empty where it holds none.
func GetGrant(ctx context.Context, c client.Client, workflowID string) (*operantv1.Grant, error)

func Delegator(ctx workflow.Context) workflow.Context

type StartOptions struct {
	Key    string
	Budget *operantv1.Budget
}

func Start[C, O proto.Message](ctx workflow.Context, name string, charter C, opts StartOptions) (Sub[O], error)

type Sub[O proto.Message] struct{ /* unexported */ }

func (s Sub[O]) ID() string
func (s Sub[O]) Result(ctx workflow.Context) (*Result[O], error)
func (s Sub[O]) Message(ctx workflow.Context, kind Kind, text string) error
func (s Sub[O]) Close(ctx workflow.Context) error

type SubError struct{ ID, Reason string }

func GetStatus(ctx context.Context, c client.Client, workflowID string) (*operantv1.Status, error)

// Offer is a Tool that starts op as a sub-Operant. The Agent supplies only the
// Charter fields agentFills names, each a path of proto field names joined by
// dots through singular message fields, as issue.number; prefill supplies the
// rest from the delegator's Charter and a copy of the Agent's fill, and the
// workflow enforces it.
func Offer[C, O proto.Message](op Operant[C, O], prefill func(delegatorCharter proto.Message, fill C) C, agentFills ...string) agent.Tool

// Fixed is a pre-fill that ignores the delegator's Charter and the fill.
func Fixed[C proto.Message](c C) func(proto.Message, C) C

// Offered is the toolset "operants" holding the offered tools, InWorkflow.
func Offered(tools ...agent.Tool) agent.Toolset

// Messaging is the toolset "messaging", InWorkflow: escalate(text) to the
// delegator, and answer(to, text) and influence(to, text) to a sub-Operant
// this Operant started.
var Messaging agent.Toolset

// Escalate is the toolset "messaging", InWorkflow, holding escalate alone, for
// an Operant that starts no sub-Operant. A Def offering it and Messaging is
// refused by `Def.Validate` as a toolset listed twice.
var Escalate agent.Toolset
```

`Start` refuses with a non-retryable ApplicationError of a type: `NotDelegator` outside a `Delegator` scope or an Operant's run; `SubNotRegistered` for a name this worker's `Register` did not record over `C` and `O`, the check recorded once; `SubKey` for a key outside `[A-Za-z0-9._-]{1,64}` or a name holding `/`; `SubAlreadyStarted` for an ID whose sub is not closed; `SubBudget` for a `StartOptions.Budget` in an Operant's run, where its `Slice` sizes each sub; `SubLimit` and `SubDepth` past the [bounds](#sub-operants). `Sub.Message` refuses any other Kind as `SubMessageKind`, and a sub that has ended as `SubEnded`, marking it closed, in a plain delegator too.

An `agentFills` entry is a path: proto field names joined by dots, each after the first a field of the message the one before it holds, as `issue.number` names `number` inside `issue`. `Offer` panics on a nil `prefill`, and on a path that names no field, passes through a repeated, map or non-message field, a `Timestamp` or `Duration` among them, or overlaps another, as `issue` does `issue.number` and as a path given twice does. Its Tool is `start_<snake(Name)>`, its Description generated, which a client may set over, and its Schema `finish`'s schema of `C` cut to the paths, nested as `C` nests them, every field on them required and every object closed to others. Its Decode yields a `C` holding only those fields, and refuses an input naming any other, at any depth, or leaving one out. A call runs in the Operant's workflow, refused as `NotDelegator` in any other: inside one side effect, `prefill` over copies of the delegator's Charter and the fill, each path's last field then set from the fill whatever `prefill` returned for it, every other field of its message kept as `prefill` left it, the result recorded as its deterministic marshal, or `prefill`'s panic, or a Charter that does not marshal, recorded and refused as `Prefill`; then, where `op` holds `Grants`, `Narrow` for a filled Charter its resolution refuses, run in the same side effect over the filled Charter once it is marshalled, `Narrow` then `Place`, only whether it refused recorded, the text naming the fields the Agent fills, in order, joined by `, `, as `scope: outside what this sub may reach`, or `the pre-fill's Charter: outside what this sub may reach` where it fills none, and never a set, kind or scope; then `SubAlreadyStarted` for a filled Charter equal to that of a sub of the same name not closed, a failed one being closed, naming that sub's ID; then `Start`, keyed by the first ordinal no sub of that name holds. Its output is `{"id": "<sub ID>"}` followed by "Its Result arrives as input. End your turn to wait for it.", and its `Subs` entry is `offered`.

A messaging call runs in the Operant's workflow, refused as `NotDelegator` in any other. `answer` and `influence` take `to`, a sub's ID: an ID that is not a key of `Subs`, or names a closed sub, is the call's error output listing the addresses that are open, and nothing is sent. `answer` is refused unless that sub is `escalated`, and clears the mark; `influence` needs no escalation and sets `concluded` false, since a new Result is owed. A sub that has ended takes nothing, and is marked closed. `escalate` sends `Message{kind: ESCALATION}` to the delegator; with none, or one that has ended, it sends nothing and its output says a person must answer; a plain-workflow delegator drops it, so only a person answers. Either way the escalation stays in the Operant's `Status` until the next ANSWER, INFLUENCE or MESSAGE it receives, unless the run sent it while Concluding.

`Register` panics on a definition its workflow cannot run: an Agent whose `Def.Validate` refuses, each rule check among its refusals; a Stage with no Gate; a Gate with neither a command nor a check, as a zero `Gate{}` or `Check(name, nil)` is; a gate name used twice in the Operant; a Command or Brief template that does not render over a filled Charter and a filled Output; a reviewer name outside `^[a-z][a-z0-9-]*$`; a reviewer whose Def sets `Sandbox` or `Prompt.Charter`, lacks `Model`, `Provider` or `Prompt.Fixed`, or offers a toolset that is not `ReadOnly`, or lists a `Policy`; a negative `Idle`, a `Close` or `Idle` on a `OneShot` Operant; a canary without a name, a canary name used twice, a canary whose tag is unspecified, or one with no marks or an empty mark; a set of `Grants` with no name, a name used twice, or no `Access`, an `Access` with no `Kind` or no `Scope`, a `Level` or `Deliver` outside its constants, the zero value included, or `Write` delivered `Placed`, as `grant.Validate` refuses them; a `Place` without a set that delivers an `Access` placed; a `Narrow` without `Grants`; a `Data` kind with no `Name`, a `Name` used twice, a nil `Provider`, or a `Needs` that is not a toolset name; a kind `Grants` deliver `Placed` or `OnRequest` with no `Data` kind, where a kind delivered by `Custody` alone needs none; an `Access` whose scope its kind's provider refuses, where the provider is a `data.Checker`, as `set <name>, access <n>: <why>`; a toolset of the Agent's `Def`, or of any reviewer's, named for the `Needs` of a `Data` kind `Grants` hold, delivered any way, custody alone included, as `agent.Data` is beside the blob kind, which would reach the kind's store outside the grant. It validates the Def a run offers, the Agent's with each provider's `Tools` over its kind's `OnRequest` `Access` added, so a provider's tool named as one of the Agent's is refused and a rule may guard a provider's tool. The operant package validates a reviewer's Def, not `Def.Validate`, which requires a `Sandbox`. `Register` registers one workflow per reviewer, named `<Operant.Name>/review/<Reviewer.Name>`, on the Operant's worker.

```go
package agent // lib/agent/v1

type Def struct {
	Provider string // with Model, pins the run: a provider the operant worker serves
	Model    string // with Provider; or with Job alone, the one model its config may choose for Job; both empty, any
	Job      Job
	Sandbox  string // required: a type the sandboxes worker serves
	Tools    []Toolset
	Policy   []Rule // every rule naming a tool guards its calls
	Skills   []Skill
	Prompt   Prompt
}

// Job is what the Agent is for, which the worker's model config maps to models.
type Job struct {
	Type  string   // "review", "extract", "summarize", "author", "check"
	Allow []string // providers the run's data may go to; empty is every provider served
	Data  string   // the class of the run's data, as confidential; empty is none: only routes the config clears for it are used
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
	// ReadOnly declares that no Tool here changes the sandbox or anything
	// outside the workflow. A Reviewer's Agent may offer only such toolsets.
	// The library takes the declaration on its author's word.
	ReadOnly bool
	// InWorkflow: its Calls run in the Operant's workflow and need nothing of
	// the sidecar, so no sandbox type has to serve it.
	InWorkflow bool
}

var Command, Filesystem Toolset // named "command" and "filesystem"

// FilesystemRead is Filesystem's read, list and search, under Filesystem's
// name: the sidecar that serves "filesystem" serves it. A Def offers one of
// the two.
var FilesystemRead Toolset // {Name: "filesystem", ReadOnly: true}

// Data fetches and deposits files by reference (spec/sandbox/v1/data-toolset.md),
// resolved by the sandboxv1.Resolvers the application serves on queue.
func Data(queue string) Toolset // named "data"

// Session is what a Call sees. Its state is kept in agent.v1.State, through
// continue-as-new.
type Session struct {
	Sandbox *sandboxv1.Handle // the leased sandbox
	// unexported: the run's state
}

// Load fills state from key, or resets it when key holds nothing. Load and
// Save refuse a key under operant/, the Operant's own.
func (s *Session) Load(key string, state proto.Message) error
func (s *Session) Save(key string, state proto.Message) error

const CwdKey = "cwd"

// Skill is a skill directory: SKILL.md, whose frontmatter names and
// describes it, and the files it links. Embedded, so the commit that built
// the worker pins it, as it pins Prompt.Fixed.
type Skill struct{ /* unexported */ }

func NewSkill(fsys fs.FS) Skill

// Validate refuses one of Provider and Model set without the other, both
// empty with no Job Type, an empty Sandbox or Prompt.Fixed, a non-empty Job
// Type outside ^[a-z][a-z0-9-]*$, a Job Allow entry that is not a provider
// name or is listed twice, a non-empty Allow that leaves out a pinned
// Provider, a Job Data outside ^[a-z][a-z0-9_-]*$, a non-empty Job Data with a pinned Provider, which is no cleared route, a Charter template that does not parse, a skill without a name or description,
// an empty or duplicate toolset name, a Tool with no name, schema, Decode or
// Call, a tool or skill named twice, a tool named skill, finish or quit, and a
// rule that is zero, names skill, finish or quit or a tool no toolset offers,
// or takes another argument type than its tool's.
func (d Def) Validate() error

// Offered is each toolset's tools, each a rule names marked guarded, then
// skill when Skills is not empty.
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
- Working, waiting: no model call, the lease kept, until any entry arrives. An Agent waits by ending its turn with no tool call, or by a `finish` that is answered at once with "waiting on N sub-Operants: …", while an offered sub-Operant owes a Result; a turn with no tool call also waits while the Operant's own escalation is open. `quit` is not deferred
- Working, at zero: no model call, the lease kept, `Status.spend.requested` set, until a `BudgetGrant` lifts the budget past what is spent and reserved. A call in flight finishes, so a run overshoots by at most one call. Entries that arrive meanwhile wait for the next turn
- Working, at the provider's limit: as at zero, from a call the provider refuses at its spend limit, a `SpendLimit` error, until any `BudgetGrant` arrives, of no tokens or to a run with no budget too; the refused turn's input stays in the context, the increment a transcript appends, as a failed call writes nothing, and the call runs again on it with what arrived meanwhile. A run resumed from this wait calls the model again at once
- Working → Concluding: a `finish` with nothing unread and no offered sub-Operant owing a Result, each decline naming a standing finding and giving a reason, or a one-shot Operant's `quit`, which skips the stages. Any other `quit` sets the Result and goes to Asleep
- Concluding → Asleep: the Result is set, or one Feedback entry is unread, which wakes the Agent at once
- Any → Asleep: the lease is lost, or a relet fails that the next may not. A run resumed Working relets again at once until it first sleeps

A relet's failure holds the inbox until the next `Message`.

A Message that wakes a run after a release is a warm wake: the Operant first requests a lease on the sandbox it released, and on no other. A grant keeps the files, the Session and the cursors, so nothing is [staged](#grant), and Prepare runs again only where `PrepareWarm` holds, its failure a failed relet's: the sandbox is released, and the run sleeps until the next Message, which leases a new sandbox. The Sandbox workflow having closed, a deny, or no grant within a minute ends the warm wake, and the relet requests a new sandbox as it would with none released; a grant that still arrives after the minute is released when the Operant next reads its grants. A sandbox grants a released id to any requester that names it, so only the releasing Operant names it: no id is carried across a continue-as-new, and a run resumed without a lease leases a new sandbox.

## Inbox

A turn reads every entry, a blank line between two.

| Kind | What it is | Read as |
|---|---|---|
| Brief | the Charter, rendered | its text |
| Message | a `Message` signal of kind unset or Message | `Message from {from}:`, then its text on the next line |
| Feedback | a failed stage's findings or After's, as one entry, or the Operant's own notice: the same sandbox, after a warm wake; a new sandbox, after a fallback; a lease lost, "Your sandbox closed" and what it cut short; a relet failed; the reminder to stop | its text |
| SubResult | a sub-Operant's Result, or its end without one | `Result from {from}:`, then the Result as protojson; or `{from} ended without a Result:`, then `failed` |
| Escalation | a sub-Operant's escalation | `Escalation from {from}:`, its text, then `Answer it with answer(to: "{from}").` |
| Answer | the delegator's answer to an escalation | `Answer from your delegator:`, then its text |
| Influence | the delegator's message to a sub-Operant it started | `From your delegator:`, then its text |
| Closing | the recorded `Close` notice, which opens the wrap-up turn | `You have been closed, and this is your last turn.`, then the notice on the next line where it is not empty |
| Revived | how long the Operant was archived, in a revived run, before the revival's Message | `You were archived {n} {unit} ago`, then `; the files placed for you are back.` where the recorded grant places assets, else `.` |

A `Message` keeps its kind only where the sender fits: Answer and Influence when `from` is the Origin's delegator, Escalation when `from` is a key of `Subs` not closed. Anything else is read as Message with `from` as sent. `from` is a claim, since workers share one namespace: the enforced side is the sender's. An offered sub-Operant's Result is a SubResult entry added after every `Message` pending, so a sub's escalation is read before the Result it sent after it.

## Sub-Operants

| Name | Payload | From → to |
|---|---|---|
| `Message` | `MessageInput`, kind unset | a person or `cmd/operant` → any Operant |
| `Message` | `MessageInput{ESCALATION}` | sub → its delegator: the Agent's `escalate`, or a held disagreement |
| `Message` | `MessageInput{ANSWER or INFLUENCE}` | delegator → a sub it started |
| `OperantResult` | `OperantResult` | sub → its delegator: every Result, once more with `failed` set if it ends without one, and with `closed` set when it archives |
| `BudgetGrant` | `BudgetGrant` | the application → any Operant, or a delegator → a sub it funds or holds at the provider's limit: raises its budget and lifts a wait at the provider's limit, on the workflow, never through the inbox |
| `BudgetRequest` | `BudgetRequest` | sub → its delegator: each time a wait on a grant begins, on the workflow, never through the inbox |
| `Close` | none | a person, `operant.Close` or `cmd/operant close` → any Operant; a delegator → a sub by ID, `Sub.Close` from `close-v1` |
| `GetResult` query | `Result` | a person or `cmd/operant` |
| `GetVerdicts` query | `agent.v1.Verdicts` | a person or `cmd/operant verdicts` |
| `GetStatus` query | `Status` | `cmd/operant tree`, `operant.GetStatus`; closed runs included |
| request-cancel | none | delegator → each sub by ID: `Sub.Close` before `close-v1`, and any end of the delegator but continue-as-new |

| Thing | Form | Example |
|---|---|---|
| Root Operant | `<Name>-<UTC stamp>`, or the `-id` given | `Lead-20261214-031500` |
| Sub-Operant | `<delegator ID>/<name>-<key>` | `Lead-20261214-031500/Worker-1` |
| Key from `Start` | `StartOptions.Key`, `[A-Za-z0-9._-]{1,64}` | `item_2023` |
| Key from an offered tool | the ordinal among that delegator's subs of that name | `1` |
| Workflow type | the Operant's `Name`, holding no `/` | `Worker` |
| Task queue | the caller's own | `operant` |
| Offered tool | `start_<snake(Name)>` | `start_worker` |
| Toolsets | `messaging` (from `Messaging` or `Escalate`) and `operants`, each `InWorkflow` | |
| Session key | `operant.SubsKey` | `operant/subs` |
| Change ID | `subs-v1`, to version 3 | |

- The Origin, `operant.v1.Origin`, is the workflow's third argument: nil at a root, or holding only the budget an application or `cmd/operant start -budget` starts a root with, and the delegator's ID and depth plus one in a sub-Operant
- A sub-Operant is a child workflow with parent-close policy abandon, on its delegator's task queue; its Results come up as `OperantResult` signals, so they reach the delegator's current run through its continue-as-new
- A sub-Operant reports its own end: its last step request-cancels each sub it holds not closed, then signals `OperantResult{failed}` on a cancel, asleep or working, or where it holds no Result for that end. An operator's terminate or timeout sends no signal
- A delegator names each start under a sub's ID with a count, `Origin.start`, held in `Sub.start`; the sub echoes it in each `OperantResult.start`, and the delegator drops a signal naming another start, such as a late `failed` of a closed sub started again under the same key. A signal naming no start is credited: a sub started before version 3 is credited as before
- An Operant starts its sub-Operants from its Agent's tools, a check or `After`, not from `Prepare`, which runs once per sandbox
- A delegator with a budget funds each sub from its remainder, what its budget holds past spent and reserved. `Start` reserves a slice, which the sub starts with as its `Origin.budget`, held in `Spend.slices` and `Spend.reserved`; the definition's `Slice` sizes it from the remainder and the subs not closed, the new one included. A sub at zero sends `BudgetRequest`, whose `spent` the proto defines; the delegator grants it what it drew past its slice plus a slice sized the same way, capped at the remainder, or, where its remainder cannot lift it past zero, holds the request and asks its own delegator, and a root holds it in `Status.spend.requested` until a person's `BudgetGrant` funds it. A request under the slice the delegator holds for the sub, or from a sub it gave none, is not short of tokens: the sub waits at the provider's limit, and the delegator never funds it from the remainder, but holds it, waits itself, and answers it with `BudgetGrant{tokens: 0}` once any grant reaches it, so one grant at the root lifts the tree. A request carries the budget its sub holds, which a delegator reads from the `budget-crossing` version, read once at its start; one from a sub holding less than the slice the delegator holds for it crossed a grant in flight, which answers it, and the delegator drops it, the sub asking again at its next wait if the grant leaves it short. A held request lives in run memory: a sub asks again at the first wait of each run, so a request lost at its delegator's continue-as-new is asked again at the sub's next run, up to a day later. The report that ends a sub, its `OperantResult{failed}` or a one-shot sub's Result, which closes it, returns its slice and charges its `spent` to the delegator's, read wherever the delegator reads its subs' Results and in its own wait at zero; whether a sub is one-shot is its definition's, recorded at its start and again at each run that resumes holding its slice; a slice still held when its key starts again is charged whole. An unlimited delegator starts unlimited subs. A plain workflow's `Delegator` starts each sub with its `StartOptions.Budget` as its `Origin.budget`, and answers no `BudgetRequest`: its sub at zero waits, as a root does, in `Status.spend.requested` until a person's `BudgetGrant` funds it. A sub an operator terminates reports nothing: its delegator, still in the run that started it, reads the termination from the child's close and settles it as a failure that reports nothing spent, returning its slice to the remainder, after any report already queued; a child that timed out is not read as a termination; one that has continued as new since holds no such read, and returns the slice at a report or a close; a delegator resumed after a deploy reads a sub's one-shot flag from its own worker's registration of the sub's name, not the sub's
- A plain workflow's `Delegator` takes its `OperantResult`, `Message` and `BudgetRequest` signals and drops every `Message` and `BudgetRequest`. A plain delegator `Close`s each sub before it returns; an Operant's end closes its own
- A held disagreement does not hold the conclusion: it goes to `LeftOut`, the Result is set, and the same line also goes to the delegator as an escalation, sent without waiting
- An escalation of a root, or under a plain-workflow delegator, waits in the escalating Operant's Status until the next answer, influence or message it receives
- A sleeping sub-Operant holds no sandbox, so what a delegator needs from a sub leaves through its `After` or its Output; an Operant waiting on a Result or an answer keeps its lease
- No toolset's name holds a `/`, and `Session.Load` and `Session.Save` refuse a key under `operant/`, so no Tool reads or writes the Operant's own keys

Fan-out is bounded by structure, as three constants and not parameters:

| Constant | Value | Bounds | What flips it |
|---|---|---|---|
| `maxLiveSubs` | 16 | sub-Operants a delegator holds that have not ended | the first client that hits it for a reason |
| `maxDepth` | 4 | nesting, and so the length of an ID | the first client that hits it for a reason |
| `maxSubs` | 64 | sub-Operants an Operant starts in its life, closed ones counted: its `Subs` rides through continue-as-new | the first client that hits it for a reason |

A plain-workflow delegator does not continue as new, drops a sub from its scope on `Sub.Close`, and is held to `maxLiveSubs` alone, so it may work through any number of subs, 16 at a time. An offered start whose filled Charter equals that of a sub still alive is refused with that sub's ID.

## Stop tools

Notation: as in the sandbox toolsets (`spec/sandbox/v1/filesystem-toolset.md`).

```
finish(output: O, artifacts?: Path[], declined?: {finding_id: string, reason: string}[]) -> {}
quit(reason: string) -> {}
```

- `artifacts`: absolute sandbox paths; omitted, the last Result's stand, and `[]` names none
- `declined` is in the schema only when the definition holds a `Review`
- `finish` is refused, as the call's error output, when a `finding_id` names no standing finding, the output listing the standing ids, or a `reason` is empty; the Agent stays in Working and stops again
- A standing finding a finish does not decline is taken as addressed; its reviewer reads the work again

A reviewer's:

```
finish(findings: {id?: string, where?: string, text: string}[]) -> {}
quit(reason: string) -> {}
```

- A finding returned with a standing `id` is held. One without an `id` is new, and the workflow numbers it `<reviewer>-<n>`. A standing finding not returned is dropped

## Concluding

The feedback entry is each failing gate's text, in the Stage's order, joined by a blank line:

```
Gate test failed:
<output>

Review reader raised 2 findings. Change the work, or decline a finding in finish's "declined" with your reason; its reviewer reconsiders it.
- [reader-1] /workspace/out.txt: say beta
- [reader-2] (held against your reason) /workspace/out.txt: add a title
```

A reviewer's input, after its brief, when it raised findings last attempt or had some settled:

```
Your findings from the last attempt, and what the author did about each:
- [reader-1] /workspace/out.txt: say beta
  The author changed the work.
- [reader-2] /workspace/out.txt: add a title
  The author declined: the brief asks for one line.
Settled, not to be raised again:
- [reader-3] ...
Finish with every finding that stands now. Repeat a finding's id to hold it; leave it out to drop it. A finding with no id is new.
```

`LeftOut` lines, in the order they arise:

- a judge's: `<reviewer>: <where>: <text> (declined: <reason>)`
- a disagreement: `disputed: <reviewer>: <where>: <text> (declined: <reason 1>; <reason 2>)`

A finding that names no place has no `<where>: ` in any line that shows it.

One finding's life:

| The Agent's next finish | Reviewer, next attempt | Outcome |
|---|---|---|
| changes the work | drops it | gone |
| changes the work | returns it | feedback again |
| declines | drops it | gone |
| declines | holds it, `Judge` | `LeftOut`, settled, no feedback |
| declines | holds it, not `Judge` | feedback, marked held |
| declines a held finding | not asked | disagreement: `LeftOut`, settled, sent to the delegator |

So a finding ends within two declines. A disagreement leaves the gate and the conclusion goes on: no gate vetoes alone, and a conclusion waits on no one. Settled findings reset when the Result is set, as do the attempt count, `LeftOut` and each reviewer's next finding number.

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

// Read fills into from the Session's key. It returns nil and resets into when
// the key is absent or the Session is nil, and the unmarshal error, with into
// reset, when the key holds another type. A guard that fails closed refuses on
// that error and allows on absence.
func (s Scope) Read(key string, into proto.Message) error

// NewScope is for the Operant's loop and for a guard's own tests; session may be nil.
func NewScope(operant, workflowID string, charter proto.Message, lease *sandboxv1.Lease, session *Session) Scope

// Refuse is a non-retryable ApplicationError of type "Refused".
func Refuse(format string, a ...any) error

// Check runs every rule of policy that names tool, each over its own copy of args and of scope's messages.
func Check(policy []Rule, scope Scope, tool string, args proto.Message) error
```

- A guard that edits its arguments, the Charter or the Lease changes nothing the next rule or the caller sees
- What a guard is not is the README's [threat model](../../../README.md#threat-model)

## Ledger

An Operant keeps two records of its Agent's calls, each for its own use:

- The ledger is for protection and control flow: what the workflow acts on. It lives in Session state, holds no output, and is a pure function of recorded state, so replay rebuilds it and a guard reads it through `Scope.Load`
- The transcript is for visibility and history: every call's input and output, in its store, read through activities. No decision is derived from it

| Name | Form | Value |
|---|---|---|
| `GetLedger` query | `operant.v1.Ledger` | read by `operant.GetLedger` and `cmd/operant ledger` |
| Archived ledger | `Ledger` in the latest archive record's Session | read by `operant.GetArchivedLedger` and, where Temporal no longer holds the run, `cmd/operant ledger` |
| Session key | `operant.LedgerKey` | `operant/ledger` |
| Change ID | `ledger-v1`, to version 1 | |
| Change ID | `model-calls-v1`, to version 1 | |

- The loop appends one `LedgerEntry` per call it answers but `finish` and `quit`: a Tool's, activity or in-workflow, a skill's, and each it refuses
- `refusal` is the output of a call that did not run: an unknown or no longer served tool, input that did not decode, a guard's refusal, a call after the stop, and one a lost lease left unanswered. A call whose Tool refused it, or whose output is an error, ran
- `args` is the decoded arguments, a skill's as a `google.protobuf.Struct`, each string field at any depth, inside an `Any` of a type the worker knows too, cut to its first 1 KiB, ending on a whole UTF-8 character; unset where they did not decode. An `Any` of a type it does not know is kept whole. `output_bytes` counts the output and any image's bytes; the output itself is never kept
- The Operant writes the ledger beside the Session, as it writes `operant/subs`, so it rides continue-as-new in `agent.v1.State` and a new sandbox keeps it. It grows with the Agent's context
- A canary is a planted path, token or host whose touch the Operant records: a name, a tag, and its marks, the strings whose appearance is a touch
- A first run records `Operant.Canaries` into `canaries` in one `SideEffect`, so a later build's canaries never reach a run in flight; a run continued as new carries them
- A call touches a canary when one of its marks appears in its output, or in a string field of its decoded arguments, at any depth, inside an `Any` of a type the worker knows too, or in a map's string key, each read whole, before the cut. Where the arguments are unset, as for an unknown tool or input that did not decode, its raw input is read whole in their place, as the JSON text it is: a mark escaped there, such as `\/` for `/`, goes unmatched. Matching keys on the marks alone, never on a field's name. Where the run holds canaries, each call's touches are recorded in a `SideEffect`, so a later build's `Decode`, or its type registry, never changes a recorded detection
- Each canary a call touches is one `Detection` in its entry, in the order `canaries` lists them, with the canary's name and tag. The tag is what a detection does: a silent one is recorded only; a consequential one also opens the Operant's own escalation in its Status, `Detection: canary {name} (consequential), touched by {tool} call {id}.`, replacing one open, never signalled to a delegator nor added to any inbox; it holds the run as any open escalation does, and closes as one does. The call is answered as it would have been
- `cmd/operant ledger <ID>` and `cmd/operant transcript <ID>` read the latest archive record only where Temporal answers `NotFound` for the run, which its namespace's retention leaves of a closed one; any other failure is reported as it is
- From `model-calls-v1`, with `ledger-v1`, the Operant's ledger also holds one `ModelCall` per model call its own Agent made that answered, in `model_calls`, in call order: the wrap-up turn's too, a call that failed none. `route` indexes the recorded `ModelChoice.order`, and is the route the call was made on, `ModelChoice.current`: 0 until the run moves, and 0 whether or not the run holds a choice; `served` and `usage` are what the call returned; `took` is the workflow time from the call's start to its answer. `micro_usd` is the call's cost, computed once, here, in millionths of a dollar: `input_tokens` times the route's `Price.input`, plus `cache_creation_input_tokens` times its `cache_write`, `cache_read_input_tokens` times its `cache_read`, and `output_tokens` times its `output`, each price being USD per million tokens, so a token count times its price is already millionths, the sum rounded to the nearest whole; zero where the route, or the choice, holds no price. The wire form of one is `{"route": 0, "served": {"model": "claude-opus-5-5-20261101"}, "usage": {"inputTokens": "2000", "cacheReadInputTokens": "146000", "outputTokens": "2000"}, "microUsd": "77200", "took": "41.2s"}`. The price is the recorded route's, the one at `route`, so replay never reads the config, and the library holds no model taxonomy or score: an application compares models over the run's records
- A reviewer keeps none

## Grant

The grant is the seam delivery reads: what an Operant may reach, resolved once at its first run's start and recorded, so replay sees the same grant, and a set or `Place` edited later changes only later runs.

| Name | Form | Value |
|---|---|---|
| `GetGrant` query | `operant.v1.Grant` | read by `operant.GetGrant` and `cmd/operant grant` |
| Session key | `operant.GrantKey` | `operant/grant` |
| Change ID | `grant-v1`, to version 1 | |
| Change ID | `deliver-v1`, to version 1 | |
| Error type | `StagingFailed` | an asset not placed on a new sandbox |
| Error type | `AdmitFailed` | a provider's `Admit` refused the run; its message is `the grant was not admitted`, the provider's text withheld, its cause in history |
| Error type | `NoProvider` | the recorded grant holds a kind placed or on request, which the running definition provides none for; its message is `a kind the grant holds has no provider` |

- A set, `grant.Set`, is a name and its `Access`: a kind, the kind's provider's own scope pattern, a level, `Read` or `Write`, where `Write` implies no `Read`, and how it arrives: `Placed` before the first turn, `OnRequest` through a tool mid-turn, or by `Custody` to workflow code alone. Sets are Go values, edited in application code under review
- A first run resolves its `Grants`, `Narrow` and `Place` in the `SideEffect` that renders its brief, after the render and before its first lease is requested. It records each set with its `Access` under the set's name, and `Place`'s assets, each naming its set and kind, as one `operant.v1.Grant`; `Place` picks within the sets `Narrow` leaves, and an asset naming a set it dropped names a set not granted
- `Narrow`, where set, replaces `Grants`: what it returns, over a copy of the Charter of its own, is all the run holds, custody included, and nothing where it returns nothing. Each `Access` it returns is recorded once in every set holding an `Access` that contains it, in the sets' order, in `Narrow`'s order inside each, and a set containing none is dropped. One `Access` contains another of its kind, level and delivery whose scope is its own, or lies within it by its kind's provider's `data.Container`; a kind whose provider lacks it, or a custody-only kind with none, contains only its own scopes. So a delegator widens what its sub reaches only within the sub's sets, and narrows the rest. Resolution refuses an `Access` with no scope, one outside every set, and a `Narrow` or `Contains` that panics, naming the `Access` by its place in `Narrow`'s order alone, as `narrow: access 2 is outside the sets`, or `narrow: Narrow panicked`, the value left out; and a narrowing that cannot be recorded, as `narrow: the grant cannot be recorded: <error>`. A refusal fails the run as `BadCharter`, `narrow: <why>`, before any Admit or Request: no sandbox, no turn
- Resolution refuses an asset with no `Ref` or no `Path`, one whose `Path` is not clean and relative: not valid UTF-8, starting or ending in `/`, or holding an element that is empty, `.` or `..`, as `.`, `a//b` and `../x` do, one whose `Path` overlaps an earlier asset's, being it, lying under it or holding it, one naming a set not among those `Narrow` leaves, and one whose set delivers no `Access` of its kind `Placed`, naming the asset by its place in `Place`'s order alone, as `place: asset 3 places a path that overlaps asset 1's`; a `Place` that panics is refused too, as `place: Place panicked`, its value left out. A `Path` is relative to the working directory a new sandbox starts in. A refusal fails the run non-retryably as `BadCharter`, `place: <why>`, before any sandbox is requested: no sandbox, no turn. Whether `Ref` falls inside its set's scope is its provider's check, at staging
- The Operant writes the grant to the Session once, under `operant/grant`, as it writes `operant/ledger`, so it rides continue-as-new in `agent.v1.State`, a new sandbox keeps it, and a guard reads it through `Scope.Load(operant.GrantKey, &operantv1.Grant{})`
- Prepare, a `Check` and After read the grant's `Access`, every set's in order, through `grant.Of(ctx)`; a Tool's `Call` and a provider's `Stage` and `Admit` read nil, as does a run that holds none
- The Agent never sees its grant: no input to it carries the grant, a set's name or a scope. It sees only what delivery derives from the grant. An operator reads it through `GetGrant`
- Delivery, from `deliver-v1`, where the run holds a grant: each kind the grant delivers `Placed` or `OnRequest` is served by its `data.Kind` in `Data`, found by `Name` and visited in the order the grant first names it. Each method reads only its slice of the grant: `Admit` its kind's `Placed` and `OnRequest` `Access`, never its `Custody`, so the authority a sandbox reaches is told only what the sandbox may use, `Tools` its `OnRequest` `Access`, and `Stage` the `Placed` `Access` of the asset's own set; a kind delivered by `Custody` alone is never visited, nor admitted, so custody never becomes a tool
- Each provider's `Admit`, idempotent as `data.Provider` requires, runs at every run's start: on a first run after resolution and before the first lease, so an authority that refuses costs no sandbox, and on a continued run under its lease's renewals; it returns nil, emitting nothing, where scope rides each call
- The first run's offering adds each provider's `Tools` after the Agent's own, recorded once in the offering's `SideEffect`; a reviewer offers what it offered before. Each sandbox Request adds each provider's toolsets but those `InWorkflow`, then the `Needs` of each kind an asset names, each name once; a type that lacks any of them denies the Request `TOOLSET_NOT_SERVED`
- Each new sandbox, the first and each a relet leases anew, stages every recorded asset, in order, through its kind's `Stage`, after its lease is granted and before `Prepare`, which may read what was placed, under the same renewals; a lease lost during staging is lost during setup. A warm wake stages nothing. A staging failure is `Prepare`'s: `StagingFailed`, the provider's error its cause in history and in one Warn line, `the Operant did not place an asset`, with the asset's place and the error. Its message is `asset N was not placed: <refusal>`, or `asset N was not placed` where the error holds no refusal. The refusal is the message of the first `ApplicationError` in the error's chain, where that is non-retryable, of type `CODE_PERMISSION_DENIED`, `CODE_NOT_FOUND`, `CODE_INVALID_ARGUMENT` or `CODE_FAILED_PRECONDITION`, and holds neither a scope the grant records, verbatim, nor `://`; any other error stays with operators. A refusal names the asset's own call, never a set, kind or scope, which is the provider's to keep. On the first sandbox the run fails, and its delegator's Agent reads the message; on a relet the sandbox is released and the run sleeps, and its Agent reads the message in its note
- `Stage` runs on the operant worker, and the files reach the sandbox through the toolset its kind `Needs`, which the type already serves: nothing new reaches out of the sandbox pod

## Closing

An Operant closes when a `Close` signal reaches it, through `operant.Close(ctx, c, id)`, `cmd/operant close` or its delegator's `Sub.Close`, or when its `Idle` is over. What a close keeps is the Operant's last state, written once as an `operant.v1.Archive`.

| Name | Form | Value |
|---|---|---|
| `Close` signal | no payload | `operant.CloseSignalName` |
| Archive key | `<escaped workflow ID>/archive/<archived_at>` in the transcript store | `operant.ArchiveKey`; `archived_at` is UTC at nanosecond width, so one ID's keys sort in time order |
| Archive activity | `operant.v1.WriteArchive` | on the Operant's own task queue; the operant worker registers it through `operant.RegisterActivities` |
| Change ID | `close-v1`, `closing-v1` and `revive-v1`, each to version 1 | |

- A first run records the definition's `Close` and `Idle` in the brief's `SideEffect`, beside the grant, each omitted where unset, and carries them in `Resume`; a later definition never reaches a run in flight
- An Operant whose recorded `Close` and `Idle` are both unset, a one-shot Operant, and a run before `close-v1` end on a `Close` as a cancel ends them
- A closable Operant acts on a `Close` where it is asleep, at a turn boundary where it works, and after the conclusion where it concludes, then takes its wrap-up turn; a continue-as-new never carries a `Close` over, the run closes in its place
- The idle clock runs only while the Operant is asleep with a Result set and none owed. It does not run while its own escalation is open, a sub has escalated and not closed, or `Spend.requested` holds, and starts again when each ends. It rides continue-as-new as `Resume.asleep_since`, which a run sets from `workflow.Now` where the clock starts and clears where it stops
- From `closing-v1`, a closed run takes one wrap-up turn before it ends: asleep, it wakes into it, and the inbox gains a `Closing` entry holding the recorded `Close` text after what it held unread. It takes a lease as any wake does, warm where the sandbox is still held, else a new sandbox with its grant's files staged, and makes one model call whose tool calls run. A `finish` in it is checked as any finish is, for unread input, a sub-Operant owing a Result and its declines, and a refused one leaves the Result before standing; one allowed runs the stages and `After` as any finish does. A Result that passes is the one archived, and reaches the delegator once, in the closed report; findings are not fed back, and where no Result is set the conclusion's state stands as it was. A `quit` is dropped, the Result before standing. A `Close` that arrives while the Operant works waits for the turn in flight, and while it concludes for the conclusion to end; a second `Close`, while closing or after, is dropped
- Where the wrap-up turn cannot run, the run archives at once with the Result before: a relet fails, the budget is spent, or a call waits at the provider's spend limit, as does a turn that fails for any cause but a cancel
- A close ends the run's open sub-Operants as any end does, after the wrap-up turn, then writes the `Archive`: the Charter's raw Temporal payload as an `Any` in `charter`, so a later start sends it as it arrived; the Origin; the Result; and a `Resume` normalized to the state a reader finds: phase Asleep, not waiting, no lease, every sub closed, and each slice still reserved for a sub charged whole to spent, so none is reserved. Archives of one ID each have a key of their own, a second close writing a second
- The workflow then completes with its last Result, releasing its sandbox. A sub that archives first signals its delegator the `OperantResult` that ends it, `closed` set: the delegator marks it closed, settles its slice and drops it from its live count, so a `Start` under the same key succeeds
- From `close-v1`, `Sub.Close` always signals `Close`, whatever the sub's definition, and marks the sub closed at once; before it, it request-cancels
- `operant.Revive(ctx, c, store, id, opts)` and `cmd/operant revive <ID> <text>` start the closed Operant `id` again from its latest archive record, read through `operant.LatestArchive`. It first reads the record's whole transcript, so one whose pages are gone is `ErrTranscriptGone`, and refuses a record whose `Resume.one_shot` is set, `ErrOneShot`. It then starts the record's `name` on the record's `task_queue` under the same workflow ID, with the record's raw Charter and a `Resume` that is the record's with `revived_from` set to its `archived_at`, its held entries released, its open escalation closed, and the options' `Text` added as a Message, the last entry. The start sets `WORKFLOW_ID_REUSE_POLICY_ALLOW_DUPLICATE`, which reuses the ID of an execution closed in any state, and `WORKFLOW_ID_CONFLICT_POLICY_FAIL` with `WorkflowExecutionErrorWhenAlreadyStarted`, so a running ID is `ErrReviveRunning`; `e2e`'s `TestRevive_StartPolicies` holds both against the suite's Temporal
- A revived run is a root: its Origin keeps the archived depth and budget and names no delegator, which may have ended or moved on, so nothing signals up and its Results are read with `GetResult` and `GetStatus`. Revival reads the record and not the closed run's history, so Temporal's retention of a closed run does not reach it; the record's lease is cleared, so the run assumes no sandbox, and each version marker is read afresh
- From `revive-v1`, a revived run is a new run that picks again what a first run records: in one `SideEffect`, the running definition's provider, model, tools, `Close` and `Idle`, so a model retired while it was archived does not strand it. Its context, transcript, Session, verdicts and spend are the record's. The transcript is `agent.v1` messages throughout, so a change of model is safe; a change of provider fails the run as `ProviderChanged`, since a reply can carry content only its own provider reads back, and that failure is the run's, after `Revive` has returned its run ID. From `route-move-v1`, a run that holds a choice revives on the route it ended on, as `model_choice` records it, and asks the config nothing; see the `route-move-v1` entry of [Conventions](#conventions)
- A revived run keeps its recorded grant, which rides in the Session, and takes a new sandbox through a relet at its first wake, staging the grant's assets before `Prepare`. Its first turn reads, in order, the new sandbox's notice, a `Revived` entry naming how long it was archived, measured in workflow time against `revived_from`, and the `Text`. No input to the Agent carries the archived ledger or grant
- How long an archive is kept, and so how long an Operant can be revived, is the bucket's lifecycle rule, which bounds the transcript beside it as well
- The archived ledger and the recorded grant are read by operators and workflow code, and are never an input to the Agent

## Possible Additions

- Offering tools by stage or by lease mode, which `Def.Possible` is named for
- A verdict that escalates to a person or a delegator
- A toolset's declarations of what it brings: private data, untrusted content, outside communication

## Conventions

The deploy order, recovery and rollback floors that follow from these are the README's [Upgrading](../../../README.md#upgrading).

- Before continue-as-new, Go drains pending `Message` signals into the inbox, or they are dropped
- The Result is set once After returns nil; a released sandbox expires on its grace
- A one-shot Operant completes once its Result is set and its lease, where one is still held, released, its workflow's value that Result. After runs on its quit too, `Quit` set and `Output` and `Artifacts` unset, and the quit stands though After refuses it. A lease lost once the Result is set ends it all the same, and one resumed with its Result and no lease completes at once
- A one-shot Operant without a lease, after a loss or a failed relet it sleeps through, waits for no Message: it relets at once, then 1m and 2m later. Past three relets in a row, none followed by a turn the Agent finished, it quits as its Agent would, its `Quit` naming the sandbox lost; After runs on that Result with an empty handle, and whatever error it returns, the workflow completes
- Each run reads the `warm-relet` version once, at its start: a run started before it deployed requests a new sandbox on every wake. A warm wake tells the Agent's next input "This is the same sandbox you left: your files and working directory stand.", and each wake logs one line with the outcome `warm`, `new` or `lost`, the sandbox id and the time since its release or loss, a run that gives up its relets logging `lost` with no sandbox; the release time is held in memory, so a run that continued as new reports its wake as `new` with no time; a sealed sandbox was probed before its first lease, and its re-lease leases that same sandbox
- Each run reads the `warm-needs-prepare` version once, at its start: from it, only a sandbox whose Prepare completed is relet warm, and a wake after a failed relet leases a new sandbox and runs Prepare; a run started before it deployed may relet warm the sandbox of a failed relet, its Prepare not run
- Each run reads the `warm-prepare` version once, at its start: from it, a warm wake of an Operant with `PrepareWarm` reruns Prepare, and the same-sandbox notice is followed by " Prepare ran again."; a run started before it deployed never reruns Prepare on a warm wake
- On a new sandbox, every Session key clears but those under `operant/`, and the Agent's next input says "This is a new sandbox: the last was released, or had closed, and what you left in it is gone.", followed, where Prepare is set, by " Prepare ran again."
- Each run reads the `release-on-finish` version once, past its first lease: a run past its first lease before `release-on-finish` deployed keeps that lease, asleep too, and runs no After until it continues as new
- Each run reads the `relet-sleeps-on-failure` version once, at its start: a run started before it deployed ends on any failed relet, and takes any deny as its answer. Which failures a later run sleeps through is `operant.twf`'s
- The first run reads the `one-shot-completes` version once, past its first lease, and from it records the definition's `OneShot`, which continue-as-new carries in `Resume`, so a later definition never reaches a run in flight or retained; a run past its first lease before it deployed is not one-shot. `Resume.one_shot` fails the run on a worker older than v0.2.6, which added it. Nor can such a worker replay a first run that recorded `OneShot`, whatever its value: the SDK leaves an unknown MutableSideEffect marker out of its count, so later commands' ids are off by one
- Each run reads the `gate-feedback-bounded` version once, at its start: from it, a failed gate's feedback keeps the head and tail of its output across every page, elided as a command's result is; a run started before it deployed feeds back every page whole
- Each run reads the `toolsets` version once, at its start: from it, each sandbox Request names the Def's toolsets but those `InWorkflow`, as recorded at that Request; a run started before it deployed names none, and is not checked. A worker older than v0.3.0 cannot replay the names' marker, as it is `OneShot`'s kind
- A sandboxes worker older than v0.3.0 drops a Request that names toolsets, which stays in the orchestrator's history: a newer one decodes it on replay, and the orchestrator sticks on `TMPRL1100`
- The TypeSpec recorded for any Request the orchestrator granted a type to holds that type's toolsets, as does the input of the Sandbox it started. A sandboxes worker older than v0.3.0 decodes neither, and fails both workflows on `unknown field "toolsets"`
- An Operant built before a deny's `cause`, of v0.2.3, or its `sandbox_id`, of v0.2.4, decodes no deny carrying it, and fails denied with an empty reason. A worker older than v0.2.4 decodes no Resume holding `held`. One older than v0.3.0 decodes none holding `entries` or `phase`, which every Resume since carries
- `Resume.inbox` is read for the recorded histories that start from it, and never written. A Resume holding `running`, as one a worker older than v0.3.0 recorded mid-work does, does not decode
- `agent.v1.State` reserves `cwd` and `cursors`, so a Resume that a worker older than v0.3.0 recorded with either does not decode. Nor does such a worker decode a Resume holding `session`
- `agent.v1.State.model_choice` records a run's `ModelChoice`: its definition's `Job.Type`, the model config that answered and its revision, the `Flex` that bounds a move, and the order of routes the run may use, first the one it starts on. A route holds the provider, the model as its maker names it, the tier, effort, `max_output`, timeout, endpoint, `zdr` and price its config gave, so replay never reads the config; the first route's effort, `max_output`, endpoint and `zdr` ride each `CallModel`, and from `route-timeout-v1` its `timeout`, which bounds the call ([Conventions](#conventions)). Where the definition's `Job.Data` is not empty, the choice records it as `data`, and every route of its order is one the config clears for that class: clearance is a route's `cleared` list, held by the config and never sent on the wire, and `Allow` stays the outer bound that no config edit widens. A job left with no cleared route fails as `NoRoute` before any call. A `zdr` route makes the OpenRouter adapter hold the request to zero data retention on the route's endpoint, with no fallback, and fail the call as `ModelMismatch` where another endpoint served it; other providers receive `zdr` in `CallModelInput.zdr`. `current` indexes the route the run calls, unset while it is the first, and `moves` holds each `Move` the run has made within the choice, in order, as `from`, `to` and the `MoveCause`; `State.provider` and `State.model` are those of `order[current]`. A run that has not moved records neither. The choice is unset in a pinned run, and in a run recorded before the field
- Each run, and each reviewer, reads the `model-choice-v1` version once, at its start, whatever its definition holds. From it, a definition that pins no provider chooses through `agent.v1.ChooseModel`, on the run's own task queue, asking for the workflow type, the job, the definition's `Job.Allow`, its `Model` and its `Job.Data`. A definition that pins a model and no provider asks for that model alone: the answer keeps only that model's routes, matched by exact id, a dated snapshot included, records flex `FLEX_SAME_MODEL`, and starts on the first the worker serves and `Allow` names; a run continued as new asks again under the running definition's `Model` as under its `Allow`. A first run records the definition's `Job.Type` in the brief's `SideEffect`, omitted where it pins a provider, and chooses before its first lease, so a job with no route costs no sandbox; it starts on the first route of the order. A reviewer's recorded `State` holds no provider where its definition pins none, and it chooses after that `SideEffect`, before its Agent's first call. A revived run whose recorded pick holds no provider chooses in place of reading it, and fails as `ProviderChanged` where the first route's provider is not the archived run's; from `route-move-v1` such a run that holds a `model_choice` with a route keeps it, asks the config nothing, and takes the provider and model of `order[current]`, whatever the running definition's `Allow`, `Job.Data` and `Model` now say, which take effect at the next continue-as-new re-choice; a revived run of a definition that pins a provider holds no `model_choice`. A run continued as new holding a `model_choice` whose `flex` is `FLEX_PINNED` keeps its recorded choice and route; from `model-clearance-v1` it records the running definition's ask in a `SideEffect` and fails as `NoRoute` where the asked `Job.Data` is not empty and differs from the recorded `data`, and a run recorded before the marker asks nothing. Any other records the running definition's `Job.Allow`, `Model` and `Job.Data` in a `SideEffect`, which holds none where that definition now pins a provider, so an empty `Allow` never widens the run; it then chooses again for its recorded job under that `Allow`. It takes the answer, route and choice both, only where the new first route's provider is the run's own, and keeps its recorded choice and route otherwise, so the recorded choice's first route is always the run's; from `route-move-v1` it takes the answer where the recorded `flex` allows the new first route from the recorded first route, on any provider, and the answer starts at `current` 0 with no moves (`MOVE_CAUSE_COST`), and otherwise it keeps the recorded choice, its `current` and its moves; a choice that fails there past its retries, other than by a cancel, is logged, and the run keeps its recorded choice and route. Where the asked `Job.Data` is not empty and differs from the recorded `data`, a failed choice, or a first route of another provider, fails the run as `NoRoute`. Each choice is recorded in the history, so replay never asks the config, and the recorded job, `model_choice` or `Allow`, never the running definition, decides whether a run chooses. A pinned definition adds no command beyond the marker, so a run recorded before it, and one pinned after it, replays under a definition that names a job, and the reverse. A worker older than the first release carrying `model-choice-v1` does not decode `State.model_choice`, so an operant worker rolls back no further than that release once any definition names a job and pins no provider, and no further than the release carrying a route's new fields or a definition's model-only pin once a run has recorded one, and no further than the release carrying `model-clearance-v1` once a pinned run has continued as new under it
- The offering is recorded, but a Tool's Decode and Call are the running definition's, and are replayed: changing or dropping one sticks a run whose current history already called it. A change takes `workflow.GetVersion` in the Call, or running Operants finished or closed first; a drop, or a Decode refusing what it accepted, takes the latter. "No longer served" answers only calls made after the drop
- Each run reads the `stages-v1` version once, where its first conclusion begins, and nothing branches on it. A definition with only `Command` gates in one Stage emits the commands a worker older than v0.3.0 emitted for its gates, so the histories it recorded replay. An application that reorders or adds gates, or adds a `Review`, changes its own workflow code, and versions that change itself
- A run requests a `ReadWriteSandbox` exactly when its definition holds a `Review` at the request, and records which kind it holds in `Resume.read_write`. With a reviewer, a conclusion releases its write lease and requests a read lease, and requests a write lease again before feedback wakes the Agent; the sandbox's deletion deadline only moves later, so the gap deletes nothing. A read lease is cooperative: nothing stops a holder's write
- A run never continues as new while Concluding: one that has concluded 20 times continues as new in Working, between two. `Resume.concluding` carries the attempt, the conclusions, the standing and settled findings, the pending `LeftOut` and each reviewer's next finding number
- A reviewer is a child workflow, ID `<operant id>/review/<name>/<conclusion>`, on the Operant's task queue, parent-close policy request-cancel. It renews its read lease as an Operant does and releases it on every end
- Each run reads the `subs-v1` version once, first: from it, the run is a delegator, signals its delegator each Result and an end without one, and closes its sub-Operants on its end; a run started before it deployed holds no scope, so `Start` refuses it `NotDelegator`, and signals nothing. From its version 2, an offered sub-Operant's Result reaches the inbox and the run waits on what its subs owe; a run at version 1 concludes over an owed Result until it continues as new, and reads a sub's Result only through `Subs`
- An Agent's conversation is kept as a transcript: an append-only log of pages in a store, which the contract names through an `agent.v1.TranscriptRef` of an `id`, a `length` and a `head`. A page holds one `CallModel`'s `append`, the messages added since the ref's last, then its reply, and names its predecessor's sha256; the first starts at 0 and names none. A page is keyed `<escaped workflow id>/<first run id>/<start>-<sha256>`, relative to the store, which scopes it (a deployment may prefix it, as by namespace), the hash over the page's deterministic proto marshal, so a late or retried attempt with another reply lands under another key and is never read. The workflow id is escaped into one segment, so a reviewer's `<operant id>/review/<name>/<conclusion>` never lists under its Operant, and the first run id makes a reused workflow id a new transcript. `Read` returns exactly the prefix the ref names: it walks back from `head`, checks each page's hash against the one its successor names, and stops at `length` messages. The workflow builds the first ref, `{id, 0, ""}`, from the escaped workflow id and `workflow.GetInfo(ctx).FirstRunID`, and thereafter carries only refs an activity returned, so replay reads no store. The store is an interface of put, get and list that the spec binds to no provider. A page is never deleted, and its compression is not specified
- With a transcript, `CallModel` reads the ref's prefix, calls the provider on that prefix then `append`, writes one page and returns the reply with the new ref; a failed call writes nothing. `State` holds the ref and the latest `reply`, its `context` the messages the transcript does not hold yet; `Interrupt` reads the open calls from `State.reply` and the answered ids from `context`, and while `reply` is unset walks `context` as it does without a transcript, and `Status.transcript` names the Operant's own Agent's ref. `tools` stays inline in each `CallModelInput`. The images the transcript holds count against `imageBudget` through the Session key `operant/images`, their base64 bytes, which a new sandbox keeps as it keeps the context
- Each Agent reads the `transcript-v1` version once, in `loop.NewAgent`, which takes the workflow context, so the Operant's run and each reviewer child read it. At the `DefaultVersion`, the Agent sends `CallModelInput.context` whole, as recorded, and the transcript fields stay unset, so every history recorded before it replays. A run resumed from a whole context appends all of it in its first call.
- An Operant's budget is the workflow's, in tokens: each `CallModelOutput.usage` counted as `Budget` defines. No figure, remainder, request or grant reaches the Agent's prompt, tools, tool results or inbox. Each run reads the `budget-v1` version once, at its start: from it, the run counts what each call spent in `Spend`, checks spent and reserved against the budget before each `CallModel`, and carries its `Spend`, grants included, in `Status`, `Resume` and `OperantResult.spent`, which adds what it reserved; a run with no budget drops a grant. A run started before it deployed counts nothing and checks nothing, so every recorded history replays. From `budget-v1`'s version 4, a reviewer's calls count against the budget of the Operant that started it, and a reviewer at the provider's spend limit waits on a grant, as the Operant does
- From `budget-v1`, `Resume.spend` and `OperantResult.spent` are written, which a worker older than the first release carrying `budget-v1` does not decode, so an operant worker rolls back no further than that release
- From `transcript-v1`, an Agent's `State.context` holds only what its transcript does not, which a worker older than the first release carrying `transcript-v1` would send as the whole conversation, so an operant worker rolls back no further than that release
- From `budget-v1`'s version 2, a delegator funds its subs and a run waiting on a grant asks its delegator: `Start` records each slice, and whether the sub is one-shot, in a `SideEffect` before its child starts, a run resumed holding slices records the latter once more, and a coroutine answers `BudgetRequest` and `BudgetGrant` as they arrive, recording each grant's slice and signalling it. A run at version 1 starts unlimited subs and asks nothing, so its recorded history replays; a worker older than the first release carrying version 2 does not replay a run at it, so an operant worker rolls back no further than that release
- From `budget-v1`'s version 3, a call the provider refuses at its spend limit waits on a grant, and a delegator holds a request not short of tokens until a grant reaches it. A run at version 2 fails on the refusal and funds every request it holds, so its recorded history replays; a worker older than the first release carrying version 3 does not replay a run at it, so an operant worker rolls back no further than that release
- From `budget-v1`'s version 4, a reviewer's calls are counted and a reviewer at the provider's spend limit waits on a grant through its Operant: the Operant sets `ReviewInput.counted`, and a reviewer started without it counts nothing and fails on the refusal. A run at version 3 counts no reviewer call, so its recorded history replays; a worker older than the first release carrying version 4 does not replay a run at it, so an operant worker rolls back no further than that release
- A delegator that funds its subs reads the `sub-terminated` version once, at its start: from it, each funded sub's child close read as a termination settles the sub as `OperantResult{failed: "terminated"}` and returns its slice. A run recorded before it settles nothing at a termination, so its recorded history replays. A worker older than the first release carrying `sub-terminated` does not replay a run at it that settled a termination, so an operant worker rolls back no further than that release
- A delegator that funds its subs reads the `budget-crossing` version once, at its start: from it, a request carrying a budget under the slice held for its sub is dropped. A run recorded before it reads every request by its figure, so its recorded history replays. A worker older than the first release carrying `budget-crossing` does not replay a run at it that dropped a request, so an operant worker rolls back no further than that release
- Each run reads the `ledger-v1` version once, at its start: from it, a first run records its canaries, the loop appends to the [ledger](#ledger), and a consequential detection opens the escalation, which holds a turn with no tool call; a run started before it deployed keeps none, and `GetLedger` answers it empty, so its recorded history replays. A worker older than the first release carrying `ledger-v1` does not replay a run at it, so an operant worker rolls back no further than that release
- Each run reads the `model-calls-v1` version once, at its start, whatever its definition holds, and adds no command beyond its marker: from it, with `ledger-v1`, the loop appends to the ledger's [`model_calls`](#ledger); a run recorded before it appends none, its recorded history replays, and a worker older than the first release carrying `model-calls-v1` does not decode `Ledger.model_calls`, so an operant worker rolls back no further than that release once a run has recorded one
- Each Agent reads the `route-timeout-v1` version once, in `loop.NewAgent`, beside `transcript-v1`, and adds no command beyond its marker: from it, where the recorded choice's first route sets a `timeout`, each `CallModel` carries it as `CallModelInput.timeout` and its schedule-to-close window is that timeout and one minute, the minute letting the adapter's own cut, which fails as `Unavailable`, come before the window's. Where the route sets none, or before the version, the window is the fixed 10 minutes and the adapter's own bound, 9 minutes, applies. An adapter cuts an attempt at 1 hour at the longest, whatever the route's timeout. A provider serves a timeout past 9 minutes with a streaming request, which heartbeats as the reply arrives; the Anthropic and OpenRouter providers do, and the OpenAI provider bounds its request by the timeout. The window is read from the recorded route, so replay never reads the config. A run recorded before it replays, and a worker older than the first release carrying `route-timeout-v1` does not decode `CallModelInput.timeout`, so an operant worker rolls back no further than that release once a run has recorded a route that sets a timeout
- Each Agent reads the `route-move-v1` version once, in `loop.NewAgent`, beside `route-timeout-v1`, and each run once, at its start, and adds no command beyond its marker: from it, a `CallModel` that fails, in a turn, a wrap-up turn or a reviewer's, moves the run to its next route and calls again in the same turn. A failure of type `Unavailable`, or a timeout of the call's window with no other type, has the cause `MOVE_CAUSE_UNAVAILABLE`, and one of type `SpendLimit` `MOVE_CAUSE_SPEND_LIMIT`; a cancel, `RouteRejected`, a refusal, a truncation, a bad context, a mismatch and any other failure do not move the run. The next route is the first route of `ModelChoice.order` after `current` that the recorded `flex` allows from `order[0]`: `FLEX_SAME_MODEL` one of the same model, `FLEX_SAME_TIER` one of the same non-empty tier, `FLEX_ANY_CAPABLE` any, `FLEX_PINNED` none; and, for `MOVE_CAUSE_SPEND_LIMIT`, one on a provider other than that of `order[current]`. The move sets `current` to its index, appends `Move{from, to, cause}` to `moves`, and sets `State.provider` and `State.model` to that route's; the next call carries that route's effort, `max_output`, endpoint, `zdr` and timeout, and its window. The transcript is `agent.v1` messages throughout, and the failed call wrote none, so the call repeats on it as it was; the prompt cache is written again once on the new route. Routes move forward only, so a choice makes at most `len(order)-1` moves, and a route of the order was kept by `ChooseModel` within the worker's served providers, the definition's `Allow` and its data class, so a move never widens where data goes. With no route left, the failure is the run's as before: a `SpendLimit` waits on a grant, and any other fails the turn. The next route is a function of `order`, `current`, `flex` and the recorded failure, so replay never reads a config or a provider. A run recorded before the marker replays as it did, calling `order[0]` and failing as it failed, and a worker older than the first release carrying `route-move-v1` does not read the marker nor decode `ModelChoice.current` and `moves`, so an operant worker rolls back no further than the first release carrying `route-move-v1` once one has run. A re-choice is recorded as the new choice itself, so no `Move` carries `MOVE_CAUSE_COST`. The moves depend on the recorded choice only, so a `ModelConfig` of any source, a file or memory, drives them alike
- Each run, and `operant.Delegator`, reads the `close-v1` version once, at its start, whatever its definition holds. From it, a first run's brief `SideEffect` records `Close` and `Idle` where set, `Sub.Close` signals `Close` where it request-cancelled, and a `Close` signal archives a closable run and cancels any other; a run recorded before it ends on a `Close` as a cancel, and its recorded history replays. A run whose definition sets neither field, and that neither calls `Sub.Close` nor receives a `Close`, adds no command beyond the marker. A worker older than the first release carrying `close-v1` cannot replay a `Sub.Close` signal, a run cancelled by a `Close` or an archive, nor decode `Resume.close`, `idle` or `asleep_since`, so an operant worker rolls back no further than that release once any run has called `Sub.Close`, received a `Close`, or been given a definition that sets `Close` or `Idle`
- Each run reads the `closing-v1` version once, at its start, beside `close-v1`, whatever its definition holds, and adds no command beyond its marker: from it, a closable run takes its [wrap-up turn](#closing) before it archives. A run recorded under `close-v1` and not `closing-v1`, `Closable/closed.json` among them, archives with no turn, so its recorded history replays. A worker older than the first release carrying `closing-v1` does not replay a run that took the turn, so an operant worker rolls back no further than that release once any closable run has been closed
- Each run reads the `revive-v1` version once, at its start, beside `closing-v1`, whatever its definition holds: from it, a run whose `Resume.revived_from` is set records the definition's provider, model, tools, `Close` and `Idle` in one `SideEffect` and reads the time it was archived. Any other run adds no command beyond the marker. A run recorded before it replays, and a worker older than the first release carrying `revive-v1` does not decode `Resume.revived_from` nor the `Revived` entry, so an operant worker rolls back no further than that release once any Operant has been revived
- Each run reads the `grant-v1` version once, at its start, whatever its definition holds, and adds no command beyond its marker: from it, a first run's brief `SideEffect` resolves the [grant](#grant) where the definition has `Grants`, its recorded fields `Grant` and `Refused` omitted where it has none, so such a run records what it recorded before. A run recorded before it holds no grant, and `GetGrant` answers it empty, so its recorded history replays; a resumed run reads its grant from the Session whatever its version, and the recorded grant, never the running definition, decides whether a replay holds one. A worker older than the first release carrying `grant-v1` replays a first run recorded under it but drops its grant at continue-as-new, and fails a resumed run whose Session holds `operant/grant`, a type it cannot decode; so once a definition holds `Grants` an operant worker rolls back no further than that release
- Each run reads the `deliver-v1` version once, at its start, whatever its definition holds, and adds no command beyond its marker for a run with no grant: from it, a run holding a grant [delivers](#grant) it. A run recorded before it, `granted-placed.json` among them, stages, admits and offers nothing, so its recorded history replays, until its next continue-as-new, from which the run that follows delivers; the recorded grant, never the running definition, decides whether a run delivers, and a provider's `Stage` and `Admit` emit what its code emits, so a provider versions a change to them itself. A provider stays in `Data` while any run's recorded grant holds its kind: dropping it leaves the runs in flight unreplayable, and only a run continued after the drop, its recorded grant holding the kind, fails as `NoProvider`. A worker older than the first release carrying `deliver-v1` does not replay a run at it, so an operant worker rolls back no further than that release
- Narrowing adds no version marker: `Narrow` and a provider's `Contains` run only inside the brief's `SideEffect` and the offering's, and every command after them follows from the value recorded, never from the running definition, so a history recorded without `Narrow` replays under a definition that adds it, and the reverse. A worker older than the first release carrying the narrowing ignores the offering's recorded refusal, and replaying one would start the sub, so an operant worker rolls back no further than that release
- Each run reads the `hear-lease-lost` version once, at its start: from it, a lease lost to a deny, an unanswered renewal or a renewal that cannot be sent leaves the run asleep; a run started before it deployed reads a deny only while it awaits an answer, and fails on any of the three

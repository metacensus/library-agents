package operant

import (
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	enumspb "go.temporal.io/api/enums/v1"
	historypb "go.temporal.io/api/history/v1"
	"go.temporal.io/sdk/converter"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"
	"google.golang.org/protobuf/proto"

	agentv1 "github.com/metacensus/library-agents/gen/agent/v1"
	operantv1 "github.com/metacensus/library-agents/gen/operant/v1"
	sandboxv1 "github.com/metacensus/library-agents/gen/sandbox/v1"
	"github.com/metacensus/library-agents/internal/histories"
	agent "github.com/metacensus/library-agents/lib/agent/v1"
	"github.com/metacensus/library-agents/lib/codec/v1"
	"github.com/metacensus/library-agents/lib/data"
	"github.com/metacensus/library-agents/lib/grant"
	"github.com/metacensus/library-agents/lib/sandbox/v1/handle"
)

// replayID is the workflow id the replayer runs every history as.
const replayID = "ReplayId"

// Histories come from TestOperant_Record.
func TestOperant_Replay(t *testing.T) {
	for _, file := range histories.Files(t, ".") {
		t.Run(file, func(t *testing.T) {
			h := histories.Read(t, file)
			if strings.HasSuffix(file, "/asleep-continued-as-new.json") {
				checkAsleep(t, h)
			}
			if strings.Contains(file, "/Staged/") {
				checkStaged(t, h)
			}
			if strings.HasSuffix(file, "/large-payload.json") {
				checkCompressed(t, h)
			}
			if strings.Contains(file, "/transcribed-") {
				checkTranscribed(t, h)
			}
			replayer := histories.Replayer(t)
			Register(replayer, unconfigured, recorded(false))
			Register(replayer, unconfigured, recorded(true))
			Register(replayer, unconfigured, staged())
			Register(replayer, unconfigured, reviewedRecorded())
			Register(replayer, unconfigured, lead())
			Register(replayer, unconfigured, offering("replayed"))
			Register(replayer, unconfigured, messaging())
			Register(replayer, unconfigured, waiting())
			Register(replayer, unconfigured, guarded("rm -rf /"))
			Register(replayer, unconfigured, canariedRecorded(netrc, metadata))
			granted := placing
			if strings.HasSuffix(file, "/"+continued) || strings.HasSuffix(file, "/revived.json") {
				granted = admitting
			}
			// A recorded grant is never narrowed again.
			Register(replayer, unconfigured, grantedRecorded(verbatim(granted)))
			Register(replayer, unconfigured, closableRecorded())
			Register(replayer, unconfigured, chosenRecorded())
			Register(replayer, unconfigured, routeRead(nil, false))
			Register(replayer, unconfigured, routeRead(nil, true))
			replayer.RegisterWorkflowWithOptions(fan, workflow.RegisterOptions{Name: "Fan"})
			if err := replayer.ReplayWorkflowHistoryFromJSONFile(nil, file); err != nil {
				t.Fatal(err)
			}
		})
	}
}

// The Close and Idle a run records are the ones it replays under, whatever the
// definition says now.
func TestOperant_ReplayClosable(t *testing.T) {
	for _, file := range []string{"testdata/replay-1.53/Closable/closed.json", "testdata/replay-1.53/Closable/idle-closed.json", "testdata/replay-1.53/Closable/wrapped.json"} {
		for name, edit := range map[string]func(*testOperant){
			"the definition that recorded it": func(*testOperant) {},
			"neither field":                   func(op *testOperant) { op.Close, op.Idle = "", 0 },
			"other fields":                    func(op *testOperant) { op.Close, op.Idle = "other", 7*time.Hour },
		} {
			t.Run(file+" - "+name, func(t *testing.T) {
				op := closableRecorded()
				edit(&op)
				replayer := histories.Replayer(t)
				Register(replayer, unconfigured, op)
				if err := replayer.ReplayWorkflowHistoryFromJSONFile(nil, file); err != nil {
					t.Fatal(err)
				}
			})
		}
	}
}

// A recorded choice is never asked for again: the replayer runs no activity,
// so no model config answers, and Chosen's histories replay under any change
// to the definition's job or pin. A history recorded pinned replays under a
// definition that names a job.
func TestOperant_ReplayChosen(t *testing.T) {
	pinned := chosenRecorded()
	pinned.Agent.Provider, pinned.Agent.Model, pinned.Agent.Job = "test", "claude-other", agent.Job{}
	other := chosenRecorded()
	other.Agent.Job.Type = "summarize"
	naming := recorded(false)
	naming.Agent.Provider, naming.Agent.Model, naming.Agent.Job.Type = "", "", "author"
	tests := []struct {
		name  string
		files []string
		op    testOperant
	}{
		{name: "success - the definition that recorded it", files: chosenFiles, op: chosenRecorded()},
		{name: "success - a definition that pins a model", files: chosenFiles, op: pinned},
		{name: "success - a definition that names another job", files: chosenFiles, op: other},
		{name: "success - a pinned history under a definition that names a job", files: []string{"testdata/replay-1.53/Test/provider-recorded.json", "testdata/replay-1.53/Test/resumed.json"}, op: naming},
	}
	for _, tt := range tests {
		for _, file := range tt.files {
			t.Run(tt.name+"/"+file, func(t *testing.T) {
				histories.Read(t, file)
				replayer := histories.Replayer(t)
				Register(replayer, unconfigured, tt.op)
				if err := replayer.ReplayWorkflowHistoryFromJSONFile(nil, file); err != nil {
					t.Fatal(err)
				}
			})
		}
	}
}

// chosenFiles are the histories of a first run and a continued one that chose,
// route-timeout.json one recorded before route-move-v1, and route-moved.json
// one of a run whose first call failed as Unavailable and moved to the next
// route: it replays with no config and under any provider, since the move is
// read from the recorded failure.
var chosenFiles = []string{"testdata/replay-1.53/Chosen/model-chosen.json", "testdata/replay-1.53/Chosen/model-rechosen.json", "testdata/replay-1.53/Chosen/route-timeout.json", "testdata/replay-1.53/Chosen/route-moved.json"}

// A gate and After read the provider and model of the route the run calls,
// from the recorded choice, so each history replays as recorded, and replay
// fails where the read starts to use a SideEffect or an activity. The moved
// run's first call failed as Unavailable, so it reads its second route.
func TestOperant_ReplayRouteRead(t *testing.T) {
	for _, moved := range []bool{false, true} {
		file := "testdata/replay-1.53/RouteRead/route-read.json"
		if moved {
			file = "testdata/replay-1.53/RouteReadMoved/route-read-moved.json"
		}
		histories.Read(t, file)
		tests := []struct {
			name    string
			reading func(workflow.Context)
			wantErr bool
		}{
			{name: "success - a plain read"},
			{name: "failure - a read in a SideEffect", wantErr: true, reading: func(ctx workflow.Context) {
				workflow.SideEffect(ctx, func(workflow.Context) any { return "test" })
			}},
			{name: "failure - a read by an activity", wantErr: true, reading: func(ctx workflow.Context) {
				workflow.ExecuteActivity(workflow.WithActivityOptions(ctx, workflow.ActivityOptions{StartToCloseTimeout: time.Minute}), "Route")
			}},
		}
		for _, tt := range tests {
			t.Run(fmt.Sprintf("%s moved %t", tt.name, moved), func(t *testing.T) {
				replayer := histories.Replayer(t)
				Register(replayer, unconfigured, routeRead(tt.reading, moved))
				if err := replayer.ReplayWorkflowHistoryFromJSONFile(nil, file); (err != nil) != tt.wantErr {
					t.Errorf("replay error %v, want error %v", err, tt.wantErr)
				}
			})
		}
	}
}

// A recorded verdict is never derived again: guarded's history replays under
// any change to the definition's Policy.
func TestOperant_ReplayGuarded(t *testing.T) {
	const file = "testdata/replay-1.53/Guarded/guarded-allow-then-refuse.json"
	unguarded := recorded(false)
	unguarded.Name = "Guarded"
	tests := []struct {
		name string
		op   testOperant
	}{
		{name: "success - the definition that recorded it", op: guarded("rm -rf /")},
		{name: "success - a guard that answers the opposite", op: guarded("ls")},
		{name: "success - no Policy at all", op: unguarded},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			histories.Read(t, file)
			replayer := histories.Replayer(t)
			Register(replayer, unconfigured, tt.op)
			if err := replayer.ReplayWorkflowHistoryFromJSONFile(nil, file); err != nil {
				t.Fatal(err)
			}
		})
	}
}

// A recorded canary and a recorded detection are never derived again:
// canaried's histories replay under any change to the definition's Canaries,
// or to how it decodes the calls that touched them. In canary-detected-in-args
// a mark is in a call's arguments alone, and its detection holds the run.
func TestOperant_ReplayCanaried(t *testing.T) {
	files := []string{"testdata/replay-1.53/Canaried/canary-detected.json", "testdata/replay-1.53/Canaried/canary-detected-in-args.json"}
	elsewhere := &operantv1.Canary{Name: "netrc", Tag: operantv1.Tag_TAG_SILENT, Marks: []string{"/root/.netrc"}}
	tests := []struct {
		name string
		op   testOperant
	}{
		{name: "success - the definition that recorded it", op: canariedRecorded(netrc, metadata)},
		{name: "success - a canary of the same name with other marks and tag", op: canariedRecorded(elsewhere)},
		{name: "success - no canaries at all", op: canariedRecorded()},
		{name: "success - a run tool whose Decode returns other arguments", op: redecoded(canariedRecorded(netrc, metadata), &sandboxv1.RunArgs{Command: "ls"})},
	}
	for _, tt := range tests {
		for _, file := range files {
			t.Run(tt.name+"/"+file, func(t *testing.T) {
				histories.Read(t, file)
				replayer := histories.Replayer(t)
				Register(replayer, unconfigured, tt.op)
				if err := replayer.ReplayWorkflowHistoryFromJSONFile(nil, file); err != nil {
					t.Fatal(err)
				}
			})
		}
	}
}

// continued is the granted history of a continued run, which admits through admitActivity.
const continued = "granted-continued.json"

// A recorded grant is never resolved again: each granted history replays
// under any change to the definition's Grants or Place, staged ones with the
// same Data; one recorded before deliver-v1 stages nothing, under a definition
// that delivers; a continued run admits after its lease's renewals start;
// a history recorded with no Grants replays under a definition that adds
// them, with Data; and a narrowing, at the run's start or at an offering, is
// never run again.
func TestOperant_ReplayGranted(t *testing.T) {
	const (
		placed   = "testdata/replay-1.53/Granted/granted-placed.json"
		staged   = "testdata/replay-1.53/Granted/granted-staged.json"
		failed   = "testdata/replay-1.53/Granted/granted-staging-failed.json"
		resumed  = "testdata/replay-1.53/Granted/" + continued
		narrowed = "testdata/replay-1.53/Granted/granted-narrowed.json"
		refused  = "testdata/replay-1.53/Offering/sub-narrow-refused.json"
	)
	other := grant.Set{Name: "other", Access: []grant.Access{{Kind: papersKind, Scope: "repos/*", Level: grant.Read, Deliver: grant.Placed}}}
	type testCase struct {
		name string
		file string
		op   testOperant
	}
	var tests []testCase
	for _, file := range []string{placed, staged, failed} {
		tests = append(tests,
			testCase{name: "success - the definition that recorded it", file: file, op: grantedRecorded(placing)},
			testCase{name: "success - other sets", file: file, op: grantedRecorded(providing(granting([]grant.Set{other}, data.Asset{Set: "other", Kind: papersKind, Ref: "repos/r", Path: "r"}), fake{}))},
			testCase{name: "success - another Place", file: file, op: grantedRecorded(providing(granting([]grant.Set{papers}, data.Asset{Set: papersName, Kind: papersKind, Ref: "papers-m3e9/other.pdf", Path: "other.pdf"}), fake{}))},
		)
	}
	for _, file := range []string{staged, failed} {
		tests = append(tests, testCase{name: "success - Grants removed, Data kept", file: file, op: grantedRecorded(dataKinds(data.Kind{Name: papersKind, Needs: needs, Provider: fake{}}))})
	}
	tests = append(tests,
		testCase{name: "success - the definition that recorded it", file: resumed, op: grantedRecorded(admitting)},
		testCase{name: "success - Grants removed, Data kept", file: resumed, op: grantedRecorded(dataKinds(data.Kind{Name: papersKind, Needs: needs, Provider: fake{admits: true}}))},
		testCase{name: "success - no Grants at all", file: placed, op: grantedRecorded(nil)},
		testCase{name: "success - a definition that delivers, admitting through an activity and offering a tool", file: placed, op: grantedRecorded(delivering)},
		testCase{name: "success - a history recorded with no Grants, under a definition that adds them", file: "testdata/replay-1.53/Test/quit.json", op: func() testOperant {
			op := recorded(false)
			delivering(&op)
			return op
		}()},
		testCase{name: "success - the definition that recorded it", file: narrowed, op: grantedRecorded(narrowedPlacing)},
		testCase{name: "success - a Narrow returning wider Access within the sets", file: narrowed, op: grantedRecorded(verbatim(narrowedPlacing))},
		testCase{name: "success - no Narrow", file: narrowed, op: grantedRecorded(func(op *testOperant) {
			narrowedPlacing(op)
			op.Narrow = nil
		})},
		testCase{name: "success - a provider without Contains", file: narrowed, op: grantedRecorded(func(op *testOperant) {
			narrowedPlacing(op)
			op.Data[0].Provider = fake{}
		})},
		testCase{name: "success - the definition that recorded it", file: refused, op: narrowOffering()},
		testCase{name: "success - a sub whose Narrow accepts every fill, the recorded refusal standing", file: refused, op: offered("recorded", verbatim(narrowing))},
		testCase{name: "success - a sub whose Narrow refuses every fill, the recorded start standing", file: refused, op: offered("recorded", func(op *testOperant) {
			narrowing(op)
			op.Narrow = func(*agentv1.Task) []grant.Access {
				return []grant.Access{{Kind: papersKind, Scope: elsewhereRoot, Level: grant.Read, Deliver: grant.Placed}}
			}
		})},
	)
	for _, tt := range tests {
		t.Run(tt.name+"/"+tt.file, func(t *testing.T) {
			h := histories.Read(t, tt.file)
			switch tt.file {
			case "testdata/replay-1.53/Test/quit.json":
			case refused:
				checkOutside(t, h)
			case resumed:
				checkContinued(t, h)
			default:
				checkGranted(t, h)
			}
			if got, want := delivered(h), tt.file == staged || tt.file == failed || tt.file == resumed || tt.file == narrowed || tt.file == refused; got != want {
				t.Fatalf("the history records %s: %t, want %t", deliverChange, got, want)
			}
			replayer := histories.Replayer(t)
			Register(replayer, unconfigured, tt.op)
			if err := replayer.ReplayWorkflowHistoryFromJSONFile(nil, tt.file); err != nil {
				t.Fatal(err)
			}
		})
	}
}

// checkGranted fails unless h's first SideEffect, the brief, records a grant.
func checkGranted(t *testing.T, h *historypb.History) {
	t.Helper()
	for _, e := range h.GetEvents() {
		m := e.GetMarkerRecordedEventAttributes()
		if m.GetMarkerName() != "SideEffect" {
			continue
		}
		if data := m.GetDetails()["data"]; data == nil || !strings.Contains(string(data.GetPayloads()[0].GetData()), `"Grant":`) {
			t.Fatalf("the brief's SideEffect records %v, want a grant", data)
		}
		return
	}
	t.Fatal("the history records no SideEffect")
}

// checkOutside fails unless h's offering records one fill outside, then one inside.
func checkOutside(t *testing.T, h *historypb.History) {
	t.Helper()
	var fillings []string
	for _, e := range h.GetEvents() {
		m := e.GetMarkerRecordedEventAttributes()
		if data := m.GetDetails()["data"]; m.GetMarkerName() == "SideEffect" && strings.Contains(string(data.GetPayloads()[0].GetData()), `"Unmarshalable":`) {
			fillings = append(fillings, string(data.GetPayloads()[0].GetData()))
		}
	}
	if len(fillings) != 2 || !strings.Contains(fillings[0], `"Outside":true`) || strings.Contains(fillings[1], "Outside") {
		t.Fatalf("the offering records %q, want one filling outside, then one inside", fillings)
	}
}

// checkContinued fails unless h's first commands are the version markers,
// then admitActivity, in the workflow task that renews the lease.
func checkContinued(t *testing.T, h *historypb.History) {
	t.Helper()
	for _, e := range h.GetEvents() {
		switch e.GetEventType() {
		case enumspb.EVENT_TYPE_MARKER_RECORDED, enumspb.EVENT_TYPE_UPSERT_WORKFLOW_SEARCH_ATTRIBUTES,
			enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED, enumspb.EVENT_TYPE_WORKFLOW_TASK_SCHEDULED, enumspb.EVENT_TYPE_WORKFLOW_TASK_STARTED, enumspb.EVENT_TYPE_WORKFLOW_TASK_COMPLETED:
			continue
		case enumspb.EVENT_TYPE_ACTIVITY_TASK_SCHEDULED:
			if name := e.GetActivityTaskScheduledEventAttributes().GetActivityType().GetName(); name != admitActivity {
				t.Fatalf("event %d schedules %s, want %s", e.GetEventId(), name, admitActivity)
			}
		default:
			t.Fatalf("event %d is %v, want %s's scheduling", e.GetEventId(), e.GetEventType(), admitActivity)
		}
		next := h.GetEvents()[e.GetEventId()] // ids count from 1, so this is the event after e
		if next.GetSignalExternalWorkflowExecutionInitiatedEventAttributes().GetSignalName() != sandboxv1.LeaseRequestSignalName {
			t.Fatalf("event %d is %v, want the lease's renewal", next.GetEventId(), next.GetEventType())
		}
		return
	}
	t.Fatalf("the history never schedules %s", admitActivity)
}

// delivered holds where h records the deliver-v1 marker.
func delivered(h *historypb.History) bool {
	for _, e := range h.GetEvents() {
		if details := e.GetMarkerRecordedEventAttributes().GetDetails()["change-id"]; details != nil && strings.Contains(string(details.GetPayloads()[0].GetData()), deliverChange) {
			return true
		}
	}
	return false
}

// recorded is the histories' definition, its After getting the first
// artifact a finish names; a one-shot's is named OneShot.
func recorded(oneShot bool) testOperant {
	op := definition()
	if oneShot {
		op.Name, op.OneShot = "OneShot", true
	}
	op.After = func(ctx workflow.Context, _ *agentv1.Task, result *Result[*agentv1.Instructions], sandbox *sandboxv1.Handle) error {
		if result.Quit != "" {
			return nil
		}
		_, err := handle.Get(ctx, sandbox, result.Artifacts[0])
		return err
	}
	return op
}

// chosenRecorded is recorded's, naming job author and pinning no model; it is named Chosen.
func chosenRecorded() testOperant {
	op := recorded(false)
	op.Name = "Chosen"
	naming("author")(&op)
	return op
}

// routeRead is chosenRecorded's, with a gate and After that each finish or
// fail by the provider and model of the route the run calls; it is named
// RouteRead. A moved run's first call failed, so it calls its second route,
// and it is named RouteReadMoved. reading, when set, runs inside each in place
// of a plain read.
func routeRead(reading func(workflow.Context), moved bool) testOperant {
	op := chosenRecorded()
	op.Name = "RouteRead"
	wantProvider, wantModel := "test", "claude-chosen"
	if moved {
		op.Name, wantProvider, wantModel = "RouteReadMoved", "other", "open-large"
	}
	want := func(ctx workflow.Context, provider, model string) error {
		if reading != nil {
			reading(ctx)
		}
		if provider != wantProvider || model != wantModel {
			return temporal.NewNonRetryableApplicationError("the route read is "+provider+" "+model, "Route", nil)
		}
		return nil
	}
	gated(Check("route", func(ctx workflow.Context, round *testRound) error {
		return want(ctx, round.Provider, round.Model)
	}))(&op)
	op.After = func(ctx workflow.Context, _ *agentv1.Task, result *Result[*agentv1.Instructions], _ *sandboxv1.Handle) error {
		return want(ctx, result.Provider, result.Model)
	}
	return op
}

// staged is recorded's, with a second stage getting the first artifact a
// finish names; it is named Staged.
func staged() testOperant {
	op := recorded(false)
	op.Name = "Staged"
	gated(Check("artifact", func(ctx workflow.Context, round *testRound) error {
		_, err := handle.Get(ctx, round.Sandbox, round.Artifacts[0])
		return err
	}))(&op)
	return op
}

// reviewedRecorded is recorded's, with reader reviewing in a second stage;
// it is named Reviewed.
func reviewedRecorded() testOperant {
	op := recorded(false)
	op.Name = "Reviewed"
	gated(Review(reader()))(&op)
	return op
}

// lead is recorded's, its first Prepare starting Worker-1 and reading its
// Result; it is named Lead. An Operant starts no sub from Prepare, which runs
// once per sandbox; this history leases one, so its Prepare starts Worker-1
// once, and holds Start's own commands apart from any tool's or gate's.
func lead() testOperant {
	op := recorded(false)
	op.Name = "Lead"
	op.Prepare = func(ctx workflow.Context, _ *agentv1.Task, _ *sandboxv1.Handle) error {
		_, err := startAndRead(ctx)
		return err
	}
	return op
}

// narrowOffering is offering("recorded")'s, its Worker narrowing, so a
// scope of elsewhere is refused.
func narrowOffering() testOperant {
	return offered("recorded", narrowing)
}

// offering is recorded's, its Agent offered Worker, which the pre-fill
// gives finishing for its finish conditions; it is named Offering. Its After
// holds Subs to the Charter the recording's pre-fill made, "recorded",
// whatever finishing this definition's gives.
func offering(finishing string) testOperant {
	return offered(finishing, nil)
}

// offered is offering(finishing)'s, Worker's definition edited by edit where set.
func offered(finishing string, edit func(*testOperant)) testOperant {
	op := recorded(false)
	op.Name = "Offering"
	worker := definition()
	worker.Name = "Worker"
	if edit != nil {
		edit(&worker)
	}
	op.Agent.Tools = append(op.Agent.Tools, Offered(Offer(worker, Fixed(&agentv1.Task{FinishConditions: finishing}), "scope")))
	after := op.After
	op.After = func(ctx workflow.Context, charter *agentv1.Task, result *Result[*agentv1.Instructions], sandbox *sandboxv1.Handle) error {
		held := &agentv1.Task{}
		if err := ctx.Value(scopeKey{}).(*scope).subs[replayID+"/Worker-1"].GetCharter().UnmarshalTo(held); err != nil {
			return err
		}
		if want := (&agentv1.Task{Scope: "item", FinishConditions: "recorded"}); !proto.Equal(held, want) {
			return fmt.Errorf("Subs holds Worker-1 over %v, want %v", held, want)
		}
		return after(ctx, charter, result, sandbox)
	}
	return op
}

// messaging is offering("recorded")'s with the messaging toolset, so its
// Agent can answer a sub that has not escalated, influence the sub it
// started, and escalate with no delegator; it is named Messaging.
func messaging() testOperant {
	op := offering("recorded")
	op.Name = "Messaging"
	op.Agent.Tools = append(op.Agent.Tools, Messaging)
	return op
}

// waiting is offering("recorded")'s with recorded's After, so its sub's
// Charter is any scope; it is named Waiting.
func waiting() testOperant {
	op := offering("recorded")
	op.Name, op.After = "Waiting", recorded(false).After
	return op
}

// guarded is recorded's, its one rule refusing a run of the command refused
// and allowing any other; it is named Guarded.
func guarded(refused string) testOperant {
	op := recorded(false)
	op.Name = "Guarded"
	op.Agent.Policy = []agent.Rule{agent.Guard("run", func(_ agent.Scope, args *sandboxv1.RunArgs) error {
		if args.GetCommand() == refused {
			return agent.Refuse("not %s", refused)
		}
		return nil
	})}
	return op
}

// canariedRecorded is recorded's, declaring canaries; it is named Canaried.
func canariedRecorded(canaries ...*operantv1.Canary) testOperant {
	op := recorded(false)
	op.Name = "Canaried"
	canaried(canaries...)(&op)
	return op
}

// closableRecorded is recorded's, setting Close; it is named Closable. The
// recorded histories carry the Idle each was run with.
func closableRecorded() testOperant {
	op := recorded(false)
	op.Name, op.Close = "Closable", "wrap up"
	return op
}

// redecoded is op, its run tool decoding every input to args.
func redecoded(op testOperant, args *sandboxv1.RunArgs) testOperant {
	op.Agent.Tools = slices.Clone(op.Agent.Tools)
	for i, set := range op.Agent.Tools {
		set.Tools = slices.Clone(set.Tools)
		for j, tool := range set.Tools {
			if tool.Name == "run" {
				set.Tools[j].Decode = func(string) (proto.Message, error) { return proto.Clone(args), nil }
			}
		}
		op.Agent.Tools[i] = set
	}
	return op
}

// fan is a plain delegator: it starts Worker-1, reads its Result and closes it.
func fan(ctx workflow.Context) (string, error) {
	ctx = Delegator(ctx)
	sub, err := startAndRead(ctx)
	if err != nil {
		return "", err
	}
	return sub.ID(), sub.Close(ctx)
}

// startAndRead starts Worker-1 and reads its Result, a quit of worked.
func startAndRead(ctx workflow.Context) (testSub, error) {
	sub, err := startWorker(ctx, "1")
	if err != nil {
		return sub, err
	}
	res, err := sub.Result(ctx)
	if err == nil && res.Quit != "worked" {
		err = fmt.Errorf("Worker-1's Result is %+v", res)
	}
	return sub, err
}

// checkStaged holds the history to one stages-v1 marker, though it concludes twice.
func checkStaged(t *testing.T, h *historypb.History) {
	t.Helper()
	markers := 0
	for _, e := range h.GetEvents() {
		if details := e.GetMarkerRecordedEventAttributes().GetDetails()["change-id"]; details != nil && strings.Contains(string(details.GetPayloads()[0].GetData()), stagesChange) {
			markers++
		}
	}
	if markers != 1 {
		t.Fatalf("the history records %s %d times, want once", stagesChange, markers)
	}
}

// checkTranscribed fails unless every model call in h sends a transcript and
// its increment, never the whole context.
func checkTranscribed(t *testing.T, h *historypb.History) {
	t.Helper()
	calls := 0
	for _, e := range h.GetEvents() {
		a := e.GetActivityTaskScheduledEventAttributes()
		if a.GetActivityType().GetName() != agentv1.CallModelActivityName {
			continue
		}
		calls++
		in := &agentv1.CallModelInput{}
		if err := codec.Converter().FromPayloads(a.GetInput(), in); err != nil {
			t.Fatal(err)
		}
		if in.GetTranscript() == nil || in.GetContext() != nil || len(in.GetAppend()) == 0 {
			t.Fatalf("model call %d sends transcript %v, %d appended and context %v; want a transcript and its increment", calls, in.GetTranscript(), len(in.GetAppend()), in.GetContext())
		}
	}
	if calls == 0 {
		t.Fatal("the history holds no model call")
	}
}

// checkAsleep holds the history to continue-as-new right after a timer fires.
func checkAsleep(t *testing.T, h *historypb.History) {
	t.Helper()
	var types []enumspb.EventType
	for _, e := range h.GetEvents() {
		if !strings.HasPrefix(e.GetEventType().String(), "WorkflowTask") {
			types = append(types, e.GetEventType())
		}
	}
	if !slices.Equal(types[max(len(types)-2, 0):], []enumspb.EventType{enumspb.EVENT_TYPE_TIMER_FIRED, enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_CONTINUED_AS_NEW}) {
		t.Fatalf("the history ends in %v, not a fired timer and continue-as-new", types[max(len(types)-2, 0):])
	}
}

// checkCompressed fails unless h holds a payload the codec compressed, which the replayer then decodes.
func checkCompressed(t *testing.T, h *historypb.History) {
	t.Helper()
	for _, e := range h.GetEvents() {
		for _, p := range e.GetActivityTaskCompletedEventAttributes().GetResult().GetPayloads() {
			if string(p.GetMetadata()[converter.MetadataEncoding]) == codec.Encoding {
				return
			}
		}
	}
	t.Fatalf("the history holds no %s payload", codec.Encoding)
}

// A revived run records its pick and keeps its recorded choice, asking nothing,
// so its history replays under a definition whose Allow or data class differs
// from the one that recorded it.
func TestOperant_ReplayRouteRevived(t *testing.T) {
	const file = "testdata/replay-1.53/Chosen/route-revived.json"
	narrow := chosenRecorded()
	narrow.Agent.Job.Allow = []string{"third"}
	classed := chosenRecorded()
	classed.Agent.Job.Data = "confidential"
	for name, op := range map[string]testOperant{"the definition that recorded it": chosenRecorded(), "a narrower Allow": narrow, "a data class": classed} {
		t.Run(name, func(t *testing.T) {
			histories.Read(t, file)
			replayer := histories.Replayer(t)
			Register(replayer, unconfigured, op)
			if err := replayer.ReplayWorkflowHistoryFromJSONFile(nil, file); err != nil {
				t.Fatal(err)
			}
		})
	}
}

//go:build integration

package harness

import (
	"context"
	"fmt"
	"io"
	"os"
	"os/exec"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/testcontainers/testcontainers-go"
	tcexec "github.com/testcontainers/testcontainers-go/exec"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/worker"
	"google.golang.org/protobuf/proto"

	agentv1 "github.com/metacensus/library-agents/gen/agent/v1"
	operantv1 "github.com/metacensus/library-agents/gen/operant/v1"
	sandboxv1 "github.com/metacensus/library-agents/gen/sandbox/v1"
	agent "github.com/metacensus/library-agents/lib/agent/v1"
	"github.com/metacensus/library-agents/lib/codec/v1"
	operant "github.com/metacensus/library-agents/lib/operant/v1"
	"github.com/metacensus/library-agents/lib/workers/config"
	"github.com/metacensus/library-agents/lib/workers/sandboxes"
)

// WaitLimit bounds each wait on the cluster or Temporal: five minutes, or the
// Go duration in E2E_WAIT_LIMIT, which runTests reads once before any test runs.
var WaitLimit = 5 * time.Minute

// definition is the Operant the harness registers for typ, named after it.
func definition(typ string) operant.Operant[*agentv1.Task, *agentv1.Instructions] {
	return operant.Operant[*agentv1.Task, *agentv1.Instructions]{
		Name: typ,
		Agent: agent.Def{
			Provider: model.Name(),
			Model:    "claude-test",
			Sandbox:  typ,
			Tools:    []agent.Toolset{agent.Command, agent.Filesystem},
			Prompt:   agent.Prompt{Fixed: "Use the run tool.", Charter: "{{.Scope}}"},
		},
	}
}

func registerOperants(types []string) func(worker.Worker, *config.Config) {
	return func(w worker.Worker, cfg *config.Config) {
		for _, typ := range types {
			operant.Register(w, cfg, definition(typ))
		}
	}
}

type Scenario struct {
	t      *testing.T
	starts int
}

func New(t *testing.T) *Scenario {
	if server == nil {
		t.Fatal("nothing is started; the package's TestMain must call harness.Main")
	}
	return &Scenario{t: t}
}

// Temporal is the client every worker and Operant runs on.
func (s *Scenario) Temporal() client.Client {
	return server
}

// ObjectStore is the S3-compatible store the suite runs, its Buckets created.
// Endpoint is the port published to this host, which the in-process workers
// reach, and PodEndpoint the store's own address, which pods reach and a
// sealed sidecar's policy admits.
type ObjectStore struct {
	// Endpoint and PodEndpoint are URLs, http://host:port.
	Endpoint, PodEndpoint        string
	AccessKeyID, SecretAccessKey string
	Buckets                      []string

	container testcontainers.Container
}

// MC runs the store's mc client, aliased as local, in its container and
// returns the output.
func (o ObjectStore) MC(ctx context.Context, args ...string) (string, error) {
	code, out, err := o.container.Exec(ctx, append([]string{"mc"}, args...), tcexec.Multiplexed())
	if err != nil {
		return "", err
	}
	text, err := io.ReadAll(out) //nolint:forbidigo // the output of an mc command the test runs on its own store
	if err != nil {
		return "", err
	}
	if code != 0 {
		return "", fmt.Errorf("mc %s exited %d: %s", strings.Join(args, " "), code, text)
	}
	return string(text), nil
}

// ObjectStore is the suite's object store.
func (s *Scenario) ObjectStore() ObjectStore {
	return objects
}

// SandboxesWorker starts another sandboxes worker beside the suite's, as a
// rolling deploy does.
func (s *Scenario) SandboxesWorker() {
	s.t.Helper()
	running, err := startWorker(s.t.Context(), "sandboxes", sandboxes.Module)
	if err != nil {
		s.t.Fatal(err)
	}
	s.t.Cleanup(func() { _ = running.Stop(context.Background()) }) //nolint:errcheck // the test is over; a worker that stops uncleanly ends with it
}

// OperantWorker starts an application's operant worker, which serves its own
// provider, on the queue it returns. The context ends once the worker exits.
func (s *Scenario) OperantWorker(binary string) (context.Context, string) {
	s.t.Helper()
	queue := s.t.Name()
	cmd := exec.Command(binary) //nolint:noctx // the worker runs until the test's cleanup kills it, and its exit ends the context returned
	cmd.Env = append(os.Environ(), "TEMPORAL_ADDRESS="+address, "TEMPORAL_NAMESPACE="+namespace, "TEMPORAL_TASK_QUEUE="+queue, "HEALTH_CHECK_ADDRESS=127.0.0.1:0")
	cmd.Stdout, cmd.Stderr = s.t.Output(), s.t.Output()
	if err := cmd.Start(); err != nil {
		s.t.Fatal(err)
	}
	running, exited := context.WithCancelCause(s.t.Context())
	waited := make(chan struct{})
	go func() {
		defer close(waited)
		_ = cmd.Wait() //nolint:errcheck // the exit is read from ProcessState, which the error restates
		exited(fmt.Errorf("the worker exited: %v", cmd.ProcessState))
	}()
	s.t.Cleanup(func() {
		_ = cmd.Process.Kill() //nolint:errcheck // a worker that has exited already needs no kill
		<-waited
	})
	return running, queue
}

// Operator runs binary against the suite's Temporal and returns what it prints.
func (s *Scenario) Operator(binary string, args ...string) string {
	s.t.Helper()
	cmd := exec.CommandContext(s.t.Context(), binary, args...)
	cmd.Env = append(os.Environ(), "TEMPORAL_ADDRESS="+address, "TEMPORAL_NAMESPACE="+namespace)
	cmd.Stderr = s.t.Output()
	out, err := cmd.Output()
	if err != nil {
		s.t.Fatalf("%s %s: %v", binary, strings.Join(args, " "), err)
	}
	return string(out)
}

// ProviderWorker starts an operant worker on queue whose provider is p, named
// scripted, and returns what stops it.
func (s *Scenario) ProviderWorker(queue string, p agent.Provider, operants func(worker.WorkflowRegistry, *config.Config)) (stop func()) {
	s.t.Helper()
	running, err := startWorker(s.t.Context(), queue, operantModule(p, operants))
	if err != nil {
		s.t.Fatal(err)
	}
	stop = sync.OnceFunc(func() { _ = running.Stop(context.Background()) }) //nolint:errcheck // the test is over; a worker that stops uncleanly ends with it
	s.t.Cleanup(stop)
	return stop
}

// ModelConfigWorker is ProviderWorker with MODEL_CONFIG set to file and
// MODEL_CONFIG_FILE to path, which the worker reads as it starts.
func (s *Scenario) ModelConfigWorker(queue string, p agent.Provider, path string, operants func(worker.WorkflowRegistry, *config.Config)) (stop func()) {
	s.t.Helper()
	env := map[string]string{"MODEL_CONFIG": "file", "MODEL_CONFIG_FILE": path}
	running, err := startWorkerWith(s.t.Context(), queue, operantModule(p, operants), env)
	if err != nil {
		s.t.Fatal(err)
	}
	stop = sync.OnceFunc(func() { _ = running.Stop(context.Background()) }) //nolint:errcheck // the test is over; a worker that stops uncleanly ends with it
	s.t.Cleanup(stop)
	return stop
}

// Agent starts an Operant in a container sandbox, its model giving replies
// one per call. Each Done ends a step; Message starts the next.
func (s *Scenario) Agent(replies ...Reply) Run {
	s.t.Helper()
	return s.Sandbox("container", replies...)
}

// MicroVM is Agent in a microVM sandbox, once MustHaveKataFC holds.
func (s *Scenario) MicroVM(replies ...Reply) Run {
	s.t.Helper()
	s.MustHaveKataFC()
	return s.Sandbox("microvm", replies...)
}

func (s *Scenario) Sandbox(typ string, replies ...Reply) Run {
	s.t.Helper()
	return s.Operant(typ, &agentv1.Task{Scope: s.t.Name()}, replies...)
}

// Operant starts the registered Operant name on charter, its model giving
// replies one per call. It names the test's first Operant after the test, and
// each later one after its place.
func (s *Scenario) Operant(name string, charter proto.Message, replies ...Reply) Run {
	s.t.Helper()
	s.starts++
	id := s.t.Name()
	if s.starts > 1 {
		id = fmt.Sprintf("%s/%d", id, s.starts)
	}
	script := s.Script(id, replies...)
	_, err := server.ExecuteWorkflow(s.t.Context(), client.StartWorkflowOptions{ID: id, TaskQueue: "operant"},
		name, charter)
	if err != nil {
		s.t.Fatal(err)
	}
	// Cancelled and closed, so its lease is released before the test ends. One
	// already closed refuses the cancel.
	s.t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), WaitLimit)
		defer cancel()
		_ = server.CancelWorkflow(ctx, id, "")            //nolint:errcheck // a workflow that has ended already has nothing to cancel
		_ = server.GetWorkflow(ctx, id, "").Get(ctx, nil) //nolint:errcheck // the wait is for the cancel to land, however the workflow ends
	})
	return Run{Script: script, t: s.t, step: new(int)}
}

// Script scripts the model for workflow id, an Operant's or a reviewer's,
// giving replies one per call, until the test ends.
func (s *Scenario) Script(id string, replies ...Reply) Script {
	s.t.Helper()
	model.register(s.t, id, replies)
	return Script{id: id}
}

// Script is one workflow's scripted model.
type Script struct {
	id string
}

// Context is the context the model last read for the workflow.
func (s Script) Context() *agentv1.Context {
	return s.Call().GetContext()
}

// Call is the call the model last read for the workflow, its context beside its tools.
func (s Script) Call() *agentv1.CallModelInput {
	return model.last(s.id)
}

// Holder starts a workflow named name within the test on a queue no worker
// polls, so the test asks the sandbox for it and reads the sandbox's answers.
func (s *Scenario) Holder(name string) Holder {
	s.t.Helper()
	id := s.t.Name() + "/" + name
	_, err := server.ExecuteWorkflow(s.t.Context(), client.StartWorkflowOptions{ID: id, TaskQueue: s.t.Name() + "/unpolled"}, "holder")
	if err != nil {
		s.t.Fatal(err)
	}
	s.t.Cleanup(func() { _ = server.TerminateWorkflow(context.Background(), id, "", "the test ended") }) //nolint:errcheck // the workflow may have ended already; the dev server ends with the test
	return Holder{id: id, t: s.t}
}

// Await waits for the sandbox's history to record event, as "grant reader",
// and returns every lease event through it.
func (s *Scenario) Await(sandboxID, event string) []string {
	s.t.Helper()
	ctx, cancel := context.WithTimeout(s.t.Context(), WaitLimit)
	defer cancel()
	// A holder's request and release name it in their input: the test sends them for it.
	requests, releases := &sandboxv1.LeaseRequestInput{}, &sandboxv1.LeaseReleaseInput{}
	var events []string
	history := server.GetWorkflowHistory(ctx, "sandbox/"+sandboxID, "", true, enumspb.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
	for history.HasNext() {
		e, err := history.Next()
		if err != nil {
			s.t.Fatalf("awaiting %q after %q: %v", event, events, err)
		}
		var verb, holder string
		signaled, sent := e.GetWorkflowExecutionSignaledEventAttributes(), e.GetSignalExternalWorkflowExecutionInitiatedEventAttributes()
		switch {
		case signaled.GetSignalName() == sandboxv1.LeaseRequestSignalName:
			decode(s.t, signaled.GetInput(), requests)
			verb, holder = "request", requests.GetRequester().GetWorkflowId()
		case signaled.GetSignalName() == sandboxv1.LeaseReleaseSignalName:
			decode(s.t, signaled.GetInput(), releases)
			verb, holder = "release", releases.GetRequester().GetWorkflowId()
		case sent.GetSignalName() == sandboxv1.SandboxLeaseGrantSignalName:
			verb, holder = "grant", sent.GetWorkflowExecution().GetWorkflowId()
		default:
			continue
		}
		events = append(events, verb+" "+strings.TrimPrefix(holder, s.t.Name()+"/"))
		if events[len(events)-1] == event {
			return events
		}
	}
	s.t.Fatalf("the sandbox closed without %q after %q", event, events)
	return nil
}

type Holder struct {
	id string
	t  *testing.T
}

func (h Holder) Request() {
	h.t.Helper()
	h.signal("sandboxes", sandboxv1.RequestSignalName, &sandboxv1.RequestInput{Requester: &sandboxv1.Identity{WorkflowId: h.id}, Kind: sandboxv1.Kind_KIND_READ_WRITE})
}

func (h Holder) SandboxID() string {
	h.t.Helper()
	var in sandboxv1.SandboxAssignInput
	received(h.t, h.id, sandboxv1.SandboxAssignSignalName, &in)
	return in.GetSandboxId()
}

func (h Holder) Lease(sandboxID string, mode sandboxv1.Mode) {
	h.t.Helper()
	h.signal("sandbox/"+sandboxID, sandboxv1.LeaseRequestSignalName, &sandboxv1.LeaseRequestInput{Requester: &sandboxv1.Identity{WorkflowId: h.id}, Mode: mode})
}

func (h Holder) Release(sandboxID string) {
	h.t.Helper()
	h.signal("sandbox/"+sandboxID, sandboxv1.LeaseReleaseSignalName, &sandboxv1.LeaseReleaseInput{Requester: &sandboxv1.Identity{WorkflowId: h.id}})
}

func (h Holder) signal(workflowID, signal string, input proto.Message) {
	h.t.Helper()
	if err := server.SignalWorkflow(h.t.Context(), workflowID, "", signal, input); err != nil {
		h.t.Fatal(err)
	}
}

// Run is one Operant, at the step its last Message started.
type Run struct {
	Script
	t    *testing.T
	step *int
}

// Message sends text, which starts the next step.
func (r Run) Message(text string) {
	r.t.Helper()
	err := server.SignalWorkflow(r.t.Context(), r.id, "", operant.MessageSignalName, &operantv1.MessageInput{From: "e2e", Text: text})
	if err != nil {
		r.t.Fatal(err)
	}
	*r.step++
}

// Resumed counts steps that ended with no Message of the test's.
func (r Run) Resumed(steps int) {
	*r.step += steps
}

// Result waits for the step's Result: the Output its Done gave.
func (r Run) Result() *operant.Result[*agentv1.Instructions] {
	r.t.Helper()
	want := stepText(*r.step)
	return await(r, fmt.Sprintf("Result of %q", want), func(res *operant.Result[*agentv1.Instructions], _ func() *workflowservice.DescribeWorkflowExecutionResponse) bool {
		return res.Output.GetText() == want
	})
}

// Asleep waits until the Operant holds a Result and sleeps, its workflow still
// running with no activity pending, and returns that Result.
func Asleep[O proto.Message](r Run) *operant.Result[O] {
	r.t.Helper()
	return await(r, "Result asleep", func(_ *operant.Result[O], describe func() *workflowservice.DescribeWorkflowExecutionResponse) bool {
		run := describe()
		return run.GetWorkflowExecutionInfo().GetStatus() == enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING && len(run.GetPendingActivities()) == 0
	})
}

// await polls the Operant's Result until held accepts it, given a way to
// describe the workflow. It fails once the workflow has closed and held rejects.
func await[O proto.Message](r Run, what string, held func(res *operant.Result[O], describe func() *workflowservice.DescribeWorkflowExecutionResponse) bool) *operant.Result[O] {
	r.t.Helper()
	describe := func() *workflowservice.DescribeWorkflowExecutionResponse {
		run, err := server.DescribeWorkflow(r.t.Context(), r.id, "")
		if err != nil {
			r.t.Fatal(err)
		}
		return run.RawResponse
	}
	for deadline := time.Now().Add(WaitLimit); time.Now().Before(deadline); time.Sleep(500 * time.Millisecond) {
		// A query fails until the run's first workflow task completes.
		res, err := operant.GetResult[O](r.t.Context(), server, r.id)
		if err == nil && res != nil && held(res, describe) {
			return res
		}
		if describe().GetWorkflowExecutionInfo().GetStatus() != enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING {
			r.t.Fatalf("the Operant closed without a %s: %v", what, server.GetWorkflow(r.t.Context(), r.id, "").Get(r.t.Context(), nil))
		}
	}
	r.t.Fatalf("no %s within %s", what, WaitLimit)
	return nil
}

// SandboxID waits for the Operant's lease, granted once its sandbox's pod is
// ready, and returns the sandbox it names.
func (r Run) SandboxID() string {
	r.t.Helper()
	var in sandboxv1.SandboxLeaseGrantInput
	received(r.t, r.id, sandboxv1.SandboxLeaseGrantSignalName, &in)
	return in.GetLease().GetSandboxId()
}

// ToolOutputs waits for the step's Result and returns the step's tool
// outputs, in order.
func (r Run) ToolOutputs() []*agentv1.ToolOutput {
	r.t.Helper()
	r.Result()
	messages := r.Context().GetMessages()
	// The step starts at its user message: the Charter, or a Message.
	for i := len(messages) - 1; i >= 0; i-- {
		if messages[i].GetRole() == "user" {
			messages = messages[i+1:]
			break
		}
	}
	var outputs []*agentv1.ToolOutput
	for _, m := range messages {
		outputs = append(outputs, m.GetToolOutputs()...)
	}
	return outputs
}

// Results waits for the step's Result, decodes each tool call's result into
// into, in order, and returns the attempt that completed each.
func (r Run) Results(into ...proto.Message) []int32 {
	r.t.Helper()
	r.Result()
	tools, started := map[int64]bool{}, map[int64]int32{}
	var results []*commonpb.Payloads
	var attempts []int32
	history := server.GetWorkflowHistory(r.t.Context(), r.id, "", false, enumspb.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
	for history.HasNext() {
		e, err := history.Next()
		if err != nil {
			r.t.Fatal(err)
		}
		if a := e.GetActivityTaskScheduledEventAttributes(); a != nil {
			tools[e.GetEventId()] = a.GetActivityType().GetName() != agentv1.CallModelActivityName
		} else if a := e.GetActivityTaskStartedEventAttributes(); a != nil {
			started[e.GetEventId()] = a.GetAttempt()
		} else if a := e.GetActivityTaskCompletedEventAttributes(); a != nil && tools[a.GetScheduledEventId()] {
			results, attempts = append(results, a.GetResult()), append(attempts, started[a.GetStartedEventId()])
		}
	}
	if len(results) != len(into) {
		r.t.Fatalf("the run completed %d tool calls, not %d", len(results), len(into))
	}
	for i, result := range results {
		if err := codec.Converter().FromPayloads(result, into[i]); err != nil {
			r.t.Fatal(err)
		}
	}
	return attempts
}

// Heartbeat waits for the run's tool call to heartbeat.
func (r Run) Heartbeat() {
	r.t.Helper()
	for deadline := time.Now().Add(WaitLimit); time.Now().Before(deadline); time.Sleep(time.Second) {
		run, err := server.DescribeWorkflow(r.t.Context(), r.id, "")
		if err != nil {
			r.t.Fatal(err)
		}
		for _, a := range run.RawResponse.GetPendingActivities() {
			if a.GetHeartbeatDetails() != nil {
				return
			}
		}
	}
	r.t.Fatalf("no tool call heartbeated within %s", WaitLimit)
}

// received waits for the workflow's history to record signal, and decodes
// its input into into.
func received(t *testing.T, workflowID, signal string, into proto.Message) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), WaitLimit)
	defer cancel()
	history := server.GetWorkflowHistory(ctx, workflowID, "", true, enumspb.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
	for history.HasNext() {
		e, err := history.Next()
		if err != nil {
			t.Fatal(err)
		}
		if a := e.GetWorkflowExecutionSignaledEventAttributes(); a.GetSignalName() == signal {
			decode(t, a.GetInput(), into)
			return
		}
	}
	t.Fatalf("%s closed without %s", workflowID, signal)
}

func decode(t *testing.T, payloads *commonpb.Payloads, into proto.Message) {
	t.Helper()
	if err := codec.Converter().FromPayloads(payloads, into); err != nil {
		t.Fatal(err)
	}
}

func Sh(command string) Reply {
	return Reply{tool: "run", input: map[string]any{"command": command}}
}

// Call calls tool, its input set by With.
func Call(tool string) Reply {
	return Reply{tool: tool, input: map[string]any{}}
}

// Next calls tool on the process the latest tool output names next, as a
// model reads it.
func Next(tool string) Reply {
	return Reply{tool: tool, input: map[string]any{}, next: true}
}

// Cut splits a tool's output at the status line that ends it.
func Cut(out interface{ GetOutput() string }) (printed, status string) {
	i := strings.LastIndexByte(out.GetOutput(), '\n') + 1
	return out.GetOutput()[:i], out.GetOutput()[i:]
}

func Done() Reply {
	return Reply{}
}

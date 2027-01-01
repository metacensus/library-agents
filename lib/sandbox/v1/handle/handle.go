// Package handle is how workflow code reaches a leased sandbox: run a command
// to its end, put a file in, get a file out.
package handle

import (
	"errors"
	"fmt"
	"regexp"
	"time"

	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"

	execdv1 "github.com/metacensus/library-agents/gen/execd/v1"
	sandboxv1 "github.com/metacensus/library-agents/gen/sandbox/v1"
)

// MaxFileBytes caps a file Put or Get moves, under Temporal's 2 MiB payload.
// Each file moved enters the workflow's history, so many large files in one run
// near its history and workflow-task limits; Fetch and Deposit move a larger
// one by URL, and keep its bytes out of history.
const MaxFileBytes = 1 << 20

// TimeoutType is the type of the ApplicationError Run returns past its timeout.
const TimeoutType = "Timeout"

// expiredAnswer is the start of Fetch's and Deposit's refusal of a URL the store
// answered with a 4xx but 429, which it does to one past its life: the one
// discriminator both sides spell, so a store's other 4xx reads as expiry too.
var expiredAnswer = regexp.MustCompile(`^the store answered 4\d\d `)

// Expired is whether err is Fetch's or Deposit's refusal of an expired URL.
func Expired(err error) bool {
	var app *temporal.ApplicationError
	return errors.As(err, &app) && app.NonRetryable() && app.Type() == "CODE_FAILED_PRECONDITION" && expiredAnswer.MatchString(app.Message())
}

// outputWait is each Output call's wait in seconds, cut to the timeout left.
const outputWait = 600

type Exit struct {
	State *execdv1.State
	// Output is every page, a line apart.
	Output string
	// Pages are each result's output, and Span the bytes of the process's
	// output they were read over.
	Pages []string
	Span  int64
}

// Run runs command until it ends. Past timeout, counted once the Run activity
// returns, it stops the process and returns a non-retryable ApplicationError
// of TimeoutType. The Run activity's own wait and queueing come first, so the
// process can run that much longer than timeout.
func Run(ctx workflow.Context, h *sandboxv1.Handle, command string, timeout time.Duration) (*Exit, error) {
	queue := h.GetTaskQueue()
	r, err := sandboxv1.Run(ctx, &sandboxv1.RunInput{Args: &sandboxv1.RunArgs{Command: command}}, sandboxv1.NewRunActivityOptions().WithTaskQueue(queue))
	if err != nil {
		return nil, err
	}
	// Counted from Run's return, as recorded gates' Output and Stop were.
	deadline := workflow.Now(ctx).Add(timeout)
	exit := &Exit{State: r.GetState(), Output: r.GetOutput(), Pages: []string{r.GetOutput()}, Span: r.GetCursor()}
	for exit.State.GetStatus() == execdv1.Status_STATUS_RUNNING {
		left := deadline.Sub(workflow.Now(ctx))
		if left <= 0 {
			// A Stop refused leaves nothing more to stop: the run still timed out.
			_, err := sandboxv1.Stop(ctx, &sandboxv1.StopArgs{Process: r.GetProcess()}, sandboxv1.NewStopActivityOptions().WithTaskQueue(queue))
			var app *temporal.ApplicationError
			if err != nil && (!errors.As(err, &app) || !app.NonRetryable()) {
				return nil, err
			}
			return nil, temporal.NewNonRetryableApplicationError(fmt.Sprintf("ran past its %v timeout, and was stopped", timeout), TimeoutType, nil)
		}
		wait := max(1, min(outputWait, uint32(left.Seconds())))
		o, err := sandboxv1.Output(ctx, &sandboxv1.OutputInput{Args: &sandboxv1.OutputArgs{Process: r.GetProcess(), Wait: wait}, Since: exit.Span},
			sandboxv1.NewOutputActivityOptions().WithTaskQueue(queue))
		if err != nil {
			return nil, err
		}
		exit.State, exit.Output, exit.Pages, exit.Span = o.GetState(), exit.Output+"\n"+o.GetOutput(), append(exit.Pages, o.GetOutput()), o.GetCursor()
	}
	return exit, nil
}

// Put writes data to path, making its parents. Puts started together share one
// workflow task's 4 MiB gRPC message, and three of MaxFileBytes, base64 in
// JSON, pass it: put large files one at a time.
func Put(ctx workflow.Context, h *sandboxv1.Handle, path string, data []byte) error {
	if err := TooLarge(path, len(data)); err != nil {
		return err
	}
	_, err := sandboxv1.PutFile(ctx, &sandboxv1.PutFileInput{Path: path, Data: data}, sandboxv1.NewPutFileActivityOptions().WithTaskQueue(h.GetTaskQueue()))
	return err
}

// Get reads path whole.
func Get(ctx workflow.Context, h *sandboxv1.Handle, path string) ([]byte, error) {
	r, err := sandboxv1.GetFile(ctx, &sandboxv1.GetFileInput{Path: path}, sandboxv1.NewGetFileActivityOptions().WithTaskQueue(h.GetTaskQueue()))
	if err != nil {
		return nil, err
	}
	return r.GetData(), nil
}

// TooLarge refuses a file of size bytes over MaxFileBytes, unretried.
func TooLarge(path string, size int) error {
	if size <= MaxFileBytes {
		return nil
	}
	return temporal.NewNonRetryableApplicationError(fmt.Sprintf("%s is %d bytes, over the %d a file may move", path, size, MaxFileBytes), "CODE_OUT_OF_RANGE", nil)
}

package workers

import (
	"errors"
	"slices"
	"testing"

	"github.com/stretchr/testify/mock"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/mocks"
	"go.temporal.io/sdk/worker"
	"go.uber.org/fx"

	"github.com/metacensus/library-agents/lib/workers/config"
)

var errWorkerStart = errors.New("worker cannot start")

// fakeWorker records Start and Stop into calls.
type fakeWorker struct {
	worker.Worker
	start error
	calls *[]string
}

func (w fakeWorker) Start() error {
	*w.calls = append(*w.calls, "start")
	return w.start
}

func (w fakeWorker) Stop() {
	*w.calls = append(*w.calls, "stop")
}

func TestRun(t *testing.T) {
	tests := []struct {
		name  string
		start error
		want  []string
	}{
		{name: "success - the worker starts, and stops before the client closes", want: []string{"start", "stop", "close"}},
		{name: "error - a worker that cannot start fails the app's start, and the client closes", start: errWorkerStart, want: []string{"start", "close"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var calls []string
			c := &mocks.Client{}
			c.On("Close").Run(func(mock.Arguments) { calls = append(calls, "close") }).Once()
			app := fx.New(fx.NopLogger,
				fx.Supply(fx.Annotate(c, fx.As(new(client.Client))), fx.Annotate(fakeWorker{start: tt.start, calls: &calls}, fx.As(new(worker.Worker))), &config.Config{TaskQueue: "q"}),
				fx.Invoke(run),
			)
			if err := app.Start(t.Context()); !errors.Is(err, tt.start) {
				t.Fatalf("the app starts with %v, want %v", err, tt.start)
			}
			if tt.start == nil {
				if err := app.Stop(t.Context()); err != nil {
					t.Fatal(err)
				}
			}
			if !slices.Equal(calls, tt.want) {
				t.Errorf("calls %v, want %v", calls, tt.want)
			}
			c.AssertExpectations(t)
		})
	}
}

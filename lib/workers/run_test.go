package workers

import (
	"cmp"
	"errors"
	"net"
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/mock"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/mocks"
	"go.temporal.io/sdk/worker"
	"go.uber.org/fx"

	"github.com/metacensus/library-agents/lib/workers/config"
)

var (
	errWorkerStart = errors.New("worker cannot start")
	errWorkerFatal = errors.New("worker lost its connection")
)

type fakeWorker struct {
	worker.Worker
	start, fatal error
	onFatal      func(error)
	calls        *[]string
}

func (w fakeWorker) Start() error {
	*w.calls = append(*w.calls, "start")
	if w.fatal != nil {
		w.onFatal(w.fatal)
	}
	return w.start
}

func (w fakeWorker) Stop() {
	*w.calls = append(*w.calls, "stop")
}

func TestRun(t *testing.T) {
	busy, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = busy.Close() }()

	tests := []struct {
		name         string
		healthAddr   string
		start, fatal error
		wantStartErr bool
		wantExit     bool
		want         []string
	}{
		{name: "error - a health address in use fails the app's start, and the client closes", healthAddr: busy.Addr().String(), wantStartErr: true, want: []string{"close"}},
		{name: "success - the worker starts, and stops before the client closes", want: []string{"start", "stop", "close"}},
		{name: "error - a worker that cannot start fails the app's start, and the client closes", start: errWorkerStart, wantStartErr: true, want: []string{"start", "close"}},
		{name: "error - a worker's fatal error ends the app with exit code 1, through the stop hooks", fatal: errWorkerFatal, wantExit: true, want: []string{"start", "stop", "close"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var calls []string
			c := &mocks.Client{}
			c.On("Close").Run(func(mock.Arguments) { calls = append(calls, "close") }).Once()
			dial = func(client.Options) (client.Client, error) { return c, nil }
			t.Cleanup(func() { dial = client.Dial })

			app := fx.New(fx.NopLogger,
				fx.Supply(&config.Config{TaskQueue: "q", HealthAddress: cmp.Or(tt.healthAddr, "127.0.0.1:0")}),
				fx.Provide(newClient, func(s fx.Shutdowner) worker.Worker {
					return fakeWorker{start: tt.start, fatal: tt.fatal, onFatal: fatal(s), calls: &calls}
				}),
				fx.Invoke(startHealthcheck, run),
			)
			if err := app.Start(t.Context()); (err != nil) != tt.wantStartErr {
				t.Fatalf("the app starts with %v, want an error: %t", err, tt.wantStartErr)
			}
			if tt.wantExit {
				select {
				case sig := <-app.Wait():
					if sig.ExitCode != 1 {
						t.Errorf("the app exits with code %d, want 1", sig.ExitCode)
					}
				case <-time.After(5 * time.Second):
					t.Fatal("the app never shut down")
				}
			}
			if !tt.wantStartErr {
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

func TestNewHealthServer(t *testing.T) {
	server := newHealthServer(&mocks.Client{})
	tests := []struct {
		name      string
		got, want time.Duration
	}{
		{name: "success - a client slow to send its headers is dropped", got: server.ReadHeaderTimeout, want: healthReadHeaderTimeout},
		{name: "success - a connection idle between requests is closed", got: server.IdleTimeout, want: healthIdleTimeout},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if tt.got <= 0 || tt.got != tt.want {
				t.Errorf("the timeout is %v, want %v", tt.got, tt.want)
			}
		})
	}
}

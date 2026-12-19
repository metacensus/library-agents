//go:build integration

package harness

import (
	"context"
	"testing"
	"time"
)

func TestRunTests_RefusesAnAppWithoutOperants(t *testing.T) {
	code, err := runTests(nil, App{})
	if code != 1 || err == nil || err.Error() != "App.Operants is required" {
		t.Errorf("got %d, %v; want 1, App.Operants is required", code, err)
	}
}

func TestScenario_OperantWorkerSaysItExited(t *testing.T) {
	running, _ := (&Scenario{t: t}).OperantWorker("false")
	select {
	case <-running.Done():
	case <-time.After(10 * time.Second):
	}
	if cause := context.Cause(running); cause == nil || cause.Error() != "the worker exited: exit status 1" {
		t.Errorf("a worker that exited 1 ended its context with %v", cause)
	}
}

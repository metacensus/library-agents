//go:build integration

package harness

import "testing"

func TestRunTests_RefusesAnAppWithoutOperants(t *testing.T) {
	code, err := runTests(nil, App{})
	if code != 1 || err == nil || err.Error() != "App.Operants is required" {
		t.Errorf("got %d, %v; want 1, App.Operants is required", code, err)
	}
}

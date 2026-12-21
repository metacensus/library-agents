package workers

import (
	"errors"
	"testing"
	"time"

	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/mocks"
)

func TestDialWithBackoff(t *testing.T) {
	errDial := errors.New("failed reaching server: context deadline exceeded")
	tests := []struct {
		name      string
		failures  int
		wantErr   error
		wantCalls int
	}{
		{name: "success - a dial that works first time yields a client", wantCalls: 1},
		{name: "success - a dial that fails and then succeeds yields a client", failures: 3, wantCalls: 4},
		{name: "error - a dial that keeps failing past the bound returns its last error", failures: 1 << 20, wantErr: errDial},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			dialBound, dialDelay, dialMaxDelay = 50*time.Millisecond, time.Millisecond, 4*time.Millisecond
			want := &mocks.Client{}
			calls := 0
			dial = func(client.Options) (client.Client, error) {
				calls++
				if calls <= tt.failures {
					return nil, errDial
				}
				return want, nil
			}
			t.Cleanup(func() {
				dial = client.Dial
				dialBound, dialDelay, dialMaxDelay = time.Minute, time.Second, 10*time.Second
			})

			got, err := dialWithBackoff(client.Options{})
			if !errors.Is(err, tt.wantErr) {
				t.Fatalf("dialWithBackoff returns error %v, want %v", err, tt.wantErr)
			}
			if tt.wantErr != nil {
				if got != nil || calls < 2 {
					t.Errorf("a failing dial returns client %v after %d calls, want nil after retrying", got, calls)
				}
				return
			}
			if got != want || calls != tt.wantCalls {
				t.Errorf("got client %v after %d calls, want %v after %d", got, calls, want, tt.wantCalls)
			}
		})
	}
}

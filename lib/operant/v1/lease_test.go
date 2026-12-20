package operant

import (
	"cmp"
	"errors"
	"slices"
	"testing"
	"time"

	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/interceptor"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"

	sandboxv1 "github.com/metacensus/library-agents/gen/sandbox/v1"
)

func TestRun_Swap(t *testing.T) {
	const (
		read  = sandboxv1.Mode_MODE_READ
		write = sandboxv1.Mode_MODE_WRITE
	)
	tests := []struct {
		name  string
		swaps []sandboxv1.Mode
		// unansweredAt is the lease request, counted from 1, that gets no answer.
		unansweredAt int
		// deniedAt is the lease request, counted from 1, sb-1 denies.
		deniedAt int
		// strayAt is the lease request, counted from 1, answered first by a grant from sb-2.
		strayAt int
		// renewedAt is the lease request, counted from 1, the sandbox reads
		// before the release sent ahead of it, renewing the mode held.
		renewedAt int
		// want is what the sandbox reads, through the first renewal after the swaps.
		want        []string
		wantErrType string
	}{
		{
			name:  "success - a swap to read releases then requests read, and the next renewal asks read",
			swaps: []sandboxv1.Mode{read},
			want:  []string{"request MODE_UNSPECIFIED", "release", "request MODE_READ", "request MODE_READ"},
		},
		{
			name:  "success - a swap back to write releases then requests write, and the next renewal asks write",
			swaps: []sandboxv1.Mode{read, write},
			want:  []string{"request MODE_UNSPECIFIED", "release", "request MODE_READ", "release", "request MODE_WRITE", "request MODE_WRITE"},
		},
		{
			name:  "success - a swap to the mode held sends nothing",
			swaps: []sandboxv1.Mode{write},
			want:  []string{"request MODE_UNSPECIFIED", "request MODE_WRITE"},
		},
		{
			name:      "success - a grant in the mode held, the request read before the release, is asked again",
			swaps:     []sandboxv1.Mode{read},
			renewedAt: 2,
			want:      []string{"request MODE_UNSPECIFIED", "release", "request MODE_READ", "request MODE_READ", "request MODE_READ"},
		},
		{
			name:         "error - a grant from another sandbox does not end a swap, which fails with no grant in 15 minutes",
			swaps:        []sandboxv1.Mode{read},
			unansweredAt: 2,
			strayAt:      2,
			want:         []string{"request MODE_UNSPECIFIED", "release", "request MODE_READ"},
			wantErrType:  leaseTimeoutType,
		},
		{
			name:        "error - a swap the sandbox denies fails with the deny",
			swaps:       []sandboxv1.Mode{read},
			deniedAt:    2,
			want:        []string{"request MODE_UNSPECIFIED", "release", "request MODE_READ"},
			wantErrType: LeaseDeniedType,
		},
		{
			name:         "error - a swap with no grant in 15 minutes fails SandboxLeaseTimeout",
			swaps:        []sandboxv1.Mode{read},
			unansweredAt: 2,
			want:         []string{"request MODE_UNSPECIFIED", "release", "request MODE_READ"},
			wantErrType:  leaseTimeoutType,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
			env.SetStartWorkflowOptions(client.StartWorkflowOptions{ID: workflowID})
			signals := &signalsSent{}
			env.SetWorkerOptions(worker.Options{Interceptors: []interceptor.WorkerInterceptor{signals}})
			env.RegisterWorkflowWithOptions(func(ctx workflow.Context) error {
				r := definition().newRun(ctx, nil)
				r.reletSleeps, r.hearsLoss, r.releases = true, true, true
				if err := r.leaseSandbox(ctx); err != nil {
					return err
				}
				ctx, cancel := workflow.WithCancel(ctx)
				defer cancel()
				r.keep(ctx, cancel)
				for _, mode := range tt.swaps {
					if err := r.swap(ctx, mode); err != nil {
						return err
					}
				}
				// Past one renewal of the hour's lease.
				return workflow.Sleep(ctx, time.Hour)
			}, workflow.RegisterOptions{Name: "swaps"})

			var read []string
			requests, held := 0, write
			grant := func(sandboxID string, mode sandboxv1.Mode) {
				env.SignalWorkflow(sandboxv1.SandboxLeaseGrantSignalName, &sandboxv1.SandboxLeaseGrantInput{Lease: &sandboxv1.Lease{
					SandboxId: sandboxID, TaskQueue: "sandbox-" + sandboxID, Mode: mode,
					Expiry: timestamppb.New(env.Now().Add(time.Hour)), RenewBefore: durationpb.New(5 * time.Minute),
				}})
			}
			signals.on(env, orchestratorID, sandboxv1.RequestSignalName, func(any) error {
				env.SignalWorkflow(sandboxv1.SandboxAssignSignalName, &sandboxv1.SandboxAssignInput{SandboxId: "sb-1"})
				return nil
			})
			signals.on(env, sandboxWorkflowID("sb-1"), sandboxv1.LeaseRequestSignalName, func(arg any) error {
				mode := arg.(*sandboxv1.LeaseRequestInput).GetMode()
				read = append(read, "request "+mode.String())
				requests++
				if requests == tt.strayAt {
					grant("sb-2", mode)
				}
				switch requests {
				case tt.unansweredAt:
					return nil
				case tt.deniedAt:
					env.SignalWorkflow(sandboxv1.SandboxLeaseDenySignalName, &sandboxv1.SandboxLeaseDenyInput{SandboxId: "sb-1", Cause: sandboxv1.DenyCause_DENY_CAUSE_LEASED, Reason: "leased"})
					return nil
				case tt.renewedAt:
					grant("sb-1", held)
					return nil
				}
				held = cmp.Or(mode, write)
				grant("sb-1", held)
				return nil
			}).Maybe()
			signals.on(env, sandboxWorkflowID("sb-1"), sandboxv1.LeaseReleaseSignalName, func(any) error {
				read = append(read, "release")
				return nil
			}).Maybe()

			env.ExecuteWorkflow("swaps")
			signals.Wait()
			err := env.GetWorkflowError()

			if !slices.Equal(read, tt.want) {
				t.Errorf("the sandbox read %q, want %q", read, tt.want)
			}
			if tt.wantErrType == "" {
				if err != nil {
					t.Fatalf("want no error, got %v", err)
				}
				return
			}
			var app *temporal.ApplicationError
			if !errors.As(err, &app) || app.Type() != tt.wantErrType {
				t.Fatalf("want error type %q, got %v", tt.wantErrType, err)
			}
		})
	}
}

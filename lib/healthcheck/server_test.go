package healthcheck

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/mock"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/mocks"
)

var errTemporalUnavailable = errors.New("temporal unavailable")

var bounded = mock.MatchedBy(func(ctx context.Context) bool {
	_, ok := ctx.Deadline()
	return ok
})

func TestHandler(t *testing.T) {
	tests := []struct {
		name      string
		cancelled bool
		setupMock func(*testing.T, *mocks.Client)
		want      int
	}{
		{
			name: "success - a healthy connection answers 200",
			setupMock: func(_ *testing.T, c *mocks.Client) {
				c.On("CheckHealth", bounded, mock.Anything).Return(&client.CheckHealthResponse{}, nil).Once()
			},
			want: http.StatusOK,
		},
		{
			name: "error - an unhealthy connection answers 503",
			setupMock: func(_ *testing.T, c *mocks.Client) {
				c.On("CheckHealth", bounded, mock.Anything).Return(nil, errTemporalUnavailable).Once()
			},
			want: http.StatusServiceUnavailable,
		},
		{
			name:      "error - a stalled check ends with the request, answering 503",
			cancelled: true,
			setupMock: func(t *testing.T, c *mocks.Client) {
				c.On("CheckHealth", bounded, mock.Anything).Return(func(ctx context.Context, _ *client.CheckHealthRequest) (*client.CheckHealthResponse, error) {
					<-ctx.Done()
					if !errors.Is(ctx.Err(), context.Canceled) {
						t.Errorf("the check ended with %v, not the request's cancellation", ctx.Err())
					}
					return nil, ctx.Err()
				}).Once()
			},
			want: http.StatusServiceUnavailable,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := &mocks.Client{}
			tt.setupMock(t, c)
			ctx, cancel := context.WithCancel(t.Context())
			if tt.cancelled {
				cancel()
			} else {
				defer cancel()
			}
			rec := httptest.NewRecorder()
			Handler(c, http.NotFoundHandler()).ServeHTTP(rec, httptest.NewRequestWithContext(ctx, http.MethodGet, "/ready", nil))
			if rec.Code != tt.want {
				t.Errorf("the probe answers %d, want %d", rec.Code, tt.want)
			}
			c.AssertExpectations(t)
		})
	}
}

func TestHandler_ServesMetrics(t *testing.T) {
	metrics := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusTeapot) })
	rec := httptest.NewRecorder()
	Handler(&mocks.Client{}, metrics).ServeHTTP(rec, httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/metrics", nil))
	if rec.Code != http.StatusTeapot {
		t.Errorf("/metrics answers %d, want the metrics handler's %d", rec.Code, http.StatusTeapot)
	}
}

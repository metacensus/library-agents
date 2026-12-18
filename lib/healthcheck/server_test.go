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

// bounded matches a context that ends by a deadline.
var bounded = mock.MatchedBy(func(ctx context.Context) bool {
	_, ok := ctx.Deadline()
	return ok
})

func TestServer_Handler(t *testing.T) {
	tests := []struct {
		name      string
		cancelled bool
		setupMock func(*mocks.Client)
		want      int
	}{
		{
			name: "success - a healthy connection answers 200",
			setupMock: func(c *mocks.Client) {
				c.On("CheckHealth", bounded, mock.Anything).Return(&client.CheckHealthResponse{}, nil).Once()
			},
			want: http.StatusOK,
		},
		{
			name: "error - an unhealthy connection answers 503",
			setupMock: func(c *mocks.Client) {
				c.On("CheckHealth", bounded, mock.Anything).Return(nil, errTemporalUnavailable).Once()
			},
			want: http.StatusServiceUnavailable,
		},
		{
			name:      "error - a stalled check ends with the request, answering 503",
			cancelled: true,
			setupMock: func(c *mocks.Client) {
				c.On("CheckHealth", bounded, mock.Anything).Return(func(ctx context.Context, _ *client.CheckHealthRequest) (*client.CheckHealthResponse, error) {
					<-ctx.Done()
					return nil, ctx.Err()
				}).Once()
			},
			want: http.StatusServiceUnavailable,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := &mocks.Client{}
			tt.setupMock(c)
			ctx, cancel := context.WithCancel(t.Context())
			if tt.cancelled {
				cancel()
			} else {
				defer cancel()
			}
			rec := httptest.NewRecorder()
			NewServer(c).handler(rec, httptest.NewRequestWithContext(ctx, http.MethodGet, "/ready", nil))
			if rec.Code != tt.want {
				t.Errorf("the probe answers %d, want %d", rec.Code, tt.want)
			}
			c.AssertExpectations(t)
		})
	}
}

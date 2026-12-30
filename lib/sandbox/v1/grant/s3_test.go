package grant

import (
	"context"
	"errors"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/testsuite"

	pb "github.com/metacensus/library-agents/gen/sandbox/v1"
)

var errCredentialsUnavailable = errors.New("credentials unavailable")

var signedAt = time.Date(2026, 12, 24, 10, 0, 0, 0, time.UTC)

func static(_ context.Context) (aws.Credentials, error) {
	return aws.Credentials{AccessKeyID: "AKID", SecretAccessKey: "secret"}, nil
}

func TestS3_Grant(t *testing.T) {
	tests := []struct {
		name          string
		bucket        string
		requireScopes bool
		input         *pb.GrantInput
		credentials   aws.CredentialsProviderFunc
		noCredentials bool
		wantURL       string
		wantScoped    bool
		wantErrType   string
		wantMessage   string
	}{
		{name: "error - an empty key is refused", input: &pb.GrantInput{Access: pb.GrantAccess_GRANT_ACCESS_READ}, wantErrType: "CODE_INVALID_ARGUMENT", wantMessage: `key "" is not`},
		{name: "error - a key needing escapes is refused", input: &pb.GrantInput{Key: "a b", Access: pb.GrantAccess_GRANT_ACCESS_READ}, wantErrType: "CODE_INVALID_ARGUMENT", wantMessage: `key "a b" is not`},
		{name: "error - a key with a dot segment is refused", input: &pb.GrantInput{Key: "runs/../secrets", Access: pb.GrantAccess_GRANT_ACCESS_READ}, wantErrType: "CODE_INVALID_ARGUMENT", wantMessage: `key "runs/../secrets" is not`},
		{name: "error - a key past 1024 bytes is refused", input: &pb.GrantInput{Key: strings.Repeat("k", 1025), Access: pb.GrantAccess_GRANT_ACCESS_READ}, wantErrType: "CODE_INVALID_ARGUMENT", wantMessage: "is not 1 to 1024 bytes"},
		{name: "error - an unspecified access is refused", input: &pb.GrantInput{Key: "k"}, wantErrType: "CODE_INVALID_ARGUMENT", wantMessage: "access GRANT_ACCESS_UNSPECIFIED is neither read nor write"},
		{name: "success - a read is a GET URL to the key under a path-style bucket", bucket: "http://minio:9000/data/", input: &pb.GrantInput{Key: "runs/1/in.bin", Access: pb.GrantAccess_GRANT_ACCESS_READ}, wantURL: "http://minio:9000/data/runs/1/in.bin"},
		{name: "success - a write is a PUT URL to the key under a virtual-hosted bucket", bucket: "https://data.s3.us-east-1.amazonaws.com", input: &pb.GrantInput{Key: "out.bin", Access: pb.GrantAccess_GRANT_ACCESS_WRITE}, wantURL: "https://data.s3.us-east-1.amazonaws.com/out.bin"},
		{name: "success - a key inside one of several scopes is granted, and scoped", bucket: "http://store.test/data", input: &pb.GrantInput{Key: "papers/p-17.pdf", Access: pb.GrantAccess_GRANT_ACCESS_READ, Scopes: []string{"schemas/*", "papers/*"}}, wantURL: "http://store.test/data/papers/p-17.pdf", wantScoped: true},
		{name: "success - a write inside a scope is granted, and scoped", bucket: "http://store.test/data", input: &pb.GrantInput{Key: "runs/op-1/a/out.csv", Access: pb.GrantAccess_GRANT_ACCESS_WRITE, Scopes: []string{"runs/op-1/**"}}, wantURL: "http://store.test/data/runs/op-1/a/out.csv", wantScoped: true},
		{name: "error - a read outside every scope is refused, naming the call", input: &pb.GrantInput{Key: "x/y", Access: pb.GrantAccess_GRANT_ACCESS_READ, Scopes: []string{"schemas/*", "papers/*"}}, wantErrType: "CODE_PERMISSION_DENIED", wantMessage: `read of key "x/y" is outside the run's grant`},
		{name: "error - a write outside every scope is refused, naming the call", input: &pb.GrantInput{Key: "runs/op-2/out.csv", Access: pb.GrantAccess_GRANT_ACCESS_WRITE, Scopes: []string{"runs/op-1/**"}}, wantErrType: "CODE_PERMISSION_DENIED", wantMessage: `write of key "runs/op-2/out.csv" is outside the run's grant`},
		{name: "error - a malformed scope reaches no key", input: &pb.GrantInput{Key: "papers/p-17.pdf", Access: pb.GrantAccess_GRANT_ACCESS_READ, Scopes: []string{"papers/p-*.pdf"}}, wantErrType: "CODE_PERMISSION_DENIED", wantMessage: `read of key "papers/p-17.pdf" is outside the run's grant`},
		{name: "error - an unscoped read is refused where scopes are required, naming the call", requireScopes: true, input: &pb.GrantInput{Key: "papers/p-17.pdf", Access: pb.GrantAccess_GRANT_ACCESS_READ}, wantErrType: "CODE_PERMISSION_DENIED", wantMessage: `read of key "papers/p-17.pdf" carries no scope`},
		{name: "error - an unscoped write is refused where scopes are required, naming the call", requireScopes: true, input: &pb.GrantInput{Key: "runs/op-1/out.csv", Access: pb.GrantAccess_GRANT_ACCESS_WRITE}, wantErrType: "CODE_PERMISSION_DENIED", wantMessage: `write of key "runs/op-1/out.csv" carries no scope`},
		{name: "success - a key inside a scope is granted where scopes are required, and scoped", bucket: "http://store.test/data", requireScopes: true, input: &pb.GrantInput{Key: "papers/p-17.pdf", Access: pb.GrantAccess_GRANT_ACCESS_READ, Scopes: []string{"papers/*"}}, wantURL: "http://store.test/data/papers/p-17.pdf", wantScoped: true},
		{name: "error - a key outside every scope is refused where scopes are required", requireScopes: true, input: &pb.GrantInput{Key: "x/y", Access: pb.GrantAccess_GRANT_ACCESS_READ, Scopes: []string{"papers/*"}}, wantErrType: "CODE_PERMISSION_DENIED", wantMessage: `read of key "x/y" is outside the run's grant`},
		{name: "error - a malformed key is refused as invalid where scopes are required", requireScopes: true, input: &pb.GrantInput{Key: "runs/../secrets", Access: pb.GrantAccess_GRANT_ACCESS_READ}, wantErrType: "CODE_INVALID_ARGUMENT", wantMessage: `key "runs/../secrets" is not`},
		{name: "error - an unspecified access is refused as invalid where scopes are required", requireScopes: true, input: &pb.GrantInput{Key: "k"}, wantErrType: "CODE_INVALID_ARGUMENT", wantMessage: "access GRANT_ACCESS_UNSPECIFIED is neither read nor write"},
		{name: "error - an empty scope reaches no key where scopes are required", requireScopes: true, input: &pb.GrantInput{Key: "papers/p-17.pdf", Access: pb.GrantAccess_GRANT_ACCESS_READ, Scopes: []string{""}}, wantErrType: "CODE_PERMISSION_DENIED", wantMessage: `read of key "papers/p-17.pdf" is outside the run's grant`},
		{name: "error - credentials that cannot be read fail the grant", input: &pb.GrantInput{Key: "k", Access: pb.GrantAccess_GRANT_ACCESS_READ}, credentials: func(context.Context) (aws.Credentials, error) { return aws.Credentials{}, errCredentialsUnavailable }, wantMessage: errCredentialsUnavailable.Error()},
		{name: "error - no credentials are refused as invalid", input: &pb.GrantInput{Key: "k", Access: pb.GrantAccess_GRANT_ACCESS_READ}, noCredentials: true, wantErrType: "CODE_INVALID_ARGUMENT", wantMessage: "grant.S3 holds no Credentials"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var credentials aws.CredentialsProvider = tt.credentials
			switch {
			case tt.noCredentials:
				credentials = nil
			case tt.credentials == nil:
				credentials = aws.CredentialsProviderFunc(static)
			}
			s := &S3{Bucket: tt.bucket, Region: "us-east-1", Credentials: credentials, RequireScopes: tt.requireScopes, now: func() time.Time { return signedAt }}
			env := (&testsuite.WorkflowTestSuite{}).NewTestActivityEnvironment()
			pb.RegisterGrantsActivities(env, s)
			val, err := env.ExecuteActivity(pb.GrantActivityName, tt.input)
			if tt.wantMessage != "" {
				var app *temporal.ApplicationError
				if !errors.As(err, &app) || !strings.Contains(app.Message(), tt.wantMessage) || (tt.wantErrType != "" && (app.Type() != tt.wantErrType || !app.NonRetryable())) {
					t.Fatalf("want an error %q containing %q, got %v", tt.wantErrType, tt.wantMessage, err)
				}
				for _, scope := range tt.input.GetScopes() {
					if scope != "" && strings.Contains(app.Message(), scope) {
						t.Errorf("the refusal %q names the scope %q", app.Message(), scope)
					}
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			var r pb.GrantResult
			if err := val.Get(&r); err != nil {
				t.Fatal(err)
			}
			u, err := url.Parse(r.GetUrl())
			if err != nil {
				t.Fatal(err)
			}
			q := u.Query()
			if got := u.Scheme + "://" + u.Host + u.Path; got != tt.wantURL {
				t.Errorf("URL %q, want %q", got, tt.wantURL)
			}
			if r.GetScoped() != tt.wantScoped {
				t.Errorf("scoped %v, want %v", r.GetScoped(), tt.wantScoped)
			}
			for key, want := range map[string]string{
				"X-Amz-Algorithm":     "AWS4-HMAC-SHA256",
				"X-Amz-Credential":    "AKID/20261224/us-east-1/s3/aws4_request",
				"X-Amz-Date":          "20261224T100000Z",
				"X-Amz-Expires":       "300",
				"X-Amz-SignedHeaders": "host",
			} {
				if q.Get(key) != want {
					t.Errorf("%s = %q, want %q", key, q.Get(key), want)
				}
			}
			if len(q.Get("X-Amz-Signature")) != 64 {
				t.Errorf("no signature in %s", r.GetUrl())
			}
		})
	}
}

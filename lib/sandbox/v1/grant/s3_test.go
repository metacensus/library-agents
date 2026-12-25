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
		name        string
		bucket      string
		input       *pb.GrantInput
		credentials aws.CredentialsProviderFunc
		wantURL     string
		wantErrType string
		wantMessage string
	}{
		{name: "error - an empty key is refused", input: &pb.GrantInput{Access: pb.GrantAccess_GRANT_ACCESS_READ}, wantErrType: "CODE_INVALID_ARGUMENT", wantMessage: `key "" is not`},
		{name: "error - a key needing escapes is refused", input: &pb.GrantInput{Key: "a b", Access: pb.GrantAccess_GRANT_ACCESS_READ}, wantErrType: "CODE_INVALID_ARGUMENT", wantMessage: `key "a b" is not`},
		{name: "error - a key with a dot segment is refused", input: &pb.GrantInput{Key: "runs/../secrets", Access: pb.GrantAccess_GRANT_ACCESS_READ}, wantErrType: "CODE_INVALID_ARGUMENT", wantMessage: `key "runs/../secrets" is not`},
		{name: "error - a key past 1024 bytes is refused", input: &pb.GrantInput{Key: strings.Repeat("k", 1025), Access: pb.GrantAccess_GRANT_ACCESS_READ}, wantErrType: "CODE_INVALID_ARGUMENT", wantMessage: "is not 1 to 1024 bytes"},
		{name: "error - an unspecified access is refused", input: &pb.GrantInput{Key: "k"}, wantErrType: "CODE_INVALID_ARGUMENT", wantMessage: "access GRANT_ACCESS_UNSPECIFIED is neither read nor write"},
		{name: "success - a read is a GET URL to the key under a path-style bucket", bucket: "http://minio:9000/data/", input: &pb.GrantInput{Key: "runs/1/in.bin", Access: pb.GrantAccess_GRANT_ACCESS_READ}, wantURL: "http://minio:9000/data/runs/1/in.bin"},
		{name: "success - a write is a PUT URL to the key under a virtual-hosted bucket", bucket: "https://data.s3.us-east-1.amazonaws.com", input: &pb.GrantInput{Key: "out.bin", Access: pb.GrantAccess_GRANT_ACCESS_WRITE}, wantURL: "https://data.s3.us-east-1.amazonaws.com/out.bin"},
		{name: "error - credentials that cannot be read fail the grant", input: &pb.GrantInput{Key: "k", Access: pb.GrantAccess_GRANT_ACCESS_READ}, credentials: func(context.Context) (aws.Credentials, error) { return aws.Credentials{}, errCredentialsUnavailable }, wantMessage: errCredentialsUnavailable.Error()},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			credentials := tt.credentials
			if credentials == nil {
				credentials = static
			}
			s := &S3{Bucket: tt.bucket, Region: "us-east-1", Credentials: credentials, now: func() time.Time { return signedAt }}
			env := (&testsuite.WorkflowTestSuite{}).NewTestActivityEnvironment()
			pb.RegisterGrantsActivities(env, s)
			val, err := env.ExecuteActivity(pb.GrantActivityName, tt.input)
			if tt.wantMessage != "" {
				var app *temporal.ApplicationError
				if !errors.As(err, &app) || !strings.Contains(app.Message(), tt.wantMessage) || (tt.wantErrType != "" && (app.Type() != tt.wantErrType || !app.NonRetryable())) {
					t.Fatalf("want an error %q containing %q, got %v", tt.wantErrType, tt.wantMessage, err)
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

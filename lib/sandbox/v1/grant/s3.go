// Package grant mints the URLs Fetch and Deposit move a file by, on a worker
// that holds the store's credential.
package grant

import (
	"context"
	"fmt"
	"net/http"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	v4 "github.com/aws/aws-sdk-go-v2/aws/signer/v4"
	"go.temporal.io/sdk/temporal"

	pb "github.com/metacensus/library-agents/gen/sandbox/v1"
)

// Expiry is how long a URL Grant mints is good for.
const Expiry = 5 * time.Minute

// key is the characters a SigV4 path signs unescaped, in segments neither
// empty, "." nor "..": what is left is a key that needs no escaping.
var key = regexp.MustCompile(`^[A-Za-z0-9_~-][A-Za-z0-9._~-]*(/[A-Za-z0-9_~-][A-Za-z0-9._~-]*)*$`)

var methods = map[pb.GrantAccess]string{
	pb.GrantAccess_GRANT_ACCESS_READ:  http.MethodGet,
	pb.GrantAccess_GRANT_ACCESS_WRITE: http.MethodPut,
}

// S3 grants URLs to objects in one bucket of an S3-compatible store, presigned
// with SigV4, so the URL alone carries its authority.
type S3 struct {
	// Bucket is the bucket's URL as a sidecar reaches it: path-style,
	// http://minio:9000/data, or virtual-hosted,
	// https://data.s3.us-east-1.amazonaws.com.
	Bucket      string
	Region      string
	Credentials aws.CredentialsProvider

	now func() time.Time
}

var _ pb.GrantsActivities = (*S3)(nil)

func (s *S3) Grant(ctx context.Context, input *pb.GrantInput) (*pb.GrantResult, error) {
	method, err := checkGrant(input)
	if err != nil {
		return nil, err
	}
	u, err := url.Parse(strings.TrimSuffix(s.Bucket, "/") + "/" + input.GetKey())
	if err != nil {
		return nil, err
	}
	u.RawQuery = url.Values{"X-Amz-Expires": {strconv.Itoa(int(Expiry / time.Second))}}.Encode()
	req, err := http.NewRequestWithContext(ctx, method, u.String(), nil)
	if err != nil {
		return nil, err
	}
	creds, err := s.Credentials.Retrieve(ctx)
	if err != nil {
		return nil, err
	}
	now := time.Now
	if s.now != nil {
		now = s.now
	}
	signed, _, err := v4.NewSigner(func(o *v4.SignerOptions) { o.DisableURIPathEscaping = true }).
		PresignHTTP(ctx, creds, req, "UNSIGNED-PAYLOAD", "s3", s.Region, now())
	if err != nil {
		return nil, err
	}
	return &pb.GrantResult{Url: signed}, nil
}

func checkGrant(input *pb.GrantInput) (string, error) {
	if len(input.GetKey()) > 1024 || !key.MatchString(input.GetKey()) {
		return "", invalid("key %q is not 1 to 1024 bytes of /-separated segments of [A-Za-z0-9._~-], none starting with a dot", input.GetKey())
	}
	method, ok := methods[input.GetAccess()]
	if !ok {
		return "", invalid("access %s is neither read nor write", input.GetAccess())
	}
	return method, nil
}

func invalid(format string, args ...any) error {
	return temporal.NewNonRetryableApplicationError(fmt.Sprintf(format, args...), "CODE_INVALID_ARGUMENT", nil)
}

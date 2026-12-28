// Package s3store is a transcript.Store over an S3-compatible bucket.
package s3store

import (
	"bytes"
	"context"
	"fmt"
	"net/http"
	"net/url"
	"strings"

	"github.com/metacensus/library-api/go/kit"
	"github.com/minio/minio-go/v7"
	"github.com/minio/minio-go/v7/pkg/credentials"

	transcript "github.com/metacensus/library-agents/lib/transcript/v1"
)

// maxPage bounds a page Get reads. A page holds the messages of one model
// call, and the largest request a provider takes, Anthropic's 32 MB, is half
// of it.
const maxPage = 64 << 20

// Config names the bucket and how to reach it.
type Config struct {
	// Endpoint is a URL of a scheme and host alone, http://host:port or https://host.
	Endpoint string
	Bucket   string
	// AccessKeyID and SecretAccessKey are static keys. Both empty, the store
	// takes the ambient chain: AWS_* then MINIO_* env, then IAM.
	AccessKeyID     string
	SecretAccessKey string
	Region          string
}

// Store keeps each page as one object under its key. It never deletes an
// object and sets no lifecycle rule.
type Store struct {
	client *minio.Client
	bucket string
}

var _ transcript.Store = (*Store)(nil)

func New(c Config) (*Store, error) {
	u, err := url.Parse(c.Endpoint)
	if err != nil || u.Host == "" {
		return nil, fmt.Errorf("s3store: endpoint %q is not a URL", c.Endpoint)
	}
	if u.Scheme != "http" && u.Scheme != "https" {
		return nil, fmt.Errorf("s3store: endpoint %q is neither http nor https", c.Endpoint)
	}
	if strings.TrimSuffix(u.Path, "/") != "" || u.RawQuery != "" || u.Fragment != "" || u.User != nil {
		return nil, fmt.Errorf("s3store: endpoint %q holds more than a scheme and host", c.Endpoint)
	}
	if (c.AccessKeyID == "") != (c.SecretAccessKey == "") {
		return nil, fmt.Errorf("s3store: give both static keys or neither")
	}
	creds := credentials.NewStaticV4(c.AccessKeyID, c.SecretAccessKey, "")
	if c.AccessKeyID == "" && c.SecretAccessKey == "" {
		creds = credentials.NewChainCredentials([]credentials.Provider{&credentials.EnvAWS{}, &credentials.EnvMinio{}, &credentials.IAM{}})
	}
	client, err := minio.New(u.Host, &minio.Options{
		Creds:  creds,
		Secure: u.Scheme == "https",
		Region: c.Region,
	})
	if err != nil {
		return nil, fmt.Errorf("s3store: %w", err)
	}
	return &Store{client: client, bucket: c.Bucket}, nil
}

// Put writes the object only if the key is absent, with If-None-Match: *; a
// held key answers 412 Precondition Failed, which is success, the stored bytes
// kept.
func (s *Store) Put(ctx context.Context, key string, data []byte) error {
	opts := minio.PutObjectOptions{ContentType: "application/octet-stream"}
	opts.SetMatchETagExcept("*")
	_, err := s.client.PutObject(ctx, s.bucket, key, bytes.NewReader(data), int64(len(data)), opts)
	if err != nil && minio.ToErrorResponse(err).StatusCode != http.StatusPreconditionFailed {
		return fmt.Errorf("s3store: put %s: %w", key, err)
	}
	return nil
}

func (s *Store) Get(ctx context.Context, key string) (data []byte, err error) {
	obj, err := s.client.GetObject(ctx, s.bucket, key, minio.GetObjectOptions{})
	if err != nil {
		return nil, fmt.Errorf("s3store: get %s: %w", key, err)
	}
	defer func() {
		if cerr := obj.Close(); cerr != nil && err == nil {
			data, err = nil, fmt.Errorf("s3store: get %s: close: %w", key, cerr)
		}
	}()
	data, err = kit.ReadAll(obj, maxPage)
	if err != nil {
		if minio.ToErrorResponse(err).Code == minio.NoSuchKey {
			return nil, transcript.ErrNotFound
		}
		return nil, fmt.Errorf("s3store: get %s: %w", key, err)
	}
	return data, nil
}

// List pages through every key under the prefix, in key order.
func (s *Store) List(ctx context.Context, prefix string) ([]string, error) {
	var keys []string
	for o := range s.client.ListObjects(ctx, s.bucket, minio.ListObjectsOptions{Prefix: prefix, Recursive: true}) {
		if o.Err != nil {
			return nil, fmt.Errorf("s3store: list %s: %w", prefix, o.Err)
		}
		keys = append(keys, o.Key)
	}
	return keys, nil
}

package transcript

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"sync"

	"golang.org/x/sync/errgroup"
	"google.golang.org/protobuf/proto"

	pb "github.com/metacensus/library-agents/gen/agent/v1"
)

var (
	// ErrMissing is a page the chain names that the store does not hold.
	ErrMissing = errors.New("transcript: page missing")
	// ErrTampered is a page whose bytes or key do not match its hash.
	ErrTampered = errors.New("transcript: page tampered")
	// ErrLength is a chain that does not hold the ref's length.
	ErrLength = errors.New("transcript: wrong length")
)

// FirstRef is the ref of an empty transcript.
func FirstRef(workflowID, firstRunID string) *pb.TranscriptRef {
	return &pb.TranscriptRef{Id: url.PathEscape(workflowID) + "/" + firstRunID}
}

// Transcript is held per worker. It caches the pages it has verified, by their
// keys, unbounded for now.
type Transcript struct {
	store Store

	mu    sync.Mutex
	pages map[string]*pb.Page // never handed out
}

func New(store Store) *Transcript {
	return &Transcript{store: store, pages: map[string]*pb.Page{}}
}

func key(id string, start uint32, hash string) string {
	return fmt.Sprintf("%s/%d-%s", id, start, hash)
}

func (t *Transcript) Append(ctx context.Context, ref *pb.TranscriptRef, messages []*pb.Message) (*pb.TranscriptRef, error) {
	if ref.GetId() == "" {
		return nil, errors.New("transcript: empty ref id")
	}
	page := &pb.Page{Prev: ref.GetHead(), Start: ref.GetLength(), Messages: messages}
	data, err := proto.MarshalOptions{Deterministic: true}.Marshal(page)
	if err != nil {
		return nil, fmt.Errorf("transcript: marshal page: %w", err)
	}
	sum := sha256.Sum256(data)
	hash := hex.EncodeToString(sum[:])
	if err := t.store.Put(ctx, key(ref.GetId(), page.Start, hash), data); err != nil {
		return nil, fmt.Errorf("transcript: put page: %w", err)
	}
	// The cache holds its own copy, never the caller's messages.
	own := &pb.Page{}
	if err := proto.Unmarshal(data, own); err != nil {
		return nil, fmt.Errorf("transcript: unmarshal page: %w", err)
	}
	t.mu.Lock()
	t.pages[ref.GetId()+"/"+hash] = own
	t.mu.Unlock()
	return &pb.TranscriptRef{
		Id:     ref.GetId(),
		Length: page.Start + uint32(len(messages)),
		Head:   hash,
	}, nil
}

// readParallelism bounds the page fetches one Read has in flight.
const readParallelism = 8

// Read returns copies of the prefix's messages. The pages it does not hold are
// fetched in parallel, bounded, from one listing: a page's key names its start,
// so the pages up to the ref's length are known before any is read, and the
// chain is walked over them afterwards.
func (t *Transcript) Read(ctx context.Context, ref *pb.TranscriptRef) ([]*pb.Message, error) {
	if ref.GetHead() == "" {
		if ref.GetLength() != 0 {
			return nil, fmt.Errorf("%w: %d messages named with no head", ErrLength, ref.GetLength())
		}
		return nil, nil
	}
	var (
		fetched map[string]error // by hash, for the pages this Read fetched
		chain   [][]*pb.Message
		hash    = ref.GetHead()
		end     = ref.GetLength() // the start the page after this one must have
	)
	for hash != "" {
		page, ok := t.cached(ref.GetId(), hash)
		if !ok {
			if fetched == nil {
				var err error
				if fetched, err = t.fetchAll(ctx, ref.GetId(), ref.GetLength()); err != nil {
					return nil, err
				}
			}
			if page, ok = t.cached(ref.GetId(), hash); !ok {
				if err := fetched[hash]; err != nil {
					return nil, err
				}
				return nil, fmt.Errorf("%w: %s", ErrMissing, hash)
			}
		}
		if page.Start+uint32(len(page.Messages)) != end {
			return nil, fmt.Errorf("%w: page %s ends at %d, want %d", ErrLength, hash, page.Start+uint32(len(page.Messages)), end)
		}
		chain = append(chain, page.Messages)
		end = page.Start
		hash = page.Prev
	}
	if end != 0 {
		return nil, fmt.Errorf("%w: the first page starts at %d, not 0", ErrLength, end)
	}
	slices.Reverse(chain)
	var out []*pb.Message
	for _, ms := range chain {
		for _, m := range ms {
			out = append(out, proto.Clone(m).(*pb.Message))
		}
	}
	return out, nil
}

func (t *Transcript) cached(id, hash string) (*pb.Page, bool) {
	t.mu.Lock()
	defer t.mu.Unlock()
	page, ok := t.pages[id+"/"+hash]
	return page, ok
}

// fetchAll lists the transcript's pages and fetches those that start at or below
// length and are not cached, readParallelism at a time, caching each that
// verifies. A page that fails is reported by its hash and only if the chain
// reaches it: a store may hold orphans. Only a failed listing is an error.
func (t *Transcript) fetchAll(ctx context.Context, id string, length uint32) (map[string]error, error) {
	listed, err := t.store.List(ctx, id+"/")
	if err != nil {
		return nil, fmt.Errorf("transcript: list pages: %w", err)
	}
	var (
		mu     sync.Mutex
		failed = map[string]error{}
		g      errgroup.Group
	)
	g.SetLimit(readParallelism)
	for _, k := range listed {
		start, hash, ok := splitKey(strings.TrimPrefix(k, id+"/"))
		if !ok || start > length {
			continue
		}
		if _, ok := t.cached(id, hash); ok {
			continue
		}
		g.Go(func() error {
			if err := t.fetch(ctx, id, k, hash); err != nil {
				mu.Lock()
				failed[hash] = err
				mu.Unlock()
			}
			return nil
		})
	}
	if err := g.Wait(); err != nil {
		return nil, fmt.Errorf("transcript: read pages: %w", err)
	}
	return failed, nil
}

// splitKey reads a key's start and hash after its id.
func splitKey(rest string) (start uint32, hash string, ok bool) {
	s, hash, ok := strings.Cut(rest, "-")
	n, err := strconv.ParseUint(s, 10, 32)
	if !ok || err != nil || hash == "" {
		return 0, "", false
	}
	return uint32(n), hash, true
}

// fetch gets the page at k, verifies it against hash and caches it.
func (t *Transcript) fetch(ctx context.Context, id, k, hash string) error {
	data, err := t.store.Get(ctx, k)
	if errors.Is(err, ErrNotFound) {
		return fmt.Errorf("%w: %s", ErrMissing, hash)
	}
	if err != nil {
		return fmt.Errorf("transcript: get page %s: %w", hash, err)
	}
	if sum := sha256.Sum256(data); hex.EncodeToString(sum[:]) != hash {
		return fmt.Errorf("%w: %s does not match its bytes", ErrTampered, hash)
	}
	page := &pb.Page{}
	if err := proto.Unmarshal(data, page); err != nil {
		return fmt.Errorf("%w: %s: %v", ErrTampered, hash, err)
	}
	if k != key(id, page.Start, hash) {
		return fmt.Errorf("%w: %s does not match its key", ErrTampered, hash)
	}
	t.mu.Lock()
	t.pages[id+"/"+hash] = page
	t.mu.Unlock()
	return nil
}

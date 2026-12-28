package operant

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"google.golang.org/protobuf/proto"

	operantv1 "github.com/metacensus/library-agents/gen/operant/v1"
	transcript "github.com/metacensus/library-agents/lib/transcript/v1"
)

// ErrNotArchived is what the archive reads return for an Operant whose ID has
// no archive record in the store.
var ErrNotArchived = errors.New("operant: no archive record")

// LatestArchive reads the latest archive record of the Operant id from store:
// it lists the ID's archive prefix, takes the key that sorts last, which is
// the latest archived_at, and decodes it. It returns ErrNotArchived where the
// ID has none.
func LatestArchive(ctx context.Context, store transcript.Store, id string) (*operantv1.Archive, error) {
	// ArchiveKey is the one place a key's shape is written: the prefix is a
	// key without its time.
	prefix := strings.TrimSuffix(ArchiveKey(id, time.Time{}), time.Time{}.UTC().Format(archiveTime))
	keys, err := store.List(ctx, prefix)
	if err != nil {
		return nil, err
	}
	if len(keys) == 0 {
		return nil, fmt.Errorf("%s: %w", id, ErrNotArchived)
	}
	key := slices.Max(keys)
	data, err := store.Get(ctx, key)
	if err != nil {
		return nil, fmt.Errorf("%s: archive record %s: %w", id, key, err)
	}
	record := &operantv1.Archive{}
	if err := proto.Unmarshal(data, record); err != nil {
		return nil, fmt.Errorf("%s: archive record %s: %w", id, key, err)
	}
	return record, nil
}

// GetArchivedLedger reads the Ledger the Operant id closed with, from its
// latest archive record, where Temporal no longer holds the run. It is empty
// where the record holds none, and ErrNotArchived where there is no record.
func GetArchivedLedger(ctx context.Context, store transcript.Store, id string) (*operantv1.Ledger, error) {
	record, err := LatestArchive(ctx, store, id)
	if err != nil {
		return nil, err
	}
	ledger := &operantv1.Ledger{}
	if held := record.GetResume().GetAgent().GetSession()[LedgerKey]; held != nil {
		if err := held.UnmarshalTo(ledger); err != nil {
			return nil, fmt.Errorf("%s: archived ledger: %w", id, err)
		}
	}
	return ledger, nil
}

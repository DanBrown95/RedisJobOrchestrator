package client

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sort"

	"github.com/DanBrown95/redis-job-orchestrator/protocol"
	"github.com/redis/go-redis/v9"
)

// CatalogEntry is a process in the catalog. Err is set, and Process holds only the key, when the
// stored value can't be parsed; the orchestrator ignores such entries.
type CatalogEntry struct {
	protocol.Process
	Err error
}

// Processes returns the catalog, sorted by process key.
func (c *Client) Processes(ctx context.Context) ([]CatalogEntry, error) {
	values, err := c.rdb.HGetAll(ctx, c.keys.Catalog()).Result()
	if err != nil {
		return nil, err
	}
	entries := make([]CatalogEntry, 0, len(values))
	for key, raw := range values {
		p, err := protocol.ParseCatalogEntry(key, raw)
		if err != nil {
			p = protocol.Process{Key: key}
		}
		entries = append(entries, CatalogEntry{Process: p, Err: err})
	}
	sort.Slice(entries, func(i, j int) bool { return entries[i].Key < entries[j].Key })
	return entries, nil
}

// PutProcess adds a process to the catalog or replaces it. The orchestrator picks it up on its next
// refresh, or straight away the first time a job uses it.
func (c *Client) PutProcess(ctx context.Context, p protocol.Process) error {
	if p.Key == "" {
		return errors.New("process key is empty")
	}
	if len(p.DefaultPayload) > 0 && !json.Valid(p.DefaultPayload) {
		return fmt.Errorf("default payload for %s is not valid JSON", p.Key)
	}
	v, err := protocol.MarshalCatalogEntry(p)
	if err != nil {
		return err
	}
	return c.rdb.HSet(ctx, c.keys.Catalog(), p.Key, v).Err()
}

// SetProcessEnabled enables or disables a process. Disabled processes still run for jobs already in
// flight; Submit rejects new jobs that use them.
func (c *Client) SetProcessEnabled(ctx context.Context, key string, enabled bool) error {
	raw, err := c.rdb.HGet(ctx, c.keys.Catalog(), key).Result()
	if errors.Is(err, redis.Nil) {
		return fmt.Errorf("%w: %s", ErrProcessNotFound, key)
	}
	if err != nil {
		return err
	}
	p, err := protocol.ParseCatalogEntry(key, raw)
	if err != nil {
		return fmt.Errorf("invalid catalog entry for %s: %w", key, err)
	}
	p.IsEnabled = enabled
	return c.PutProcess(ctx, p)
}

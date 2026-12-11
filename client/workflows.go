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

// WorkflowCatalogEntry is a saved workflow. Err is set, and Workflow holds only the key, when the
// stored value can't be parsed.
type WorkflowCatalogEntry struct {
	protocol.Workflow
	Err error
}

// Workflow returns a saved workflow.
func (c *Client) Workflow(ctx context.Context, key string) (protocol.Workflow, error) {
	raw, err := c.rdb.HGet(ctx, c.keys.Workflows(), key).Result()
	if errors.Is(err, redis.Nil) {
		return protocol.Workflow{}, fmt.Errorf("%w: %s", ErrWorkflowNotFound, key)
	}
	if err != nil {
		return protocol.Workflow{}, err
	}
	wf, err := protocol.ParseWorkflowEntry(key, raw)
	if err != nil {
		return protocol.Workflow{}, fmt.Errorf("invalid saved workflow %s: %w", key, err)
	}
	return wf, nil
}

// Workflows returns every saved workflow, sorted by key.
func (c *Client) Workflows(ctx context.Context) ([]WorkflowCatalogEntry, error) {
	values, err := c.rdb.HGetAll(ctx, c.keys.Workflows()).Result()
	if err != nil {
		return nil, err
	}
	entries := make([]WorkflowCatalogEntry, 0, len(values))
	for key, raw := range values {
		wf, err := protocol.ParseWorkflowEntry(key, raw)
		if err != nil {
			wf = protocol.Workflow{Key: key}
		}
		entries = append(entries, WorkflowCatalogEntry{Workflow: wf, Err: err})
	}
	sort.Slice(entries, func(i, j int) bool { return entries[i].Key < entries[j].Key })
	return entries, nil
}

// PutWorkflow saves a workflow, replacing any with the same key. Every step must be in the process
// catalog (disabled processes are allowed; Submit rejects them), and every payload entry must be
// for one of the steps. The payload holds only overrides: it's merged over the processes' current
// default payloads each time a job is submitted, so later changes to a default reach this workflow.
func (c *Client) PutWorkflow(ctx context.Context, wf protocol.Workflow) error {
	if wf.Key == "" {
		return errors.New("workflow key is empty")
	}
	if _, err := c.lookupProcesses(ctx, wf.Steps); err != nil {
		return err
	}
	if err := checkPayloadKeys(wf.Steps, wf.Payload); err != nil {
		return err
	}
	for key, v := range wf.Payload {
		if !json.Valid(v) {
			return fmt.Errorf("payload entry for %s is not valid JSON", key)
		}
	}
	v, err := protocol.MarshalWorkflowEntry(wf)
	if err != nil {
		return err
	}
	return c.rdb.HSet(ctx, c.keys.Workflows(), wf.Key, v).Err()
}

// DeleteWorkflow removes a saved workflow. Jobs already built from it are unaffected.
func (c *Client) DeleteWorkflow(ctx context.Context, key string) error {
	n, err := c.rdb.HDel(ctx, c.keys.Workflows(), key).Result()
	if err != nil {
		return err
	}
	if n == 0 {
		return fmt.Errorf("%w: %s", ErrWorkflowNotFound, key)
	}
	return nil
}

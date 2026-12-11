package catalog

import (
	"context"
	"sync"
	"time"

	logging "github.com/DanBrown95/redis-job-orchestrator/internal/log"
	"github.com/DanBrown95/redis-job-orchestrator/protocol"
	"github.com/redis/go-redis/v9"
)

// Process is a parsed catalog entry.
type Process = protocol.Process

// CatalogInterface is what the job processor needs from the catalog, so tests can swap in a fake.
type CatalogInterface interface {
	Get(ctx context.Context, key string) (Process, bool, error)
}

// Catalog caches the process catalog from a Redis hash. It includes disabled processes so jobs
// already in flight can finish.
type Catalog struct {
	client    redis.Cmdable
	key       string
	logger    logging.LoggerAdapter
	reloadMu  sync.Mutex
	mu        sync.RWMutex
	processes map[string]Process
}

// New returns a catalog read from the hash at key.
func New(client redis.Cmdable, key string, logger logging.LoggerAdapter) *Catalog {
	return &Catalog{client: client, key: key, logger: logger, processes: map[string]Process{}}
}

// Load replaces the cached catalog with the current hash. An entry that can't be parsed is logged
// and left out, so jobs that use it fail as an unknown process rather than routing wrongly.
func (c *Catalog) Load(ctx context.Context) error {
	c.reloadMu.Lock()
	defer c.reloadMu.Unlock()

	entries, err := c.client.HGetAll(ctx, c.key).Result()
	if err != nil {
		return err
	}

	processes := make(map[string]Process, len(entries))
	for key, value := range entries {
		p, err := protocol.ParseCatalogEntry(key, value)
		if err != nil {
			c.logger.Error().Str("processKey", key).Err(err).Msg("skipping invalid process catalog entry")
			continue
		}
		processes[key] = p
	}

	c.mu.Lock()
	c.processes = processes
	c.mu.Unlock()
	return nil
}

// RefreshEvery reloads the catalog on an interval until ctx is cancelled. A failed reload keeps the previous catalog.
func (c *Catalog) RefreshEvery(ctx context.Context, interval time.Duration) {
	if interval <= 0 {
		c.logger.Error().Msgf("invalid catalog refresh interval %s; periodic refresh disabled", interval)
		return
	}

	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if err := c.Load(ctx); err != nil {
				c.logger.Error().Err(err).Msg("failed to refresh process catalog")
			}
		}
	}
}

// Get returns the process for key. On a miss it reloads once, so a process added since the last refresh is found.
func (c *Catalog) Get(ctx context.Context, key string) (Process, bool, error) {
	if p, ok := c.lookup(key); ok {
		return p, true, nil
	}
	if err := c.Load(ctx); err != nil {
		return Process{}, false, err
	}
	p, ok := c.lookup(key)
	return p, ok, nil
}

func (c *Catalog) lookup(key string) (Process, bool) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	p, ok := c.processes[key]
	return p, ok
}

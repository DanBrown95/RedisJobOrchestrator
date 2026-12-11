package catalog

import (
	"context"
	"io"
	"testing"

	logging "github.com/DanBrown95/redis-job-orchestrator/internal/log"
	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
	"github.com/rs/zerolog"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const testKey = "orchestrator:test:process_catalog"

func setup(t *testing.T) (*miniredis.Miniredis, *Catalog) {
	s := miniredis.RunT(t)
	client := redis.NewClient(&redis.Options{Addr: s.Addr()})
	t.Cleanup(func() { client.Close() })
	return s, New(client, testKey, logging.NewZerologAdapter(zerolog.New(io.Discard)))
}

func TestLoad(t *testing.T) {
	s, c := setup(t)
	s.HSet(testKey,
		"video.transcode", `{"name":"Transcode","sequential":true,"enabled":true}`,
		"thumbnail.generate", `{"sequential":false}`,
		"old.process", `{"sequential":true,"enabled":false}`,
		"bad.json", `{not json`,
		"missing.sequential", `{"name":"No flag"}`,
	)

	require.NoError(t, c.Load(context.Background()))

	tests := []struct {
		key   string
		found bool
		want  Process
	}{
		{key: "video.transcode", found: true, want: Process{Key: "video.transcode", Name: "Transcode", IsSequential: true, IsEnabled: true}},
		{key: "thumbnail.generate", found: true, want: Process{Key: "thumbnail.generate", IsSequential: false, IsEnabled: true}},
		{key: "old.process", found: true, want: Process{Key: "old.process", IsSequential: true, IsEnabled: false}},
		{key: "bad.json", found: false},
		{key: "missing.sequential", found: false},
	}
	for _, tt := range tests {
		t.Run(tt.key, func(t *testing.T) {
			p, ok := c.lookup(tt.key)
			assert.Equal(t, tt.found, ok)
			if tt.found {
				assert.Equal(t, tt.want, p)
			}
		})
	}
}

func TestLoadEmptyCatalog(t *testing.T) {
	_, c := setup(t)
	require.NoError(t, c.Load(context.Background()))
	_, ok := c.lookup("video.transcode")
	assert.False(t, ok)
}

func TestGetReloadsOnMiss(t *testing.T) {
	s, c := setup(t)
	ctx := context.Background()
	require.NoError(t, c.Load(ctx))

	// Added after the last load: the miss triggers a reload.
	s.HSet(testKey, "metadata.extract", `{"sequential":false}`)

	p, ok, err := c.Get(ctx, "metadata.extract")
	require.NoError(t, err)
	assert.True(t, ok)
	assert.False(t, p.IsSequential)

	_, ok, err = c.Get(ctx, "never.added")
	require.NoError(t, err)
	assert.False(t, ok)
}

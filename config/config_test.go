package config

import (
	"context"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/ssm"
	"github.com/aws/aws-sdk-go-v2/service/ssm/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// fakeSSM answers GetParameters from a map and records every request.
type fakeSSM struct {
	values   map[string]string
	requests []*ssm.GetParametersInput
}

func (f *fakeSSM) GetParameters(_ context.Context, in *ssm.GetParametersInput, _ ...func(*ssm.Options)) (*ssm.GetParametersOutput, error) {
	f.requests = append(f.requests, in)
	out := &ssm.GetParametersOutput{}
	for _, name := range in.Names {
		if v, ok := f.values[name]; ok {
			out.Parameters = append(out.Parameters, types.Parameter{Name: aws.String(name), Value: aws.String(v)})
		} else {
			out.InvalidParameters = append(out.InvalidParameters, name)
		}
	}
	return out, nil
}

func TestLoadParameters(t *testing.T) {
	AppConfig = Config{}
	t.Cleanup(func() { AppConfig = Config{} })

	client := &fakeSSM{values: map[string]string{
		"/redis-job-orchestrator/qa/redis/address":        "redis://redis.example:6379",
		"/redis-job-orchestrator/qa/elasticsearch/apiKey": "es-key",
	}}

	require.NoError(t, loadParameters(context.Background(), client, nil, "qa"))

	assert.Equal(t, "redis://redis.example:6379", AppConfig.Redis.Address)
	assert.Equal(t, "es-key", AppConfig.ElasticSearch.APIKey)

	// Both are tagged decrypt, so they go in one decrypted request.
	require.Len(t, client.requests, 1)
	assert.True(t, aws.ToBool(client.requests[0].WithDecryption))
	assert.ElementsMatch(t, []string{
		"/redis-job-orchestrator/qa/redis/address",
		"/redis-job-orchestrator/qa/elasticsearch/apiKey",
	}, client.requests[0].Names)
}

func TestLoadParametersMissing(t *testing.T) {
	AppConfig = Config{}
	t.Cleanup(func() { AppConfig = Config{} })

	client := &fakeSSM{values: map[string]string{
		"/redis-job-orchestrator/dev/redis/address": "redis://localhost:6379",
	}}

	err := loadParameters(context.Background(), client, nil, "dev")
	require.Error(t, err)
	assert.Contains(t, err.Error(), "/redis-job-orchestrator/dev/elasticsearch/apiKey")
}

// TestLoadFiles reads the real appsettings files, so a setting whose JSON name doesn't match its
// mapstructure tag (and so silently stays zero) fails here.
func TestLoadFiles(t *testing.T) {
	AppConfig = Config{}
	t.Cleanup(func() { AppConfig = Config{} })
	require.NoError(t, loadFiles(".", "qa"))

	c := AppConfig
	assert.Equal(t, "redis-job-orchestrator:qa", c.Redis.StreamPrefix, "from appsettings.qa.json")
	assert.Equal(t, "job_manager", c.Redis.ManagerStream)
	assert.Equal(t, "job_consumer", c.Redis.ConsumerGroup)
	assert.Equal(t, "aborted_jobs", c.Redis.AbortedJobsKey)
	assert.Equal(t, "process_catalog", c.Redis.ProcessCatalogKey)
	assert.Equal(t, 50, c.MaxJobCount)
	assert.Equal(t, 5, c.ReadBlockTimeoutSeconds)
	assert.Equal(t, 2, c.StuckJobMaxAgeMinutes)
	assert.Equal(t, 720, c.JobRecordTTLHours)
	assert.Equal(t, 300, c.ProcessCatalogRefreshSeconds)
	assert.Equal(t, "redis-job-orchestrator-qa", c.ElasticSearch.Index)
}

func TestLoadFilesWithoutEnvFile(t *testing.T) {
	AppConfig = Config{}
	t.Cleanup(func() { AppConfig = Config{} })
	require.NoError(t, loadFiles(".", "nowhere"))
	assert.Equal(t, "redis-job-orchestrator:dev", AppConfig.Redis.StreamPrefix, "the base file's value")
}

package main

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/alicebob/miniredis/v2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const prefix = "orchestrator:cli"

func jobctl(t *testing.T, s *miniredis.Miniredis, args ...string) (string, error) {
	t.Helper()
	var out, errOut bytes.Buffer
	full := append([]string{"-redis", "redis://" + s.Addr(), "-prefix", prefix}, args...)
	err := run(context.Background(), full, &out, &errOut)
	return out.String(), err
}

func TestJobctlWorkflow(t *testing.T) {
	s := miniredis.RunT(t)

	_, err := jobctl(t, s, "process", "put", "-name", "Transcode", "-sequential=true", "video.transcode")
	require.NoError(t, err)
	_, err = jobctl(t, s, "process", "put", "thumbnail.generate", "-sequential=false")
	require.NoError(t, err, "flags may follow the process key")

	out, err := jobctl(t, s, "process", "list")
	require.NoError(t, err)
	assert.Contains(t, out, "thumbnail.generate")
	assert.Regexp(t, `video.transcode\s+Transcode\s+true\s+true`, out)

	payloadFile := filepath.Join(t.TempDir(), "payload.json")
	require.NoError(t, os.WriteFile(payloadFile, []byte(`{"video.transcode":{"format":"h264"}}`), 0o600))
	out, err = jobctl(t, s, "submit", "-steps", "video.transcode, thumbnail.generate", "-payload-file", payloadFile, "-id", "job-1")
	require.NoError(t, err)
	assert.Equal(t, "job-1\n", out)

	out, err = jobctl(t, s, "status", "job-1")
	require.NoError(t, err)
	assert.Regexp(t, `Status\s+created`, out)
	assert.Regexp(t, `0\s+video.transcode\s+-`, out)

	out, err = jobctl(t, s, "status", "job-1", "-json")
	require.NoError(t, err)
	assert.Contains(t, out, `"format": "h264"`)

	out, err = jobctl(t, s, "list")
	require.NoError(t, err)
	assert.Regexp(t, `job-1\s+created\s+\S+\s+video.transcode,thumbnail.generate`, out)

	out, err = jobctl(t, s, "abort", "job-1")
	require.NoError(t, err)
	assert.Contains(t, out, "abort requested for job-1")

	// Pretend the orchestrator finished it, then rerun.
	s.HSet(prefix+":job:job-1", "status", "failed", "step:0:status", "completed")
	out, err = jobctl(t, s, "rerun", "job-1")
	require.NoError(t, err)
	rerunID := strings.TrimSpace(out)

	out, err = jobctl(t, s, "status", rerunID)
	require.NoError(t, err)
	assert.Regexp(t, `Rerun of\s+job-1 \(from_failed\)`, out)
	assert.Regexp(t, `0\s+1\s+thumbnail.generate`, out)

	_, err = jobctl(t, s, "process", "disable", "thumbnail.generate")
	require.NoError(t, err)
	_, err = jobctl(t, s, "submit", "-steps", "thumbnail.generate")
	assert.EqualError(t, err, "process is disabled: thumbnail.generate")
}

func TestJobctlErrors(t *testing.T) {
	s := miniredis.RunT(t)

	_, err := jobctl(t, s, "status")
	assert.EqualError(t, err, "status: expected 1 argument(s), got 0")

	_, err = jobctl(t, s, "status", "nope")
	assert.EqualError(t, err, "job not found: nope")

	_, err = jobctl(t, s, "process", "put", "x")
	assert.EqualError(t, err, "process put: -sequential=true or -sequential=false is required")

	_, err = jobctl(t, s, "submit", "-steps", "a", "-payload", "[1]")
	assert.ErrorContains(t, err, "payload must be a JSON object")

	_, err = jobctl(t, s, "rerun", "-from", "middle", "x")
	assert.EqualError(t, err, `rerun: -from must be failed or start, got "middle"`)

	_, err = jobctl(t, s, "frobnicate")
	assert.EqualError(t, err, `unknown command "frobnicate"`)
}

func TestJobctlSavedWorkflowsAndDefaults(t *testing.T) {
	s := miniredis.RunT(t)

	_, err := jobctl(t, s, "process", "put", "-sequential=true", "-default-payload", `{"format":"h264","bitrate":5000}`, "video.transcode")
	require.NoError(t, err)
	_, err = jobctl(t, s, "process", "put", "-sequential=false", "thumbnail.generate")
	require.NoError(t, err)

	out, err := jobctl(t, s, "process", "list")
	require.NoError(t, err)
	assert.Regexp(t, `video.transcode\s+true\s+true\s+\{"format":"h264","bitrate":5000\}`, out)

	_, err = jobctl(t, s, "workflow", "put", "-name", "VOD", "-steps", "video.transcode,thumbnail.generate",
		"-payload", `{"video.transcode":{"bitrate":8000},"thumbnail.generate":{"count":3}}`, "vod")
	require.NoError(t, err)

	out, err = jobctl(t, s, "workflow", "list")
	require.NoError(t, err)
	assert.Regexp(t, `vod\s+VOD\s+video.transcode,thumbnail.generate`, out)

	out, err = jobctl(t, s, "workflow", "show", "vod")
	require.NoError(t, err)
	assert.JSONEq(t, `{"name":"VOD","steps":["video.transcode","thumbnail.generate"],
		"payload":{"video.transcode":{"bitrate":8000},"thumbnail.generate":{"count":3}}}`, out)

	// A dry run shows the merged payload and writes nothing.
	out, err = jobctl(t, s, "submit", "-workflow", "vod", "-payload", `{"video.transcode":{"format":"hevc"}}`, "-dry-run")
	require.NoError(t, err)
	assert.JSONEq(t, `{"job_id":"","workflow":["video.transcode","thumbnail.generate"],
		"payload":{"video.transcode":{"format":"hevc","bitrate":8000},"thumbnail.generate":{"count":3}},
		"last_completed_index":-1,"error":""}`, out)
	assert.False(t, s.Exists(prefix+":job_manager"), "a dry run sends nothing")

	out, err = jobctl(t, s, "submit", "-workflow", "vod", "-id", "job-1")
	require.NoError(t, err)
	assert.Equal(t, "job-1\n", out)
	out, err = jobctl(t, s, "status", "job-1")
	require.NoError(t, err)
	assert.Regexp(t, `Saved workflow\s+vod`, out)
	out, err = jobctl(t, s, "list")
	require.NoError(t, err)
	assert.Regexp(t, `job-1\s+created\s+\S+\s+vod \(2 steps\)`, out)

	_, err = jobctl(t, s, "submit", "-workflow", "vod", "-steps", "video.transcode")
	assert.EqualError(t, err, "submit: use -steps or -workflow, not both")
	_, err = jobctl(t, s, "process", "put", "-sequential=true", "-default-payload", "{", "x")
	assert.EqualError(t, err, "process put: -default-payload is not valid JSON")

	_, err = jobctl(t, s, "workflow", "delete", "vod")
	require.NoError(t, err)
	_, err = jobctl(t, s, "submit", "-workflow", "vod")
	assert.EqualError(t, err, "saved workflow not found: vod")
}

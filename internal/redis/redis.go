package redis

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/DanBrown95/redis-job-orchestrator/config"
	"github.com/redis/go-redis/v9"
)

type RedisClient struct {
	Client        *redis.Client
	stream        string
	consumerName  string
	consumerGroup string
}

func NewRedisClient(redisURL, stream, consumerGroup, consumerName string) (*RedisClient, error) {
	ctx := context.Background()

	// connect to Redis
	client, err := connectRedis(ctx, redisURL)
	if err != nil {
		return nil, err
	}
	return &RedisClient{Client: client, stream: stream, consumerGroup: consumerGroup, consumerName: consumerName}, nil
}

func connectRedis(ctx context.Context, redisURL string) (*redis.Client, error) {
	opt, err := redis.ParseURL(redisURL)
	if err != nil {
		return nil, errors.New("redis address is not a valid redis:// or rediss:// URL")
	}

	client := redis.NewClient(opt)

	if err := client.Ping(ctx).Err(); err != nil {
		return nil, err
	}

	return client, nil
}

func (r *RedisClient) ReadFromStream(ctx context.Context, readBlockTimeoutSeconds, maxJobCount int) ([]redis.XStream, error) {
	return r.Client.XReadGroup(ctx, &redis.XReadGroupArgs{
		Group:    r.consumerGroup,
		Consumer: r.consumerName,
		Streams:  []string{r.stream, ">"},
		Block:    time.Duration(readBlockTimeoutSeconds) * time.Second,
		Count:    int64(maxJobCount), // Limit how many new messages to pull.
	}).Result()
}

func (r *RedisClient) AttemptToRecoverStuckJobs(ctx context.Context, claimIdleTime time.Duration) ([]redis.XMessage, error) {
	pending, err := r.Client.XPendingExt(ctx, &redis.XPendingExtArgs{
		Stream: r.stream,
		Group:  config.AppConfig.Redis.ConsumerGroup,
		Start:  "-",
		End:    "+",
		Count:  10, // Limit how many pending stuck jobs you recover.
		Idle:   claimIdleTime,
	}).Result()

	if err != nil {
		return nil, fmt.Errorf("failed to check pending messages: %v", err)
	}

	if len(pending) == 0 {
		// No stuck jobs, move on
		return nil, nil
	}

	ids := make([]string, 0, len(pending))
	for _, msg := range pending {
		ids = append(ids, msg.ID)
	}

	claimed, err := r.Client.XClaim(ctx, &redis.XClaimArgs{
		Stream:   r.stream,
		Group:    config.AppConfig.Redis.ConsumerGroup,
		Consumer: r.consumerName,
		MinIdle:  claimIdleTime,
		Messages: ids,
	}).Result()

	if err != nil {
		return nil, fmt.Errorf("failed to claim stuck jobs: %v", err)
	}

	return claimed, nil
}

// Acknowledge a message after successful processing
func (r *RedisClient) AcknowledgeMessage(ctx context.Context, message redis.XMessage) error {
	err := r.Client.XAck(ctx, r.stream, r.consumerGroup, message.ID).Err()
	if err != nil {
		return err
	}
	return nil
}

// Create consumer group if it doesn't exist
func (r *RedisClient) CreateConsumerGroup() error {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	// Try to create the group
	err := r.Client.XGroupCreateMkStream(ctx, r.stream, r.consumerGroup, "0").Err()
	if err != nil && !strings.Contains(err.Error(), "BUSYGROUP") {
		return err
	}
	return nil
}

// IsJobAborted reports whether jobID is in the aborted_jobs set.
func (r *RedisClient) IsJobAborted(ctx context.Context, key string, jobID string) (bool, error) {
	exists, err := r.Client.SIsMember(ctx, key, jobID).Result()
	if err != nil {
		return false, err
	}
	return exists, nil
}

package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"os"
	"time"

	"github.com/DanBrown95/redis-job-orchestrator/config"
	"github.com/DanBrown95/redis-job-orchestrator/internal/catalog"
	logging "github.com/DanBrown95/redis-job-orchestrator/internal/log"
	iredis "github.com/DanBrown95/redis-job-orchestrator/internal/redis"
	"github.com/DanBrown95/redis-job-orchestrator/protocol"
	jobRepository "github.com/DanBrown95/redis-job-orchestrator/repository/job"
	"github.com/redis/go-redis/v9"
	"github.com/rs/zerolog"
)

var args struct {
	overrideRedis string
	logLocal      bool
}

const (
	VERSION = "1.0.0"
	SERVICE = "redis-job-orchestrator"
)

var consumerName = config.GetEnvVar("CONSUMER_NAME", fmt.Sprintf("job_router_%d", time.Now().UnixNano()))

func initFlags() {
	flag.StringVar(&args.overrideRedis, "r", "", "Custom redis url")
	flag.BoolVar(&args.logLocal, "l", false, "Log to stdout instead of ElasticSearch")
	flag.Parse()
}

func main() {
	// Initialize command line flags
	initFlags()

	// Load the configuration files
	err := config.LoadConfig()
	if err != nil {
		log.Fatal("Error loading config: ", err)
	}

	// Setup logger (stdout or Elasticsearch)
	logger := setupLogger()
	logger.Info().Msg("redis-job-orchestrator started")

	ctx := context.Background()

	// Check for a custom Redis address
	// This is useful for testing purposes, but should not be used in production
	if args.overrideRedis != "" {
		config.AppConfig.Redis.Address = fmt.Sprintf("redis://%s", args.overrideRedis)
	}

	streamPrefix := config.AppConfig.Redis.StreamPrefix
	keys := protocol.Keys{
		Prefix:         streamPrefix,
		ManagerStream:  config.AppConfig.Redis.ManagerStream,
		AbortedJobs:    config.AppConfig.Redis.AbortedJobsKey,
		ProcessCatalog: config.AppConfig.Redis.ProcessCatalogKey,
	}
	managerStream := keys.Manager()

	redisClient, err := iredis.NewRedisClient(config.AppConfig.Redis.Address, managerStream, config.AppConfig.Redis.ConsumerGroup, consumerName)
	if err != nil {
		logger.Fatal().Err(err).Msg("failed to connect to Redis")
	}
	defer redisClient.Client.Close()

	// Ensure the consumer group exists
	err = redisClient.CreateConsumerGroup()
	if err != nil {
		logger.Fatal().Err(err).Msg("failed to create consumer group")
	}

	// Load the process catalog; jobs can't be routed without it
	cat := catalog.New(redisClient.Client, keys.Catalog(), logger)
	if err := cat.Load(ctx); err != nil {
		logger.Fatal().Err(err).Msg("failed to load process catalog")
	}
	go cat.RefreshEvery(ctx, time.Duration(config.AppConfig.ProcessCatalogRefreshSeconds)*time.Second)

	// Initialize the job processor
	jobRecordTTL := time.Duration(config.AppConfig.JobRecordTTLHours) * time.Hour
	jobRepo := jobRepository.NewRepository(redisClient.Client, keys, jobRecordTTL, logger)
	jp := NewJobProcessor(redisClient, jobRepo, cat, logger)
	logger.Info().Msgf("Reading from stream: %s", managerStream)
	for {
		// Read new messages
		streams, err := redisClient.ReadFromStream(ctx, config.AppConfig.ReadBlockTimeoutSeconds, config.AppConfig.MaxJobCount)

		if err != nil {
			if err == redis.Nil {
				// No new messages
				// Instead of just looping, now attempt to recover stuck jobs
				messages, err := redisClient.AttemptToRecoverStuckJobs(ctx, time.Duration(config.AppConfig.StuckJobMaxAgeMinutes)*time.Minute)
				if err != nil {
					logger.Error().Err(err).Msg("Error recovering stuck jobs")
				}
				if len(messages) > 0 {
					logger.Info().Msgf("Recovered %d stuck jobs", len(messages))
					for _, message := range messages {
						jp.handleMessage(ctx, keys, message)
						if err := redisClient.AcknowledgeMessage(ctx, message); err != nil {
							logger.Error().Err(err).Msgf("failed to acknowledge message %s", message.ID)
						} else {
							logger.Debug().Msgf("acknowledged message %s", message.ID)
						}
					}
				}
				continue
			}
			logger.Error().Err(err).Msg("error reading from stream")
			continue
		}

		for _, stream := range streams {
			for _, message := range stream.Messages {
				jp.handleMessage(ctx, keys, message)
				if err := redisClient.AcknowledgeMessage(ctx, message); err != nil {
					logger.Error().Err(err).Msgf("failed to acknowledge message %s", message.ID)
				} else {
					logger.Debug().Msgf("acknowledged message %s", message.ID)
				}
			}
		}
	}
}

func setupLogger() logging.LoggerAdapter {
	if args.logLocal {
		stdoutLogger := createStdoutLogger()
		stdoutLogger.Info().Msg("logLocal flag is set, logging to stdout instead of ElasticSearch")
		return stdoutLogger
	}
	if config.AppConfig.ElasticSearch.CloudId == "" {
		stdoutLogger := createStdoutLogger()
		stdoutLogger.Info().Msg("ElasticSearch.CloudId is not set, logging to stdout")
		return stdoutLogger
	}

	logger, err := logging.InitLogger(
		config.AppConfig.ElasticSearch.CloudId,
		config.AppConfig.ElasticSearch.APIKey,
		config.AppConfig.ElasticSearch.Index,
		VERSION,
	)
	if err != nil {
		stdoutLogger := createStdoutLogger()
		stdoutLogger.Error().Err(err).Msg("failed to initialize ElasticSearch logger, falling back to stdout")
		return stdoutLogger
	}

	return logger
}

func createStdoutLogger() logging.LoggerAdapter {
	zerolog.TimestampFunc = func() time.Time {
		return time.Now().UTC()
	}
	logger := zerolog.New(os.Stdout).With().
		Timestamp().
		Str("service", "redis-job-orchestrator").
		Str("version", VERSION).
		Logger()
	adapter := logging.NewZerologAdapter(logger)
	return adapter
}

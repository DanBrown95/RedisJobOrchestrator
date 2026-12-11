package logging

import (
	"bytes"
	"context"
	"fmt"
	"time"

	"github.com/elastic/go-elasticsearch/esapi"
	"github.com/elastic/go-elasticsearch/v8"
	"github.com/rs/zerolog"
)

var ESLogger zerolog.Logger

type TimestampHook struct{}

func (h TimestampHook) Run(e *zerolog.Event, level zerolog.Level, msg string) {
	e.Str("@timestamp", time.Now().UTC().Format(time.RFC3339Nano))
}

func InitLogger(cloudId, apiKey, index, appVersion string) (LoggerAdapter, error) {
	es, err := elasticsearch.NewClient(elasticsearch.Config{
		CloudID: cloudId,
		APIKey:  apiKey,
	})
	if err != nil {
		return nil, err
	}

	esWriter := NewESWriter(es, index, 1000)

	baseLogger := zerolog.New(esWriter).Hook(TimestampHook{}).With().
		Str("service", "redis-job-orchestrator").
		Str("version", appVersion).
		Logger()

	return NewZerologAdapter(baseLogger), nil
}

type ESWriter struct {
	client   *elasticsearch.Client
	index    string
	msgQueue chan []byte
}

// NewESWriter creates a new Elasticsearch log writer
func NewESWriter(es *elasticsearch.Client, index string, queueSize int) *ESWriter {
	writer := &ESWriter{
		client:   es,
		index:    index,
		msgQueue: make(chan []byte, queueSize),
	}

	go writer.startWorker()
	return writer
}

func (w *ESWriter) startWorker() {
	for msg := range w.msgQueue {
		go func(m []byte) {
			req := esapi.IndexRequest{
				Index:   w.index,
				Body:    bytes.NewReader(m),
				Refresh: "false",
			}
			res, err := req.Do(context.Background(), w.client)
			if err != nil {
				fmt.Printf("Failed to index log: %v\n", err)
				return
			}
			defer res.Body.Close()

			if res.IsError() {
				fmt.Printf("Error indexing log: %s\n", res.String())
			}
		}(msg)
	}
}

// Write implements io.Writer so it can be passed to zerolog
func (w *ESWriter) Write(p []byte) (n int, err error) {
	select {
	case w.msgQueue <- p:
	default:
		// Queue full, drop log silently (fire-and-forget)
	}
	return len(p), nil
}

package logging

import "github.com/rs/zerolog"

// LoggerAdapter is an interface for decoupling logging.
type LoggerAdapter interface {
	Info() *zerolog.Event
	Error() *zerolog.Event
	Debug() *zerolog.Event
	Fatal() *zerolog.Event
	Fatalf(format string, v ...any)
}

// ZerologAdapter wraps a zerolog.Logger to implement LoggerAdapter.
type ZerologAdapter struct {
	logger zerolog.Logger
}

func NewZerologAdapter(z zerolog.Logger) *ZerologAdapter {
	return &ZerologAdapter{logger: z}
}

func (l *ZerologAdapter) Info() *zerolog.Event {
	return l.logger.Info()
}

func (l *ZerologAdapter) Error() *zerolog.Event {
	return l.logger.Error()
}

func (l *ZerologAdapter) Debug() *zerolog.Event {
	return l.logger.Debug()
}

func (l *ZerologAdapter) Fatal() *zerolog.Event {
	return l.logger.Fatal()
}

func (l ZerologAdapter) Fatalf(format string, v ...any) {
	l.logger.Fatal().Msgf(format, v...)
}

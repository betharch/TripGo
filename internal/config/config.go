package config

import (
	"errors"
	"fmt"
	"log/slog"
	"math"
	"net"
	"os"
	"strconv"
	"strings"
	"time"
)

const otlpProtocol = "http/protobuf"

type Config struct {
	HTTP            HTTP
	GRPC            GRPC
	DB              DB
	Positions       Positions
	Push            Push
	Broker          Broker
	Outbox          Outbox
	LogLevel        slog.Level
	ShutdownTimeout time.Duration
	ServiceName     string
}

type Positions struct {
	CheckInterval time.Duration
	StaleAfter    time.Duration
	Workers       int
	QueueSize     int
	ScanBatchSize int
}

type Push struct {
	Addr           string
	RequestTimeout time.Duration
	TaskTimeout    time.Duration
	Retry          Retry
	RateLimit      RateLimit
	Breaker        Breaker
}

type Retry struct {
	MaxAttempts int
	Initial     time.Duration
	Max         time.Duration
	Multiplier  float64
	Jitter      float64
}

type RateLimit struct {
	RPS   float64
	Burst int
}

type Breaker struct {
	FailureThreshold int
	OpenTimeout      time.Duration
	SuccessThreshold int
}

type Outbox struct {
	PollInterval time.Duration
	BatchSize    int
}

type Broker struct {
	Brokers        []string
	EventsTopic    string
	CommandsTopic  string
	DLQTopic       string
	Group          string
	RequestTimeout time.Duration
}

type HTTP struct {
	Addr              string
	ReadHeaderTimeout time.Duration
	ReadTimeout       time.Duration
	WriteTimeout      time.Duration
	IdleTimeout       time.Duration
}

type GRPC struct {
	Addr string
}

type DB struct {
	URL             string
	MaxConns        int32
	MinConns        int32
	MaxConnLifetime time.Duration
	ConnectTimeout  time.Duration
	QueryTimeout    time.Duration
}

func Load() (Config, error) {
	var p parser
	cfg := Config{
		HTTP: HTTP{
			Addr:              p.required("HTTP_ADDR"),
			ReadHeaderTimeout: p.duration("HTTP_READ_HEADER_TIMEOUT"),
			ReadTimeout:       p.duration("HTTP_READ_TIMEOUT"),
			WriteTimeout:      p.duration("HTTP_WRITE_TIMEOUT"),
			IdleTimeout:       p.duration("HTTP_IDLE_TIMEOUT"),
		},
		GRPC: GRPC{Addr: p.required("GRPC_ADDR")},
		DB: DB{
			URL:             p.required("DATABASE_URL"),
			MaxConns:        p.intAtLeast("DATABASE_MAX_CONNS", 1),
			MinConns:        p.intAtLeast("DATABASE_MIN_CONNS", 0),
			MaxConnLifetime: p.duration("DATABASE_MAX_CONN_LIFETIME"),
			ConnectTimeout:  p.duration("DATABASE_CONNECT_TIMEOUT"),
			QueryTimeout:    p.duration("DATABASE_QUERY_TIMEOUT"),
		},
		Positions: Positions{
			CheckInterval: p.duration("POSITION_CHECK_INTERVAL"),
			StaleAfter:    p.duration("POSITION_STALE_AFTER"),
			Workers:       int(p.intAtLeast("POSITION_WORKERS", 1)),
			QueueSize:     int(p.intAtLeast("POSITION_QUEUE_SIZE", 1)),
			ScanBatchSize: int(p.intAtLeast("POSITION_SCAN_BATCH_SIZE", 1)),
		},
		Push: Push{
			Addr:           p.hostPort("PUSH_GRPC_ADDR"),
			RequestTimeout: p.duration("PUSH_REQUEST_TIMEOUT"),
			TaskTimeout:    p.duration("PUSH_TASK_TIMEOUT"),
			Retry: Retry{
				MaxAttempts: int(p.intAtLeast("PUSH_RETRY_MAX_ATTEMPTS", 1)),
				Initial:     p.duration("PUSH_BACKOFF_INITIAL"),
				Max:         p.duration("PUSH_BACKOFF_MAX"),
				Multiplier:  p.float("PUSH_BACKOFF_MULTIPLIER", "at least 1", func(f float64) bool { return f >= 1 }),
				Jitter:      p.float("PUSH_BACKOFF_JITTER", "in [0, 1)", func(f float64) bool { return f >= 0 && f < 1 }),
			},
			RateLimit: RateLimit{
				RPS:   p.float("PUSH_RATE_LIMIT_RPS", "positive", func(f float64) bool { return f > 0 }),
				Burst: int(p.intAtLeast("PUSH_RATE_LIMIT_BURST", 1)),
			},
			Breaker: Breaker{
				FailureThreshold: int(p.intAtLeast("PUSH_BREAKER_FAILURE_THRESHOLD", 1)),
				OpenTimeout:      p.duration("PUSH_BREAKER_OPEN_TIMEOUT"),
				SuccessThreshold: int(p.intAtLeast("PUSH_BREAKER_SUCCESS_THRESHOLD", 1)),
			},
		},
		Broker: Broker{
			Brokers:        p.hostPorts("BROKER_BROKERS"),
			EventsTopic:    p.required("TRIP_EVENTS_TOPIC"),
			CommandsTopic:  p.required("TRIP_COMMANDS_TOPIC"),
			DLQTopic:       p.required("TRIP_COMMANDS_DLQ_TOPIC"),
			Group:          p.required("CONSUMER_GROUP"),
			RequestTimeout: p.duration("BROKER_REQUEST_TIMEOUT"),
		},
		Outbox: Outbox{
			PollInterval: p.duration("OUTBOX_POLL_INTERVAL"),
			BatchSize:    int(p.intAtLeast("OUTBOX_BATCH_SIZE", 1)),
		},
		LogLevel:        p.level("LOG_LEVEL"),
		ShutdownTimeout: p.duration("SHUTDOWN_TIMEOUT"),
		ServiceName:     p.required("OTEL_SERVICE_NAME"),
	}
	if cfg.DB.MaxConns > 0 && cfg.DB.MinConns > cfg.DB.MaxConns {
		p.fail("DATABASE_MIN_CONNS", fmt.Errorf("must not exceed DATABASE_MAX_CONNS (%d)", cfg.DB.MaxConns))
	}
	p.checkPush(cfg.Push)
	p.required("OTEL_EXPORTER_OTLP_ENDPOINT")
	p.required("OTEL_RESOURCE_ATTRIBUTES")
	p.required("OTEL_TRACES_SAMPLER")
	if protocol := p.required("OTEL_EXPORTER_OTLP_PROTOCOL"); protocol != "" && protocol != otlpProtocol {
		p.fail("OTEL_EXPORTER_OTLP_PROTOCOL", fmt.Errorf("must be %s, got %s", otlpProtocol, protocol))
	}

	if err := errors.Join(p.errs...); err != nil {
		return Config{}, fmt.Errorf("invalid configuration:\n%w", err)
	}
	return cfg, nil
}

type parser struct {
	errs []error
}

func (p *parser) fail(name string, err error) {
	p.errs = append(p.errs, fmt.Errorf("%s: %w", name, err))
}

func (p *parser) required(name string) string {
	value, ok := os.LookupEnv(name)
	if !ok || value == "" {
		p.fail(name, errors.New("is required"))
		return ""
	}
	return value
}

func (p *parser) duration(name string) time.Duration {
	raw := p.required(name)
	if raw == "" {
		return 0
	}
	d, err := time.ParseDuration(raw)
	if err != nil {
		p.fail(name, err)
		return 0
	}
	if d <= 0 {
		p.fail(name, fmt.Errorf("must be positive, got %s", d))
		return 0
	}
	return d
}

func (p *parser) intAtLeast(name string, minValue int32) int32 {
	raw := p.required(name)
	if raw == "" {
		return 0
	}
	n, err := strconv.ParseInt(raw, 10, 32)
	if err != nil {
		p.fail(name, err)
		return 0
	}
	if int32(n) < minValue {
		p.fail(name, fmt.Errorf("must be at least %d, got %d", minValue, n))
		return 0
	}
	return int32(n)
}

func (p *parser) float(name, want string, valid func(float64) bool) float64 {
	raw := p.required(name)
	if raw == "" {
		return 0
	}
	f, err := strconv.ParseFloat(raw, 64)
	if err != nil {
		p.fail(name, err)
		return 0
	}
	if math.IsNaN(f) || math.IsInf(f, 0) || !valid(f) {
		p.fail(name, fmt.Errorf("must be %s, got %s", want, raw))
		return 0
	}
	return f
}

func (p *parser) checkPush(push Push) {
	if push.TaskTimeout > 0 && push.TaskTimeout < push.RequestTimeout {
		p.fail("PUSH_TASK_TIMEOUT", fmt.Errorf("must not be less than PUSH_REQUEST_TIMEOUT (%s)", push.RequestTimeout))
	}
	if push.Retry.Max > 0 && push.Retry.Max < push.Retry.Initial {
		p.fail("PUSH_BACKOFF_MAX", fmt.Errorf("must not be less than PUSH_BACKOFF_INITIAL (%s)", push.Retry.Initial))
	}
}

func (p *parser) hostPort(name string) string {
	raw := p.required(name)
	if raw == "" {
		return ""
	}
	if !isHostPort(raw) {
		p.fail(name, errors.New("must be an address in the form host:port"))
		return ""
	}
	return raw
}

func (p *parser) hostPorts(name string) []string {
	raw := p.required(name)
	if raw == "" {
		return nil
	}
	addrs := strings.Split(raw, ",")
	for _, addr := range addrs {
		if !isHostPort(addr) {
			p.fail(name, errors.New("must be a comma-separated list of host:port addresses"))
			return nil
		}
	}
	return addrs
}

func isHostPort(addr string) bool {
	host, port, err := net.SplitHostPort(addr)
	return err == nil && host != "" && port != ""
}

func (p *parser) level(name string) slog.Level {
	raw := p.required(name)
	if raw == "" {
		return 0
	}
	var lvl slog.Level
	if err := lvl.UnmarshalText([]byte(raw)); err != nil {
		p.fail(name, fmt.Errorf("%w (want debug, info, warn or error)", err))
		return 0
	}
	return lvl
}

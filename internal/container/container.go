package container

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"net/http"
	"os"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/grpc"

	"github.com/betharch/TripGo/internal/config"
	"github.com/betharch/TripGo/internal/consumer/tripcommands"
	"github.com/betharch/TripGo/internal/gateway/push"
	pushv1 "github.com/betharch/TripGo/internal/generated/push/v1"
	addpositiongrpc "github.com/betharch/TripGo/internal/grpc/trip/addposition"
	creategrpc "github.com/betharch/TripGo/internal/grpc/trip/create"
	finishgrpc "github.com/betharch/TripGo/internal/grpc/trip/finish"
	getgrpc "github.com/betharch/TripGo/internal/grpc/trip/get"
	listpositionsgrpc "github.com/betharch/TripGo/internal/grpc/trip/listpositions"
	"github.com/betharch/TripGo/internal/http/health"
	"github.com/betharch/TripGo/internal/http/middleware"
	addpositionhttp "github.com/betharch/TripGo/internal/http/trip/addposition"
	createhttp "github.com/betharch/TripGo/internal/http/trip/create"
	finishhttp "github.com/betharch/TripGo/internal/http/trip/finish"
	gethttp "github.com/betharch/TripGo/internal/http/trip/get"
	listpositionshttp "github.com/betharch/TripGo/internal/http/trip/listpositions"
	"github.com/betharch/TripGo/internal/infra/kafka"
	"github.com/betharch/TripGo/internal/infra/postgres"
	"github.com/betharch/TripGo/internal/infra/postgres/transaction"
	"github.com/betharch/TripGo/internal/infra/telemetry"
	"github.com/betharch/TripGo/internal/producer/tripevents"
	triprepo "github.com/betharch/TripGo/internal/repository/trip"
	"github.com/betharch/TripGo/internal/resilience/breaker"
	"github.com/betharch/TripGo/internal/resilience/ratelimit"
	"github.com/betharch/TripGo/internal/resilience/retry"
	"github.com/betharch/TripGo/internal/usecase/trip/addposition"
	"github.com/betharch/TripGo/internal/usecase/trip/create"
	"github.com/betharch/TripGo/internal/usecase/trip/finish"
	"github.com/betharch/TripGo/internal/usecase/trip/get"
	"github.com/betharch/TripGo/internal/usecase/trip/listpositions"
	"github.com/betharch/TripGo/internal/worker/outbox"
	"github.com/betharch/TripGo/internal/worker/positions"
)

const (
	scope         = "github.com/betharch/TripGo"
	pushOperation = "push.request_position"
)

type Container struct {
	Server *http.Server
	GRPC   *grpc.Server
	Log    *slog.Logger
	pool   *pgxpool.Pool
	tel    *telemetry.Telemetry

	worker        *positions.Worker
	pushConn      *grpc.ClientConn
	broker        *kafka.Client
	stopLag       func() error
	stopScanner   context.CancelFunc
	cancelWorkers context.CancelFunc
	workerDone    chan struct{}

	consumer       *tripcommands.Consumer
	stopPolling    context.CancelFunc
	cancelConsumer context.CancelFunc
	consumerDone   chan struct{}

	publisher       *outbox.Worker
	stopTicking     context.CancelFunc
	cancelPublisher context.CancelFunc
	publisherDone   chan struct{}
}

func New(ctx context.Context, cfg config.Config) (*Container, error) {
	log := telemetry.NewLogger(os.Stdout, cfg.LogLevel, cfg.ServiceName)
	tel, err := telemetry.Setup(ctx, log)
	if err != nil {
		return nil, err
	}
	pool, err := postgres.NewPool(ctx, cfg.DB, tel.TracerProvider, tel.MeterProvider)
	if err != nil {
		return nil, errors.Join(err, shutdownTelemetry(ctx, tel, cfg.ShutdownTimeout))
	}
	c := &Container{Log: log, pool: pool, tel: tel}

	handler, err := c.wire(ctx, cfg)
	if err != nil {
		if c.pushConn != nil {
			err = errors.Join(err, c.pushConn.Close())
		}
		if c.broker != nil {
			err = errors.Join(err, c.broker.Close(ctx))
		}
		pool.Close()
		return nil, errors.Join(err, shutdownTelemetry(ctx, tel, cfg.ShutdownTimeout))
	}
	c.Server = &http.Server{
		Handler:           handler,
		ReadHeaderTimeout: cfg.HTTP.ReadHeaderTimeout,
		ReadTimeout:       cfg.HTTP.ReadTimeout,
		WriteTimeout:      cfg.HTTP.WriteTimeout,
		IdleTimeout:       cfg.HTTP.IdleTimeout,
		ErrorLog:          slog.NewLogLogger(log.Handler(), slog.LevelWarn),
	}
	return c, nil
}

func (c *Container) wire(ctx context.Context, cfg config.Config) (http.Handler, error) {
	meter := c.tel.MeterProvider.Meter(scope)
	tracer := c.tel.TracerProvider.Tracer(scope)
	tripMetrics, err := telemetry.NewTripMetrics(ctx, meter)
	if err != nil {
		return nil, err
	}
	positionMetrics, err := telemetry.NewPositionMetrics(ctx, meter)
	if err != nil {
		return nil, err
	}
	messagingMetrics, err := telemetry.NewMessagingMetrics(ctx, meter, tripevents.TripCompletedType)
	if err != nil {
		return nil, err
	}
	resilienceMetrics, err := telemetry.NewResilienceMetrics(ctx, meter, pushOperation)
	if err != nil {
		return nil, err
	}
	outboxMetrics, err := telemetry.NewOutboxMetrics(ctx, meter)
	if err != nil {
		return nil, err
	}
	activeRequests, err := middleware.Metrics(meter)
	if err != nil {
		return nil, err
	}
	interceptors, err := grpcInterceptors(c.Log, tracer, c.tel.Propagator, meter)
	if err != nil {
		return nil, err
	}

	tx := transaction.NewManager(c.pool, cfg.DB.QueryTimeout)
	repo := triprepo.New(c.pool, cfg.DB.QueryTimeout)
	c.pushConn, err = newPushConn(cfg.Push.Addr, tracer, c.tel.Propagator, meter)
	if err != nil {
		return nil, err
	}
	gateway := newPushGateway(c.pushConn, cfg.Push, resilienceMetrics, c.Log)
	c.worker = positions.New(repo, gateway, positionMetrics,
		positions.NewTicker(cfg.Positions.CheckInterval),
		tracer, c.Log,
		positions.Config{
			Workers:       cfg.Positions.Workers,
			QueueSize:     cfg.Positions.QueueSize,
			ScanBatchSize: cfg.Positions.ScanBatchSize,
			StaleAfter:    cfg.Positions.StaleAfter,
			PushTimeout:   cfg.Push.TaskTimeout,
		})
	if err := telemetry.ObservePositionQueue(meter, c.worker.QueueLen, c.worker.Busy); err != nil {
		return nil, err
	}

	c.broker, err = kafka.New(cfg.Broker, c.tel.TracerProvider, c.tel.MeterProvider, c.tel.Propagator)
	if err != nil {
		return nil, err
	}
	c.stopLag, err = telemetry.ObserveConsumerLag(meter, c.consumerLag)
	if err != nil {
		return nil, err
	}
	tripEvents := tripevents.New(c.broker, repo, messagingMetrics, cfg.Broker.EventsTopic, time.Now)
	policy := retry.Policy(cfg.Push.Retry)
	c.publisher = outbox.New(tx, repo, tripEvents, outboxMetrics, positions.NewTicker(cfg.Outbox.PollInterval), c.Log,
		retryInOf(policy, rand.Float64), cfg.Outbox.BatchSize)

	createTrip := create.New(repo, tx, tripMetrics, c.Log, time.Now)
	getTrip := get.New(repo)
	finishTrip := finish.New(repo, tx, tripMetrics, tripEvents, c.Log, time.Now)
	addPosition := addposition.New(repo, tx, c.worker, positionMetrics, time.Now)
	listPositions := listpositions.New(repo)
	c.consumer = tripcommands.New(c.broker, createTrip, messagingMetrics, tracer, c.tel.Propagator, c.Log, time.Now,
		pauseOf(policy, rand.Float64, time.After), cfg.Broker.DLQTopic)

	c.GRPC = newGRPCServer(grpcServer{
		create:        creategrpc.New(createTrip, c.Log),
		get:           getgrpc.New(getTrip, c.Log),
		finish:        finishgrpc.New(finishTrip, c.Log),
		addPosition:   addpositiongrpc.New(addPosition, c.Log),
		listPositions: listpositionsgrpc.New(listPositions, c.Log),
	}, interceptors...)

	srv := server{
		create:        createhttp.New(createTrip, c.Log),
		get:           gethttp.New(getTrip, c.Log),
		finish:        finishhttp.New(finishTrip, c.Log),
		addPosition:   addpositionhttp.New(addPosition, c.Log),
		listPositions: listpositionshttp.New(listPositions, c.Log),
		health:        health.New(c.pool, cfg.DB.QueryTimeout, c.Log),
	}
	return newRouter(srv,
		middleware.Recover(c.Log),
		middleware.Tracing(c.tel.TracerProvider, c.tel.MeterProvider, c.tel.Propagator),
		middleware.Logging(c.Log),
		activeRequests,
	), nil
}

func (c *Container) Start(ctx context.Context) {
	c.startWorkers(ctx)
	c.startConsumer(ctx)
	c.startPublisher(ctx)
}

func (c *Container) startWorkers(ctx context.Context) {
	ctx, c.cancelWorkers = context.WithCancel(context.WithoutCancel(ctx))
	scanning, stopScanner := context.WithCancel(ctx)
	c.stopScanner = stopScanner
	c.workerDone = make(chan struct{})
	go func() {
		defer close(c.workerDone)
		c.worker.Run(ctx, scanning)
	}()
}

func (c *Container) startConsumer(ctx context.Context) {
	ctx, c.cancelConsumer = context.WithCancel(context.WithoutCancel(ctx))
	polling, stopPolling := context.WithCancel(ctx)
	c.stopPolling = stopPolling
	c.consumerDone = make(chan struct{})
	go func() {
		defer close(c.consumerDone)
		c.consumer.Run(ctx, polling)
	}()
}

func (c *Container) startPublisher(ctx context.Context) {
	ctx, c.cancelPublisher = context.WithCancel(context.WithoutCancel(ctx))
	ticking, stopTicking := context.WithCancel(ctx)
	c.stopTicking = stopTicking
	c.publisherDone = make(chan struct{})
	go func() {
		defer close(c.publisherDone)
		c.publisher.Run(ctx, ticking)
	}()
}

func newPushGateway(conn *grpc.ClientConn, cfg config.Push, metrics *telemetry.ResilienceMetrics, log *slog.Logger) *push.Gateway {
	return push.New(pushv1.NewPushServiceClient(conn), cfg.RequestTimeout,
		retry.New(retry.Policy(cfg.Retry), pushOperation, metrics, log, time.After, rand.Float64),
		ratelimit.New(cfg.RateLimit.RPS, cfg.RateLimit.Burst, pushOperation, metrics, log, time.Now, time.After),
		breaker.New(breaker.Config(cfg.Breaker), pushOperation, metrics, log, time.Now))
}

func retryInOf(policy retry.Policy, random func() float64) func(int) time.Duration {
	return func(attempts int) time.Duration { return policy.Delay(attempts, random()) }
}

func pauseOf(
	policy retry.Policy, random func() float64, after func(time.Duration) <-chan time.Time,
) func(int) <-chan time.Time {
	return func(n int) <-chan time.Time { return after(policy.Delay(n, random())) }
}

func (c *Container) consumerLag(ctx context.Context) (int64, bool) {
	lag, err := c.broker.Lag(ctx)
	if err != nil {
		c.Log.WarnContext(ctx, "consumer lag is unknown", "error", err)
		return 0, false
	}
	return lag, true
}

func (c *Container) Shutdown(ctx context.Context) error {
	c.stopServers(ctx)
	c.stopConsumer(ctx)
	c.stopPublisher(ctx)
	c.stopScannerAndDrainWorkers(ctx)
	if err := c.pushConn.Close(); err != nil {
		c.Log.Warn("push service connection close failed", "error", err)
	}
	c.closeBroker(ctx)

	closed := make(chan struct{})
	go func() {
		c.pool.Close()
		close(closed)
	}()
	select {
	case <-closed:
	case <-ctx.Done():
		c.Log.Error("shutdown budget exceeded, exiting without waiting for database connections")
		return fmt.Errorf("shutdown timed out: %w", ctx.Err())
	}

	if err := c.tel.Shutdown(ctx); err != nil {
		c.Log.Warn("telemetry flush failed", "error", err)
	}
	c.Log.Info("shutdown completed")
	return nil
}

func (c *Container) stopServers(ctx context.Context) {
	grpcStopped := make(chan struct{})
	go func() {
		defer close(grpcStopped)
		c.GRPC.GracefulStop()
	}()

	if err := c.Server.Shutdown(ctx); err != nil {
		c.Log.Error("graceful shutdown timed out, closing connections forcibly", "error", err)
		_ = c.Server.Close()
	}

	select {
	case <-grpcStopped:
	case <-ctx.Done():
		c.Log.Error("graceful shutdown timed out, stopping grpc calls forcibly")
		c.GRPC.Stop()
	}
}

func (c *Container) stopConsumer(ctx context.Context) {
	if c.consumerDone == nil {
		return
	}
	c.stopPolling()
	select {
	case <-c.consumerDone:
	case <-ctx.Done():
		c.Log.Error("shutdown budget exceeded, cancelling command in flight")
		c.cancelConsumer()
		<-c.consumerDone
	}
	c.cancelConsumer()
}

func (c *Container) stopPublisher(ctx context.Context) {
	if c.publisherDone == nil {
		return
	}
	c.stopTicking()
	select {
	case <-c.publisherDone:
	case <-ctx.Done():
		c.Log.Error("shutdown budget exceeded, cancelling outbox batch in flight")
		c.cancelPublisher()
		<-c.publisherDone
	}
	c.cancelPublisher()
}

func (c *Container) closeBroker(ctx context.Context) {
	c.stopLagObservation(ctx)
	if err := c.broker.Close(ctx); err != nil {
		c.Log.Warn("broker client close failed", "error", err)
	}
}

func (c *Container) stopLagObservation(ctx context.Context) {
	stopped := make(chan error, 1)
	go func() { stopped <- c.stopLag() }()
	select {
	case err := <-stopped:
		if err != nil {
			c.Log.Warn("consumer lag observation stop failed", "error", err)
		}
	case <-ctx.Done():
		c.Log.Warn("consumer lag observation stop timed out")
	}
}

func (c *Container) stopScannerAndDrainWorkers(ctx context.Context) {
	if c.workerDone == nil {
		return
	}
	c.stopScanner()
	select {
	case <-c.workerDone:
	case <-ctx.Done():
		c.Log.Error("shutdown budget exceeded, cancelling position requests in flight")
		c.cancelWorkers()
		<-c.workerDone
	}
	c.cancelWorkers()
}

func shutdownTelemetry(ctx context.Context, tel *telemetry.Telemetry, timeout time.Duration) error {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), timeout)
	defer cancel()
	return tel.Shutdown(ctx)
}

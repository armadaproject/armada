package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"
)

type config struct {
	Mode                    string        `json:"mode"`
	AdminURL                string        `json:"adminUrl"`
	ServiceURL              string        `json:"serviceUrl"`
	Tenant                  string        `json:"tenant"`
	Namespace               string        `json:"namespace"`
	Prefix                  string        `json:"prefix"`
	Total                   int           `json:"total"`
	Start                   int           `json:"start"`
	End                     int           `json:"end"`
	WorkerIndex             int           `json:"workerIndex"`
	WorkersTotal            int           `json:"workersTotal"`
	Concurrency             int           `json:"concurrency"`
	Attempts                int           `json:"attempts"`
	RequestTimeout          time.Duration `json:"requestTimeout"`
	Rate                    float64       `json:"rate"`
	Duration                time.Duration `json:"duration"`
	Handles                 int           `json:"handles"`
	ClientInstances         int           `json:"clientInstances"`
	ConnectionInterval      time.Duration `json:"connectionInterval"`
	MaxConnectionsPerBroker int           `json:"maxConnectionsPerBroker"`
	TokenFile               string        `json:"tokenFile"`
	TLSCA                   string        `json:"tlsCa"`
	TLSInsecure             bool          `json:"tlsInsecure"`
	ListenerName            string        `json:"listenerName"`
	MessageSize             int           `json:"messageSize"`
	Subscription            string        `json:"subscription"`
	InitialPosition         string        `json:"initialPosition"`
	MetricsPort             int           `json:"metricsPort"`
	ReportPath              string        `json:"reportPath"`
	ProgressInterval        time.Duration `json:"progressInterval"`
	Cluster                 string        `json:"cluster"`
	Sample                  int           `json:"sample"`
}

func parseFlags() config {
	var c config
	flag.StringVar(&c.Mode, "mode", "create", "create|delete|verify|setup|produce|consume|subscribe|churn|connections")
	flag.StringVar(&c.AdminURL, "admin", "http://localhost:8080", "Pulsar admin (web service) URL")
	flag.StringVar(&c.ServiceURL, "service", "pulsar://localhost:6650", "Pulsar broker URL")
	flag.StringVar(&c.Tenant, "tenant", "public", "Pulsar tenant")
	flag.StringVar(&c.Namespace, "namespace", "default", "Pulsar namespace")
	flag.StringVar(&c.Prefix, "prefix", "bench", "topic name prefix")
	flag.IntVar(&c.Total, "total", 5000000, "total number of topics (exclusive upper bound)")
	flag.IntVar(&c.Start, "start", -1, "first topic index; -1 = from worker shard")
	flag.IntVar(&c.End, "end", -1, "exclusive last topic index; -1 = to worker shard")
	flag.IntVar(&c.WorkerIndex, "worker-index", -1, "worker index; -1 = $JOB_COMPLETION_INDEX or 0")
	flag.IntVar(&c.WorkersTotal, "workers-total", 1, "number of workers sharing the topic range")
	flag.IntVar(&c.Concurrency, "concurrency", 256, "parallel HTTP requests / producers / churn goroutines")
	flag.IntVar(&c.Attempts, "attempts", 5, "admin request attempts before giving up")
	flag.DurationVar(&c.RequestTimeout, "request-timeout", 30*time.Second, "per-request timeout")
	flag.Float64Var(&c.Rate, "rate", 0, "target operations per second; 0 = unlimited")
	flag.DurationVar(&c.Duration, "duration", 0, "run duration; 0 = until signal")
	flag.IntVar(&c.Handles, "handles", 1000, "producers or consumers to open")
	flag.IntVar(&c.ClientInstances, "client-instances", 1, "independent Pulsar client instances (one connection pool each)")
	flag.DurationVar(&c.ConnectionInterval, "connection-interval", 30*time.Second, "keepalive send interval in connections mode; 0 = hold only")
	flag.IntVar(&c.MaxConnectionsPerBroker, "max-connections-per-broker", 1, "Pulsar client connections per broker per instance")
	flag.StringVar(&c.TokenFile, "token-file", "", "path to a Pulsar JWT token file (admin and client)")
	flag.StringVar(&c.TLSCA, "tls-ca", "", "path to the Pulsar CA certificate file")
	flag.BoolVar(&c.TLSInsecure, "tls-insecure", false, "skip TLS verification (testing only)")
	flag.StringVar(&c.ListenerName, "listener-name", "", "Pulsar listener name for lookup (e.g. external)")
	flag.IntVar(&c.MessageSize, "message-size", 256, "produced message payload size in bytes")
	flag.StringVar(&c.Subscription, "subscription", "bench", "consumer subscription name")
	flag.StringVar(&c.InitialPosition, "initial-position", "latest", "latest|earliest")
	flag.IntVar(&c.MetricsPort, "metrics-port", 9100, "Prometheus metrics port; 0 = disabled")
	flag.StringVar(&c.ReportPath, "report", "", "write a JSON metrics report to this path on exit")
	flag.DurationVar(&c.ProgressInterval, "progress", 10*time.Second, "progress log interval; 0 = disabled")
	flag.StringVar(&c.Cluster, "cluster", "cluster-a", "Pulsar cluster name used by setup")
	flag.IntVar(&c.Sample, "sample", 10000, "topics to sample in verify mode")
	flag.Parse()

	if c.WorkerIndex < 0 {
		c.WorkerIndex = 0
		if s := os.Getenv("JOB_COMPLETION_INDEX"); s != "" {
			if n, err := strconv.Atoi(s); err == nil {
				c.WorkerIndex = n
			}
		}
	}
	if c.WorkersTotal < 1 {
		c.WorkersTotal = 1
	}
	if c.WorkerIndex >= c.WorkersTotal {
		log.Fatalf("worker-index %d must be less than workers-total %d", c.WorkerIndex, c.WorkersTotal)
	}
	if c.Concurrency < 1 {
		c.Concurrency = 1
	}
	if c.ClientInstances < 1 {
		c.ClientInstances = 1
	}
	if c.MaxConnectionsPerBroker < 1 {
		c.MaxConnectionsPerBroker = 1
	}
	if c.MessageSize < 0 {
		c.MessageSize = 0
	}
	if c.Total < 0 {
		c.Total = 0
	}
	return c
}

// bounds returns the topic index range this worker is responsible for.
func (c config) bounds() (int, int) {
	if c.Start >= 0 && c.End >= 0 {
		return c.Start, c.End
	}
	if c.Start >= 0 {
		return c.Start, c.Total
	}
	if c.End >= 0 {
		return 0, c.End
	}
	return c.Total * c.WorkerIndex / c.WorkersTotal, c.Total * (c.WorkerIndex + 1) / c.WorkersTotal
}

func main() {
	log.SetFlags(log.LstdFlags | log.Lmicroseconds)
	cfg := parseFlags()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if cfg.Duration > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, cfg.Duration)
		defer cancel()
	}

	m := newBenchMetrics()
	if srv := m.serve(cfg.MetricsPort); srv != nil {
		defer func() { _ = srv.Shutdown(context.Background()) }()
	}
	go m.progress(ctx, cfg.ProgressInterval)

	var err error
	switch cfg.Mode {
	case "setup":
		err = runSetup(ctx, cfg)
	case "create":
		err = runCreate(ctx, cfg, m)
	case "delete":
		err = runDelete(ctx, cfg, m)
	case "verify":
		err = runVerify(ctx, cfg, m)
	case "produce":
		err = runTraffic(ctx, cfg, m, modeProduce)
	case "consume":
		err = runTraffic(ctx, cfg, m, modeConsume)
	case "connections":
		err = runTraffic(ctx, cfg, m, modeConnections)
	case "subscribe":
		err = runSubscribe(ctx, cfg, m)
	case "churn":
		err = runChurn(ctx, cfg, m)
	default:
		err = fmt.Errorf("unknown mode %q", cfg.Mode)
	}

	if cfg.ReportPath != "" {
		if rerr := writeReport(cfg.ReportPath, cfg, m); rerr != nil {
			log.Printf("write report: %v", rerr)
		}
	}
	if err != nil && !errors.Is(err, context.Canceled) && !errors.Is(err, context.DeadlineExceeded) {
		log.Fatalf("%s failed: %v", cfg.Mode, err)
	}
}

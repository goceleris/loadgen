// Package main provides a minimal standalone load generator that wraps the
// bench package's custom H1/H2 clients. Designed for use in the celeris mage
// engine analysis sweep where wrk/h2load are insufficient.
//
// Usage:
//
//	loadgen -url http://host:port/path -duration 15s -connections 256 [-h2] [-h2-conns 16] [-h2-streams 100] [-workers 64]
//
// Output is JSON with RPS, latency percentiles (p50-p99.99), errors, and client CPU%.
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"runtime"
	"strings"
	"syscall"
	"time"

	"github.com/goceleris/loadgen"
)

type headerFlag []string

func (h *headerFlag) String() string { return "" }
func (h *headerFlag) Set(value string) error {
	*h = append(*h, value)
	return nil
}

func main() {
	var (
		url         = flag.String("url", "", "target URL (required)")
		duration    = flag.Duration("duration", 15*time.Second, "benchmark duration")
		warmup      = flag.Duration("warmup", 2*time.Second, "warmup duration")
		connections = flag.Int("connections", 256, "number of H1 connections (= workers)")
		workers     = flag.Int("workers", 0, "number of workers (default: connections for H1, connections*4 for H2)")
		h2          = flag.Bool("h2", false, "use HTTP/2 prior-knowledge (h2c)")
		h2cUpgrade  = flag.Bool("h2c-upgrade", false, "use HTTP/2 via RFC 7540 §3.2 h2c upgrade handshake")
		mix         = flag.String("mix", "", "per-connection protocol mix ratio, e.g. h1:h2:upgrade=4:4:1")
		h2Conns     = flag.Int("h2-conns", 16, "H2 connections")
		h2Streams   = flag.Int("h2-streams", 100, "max concurrent H2 streams per connection")
		method      = flag.String("method", "GET", "HTTP method")
		connClose   = flag.Bool("close", false, "send Connection: close header (H1 only)")
		insecure    = flag.Bool("insecure", false, "skip TLS certificate verification")
		bodyFile    = flag.String("body-file", "", "path to file whose contents are sent as request body")
		maxRPS      = flag.Int("max-rps", 0, "max requests per second (0 = unlimited)")
		rate        = flag.Float64("rate", 0, "constant request rate (req/s); >0 enables rated mode with intended-time latency (Gil Tene's coordinated-omission correction)")
		schedShards = flag.Int("sched-shards", 0, "rated mode: number of goroutines that emit the intended times (0 = automatic, ceil(rate/80000); 1 = the single goroutine scheduler)")
		schedWait   = flag.String("sched-wait", "auto", "rated mode: wait between ticks: auto | spin | timer (auto spins only with one scheduler goroutine and at least 16 CPUs, GOMAXPROCS and cgroup CPU quota; spin forces the clock poll, which costs about 1.5 cores, on any client)")
		peer        = flag.String("peer", "", "federation: dial host:port of a sidecar loadgen and merge its histogram into the result")
		sidecar     = flag.String("sidecar", "", "run as federation sidecar listening on host:port; ignores -duration etc. — settings come from the coordinator's start frame")
		outFile     = flag.String("out", "", "write the JSON result to this file path (in addition to stdout)")
		cpuMonitor  = flag.Bool("cpu-monitor", true, "enable the loadgen-process 1Hz CPU sampler (Result.cpu_pct_p95)")
		recvqProbe  = flag.Bool("recvq-probe", true, "enable the per-socket recv-Q probe (Linux only; Result.recvq_high)")
		mode        = flag.String("mode", "", "streaming driver: ws-echo | ws-large-echo | ws-hub | sse-fanout (default: plain HTTP). Mutually exclusive with -h2/-h2c-upgrade/-mix")
		customHdrs  headerFlag
	)
	flag.Var(&customHdrs, "H", "custom header in 'Key: Value' format (repeatable)")
	flag.Parse()

	// Sidecar mode: bind, accept one coordinator, run, ship result.
	if *sidecar != "" {
		runSidecar(*sidecar)
		return
	}

	if *url == "" {
		fmt.Fprintln(os.Stderr, "error: -url is required")
		flag.Usage()
		os.Exit(1)
	}

	// Mutually-exclusive protocol-selection flags.
	modeCount := 0
	if *h2 {
		modeCount++
	}
	if *h2cUpgrade {
		modeCount++
	}
	if *mix != "" {
		modeCount++
	}
	if modeCount > 1 {
		fmt.Fprintln(os.Stderr, "error: -h2, -h2c-upgrade, and -mix are mutually exclusive")
		os.Exit(2)
	}

	var mixRatio *loadgen.MixRatio
	if *mix != "" {
		r, err := loadgen.ParseMixRatio(*mix)
		if err != nil {
			fmt.Fprintf(os.Stderr, "error: %v\n", err)
			os.Exit(2)
		}
		mixRatio = &r
	}

	multiplexed := *h2 || *h2cUpgrade || (mixRatio != nil && (mixRatio.H2 > 0 || mixRatio.Upgrade > 0))
	w := *workers
	if w == 0 {
		if multiplexed {
			w = runtime.NumCPU() * 4
		} else {
			w = *connections
		}
	}

	// Parse custom headers from -H flags
	var headers map[string]string
	if len(customHdrs) > 0 {
		headers = make(map[string]string, len(customHdrs))
		for _, h := range customHdrs {
			key, value, ok := strings.Cut(h, ": ")
			if !ok {
				fmt.Fprintf(os.Stderr, "error: invalid header format %q (expected \"Key: Value\")\n", h)
				os.Exit(1)
			}
			headers[key] = value
		}
	}

	var body []byte
	if *bodyFile != "" {
		var err error
		body, err = os.ReadFile(*bodyFile)
		if err != nil {
			fmt.Fprintf(os.Stderr, "error: reading body file: %v\n", err)
			os.Exit(1)
		}
	}

	cfg := loadgen.Config{
		URL:              *url,
		Method:           *method,
		Body:             body,
		Duration:         *duration,
		Warmup:           *warmup,
		Connections:      *connections,
		Workers:          w,
		DisableKeepAlive: *connClose,
		HTTP2:            *h2,
		H2CUpgrade:       *h2cUpgrade,
		Mix:              mixRatio,
		HTTP2Options: loadgen.HTTP2Options{
			Connections: *h2Conns,
			MaxStreams:  *h2Streams,
		},
		Headers:            headers,
		InsecureSkipVerify: *insecure,
		MaxRPS:             *maxRPS,
		Rate:               *rate,
		SchedulerShards:    *schedShards,
		SchedulerWait:      *schedWait,
		Peer:               *peer,
		CPUMonitor:         *cpuMonitor,
		RecvQProbe:         *recvqProbe,
		Mode:               *mode,
	}

	cfg.OnProgress = func(elapsed time.Duration, snapshot loadgen.Result) {
		fmt.Fprintf(os.Stderr, "\r  %s  %d req  %.0f req/s",
			elapsed.Round(time.Second), snapshot.Requests, snapshot.RequestsPerSec)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	sig := make(chan os.Signal, 1)
	signal.Notify(sig, syscall.SIGINT, syscall.SIGTERM)
	go func() {
		<-sig
		cancel()
	}()

	b, err := loadgen.New(cfg)
	if err != nil {
		log.Fatalf("loadgen: %v", err)
	}
	result, err := b.Run(ctx)
	fmt.Fprintln(os.Stderr)
	if err != nil {
		log.Fatalf("benchmark failed: %v", err)
	}

	if result.SchedulerWait != "" {
		fmt.Fprintf(os.Stderr, "rated: scheduler wait = %s (%s)\n", result.SchedulerWait, result.SchedulerWaitReason)
	}
	if result.Warmup != nil {
		fmt.Fprintf(os.Stderr, "warmup: %d ok, %d errors (%d connect)\n",
			result.Warmup.Requests, result.Warmup.Errors, result.Warmup.ConnectErrors)
		if result.Warmup.Requests == 0 && result.Warmup.Errors > 0 {
			fmt.Fprintln(os.Stderr, "warmup: WARNING — no request succeeded during warmup; the target may be down")
		}
	}
	if result.Upgrade != nil {
		// UpgradeAttempted == UpgradeSucceeded by construction today:
		// newH2ClientWithDialer fails the whole run on the first dial error,
		// so partial-success state is unreachable. The two fields are kept
		// in the JSON shape as a forward-compatible slot for future
		// best-effort dial semantics.
		fmt.Fprintf(os.Stderr, "h2c upgrade: %d/%d conns upgraded successfully\n",
			result.Upgrade.UpgradeSucceeded, result.Upgrade.UpgradeAttempted)
	}
	if result.Mix != nil {
		total := result.Mix.H1Requests + result.Mix.H2Requests + result.Mix.UpgradeRequests
		fmt.Fprintf(os.Stderr,
			"mix breakdown (conns=%d/%d/%d):\n  h1:      %d req, %d err\n  h2:      %d req, %d err\n  upgrade: %d req, %d err\n  total:   %d req\n",
			result.Mix.H1Conns, result.Mix.H2Conns, result.Mix.UpgradeConns,
			result.Mix.H1Requests, result.Mix.H1Errors,
			result.Mix.H2Requests, result.Mix.H2Errors,
			result.Mix.UpgradeRequests, result.Mix.UpgradeErrors,
			total,
		)
	}

	// Output JSON result.
	enc := json.NewEncoder(os.Stdout)
	enc.SetIndent("", "  ")
	if err := enc.Encode(result); err != nil {
		log.Fatalf("encode result: %v", err)
	}

	if *outFile != "" {
		f, err := os.Create(*outFile)
		if err != nil {
			log.Fatalf("create out file: %v", err)
		}
		fenc := json.NewEncoder(f)
		fenc.SetIndent("", "  ")
		if err := fenc.Encode(result); err != nil {
			_ = f.Close()
			log.Fatalf("encode out file: %v", err)
		}
		if err := f.Close(); err != nil {
			log.Fatalf("close out file: %v", err)
		}
	}
}

// runSidecar binds to addr and serves a single coordinator. The actual
// benchmark Config comes from the coordinator's start frame; we pass an
// empty base so URL/Duration/Rate/etc. are taken from the wire.
func runSidecar(addr string) {
	sc, err := loadgen.NewFederationSidecar(addr)
	if err != nil {
		log.Fatalf("sidecar: %v", err)
	}
	defer func() { _ = sc.Close() }()
	fmt.Fprintf(os.Stderr, "sidecar: listening on %s\n", sc.Addr())

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	sig := make(chan os.Signal, 1)
	signal.Notify(sig, syscall.SIGINT, syscall.SIGTERM)
	go func() {
		<-sig
		cancel()
	}()

	base := loadgen.Config{
		Method:      "GET",
		Connections: 256,
		Workers:     64,
		HTTP2Options: loadgen.HTTP2Options{
			Connections: 16,
			MaxStreams:  100,
		},
		CPUMonitor: true,
		RecvQProbe: true,
	}
	err = sc.Serve(ctx, base, func(rctx context.Context, cfg loadgen.Config) (*loadgen.Result, error) {
		b, berr := loadgen.New(cfg)
		if berr != nil {
			return nil, berr
		}
		return b.Run(rctx)
	})
	if err != nil {
		log.Fatalf("sidecar: %v", err)
	}
}

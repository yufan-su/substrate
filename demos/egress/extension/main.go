// Copyright 2026 The Agent Substrate Authors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

// The extension command runs synthetic HTTP exchanges through a local Envoy,
// or serves as an in-cluster mTLS egress extension when started with flags.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
)

const (
	firstEvent  = "data: {}\n\n"
	usagePrefix = `data: {"usage":{"total_`
	usageSuffix = "tokens\":37}}\n\n"
)

func main() {
	if len(os.Args) == 1 {
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		if err := run(ctx); err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		return
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := runServe(ctx, os.Args[1:]); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func runServe(ctx context.Context, args []string) error {
	if len(args) > 0 && args[0] == "serve" {
		args = args[1:]
	}
	fs := flag.NewFlagSet("extension", flag.ContinueOnError)
	listenAddr := fs.String("listen", "", "HTTP listen address for /healthz and /observations")
	grpcListenAddr := fs.String("grpc-listen", ":8443", "gRPC listen address for ExternalProcessor")
	profile := fs.String("profile", "e2e-guard", "Processor profile: headers, guard, meter, or e2e-guard")
	tlsCert := fs.String("tls-cert", "", "PEM server certificate or PodCertificate credential bundle")
	tlsKey := fs.String("tls-key", "", "PEM server private key or PodCertificate credential bundle")
	clientCA := fs.String("client-ca", "", "PEM client CA bundle for mTLS verification")
	allowedSPIFFEID := fs.String("allowed-spiffe-id", "", "Required client SPIFFE URI SAN")
	expectHeader := fs.String("expect-header", "", "Optional <name>:<value> header to match as a boolean")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if fs.NArg() > 0 {
		return fmt.Errorf("unexpected positional arguments: %v", fs.Args())
	}
	if *listenAddr == "" {
		return errors.New("--listen is required in serve mode")
	}
	expectKey, expectVal, err := parseExpectHeader(*expectHeader)
	if err != nil {
		return err
	}
	tlsCfg, err := buildServerTLSConfig(*tlsCert, *tlsKey, *clientCA, *allowedSPIFFEID)
	if err != nil {
		return err
	}
	var grpcOpts []grpc.ServerOption
	if tlsCfg != nil {
		grpcOpts = append(grpcOpts, grpc.Creds(credentials.NewTLS(tlsCfg)))
	}
	obs := newObservationStore(maxObservations)
	logger := slog.New(slog.NewTextHandler(os.Stdout, nil))
	grpcServer, err := newProcessorServer(serverConfig{
		profile:           *profile,
		log:               logger,
		observations:      obs,
		expectHeaderKey:   expectKey,
		expectHeaderValue: expectVal,
		grpcOpts:          grpcOpts,
	})
	if err != nil {
		return err
	}

	// Bind gRPC before HTTP so a readiness probe on --listen never precedes the
	// gRPC listener accepting connections.
	grpcLn, err := net.Listen("tcp", *grpcListenAddr)
	if err != nil {
		return fmt.Errorf("listening gRPC on %s: %w", *grpcListenAddr, err)
	}
	httpLn, err := net.Listen("tcp", *listenAddr)
	if err != nil {
		_ = grpcLn.Close()
		return fmt.Errorf("listening HTTP on %s: %w", *listenAddr, err)
	}
	httpServer := &http.Server{
		Handler:           newHTTPHandler(obs),
		ReadHeaderTimeout: 10 * time.Second,
		ReadTimeout:       15 * time.Second,
		WriteTimeout:      15 * time.Second,
	}

	logger.InfoContext(ctx, "serving egress extension",
		"profile", *profile,
		"grpc_addr", grpcLn.Addr().String(),
		"http_addr", httpLn.Addr().String(),
		"tls", tlsCfg != nil,
		"mtls", *clientCA != "",
	)

	serveCtx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	context.AfterFunc(serveCtx, func() {
		grpcServer.Stop()
		_ = httpServer.Close()
	})

	var wg sync.WaitGroup
	wg.Go(func() {
		if err := grpcServer.Serve(grpcLn); err != nil {
			cancel(fmt.Errorf("gRPC serve: %w", err))
		}
	})
	wg.Go(func() {
		if err := httpServer.Serve(httpLn); err != nil && !errors.Is(err, http.ErrServerClosed) {
			cancel(fmt.Errorf("HTTP serve: %w", err))
		}
	})
	wg.Wait()
	if cause := context.Cause(serveCtx); cause != nil && !errors.Is(cause, context.Canceled) {
		return cause
	}
	return nil
}

func run(ctx context.Context) error {
	var workers sync.WaitGroup
	defer workers.Wait()
	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)

	d := &demo{
		Handler:  slog.NewTextHandler(os.Stdout, nil),
		logs:     make(chan observation, 8),
		requests: make(chan request, 8),
		received: make(chan struct{}),
	}
	for i, profile := range []string{"headers", "guard", "meter"} {
		s, err := newServer(profile, slog.New(d))
		if err != nil {
			return err
		}
		ln, err := net.Listen("tcp", fmt.Sprintf("127.0.0.1:%d", 18082+i))
		if err != nil {
			return err
		}
		context.AfterFunc(ctx, s.Stop)
		workers.Go(func() { cancel(s.Serve(ln)) })
	}
	ln, err := net.Listen("tcp", "127.0.0.1:18081")
	if err != nil {
		return err
	}
	origin := &http.Server{Handler: d, ReadTimeout: 5 * time.Second, WriteTimeout: 10 * time.Second}
	defer origin.Close()
	workers.Go(func() { cancel(origin.Serve(ln)) })

	const call = `{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"%s"}}`
	const tools = "tools.example"
	headers := map[string]string{":method": "POST", ":authority": tools}
	for _, tc := range []struct {
		req    request
		status int
		fields map[string]string
	}{
		{request{tools, "/enforce", "demo"}, 200, headers},
		{request{"other.example", "/enforce", "demo"}, 200, nil},
		{request{tools, "/observe", "demo"}, 200, headers},
		{request{"other.example", "/observe", "demo"}, 200, nil},
		{request{tools, "/mcp", fmt.Sprintf(call, "read_note")}, 200, map[string]string{"outcome": "allow"}},
		{request{tools, "/mcp", fmt.Sprintf(call, "delete_note")}, 403, map[string]string{"outcome": "deny"}},
		{request{"model.example", "/stream", "demo"}, 200, map[string]string{"actor_uid": "demo-uid", "total_tokens": "37"}},
	} {
		if err := d.exchange(ctx, tc.req, tc.status, tc.fields); err != nil {
			return fmt.Errorf("POST %s%s: %w", tc.req.host, tc.req.path, err)
		}
	}
	return context.Cause(ctx)
}

type request struct{ host, path, body string }

type observation struct {
	fields  map[string]string
	headers int64
}

type demo struct {
	slog.Handler
	logs     chan observation
	headers  atomic.Int64
	requests chan request
	received chan struct{}
}

// Handle records origin receipts at the guard's decision, before it sends its reply.
func (d *demo) Handle(ctx context.Context, r slog.Record) error {
	obs := observation{fields: make(map[string]string), headers: d.headers.Load()}
	r.Attrs(func(a slog.Attr) bool {
		obs.fields[a.Key] = a.Value.String()
		return true
	})
	if err := d.Handler.Handle(ctx, r); err != nil {
		return err
	}
	select {
	case d.logs <- obs:
		return nil
	default:
		return errors.New("processor log queue full")
	}
}

func (d *demo) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	d.headers.Add(1)
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxBodyBytes))
	if err != nil || r.Method != http.MethodPost || r.Header.Get("X-Demo") != "unchanged" {
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	select {
	case d.requests <- request{r.Host, r.RequestURI, string(body)}:
	case <-r.Context().Done():
		return
	}
	if r.URL.Path != "/stream" {
		fmt.Fprint(w, "ok")
		return
	}
	w.Header().Set("Content-Type", "text/event-stream")
	// The client must see the first event before usage starts. It must
	// then see the partial key before the origin finishes it.
	for _, part := range []string{firstEvent, usagePrefix} {
		if _, err := io.WriteString(w, part); err != nil {
			return
		}
		if err := http.NewResponseController(w).Flush(); err != nil {
			return
		}
		select {
		case <-d.received:
		case <-r.Context().Done():
			return
		}
	}
	io.WriteString(w, usageSuffix)
}

func (d *demo) exchange(ctx context.Context, req request, status int, fields map[string]string) error {
	before := d.headers.Load()
	r, err := http.NewRequestWithContext(ctx, http.MethodPost, "http://127.0.0.1:18080"+req.path, strings.NewReader(req.body))
	if err != nil {
		return err
	}
	r.Host = req.host
	r.Header.Set("X-Demo", "unchanged")
	resp, err := http.DefaultTransport.RoundTrip(r)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != status {
		return fmt.Errorf("status %d, want %d", resp.StatusCode, status)
	}
	if req.path == "/stream" {
		for _, part := range []string{firstEvent, usagePrefix} {
			buf := make([]byte, len(part))
			if _, err := io.ReadFull(resp.Body, buf); err != nil || string(buf) != part {
				return errors.New("missing first event or partial usage key")
			}
			select {
			case d.received <- struct{}{}:
			case <-ctx.Done():
				return context.Cause(ctx)
			}
		}
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, 1024))
	if err != nil {
		return err
	}
	if fields != nil {
		select {
		case obs := <-d.logs:
			if req.path == "/stream" {
				delete(obs.fields, "chunks") // Envoy chooses the frame boundaries.
			}
			if !maps.Equal(obs.fields, fields) {
				return errors.New("unexpected processor log fields")
			}
			if req.path == "/mcp" && obs.headers != before {
				return errors.New("origin saw headers before the guard decided")
			}
		case <-ctx.Done():
			return fmt.Errorf("waiting for processor log: %w", context.Cause(ctx))
		}
	}
	if len(d.logs) != 0 {
		return errors.New("extra processor log")
	}
	count := d.headers.Load() - before
	fmt.Printf("POST %s%s status=%d origin_headers=%d\n", req.host, req.path, status, count)
	if status == http.StatusForbidden {
		if count != 0 {
			return errors.New("origin saw denied request")
		}
		return nil
	}
	if count != 1 || len(d.requests) != 1 || <-d.requests != req {
		return errors.New("origin did not receive one unchanged request")
	}
	want := "ok"
	if req.path == "/stream" {
		want = usageSuffix
	}
	if string(body) != want {
		return errors.New("unexpected response body")
	}
	return nil
}

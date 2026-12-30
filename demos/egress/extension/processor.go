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

package main

import (
	"bytes"
	"crypto/tls"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"strings"
	"sync"

	"github.com/spiffe/go-spiffe/v2/spiffeid"
	"github.com/spiffe/go-spiffe/v2/svid/x509svid"
	"golang.org/x/net/http/httpguts"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/status"

	extpb "go.ate.dev/substrate/api/networkextension/v1"
	"go.ate.dev/substrate/internal/credbundle"
)

const (
	maxBodyBytes    = 64 << 10
	maxObservations = 200
)

// recordedObservation summarizes one processed exchange for /observations.
// It never stores raw header values, credentials, query strings, or bodies.
type recordedObservation struct {
	Seq                   uint64 `json:"seq"`
	Method                string `json:"method"`
	Authority             string `json:"authority"`
	Path                  string `json:"path"`
	ActorUID              string `json:"actor_uid"`
	ActorIdentity         string `json:"actor_identity"`
	Outcome               string `json:"outcome"`
	TotalTokens           uint64 `json:"total_tokens"`
	ExpectedHeaderMatched bool   `json:"expected_header_matched"`
}

type observationStore struct {
	mu      sync.Mutex
	nextSeq uint64
	entries []recordedObservation
	limit   int
}

func newObservationStore(limit int) *observationStore {
	if limit <= 0 {
		limit = maxObservations
	}
	return &observationStore{limit: limit}
}

func (s *observationStore) add(obs recordedObservation) {
	if s == nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.nextSeq++
	obs.Seq = s.nextSeq
	if len(s.entries) >= s.limit {
		copy(s.entries, s.entries[1:])
		s.entries[len(s.entries)-1] = obs
		return
	}
	s.entries = append(s.entries, obs)
}

func (s *observationStore) list() []recordedObservation {
	if s == nil {
		return []recordedObservation{}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]recordedObservation, len(s.entries))
	copy(out, s.entries)
	return out
}

type serverConfig struct {
	profile           string
	log               *slog.Logger
	observations      *observationStore
	expectHeaderKey   string
	expectHeaderValue string
	grpcOpts          []grpc.ServerOption
	maxStreams        uint32
}

type processor struct {
	extpb.UnimplementedExternalProcessorServer
	profile           string
	log               *slog.Logger
	observations      *observationStore
	expectHeaderKey   string
	expectHeaderValue string
}

func newServer(profile string, log *slog.Logger) (*grpc.Server, error) {
	return newProcessorServer(serverConfig{
		profile:    profile,
		log:        log,
		maxStreams: 16,
	})
}

func newProcessorServer(cfg serverConfig) (*grpc.Server, error) {
	switch cfg.profile {
	case "headers", "guard", "meter", "e2e-guard":
	default:
		return nil, fmt.Errorf("unknown processor profile %q", cfg.profile)
	}
	maxStreams := cfg.maxStreams
	if maxStreams == 0 {
		maxStreams = 128
	}
	p := &processor{
		profile:           cfg.profile,
		log:               cfg.log,
		observations:      cfg.observations,
		expectHeaderKey:   cfg.expectHeaderKey,
		expectHeaderValue: cfg.expectHeaderValue,
	}
	opts := make([]grpc.ServerOption, 0, len(cfg.grpcOpts)+2)
	opts = append(opts, grpc.MaxConcurrentStreams(maxStreams), grpc.MaxRecvMsgSize(2*maxBodyBytes))
	opts = append(opts, cfg.grpcOpts...)
	s := grpc.NewServer(opts...)
	extpb.RegisterExternalProcessorServer(s, p)
	// Envoy calls its own method path. Keep the generated descriptor intact.
	s.RegisterService(&grpc.ServiceDesc{
		ServiceName: "envoy.service.ext_proc.v3.ExternalProcessor",
		HandlerType: (*extpb.ExternalProcessorServer)(nil),
		Streams: []grpc.StreamDesc{{
			StreamName:    "Process",
			ServerStreams: true,
			ClientStreams: true,
			Handler: func(_ any, stream grpc.ServerStream) error {
				return p.Process(&grpc.GenericServerStream[extpb.ProcessingRequest, extpb.ProcessingResponse]{ServerStream: stream})
			},
		}},
	}, p)
	healthpb.RegisterHealthServer(s, health.NewServer())
	return s, nil
}

// Process handles one HTTP exchange from Envoy or the synthetic gateway.
func (p *processor) Process(stream extpb.ExternalProcessor_ProcessServer) error {
	first, err := stream.Recv()
	if err != nil {
		return err
	}
	h := first.GetRequestHeaders()
	if h == nil {
		return status.Error(codes.InvalidArgument, "expected request headers")
	}
	method, authority, rawPath := header(h, ":method"), header(h, ":authority"), header(h, ":path")
	cleanPath := pathWithoutQuery(rawPath)
	fields := first.GetAttributes()["envoy.filters.http.ext_proc"].GetFields()
	uid := fields["filter_state['dev.ate.actor.uid']"].GetStringValue()
	identity := fields["filter_state['dev.ate.actor.identity']"].GetStringValue()
	attributed := uid != "" && identity != ""
	obs := recordedObservation{
		Method:                method,
		Authority:             authority,
		Path:                  cleanPath,
		ActorUID:              uid,
		ActorIdentity:         identity,
		ExpectedHeaderMatched: headerMatchesExpectation(h, p.expectHeaderKey, p.expectHeaderValue),
	}
	if p.profile == "headers" {
		if !httpguts.ValidHeaderFieldName(method) || authority == "" || !httpguts.ValidHostHeader(authority) {
			return status.Error(codes.InvalidArgument, "invalid method or authority")
		}
		p.log.InfoContext(stream.Context(), "request", ":method", method, ":authority", authority)
		if first.GetObservabilityMode() {
			obs.Outcome = "observe"
			p.observations.add(obs)
			return nil
		}
		obs.Outcome = "allow"
		p.observations.add(obs)
		return stream.Send(headerAck(nil))
	}
	if first.GetObservabilityMode() != (p.profile == "meter") {
		return status.Error(codes.InvalidArgument, "wrong processing mode")
	}
	if p.profile == "meter" {
		if !attributed {
			obs.Outcome = "dropped"
			p.observations.add(obs)
			p.log.WarnContext(stream.Context(), "dropped observation")
			return nil
		}
		return p.meter(stream, uid, obs)
	}
	if p.profile == "e2e-guard" {
		if !attributed || cleanPath == "/deny" {
			return p.deny(stream, obs)
		}
		if method == "POST" && (cleanPath == "/mcp" || cleanPath == "/fetch") {
			if h.GetEndOfStream() {
				return p.deny(stream, obs)
			}
			return p.guard(stream, obs)
		}
		obs.Outcome = "allow"
		p.observations.add(obs)
		p.log.InfoContext(stream.Context(), "guard", "outcome", "allow")
		return stream.Send(headerAck(nil))
	}
	mcp := method == "POST" && rawPath == "/mcp"
	if !attributed || !mcp || h.GetEndOfStream() {
		return p.deny(stream, obs)
	}
	return p.guard(stream, obs)
}

func pathWithoutQuery(raw string) string {
	p, _, _ := strings.Cut(raw, "?")
	return p
}

func parseExpectHeader(raw string) (string, string, error) {
	if raw == "" {
		return "", "", nil
	}
	name, value, ok := strings.Cut(raw, ":")
	if !ok || name == "" || !httpguts.ValidHeaderFieldName(name) {
		return "", "", errors.New("--expect-header must be <name>:<value>")
	}
	return strings.ToLower(name), value, nil
}

// Only read singleton fields. Repeated values are ambiguous.
func header(h *extpb.HttpHeaders, key string) string {
	var value *extpb.HeaderValue
	for _, field := range h.GetHeaders().GetHeaders() {
		if field.GetKey() == key {
			if value != nil {
				return ""
			}
			value = field
		}
	}
	return string(value.GetRawValue())
}

// headerMatchesExpectation checks a singleton header case-insensitively.
func headerMatchesExpectation(h *extpb.HttpHeaders, lowerKey, want string) bool {
	if lowerKey == "" {
		return false
	}
	var value *extpb.HeaderValue
	for _, field := range h.GetHeaders().GetHeaders() {
		if strings.EqualFold(field.GetKey(), lowerKey) {
			if value != nil {
				return false
			}
			value = field
		}
	}
	if value == nil {
		return false
	}
	return bytes.Equal(value.GetRawValue(), []byte(want))
}

func headerAck(mode *extpb.ProcessingMode) *extpb.ProcessingResponse {
	return &extpb.ProcessingResponse{
		Response:     &extpb.ProcessingResponse_RequestHeaders{RequestHeaders: &extpb.HeadersResponse{}},
		ModeOverride: mode,
	}
}

func (p *processor) deny(stream extpb.ExternalProcessor_ProcessServer, obs recordedObservation) error {
	obs.Outcome = "deny"
	p.observations.add(obs)
	p.log.InfoContext(stream.Context(), "guard", "outcome", "deny")
	return stream.Send(&extpb.ProcessingResponse{
		Response: &extpb.ProcessingResponse_ImmediateResponse{ImmediateResponse: &extpb.ImmediateResponse{
			Status: &extpb.HttpStatus{Code: extpb.HttpStatus_FORBIDDEN},
		}},
	})
}

func (p *processor) guard(stream extpb.ExternalProcessor_ProcessServer, obs recordedObservation) error {
	if err := stream.Send(headerAck(&extpb.ProcessingMode{
		RequestBodyMode:  extpb.ProcessingMode_BUFFERED,
		ResponseBodyMode: extpb.ProcessingMode_STREAMED,
	})); err != nil {
		return err
	}
	req, err := stream.Recv()
	if err == io.EOF {
		return status.Error(codes.InvalidArgument, "missing buffered upload")
	}
	if err != nil {
		return err
	}
	body := req.GetRequestBody()
	if req.GetObservabilityMode() || body == nil {
		return status.Error(codes.InvalidArgument, "expected buffered upload")
	}
	if !body.GetEndOfStream() || len(body.GetBody()) > maxBodyBytes || !allowedCall(body.GetBody()) {
		return p.deny(stream, obs)
	}
	obs.Outcome = "allow"
	p.observations.add(obs)
	p.log.InfoContext(stream.Context(), "guard", "outcome", "allow")
	if err := stream.Send(&extpb.ProcessingResponse{
		Response: &extpb.ProcessingResponse_RequestBody{RequestBody: &extpb.BodyResponse{}},
	}); err != nil {
		return err
	}
	for {
		chunk, err := stream.Recv()
		if err == io.EOF {
			return nil
		}
		if err != nil {
			return err
		}
		if chunk.GetObservabilityMode() || chunk.GetResponseBody() == nil {
			return status.Error(codes.InvalidArgument, "expected response body")
		}
		if err := stream.Send(&extpb.ProcessingResponse{
			Response: &extpb.ProcessingResponse_ResponseBody{ResponseBody: &extpb.BodyResponse{}},
		}); err != nil {
			return err
		}
		if chunk.GetResponseBody().GetEndOfStream() {
			return nil
		}
	}
}

// Accept only the demo's numeric-ID JSON-RPC call. JSON v2 rejects duplicate names.
func allowedCall(data []byte) bool {
	var call struct {
		Version string `json:"jsonrpc"`
		ID      *int64 `json:"id"`
		Method  string `json:"method"`
		Params  struct {
			Name      string         `json:"name"`
			Arguments jsontext.Value `json:"arguments"`
		} `json:"params"`
	}
	if err := json.Unmarshal(data, &call, json.RejectUnknownMembers(true)); err != nil {
		return false
	}
	if args := call.Params.Arguments; len(args) > 0 && args.Kind() != jsontext.KindBeginObject {
		return false
	}
	return call.Version == "2.0" && call.ID != nil && call.Method == "tools/call" && call.Params.Name == "read_note"
}

func (p *processor) meter(stream extpb.ExternalProcessor_ProcessServer, uid string, obs recordedObservation) error {
	ctx := stream.Context()
	counted := false
	defer func() {
		if !counted {
			obs.Outcome = "dropped"
			p.observations.add(obs)
			p.log.WarnContext(ctx, "dropped observation")
		}
	}()
	resp, err := stream.Recv()
	if err == io.EOF {
		return nil
	}
	if err != nil {
		return err
	}
	h := resp.GetResponseHeaders()
	sse := header(h, ":status") == "200" && header(h, "content-type") == "text/event-stream"
	if !resp.GetObservabilityMode() || !sse || h.GetEndOfStream() {
		return nil
	}
	// Keep only the final event. A blank line can span two gRPC messages.
	data := make([]byte, 0, maxBodyBytes)
	var chunks int
	for {
		req, err := stream.Recv()
		if err == io.EOF {
			return nil
		}
		if err != nil {
			return err
		}
		body := req.GetResponseBody()
		if !req.GetObservabilityMode() || body == nil {
			return nil
		}
		if len(body.GetBody()) > 0 {
			chunks++
		}
		for _, b := range body.GetBody() {
			if bytes.HasSuffix(data, []byte("\n\n")) {
				data = data[:0]
			}
			if len(data) == maxBodyBytes {
				return nil
			}
			data = append(data, b)
		}
		if body.GetEndOfStream() {
			break
		}
	}
	tokens, ok := finalUsage(data)
	if !ok {
		return nil
	}
	obs.Outcome = "usage"
	obs.TotalTokens = tokens
	p.observations.add(obs)
	p.log.InfoContext(ctx, "usage", "actor_uid", uid, "total_tokens", tokens, "chunks", chunks)
	counted = true
	return nil
}

// The synthetic origin sends one data line per event, separated by a blank line.
func finalUsage(data []byte) (uint64, bool) {
	line, ok := bytes.CutSuffix(data, []byte("\n\n"))
	if !ok {
		return 0, false
	}
	payload, ok := bytes.CutPrefix(line, []byte("data:"))
	var event struct {
		Usage struct {
			Tokens *uint64 `json:"total_tokens"`
		} `json:"usage"`
	}
	if !ok || json.Unmarshal(payload, &event) != nil || event.Usage.Tokens == nil {
		return 0, false
	}
	return *event.Usage.Tokens, true
}

func newHTTPHandler(obs *observationStore) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, "ok\n")
	})
	mux.HandleFunc("/observations", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.MarshalWrite(w, obs.list())
	})
	return mux
}

// buildServerTLSConfig builds a TLS 1.3 server config that reloads certificates
// and client CAs on rotation. Returns nil when no TLS flags are set.
func buildServerTLSConfig(certFile, keyFile, clientCAFile, allowedSPIFFEID string) (*tls.Config, error) {
	if (certFile == "") != (keyFile == "") {
		return nil, errors.New("--tls-cert and --tls-key must be provided together")
	}
	if certFile == "" {
		if clientCAFile != "" || allowedSPIFFEID != "" {
			return nil, errors.New("--client-ca and --allowed-spiffe-id require --tls-cert and --tls-key")
		}
		return nil, nil
	}
	if allowedSPIFFEID != "" && clientCAFile == "" {
		return nil, errors.New("--allowed-spiffe-id requires --client-ca")
	}
	getCert := certPairLoader(certFile, keyFile)
	if _, err := getCert(nil); err != nil {
		return nil, fmt.Errorf("loading server certificate: %w", err)
	}
	if clientCAFile == "" {
		return &tls.Config{
			MinVersion:     tls.VersionTLS13,
			NextProtos:     []string{"h2"},
			GetCertificate: getCert,
		}, nil
	}
	loadClientCAs := credbundle.PoolLoader(clientCAFile)
	if _, err := loadClientCAs(); err != nil {
		return nil, fmt.Errorf("loading client CA bundle: %w", err)
	}
	var verifyClient func(tls.ConnectionState) error
	if allowedSPIFFEID != "" {
		wantID, err := spiffeid.FromString(allowedSPIFFEID)
		if err != nil {
			return nil, fmt.Errorf("invalid --allowed-spiffe-id %q: %w", allowedSPIFFEID, err)
		}
		verifyClient = verifyClientSPIFFEID(wantID)
	}
	return &tls.Config{
		MinVersion: tls.VersionTLS13,
		NextProtos: []string{"h2"},
		GetConfigForClient: func(*tls.ClientHelloInfo) (*tls.Config, error) {
			clientCAs, err := loadClientCAs()
			if err != nil {
				return nil, err
			}
			return &tls.Config{
				MinVersion:       tls.VersionTLS13,
				NextProtos:       []string{"h2"},
				GetCertificate:   getCert,
				ClientAuth:       tls.RequireAndVerifyClientCert,
				ClientCAs:        clientCAs,
				VerifyConnection: verifyClient,
			}, nil
		},
	}, nil
}

func verifyClientSPIFFEID(want spiffeid.ID) func(tls.ConnectionState) error {
	return func(state tls.ConnectionState) error {
		if len(state.VerifiedChains) == 0 || len(state.VerifiedChains[0]) == 0 {
			return errors.New("verified client certificate is required")
		}
		got, err := x509svid.IDFromCert(state.VerifiedChains[0][0])
		if err != nil {
			return fmt.Errorf("client certificate has no valid SPIFFE ID: %w", err)
		}
		if got != want {
			return fmt.Errorf("client SPIFFE ID %q is not authorized", got)
		}
		return nil
	}
}

// certPairLoader reloads a Kubernetes PodCertificate credential bundle or a
// separate PEM cert/key pair whenever the underlying files change.
func certPairLoader(certFile, keyFile string) func(*tls.ClientHelloInfo) (*tls.Certificate, error) {
	if certFile == keyFile {
		return credbundle.Loader(certFile)
	}
	var (
		mu       sync.Mutex
		certInfo os.FileInfo
		keyInfo  os.FileInfo
		cached   *tls.Certificate
	)
	return func(*tls.ClientHelloInfo) (*tls.Certificate, error) {
		mu.Lock()
		defer mu.Unlock()
		ci, err := os.Stat(certFile)
		if err != nil {
			return nil, fmt.Errorf("stat %q: %w", certFile, err)
		}
		ki, err := os.Stat(keyFile)
		if err != nil {
			return nil, fmt.Errorf("stat %q: %w", keyFile, err)
		}
		if cached != nil &&
			os.SameFile(certInfo, ci) && ci.ModTime().Equal(certInfo.ModTime()) && ci.Size() == certInfo.Size() &&
			os.SameFile(keyInfo, ki) && ki.ModTime().Equal(keyInfo.ModTime()) && ki.Size() == keyInfo.Size() {
			return cached, nil
		}
		pair, err := tls.LoadX509KeyPair(certFile, keyFile)
		if err != nil {
			return nil, err
		}
		certInfo, keyInfo, cached = ci, ki, &pair
		return cached, nil
	}
}

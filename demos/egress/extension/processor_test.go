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
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/json/v2"
	"encoding/pem"
	"io"
	"log/slog"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/structpb"

	extpb "go.ate.dev/substrate/api/networkextension/v1"
)

func TestProcess(t *testing.T) {
	const (
		substrate = extpb.ExternalProcessor_Process_FullMethodName
		envoy     = "/envoy.service.ext_proc.v3.ExternalProcessor/Process"
		read      = `{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"read_note"}}`
		prefix    = "data: private\n\ndata: {\"usage\":{\"total_"
		suffix    = "tokens\":37}}\n\n"
	)
	headers := func(observe bool, path, uid string) *extpb.ProcessingRequest {
		return &extpb.ProcessingRequest{
			ObservabilityMode: observe,
			Attributes: map[string]*structpb.Struct{
				"envoy.filters.http.ext_proc": {Fields: map[string]*structpb.Value{
					"filter_state['dev.ate.actor.uid']":      structpb.NewStringValue(uid),
					"filter_state['dev.ate.actor.identity']": structpb.NewStringValue("spiffe://example.test/actor/demo"),
				}},
			},
			Request: &extpb.ProcessingRequest_RequestHeaders{RequestHeaders: &extpb.HttpHeaders{
				Headers: &extpb.HeaderMap{Headers: []*extpb.HeaderValue{
					{Key: ":method", RawValue: []byte("POST")},
					{Key: ":authority", RawValue: []byte("tools.example")},
					{Key: ":path", RawValue: []byte(path)},
					{Key: "cookie", RawValue: []byte("private")},
					{Key: "authorization", RawValue: []byte("private")},
				}},
			}},
		}
	}
	upload := func(data string, end bool) *extpb.ProcessingRequest {
		body := &extpb.HttpBody{Body: []byte(data), EndOfStream: end}
		return &extpb.ProcessingRequest{Request: &extpb.ProcessingRequest_RequestBody{RequestBody: body}}
	}
	chunk := func(observe bool, data string, end bool) *extpb.ProcessingRequest {
		body := &extpb.HttpBody{Body: []byte(data), EndOfStream: end}
		return &extpb.ProcessingRequest{ObservabilityMode: observe, Request: &extpb.ProcessingRequest_ResponseBody{ResponseBody: body}}
	}
	sse := &extpb.ProcessingRequest{
		ObservabilityMode: true,
		Request: &extpb.ProcessingRequest_ResponseHeaders{ResponseHeaders: &extpb.HttpHeaders{
			Headers: &extpb.HeaderMap{Headers: []*extpb.HeaderValue{
				{Key: ":status", RawValue: []byte("200")},
				{Key: "content-type", RawValue: []byte("text/event-stream")},
			}},
		}},
	}
	guard := headers(false, "/mcp", "uid-a")
	meter := headers(true, "/model", "uid-b")
	ack := &extpb.ProcessingResponse_RequestHeaders{RequestHeaders: &extpb.HeadersResponse{}}
	inspect := &extpb.ProcessingResponse{
		Response: ack,
		ModeOverride: &extpb.ProcessingMode{
			RequestBodyMode:  extpb.ProcessingMode_BUFFERED,
			ResponseBodyMode: extpb.ProcessingMode_STREAMED,
		},
	}
	deny := &extpb.ProcessingResponse{Response: &extpb.ProcessingResponse_ImmediateResponse{ImmediateResponse: &extpb.ImmediateResponse{
		Status: &extpb.HttpStatus{Code: extpb.HttpStatus_FORBIDDEN},
	}}}
	allow := &extpb.ProcessingResponse{Response: &extpb.ProcessingResponse_RequestBody{RequestBody: &extpb.BodyResponse{}}}
	release := &extpb.ProcessingResponse{Response: &extpb.ProcessingResponse_ResponseBody{ResponseBody: &extpb.BodyResponse{}}}
	const (
		requestLog = "msg=request :method=POST :authority=tools.example"
		denyLog    = "msg=guard outcome=deny"
		dropLog    = `msg="dropped observation"`
	)
	type requests []*extpb.ProcessingRequest
	type replies []*extpb.ProcessingResponse
	deleteNote := strings.Replace(read, "read_note", "delete_note", 1)
	oversize := strings.Repeat(" ", maxBodyBytes)
	longStream := strings.Repeat("data: {}\n\n", maxBodyBytes/10+1)
	for _, tc := range []struct {
		name, profile, method string
		in                    requests
		want                  replies
		log                   string
	}{
		{
			name: "enforce", profile: "headers", method: envoy,
			in: requests{headers(false, "/?private", "private")}, want: replies{{Response: ack}}, log: requestLog,
		}, {
			name: "observe", profile: "headers", method: substrate,
			in: requests{headers(true, "/?private", "private")}, log: requestLog,
		}, {
			name: "read", profile: "guard", method: substrate,
			in:   requests{guard, upload(read, true), chunk(false, "a", false), chunk(false, "b", true)},
			want: replies{inspect, allow, release, release}, log: "msg=guard outcome=allow",
		}, {
			name: "delete", profile: "guard", method: envoy,
			in: requests{guard, upload(deleteNote, true)}, want: replies{inspect, deny}, log: denyLog,
		}, {
			name: "malformed", profile: "guard", method: substrate,
			in: requests{guard, upload(read+"{}", true)}, want: replies{inspect, deny}, log: denyLog,
		}, {
			name: "incomplete", profile: "guard", method: substrate,
			in: requests{guard, upload(read, false)}, want: replies{inspect, deny}, log: denyLog,
		}, {
			name: "oversize", profile: "guard", method: substrate,
			in: requests{guard, upload(read+oversize, true)}, want: replies{inspect, deny}, log: denyLog,
		}, {
			name: "missing_uid", profile: "guard", method: substrate,
			in: requests{headers(false, "/mcp", "")}, want: replies{deny}, log: denyLog,
		}, {
			name: "split", profile: "meter", method: envoy,
			in:  requests{meter, sse, chunk(true, prefix, false), chunk(true, suffix, true)},
			log: "msg=usage actor_uid=uid-b total_tokens=37 chunks=2",
		}, {
			name: "long_stream", profile: "meter", method: substrate,
			in:  requests{meter, sse, chunk(true, longStream, false), chunk(true, prefix+suffix, true)},
			log: "msg=usage actor_uid=uid-b total_tokens=37 chunks=2",
		}, {
			name: "unattributed", profile: "meter", method: substrate,
			in: requests{headers(true, "/model", "")}, log: dropLog,
		}, {
			name: "truncated_event", profile: "meter", method: substrate,
			in: requests{meter, sse, chunk(true, strings.TrimSpace(prefix+suffix), true)}, log: dropLog,
		}, {
			name: "early_close", profile: "meter", method: substrate,
			in: requests{meter, sse, chunk(true, prefix+suffix, false)}, log: dropLog,
		}, {
			name: "oversize_event", profile: "meter", method: substrate,
			in: requests{meter, sse, chunk(true, "data:", false), chunk(true, oversize+"\n\n"+prefix+suffix, true)}, log: dropLog,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, logs := exchange(t, tc.profile, tc.method, tc.in)
			if len(got) != len(tc.want) {
				t.Errorf("Process(%s) replies = %v, want %v", tc.name, got, tc.want)
			}
			for i := range min(len(got), len(tc.want)) {
				if !proto.Equal(got[i], tc.want[i]) {
					t.Errorf("Process(%s) reply %d = %v, want %v", tc.name, i, got[i], tc.want[i])
				}
			}
			if logs != tc.log {
				t.Errorf("Process(%s) log = %q, want %q", tc.name, logs, tc.log)
			}
		})
	}
}

func exchange(t *testing.T, profile, method string, in []*extpb.ProcessingRequest) ([]*extpb.ProcessingResponse, string) {
	t.Helper()
	var logs strings.Builder
	s, err := newServer(profile, slog.New(slog.NewTextHandler(&logs, nil)))
	if err != nil {
		t.Fatalf("newServer(%q): %v", profile, err)
	}
	listener := bufconn.Listen(128 << 10)
	done := make(chan error, 1)
	go func() { done <- s.Serve(listener) }()
	t.Cleanup(func() {
		s.Stop()
		if err := <-done; err != nil {
			t.Errorf("Serve(%q): %v", profile, err)
		}
	})
	conn, err := grpc.NewClient("passthrough:///local", grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return listener.DialContext(ctx) }))
	if err != nil {
		t.Fatalf("NewClient(%q): %v", profile, err)
	}
	t.Cleanup(func() { conn.Close() })
	stream, err := conn.NewStream(t.Context(), &grpc.StreamDesc{ServerStreams: true, ClientStreams: true}, method)
	if err != nil {
		t.Fatalf("NewStream(%q): %v", method, err)
	}
	for i, req := range in {
		if err := stream.SendMsg(req); err != nil {
			t.Fatalf("SendMsg(%q, %d): %v", method, i, err)
		}
	}
	if err := stream.CloseSend(); err != nil {
		t.Fatalf("CloseSend(%q): %v", method, err)
	}
	var replies []*extpb.ProcessingResponse
	for {
		resp := &extpb.ProcessingResponse{}
		err := stream.RecvMsg(resp)
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatalf("RecvMsg(%q): %v", method, err)
		}
		replies = append(replies, resp)
	}
	_, message, _ := strings.Cut(strings.TrimSpace(logs.String()), " msg=")
	return replies, "msg=" + message
}

func TestE2EGuardAndObservations(t *testing.T) {
	const (
		readCall       = `{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"read_note"}}`
		deleteCall     = `{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"delete_note"}}`
		placeholder    = "Bearer actor-placeholder"
		actorUID       = "uid-e2e-1"
		actorIdentity  = "spiffe://substrate-actor.local/actor/ns-a/probe-1"
		envoyMethod    = "/envoy.service.ext_proc.v3.ExternalProcessor/Process"
		secretSentinel = "super-secret-value"
	)

	makeHeaders := func(method, path, uid, identity string, endOfStream bool, extra ...*extpb.HeaderValue) *extpb.ProcessingRequest {
		hdrs := []*extpb.HeaderValue{
			{Key: ":method", RawValue: []byte(method)},
			{Key: ":authority", RawValue: []byte("echo.ns.svc")},
			{Key: ":path", RawValue: []byte(path)},
			{Key: "authorization", RawValue: []byte(secretSentinel)},
		}
		hdrs = append(hdrs, extra...)
		return &extpb.ProcessingRequest{
			Attributes: map[string]*structpb.Struct{
				"envoy.filters.http.ext_proc": {Fields: map[string]*structpb.Value{
					"filter_state['dev.ate.actor.uid']":      structpb.NewStringValue(uid),
					"filter_state['dev.ate.actor.identity']": structpb.NewStringValue(identity),
				}},
			},
			Request: &extpb.ProcessingRequest_RequestHeaders{RequestHeaders: &extpb.HttpHeaders{
				Headers:     &extpb.HeaderMap{Headers: hdrs},
				EndOfStream: endOfStream,
			}},
		}
	}
	upload := func(data string) *extpb.ProcessingRequest {
		return &extpb.ProcessingRequest{Request: &extpb.ProcessingRequest_RequestBody{
			RequestBody: &extpb.HttpBody{Body: []byte(data), EndOfStream: true},
		}}
	}
	respChunk := func(data string) *extpb.ProcessingRequest {
		return &extpb.ProcessingRequest{Request: &extpb.ProcessingRequest_ResponseBody{
			ResponseBody: &extpb.HttpBody{Body: []byte(data), EndOfStream: true},
		}}
	}

	ack := &extpb.ProcessingResponse{Response: &extpb.ProcessingResponse_RequestHeaders{RequestHeaders: &extpb.HeadersResponse{}}}
	inspect := &extpb.ProcessingResponse{
		Response: ack.Response,
		ModeOverride: &extpb.ProcessingMode{
			RequestBodyMode:  extpb.ProcessingMode_BUFFERED,
			ResponseBodyMode: extpb.ProcessingMode_STREAMED,
		},
	}
	deny := &extpb.ProcessingResponse{Response: &extpb.ProcessingResponse_ImmediateResponse{ImmediateResponse: &extpb.ImmediateResponse{
		Status: &extpb.HttpStatus{Code: extpb.HttpStatus_FORBIDDEN},
	}}}
	allowBody := &extpb.ProcessingResponse{Response: &extpb.ProcessingResponse_RequestBody{RequestBody: &extpb.BodyResponse{}}}
	releaseBody := &extpb.ProcessingResponse{Response: &extpb.ProcessingResponse_ResponseBody{ResponseBody: &extpb.BodyResponse{}}}

	for _, tc := range []struct {
		name         string
		expectHeader string
		in           []*extpb.ProcessingRequest
		wantReplies  []*extpb.ProcessingResponse
		wantObs      recordedObservation
	}{
		{
			name:         "allow GET with expected header match",
			expectHeader: "X-Actor-Token:" + placeholder,
			in: []*extpb.ProcessingRequest{
				makeHeaders("GET", "/echoheaders?token="+secretSentinel, actorUID, actorIdentity, true,
					&extpb.HeaderValue{Key: "x-actor-token", RawValue: []byte(placeholder)}),
			},
			wantReplies: []*extpb.ProcessingResponse{ack},
			wantObs: recordedObservation{
				Method:                "GET",
				Authority:             "echo.ns.svc",
				Path:                  "/echoheaders",
				ActorUID:              actorUID,
				ActorIdentity:         actorIdentity,
				Outcome:               "allow",
				ExpectedHeaderMatched: true,
			},
		},
		{
			name:         "allow GET with expected header mismatch",
			expectHeader: "X-Actor-Token:" + placeholder,
			in: []*extpb.ProcessingRequest{
				makeHeaders("GET", "/echoheaders", actorUID, actorIdentity, true,
					&extpb.HeaderValue{Key: "x-actor-token", RawValue: []byte("Bearer minted-jwt")}),
			},
			wantReplies: []*extpb.ProcessingResponse{ack},
			wantObs: recordedObservation{
				Method:                "GET",
				Authority:             "echo.ns.svc",
				Path:                  "/echoheaders",
				ActorUID:              actorUID,
				ActorIdentity:         actorIdentity,
				Outcome:               "allow",
				ExpectedHeaderMatched: false,
			},
		},
		{
			name:         "repeated expected header fails closed",
			expectHeader: "X-Actor-Token:" + placeholder,
			in: []*extpb.ProcessingRequest{
				makeHeaders("GET", "/echoheaders", actorUID, actorIdentity, true,
					&extpb.HeaderValue{Key: "x-actor-token", RawValue: []byte(placeholder)},
					&extpb.HeaderValue{Key: "x-actor-token", RawValue: []byte(placeholder)}),
			},
			wantReplies: []*extpb.ProcessingResponse{ack},
			wantObs: recordedObservation{
				Method:                "GET",
				Authority:             "echo.ns.svc",
				Path:                  "/echoheaders",
				ActorUID:              actorUID,
				ActorIdentity:         actorIdentity,
				Outcome:               "allow",
				ExpectedHeaderMatched: false,
			},
		},
		{
			name: "deny /deny path",
			in: []*extpb.ProcessingRequest{
				makeHeaders("GET", "/deny?x="+secretSentinel, actorUID, actorIdentity, true),
			},
			wantReplies: []*extpb.ProcessingResponse{deny},
			wantObs: recordedObservation{
				Method:        "GET",
				Authority:     "echo.ns.svc",
				Path:          "/deny",
				ActorUID:      actorUID,
				ActorIdentity: actorIdentity,
				Outcome:       "deny",
			},
		},
		{
			name: "deny missing actor identity",
			in: []*extpb.ProcessingRequest{
				makeHeaders("GET", "/echoheaders", actorUID, "", true),
			},
			wantReplies: []*extpb.ProcessingResponse{deny},
			wantObs: recordedObservation{
				Method:    "GET",
				Authority: "echo.ns.svc",
				Path:      "/echoheaders",
				ActorUID:  actorUID,
				Outcome:   "deny",
			},
		},
		{
			name: "POST /mcp allow read_note",
			in: []*extpb.ProcessingRequest{
				makeHeaders("POST", "/mcp", actorUID, actorIdentity, false),
				upload(readCall),
				respChunk("ok"),
			},
			wantReplies: []*extpb.ProcessingResponse{inspect, allowBody, releaseBody},
			wantObs: recordedObservation{
				Method:        "POST",
				Authority:     "echo.ns.svc",
				Path:          "/mcp",
				ActorUID:      actorUID,
				ActorIdentity: actorIdentity,
				Outcome:       "allow",
			},
		},
		{
			name: "POST /mcp deny delete_note",
			in: []*extpb.ProcessingRequest{
				makeHeaders("POST", "/mcp", actorUID, actorIdentity, false),
				upload(deleteCall),
			},
			wantReplies: []*extpb.ProcessingResponse{inspect, deny},
			wantObs: recordedObservation{
				Method:        "POST",
				Authority:     "echo.ns.svc",
				Path:          "/mcp",
				ActorUID:      actorUID,
				ActorIdentity: actorIdentity,
				Outcome:       "deny",
			},
		},
		{
			name: "POST /fetch allow read_note",
			in: []*extpb.ProcessingRequest{
				makeHeaders("POST", "/fetch", actorUID, actorIdentity, false),
				upload(readCall),
				respChunk(""),
			},
			wantReplies: []*extpb.ProcessingResponse{inspect, allowBody, releaseBody},
			wantObs: recordedObservation{
				Method:        "POST",
				Authority:     "echo.ns.svc",
				Path:          "/fetch",
				ActorUID:      actorUID,
				ActorIdentity: actorIdentity,
				Outcome:       "allow",
			},
		},
		{
			name: "POST /fetch deny delete_note",
			in: []*extpb.ProcessingRequest{
				makeHeaders("POST", "/fetch", actorUID, actorIdentity, false),
				upload(deleteCall),
			},
			wantReplies: []*extpb.ProcessingResponse{inspect, deny},
			wantObs: recordedObservation{
				Method:        "POST",
				Authority:     "echo.ns.svc",
				Path:          "/fetch",
				ActorUID:      actorUID,
				ActorIdentity: actorIdentity,
				Outcome:       "deny",
			},
		},
		{
			name: "POST /mcp empty body denied",
			in: []*extpb.ProcessingRequest{
				makeHeaders("POST", "/mcp", actorUID, actorIdentity, true),
			},
			wantReplies: []*extpb.ProcessingResponse{deny},
			wantObs: recordedObservation{
				Method:        "POST",
				Authority:     "echo.ns.svc",
				Path:          "/mcp",
				ActorUID:      actorUID,
				ActorIdentity: actorIdentity,
				Outcome:       "deny",
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			key, val, err := parseExpectHeader(tc.expectHeader)
			if err != nil {
				t.Fatalf("parseExpectHeader: %v", err)
			}
			obs := newObservationStore(maxObservations)
			var logBuf strings.Builder
			s, err := newProcessorServer(serverConfig{
				profile:           "e2e-guard",
				log:               slog.New(slog.NewTextHandler(&logBuf, nil)),
				observations:      obs,
				expectHeaderKey:   key,
				expectHeaderValue: val,
			})
			if err != nil {
				t.Fatalf("newProcessorServer: %v", err)
			}
			got := runBufconnExchange(t, s, envoyMethod, tc.in)
			if len(got) != len(tc.wantReplies) {
				t.Fatalf("replies = %v, want %v", got, tc.wantReplies)
			}
			for i := range got {
				if !proto.Equal(got[i], tc.wantReplies[i]) {
					t.Errorf("reply %d = %v, want %v", i, got[i], tc.wantReplies[i])
				}
			}

			rec := httptest.NewRecorder()
			newHTTPHandler(obs).ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/observations", nil))
			if rec.Code != http.StatusOK {
				t.Fatalf("GET /observations status = %d, want 200", rec.Code)
			}
			rawJSON := rec.Body.String()
			if strings.Contains(rawJSON, secretSentinel) || strings.Contains(rawJSON, placeholder) || strings.Contains(rawJSON, "read_note") || strings.Contains(rawJSON, "delete_note") {
				t.Errorf("/observations leaked sensitive value: %s", rawJSON)
			}
			if strings.Contains(logBuf.String(), secretSentinel) || strings.Contains(logBuf.String(), placeholder) {
				t.Errorf("logs leaked sensitive value: %s", logBuf.String())
			}
			var decoded []recordedObservation
			if err := json.Unmarshal(rec.Body.Bytes(), &decoded); err != nil {
				t.Fatalf("unmarshal /observations: %v", err)
			}
			wantObs := tc.wantObs
			wantObs.Seq = 1
			if len(decoded) != 1 || decoded[0] != wantObs {
				t.Errorf("/observations = %+v, want [%+v]", decoded, wantObs)
			}
		})
	}
}

func TestHTTPHandlerAndBoundedStore(t *testing.T) {
	obs := newObservationStore(3)
	h := newHTTPHandler(obs)

	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/healthz", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /healthz status = %d, want 200", rec.Code)
	}

	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/observations", nil))
	if strings.TrimSpace(rec.Body.String()) != "[]" {
		t.Fatalf("empty /observations = %q, want []", rec.Body.String())
	}

	for _, path := range []string{"/1", "/2", "/3", "/4"} {
		obs.add(recordedObservation{Path: path, Outcome: "allow"})
	}
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/observations", nil))
	var got []recordedObservation
	if err := json.Unmarshal(rec.Body.Bytes(), &got); err != nil {
		t.Fatalf("unmarshal /observations: %v", err)
	}
	if len(got) != 3 ||
		got[0].Seq != 2 || got[0].Path != "/2" ||
		got[1].Seq != 3 || got[1].Path != "/3" ||
		got[2].Seq != 4 || got[2].Path != "/4" {
		t.Fatalf("bounded /observations = %+v, want seq 2..4 for paths /2, /3, /4", got)
	}
}

func TestParseExpectHeader(t *testing.T) {
	key, val, err := parseExpectHeader("X-Actor-Token:Bearer a:b")
	if err != nil || key != "x-actor-token" || val != "Bearer a:b" {
		t.Fatalf("parseExpectHeader valid = (%q, %q, %v)", key, val, err)
	}
	for _, bad := range []string{"no-colon", ":empty-name", "bad header:val"} {
		if _, _, err := parseExpectHeader(bad); err == nil {
			t.Errorf("parseExpectHeader(%q) succeeded, want error", bad)
		}
	}
}

func TestMTLSAndSPIFFEVerification(t *testing.T) {
	const (
		allowedSPIFFE = "spiffe://cluster.local/ns/ate-system/sa/atenet-egress"
		wrongSPIFFE   = "spiffe://cluster.local/ns/other/sa/intruder"
	)

	trustedCA := newTestCA(t)
	untrustedCA := newTestCA(t)

	dir := t.TempDir()
	clientCAFile := filepath.Join(dir, "client-ca.pem")
	if err := os.WriteFile(clientCAFile, trustedCA.certPEM, 0o600); err != nil {
		t.Fatal(err)
	}

	serverCert, serverKey := trustedCA.issueServerCert(t, net.ParseIP("127.0.0.1"))
	bundlePath := filepath.Join(dir, "credential-bundle.pem")
	if err := os.WriteFile(bundlePath, append(append([]byte(nil), serverKey...), serverCert...), 0o600); err != nil {
		t.Fatal(err)
	}
	certPath := filepath.Join(dir, "server.crt")
	keyPath := filepath.Join(dir, "server.key")
	if err := os.WriteFile(certPath, serverCert, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(keyPath, serverKey, 0o600); err != nil {
		t.Fatal(err)
	}

	serverRootPool := x509.NewCertPool()
	if !serverRootPool.AppendCertsFromPEM(trustedCA.certPEM) {
		t.Fatal("failed to parse test CA")
	}

	allowedClient := trustedCA.issueClientCert(t, allowedSPIFFE)
	wrongIDClient := trustedCA.issueClientCert(t, wrongSPIFFE)
	untrustedClient := untrustedCA.issueClientCert(t, allowedSPIFFE)

	for _, mode := range []struct {
		name     string
		certFile string
		keyFile  string
	}{
		{"podCertificate bundle", bundlePath, bundlePath},
		{"separate cert and key", certPath, keyPath},
	} {
		t.Run(mode.name, func(t *testing.T) {
			tlsCfg, err := buildServerTLSConfig(mode.certFile, mode.keyFile, clientCAFile, allowedSPIFFE)
			if err != nil {
				t.Fatalf("buildServerTLSConfig: %v", err)
			}
			s, err := newProcessorServer(serverConfig{
				profile:  "e2e-guard",
				log:      slog.New(slog.NewTextHandler(io.Discard, nil)),
				grpcOpts: []grpc.ServerOption{grpc.Creds(credentials.NewTLS(tlsCfg))},
			})
			if err != nil {
				t.Fatalf("newProcessorServer: %v", err)
			}
			ln, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}
			done := make(chan error, 1)
			go func() { done <- s.Serve(ln) }()
			t.Cleanup(func() {
				s.Stop()
				if err := <-done; err != nil {
					t.Errorf("Serve: %v", err)
				}
			})

			checkDial := func(t *testing.T, clientCert *tls.Certificate, wantOK bool) {
				t.Helper()
				cfg := &tls.Config{
					MinVersion: tls.VersionTLS13,
					RootCAs:    serverRootPool,
					ServerName: "127.0.0.1",
				}
				if clientCert != nil {
					cfg.Certificates = []tls.Certificate{*clientCert}
				}
				conn, err := grpc.NewClient(ln.Addr().String(), grpc.WithTransportCredentials(credentials.NewTLS(cfg)))
				if err != nil {
					t.Fatalf("NewClient: %v", err)
				}
				defer conn.Close()

				ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
				defer cancel()
				resp, err := healthpb.NewHealthClient(conn).Check(ctx, &healthpb.HealthCheckRequest{})
				if wantOK {
					if err != nil || resp.GetStatus() != healthpb.HealthCheckResponse_SERVING {
						t.Fatalf("Health.Check = (%v, %v), want SERVING", resp, err)
					}
					return
				}
				if err == nil {
					t.Fatal("Health.Check succeeded, want TLS rejection")
				}
				if status.Code(err) != codes.Unavailable {
					t.Errorf("Health.Check error = %v, want Unavailable on TLS handshake rejection", err)
				}
			}

			t.Run("allowed SPIFFE ID accepted", func(t *testing.T) {
				checkDial(t, &allowedClient, true)
			})
			t.Run("wrong SPIFFE ID rejected", func(t *testing.T) {
				checkDial(t, &wrongIDClient, false)
			})
			t.Run("untrusted CA client rejected", func(t *testing.T) {
				checkDial(t, &untrustedClient, false)
			})
			t.Run("missing client certificate rejected", func(t *testing.T) {
				checkDial(t, nil, false)
			})
		})
	}

	t.Run("invalid TLS flag combinations fail closed", func(t *testing.T) {
		for _, tc := range []struct {
			name, cert, key, ca, spiffe string
		}{
			{"cert without key", certPath, "", "", ""},
			{"key without cert", "", keyPath, "", ""},
			{"client-ca without cert", "", "", clientCAFile, ""},
			{"allowed-spiffe-id without client-ca", certPath, keyPath, "", allowedSPIFFE},
			{"malformed SPIFFE ID", certPath, keyPath, clientCAFile, "not-a-spiffe-id"},
		} {
			t.Run(tc.name, func(t *testing.T) {
				if _, err := buildServerTLSConfig(tc.cert, tc.key, tc.ca, tc.spiffe); err == nil {
					t.Errorf("buildServerTLSConfig(%s) succeeded, want error", tc.name)
				}
			})
		}
	})
}

func TestRunServeFlags(t *testing.T) {
	for _, tc := range []struct {
		name string
		args []string
	}{
		{"missing listen", []string{"--profile=e2e-guard"}},
		{"serve missing listen", []string{"serve", "--profile=e2e-guard"}},
		{"unknown profile", []string{"--listen=127.0.0.1:0", "--profile=bogus"}},
		{"unexpected positional arg", []string{"--listen=127.0.0.1:0", "extra"}},
		{"invalid expect-header", []string{"--listen=127.0.0.1:0", "--expect-header=bad"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if err := runServe(t.Context(), tc.args); err == nil {
				t.Errorf("runServe(%v) succeeded, want error", tc.args)
			}
		})
	}
}

func runBufconnExchange(t *testing.T, s *grpc.Server, method string, in []*extpb.ProcessingRequest) []*extpb.ProcessingResponse {
	t.Helper()
	listener := bufconn.Listen(128 << 10)
	done := make(chan error, 1)
	go func() { done <- s.Serve(listener) }()
	t.Cleanup(func() {
		s.Stop()
		if err := <-done; err != nil {
			t.Errorf("Serve: %v", err)
		}
	})
	conn, err := grpc.NewClient("passthrough:///local", grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return listener.DialContext(ctx) }))
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	t.Cleanup(func() { conn.Close() })
	stream, err := conn.NewStream(t.Context(), &grpc.StreamDesc{ServerStreams: true, ClientStreams: true}, method)
	if err != nil {
		t.Fatalf("NewStream: %v", err)
	}
	for i, req := range in {
		if err := stream.SendMsg(req); err != nil {
			t.Fatalf("SendMsg(%d): %v", i, err)
		}
	}
	if err := stream.CloseSend(); err != nil {
		t.Fatalf("CloseSend: %v", err)
	}
	var replies []*extpb.ProcessingResponse
	for {
		resp := &extpb.ProcessingResponse{}
		err := stream.RecvMsg(resp)
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatalf("RecvMsg: %v", err)
		}
		replies = append(replies, resp)
	}
	return replies
}

type testCA struct {
	cert    *x509.Certificate
	key     *ecdsa.PrivateKey
	certPEM []byte
}

func newTestCA(t *testing.T) *testCA {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "test-ca"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageCRLSign,
		BasicConstraintsValid: true,
		IsCA:                  true,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	cert, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	return &testCA{
		cert:    cert,
		key:     key,
		certPEM: pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}),
	}
}

func (c *testCA) issueServerCert(t *testing.T, ip net.IP) (certPEM, keyPEM []byte) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(2),
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		IPAddresses:  []net.IP{ip},
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, c.cert, &key.PublicKey, c.key)
	if err != nil {
		t.Fatal(err)
	}
	keyDER, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}
	return pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}),
		pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: keyDER})
}

func (c *testCA) issueClientCert(t *testing.T, spiffeURI string) tls.Certificate {
	t.Helper()
	u, err := url.Parse(spiffeURI)
	if err != nil {
		t.Fatal(err)
	}
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(3),
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth},
		URIs:         []*url.URL{u},
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, c.cert, &key.PublicKey, c.key)
	if err != nil {
		t.Fatal(err)
	}
	certPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
	keyDER, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}
	keyPEM := pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: keyDER})
	pair, err := tls.X509KeyPair(certPEM, keyPEM)
	if err != nil {
		t.Fatal(err)
	}
	return pair
}

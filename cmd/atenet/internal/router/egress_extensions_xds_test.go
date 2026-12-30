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

package router

import (
	"context"
	"errors"
	"net"
	"slices"
	"sync"
	"testing"
	"time"

	clusterv3 "github.com/envoyproxy/go-control-plane/envoy/config/cluster/v3"
	corev3 "github.com/envoyproxy/go-control-plane/envoy/config/core/v3"
	extprocv3filter "github.com/envoyproxy/go-control-plane/envoy/extensions/filters/http/ext_proc/v3"
	headermutationv3 "github.com/envoyproxy/go-control-plane/envoy/extensions/filters/http/header_mutation/v3"
	tlsv3 "github.com/envoyproxy/go-control-plane/envoy/extensions/transport_sockets/tls/v3"
	httpv3 "github.com/envoyproxy/go-control-plane/envoy/extensions/upstreams/http/v3"
	clustergrpc "github.com/envoyproxy/go-control-plane/envoy/service/cluster/v3"
	discoverygrpc "github.com/envoyproxy/go-control-plane/envoy/service/discovery/v3"
	extensiongrpc "github.com/envoyproxy/go-control-plane/envoy/service/extension/v3"
	cachev3 "github.com/envoyproxy/go-control-plane/pkg/cache/v3"
	resourcev3 "github.com/envoyproxy/go-control-plane/pkg/resource/v3"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"go.ate.dev/substrate/api/ateapi/v1"
	"go.ate.dev/substrate/cmd/atenet/internal/router/extproc"
)

type fakeEgressExtensionClient struct {
	ateapi.ControlClient
	list func(ctx context.Context, req *ateapi.ListEgressExtensionsRequest) (*ateapi.ListEgressExtensionsResponse, error)
}

func (f *fakeEgressExtensionClient) ListEgressExtensions(ctx context.Context, req *ateapi.ListEgressExtensionsRequest, _ ...grpc.CallOption) (*ateapi.ListEgressExtensionsResponse, error) {
	return f.list(ctx, req)
}

func makeEnforceExtension(name, ns, svc string, port, timeoutMs int32, reqBody ateapi.RequestBodyMode, respBody ateapi.ResponseBodyMode) *ateapi.EgressExtension {
	return &ateapi.EgressExtension{
		Metadata: &ateapi.ResourceMetadata{Name: name},
		Service: &ateapi.EgressExtensionService{
			Namespace: ns,
			Name:      svc,
			Port:      port,
		},
		Enforce: &ateapi.EgressExtensionEnforce{
			MessageTimeoutMillis: timeoutMs,
			RequestBody:          reqBody,
			ResponseBody:         respBody,
		},
	}
}

func makeObserveExtension(name, ns, svc string, port int32, respBody ateapi.ResponseBodyMode) *ateapi.EgressExtension {
	return &ateapi.EgressExtension{
		Metadata: &ateapi.ResourceMetadata{Name: name},
		Service: &ateapi.EgressExtensionService{
			Namespace: ns,
			Name:      svc,
			Port:      port,
		},
		Observe: &ateapi.EgressExtensionObserve{
			ResponseBody: respBody,
		},
	}
}

func getEgressSnapshot(t *testing.T, srv *EgressExtensionXDSServer) *cachev3.Snapshot {
	t.Helper()
	raw, err := srv.snapshot.GetSnapshot(EgressXDSNodeID)
	if err != nil {
		t.Fatalf("GetSnapshot(%q): %v", EgressXDSNodeID, err)
	}
	snap, ok := raw.(*cachev3.Snapshot)
	if !ok {
		t.Fatalf("snapshot type = %T, want *cachev3.Snapshot", raw)
	}
	if err := snap.Consistent(); err != nil {
		t.Fatalf("snapshot.Consistent(): %v", err)
	}
	return snap
}

func getSlotTypedConfig(t *testing.T, snap *cachev3.Snapshot, slot string) *corev3.TypedExtensionConfig {
	t.Helper()
	extCfgs := snap.GetResources(resourcev3.ExtensionConfigType)
	raw, ok := extCfgs[slot]
	if !ok {
		t.Fatalf("ECDS slot %q missing from snapshot (got keys %v)", slot, mapKeys(extCfgs))
	}
	cfg, ok := raw.(*corev3.TypedExtensionConfig)
	if !ok {
		t.Fatalf("ECDS slot %q has type %T, want *corev3.TypedExtensionConfig", slot, raw)
	}
	if cfg.GetName() != slot {
		t.Errorf("ECDS slot Name = %q, want %q", cfg.GetName(), slot)
	}
	return cfg
}

func assertInactiveSlot(t *testing.T, snap *cachev3.Snapshot, slot string) {
	t.Helper()
	cfg := getSlotTypedConfig(t, snap, slot)
	hm := &headermutationv3.HeaderMutation{}
	if err := cfg.GetTypedConfig().UnmarshalTo(hm); err != nil {
		t.Fatalf("slot %q TypedConfig is not HeaderMutation (type_url=%q): %v", slot, cfg.GetTypedConfig().GetTypeUrl(), err)
	}
	if !proto.Equal(hm, &headermutationv3.HeaderMutation{}) {
		t.Errorf("slot %q HeaderMutation = %v, want empty", slot, hm)
	}
}

func unmarshalExtProcSlot(t *testing.T, snap *cachev3.Snapshot, slot string) *extprocv3filter.ExternalProcessor {
	t.Helper()
	cfg := getSlotTypedConfig(t, snap, slot)
	ep := &extprocv3filter.ExternalProcessor{}
	if err := cfg.GetTypedConfig().UnmarshalTo(ep); err != nil {
		t.Fatalf("slot %q TypedConfig is not ExternalProcessor (type_url=%q): %v", slot, cfg.GetTypedConfig().GetTypeUrl(), err)
	}
	if err := ep.Validate(); err != nil {
		t.Errorf("slot %q ExternalProcessor.Validate(): %v", slot, err)
	}
	return ep
}

func assertCommonExtensionFilterPolicy(t *testing.T, ep *extprocv3filter.ExternalProcessor, wantStatPrefix, wantCluster string) {
	t.Helper()
	if got := ep.GetStatPrefix(); got != wantStatPrefix {
		t.Errorf("StatPrefix = %q, want %q", got, wantStatPrefix)
	}
	if got := ep.GetGrpcService().GetEnvoyGrpc().GetClusterName(); got != wantCluster {
		t.Errorf("GrpcService.EnvoyGrpc.ClusterName = %q, want %q", got, wantCluster)
	}
	if got := ep.GetGrpcService().GetTimeout(); got != nil {
		t.Errorf("GrpcService.Timeout = %v, want nil (stream timeout must not be set)", got)
	}
	wantAttrs := []string{extproc.ActorIdentityFilterStateAttribute, extproc.ActorUIDFilterStateAttribute}
	if !slices.Equal(ep.GetRequestAttributes(), wantAttrs) {
		t.Errorf("RequestAttributes = %v, want %v", ep.GetRequestAttributes(), wantAttrs)
	}
	if got := ep.GetRouteCacheAction(); got != extprocv3filter.ExternalProcessor_RETAIN {
		t.Errorf("RouteCacheAction = %v, want RETAIN", got)
	}
	if !ep.GetMutationRules().GetDisallowAll().GetValue() {
		t.Error("MutationRules.DisallowAll = false, want true")
	}
	if !ep.GetMutationRules().GetDisallowIsError().GetValue() {
		t.Error("MutationRules.DisallowIsError = false, want true")
	}
	patterns := ep.GetForwardRules().GetDisallowedHeaders().GetPatterns()
	if len(patterns) != 2 {
		t.Fatalf("ForwardRules.DisallowedHeaders patterns len = %d, want 2", len(patterns))
	}
	wantDisallowed := []string{"cookie", "proxy-authorization"}
	for i, want := range wantDisallowed {
		if got := patterns[i].GetExact(); got != want {
			t.Errorf("DisallowedHeaders[%d].Exact = %q, want %q", i, got, want)
		}
		if !patterns[i].GetIgnoreCase() {
			t.Errorf("DisallowedHeaders[%d].IgnoreCase = false, want true", i)
		}
	}
}

func mapKeys[V any](m map[string]V) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	return keys
}

// envoyModeOverrideAllowed mirrors Envoy's effectiveModeOverride and
// AllowedOverrideModesSet::processingModeToInt matching so tests prove real
// Envoy accepts granted overrides and rejects ungranted ones.
func envoyModeOverrideAllowed(ep *extprocv3filter.ExternalProcessor, override *extprocv3filter.ProcessingMode) bool {
	if !ep.GetAllowModeOverride() {
		return false
	}
	effective := proto.CloneOf(ep.GetProcessingMode())
	if override.GetRequestHeaderMode() != extprocv3filter.ProcessingMode_DEFAULT {
		effective.RequestHeaderMode = override.GetRequestHeaderMode()
	}
	if override.GetResponseHeaderMode() != extprocv3filter.ProcessingMode_DEFAULT {
		effective.ResponseHeaderMode = override.GetResponseHeaderMode()
	}
	if override.GetRequestTrailerMode() != extprocv3filter.ProcessingMode_DEFAULT {
		effective.RequestTrailerMode = override.GetRequestTrailerMode()
	}
	if override.GetResponseTrailerMode() != extprocv3filter.ProcessingMode_DEFAULT {
		effective.ResponseTrailerMode = override.GetResponseTrailerMode()
	}
	effective.RequestBodyMode = override.GetRequestBodyMode()
	effective.ResponseBodyMode = override.GetResponseBodyMode()

	allowed := ep.GetAllowedOverrideModes()
	if len(allowed) == 0 {
		return true
	}
	for _, candidate := range allowed {
		if candidate.GetResponseHeaderMode() == effective.GetResponseHeaderMode() &&
			candidate.GetRequestBodyMode() == effective.GetRequestBodyMode() &&
			candidate.GetResponseBodyMode() == effective.GetResponseBodyMode() &&
			candidate.GetRequestTrailerMode() == effective.GetRequestTrailerMode() &&
			candidate.GetResponseTrailerMode() == effective.GetResponseTrailerMode() {
			return true
		}
	}
	return false
}

func TestEgressExtensionXDSServer_EmptySnapshot(t *testing.T) {
	srv := NewEgressExtensionXDSServer(nil)
	changed, err := srv.UpdateExtensions(context.Background(), nil)
	if err != nil {
		t.Fatalf("UpdateExtensions(nil): %v", err)
	}
	if !changed {
		t.Fatal("initial UpdateExtensions(nil) changed = false, want true")
	}

	snap := getEgressSnapshot(t, srv)
	if got := len(snap.GetResources(resourcev3.ClusterType)); got != 0 {
		t.Errorf("clusters count = %d, want 0", got)
	}
	assertInactiveSlot(t, snap, EgressExtensionEnforceSlot)
	assertInactiveSlot(t, snap, EgressExtensionObserveSlot)

	ver1 := snap.GetVersion(resourcev3.ExtensionConfigType)
	changed, err = srv.UpdateExtensions(context.Background(), []*ateapi.EgressExtension{})
	if err != nil {
		t.Fatalf("second UpdateExtensions(empty): %v", err)
	}
	if changed {
		t.Error("second UpdateExtensions(empty) changed = true, want false")
	}
	if got := getEgressSnapshot(t, srv).GetVersion(resourcev3.ExtensionConfigType); got != ver1 {
		t.Errorf("snapshot version changed from %q to %q on unchanged empty poll", ver1, got)
	}
}

func TestEgressExtensionXDSServer_EnforceOnlyBodyGrantCombos(t *testing.T) {
	cases := []struct {
		name              string
		reqBody           ateapi.RequestBodyMode
		respBody          ateapi.ResponseBodyMode
		wantAllowOverride bool
		wantModes         []*extprocv3filter.ProcessingMode
		wantReqAllowed    bool
		wantRespAllowed   bool
		wantBothAllowed   bool
	}{
		{
			name:              "headers only",
			reqBody:           ateapi.RequestBodyMode_REQUEST_BODY_MODE_UNSPECIFIED,
			respBody:          ateapi.ResponseBodyMode_RESPONSE_BODY_MODE_UNSPECIFIED,
			wantAllowOverride: false,
		},
		{
			name:              "buffered request body only",
			reqBody:           ateapi.RequestBodyMode_REQUEST_BODY_MODE_BUFFERED,
			respBody:          ateapi.ResponseBodyMode_RESPONSE_BODY_MODE_UNSPECIFIED,
			wantAllowOverride: true,
			wantModes: []*extprocv3filter.ProcessingMode{
				{
					ResponseHeaderMode:  extprocv3filter.ProcessingMode_SKIP,
					RequestBodyMode:     extprocv3filter.ProcessingMode_BUFFERED,
					ResponseBodyMode:    extprocv3filter.ProcessingMode_NONE,
					RequestTrailerMode:  extprocv3filter.ProcessingMode_SKIP,
					ResponseTrailerMode: extprocv3filter.ProcessingMode_SKIP,
				},
			},
			wantReqAllowed: true,
		},
		{
			name:              "streamed response body only",
			reqBody:           ateapi.RequestBodyMode_REQUEST_BODY_MODE_UNSPECIFIED,
			respBody:          ateapi.ResponseBodyMode_RESPONSE_BODY_MODE_STREAMED,
			wantAllowOverride: true,
			wantModes: []*extprocv3filter.ProcessingMode{
				{
					ResponseHeaderMode:  extprocv3filter.ProcessingMode_SKIP,
					RequestBodyMode:     extprocv3filter.ProcessingMode_NONE,
					ResponseBodyMode:    extprocv3filter.ProcessingMode_STREAMED,
					RequestTrailerMode:  extprocv3filter.ProcessingMode_SKIP,
					ResponseTrailerMode: extprocv3filter.ProcessingMode_SKIP,
				},
			},
			wantRespAllowed: true,
		},
		{
			name:              "buffered request and streamed response",
			reqBody:           ateapi.RequestBodyMode_REQUEST_BODY_MODE_BUFFERED,
			respBody:          ateapi.ResponseBodyMode_RESPONSE_BODY_MODE_STREAMED,
			wantAllowOverride: true,
			wantModes: []*extprocv3filter.ProcessingMode{
				{
					ResponseHeaderMode:  extprocv3filter.ProcessingMode_SKIP,
					RequestBodyMode:     extprocv3filter.ProcessingMode_BUFFERED,
					ResponseBodyMode:    extprocv3filter.ProcessingMode_NONE,
					RequestTrailerMode:  extprocv3filter.ProcessingMode_SKIP,
					ResponseTrailerMode: extprocv3filter.ProcessingMode_SKIP,
				},
				{
					ResponseHeaderMode:  extprocv3filter.ProcessingMode_SKIP,
					RequestBodyMode:     extprocv3filter.ProcessingMode_NONE,
					ResponseBodyMode:    extprocv3filter.ProcessingMode_STREAMED,
					RequestTrailerMode:  extprocv3filter.ProcessingMode_SKIP,
					ResponseTrailerMode: extprocv3filter.ProcessingMode_SKIP,
				},
				{
					ResponseHeaderMode:  extprocv3filter.ProcessingMode_SKIP,
					RequestBodyMode:     extprocv3filter.ProcessingMode_BUFFERED,
					ResponseBodyMode:    extprocv3filter.ProcessingMode_STREAMED,
					RequestTrailerMode:  extprocv3filter.ProcessingMode_SKIP,
					ResponseTrailerMode: extprocv3filter.ProcessingMode_SKIP,
				},
			},
			wantReqAllowed:  true,
			wantRespAllowed: true,
			wantBothAllowed: true,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			srv := NewEgressExtensionXDSServer(nil)
			ext := makeEnforceExtension("tool-guard", "extensions", "guard-svc", 8443, 2500, tc.reqBody, tc.respBody)
			changed, err := srv.UpdateExtensions(context.Background(), []*ateapi.EgressExtension{ext})
			if err != nil {
				t.Fatalf("UpdateExtensions: %v", err)
			}
			if !changed {
				t.Fatal("changed = false, want true")
			}

			snap := getEgressSnapshot(t, srv)
			clusters := snap.GetResources(resourcev3.ClusterType)
			if len(clusters) != 1 {
				t.Fatalf("clusters count = %d, want 1", len(clusters))
			}
			cluster := clusters["egress_ext_tool-guard"].(*clusterv3.Cluster)
			if err := cluster.Validate(); err != nil {
				t.Errorf("cluster.Validate(): %v", err)
			}
			assertDefaultClusterConfig(t, cluster, "egress_ext_tool-guard", "guard-svc.extensions.svc.cluster.local", 8443, "guard-svc.extensions.svc")

			ep := unmarshalExtProcSlot(t, snap, EgressExtensionEnforceSlot)
			assertCommonExtensionFilterPolicy(t, ep, EgressExtensionEnforceSlot, "egress_ext_tool-guard")
			if ep.GetFailureModeAllow() {
				t.Error("FailureModeAllow = true, want false")
			}
			if ep.GetObservabilityMode() {
				t.Error("ObservabilityMode = true, want false")
			}
			if got, want := ep.GetMessageTimeout().AsDuration(), 2500*time.Millisecond; got != want {
				t.Errorf("MessageTimeout = %v, want %v", got, want)
			}
			wantPM := &extprocv3filter.ProcessingMode{
				RequestHeaderMode:   extprocv3filter.ProcessingMode_SEND,
				ResponseHeaderMode:  extprocv3filter.ProcessingMode_SKIP,
				RequestBodyMode:     extprocv3filter.ProcessingMode_NONE,
				ResponseBodyMode:    extprocv3filter.ProcessingMode_NONE,
				RequestTrailerMode:  extprocv3filter.ProcessingMode_SKIP,
				ResponseTrailerMode: extprocv3filter.ProcessingMode_SKIP,
			}
			if !proto.Equal(ep.GetProcessingMode(), wantPM) {
				t.Errorf("ProcessingMode = %v, want %v", ep.GetProcessingMode(), wantPM)
			}
			if got := ep.GetAllowModeOverride(); got != tc.wantAllowOverride {
				t.Errorf("AllowModeOverride = %v, want %v", got, tc.wantAllowOverride)
			}
			if got, want := len(ep.GetAllowedOverrideModes()), len(tc.wantModes); got != want {
				t.Fatalf("AllowedOverrideModes len = %d, want %d (%v)", got, want, ep.GetAllowedOverrideModes())
			}
			for i, wantMode := range tc.wantModes {
				gotMode := ep.GetAllowedOverrideModes()[i]
				if gotMode.GetResponseHeaderMode() != extprocv3filter.ProcessingMode_SKIP {
					t.Errorf("AllowedOverrideModes[%d].ResponseHeaderMode = %v, want SKIP", i, gotMode.GetResponseHeaderMode())
				}
				if !proto.Equal(gotMode, wantMode) {
					t.Errorf("AllowedOverrideModes[%d] = %v, want %v", i, gotMode, wantMode)
				}
			}

			// Verify Envoy effectiveModeOverride matching for realistic extension replies.
			if got := envoyModeOverrideAllowed(ep, &extprocv3filter.ProcessingMode{
				RequestBodyMode: extprocv3filter.ProcessingMode_BUFFERED,
			}); got != tc.wantReqAllowed {
				t.Errorf("envoyModeOverrideAllowed(req=BUFFERED) = %v, want %v", got, tc.wantReqAllowed)
			}
			if got := envoyModeOverrideAllowed(ep, &extprocv3filter.ProcessingMode{
				ResponseBodyMode: extprocv3filter.ProcessingMode_STREAMED,
			}); got != tc.wantRespAllowed {
				t.Errorf("envoyModeOverrideAllowed(resp=STREAMED) = %v, want %v", got, tc.wantRespAllowed)
			}
			if got := envoyModeOverrideAllowed(ep, &extprocv3filter.ProcessingMode{
				RequestBodyMode:  extprocv3filter.ProcessingMode_BUFFERED,
				ResponseBodyMode: extprocv3filter.ProcessingMode_STREAMED,
			}); got != tc.wantBothAllowed {
				t.Errorf("envoyModeOverrideAllowed(req=BUFFERED,resp=STREAMED) = %v, want %v", got, tc.wantBothAllowed)
			}
			if envoyModeOverrideAllowed(ep, &extprocv3filter.ProcessingMode{
				ResponseHeaderMode: extprocv3filter.ProcessingMode_SEND,
				RequestBodyMode:    extprocv3filter.ProcessingMode_BUFFERED,
			}) {
				t.Error("envoyModeOverrideAllowed allowed ResponseHeaderMode=SEND, want rejected")
			}
			if envoyModeOverrideAllowed(ep, &extprocv3filter.ProcessingMode{
				RequestTrailerMode: extprocv3filter.ProcessingMode_SEND,
				RequestBodyMode:    extprocv3filter.ProcessingMode_BUFFERED,
			}) {
				t.Error("envoyModeOverrideAllowed allowed RequestTrailerMode=SEND, want rejected")
			}

			assertInactiveSlot(t, snap, EgressExtensionObserveSlot)
		})
	}
}

func assertDefaultClusterConfig(t *testing.T, cluster *clusterv3.Cluster, wantName, wantHost string, wantPort uint32, wantServerName string) {
	t.Helper()
	if cluster.GetName() != wantName {
		t.Errorf("cluster.Name = %q, want %q", cluster.GetName(), wantName)
	}
	if got := cluster.GetType(); got != clusterv3.Cluster_STRICT_DNS {
		t.Errorf("cluster.Type = %v, want STRICT_DNS", got)
	}
	if got := cluster.GetLbPolicy(); got != clusterv3.Cluster_ROUND_ROBIN {
		t.Errorf("cluster.LbPolicy = %v, want ROUND_ROBIN", got)
	}
	if got := cluster.GetConnectTimeout().AsDuration(); got != time.Second {
		t.Errorf("cluster.ConnectTimeout = %v, want 1s", got)
	}
	if got := cluster.GetLoadAssignment().GetClusterName(); got != wantName {
		t.Errorf("LoadAssignment.ClusterName = %q, want %q", got, wantName)
	}
	sa := cluster.GetLoadAssignment().GetEndpoints()[0].GetLbEndpoints()[0].GetEndpoint().GetAddress().GetSocketAddress()
	if sa.GetAddress() != wantHost {
		t.Errorf("endpoint address = %q, want %q", sa.GetAddress(), wantHost)
	}
	if sa.GetPortValue() != wantPort {
		t.Errorf("endpoint port = %d, want %d", sa.GetPortValue(), wantPort)
	}

	protoOptsAny := cluster.GetTypedExtensionProtocolOptions()[httpProtocolOptionsName]
	if protoOptsAny == nil {
		t.Fatalf("missing %s protocol options", httpProtocolOptionsName)
	}
	httpOpts := &httpv3.HttpProtocolOptions{}
	if err := protoOptsAny.UnmarshalTo(httpOpts); err != nil {
		t.Fatalf("unmarshal HttpProtocolOptions: %v", err)
	}
	if httpOpts.GetExplicitHttpConfig().GetHttp2ProtocolOptions() == nil {
		t.Error("expected explicit HTTP/2 protocol options")
	}

	ts := cluster.GetTransportSocket()
	if ts == nil {
		t.Fatal("TransportSocket = nil, want TLS socket")
	}
	if ts.GetName() != "envoy.transport_sockets.tls" {
		t.Errorf("TransportSocket.Name = %q, want envoy.transport_sockets.tls", ts.GetName())
	}
	tlsCtx := &tlsv3.UpstreamTlsContext{}
	if err := ts.GetTypedConfig().UnmarshalTo(tlsCtx); err != nil {
		t.Fatalf("unmarshal UpstreamTlsContext: %v", err)
	}
	if tlsCtx.GetSni() != wantServerName {
		t.Errorf("UpstreamTlsContext.Sni = %q, want %q", tlsCtx.GetSni(), wantServerName)
	}
	common := tlsCtx.GetCommonTlsContext()
	if got := common.GetTlsParams().GetTlsMinimumProtocolVersion(); got != tlsv3.TlsParameters_TLSv1_3 {
		t.Errorf("TlsMinimumProtocolVersion = %v, want TLSv1_3", got)
	}
	if got := common.GetTlsParams().GetTlsMaximumProtocolVersion(); got != tlsv3.TlsParameters_TLSv1_3 {
		t.Errorf("TlsMaximumProtocolVersion = %v, want TLSv1_3", got)
	}
	certSDS := common.GetTlsCertificateSdsSecretConfigs()
	if len(certSDS) != 1 {
		t.Fatalf("TlsCertificateSdsSecretConfigs len = %d, want 1", len(certSDS))
	}
	if certSDS[0].GetName() != egressExtensionClientCertSDSName {
		t.Errorf("client cert SDS name = %q, want %q", certSDS[0].GetName(), egressExtensionClientCertSDSName)
	}
	if certSDS[0].GetSdsConfig().GetPathConfigSource().GetPath() != egressExtensionClientCertSDSPath {
		t.Errorf("client cert SDS path = %q, want %q", certSDS[0].GetSdsConfig().GetPathConfigSource().GetPath(), egressExtensionClientCertSDSPath)
	}
	if certSDS[0].GetSdsConfig().GetResourceApiVersion() != corev3.ApiVersion_V3 {
		t.Errorf("client cert SDS api version = %v, want V3", certSDS[0].GetSdsConfig().GetResourceApiVersion())
	}

	combined := common.GetCombinedValidationContext()
	if combined == nil {
		t.Fatal("CombinedValidationContext = nil")
	}
	sans := combined.GetDefaultValidationContext().GetMatchTypedSubjectAltNames()
	if len(sans) != 1 {
		t.Fatalf("MatchTypedSubjectAltNames len = %d, want 1", len(sans))
	}
	if sans[0].GetSanType() != tlsv3.SubjectAltNameMatcher_DNS {
		t.Errorf("SAN type = %v, want DNS", sans[0].GetSanType())
	}
	if sans[0].GetMatcher().GetExact() != wantServerName {
		t.Errorf("SAN exact = %q, want %q", sans[0].GetMatcher().GetExact(), wantServerName)
	}
	valSDS := combined.GetValidationContextSdsSecretConfig()
	if valSDS.GetName() != egressExtensionValidationSDSName {
		t.Errorf("validation SDS name = %q, want %q", valSDS.GetName(), egressExtensionValidationSDSName)
	}
	if valSDS.GetSdsConfig().GetPathConfigSource().GetPath() != egressExtensionValidationSDSPath {
		t.Errorf("validation SDS path = %q, want %q", valSDS.GetSdsConfig().GetPathConfigSource().GetPath(), egressExtensionValidationSDSPath)
	}
	if valSDS.GetSdsConfig().GetResourceApiVersion() != corev3.ApiVersion_V3 {
		t.Errorf("validation SDS api version = %v, want V3", valSDS.GetSdsConfig().GetResourceApiVersion())
	}
}

func TestEgressExtensionXDSServer_ObserveOnly(t *testing.T) {
	cases := []struct {
		name             string
		respBody         ateapi.ResponseBodyMode
		wantRespBodyMode extprocv3filter.ProcessingMode_BodySendMode
	}{
		{
			name:             "headers only",
			respBody:         ateapi.ResponseBodyMode_RESPONSE_BODY_MODE_UNSPECIFIED,
			wantRespBodyMode: extprocv3filter.ProcessingMode_NONE,
		},
		{
			name:             "streamed response",
			respBody:         ateapi.ResponseBodyMode_RESPONSE_BODY_MODE_STREAMED,
			wantRespBodyMode: extprocv3filter.ProcessingMode_STREAMED,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			srv := NewEgressExtensionXDSServer(nil)
			ext := makeObserveExtension("token-meter", "telemetry", "meter-svc", 9443, tc.respBody)
			changed, err := srv.UpdateExtensions(context.Background(), []*ateapi.EgressExtension{ext})
			if err != nil {
				t.Fatalf("UpdateExtensions: %v", err)
			}
			if !changed {
				t.Fatal("changed = false, want true")
			}

			snap := getEgressSnapshot(t, srv)
			clusters := snap.GetResources(resourcev3.ClusterType)
			if len(clusters) != 1 {
				t.Fatalf("clusters count = %d, want 1", len(clusters))
			}
			cluster := clusters["egress_ext_token-meter"].(*clusterv3.Cluster)
			assertDefaultClusterConfig(t, cluster, "egress_ext_token-meter", "meter-svc.telemetry.svc.cluster.local", 9443, "meter-svc.telemetry.svc")

			assertInactiveSlot(t, snap, EgressExtensionEnforceSlot)

			ep := unmarshalExtProcSlot(t, snap, EgressExtensionObserveSlot)
			assertCommonExtensionFilterPolicy(t, ep, EgressExtensionObserveSlot, "egress_ext_token-meter")
			if !ep.GetObservabilityMode() {
				t.Error("ObservabilityMode = false, want true")
			}
			if !ep.GetFailureModeAllow() {
				t.Error("FailureModeAllow = false, want true")
			}
			if ep.GetAllowModeOverride() {
				t.Error("AllowModeOverride = true, want false")
			}
			if len(ep.GetAllowedOverrideModes()) != 0 {
				t.Errorf("AllowedOverrideModes = %v, want empty", ep.GetAllowedOverrideModes())
			}
			if ep.GetMessageTimeout() != nil {
				t.Errorf("MessageTimeout = %v, want nil in observability mode", ep.GetMessageTimeout())
			}
			wantPM := &extprocv3filter.ProcessingMode{
				RequestHeaderMode:   extprocv3filter.ProcessingMode_SEND,
				ResponseHeaderMode:  extprocv3filter.ProcessingMode_SEND,
				RequestBodyMode:     extprocv3filter.ProcessingMode_NONE,
				ResponseBodyMode:    tc.wantRespBodyMode,
				RequestTrailerMode:  extprocv3filter.ProcessingMode_SKIP,
				ResponseTrailerMode: extprocv3filter.ProcessingMode_SKIP,
			}
			if !proto.Equal(ep.GetProcessingMode(), wantPM) {
				t.Errorf("ProcessingMode = %v, want %v", ep.GetProcessingMode(), wantPM)
			}
		})
	}
}

func TestEgressExtensionXDSServer_BothActiveAndDeletionRestoresNoop(t *testing.T) {
	srv := NewEgressExtensionXDSServer(nil)
	enforce := makeEnforceExtension("guard", "ext", "guard", 8443, 1500, ateapi.RequestBodyMode_REQUEST_BODY_MODE_BUFFERED, ateapi.ResponseBodyMode_RESPONSE_BODY_MODE_UNSPECIFIED)
	observe := makeObserveExtension("meter", "ext", "meter", 8444, ateapi.ResponseBodyMode_RESPONSE_BODY_MODE_STREAMED)

	changed, err := srv.UpdateExtensions(context.Background(), []*ateapi.EgressExtension{enforce, observe})
	if err != nil || !changed {
		t.Fatalf("UpdateExtensions(both) = (%v, %v), want (true, nil)", changed, err)
	}
	snap := getEgressSnapshot(t, srv)
	clusters := snap.GetResources(resourcev3.ClusterType)
	if got, want := mapKeys(clusters), []string{"egress_ext_guard", "egress_ext_meter"}; !slices.Equal(got, want) {
		t.Fatalf("clusters = %v, want %v", got, want)
	}
	unmarshalExtProcSlot(t, snap, EgressExtensionEnforceSlot)
	unmarshalExtProcSlot(t, snap, EgressExtensionObserveSlot)

	// Delete enforce, keep observe.
	changed, err = srv.UpdateExtensions(context.Background(), []*ateapi.EgressExtension{observe})
	if err != nil || !changed {
		t.Fatalf("UpdateExtensions(observe only) = (%v, %v), want (true, nil)", changed, err)
	}
	snap = getEgressSnapshot(t, srv)
	if got, want := mapKeys(snap.GetResources(resourcev3.ClusterType)), []string{"egress_ext_meter"}; !slices.Equal(got, want) {
		t.Fatalf("clusters after enforce delete = %v, want %v", got, want)
	}
	assertInactiveSlot(t, snap, EgressExtensionEnforceSlot)
	unmarshalExtProcSlot(t, snap, EgressExtensionObserveSlot)

	// Delete observe as well: both slots return to no-op and clusters become empty.
	changed, err = srv.UpdateExtensions(context.Background(), nil)
	if err != nil || !changed {
		t.Fatalf("UpdateExtensions(nil) = (%v, %v), want (true, nil)", changed, err)
	}
	snap = getEgressSnapshot(t, srv)
	if got := len(snap.GetResources(resourcev3.ClusterType)); got != 0 {
		t.Fatalf("clusters after all deleted = %d, want 0", got)
	}
	assertInactiveSlot(t, snap, EgressExtensionEnforceSlot)
	assertInactiveSlot(t, snap, EgressExtensionObserveSlot)
}

func TestEgressExtensionXDSServer_MultipleSameProfilePicksFirstDeterministically(t *testing.T) {
	enforceZ := makeEnforceExtension("z-guard", "ext", "z-guard", 8443, 1000, ateapi.RequestBodyMode_REQUEST_BODY_MODE_UNSPECIFIED, ateapi.ResponseBodyMode_RESPONSE_BODY_MODE_UNSPECIFIED)
	enforceA := makeEnforceExtension("a-guard", "ext", "a-guard", 8443, 2000, ateapi.RequestBodyMode_REQUEST_BODY_MODE_BUFFERED, ateapi.ResponseBodyMode_RESPONSE_BODY_MODE_UNSPECIFIED)
	observeZ := makeObserveExtension("z-meter", "ext", "z-meter", 9443, ateapi.ResponseBodyMode_RESPONSE_BODY_MODE_UNSPECIFIED)
	observeA := makeObserveExtension("a-meter", "ext", "a-meter", 9443, ateapi.ResponseBodyMode_RESPONSE_BODY_MODE_STREAMED)

	input := []*ateapi.EgressExtension{enforceZ, observeZ, enforceA, observeA}
	srv := NewEgressExtensionXDSServer(nil)
	changed, err := srv.UpdateExtensions(context.Background(), input)
	if err != nil || !changed {
		t.Fatalf("UpdateExtensions = (%v, %v), want (true, nil)", changed, err)
	}
	// Caller's slice order must not be mutated.
	if input[0].Metadata.Name != "z-guard" || input[2].Metadata.Name != "a-guard" {
		t.Errorf("caller slice was mutated: %v", input)
	}

	snap := getEgressSnapshot(t, srv)
	if got, want := mapKeys(snap.GetResources(resourcev3.ClusterType)), []string{"egress_ext_a-guard", "egress_ext_a-meter"}; !slices.Equal(got, want) {
		t.Fatalf("selected clusters = %v, want %v", got, want)
	}
	enforceEP := unmarshalExtProcSlot(t, snap, EgressExtensionEnforceSlot)
	if got := enforceEP.GetGrpcService().GetEnvoyGrpc().GetClusterName(); got != "egress_ext_a-guard" {
		t.Errorf("enforce cluster = %q, want egress_ext_a-guard", got)
	}
	observeEP := unmarshalExtProcSlot(t, snap, EgressExtensionObserveSlot)
	if got := observeEP.GetGrpcService().GetEnvoyGrpc().GetClusterName(); got != "egress_ext_a-meter" {
		t.Errorf("observe cluster = %q, want egress_ext_a-meter", got)
	}

	// Reversed order produces the exact same selection and does not republish.
	ver := snap.GetVersion(resourcev3.ClusterType)
	changed, err = srv.UpdateExtensions(context.Background(), []*ateapi.EgressExtension{observeA, enforceA, observeZ, enforceZ})
	if err != nil {
		t.Fatalf("second UpdateExtensions: %v", err)
	}
	if changed {
		t.Error("reordered identical set reported changed = true, want false")
	}
	if got := getEgressSnapshot(t, srv).GetVersion(resourcev3.ClusterType); got != ver {
		t.Errorf("version changed from %q to %q on reordered identical set", ver, got)
	}
}

func TestEgressExtensionXDSServer_UnchangedPollKeepsVersionAndUpdateBumps(t *testing.T) {
	srv := NewEgressExtensionXDSServer(nil)
	ext := makeEnforceExtension("guard", "ext", "guard", 8443, 1000, ateapi.RequestBodyMode_REQUEST_BODY_MODE_UNSPECIFIED, ateapi.ResponseBodyMode_RESPONSE_BODY_MODE_UNSPECIFIED)

	changed, err := srv.UpdateExtensions(context.Background(), []*ateapi.EgressExtension{ext})
	if err != nil || !changed {
		t.Fatalf("first UpdateExtensions = (%v, %v), want (true, nil)", changed, err)
	}
	ver1 := getEgressSnapshot(t, srv).GetVersion(resourcev3.ExtensionConfigType)

	// Mutating the caller's struct after publishing must not affect change detection.
	ext.Enforce.MessageTimeoutMillis = 5000

	equalExt := makeEnforceExtension("guard", "ext", "guard", 8443, 1000, ateapi.RequestBodyMode_REQUEST_BODY_MODE_UNSPECIFIED, ateapi.ResponseBodyMode_RESPONSE_BODY_MODE_UNSPECIFIED)
	changed, err = srv.UpdateExtensions(context.Background(), []*ateapi.EgressExtension{equalExt})
	if err != nil {
		t.Fatalf("unchanged UpdateExtensions: %v", err)
	}
	if changed {
		t.Error("unchanged poll returned changed = true, want false")
	}
	if got := getEgressSnapshot(t, srv).GetVersion(resourcev3.ExtensionConfigType); got != ver1 {
		t.Errorf("version changed from %q to %q on unchanged poll", ver1, got)
	}

	// Updating message_timeout_millis republishes with a new version.
	changed, err = srv.UpdateExtensions(context.Background(), []*ateapi.EgressExtension{ext})
	if err != nil || !changed {
		t.Fatalf("updated UpdateExtensions = (%v, %v), want (true, nil)", changed, err)
	}
	snap := getEgressSnapshot(t, srv)
	if got := snap.GetVersion(resourcev3.ExtensionConfigType); got == ver1 {
		t.Errorf("version stayed %q after timeout update", ver1)
	}
	ep := unmarshalExtProcSlot(t, snap, EgressExtensionEnforceSlot)
	if got, want := ep.GetMessageTimeout().AsDuration(), 5*time.Second; got != want {
		t.Errorf("updated MessageTimeout = %v, want %v", got, want)
	}
}

func TestEgressExtensionXDSServer_SyncOncePagination(t *testing.T) {
	enforce := makeEnforceExtension("guard", "ext", "guard", 8443, 2000, ateapi.RequestBodyMode_REQUEST_BODY_MODE_BUFFERED, ateapi.ResponseBodyMode_RESPONSE_BODY_MODE_UNSPECIFIED)
	observe := makeObserveExtension("meter", "ext", "meter", 8444, ateapi.ResponseBodyMode_RESPONSE_BODY_MODE_STREAMED)

	var tokensSeen []string
	client := &fakeEgressExtensionClient{
		list: func(_ context.Context, req *ateapi.ListEgressExtensionsRequest) (*ateapi.ListEgressExtensionsResponse, error) {
			if got := req.GetOptions().GetPageSize(); got != egressExtensionListPageSize {
				t.Errorf("PageSize = %d, want %d", got, egressExtensionListPageSize)
			}
			tok := req.GetOptions().GetPageToken()
			tokensSeen = append(tokensSeen, tok)
			switch tok {
			case "":
				return &ateapi.ListEgressExtensionsResponse{
					EgressExtensions: []*ateapi.EgressExtension{enforce},
					NextPageToken:    "page-2",
				}, nil
			case "page-2":
				return &ateapi.ListEgressExtensionsResponse{
					EgressExtensions: []*ateapi.EgressExtension{observe},
				}, nil
			default:
				return nil, status.Errorf(codes.InvalidArgument, "unexpected page token %q", tok)
			}
		},
	}

	srv := NewEgressExtensionXDSServer(client)
	if err := srv.SyncOnce(context.Background()); err != nil {
		t.Fatalf("SyncOnce: %v", err)
	}
	if !slices.Equal(tokensSeen, []string{"", "page-2"}) {
		t.Errorf("page tokens seen = %v, want [\"\", \"page-2\"]", tokensSeen)
	}

	snap := getEgressSnapshot(t, srv)
	if got, want := mapKeys(snap.GetResources(resourcev3.ClusterType)), []string{"egress_ext_guard", "egress_ext_meter"}; !slices.Equal(got, want) {
		t.Fatalf("clusters = %v, want %v", got, want)
	}
	unmarshalExtProcSlot(t, snap, EgressExtensionEnforceSlot)
	unmarshalExtProcSlot(t, snap, EgressExtensionObserveSlot)
}

func TestEgressExtensionXDSServer_SyncOnceMaxPagesGuard(t *testing.T) {
	calls := 0
	client := &fakeEgressExtensionClient{
		list: func(_ context.Context, _ *ateapi.ListEgressExtensionsRequest) (*ateapi.ListEgressExtensionsResponse, error) {
			calls++
			return &ateapi.ListEgressExtensionsResponse{
				NextPageToken: "forever",
			}, nil
		},
	}
	srv := NewEgressExtensionXDSServer(client)
	err := srv.SyncOnce(context.Background())
	if err == nil {
		t.Fatal("SyncOnce with infinite NextPageToken succeeded, want error")
	}
	if calls != egressExtensionListMaxPages {
		t.Errorf("ListEgressExtensions calls = %d, want %d", calls, egressExtensionListMaxPages)
	}
}

func TestEgressExtensionXDSServer_TransientAPIErrorRetainsLastSnapshot(t *testing.T) {
	enforce := makeEnforceExtension("guard", "ext", "guard", 8443, 2000, ateapi.RequestBodyMode_REQUEST_BODY_MODE_UNSPECIFIED, ateapi.ResponseBodyMode_RESPONSE_BODY_MODE_UNSPECIFIED)
	observe := makeObserveExtension("meter", "ext", "meter", 8444, ateapi.ResponseBodyMode_RESPONSE_BODY_MODE_STREAMED)

	var (
		mu   sync.Mutex
		step int
	)
	stepDone := make(chan int, 8)
	client := &fakeEgressExtensionClient{
		list: func(_ context.Context, _ *ateapi.ListEgressExtensionsRequest) (*ateapi.ListEgressExtensionsResponse, error) {
			mu.Lock()
			step++
			cur := step
			mu.Unlock()
			defer func() {
				select {
				case stepDone <- cur:
				default:
				}
			}()
			switch cur {
			case 1:
				return &ateapi.ListEgressExtensionsResponse{EgressExtensions: []*ateapi.EgressExtension{enforce}}, nil
			case 2:
				return nil, status.Error(codes.Unavailable, "ateapi temporarily unavailable")
			default:
				return &ateapi.ListEgressExtensionsResponse{EgressExtensions: []*ateapi.EgressExtension{enforce, observe}}, nil
			}
		},
	}

	srv := NewEgressExtensionXDSServer(client, WithEgressExtensionSyncInterval(5*time.Millisecond))
	// First check SyncOnce directly: step 1 succeeds, step 2 fails and retains step 1's snapshot.
	if err := srv.SyncOnce(context.Background()); err != nil {
		t.Fatalf("first SyncOnce: %v", err)
	}
	<-stepDone
	ver1 := getEgressSnapshot(t, srv).GetVersion(resourcev3.ClusterType)

	if err := srv.SyncOnce(context.Background()); err == nil {
		t.Fatal("second SyncOnce succeeded, want transient error")
	}
	<-stepDone
	snapAfterErr := getEgressSnapshot(t, srv)
	if got := snapAfterErr.GetVersion(resourcev3.ClusterType); got != ver1 {
		t.Errorf("version changed from %q to %q after transient error", ver1, got)
	}
	if got, want := mapKeys(snapAfterErr.GetResources(resourcev3.ClusterType)), []string{"egress_ext_guard"}; !slices.Equal(got, want) {
		t.Errorf("clusters after transient error = %v, want %v", got, want)
	}

	// RunSyncLoop recovers on the next sync and stops cleanly on context cancel.
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- srv.RunSyncLoop(ctx)
	}()

	select {
	case <-stepDone:
	case <-time.After(2 * time.Second):
		cancel()
		t.Fatal("timed out waiting for RunSyncLoop sync")
	}
	cancel()

	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("RunSyncLoop returned %v, want nil", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for RunSyncLoop to exit")
	}

	snapRecovered := getEgressSnapshot(t, srv)
	if got, want := mapKeys(snapRecovered.GetResources(resourcev3.ClusterType)), []string{"egress_ext_guard", "egress_ext_meter"}; !slices.Equal(got, want) {
		t.Errorf("clusters after recovery = %v, want %v", got, want)
	}
}

func TestEgressExtensionXDSServer_EndpointResolver(t *testing.T) {
	cases := []struct {
		name            string
		host            string
		port            uint32
		tlsEnabled      bool
		wantClusterType clusterv3.Cluster_DiscoveryType
		wantTLS         bool
	}{
		{
			name:            "ipv4 loopback plaintext",
			host:            "127.0.0.1",
			port:            18083,
			tlsEnabled:      false,
			wantClusterType: clusterv3.Cluster_STATIC,
			wantTLS:         false,
		},
		{
			name:            "ipv6 loopback plaintext",
			host:            "::1",
			port:            18084,
			tlsEnabled:      false,
			wantClusterType: clusterv3.Cluster_STATIC,
			wantTLS:         false,
		},
		{
			name:            "dns hostname with tls",
			host:            "custom.internal",
			port:            9443,
			tlsEnabled:      true,
			wantClusterType: clusterv3.Cluster_STRICT_DNS,
			wantTLS:         true,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			srv := NewEgressExtensionXDSServer(nil, WithEgressExtensionEndpointResolver(func(*ateapi.EgressExtension) (string, uint32, bool) {
				return tc.host, tc.port, tc.tlsEnabled
			}))
			ext := makeEnforceExtension("local-guard", "extensions", "guard", 8443, 1000, ateapi.RequestBodyMode_REQUEST_BODY_MODE_UNSPECIFIED, ateapi.ResponseBodyMode_RESPONSE_BODY_MODE_UNSPECIFIED)
			if _, err := srv.UpdateExtensions(context.Background(), []*ateapi.EgressExtension{ext}); err != nil {
				t.Fatalf("UpdateExtensions: %v", err)
			}

			snap := getEgressSnapshot(t, srv)
			cluster := snap.GetResources(resourcev3.ClusterType)["egress_ext_local-guard"].(*clusterv3.Cluster)
			if err := cluster.Validate(); err != nil {
				t.Errorf("cluster.Validate(): %v", err)
			}
			if got := cluster.GetType(); got != tc.wantClusterType {
				t.Errorf("cluster.Type = %v, want %v", got, tc.wantClusterType)
			}
			sa := cluster.GetLoadAssignment().GetEndpoints()[0].GetLbEndpoints()[0].GetEndpoint().GetAddress().GetSocketAddress()
			if sa.GetAddress() != tc.host || sa.GetPortValue() != tc.port {
				t.Errorf("endpoint = %s:%d, want %s:%d", sa.GetAddress(), sa.GetPortValue(), tc.host, tc.port)
			}
			if gotTLS := cluster.GetTransportSocket() != nil; gotTLS != tc.wantTLS {
				t.Errorf("has TransportSocket = %v, want %v", gotTLS, tc.wantTLS)
			}
		})
	}
}

// TestEgressExtensionXDSServer_ServeCDSAndPerSlotECDS verifies that Envoy's
// separate per-slot ECDS subscriptions and CDS stream each resolve immediately
// (which requires SnapshotCache ads=false) and receive live updates.
func TestEgressExtensionXDSServer_ServeCDSAndPerSlotECDS(t *testing.T) {
	srv := NewEgressExtensionXDSServer(nil, WithEgressExtensionEndpointResolver(func(ext *ateapi.EgressExtension) (string, uint32, bool) {
		return "127.0.0.1", uint32(ext.Service.Port), false
	}))
	enforce := makeEnforceExtension("guard", "ext", "guard", 18083, 2000, ateapi.RequestBodyMode_REQUEST_BODY_MODE_BUFFERED, ateapi.ResponseBodyMode_RESPONSE_BODY_MODE_STREAMED)
	observe := makeObserveExtension("meter", "ext", "meter", 18084, ateapi.ResponseBodyMode_RESPONSE_BODY_MODE_STREAMED)
	if _, err := srv.UpdateExtensions(context.Background(), []*ateapi.EgressExtension{enforce, observe}); err != nil {
		t.Fatalf("UpdateExtensions: %v", err)
	}

	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("net.Listen: %v", err)
	}
	serveCtx, serveCancel := context.WithCancel(context.Background())
	serveDone := make(chan error, 1)
	go func() {
		serveDone <- srv.Serve(serveCtx, lis)
	}()
	t.Cleanup(func() {
		serveCancel()
		select {
		case err := <-serveDone:
			if err != nil {
				t.Errorf("Serve returned error on shutdown: %v", err)
			}
		case <-time.After(2 * time.Second):
			t.Error("timed out waiting for Serve shutdown")
		}
	})

	conn, err := grpc.NewClient(lis.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatalf("grpc.NewClient: %v", err)
	}
	t.Cleanup(func() { conn.Close() })

	reqCtx, reqCancel := context.WithTimeout(serveCtx, 5*time.Second)
	t.Cleanup(reqCancel)

	// Separate ECDS stream for Enforce slot only.
	ecdsClient := extensiongrpc.NewExtensionConfigDiscoveryServiceClient(conn)
	enforceStream, err := ecdsClient.StreamExtensionConfigs(reqCtx)
	if err != nil {
		t.Fatalf("StreamExtensionConfigs(enforce): %v", err)
	}
	if err := enforceStream.Send(&discoverygrpc.DiscoveryRequest{
		Node:          &corev3.Node{Id: EgressXDSNodeID},
		TypeUrl:       resourcev3.ExtensionConfigType,
		ResourceNames: []string{EgressExtensionEnforceSlot},
	}); err != nil {
		t.Fatalf("enforceStream.Send: %v", err)
	}
	enforceResp, err := enforceStream.Recv()
	if err != nil {
		t.Fatalf("enforceStream.Recv: %v", err)
	}
	if len(enforceResp.GetResources()) != 1 {
		t.Fatalf("enforce ECDS resources = %d, want 1", len(enforceResp.GetResources()))
	}
	enforceSlotCfg := &corev3.TypedExtensionConfig{}
	if err := enforceResp.GetResources()[0].UnmarshalTo(enforceSlotCfg); err != nil {
		t.Fatalf("unmarshal enforce TypedExtensionConfig: %v", err)
	}
	if enforceSlotCfg.GetName() != EgressExtensionEnforceSlot {
		t.Errorf("enforce ECDS name = %q, want %q", enforceSlotCfg.GetName(), EgressExtensionEnforceSlot)
	}
	enforceEP := &extprocv3filter.ExternalProcessor{}
	if err := enforceSlotCfg.GetTypedConfig().UnmarshalTo(enforceEP); err != nil {
		t.Fatalf("unmarshal enforce ExternalProcessor: %v", err)
	}
	if got := enforceEP.GetGrpcService().GetEnvoyGrpc().GetClusterName(); got != "egress_ext_guard" {
		t.Errorf("enforce cluster = %q, want egress_ext_guard", got)
	}

	// Separate ECDS stream for Observe slot only.
	observeStream, err := ecdsClient.StreamExtensionConfigs(reqCtx)
	if err != nil {
		t.Fatalf("StreamExtensionConfigs(observe): %v", err)
	}
	if err := observeStream.Send(&discoverygrpc.DiscoveryRequest{
		Node:          &corev3.Node{Id: EgressXDSNodeID},
		TypeUrl:       resourcev3.ExtensionConfigType,
		ResourceNames: []string{EgressExtensionObserveSlot},
	}); err != nil {
		t.Fatalf("observeStream.Send: %v", err)
	}
	observeResp, err := observeStream.Recv()
	if err != nil {
		t.Fatalf("observeStream.Recv: %v", err)
	}
	if len(observeResp.GetResources()) != 1 {
		t.Fatalf("observe ECDS resources = %d, want 1", len(observeResp.GetResources()))
	}
	observeSlotCfg := &corev3.TypedExtensionConfig{}
	if err := observeResp.GetResources()[0].UnmarshalTo(observeSlotCfg); err != nil {
		t.Fatalf("unmarshal observe TypedExtensionConfig: %v", err)
	}
	if observeSlotCfg.GetName() != EgressExtensionObserveSlot {
		t.Errorf("observe ECDS name = %q, want %q", observeSlotCfg.GetName(), EgressExtensionObserveSlot)
	}

	// CDS stream returns both dynamic clusters.
	cdsStream, err := clustergrpc.NewClusterDiscoveryServiceClient(conn).StreamClusters(reqCtx)
	if err != nil {
		t.Fatalf("StreamClusters: %v", err)
	}
	if err := cdsStream.Send(&discoverygrpc.DiscoveryRequest{
		Node:    &corev3.Node{Id: EgressXDSNodeID},
		TypeUrl: resourcev3.ClusterType,
	}); err != nil {
		t.Fatalf("cdsStream.Send: %v", err)
	}
	cdsResp, err := cdsStream.Recv()
	if err != nil {
		t.Fatalf("cdsStream.Recv: %v", err)
	}
	var gotClusters []string
	for _, r := range cdsResp.GetResources() {
		c := &clusterv3.Cluster{}
		if err := r.UnmarshalTo(c); err != nil {
			t.Fatalf("unmarshal Cluster: %v", err)
		}
		gotClusters = append(gotClusters, c.GetName())
	}
	slices.Sort(gotClusters)
	if want := []string{"egress_ext_guard", "egress_ext_meter"}; !slices.Equal(gotClusters, want) {
		t.Errorf("CDS clusters = %v, want %v", gotClusters, want)
	}

	// ACK enforce ECDS, then delete enforce and confirm live update pushes no-op HeaderMutation.
	if err := enforceStream.Send(&discoverygrpc.DiscoveryRequest{
		Node:          &corev3.Node{Id: EgressXDSNodeID},
		TypeUrl:       resourcev3.ExtensionConfigType,
		ResourceNames: []string{EgressExtensionEnforceSlot},
		VersionInfo:   enforceResp.GetVersionInfo(),
		ResponseNonce: enforceResp.GetNonce(),
	}); err != nil {
		t.Fatalf("enforceStream ACK: %v", err)
	}
	if _, err := srv.UpdateExtensions(context.Background(), []*ateapi.EgressExtension{observe}); err != nil {
		t.Fatalf("UpdateExtensions(delete enforce): %v", err)
	}
	updatedResp, err := enforceStream.Recv()
	if err != nil {
		t.Fatalf("enforceStream.Recv(update): %v", err)
	}
	updatedSlotCfg := &corev3.TypedExtensionConfig{}
	if err := updatedResp.GetResources()[0].UnmarshalTo(updatedSlotCfg); err != nil {
		t.Fatalf("unmarshal updated TypedExtensionConfig: %v", err)
	}
	hm := &headermutationv3.HeaderMutation{}
	if err := updatedSlotCfg.GetTypedConfig().UnmarshalTo(hm); err != nil {
		t.Fatalf("updated enforce slot is not HeaderMutation: %v", err)
	}
}

func TestEgressExtensionXDSServer_ValidationErrors(t *testing.T) {
	validEnforce := makeEnforceExtension("guard", "ext", "guard", 8443, 1000, ateapi.RequestBodyMode_REQUEST_BODY_MODE_UNSPECIFIED, ateapi.ResponseBodyMode_RESPONSE_BODY_MODE_UNSPECIFIED)
	cases := []struct {
		name string
		exts []*ateapi.EgressExtension
	}{
		{
			name: "nil element",
			exts: []*ateapi.EgressExtension{nil},
		},
		{
			name: "missing metadata name",
			exts: []*ateapi.EgressExtension{{
				Service: &ateapi.EgressExtensionService{Namespace: "ext", Name: "svc", Port: 8443},
				Observe: &ateapi.EgressExtensionObserve{},
			}},
		},
		{
			name: "missing service",
			exts: []*ateapi.EgressExtension{{
				Metadata: &ateapi.ResourceMetadata{Name: "guard"},
				Observe:  &ateapi.EgressExtensionObserve{},
			}},
		},
		{
			name: "invalid port",
			exts: []*ateapi.EgressExtension{{
				Metadata: &ateapi.ResourceMetadata{Name: "guard"},
				Service:  &ateapi.EgressExtensionService{Namespace: "ext", Name: "svc", Port: 0},
				Observe:  &ateapi.EgressExtensionObserve{},
			}},
		},
		{
			name: "neither enforce nor observe",
			exts: []*ateapi.EgressExtension{{
				Metadata: &ateapi.ResourceMetadata{Name: "guard"},
				Service:  &ateapi.EgressExtensionService{Namespace: "ext", Name: "svc", Port: 8443},
			}},
		},
		{
			name: "both enforce and observe",
			exts: []*ateapi.EgressExtension{{
				Metadata: &ateapi.ResourceMetadata{Name: "guard"},
				Service:  &ateapi.EgressExtensionService{Namespace: "ext", Name: "svc", Port: 8443},
				Enforce:  &ateapi.EgressExtensionEnforce{MessageTimeoutMillis: 1000},
				Observe:  &ateapi.EgressExtensionObserve{},
			}},
		},
		{
			name: "non-positive enforce timeout",
			exts: []*ateapi.EgressExtension{
				makeEnforceExtension("guard", "ext", "guard", 8443, 0, ateapi.RequestBodyMode_REQUEST_BODY_MODE_UNSPECIFIED, ateapi.ResponseBodyMode_RESPONSE_BODY_MODE_UNSPECIFIED),
			},
		},
		{
			name: "duplicate names",
			exts: []*ateapi.EgressExtension{validEnforce, proto.CloneOf(validEnforce)},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			srv := NewEgressExtensionXDSServer(nil)
			if _, err := srv.UpdateExtensions(context.Background(), nil); err != nil {
				t.Fatalf("initial empty UpdateExtensions: %v", err)
			}
			verBefore := getEgressSnapshot(t, srv).GetVersion(resourcev3.ClusterType)

			changed, err := srv.UpdateExtensions(context.Background(), tc.exts)
			if err == nil {
				t.Fatalf("UpdateExtensions succeeded, want error")
			}
			if changed {
				t.Error("changed = true on error, want false")
			}
			if got := getEgressSnapshot(t, srv).GetVersion(resourcev3.ClusterType); got != verBefore {
				t.Errorf("version changed on invalid update: got %q, want %q", got, verBefore)
			}
		})
	}

	t.Run("SyncOnce with nil apiClient", func(t *testing.T) {
		srv := NewEgressExtensionXDSServer(nil)
		if err := srv.SyncOnce(context.Background()); err == nil {
			t.Fatal("SyncOnce(nil client) succeeded, want error")
		}
	})

	t.Run("invalid resolver endpoint", func(t *testing.T) {
		srv := NewEgressExtensionXDSServer(nil, WithEgressExtensionEndpointResolver(func(*ateapi.EgressExtension) (string, uint32, bool) {
			return "", 0, false
		}))
		if _, err := srv.UpdateExtensions(context.Background(), []*ateapi.EgressExtension{validEnforce}); err == nil {
			t.Fatal("UpdateExtensions with invalid resolved endpoint succeeded, want error")
		}
	})

	t.Run("ListEgressExtensions error bubbles up", func(t *testing.T) {
		wantErr := errors.New("boom")
		srv := NewEgressExtensionXDSServer(&fakeEgressExtensionClient{
			list: func(context.Context, *ateapi.ListEgressExtensionsRequest) (*ateapi.ListEgressExtensionsResponse, error) {
				return nil, wantErr
			},
		})
		if err := srv.SyncOnce(context.Background()); !errors.Is(err, wantErr) {
			t.Fatalf("SyncOnce error = %v, want %v", err, wantErr)
		}
	})
}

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
	"cmp"
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"slices"
	"strconv"
	"sync"
	"time"

	clusterv3 "github.com/envoyproxy/go-control-plane/envoy/config/cluster/v3"
	mutationrulesv3 "github.com/envoyproxy/go-control-plane/envoy/config/common/mutation_rules/v3"
	corev3 "github.com/envoyproxy/go-control-plane/envoy/config/core/v3"
	endpointv3 "github.com/envoyproxy/go-control-plane/envoy/config/endpoint/v3"
	extprocv3filter "github.com/envoyproxy/go-control-plane/envoy/extensions/filters/http/ext_proc/v3"
	headermutationv3 "github.com/envoyproxy/go-control-plane/envoy/extensions/filters/http/header_mutation/v3"
	tlsv3 "github.com/envoyproxy/go-control-plane/envoy/extensions/transport_sockets/tls/v3"
	httpv3 "github.com/envoyproxy/go-control-plane/envoy/extensions/upstreams/http/v3"
	clustergrpc "github.com/envoyproxy/go-control-plane/envoy/service/cluster/v3"
	discoverygrpc "github.com/envoyproxy/go-control-plane/envoy/service/discovery/v3"
	extensiongrpc "github.com/envoyproxy/go-control-plane/envoy/service/extension/v3"
	matcherv3 "github.com/envoyproxy/go-control-plane/envoy/type/matcher/v3"
	"github.com/envoyproxy/go-control-plane/pkg/cache/types"
	cachev3 "github.com/envoyproxy/go-control-plane/pkg/cache/v3"
	resourcev3 "github.com/envoyproxy/go-control-plane/pkg/resource/v3"
	serverv3 "github.com/envoyproxy/go-control-plane/pkg/server/v3"
	"go.opentelemetry.io/contrib/instrumentation/google.golang.org/grpc/otelgrpc"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/wrapperspb"

	"go.ate.dev/substrate/api/ateapi/v1"
	"go.ate.dev/substrate/cmd/atenet/internal/router/extproc"
)

const (
	// EgressXDSNodeID matches the node id configured on the atenet-egress Envoy.
	EgressXDSNodeID = "atenet-egress"
	// EgressXDSClusterName is the static bootstrap cluster Envoy uses to dial
	// the egress extension xDS server.
	EgressXDSClusterName = "egress_xds"
	// EgressExtensionEnforceSlot is the ECDS filter slot name for the active
	// Enforce EgressExtension.
	EgressExtensionEnforceSlot = "egress_extension_enforce"
	// EgressExtensionObserveSlot is the ECDS filter slot name for the active
	// Observe EgressExtension.
	EgressExtensionObserveSlot = "egress_extension_observe"

	defaultEgressExtensionSyncInterval = 2 * time.Second

	egressExtensionClusterPrefix = "egress_ext_"
	egressExtensionListPageSize  = 100
	egressExtensionListMaxPages  = 100

	egressExtensionConnectTimeout = time.Second

	egressExtensionClientCertSDSName = "podidentity_client_cert"
	egressExtensionClientCertSDSPath = "/etc/envoy/sds-podidentity-cert.yaml"
	egressExtensionValidationSDSName = "servicedns_validation_context"
	egressExtensionValidationSDSPath = "/etc/envoy/sds-servicedns-validation.yaml"
)

// EgressExtensionXDSOption configures an EgressExtensionXDSServer.
type EgressExtensionXDSOption func(*EgressExtensionXDSServer)

// WithEgressExtensionSyncInterval overrides the polling interval used by
// RunSyncLoop. Non-positive durations leave the default unchanged.
func WithEgressExtensionSyncInterval(d time.Duration) EgressExtensionXDSOption {
	return func(s *EgressExtensionXDSServer) {
		if d > 0 {
			s.syncInterval = d
		}
	}
}

// WithEgressExtensionEndpointResolver overrides how each EgressExtension's
// upstream host, port, and TLS mode are derived for its CDS cluster.
func WithEgressExtensionEndpointResolver(resolver func(*ateapi.EgressExtension) (host string, port uint32, tlsEnabled bool)) EgressExtensionXDSOption {
	return func(s *EgressExtensionXDSServer) {
		if resolver != nil {
			s.endpointResolver = resolver
		}
	}
}

// EgressExtensionXDSServer serves dynamic CDS and ECDS snapshots for the Envoy
// atenet-egress dataplane, polling ateapi for registered EgressExtensions.
type EgressExtensionXDSServer struct {
	apiClient        ateapi.ControlClient
	snapshot         cachev3.SnapshotCache
	srv              serverv3.Server
	versionEpoch     string
	syncInterval     time.Duration
	endpointResolver func(*ateapi.EgressExtension) (host string, port uint32, tlsEnabled bool)

	mu               sync.Mutex
	versionCount     int64
	published        bool
	lastEnforce      *ateapi.EgressExtension
	lastObserve      *ateapi.EgressExtension
	lastEnforceCount int
	lastObserveCount int
}

// NewEgressExtensionXDSServer constructs a CDS/ECDS xDS server backed by
// apiClient. Call UpdateExtensions at least once before Serve.
func NewEgressExtensionXDSServer(apiClient ateapi.ControlClient, opts ...EgressExtensionXDSOption) *EgressExtensionXDSServer {
	// ads=false lets Envoy's separate per-slot ECDS subscriptions resolve
	// independently instead of stalling until one request names every slot.
	cache := cachev3.NewSnapshotCache(false, cachev3.IDHash{}, nil)
	srv := serverv3.NewServer(context.Background(), cache, nil)

	s := &EgressExtensionXDSServer{
		apiClient:        apiClient,
		snapshot:         cache,
		srv:              srv,
		versionEpoch:     strconv.FormatInt(time.Now().Unix(), 10) + "-" + rand.Text()[:8],
		syncInterval:     defaultEgressExtensionSyncInterval,
		endpointResolver: defaultEgressExtensionEndpointResolver,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(s)
		}
	}
	return s
}

func defaultEgressExtensionEndpointResolver(ext *ateapi.EgressExtension) (string, uint32, bool) {
	svc := ext.Service
	return fmt.Sprintf("%s.%s.svc.cluster.local", svc.Name, svc.Namespace), uint32(svc.Port), true
}

// Serve runs the xDS gRPC server on lis until ctx is canceled or Serve fails.
func (s *EgressExtensionXDSServer) Serve(ctx context.Context, lis net.Listener) error {
	grpcServer := grpc.NewServer(
		grpc.StatsHandler(otelgrpc.NewServerHandler()),
	)
	clustergrpc.RegisterClusterDiscoveryServiceServer(grpcServer, s.srv)
	extensiongrpc.RegisterExtensionConfigDiscoveryServiceServer(grpcServer, s.srv)
	discoverygrpc.RegisterAggregatedDiscoveryServiceServer(grpcServer, s.srv)

	errChan := make(chan error, 1)
	go func() {
		if err := grpcServer.Serve(lis); err != nil && !errors.Is(err, grpc.ErrServerStopped) {
			errChan <- err
		}
	}()

	select {
	case <-ctx.Done():
		// Hard stop: xDS streams stay open for Envoy's lifetime, so
		// GracefulStop would block until Envoy exits.
		grpcServer.Stop()
		return nil
	case err := <-errChan:
		return err
	}
}

// UpdateExtensions selects at most one Enforce and one Observe extension from
// exts (lexicographically first by metadata.name) and publishes a new CDS+ECDS
// snapshot when the selection changes or no snapshot has been published yet.
func (s *EgressExtensionXDSServer) UpdateExtensions(ctx context.Context, exts []*ateapi.EgressExtension) (bool, error) {
	sorted := slices.Clone(exts)
	seenNames := make(map[string]struct{}, len(sorted))
	for _, ext := range sorted {
		if err := validateEgressExtension(ext); err != nil {
			return false, err
		}
		if _, dup := seenNames[ext.Metadata.Name]; dup {
			return false, fmt.Errorf("duplicate egress extension name %q", ext.Metadata.Name)
		}
		seenNames[ext.Metadata.Name] = struct{}{}
	}
	slices.SortFunc(sorted, func(a, b *ateapi.EgressExtension) int {
		return cmp.Compare(a.Metadata.Name, b.Metadata.Name)
	})

	var selectedEnforce, selectedObserve *ateapi.EgressExtension
	var enforceCount, observeCount int
	for _, ext := range sorted {
		if ext.Enforce != nil {
			enforceCount++
			if selectedEnforce == nil {
				selectedEnforce = ext
			}
		} else if ext.Observe != nil {
			observeCount++
			if selectedObserve == nil {
				selectedObserve = ext
			}
		}
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	if enforceCount > 1 && (enforceCount != s.lastEnforceCount || !egressExtensionEqual(s.lastEnforce, selectedEnforce)) {
		slog.WarnContext(ctx, "multiple enforce egress extensions registered; applying only the first because per-destination routing is not active yet",
			slog.String("selected", selectedEnforce.Metadata.Name),
			slog.Int("count", enforceCount))
	}
	if observeCount > 1 && (observeCount != s.lastObserveCount || !egressExtensionEqual(s.lastObserve, selectedObserve)) {
		slog.WarnContext(ctx, "multiple observe egress extensions registered; applying only the first because per-destination routing is not active yet",
			slog.String("selected", selectedObserve.Metadata.Name),
			slog.Int("count", observeCount))
	}

	if s.published && egressExtensionEqual(s.lastEnforce, selectedEnforce) && egressExtensionEqual(s.lastObserve, selectedObserve) {
		s.lastEnforceCount = enforceCount
		s.lastObserveCount = observeCount
		return false, nil
	}

	var clusters []types.Resource
	if selectedEnforce != nil {
		c, err := s.buildExtensionCluster(selectedEnforce)
		if err != nil {
			return false, fmt.Errorf("building cluster for enforce extension %q: %w", selectedEnforce.Metadata.Name, err)
		}
		clusters = append(clusters, c)
	}
	if selectedObserve != nil {
		c, err := s.buildExtensionCluster(selectedObserve)
		if err != nil {
			return false, fmt.Errorf("building cluster for observe extension %q: %w", selectedObserve.Metadata.Name, err)
		}
		clusters = append(clusters, c)
	}

	enforceSlot, err := buildEnforceSlotConfig(selectedEnforce)
	if err != nil {
		return false, fmt.Errorf("building %s ECDS config: %w", EgressExtensionEnforceSlot, err)
	}
	observeSlot, err := buildObserveSlotConfig(selectedObserve)
	if err != nil {
		return false, fmt.Errorf("building %s ECDS config: %w", EgressExtensionObserveSlot, err)
	}

	nextVersion := s.versionCount + 1
	ver := s.versionEpoch + "-" + strconv.FormatInt(nextVersion, 10)
	snapshot, err := cachev3.NewSnapshot(ver, map[resourcev3.Type][]types.Resource{
		resourcev3.ClusterType:         clusters,
		resourcev3.ExtensionConfigType: {enforceSlot, observeSlot},
	})
	if err != nil {
		return false, fmt.Errorf("building egress extension xDS snapshot: %w", err)
	}
	if err := snapshot.Consistent(); err != nil {
		return false, fmt.Errorf("egress extension xDS snapshot failed consistency check: %w", err)
	}
	if err := s.snapshot.SetSnapshot(ctx, EgressXDSNodeID, snapshot); err != nil {
		return false, fmt.Errorf("publishing egress extension xDS snapshot: %w", err)
	}

	s.versionCount = nextVersion
	s.published = true
	s.lastEnforce = proto.CloneOf(selectedEnforce)
	s.lastObserve = proto.CloneOf(selectedObserve)
	s.lastEnforceCount = enforceCount
	s.lastObserveCount = observeCount

	slog.InfoContext(ctx, "updated egress extension xDS snapshot",
		slog.String("version", ver),
		slog.String("enforce", extensionName(selectedEnforce)),
		slog.String("observe", extensionName(selectedObserve)))
	return true, nil
}

// SyncOnce lists all registered EgressExtensions from ateapi across pages and
// applies them via UpdateExtensions.
func (s *EgressExtensionXDSServer) SyncOnce(ctx context.Context) error {
	if s.apiClient == nil {
		return errors.New("egress extension sync requires an ateapi client")
	}

	var exts []*ateapi.EgressExtension
	var pageToken string
	for range egressExtensionListMaxPages {
		resp, err := s.apiClient.ListEgressExtensions(ctx, &ateapi.ListEgressExtensionsRequest{
			Options: &ateapi.ListOptions{
				PageSize:  egressExtensionListPageSize,
				PageToken: pageToken,
			},
		})
		if err != nil {
			return fmt.Errorf("listing egress extensions: %w", err)
		}
		exts = append(exts, resp.GetEgressExtensions()...)
		pageToken = resp.GetNextPageToken()
		if pageToken == "" {
			_, err := s.UpdateExtensions(ctx, exts)
			return err
		}
	}
	return fmt.Errorf("listing egress extensions exceeded %d pages", egressExtensionListMaxPages)
}

// RunSyncLoop runs SyncOnce immediately and repeats on the configured interval
// until ctx is canceled. Sync errors are logged while retaining the last good
// snapshot.
func (s *EgressExtensionXDSServer) RunSyncLoop(ctx context.Context) error {
	if err := s.SyncOnce(ctx); err != nil && ctx.Err() == nil {
		slog.WarnContext(ctx, "egress extension sync failed; retaining last snapshot", slog.Any("err", err))
	}

	ticker := time.NewTicker(s.syncInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
			if err := s.SyncOnce(ctx); err != nil && ctx.Err() == nil {
				slog.WarnContext(ctx, "egress extension sync failed; retaining last snapshot", slog.Any("err", err))
			}
		}
	}
}

func validateEgressExtension(ext *ateapi.EgressExtension) error {
	if ext == nil {
		return errors.New("egress extension is nil")
	}
	if ext.Metadata == nil || ext.Metadata.Name == "" {
		return errors.New("egress extension metadata.name is required")
	}
	name := ext.Metadata.Name
	if ext.Service == nil {
		return fmt.Errorf("egress extension %q service is required", name)
	}
	if ext.Service.Namespace == "" || ext.Service.Name == "" {
		return fmt.Errorf("egress extension %q service namespace and name are required", name)
	}
	if ext.Service.Port <= 0 || ext.Service.Port > 65535 {
		return fmt.Errorf("egress extension %q has invalid service port %d", name, ext.Service.Port)
	}
	if (ext.Enforce == nil) == (ext.Observe == nil) {
		return fmt.Errorf("egress extension %q must set exactly one of enforce or observe", name)
	}
	if ext.Enforce != nil {
		if ext.Enforce.MessageTimeoutMillis <= 0 {
			return fmt.Errorf("egress extension %q enforce.message_timeout_millis must be positive, got %d", name, ext.Enforce.MessageTimeoutMillis)
		}
		switch ext.Enforce.RequestBody {
		case ateapi.RequestBodyMode_REQUEST_BODY_MODE_UNSPECIFIED, ateapi.RequestBodyMode_REQUEST_BODY_MODE_BUFFERED:
		default:
			return fmt.Errorf("egress extension %q has unsupported enforce.request_body %v", name, ext.Enforce.RequestBody)
		}
		switch ext.Enforce.ResponseBody {
		case ateapi.ResponseBodyMode_RESPONSE_BODY_MODE_UNSPECIFIED, ateapi.ResponseBodyMode_RESPONSE_BODY_MODE_STREAMED:
		default:
			return fmt.Errorf("egress extension %q has unsupported enforce.response_body %v", name, ext.Enforce.ResponseBody)
		}
	}
	if ext.Observe != nil {
		switch ext.Observe.ResponseBody {
		case ateapi.ResponseBodyMode_RESPONSE_BODY_MODE_UNSPECIFIED, ateapi.ResponseBodyMode_RESPONSE_BODY_MODE_STREAMED:
		default:
			return fmt.Errorf("egress extension %q has unsupported observe.response_body %v", name, ext.Observe.ResponseBody)
		}
	}
	return nil
}

func egressExtensionClusterName(name string) string {
	return egressExtensionClusterPrefix + name
}

func (s *EgressExtensionXDSServer) buildExtensionCluster(ext *ateapi.EgressExtension) (*clusterv3.Cluster, error) {
	host, port, tlsEnabled := s.endpointResolver(ext)
	if host == "" || port == 0 || port > 65535 {
		return nil, fmt.Errorf("resolved invalid endpoint %q:%d", host, port)
	}

	clusterName := egressExtensionClusterName(ext.Metadata.Name)
	discoveryType := clusterv3.Cluster_STRICT_DNS
	if net.ParseIP(host) != nil {
		discoveryType = clusterv3.Cluster_STATIC
	}

	httpOpts, err := anypb.New(&httpv3.HttpProtocolOptions{
		UpstreamProtocolOptions: &httpv3.HttpProtocolOptions_ExplicitHttpConfig_{
			ExplicitHttpConfig: &httpv3.HttpProtocolOptions_ExplicitHttpConfig{
				ProtocolConfig: &httpv3.HttpProtocolOptions_ExplicitHttpConfig_Http2ProtocolOptions{
					Http2ProtocolOptions: &corev3.Http2ProtocolOptions{},
				},
			},
		},
	})
	if err != nil {
		return nil, fmt.Errorf("marshaling HttpProtocolOptions: %w", err)
	}

	cluster := &clusterv3.Cluster{
		Name:           clusterName,
		ConnectTimeout: durationpb.New(egressExtensionConnectTimeout),
		ClusterDiscoveryType: &clusterv3.Cluster_Type{
			Type: discoveryType,
		},
		LbPolicy: clusterv3.Cluster_ROUND_ROBIN,
		LoadAssignment: &endpointv3.ClusterLoadAssignment{
			ClusterName: clusterName,
			Endpoints: []*endpointv3.LocalityLbEndpoints{
				{
					LbEndpoints: []*endpointv3.LbEndpoint{
						{
							HostIdentifier: &endpointv3.LbEndpoint_Endpoint{
								Endpoint: &endpointv3.Endpoint{
									Address: &corev3.Address{
										Address: &corev3.Address_SocketAddress{
											SocketAddress: &corev3.SocketAddress{
												Address: host,
												PortSpecifier: &corev3.SocketAddress_PortValue{
													PortValue: port,
												},
											},
										},
									},
								},
							},
						},
					},
				},
			},
		},
		TypedExtensionProtocolOptions: map[string]*anypb.Any{
			httpProtocolOptionsName: httpOpts,
		},
	}

	if tlsEnabled {
		ts, err := buildExtensionUpstreamTLS(ext.Service)
		if err != nil {
			return nil, err
		}
		cluster.TransportSocket = ts
	}

	return cluster, nil
}

func buildExtensionUpstreamTLS(svc *ateapi.EgressExtensionService) (*corev3.TransportSocket, error) {
	serverName := fmt.Sprintf("%s.%s.svc", svc.Name, svc.Namespace)
	upstreamTLS := &tlsv3.UpstreamTlsContext{
		Sni: serverName,
		CommonTlsContext: &tlsv3.CommonTlsContext{
			TlsParams: &tlsv3.TlsParameters{
				TlsMinimumProtocolVersion: tlsv3.TlsParameters_TLSv1_3,
				TlsMaximumProtocolVersion: tlsv3.TlsParameters_TLSv1_3,
			},
			TlsCertificateSdsSecretConfigs: []*tlsv3.SdsSecretConfig{
				{
					Name:      egressExtensionClientCertSDSName,
					SdsConfig: pathSDSConfigSource(egressExtensionClientCertSDSPath),
				},
			},
			ValidationContextType: &tlsv3.CommonTlsContext_CombinedValidationContext{
				CombinedValidationContext: &tlsv3.CommonTlsContext_CombinedCertificateValidationContext{
					DefaultValidationContext: &tlsv3.CertificateValidationContext{
						MatchTypedSubjectAltNames: []*tlsv3.SubjectAltNameMatcher{
							{
								SanType: tlsv3.SubjectAltNameMatcher_DNS,
								Matcher: &matcherv3.StringMatcher{
									MatchPattern: &matcherv3.StringMatcher_Exact{
										Exact: serverName,
									},
								},
							},
						},
					},
					ValidationContextSdsSecretConfig: &tlsv3.SdsSecretConfig{
						Name:      egressExtensionValidationSDSName,
						SdsConfig: pathSDSConfigSource(egressExtensionValidationSDSPath),
					},
				},
			},
		},
	}
	typedCfg, err := anypb.New(upstreamTLS)
	if err != nil {
		return nil, fmt.Errorf("marshaling UpstreamTlsContext: %w", err)
	}
	return &corev3.TransportSocket{
		Name: "envoy.transport_sockets.tls",
		ConfigType: &corev3.TransportSocket_TypedConfig{
			TypedConfig: typedCfg,
		},
	}, nil
}

func pathSDSConfigSource(path string) *corev3.ConfigSource {
	return &corev3.ConfigSource{
		ResourceApiVersion: corev3.ApiVersion_V3,
		ConfigSourceSpecifier: &corev3.ConfigSource_PathConfigSource{
			PathConfigSource: &corev3.PathConfigSource{
				Path: path,
			},
		},
	}
}

func buildEnforceSlotConfig(ext *ateapi.EgressExtension) (*corev3.TypedExtensionConfig, error) {
	if ext == nil {
		return buildInactiveSlotConfig(EgressExtensionEnforceSlot)
	}

	grantReqBody := ext.Enforce.RequestBody == ateapi.RequestBodyMode_REQUEST_BODY_MODE_BUFFERED
	grantRespBody := ext.Enforce.ResponseBody == ateapi.ResponseBodyMode_RESPONSE_BODY_MODE_STREAMED

	allowOverride := grantReqBody || grantRespBody
	var allowedModes []*extprocv3filter.ProcessingMode
	if grantReqBody {
		allowedModes = append(allowedModes, enforceOverrideMode(extprocv3filter.ProcessingMode_BUFFERED, extprocv3filter.ProcessingMode_NONE))
	}
	if grantRespBody {
		allowedModes = append(allowedModes, enforceOverrideMode(extprocv3filter.ProcessingMode_NONE, extprocv3filter.ProcessingMode_STREAMED))
	}
	if grantReqBody && grantRespBody {
		allowedModes = append(allowedModes, enforceOverrideMode(extprocv3filter.ProcessingMode_BUFFERED, extprocv3filter.ProcessingMode_STREAMED))
	}

	// Do not set grpc_service.timeout: it bounds the entire gRPC stream
	// lifetime rather than per-message replies, which would cut off streaming
	// responses. message_timeout bounds each reply separately.
	cfg := &extprocv3filter.ExternalProcessor{
		StatPrefix: EgressExtensionEnforceSlot,
		GrpcService: &corev3.GrpcService{
			TargetSpecifier: &corev3.GrpcService_EnvoyGrpc_{
				EnvoyGrpc: &corev3.GrpcService_EnvoyGrpc{
					ClusterName: egressExtensionClusterName(ext.Metadata.Name),
				},
			},
		},
		FailureModeAllow: false,
		MessageTimeout:   durationpb.New(time.Duration(ext.Enforce.MessageTimeoutMillis) * time.Millisecond),
		RequestAttributes: []string{
			extproc.ActorIdentityFilterStateAttribute,
			extproc.ActorUIDFilterStateAttribute,
		},
		ProcessingMode: &extprocv3filter.ProcessingMode{
			RequestHeaderMode:   extprocv3filter.ProcessingMode_SEND,
			ResponseHeaderMode:  extprocv3filter.ProcessingMode_SKIP,
			RequestBodyMode:     extprocv3filter.ProcessingMode_NONE,
			ResponseBodyMode:    extprocv3filter.ProcessingMode_NONE,
			RequestTrailerMode:  extprocv3filter.ProcessingMode_SKIP,
			ResponseTrailerMode: extprocv3filter.ProcessingMode_SKIP,
		},
		AllowModeOverride:    allowOverride,
		AllowedOverrideModes: allowedModes,
		RouteCacheAction:     extprocv3filter.ExternalProcessor_RETAIN,
		MutationRules:        egressExtensionMutationRules(),
		ForwardRules:         egressExtensionForwardRules(),
	}

	typedCfg, err := anypb.New(cfg)
	if err != nil {
		return nil, fmt.Errorf("marshaling enforce ExternalProcessor: %w", err)
	}
	return &corev3.TypedExtensionConfig{
		Name:        EgressExtensionEnforceSlot,
		TypedConfig: typedCfg,
	}, nil
}

// enforceOverrideMode builds an AllowedOverrideModes entry. Envoy inherits
// ResponseHeaderMode, RequestTrailerMode, and ResponseTrailerMode from
// ProcessingMode before comparing a mode_override reply against
// AllowedOverrideModes, so each entry must specify SKIP for all three.
func enforceOverrideMode(reqBody, respBody extprocv3filter.ProcessingMode_BodySendMode) *extprocv3filter.ProcessingMode {
	return &extprocv3filter.ProcessingMode{
		ResponseHeaderMode:  extprocv3filter.ProcessingMode_SKIP,
		RequestBodyMode:     reqBody,
		ResponseBodyMode:    respBody,
		RequestTrailerMode:  extprocv3filter.ProcessingMode_SKIP,
		ResponseTrailerMode: extprocv3filter.ProcessingMode_SKIP,
	}
}

func buildObserveSlotConfig(ext *ateapi.EgressExtension) (*corev3.TypedExtensionConfig, error) {
	if ext == nil {
		return buildInactiveSlotConfig(EgressExtensionObserveSlot)
	}

	respBodyMode := extprocv3filter.ProcessingMode_NONE
	if ext.Observe.ResponseBody == ateapi.ResponseBodyMode_RESPONSE_BODY_MODE_STREAMED {
		respBodyMode = extprocv3filter.ProcessingMode_STREAMED
	}

	cfg := &extprocv3filter.ExternalProcessor{
		StatPrefix: EgressExtensionObserveSlot,
		GrpcService: &corev3.GrpcService{
			TargetSpecifier: &corev3.GrpcService_EnvoyGrpc_{
				EnvoyGrpc: &corev3.GrpcService_EnvoyGrpc{
					ClusterName: egressExtensionClusterName(ext.Metadata.Name),
				},
			},
		},
		ObservabilityMode: true,
		FailureModeAllow:  true,
		RequestAttributes: []string{
			extproc.ActorIdentityFilterStateAttribute,
			extproc.ActorUIDFilterStateAttribute,
		},
		ProcessingMode: &extprocv3filter.ProcessingMode{
			RequestHeaderMode:   extprocv3filter.ProcessingMode_SEND,
			ResponseHeaderMode:  extprocv3filter.ProcessingMode_SEND,
			RequestBodyMode:     extprocv3filter.ProcessingMode_NONE,
			ResponseBodyMode:    respBodyMode,
			RequestTrailerMode:  extprocv3filter.ProcessingMode_SKIP,
			ResponseTrailerMode: extprocv3filter.ProcessingMode_SKIP,
		},
		RouteCacheAction: extprocv3filter.ExternalProcessor_RETAIN,
		MutationRules:    egressExtensionMutationRules(),
		ForwardRules:     egressExtensionForwardRules(),
	}

	typedCfg, err := anypb.New(cfg)
	if err != nil {
		return nil, fmt.Errorf("marshaling observe ExternalProcessor: %w", err)
	}
	return &corev3.TypedExtensionConfig{
		Name:        EgressExtensionObserveSlot,
		TypedConfig: typedCfg,
	}, nil
}

func buildInactiveSlotConfig(slotName string) (*corev3.TypedExtensionConfig, error) {
	typedCfg, err := anypb.New(&headermutationv3.HeaderMutation{})
	if err != nil {
		return nil, fmt.Errorf("marshaling inactive HeaderMutation: %w", err)
	}
	return &corev3.TypedExtensionConfig{
		Name:        slotName,
		TypedConfig: typedCfg,
	}, nil
}

func egressExtensionMutationRules() *mutationrulesv3.HeaderMutationRules {
	return &mutationrulesv3.HeaderMutationRules{
		DisallowAll:     wrapperspb.Bool(true),
		DisallowIsError: wrapperspb.Bool(true),
	}
}

func egressExtensionForwardRules() *extprocv3filter.HeaderForwardingRules {
	return &extprocv3filter.HeaderForwardingRules{
		DisallowedHeaders: &matcherv3.ListStringMatcher{
			Patterns: []*matcherv3.StringMatcher{
				{
					MatchPattern: &matcherv3.StringMatcher_Exact{Exact: "cookie"},
					IgnoreCase:   true,
				},
				{
					MatchPattern: &matcherv3.StringMatcher_Exact{Exact: "proxy-authorization"},
					IgnoreCase:   true,
				},
			},
		},
	}
}

func egressExtensionEqual(a, b *ateapi.EgressExtension) bool {
	if a == nil && b == nil {
		return true
	}
	if a == nil || b == nil {
		return false
	}
	return proto.Equal(a, b)
}

func extensionName(ext *ateapi.EgressExtension) string {
	if ext == nil || ext.Metadata == nil {
		return ""
	}
	return ext.Metadata.Name
}

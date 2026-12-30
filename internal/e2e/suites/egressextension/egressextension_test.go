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

// Package egressextension e2e-tests Envoy egress extensions registered through
// the EgressExtension API: extensions run after EgressPolicy checks and before
// credential injection, authenticate atenet-egress over mTLS with SPIFFE ID
// pinning, inspect buffered request bodies, and stop receiving traffic after
// deletion.
package egressextension

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/wait"
	"k8s.io/utils/ptr"

	"go.ate.dev/substrate/api/ateapi/v1"
	"go.ate.dev/substrate/internal/actoridjwt"
	"go.ate.dev/substrate/internal/ateclient"
	"go.ate.dev/substrate/internal/e2e"
	"go.ate.dev/substrate/internal/installdefaults"
	"go.ate.dev/substrate/internal/portforward"
	"go.ate.dev/substrate/internal/resources"
)

const (
	probeTemplate    = "probe"
	extRegName       = "e2e-egress-ext"
	deniedHost       = "denied.egressextension.invalid"
	placeholder      = "Bearer actor-placeholder"
	actorJWTHeader   = "X-Actor-Token"
	actorJWTAudience = "https://egressextension.invalid"
	actorJWTLifetime = 600

	podIdentityTrustDir  = "/run/podidentity.podcert.ate.dev"
	podIdentityTrustFile = podIdentityTrustDir + "/trust-bundle.pem"

	readNoteBody   = `{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"read_note"}}`
	deleteNoteBody = `{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"delete_note"}}`
)

var probeNamespace string

// echoServer is the origin the actor's allowed egress reaches over HTTPS and
// cleartext HTTP. testserver's /echoheaders echoes received headers and
// POST /fetch consumes the request body and returns 200.
var echoServer = e2e.ServiceDNSTLS(e2e.ServerPod{
	Name:       "echo",
	ImportPath: "go.ate.dev/substrate/internal/e2e/fixtures/testserver",
	Args:       []string{"http"},
})

type extensionObservation struct {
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

type fetchResponse struct {
	Status       string `json:"status"`
	Error        string `json:"error"`
	Body         string `json:"body"`
	TLSHandshake string `json:"tls_handshake"`
}

type echoedHeaders struct {
	Headers map[string]string `json:"headers"`
}

// TestActorEgressExtension verifies end-to-end Enforce EgressExtension behavior
// on Envoy atenet-egress:
//
//   - mTLS and ordering: atenet-egress authenticates with its podidentity cert
//     and calls the extension before actor_jwt header replacement. The
//     extension observes the actor's placeholder header plus verified actor
//     UID and SPIFFE identity, while the origin echoes the real minted JWT.
//   - buffered request body inspection: POST /fetch with read_note reaches the
//     origin (200), while delete_note is denied with 403 before the origin.
//   - EgressPolicy precedence: requests to denied.egressextension.invalid fail
//     before the extension and produce zero observations.
//   - dynamic removal: deleting the EgressExtension removes it via xDS so
//     subsequent requests bypass the extension with zero new observations.
//
// Locally on Kind:
//
//	go run ./cmd/ate-setup --kind deploy ate-system --preview=EgressExtensions
//	hack/setup-e2e-egress-tls-kind.sh
//	hack/run-e2e-kind.sh ./internal/e2e/suites/egressextension -v -args --no-color --preview=EgressExtensions
func TestActorEgressExtension(t *testing.T) {
	e2e.RequireEgressExtensions(t)
	if _, err := e2e.CheckEnv("KO_DOCKER_REPO"); err != nil {
		t.Fatalf("CheckEnv failed: %v", err)
	}
	ctx := context.Background()
	clients := e2e.GetClients()

	echo := e2e.DeployServerPod(t, ctx, echoServer)
	echoHost := echo.SvcName()

	egressSPIFFEID := installdefaults.SPIFFEID(e2e.SystemNamespace(), e2e.ResourceName(installdefaults.EgressServiceAccount))
	extSpec := e2e.ServiceDNSTLS(e2e.ServerPod{
		Name:       "egress-ext",
		ImportPath: "go.ate.dev/substrate/demos/egress/extension",
		Port:       80,
		TargetPort: 8080,
		TLSPort:    8443,
		// :8443 serves mTLS gRPC requiring atenet-egress's client cert, so probe
		// :8080 over TCP instead of HTTPS GET on :8443. The binary binds :8443
		// before :8080.
		TCPProbe: true,
		Args: []string{
			"--profile=e2e-guard",
			"--grpc-listen=:8443",
			"--client-ca=" + podIdentityTrustFile,
			"--allowed-spiffe-id=" + egressSPIFFEID,
			"--expect-header=" + actorJWTHeader + ":" + placeholder,
		},
		Volumes: []corev1.Volume{{
			Name: "podidentity-trust",
			VolumeSource: corev1.VolumeSource{Projected: &corev1.ProjectedVolumeSource{
				Sources: []corev1.VolumeProjection{{
					ClusterTrustBundle: &corev1.ClusterTrustBundleProjection{
						SignerName:    ptr.To("podidentity.podcert.ate.dev/identity"),
						LabelSelector: &metav1.LabelSelector{MatchLabels: map[string]string{"podcert.ate.dev/canarying": "live"}},
						Path:          "trust-bundle.pem",
					},
				}},
			}},
		}},
		VolumeMounts: []corev1.VolumeMount{{
			Name:      "podidentity-trust",
			MountPath: podIdentityTrustDir,
			ReadOnly:  true,
		}},
	})
	ext := e2e.DeployServerPod(t, ctx, extSpec)

	obsURL, stopObsPF := portForwardObservations(t, ctx, clients, ext)
	defer stopObsPF()

	probeNamespace, _ = e2e.DeployProbe(t, "egressextension", e2e.WithTrustBundle())

	const actorID = "probe-egressextension"
	createAndResumeActor(t, ctx, clients, actorID, echoHost)
	waitForActorState(t, ctx, clients, actorID, ateapi.ActorState_ACTOR_STATE_RUNNING)
	actor, err := clients.SubstrateAPI.GetActor(ctx, &ateapi.GetActorRequest{
		Actor: &ateapi.ObjectRef{Atespace: probeNamespace, Name: actorID},
	})
	if err != nil {
		t.Fatalf("GetActor %q: %v", actorID, err)
	}
	wantUID := actor.GetMetadata().GetUid()
	wantIdentity := resources.WorkerForActorSPIFFEID(resources.ActorRef{Atespace: probeNamespace, Name: actorID}).String()

	rc, err := e2e.NewRouterClient(t, ctx)
	if err != nil {
		t.Fatalf("NewRouterClient: %v", err)
	}
	defer rc.Close()

	// Remove any leftover registration from an interrupted run.
	if _, err := clients.SubstrateAPI.DeleteEgressExtension(ctx, &ateapi.DeleteEgressExtensionRequest{
		EgressExtension: &ateapi.ObjectRef{Name: extRegName},
	}); err != nil && status.Code(err) != codes.NotFound {
		t.Logf("removing leftover EgressExtension %q: %v", extRegName, err)
	}

	if _, err := clients.SubstrateAPI.CreateEgressExtension(ctx, &ateapi.CreateEgressExtensionRequest{
		EgressExtension: &ateapi.EgressExtension{
			Metadata: &ateapi.ResourceMetadata{Name: extRegName},
			Service: &ateapi.EgressExtensionService{
				Namespace: ext.Namespace,
				Name:      ext.Name,
				Port:      8443,
			},
			Enforce: &ateapi.EgressExtensionEnforce{
				MessageTimeoutMillis: 2000,
				RequestBody:          ateapi.RequestBodyMode_REQUEST_BODY_MODE_BUFFERED,
				ResponseBody:         ateapi.ResponseBodyMode_RESPONSE_BODY_MODE_STREAMED,
			},
		},
	}); err != nil {
		t.Fatalf("CreateEgressExtension %q: %v", extRegName, err)
	}
	t.Cleanup(func() {
		if _, err := clients.SubstrateAPI.DeleteEgressExtension(context.Background(), &ateapi.DeleteEgressExtensionRequest{
			EgressExtension: &ateapi.ObjectRef{Name: extRegName},
		}); err != nil && status.Code(err) != codes.NotFound {
			t.Logf("cleanup: DeleteEgressExtension %q: %v", extRegName, err)
		}
	})

	// Poll until atenet-egress pulls the EgressExtension via xDS and invokes it.
	waitForExtensionActive(t, ctx, rc, actorID, echoHost, obsURL, wantUID, wantIdentity)

	withPlaceholder := []string{"header=" + url.QueryEscape(actorJWTHeader+":"+placeholder)}
	legs := []struct {
		scheme string
		dial   string
	}{
		{"https", echo.TLSAddress()},
		{"http", echo.Address()},
	}

	for _, leg := range legs {
		t.Run("allowed_and_ordering/"+leg.scheme, func(t *testing.T) {
			beforeSeq := latestObservationSeq(fetchObservations(t, ctx, obsURL))
			origin := leg.scheme + "://" + echoHost + "/echoheaders"
			resp := probeFetch(t, ctx, rc, actorID, origin, withPlaceholder)
			echoed := assertEchoedHeaders(t, "allowed "+leg.scheme+" fetch", resp)
			checkActorJWT(t, echoed[actorJWTHeader], actor.GetMetadata())

			added := observationsSince(fetchObservations(t, ctx, obsURL), beforeSeq)
			if !hasObservation(added, func(o extensionObservation) bool {
				return o.Method == http.MethodGet &&
					o.Path == "/echoheaders" &&
					o.ActorUID == wantUID &&
					o.ActorIdentity == wantIdentity &&
					o.Outcome == "allow" &&
					o.ExpectedHeaderMatched
			}) {
				t.Errorf("extension observations %+v missing allow entry with expected_header_matched=true, actor_uid=%q, actor_identity=%q", added, wantUID, wantIdentity)
			}
		})

		t.Run("header_deny/"+leg.scheme, func(t *testing.T) {
			beforeSeq := latestObservationSeq(fetchObservations(t, ctx, obsURL))
			origin := leg.scheme + "://" + echoHost + "/deny"
			resp := probeFetch(t, ctx, rc, actorID, origin, withPlaceholder)
			if resp.Error != "" || resp.Status != "403" {
				t.Fatalf("GET %s = status %q error %q, want 403", origin, resp.Status, resp.Error)
			}
			added := observationsSince(fetchObservations(t, ctx, obsURL), beforeSeq)
			if !hasObservation(added, func(o extensionObservation) bool {
				return o.Method == http.MethodGet &&
					o.Path == "/deny" &&
					o.ActorUID == wantUID &&
					o.ActorIdentity == wantIdentity &&
					o.Outcome == "deny"
			}) {
				t.Errorf("extension observations %+v missing deny entry for /deny", added)
			}
		})

		t.Run("buffered_post/"+leg.scheme, func(t *testing.T) {
			origin := leg.scheme + "://" + echoHost + "/fetch"
			baseParams := []string{
				"method=POST",
				"header=" + url.QueryEscape("Content-Type:application/json"),
				"header=" + url.QueryEscape(actorJWTHeader+":"+placeholder),
			}

			beforeAllowSeq := latestObservationSeq(fetchObservations(t, ctx, obsURL))
			allowResp := probeFetch(t, ctx, rc, actorID, origin, append(slices.Clone(baseParams), "body="+url.QueryEscape(readNoteBody)))
			if allowResp.Error != "" || allowResp.Status != "200" {
				t.Fatalf("POST %s read_note = status %q error %q body %q, want 200", origin, allowResp.Status, allowResp.Error, allowResp.Body)
			}
			allowObs := observationsSince(fetchObservations(t, ctx, obsURL), beforeAllowSeq)
			if !hasObservation(allowObs, func(o extensionObservation) bool {
				return o.Method == http.MethodPost &&
					o.Path == "/fetch" &&
					o.ActorUID == wantUID &&
					o.ActorIdentity == wantIdentity &&
					o.Outcome == "allow" &&
					o.ExpectedHeaderMatched
			}) {
				t.Errorf("read_note observations %+v missing allow entry", allowObs)
			}

			beforeDenySeq := latestObservationSeq(fetchObservations(t, ctx, obsURL))
			denyResp := probeFetch(t, ctx, rc, actorID, origin, append(slices.Clone(baseParams), "body="+url.QueryEscape(deleteNoteBody)))
			if denyResp.Error != "" || denyResp.Status != "403" {
				t.Fatalf("POST %s delete_note = status %q error %q body %q, want 403", origin, denyResp.Status, denyResp.Error, denyResp.Body)
			}
			denyObs := observationsSince(fetchObservations(t, ctx, obsURL), beforeDenySeq)
			if !hasObservation(denyObs, func(o extensionObservation) bool {
				return o.Method == http.MethodPost &&
					o.Path == "/fetch" &&
					o.ActorUID == wantUID &&
					o.ActorIdentity == wantIdentity &&
					o.Outcome == "deny" &&
					o.ExpectedHeaderMatched
			}) {
				t.Errorf("delete_note observations %+v missing deny entry", denyObs)
			}
		})

		t.Run("egress_policy_denied/"+leg.scheme, func(t *testing.T) {
			beforeSeq := latestObservationSeq(fetchObservations(t, ctx, obsURL))
			origin := leg.scheme + "://" + deniedHost + "/"
			params := append(slices.Clone(withPlaceholder), "dial="+url.QueryEscape(leg.dial))
			resp := probeFetch(t, ctx, rc, actorID, origin, params)
			if resp.Status == "200" {
				t.Fatalf("fetch of denied host %s unexpectedly returned 200", origin)
			}
			if resp.Error == "" && resp.Status != "403" {
				t.Fatalf("fetch of denied host %s = status %q error %q, want 403 or transport refusal", origin, resp.Status, resp.Error)
			}
			allObs := fetchObservations(t, ctx, obsURL)
			if added := observationsSince(allObs, beforeSeq); len(added) != 0 {
				t.Errorf("extension recorded %d new observations for denied host %s: %+v", len(added), origin, added)
			}
			for _, o := range allObs {
				if strings.Contains(o.Authority, deniedHost) {
					t.Errorf("extension observed denied host %q: %+v", deniedHost, o)
				}
			}
		})
	}

	t.Run("delete_bypasses_extension", func(t *testing.T) {
		if _, err := clients.SubstrateAPI.DeleteEgressExtension(ctx, &ateapi.DeleteEgressExtensionRequest{
			EgressExtension: &ateapi.ObjectRef{Name: extRegName},
		}); err != nil {
			t.Fatalf("DeleteEgressExtension %q: %v", extRegName, err)
		}

		waitForExtensionBypassed(t, ctx, rc, actorID, echoHost, obsURL, actor.GetMetadata(), withPlaceholder)

		for _, leg := range legs {
			beforeSeq := latestObservationSeq(fetchObservations(t, ctx, obsURL))
			origin := leg.scheme + "://" + echoHost + "/echoheaders"
			echoed := assertEchoedHeaders(t, "post-delete "+leg.scheme+" fetch", probeFetch(t, ctx, rc, actorID, origin, withPlaceholder))
			checkActorJWT(t, echoed[actorJWTHeader], actor.GetMetadata())
			if added := observationsSince(fetchObservations(t, ctx, obsURL), beforeSeq); len(added) != 0 {
				t.Errorf("after deleting EgressExtension, %s fetch added %d observations: %+v", leg.scheme, len(added), added)
			}
		}
	})
}

func portForwardObservations(t *testing.T, ctx context.Context, clients *e2e.Clients, ext e2e.Server) (string, func()) {
	t.Helper()
	config, err := ateclient.LoadKubeConfig(e2e.KubeConfig, e2e.KubeContext)
	if err != nil {
		t.Fatalf("LoadKubeConfig: %v", err)
	}
	localPort, stop, err := portforward.ServicePortForward(ctx, config, clients.K8s, ext.Namespace, ext.Name, int32(ext.Port))
	if err != nil {
		t.Fatalf("port-forwarding to %s/%s:%d: %v", ext.Namespace, ext.Name, ext.Port, err)
	}
	return fmt.Sprintf("http://127.0.0.1:%d/observations", localPort), stop
}

func fetchObservations(t *testing.T, ctx context.Context, obsURL string) []extensionObservation {
	t.Helper()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, obsURL, nil)
	if err != nil {
		t.Fatalf("creating observations request: %v", err)
	}
	client := &http.Client{Timeout: 10 * time.Second}
	resp, err := client.Do(req)
	if err != nil {
		t.Fatalf("GET %s: %v", obsURL, err)
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("reading %s: %v", obsURL, err)
	}
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("GET %s status %d, body %q", obsURL, resp.StatusCode, body)
	}
	var obs []extensionObservation
	if err := json.Unmarshal(body, &obs); err != nil {
		t.Fatalf("decoding %s: %v (body %q)", obsURL, err, body)
	}
	return obs
}

func latestObservationSeq(obs []extensionObservation) uint64 {
	if len(obs) == 0 {
		return 0
	}
	return obs[len(obs)-1].Seq
}

func observationsSince(obs []extensionObservation, afterSeq uint64) []extensionObservation {
	var added []extensionObservation
	for _, o := range obs {
		if o.Seq > afterSeq {
			added = append(added, o)
		}
	}
	return added
}

func hasObservation(obs []extensionObservation, match func(extensionObservation) bool) bool {
	for _, o := range obs {
		if match(o) {
			return true
		}
	}
	return false
}

func waitForExtensionActive(t *testing.T, ctx context.Context, rc *e2e.RouterClient, actorID, echoHost, obsURL, wantUID, wantIdentity string) {
	t.Helper()
	origin := "https://" + echoHost + "/healthz"
	var lastResp fetchResponse
	var lastObs []extensionObservation
	err := wait.PollUntilContextTimeout(ctx, 500*time.Millisecond, 90*time.Second, true, func(ctx context.Context) (bool, error) {
		beforeSeq := latestObservationSeq(fetchObservations(t, ctx, obsURL))
		lastResp = probeFetch(t, ctx, rc, actorID, origin, nil)
		if lastResp.Error != "" || lastResp.Status != "200" {
			return false, nil
		}
		lastObs = observationsSince(fetchObservations(t, ctx, obsURL), beforeSeq)
		return hasObservation(lastObs, func(o extensionObservation) bool {
			return o.Method == http.MethodGet &&
				o.Path == "/healthz" &&
				o.ActorUID == wantUID &&
				o.ActorIdentity == wantIdentity &&
				o.Outcome == "allow"
		}), nil
	})
	if err != nil {
		t.Fatalf("timed out waiting for atenet-egress to invoke EgressExtension %q (last fetch=%+v, last obs=%+v): %v", extRegName, lastResp, lastObs, err)
	}
}

func waitForExtensionBypassed(t *testing.T, ctx context.Context, rc *e2e.RouterClient, actorID, echoHost, obsURL string, actorMeta *ateapi.ResourceMetadata, withPlaceholder []string) {
	t.Helper()
	origin := "https://" + echoHost + "/echoheaders"
	var lastResp fetchResponse
	var lastDelta int
	err := wait.PollUntilContextTimeout(ctx, 500*time.Millisecond, 60*time.Second, true, func(ctx context.Context) (bool, error) {
		beforeSeq := latestObservationSeq(fetchObservations(t, ctx, obsURL))
		lastResp = probeFetch(t, ctx, rc, actorID, origin, withPlaceholder)
		if lastResp.Error != "" || lastResp.Status != "200" {
			return false, nil
		}
		lastDelta = len(observationsSince(fetchObservations(t, ctx, obsURL), beforeSeq))
		if lastDelta != 0 {
			return false, nil
		}
		echoed := decodeEchoedHeaders(t, "post-delete poll", lastResp.Body)
		if echoed[actorJWTHeader] == "" || echoed[actorJWTHeader] == placeholder {
			return false, nil
		}
		return true, nil
	})
	if err != nil {
		t.Fatalf("timed out waiting for deleted EgressExtension %q to be bypassed (last fetch=%+v, last obs delta=%d): %v", extRegName, lastResp, lastDelta, err)
	}
	checkActorJWT(t, decodeEchoedHeaders(t, "post-delete verify", lastResp.Body)[actorJWTHeader], actorMeta)
}

func decodeEchoedHeaders(t *testing.T, step, body string) map[string]string {
	t.Helper()
	var echoed echoedHeaders
	if err := json.Unmarshal([]byte(body), &echoed); err != nil {
		t.Fatalf("%s: decoding the echo origin's body: %v (body %q)", step, err, body)
	}
	return echoed.Headers
}

func assertEchoedHeaders(t *testing.T, step string, resp fetchResponse) map[string]string {
	t.Helper()
	if resp.Error != "" {
		t.Fatalf("%s: fetch through atenet-egress failed: %s", step, resp.Error)
	}
	if resp.Status != "200" {
		t.Fatalf("%s: status %s, want 200 (body %q)", step, resp.Status, resp.Body)
	}
	return decodeEchoedHeaders(t, step, resp.Body)
}

func checkActorJWT(t *testing.T, jwt string, actor *ateapi.ResourceMetadata) {
	t.Helper()
	parts := strings.Split(jwt, ".")
	if len(parts) != 3 {
		t.Errorf("upstream received %s %q, want an actor JWT", actorJWTHeader, jwt)
		return
	}
	payload, err := base64.RawURLEncoding.DecodeString(parts[1])
	if err != nil {
		t.Errorf("decoding the actor JWT payload: %v", err)
		return
	}
	var claims actoridjwt.WireClaims
	if err := json.Unmarshal(payload, &claims); err != nil {
		t.Errorf("decoding the actor JWT claims: %v (payload %s)", err, payload)
		return
	}
	var aud []string
	if err := json.Unmarshal(claims.Audiences, &aud); err != nil {
		t.Errorf("decoding the actor JWT aud claim: %v (payload %s)", err, payload)
	}
	if want := "actor/" + actor.GetAtespace() + "/" + actor.GetName(); claims.Subject != want {
		t.Errorf("actor JWT sub is %q, want %q", claims.Subject, want)
	}
	if !slices.Equal(aud, []string{actorJWTAudience}) {
		t.Errorf("actor JWT aud is %q, want [%q]", aud, actorJWTAudience)
	}
	if got := claims.Expiration - claims.IssuedAt; got != actorJWTLifetime {
		t.Errorf("actor JWT lives %vs (exp - iat), want %ds", got, actorJWTLifetime)
	}
	want := actoridjwt.WireSubstrateClaims{Atespace: actor.GetAtespace(), ActorName: actor.GetName(), ActorUID: actor.GetUid()}
	if kind, got, ok := claims.Substrate(); !ok || kind != actoridjwt.KindActor || *got != want {
		t.Errorf("actor JWT payload is %s, want only an actor.ate.dev claim of %+v", payload, want)
	}
}

func probeFetch(t *testing.T, ctx context.Context, rc *e2e.RouterClient, id, origin string, extraParams []string) fetchResponse {
	t.Helper()
	path := "/fetch?roots=bundle&url=" + url.QueryEscape(origin)
	for _, p := range extraParams {
		path += "&" + p
	}
	ref := resources.ActorRef{Atespace: probeNamespace, Name: id}

	var out fetchResponse
	var lastStatus int
	var lastBody []byte
	err := wait.PollUntilContextTimeout(ctx, 500*time.Millisecond, 30*time.Second, true, func(ctx context.Context) (bool, error) {
		resp, err := rc.Get(ctx, ref, path)
		if err != nil {
			return false, fmt.Errorf("GET %s for %q: %w", path, id, err)
		}
		body, readErr := io.ReadAll(resp.Body)
		resp.Body.Close()
		if readErr != nil {
			return false, fmt.Errorf("reading %s response for %q: %w", path, id, readErr)
		}
		lastStatus, lastBody = resp.StatusCode, body
		if resp.StatusCode != http.StatusOK {
			return false, nil
		}
		if err := json.Unmarshal(body, &out); err != nil {
			return false, fmt.Errorf("decoding %s response for %q: %w (body %q)", path, id, err, body)
		}
		return true, nil
	})
	if err != nil {
		t.Fatalf("GET %s for %q failed (last status %d, body %q): %v", path, id, lastStatus, lastBody, err)
	}
	return out
}

func createAndResumeActor(t *testing.T, ctx context.Context, clients *e2e.Clients, id, echoHost string) {
	t.Helper()
	echoHosts := []string{echoHost, echoHost + ".cluster.local"}
	httpsRule := e2e.EgressAllowHTTPS(echoHosts...)
	httpRule := e2e.EgressAllowHTTP(echoHosts...)
	effects := &ateapi.HttpRuleEffects{
		ReplaceHeaders: []*ateapi.CredentialHeader{{
			Header: actorJWTHeader,
			ActorJwt: &ateapi.ActorJwtSource{
				Audiences:         []string{actorJWTAudience},
				ExpirationSeconds: actorJWTLifetime,
			},
		}},
	}
	httpsRule.Https.Effects = effects
	httpRule.Http.Effects = effects

	ref := &ateapi.ObjectRef{Atespace: probeNamespace, Name: id}
	if _, err := clients.SubstrateAPI.SuspendActor(ctx, &ateapi.SuspendActorRequest{Actor: ref}); err != nil && status.Code(err) != codes.NotFound {
		t.Logf("removing leftover actor %q: SuspendActor: %v", id, err)
	}
	if _, err := clients.SubstrateAPI.DeleteActor(ctx, &ateapi.DeleteActorRequest{Actor: ref}); err != nil && status.Code(err) != codes.NotFound {
		t.Logf("removing leftover actor %q: DeleteActor: %v", id, err)
	}
	if _, err := clients.SubstrateAPI.CreateActor(ctx, &ateapi.CreateActorRequest{Actor: &ateapi.Actor{
		Metadata:      &ateapi.ResourceMetadata{Atespace: probeNamespace, Name: id},
		ActorTemplate: &ateapi.ObjectRef{Atespace: probeNamespace, Name: probeTemplate},
	}}); err != nil {
		t.Fatalf("CreateActor %q: %v", id, err)
	}
	t.Cleanup(func() {
		if _, err := clients.SubstrateAPI.SuspendActor(context.Background(), &ateapi.SuspendActorRequest{Actor: ref}); err != nil {
			t.Logf("cleanup: SuspendActor %q: %v", id, err)
		}
		if _, err := clients.SubstrateAPI.DeleteActor(context.Background(), &ateapi.DeleteActorRequest{Actor: ref}); err != nil {
			t.Logf("cleanup: DeleteActor %q: %v", id, err)
		}
	})
	e2e.EnsureEgressPolicy(t, ctx, clients, ref, httpsRule, httpRule)

	if _, err := clients.SubstrateAPI.ResumeActor(ctx, &ateapi.ResumeActorRequest{Actor: ref}); err != nil {
		t.Fatalf("ResumeActor %q: %v", id, err)
	}
}

func waitForActorState(t *testing.T, ctx context.Context, clients *e2e.Clients, actorName string, want ateapi.ActorState) {
	t.Helper()
	err := wait.PollUntilContextTimeout(ctx, 500*time.Millisecond, 60*time.Second, true, func(ctx context.Context) (bool, error) {
		resp, err := clients.SubstrateAPI.GetActor(ctx, &ateapi.GetActorRequest{
			Actor: &ateapi.ObjectRef{Atespace: probeNamespace, Name: actorName},
		})
		return err == nil && resp.GetStatus().GetState() == want, nil
	})
	if err != nil {
		t.Fatalf("timed out waiting for actor %q to reach state %v: %v", actorName, want, err)
	}
}

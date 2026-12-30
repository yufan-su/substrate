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

package functionaltest

import (
	"testing"

	"github.com/google/go-cmp/cmp"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/testing/protocmp"

	"go.ate.dev/substrate/api/ateapi/v1"
	"go.ate.dev/substrate/cmd/ateapi/internal/functionaltest/harness"
	"go.ate.dev/substrate/internal/preview"
)

// With the server gate off, an opted-in client gets a gate error when
// creating a policy, even if the referenced registration is missing.
func TestEgressExtensionPolicyServerGateDisabled(t *testing.T) {
	t.Parallel()
	h := harness.New(t, harness.WithPreviewClient())
	_, err := h.Control.CreateAtespaceEgressExtensionPolicy(t.Context(), &ateapi.CreateAtespaceEgressExtensionPolicyRequest{
		Atespace:              &ateapi.ObjectRef{Name: h.CreateAtespace("team-a")},
		EgressExtensionPolicy: extensionPolicy("guard"),
	})
	if !preview.IsGateDisabledError(err, preview.GateEgressExtensions) {
		t.Errorf("CreateAtespaceEgressExtensionPolicy(team-a) = %v, want EgressExtensions gate error", err)
	}
}

// An opted-in client can attach Enforce and Observe to the same destination
// and detach just Observe. Stale versions and UIDs fail with ABORTED.
// Without opt-in, a client can read and delete the policy but cannot create
// or update it. A bound extension cannot change endpoints or be deleted.
func TestEgressExtensionPolicyClientOptIn(t *testing.T) {
	t.Parallel()
	h := harness.New(t, harness.WithPreviewClient(), harness.WithPreviewServer(preview.GateEgressExtensions))
	ctx := t.Context()
	plain := h.ControlWithoutPreview()
	as := &ateapi.ObjectRef{Name: h.CreateAtespace("team-a")}
	guard := registerExtension(t, h, enforcer("guard"))
	registerExtension(t, h, &ateapi.EgressExtension{
		Metadata: &ateapi.ResourceMetadata{Name: "meter"},
		Service:  &ateapi.EgressExtensionService{Namespace: "extensions", Name: "meter", Port: 9000},
		Observe:  &ateapi.EgressExtensionObserve{ResponseBody: ateapi.ResponseBodyMode_RESPONSE_BODY_MODE_STREAMED},
	})
	create := &ateapi.CreateAtespaceEgressExtensionPolicyRequest{Atespace: as, EgressExtensionPolicy: extensionPolicy("guard", "meter")}
	if _, err := plain.CreateAtespaceEgressExtensionPolicy(ctx, create); status.Code(err) != codes.FailedPrecondition {
		t.Errorf("CreateAtespaceEgressExtensionPolicy(team-a) without opt-in = %v, want FailedPrecondition", err)
	}
	created, err := h.Control.CreateAtespaceEgressExtensionPolicy(ctx, create)
	if err != nil {
		t.Fatalf("CreateAtespaceEgressExtensionPolicy(team-a): %v", err)
	}
	if diff := cmp.Diff(extensionPolicy("guard", "meter"), created, protocmp.Transform(), ignoreCreatedMetadata); diff != "" {
		t.Fatalf("CreateAtespaceEgressExtensionPolicy(team-a) (-want +got):\n%s", diff)
	}
	redirect := mutated(guard, func(e *ateapi.EgressExtension) { e.Service.Name = "other" })
	_, err = h.Control.UpdateEgressExtension(ctx, &ateapi.UpdateEgressExtensionRequest{EgressExtension: redirect})
	if status.Code(err) != codes.InvalidArgument {
		t.Errorf("UpdateEgressExtension(bound guard service) = %v, want InvalidArgument", err)
	}
	meter := &ateapi.DeleteEgressExtensionRequest{EgressExtension: &ateapi.ObjectRef{Name: "meter"}}
	if _, err := plain.DeleteEgressExtension(ctx, meter); status.Code(err) != codes.FailedPrecondition {
		t.Errorf("DeleteEgressExtension(bound meter) = %v, want FailedPrecondition", err)
	}

	want := mutated(created, func(p *ateapi.EgressExtensionPolicy) { p.Bindings = p.Bindings[:1] })
	update := &ateapi.UpdateAtespaceEgressExtensionPolicyRequest{Atespace: as, EgressExtensionPolicy: want}
	if _, err := plain.UpdateAtespaceEgressExtensionPolicy(ctx, update); status.Code(err) != codes.FailedPrecondition {
		t.Errorf("UpdateAtespaceEgressExtensionPolicy(team-a) without opt-in = %v, want FailedPrecondition", err)
	}
	updated, err := h.Control.UpdateAtespaceEgressExtensionPolicy(ctx, update)
	if err != nil {
		t.Fatalf("UpdateAtespaceEgressExtensionPolicy(team-a): %v", err)
	}
	if diff := cmp.Diff(want, updated, protocmp.Transform(), ignoreVersion, ignoreUpdateTime); diff != "" {
		t.Errorf("UpdateAtespaceEgressExtensionPolicy(team-a) (-want +got):\n%s", diff)
	}
	stale := &ateapi.UpdateAtespaceEgressExtensionPolicyRequest{Atespace: as, EgressExtensionPolicy: created}
	if _, err := h.Control.UpdateAtespaceEgressExtensionPolicy(ctx, stale); status.Code(err) != codes.Aborted {
		t.Errorf("UpdateAtespaceEgressExtensionPolicy(team-a) with stale version = %v, want Aborted", err)
	}
	stale.EgressExtensionPolicy = mutated(updated, func(p *ateapi.EgressExtensionPolicy) { p.Metadata.Uid = foreignUID })
	if _, err := h.Control.UpdateAtespaceEgressExtensionPolicy(ctx, stale); status.Code(err) != codes.Aborted {
		t.Errorf("UpdateAtespaceEgressExtensionPolicy(team-a) with wrong UID = %v, want Aborted", err)
	}
	if _, err := plain.DeleteEgressExtension(ctx, meter); err != nil {
		t.Fatalf("DeleteEgressExtension(detached meter): %v", err)
	}
	bound := &ateapi.DeleteEgressExtensionRequest{EgressExtension: &ateapi.ObjectRef{Name: "guard"}}
	if _, err := plain.DeleteEgressExtension(ctx, bound); status.Code(err) != codes.FailedPrecondition {
		t.Errorf("DeleteEgressExtension(bound guard) = %v, want FailedPrecondition", err)
	}
	get := &ateapi.GetAtespaceEgressExtensionPolicyRequest{Atespace: as, Name: "default"}
	got, err := plain.GetAtespaceEgressExtensionPolicy(ctx, get)
	if err != nil {
		t.Fatalf("GetAtespaceEgressExtensionPolicy(team-a) without opt-in: %v", err)
	}
	if diff := cmp.Diff(updated, got, protocmp.Transform()); diff != "" {
		t.Errorf("GetAtespaceEgressExtensionPolicy(team-a) after stale update (-want +got):\n%s", diff)
	}
	deleted, err := plain.DeleteAtespaceEgressExtensionPolicy(ctx, &ateapi.DeleteAtespaceEgressExtensionPolicyRequest{Atespace: as, Name: "default"})
	if err != nil {
		t.Fatalf("DeleteAtespaceEgressExtensionPolicy(team-a) without opt-in: %v", err)
	}
	if diff := cmp.Diff(got, deleted, protocmp.Transform(), ignoreDeleteTime); diff != "" {
		t.Errorf("DeleteAtespaceEgressExtensionPolicy(team-a) (-want +got):\n%s", diff)
	}
	if _, err := plain.GetAtespaceEgressExtensionPolicy(ctx, get); status.Code(err) != codes.NotFound {
		t.Errorf("GetAtespaceEgressExtensionPolicy(team-a) after delete = %v, want NotFound", err)
	}
	detached, err := plain.DeleteEgressExtension(ctx, bound)
	if err != nil {
		t.Fatalf("DeleteEgressExtension(detached guard): %v", err)
	}
	if diff := cmp.Diff(guard, detached, protocmp.Transform(), ignoreDeleteTime); diff != "" {
		t.Errorf("DeleteEgressExtension(guard) after refused redirect (-want +got):\n%s", diff)
	}
}

// A missing registration prevents policy creation. Two Enforce extensions can
// cover different ports of one host, but an update that makes them overlap
// fails with INVALID_ARGUMENT and leaves the stored policy unchanged.
func TestEgressExtensionPolicyBindings(t *testing.T) {
	t.Parallel()
	h := harness.New(t, harness.WithPreviewClient(), harness.WithPreviewServer(preview.GateEgressExtensions))
	ctx := t.Context()
	as := &ateapi.ObjectRef{Name: h.CreateAtespace("team-a")}
	registerExtension(t, h, enforcer("first"))
	policy := extensionPolicy("first", "second")
	policy.Bindings[1].Destinations[0].Port = 8443
	create := &ateapi.CreateAtespaceEgressExtensionPolicyRequest{Atespace: as, EgressExtensionPolicy: policy}
	if _, err := h.Control.CreateAtespaceEgressExtensionPolicy(ctx, create); status.Code(err) != codes.FailedPrecondition {
		t.Errorf("CreateAtespaceEgressExtensionPolicy(missing second) = %v, want FailedPrecondition", err)
	}
	registerExtension(t, h, enforcer("second"))
	created, err := h.Control.CreateAtespaceEgressExtensionPolicy(ctx, create)
	if err != nil {
		t.Fatalf("CreateAtespaceEgressExtensionPolicy(different ports): %v", err)
	}
	if diff := cmp.Diff(policy, created, protocmp.Transform(), ignoreCreatedMetadata); diff != "" {
		t.Fatalf("CreateAtespaceEgressExtensionPolicy(different ports) (-want +got):\n%s", diff)
	}
	overlap := mutated(created, func(p *ateapi.EgressExtensionPolicy) { p.Bindings[1].Destinations[0].Port = 443 })
	_, err = h.Control.UpdateAtespaceEgressExtensionPolicy(ctx, &ateapi.UpdateAtespaceEgressExtensionPolicyRequest{
		Atespace: as, EgressExtensionPolicy: overlap,
	})
	if status.Code(err) != codes.InvalidArgument {
		t.Errorf("UpdateAtespaceEgressExtensionPolicy(overlapping guards) = %v, want InvalidArgument", err)
	}
	got, err := h.Control.GetAtespaceEgressExtensionPolicy(ctx, &ateapi.GetAtespaceEgressExtensionPolicyRequest{Atespace: as, Name: "default"})
	if err != nil {
		t.Fatalf("GetAtespaceEgressExtensionPolicy(team-a): %v", err)
	}
	if diff := cmp.Diff(created, got, protocmp.Transform()); diff != "" {
		t.Errorf("GetAtespaceEgressExtensionPolicy(team-a) after refused update (-want +got):\n%s", diff)
	}
}

// Deleting the parent removes its policy and releases the registration.
// An atespace created with the same name does not inherit the policy.
func TestEgressExtensionPolicyAtespaceDeleted(t *testing.T) {
	t.Parallel()
	h := harness.New(t, harness.WithPreviewClient(), harness.WithPreviewServer(preview.GateEgressExtensions))
	ctx := t.Context()
	as := &ateapi.ObjectRef{Name: h.CreateAtespace("team-a")}
	registerExtension(t, h, enforcer("guard"))
	create := &ateapi.CreateAtespaceEgressExtensionPolicyRequest{Atespace: as, EgressExtensionPolicy: extensionPolicy("guard")}
	if _, err := h.Control.CreateAtespaceEgressExtensionPolicy(ctx, create); err != nil {
		t.Fatalf("CreateAtespaceEgressExtensionPolicy(team-a): %v", err)
	}
	if _, err := h.Control.DeleteAtespace(ctx, &ateapi.DeleteAtespaceRequest{Atespace: as}); err != nil {
		t.Fatalf("DeleteAtespace(team-a): %v", err)
	}
	h.CreateAtespace(as.Name)
	_, err := h.Control.GetAtespaceEgressExtensionPolicy(ctx, &ateapi.GetAtespaceEgressExtensionPolicyRequest{Atespace: as, Name: "default"})
	if status.Code(err) != codes.NotFound {
		t.Errorf("GetAtespaceEgressExtensionPolicy(recreated team-a) = %v, want NotFound", err)
	}
	if _, err := h.Control.DeleteEgressExtension(ctx, &ateapi.DeleteEgressExtensionRequest{EgressExtension: &ateapi.ObjectRef{Name: "guard"}}); err != nil {
		t.Errorf("DeleteEgressExtension(guard) after parent deletion: %v", err)
	}
}

// A principal who owns the atespace cannot attach an extension. Once the
// admin grants global owner, the same request eventually succeeds.
func TestCreateAtespaceEgressExtensionPolicy_Authorization(t *testing.T) {
	t.Parallel()
	h := harness.New(t, harness.WithPreviewClient(), harness.WithPreviewServer(preview.GateEgressExtensions))
	as := &ateapi.ObjectRef{Name: h.CreateAtespace("team-a")}
	registerExtension(t, h, enforcer("guard"))
	alice := h.ClientAs("alice")
	setAtespaceBinding(t, h, as, "owner", harness.Member("alice"))
	eventuallyAllowed(t, h, "GetAtespace(team-a) as atespace owner", codes.OK, func() error {
		_, err := alice.GetAtespace(t.Context(), &ateapi.GetAtespaceRequest{Atespace: as})
		return err
	})
	create := func() error {
		_, err := alice.CreateAtespaceEgressExtensionPolicy(t.Context(), &ateapi.CreateAtespaceEgressExtensionPolicyRequest{
			Atespace: as, EgressExtensionPolicy: extensionPolicy("guard"),
		})
		return err
	}
	if err := create(); status.Code(err) != codes.PermissionDenied {
		t.Errorf("CreateAtespaceEgressExtensionPolicy(team-a) as atespace owner = %v, want PermissionDenied", err)
	}
	setGlobalBinding(t, h, "owner", harness.Member("alice"))
	eventuallyAllowed(t, h, "CreateAtespaceEgressExtensionPolicy(team-a) as global owner", codes.OK, create)
}

// Binding a service gives a principal of the same name no access to the
// policy. The principal can read it once the admin grants global viewer.
func TestGetAtespaceEgressExtensionPolicy_Authorization(t *testing.T) {
	t.Parallel()
	h := harness.New(t, harness.WithPreviewClient(), harness.WithPreviewServer(preview.GateEgressExtensions))
	as := &ateapi.ObjectRef{Name: h.CreateAtespace("team-a")}
	registerExtension(t, h, enforcer("guard"))
	create := &ateapi.CreateAtespaceEgressExtensionPolicyRequest{Atespace: as, EgressExtensionPolicy: extensionPolicy("guard")}
	if _, err := h.Control.CreateAtespaceEgressExtensionPolicy(t.Context(), create); err != nil {
		t.Fatalf("CreateAtespaceEgressExtensionPolicy(team-a): %v", err)
	}
	principal := h.ClientAs("guard")
	get := func() error {
		_, err := principal.GetAtespaceEgressExtensionPolicy(t.Context(), &ateapi.GetAtespaceEgressExtensionPolicyRequest{Atespace: as, Name: "default"})
		return err
	}
	if err := get(); status.Code(err) != codes.PermissionDenied {
		t.Errorf("GetAtespaceEgressExtensionPolicy(team-a) as guard = %v, want PermissionDenied", err)
	}
	setGlobalBinding(t, h, "viewer", harness.Member("guard"))
	eventuallyAllowed(t, h, "GetAtespaceEgressExtensionPolicy(team-a) as global viewer", codes.OK, get)
}

func extensionPolicy(names ...string) *ateapi.EgressExtensionPolicy {
	p := &ateapi.EgressExtensionPolicy{Metadata: &ateapi.ResourceMetadata{Name: "default"}}
	for _, name := range names {
		p.Bindings = append(p.Bindings, &ateapi.EgressExtensionBinding{
			Extension:    &ateapi.ObjectRef{Name: name},
			Destinations: []*ateapi.EgressExtensionDestination{{Hostname: "tools.example", Port: 443}},
		})
	}
	return p
}

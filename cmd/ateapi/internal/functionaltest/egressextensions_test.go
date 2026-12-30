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

// With the server gate off, even an opted-in client cannot register an
// extension. The error names the gate and the list stays empty.
func TestEgressExtensionServerGateDisabled(t *testing.T) {
	t.Parallel()
	h := harness.New(t, harness.WithPreviewClient())
	_, err := h.Control.CreateEgressExtension(t.Context(), &ateapi.CreateEgressExtensionRequest{EgressExtension: enforcer("guard")})
	if !preview.IsGateDisabledError(err, preview.GateEgressExtensions) {
		t.Errorf("CreateEgressExtension(guard) = %v, want EgressExtensions gate error", err)
	}
	got, err := h.Control.ListEgressExtensions(t.Context(), &ateapi.ListEgressExtensionsRequest{})
	if err != nil {
		t.Fatalf("ListEgressExtensions with gate off: %v", err)
	}
	if diff := cmp.Diff(&ateapi.ListEgressExtensionsResponse{}, got, protocmp.Transform()); diff != "" {
		t.Errorf("ListEgressExtensions after refused create (-want +got):\n%s", diff)
	}
}

// Creating an extension and tuning its timeout require client opt-in. Updates
// with a stale version or UID fail with ABORTED and leave the timeout intact.
// A client without opt-in can read and delete the extension.
func TestEgressExtensionClientOptIn(t *testing.T) {
	t.Parallel()
	h := harness.New(t, harness.WithPreviewClient(), harness.WithPreviewServer(preview.GateEgressExtensions))
	ctx := t.Context()
	plain := h.ControlWithoutPreview()
	ref := &ateapi.ObjectRef{Name: "guard"}
	create := &ateapi.CreateEgressExtensionRequest{EgressExtension: enforcer(ref.Name)}
	if _, err := plain.CreateEgressExtension(ctx, create); status.Code(err) != codes.FailedPrecondition {
		t.Errorf("CreateEgressExtension(guard) without opt-in = %v, want FailedPrecondition", err)
	}
	created, err := h.Control.CreateEgressExtension(ctx, create)
	if err != nil {
		t.Fatalf("CreateEgressExtension(guard): %v", err)
	}
	if diff := cmp.Diff(enforcer(ref.Name), created, protocmp.Transform(), ignoreCreatedMetadata); diff != "" {
		t.Fatalf("CreateEgressExtension(guard) (-want +got):\n%s", diff)
	}

	want := mutated(created, func(e *ateapi.EgressExtension) { e.Enforce.MessageTimeoutMillis = 500 })
	update := &ateapi.UpdateEgressExtensionRequest{EgressExtension: want}
	if _, err := plain.UpdateEgressExtension(ctx, update); status.Code(err) != codes.FailedPrecondition {
		t.Errorf("UpdateEgressExtension(guard) without opt-in = %v, want FailedPrecondition", err)
	}
	updated, err := h.Control.UpdateEgressExtension(ctx, update)
	if err != nil {
		t.Fatalf("UpdateEgressExtension(guard): %v", err)
	}
	if diff := cmp.Diff(want, updated, protocmp.Transform(), ignoreVersion, ignoreUpdateTime); diff != "" {
		t.Errorf("UpdateEgressExtension(guard) (-want +got):\n%s", diff)
	}
	stale := &ateapi.UpdateEgressExtensionRequest{EgressExtension: created}
	if _, err := h.Control.UpdateEgressExtension(ctx, stale); status.Code(err) != codes.Aborted {
		t.Errorf("UpdateEgressExtension(guard) with stale version = %v, want Aborted", err)
	}
	stale.EgressExtension = mutated(updated, func(e *ateapi.EgressExtension) { e.Metadata.Uid = foreignUID })
	if _, err := h.Control.UpdateEgressExtension(ctx, stale); status.Code(err) != codes.Aborted {
		t.Errorf("UpdateEgressExtension(guard) with wrong UID = %v, want Aborted", err)
	}
	get := &ateapi.GetEgressExtensionRequest{EgressExtension: ref}
	got, err := plain.GetEgressExtension(ctx, get)
	if err != nil {
		t.Fatalf("GetEgressExtension(guard) without opt-in: %v", err)
	}
	if diff := cmp.Diff(updated, got, protocmp.Transform()); diff != "" {
		t.Errorf("GetEgressExtension(guard) after stale update (-want +got):\n%s", diff)
	}
	deleted, err := plain.DeleteEgressExtension(ctx, &ateapi.DeleteEgressExtensionRequest{EgressExtension: ref})
	if err != nil {
		t.Fatalf("DeleteEgressExtension(guard) without opt-in: %v", err)
	}
	if diff := cmp.Diff(got, deleted, protocmp.Transform(), ignoreDeleteTime); diff != "" {
		t.Errorf("DeleteEgressExtension(guard) (-want +got):\n%s", diff)
	}
	if _, err := plain.GetEgressExtension(ctx, get); status.Code(err) != codes.NotFound {
		t.Errorf("GetEgressExtension(guard) after delete = %v, want NotFound", err)
	}
}

// A principal with global viewer can list extensions but cannot register one.
// Granting global owner eventually allows registration.
func TestCreateEgressExtension_Authorization(t *testing.T) {
	t.Parallel()
	h := harness.New(t, harness.WithPreviewClient(), harness.WithPreviewServer(preview.GateEgressExtensions))
	alice := h.ClientAs("alice")
	setGlobalBinding(t, h, "viewer", harness.Member("alice"))
	eventuallyAllowed(t, h, "ListEgressExtensions as global viewer", codes.OK, func() error {
		_, err := alice.ListEgressExtensions(t.Context(), &ateapi.ListEgressExtensionsRequest{})
		return err
	})
	create := func() error {
		_, err := alice.CreateEgressExtension(t.Context(), &ateapi.CreateEgressExtensionRequest{EgressExtension: enforcer("guard")})
		return err
	}
	if err := create(); status.Code(err) != codes.PermissionDenied {
		t.Errorf("CreateEgressExtension(guard) as global viewer = %v, want PermissionDenied", err)
	}
	setGlobalBinding(t, h, "owner", harness.Member("alice"))
	eventuallyAllowed(t, h, "CreateEgressExtension(guard) as global owner", codes.OK, create)
}

func enforcer(name string) *ateapi.EgressExtension {
	return &ateapi.EgressExtension{
		Metadata: &ateapi.ResourceMetadata{Name: name},
		Service:  &ateapi.EgressExtensionService{Namespace: "extensions", Name: name, Port: 9000},
		Enforce: &ateapi.EgressExtensionEnforce{
			MessageTimeoutMillis: 250,
			RequestBody:          ateapi.RequestBodyMode_REQUEST_BODY_MODE_BUFFERED,
		},
	}
}

func registerExtension(t *testing.T, h *harness.Harness, extension *ateapi.EgressExtension) *ateapi.EgressExtension {
	t.Helper()
	created, err := h.Control.CreateEgressExtension(t.Context(), &ateapi.CreateEgressExtensionRequest{EgressExtension: extension})
	if err != nil {
		t.Fatalf("CreateEgressExtension(%q): %v", extension.GetMetadata().GetName(), err)
	}
	return created
}

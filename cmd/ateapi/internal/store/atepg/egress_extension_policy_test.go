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

package atepg

import (
	"errors"
	"fmt"
	"testing"

	"go.ate.dev/substrate/api/ateapi/v1"
	"go.ate.dev/substrate/cmd/ateapi/internal/store"
	"go.ate.dev/substrate/internal/resources"
	"google.golang.org/protobuf/proto"
)

func TestEgressExtensionPolicyConcurrentWrites(t *testing.T) {
	s := setupPostgresPersistence(t)
	ctx := t.Context()
	createTestAtespace(t, s, "team-a")
	for _, name := range []string{"first", "second"} {
		if _, err := s.CreateEgressExtension(ctx, &ateapi.EgressExtension{
			Metadata: &ateapi.ResourceMetadata{Name: name},
			Service:  &ateapi.EgressExtensionService{Namespace: "system", Name: name, Port: 443},
			Enforce:  &ateapi.EgressExtensionEnforce{MessageTimeoutMillis: 100},
		}); err != nil {
			t.Fatalf("CreateEgressExtension(%q): %v", name, err)
		}
	}
	// A different connection cannot take the lock needed to delete the
	// registration between validation and commit.
	validate := func(policy *ateapi.EgressExtensionPolicy, extensions map[string]*ateapi.EgressExtension) error {
		name := policy.Bindings[0].Extension.Name
		if extensions[name] == nil {
			return fmt.Errorf("registration %q missing during validation", name)
		}
		_, err := s.pool.Exec(ctx, `SELECT name FROM egress_extensions WHERE name = $1 FOR UPDATE NOWAIT`, name)
		if pgErrCode(err) != "55P03" {
			return fmt.Errorf("locking %q during validation = %v, want lock_not_available", name, err)
		}
		return nil
	}
	created, err := s.CreateAtespaceEgressExtensionPolicy(ctx, "team-a", &ateapi.EgressExtensionPolicy{
		Metadata: &ateapi.ResourceMetadata{Name: resources.SingletonName},
		Bindings: []*ateapi.EgressExtensionBinding{{
			Extension:    &ateapi.ObjectRef{Name: "first"},
			Destinations: []*ateapi.EgressExtensionDestination{{Hostname: "api.example.org", Port: 443}},
		}},
	}, validate)
	if err != nil {
		t.Fatalf("CreateAtespaceEgressExtensionPolicy(team-a): %v", err)
	}

	other, err := NewPersistence(ctx, s.pool)
	if err != nil {
		t.Fatalf("opening second store: %v", err)
	}
	t.Cleanup(other.Close)
	guard := store.PreconditionFrom(created)
	var winner *ateapi.EgressExtensionPolicy
	_, err = s.UpdateAtespaceEgressExtensionPolicy(ctx, "team-a", guard, func(*ateapi.EgressExtensionPolicy) error {
		var err error
		winner, err = other.UpdateAtespaceEgressExtensionPolicy(ctx, "team-a", guard, func(policy *ateapi.EgressExtensionPolicy) error {
			policy.Bindings[0].Extension.Name = "second"
			return nil
		}, validate)
		return err
	}, validate)
	if !errors.Is(err, store.ErrVersionConflict) || winner == nil {
		t.Fatalf("UpdateAtespaceEgressExtensionPolicy(competing writes) = %v, winner %v, want ErrVersionConflict after second write", err, winner)
	}
	if got, err := s.GetAtespaceEgressExtensionPolicy(ctx, "team-a"); err != nil || !proto.Equal(got, winner) {
		t.Fatalf("GetAtespaceEgressExtensionPolicy(team-a) = (%v, %v), want %v", got, err, winner)
	}
	if _, err := s.DeleteEgressExtension(ctx, "first", store.Precondition{}); err != nil {
		t.Errorf("DeleteEgressExtension(first): %v", err)
	}
	if _, err := s.DeleteEgressExtension(ctx, "second", store.Precondition{}); !errors.Is(err, store.ErrFailedPrecondition) {
		t.Errorf("DeleteEgressExtension(second) = %v, want ErrFailedPrecondition", err)
	}
}

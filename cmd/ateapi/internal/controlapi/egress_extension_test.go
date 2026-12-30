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

package controlapi

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/google/go-cmp/cmp"
	"go.ate.dev/substrate/api/ateapi/v1"
	"go.ate.dev/substrate/cmd/ateapi/internal/store"
	"go.ate.dev/substrate/cmd/ateapi/internal/store/storetest"
	"go.ate.dev/substrate/internal/apierror"
	"go.ate.dev/substrate/internal/preview"
	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/testing/protocmp"
)

func TestEgressExtensionPagination(t *testing.T) {
	ctx := t.Context()
	persistence := storetest.SetupPostgresPersistence(t)
	gates := preview.NewForTest(t, string(preview.GateEgressExtensions))
	service := &RPCService{gates: gates, impl: newServiceImpl(persistence, gates)}
	var want []*ateapi.EgressExtension
	for _, name := range []string{"guard", "meter"} {
		created, err := service.CreateEgressExtension(ctx, &ateapi.CreateEgressExtensionRequest{EgressExtension: &ateapi.EgressExtension{
			Metadata: &ateapi.ResourceMetadata{Name: name, Uid: "ignored", Version: 99},
			Service:  &ateapi.EgressExtensionService{Namespace: "extensions", Name: name, Port: 9000},
			Observe:  &ateapi.EgressExtensionObserve{},
		}})
		if err != nil {
			t.Fatalf("CreateEgressExtension(%q) failed: %v", name, err)
		}
		if md := created.GetMetadata(); md.GetUid() == "" || md.GetUid() == "ignored" || md.GetVersion() != 1 {
			t.Errorf("CreateEgressExtension(%q) metadata = %v, want a server UID at version 1", name, md)
		}
		want = append(want, created)
	}

	list := func(token string) (*ateapi.ListEgressExtensionsResponse, error) {
		return service.ListEgressExtensions(ctx, &ateapi.ListEgressExtensionsRequest{Options: &ateapi.ListOptions{PageSize: 1, PageToken: token}})
	}
	first, err := list("")
	if err != nil || len(first.GetEgressExtensions()) != 1 || first.GetNextPageToken() == "" {
		t.Fatalf("ListEgressExtensions(first page) = %v, %v, want one registration and a token", first, err)
	}
	last, err := list(first.GetNextPageToken())
	if err != nil || last.GetNextPageToken() != "" {
		t.Fatalf("ListEgressExtensions(last page) = %v, %v, want no token", last, err)
	}
	got := slices.Concat(first.GetEgressExtensions(), last.GetEgressExtensions())
	if diff := cmp.Diff(want, got, protocmp.Transform()); diff != "" {
		t.Errorf("ListEgressExtensions(page size 1) diff (-want +got):\n%s", diff)
	}

	storetest.MustCreateAtespace(t, ctx, persistence, "team-a")
	storetest.MustCreateAtespace(t, ctx, persistence, "team-b")
	page, err := service.ListAtespaces(ctx, &ateapi.ListAtespacesRequest{Options: &ateapi.ListOptions{PageSize: 1}})
	if err != nil || page.GetNextPageToken() == "" {
		t.Fatalf("ListAtespaces(page size 1) = %v, %v, want a token", page, err)
	}
	if _, err := list(page.GetNextPageToken()); apierror.Code(err) != codes.InvalidArgument {
		t.Errorf("ListEgressExtensions(atespace token) error = %v, want InvalidArgument", err)
	}
}

func TestEgressExtensionPolicyErrors(t *testing.T) {
	for _, tc := range []struct {
		name string
		err  error
		want codes.Code
	}{
		{name: "binding_validation", err: apierror.InvalidArgument("overlapping destinations"), want: codes.InvalidArgument},
		{name: "missing_registration", err: store.ErrFailedPrecondition, want: codes.FailedPrecondition},
		{name: "stale_version", err: store.ErrVersionConflict, want: codes.Aborted},
		{name: "canceled", err: context.Canceled, want: codes.Canceled},
		{name: "timeout", err: context.DeadlineExceeded, want: codes.DeadlineExceeded},
		{name: "database_error", err: errors.New("query failed"), want: codes.Internal},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := egressExtensionPolicyResult(testAtespace, nil, fmt.Errorf("database details: %w", tc.err))
			st, _ := apierror.FromError(err)
			if st.Code() != tc.want || strings.Contains(st.Message(), "database details") {
				t.Errorf("egressExtensionPolicyResult(%v) status = %v, want %v without database details", tc.err, st, tc.want)
			}
		})
	}
}

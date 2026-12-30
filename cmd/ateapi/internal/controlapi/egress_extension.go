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

	"go.ate.dev/substrate/api/ateapi/v1"
	"go.ate.dev/substrate/cmd/ateapi/internal/apivalidation"
	"go.ate.dev/substrate/cmd/ateapi/internal/defaults"
	"go.ate.dev/substrate/cmd/ateapi/internal/store"
	"go.ate.dev/substrate/internal/apierror"
	"go.ate.dev/substrate/internal/resources"
	"google.golang.org/protobuf/proto"
	"k8s.io/apimachinery/pkg/util/validation/field"
)

// CreateEgressExtension registers an extension without attaching it to traffic.
func (s *RPCService) CreateEgressExtension(ctx context.Context, req *ateapi.CreateEgressExtensionRequest) (*ateapi.EgressExtension, error) {
	req = proto.CloneOf(req)
	extension := req.GetEgressExtension()
	scrubResourceMetadataForCreate(extension.GetMetadata())
	defaults.Apply(extension)
	if errs := apivalidation.ValidateCreateEgressExtensionRequest(ctx, s.gates, req); len(errs) > 0 {
		return nil, resources.ToAPIError(errs)
	}
	return s.impl.CreateEgressExtension(ctx, extension)
}

// CreateEgressExtension stores a validated registration.
func (s *ServiceImpl) CreateEgressExtension(ctx context.Context, extension *ateapi.EgressExtension) (*ateapi.EgressExtension, error) {
	created, err := s.store.CreateEgressExtension(ctx, extension)
	return egressExtensionResult(extension.GetMetadata().GetName(), created, err)
}

// GetEgressExtension returns a global registration by name.
func (s *RPCService) GetEgressExtension(ctx context.Context, req *ateapi.GetEgressExtensionRequest) (*ateapi.EgressExtension, error) {
	if errs := apivalidation.ValidateGetEgressExtensionRequest(ctx, s.gates, req); len(errs) > 0 {
		return nil, resources.ToAPIError(errs)
	}
	return s.impl.GetEgressExtension(ctx, req.GetEgressExtension().GetName())
}

// GetEgressExtension reads a stored registration.
func (s *ServiceImpl) GetEgressExtension(ctx context.Context, name string) (*ateapi.EgressExtension, error) {
	extension, err := s.store.GetEgressExtension(ctx, name)
	return egressExtensionResult(name, extension, err)
}

// ListEgressExtensions returns one page of global registrations.
func (s *RPCService) ListEgressExtensions(ctx context.Context, req *ateapi.ListEgressExtensionsRequest) (*ateapi.ListEgressExtensionsResponse, error) {
	if errs := apivalidation.ValidateListEgressExtensionsRequest(ctx, s.gates, req); len(errs) > 0 {
		return nil, resources.ToAPIError(errs)
	}
	page, err := s.impl.ListEgressExtensions(ctx, toStoreListOptions(req.GetOptions()))
	if err != nil {
		return nil, err
	}
	return &ateapi.ListEgressExtensionsResponse{
		EgressExtensions: page.Items,
		NextPageToken:    page.NextPageToken,
	}, nil
}

// ListEgressExtensions reads the requested page of registrations.
func (s *ServiceImpl) ListEgressExtensions(ctx context.Context, opts store.ListOptions) (store.ListResponse[*ateapi.EgressExtension], error) {
	page, err := s.store.ListEgressExtensions(ctx, opts)
	if err != nil {
		return page, mapExtensionError("EgressExtensions", mapListError(err))
	}
	return page, nil
}

// UpdateEgressExtension replaces the registration at the supplied UID and version.
func (s *RPCService) UpdateEgressExtension(ctx context.Context, req *ateapi.UpdateEgressExtensionRequest) (*ateapi.EgressExtension, error) {
	req = proto.CloneOf(req)
	extension := req.GetEgressExtension()
	scrubResourceMetadataForUpdate(extension.GetMetadata())
	if errs := apivalidation.ValidateUpdateEgressExtensionRequest(ctx, s.gates, req); len(errs) > 0 {
		return nil, resources.ToAPIError(errs)
	}
	return s.impl.UpdateEgressExtension(ctx, extension.GetMetadata().GetName(), store.PreconditionFrom(extension), func(current *ateapi.EgressExtension) error {
		metadata := current.GetMetadata()
		proto.Reset(current)
		proto.Merge(current, extension)
		current.Metadata = metadata
		return nil
	})
}

// UpdateEgressExtension checks immutable fields against the stored registration.
func (s *ServiceImpl) UpdateEgressExtension(ctx context.Context, name string, precondition store.Precondition, mutate func(*ateapi.EgressExtension) error) (*ateapi.EgressExtension, error) {
	updated, err := s.store.UpdateEgressExtension(ctx, name, precondition, func(current *ateapi.EgressExtension) error {
		old := proto.CloneOf(current)
		if err := mutate(current); err != nil {
			return err
		}
		defaults.Apply(current)
		errs := apivalidation.ValidateEgressExtensionUpdate(ctx, s.gates, field.NewPath("egress_extension"), current, old)
		return resources.ToAPIError(errs)
	})
	return egressExtensionResult(name, updated, err)
}

// DeleteEgressExtension removes an unbound registration.
func (s *RPCService) DeleteEgressExtension(ctx context.Context, req *ateapi.DeleteEgressExtensionRequest) (*ateapi.EgressExtension, error) {
	if errs := apivalidation.ValidateDeleteEgressExtensionRequest(ctx, s.gates, req); len(errs) > 0 {
		return nil, resources.ToAPIError(errs)
	}
	return s.impl.DeleteEgressExtension(ctx, req.GetEgressExtension().GetName(), toPreconditions(req.GetOptions()))
}

// DeleteEgressExtension checks the optional deletion guards and returns the deleted registration.
func (s *ServiceImpl) DeleteEgressExtension(ctx context.Context, name string, precondition store.Precondition) (*ateapi.EgressExtension, error) {
	deleted, err := s.store.DeleteEgressExtension(ctx, name, precondition)
	if errors.Is(err, store.ErrFailedPrecondition) {
		return nil, apierror.FailedPrecondition("EgressExtension %q is in use", name).WithCause(err)
	}
	return egressExtensionResult(name, deleted, err)
}

// CreateAtespaceEgressExtensionPolicy records the atespace's desired bindings.
func (s *RPCService) CreateAtespaceEgressExtensionPolicy(ctx context.Context, req *ateapi.CreateAtespaceEgressExtensionPolicyRequest) (*ateapi.EgressExtensionPolicy, error) {
	req = proto.CloneOf(req)
	policy := req.GetEgressExtensionPolicy()
	scrubResourceMetadataForCreate(policy.GetMetadata())
	defaults.Apply(policy)
	if errs := apivalidation.ValidateCreateAtespaceEgressExtensionPolicyRequest(ctx, s.gates, req); len(errs) > 0 {
		return nil, resources.ToAPIError(errs)
	}
	return s.impl.CreateAtespaceEgressExtensionPolicy(ctx, req.GetAtespace().GetName(), policy, validateEgressExtensionBindings)
}

// CreateAtespaceEgressExtensionPolicy checks bindings in the transaction that creates them.
func (s *ServiceImpl) CreateAtespaceEgressExtensionPolicy(ctx context.Context, atespace string, policy *ateapi.EgressExtensionPolicy, validate store.ValidateEgressExtensionBindings) (*ateapi.EgressExtensionPolicy, error) {
	created, err := s.store.CreateAtespaceEgressExtensionPolicy(ctx, atespace, policy, validate)
	return egressExtensionPolicyResult(atespace, created, err)
}

// GetAtespaceEgressExtensionPolicy returns the atespace's singleton policy.
func (s *RPCService) GetAtespaceEgressExtensionPolicy(ctx context.Context, req *ateapi.GetAtespaceEgressExtensionPolicyRequest) (*ateapi.EgressExtensionPolicy, error) {
	if errs := apivalidation.ValidateGetAtespaceEgressExtensionPolicyRequest(ctx, s.gates, req); len(errs) > 0 {
		return nil, resources.ToAPIError(errs)
	}
	return s.impl.GetAtespaceEgressExtensionPolicy(ctx, req.GetAtespace().GetName())
}

// GetAtespaceEgressExtensionPolicy reads the stored policy for atespace.
func (s *ServiceImpl) GetAtespaceEgressExtensionPolicy(ctx context.Context, atespace string) (*ateapi.EgressExtensionPolicy, error) {
	policy, err := s.store.GetAtespaceEgressExtensionPolicy(ctx, atespace)
	return egressExtensionPolicyResult(atespace, policy, err)
}

// UpdateAtespaceEgressExtensionPolicy replaces all bindings at the supplied UID and version.
func (s *RPCService) UpdateAtespaceEgressExtensionPolicy(ctx context.Context, req *ateapi.UpdateAtespaceEgressExtensionPolicyRequest) (*ateapi.EgressExtensionPolicy, error) {
	req = proto.CloneOf(req)
	policy := req.GetEgressExtensionPolicy()
	scrubResourceMetadataForUpdate(policy.GetMetadata())
	if errs := apivalidation.ValidateUpdateAtespaceEgressExtensionPolicyRequest(ctx, s.gates, req); len(errs) > 0 {
		return nil, resources.ToAPIError(errs)
	}
	return s.impl.UpdateAtespaceEgressExtensionPolicy(ctx, req.GetAtespace().GetName(), store.PreconditionFrom(policy), func(current *ateapi.EgressExtensionPolicy) error {
		metadata := current.GetMetadata()
		proto.Reset(current)
		proto.Merge(current, policy)
		current.Metadata = metadata
		return nil
	}, validateEgressExtensionBindings)
}

// UpdateAtespaceEgressExtensionPolicy validates the replacement before the store resolves its bindings.
func (s *ServiceImpl) UpdateAtespaceEgressExtensionPolicy(ctx context.Context, atespace string, precondition store.Precondition, mutate func(*ateapi.EgressExtensionPolicy) error, validate store.ValidateEgressExtensionBindings) (*ateapi.EgressExtensionPolicy, error) {
	updated, err := s.store.UpdateAtespaceEgressExtensionPolicy(ctx, atespace, precondition, func(current *ateapi.EgressExtensionPolicy) error {
		old := proto.CloneOf(current)
		if err := mutate(current); err != nil {
			return err
		}
		defaults.Apply(current)
		errs := apivalidation.ValidateEgressExtensionPolicyUpdate(ctx, s.gates, field.NewPath("egress_extension_policy"), current, old)
		return resources.ToAPIError(errs)
	}, validate)
	return egressExtensionPolicyResult(atespace, updated, err)
}

// DeleteAtespaceEgressExtensionPolicy removes the atespace's bindings.
func (s *RPCService) DeleteAtespaceEgressExtensionPolicy(ctx context.Context, req *ateapi.DeleteAtespaceEgressExtensionPolicyRequest) (*ateapi.EgressExtensionPolicy, error) {
	if errs := apivalidation.ValidateDeleteAtespaceEgressExtensionPolicyRequest(ctx, s.gates, req); len(errs) > 0 {
		return nil, resources.ToAPIError(errs)
	}
	return s.impl.DeleteAtespaceEgressExtensionPolicy(ctx, req.GetAtespace().GetName(), toPreconditions(req.GetOptions()))
}

// DeleteAtespaceEgressExtensionPolicy returns the deleted policy.
func (s *ServiceImpl) DeleteAtespaceEgressExtensionPolicy(ctx context.Context, atespace string, precondition store.Precondition) (*ateapi.EgressExtensionPolicy, error) {
	deleted, err := s.store.DeleteAtespaceEgressExtensionPolicy(ctx, atespace, precondition)
	return egressExtensionPolicyResult(atespace, deleted, err)
}

func validateEgressExtensionBindings(policy *ateapi.EgressExtensionPolicy, extensions map[string]*ateapi.EgressExtension) error {
	return resources.ToAPIError(apivalidation.ValidateEgressExtensionBindings(policy, extensions))
}

func egressExtensionResult(name string, extension *ateapi.EgressExtension, err error) (*ateapi.EgressExtension, error) {
	if err != nil {
		return nil, mapExtensionError(fmt.Sprintf("EgressExtension %q", name), err)
	}
	return extension, nil
}

func egressExtensionPolicyResult(atespace string, policy *ateapi.EgressExtensionPolicy, err error) (*ateapi.EgressExtensionPolicy, error) {
	if errors.Is(err, store.ErrFailedPrecondition) {
		return nil, apierror.FailedPrecondition("Atespace %q or a referenced EgressExtension does not exist", atespace).WithCause(err)
	}
	if err != nil {
		return nil, mapExtensionError(fmt.Sprintf("EgressExtensionPolicy for atespace %q", atespace), err)
	}
	return policy, nil
}

func mapExtensionError(resource string, err error) error {
	switch {
	case errors.Is(err, store.ErrNotFound):
		return apierror.NotFound("%s not found", resource).WithCause(err)
	case errors.Is(err, store.ErrAlreadyExists):
		return apierror.AlreadyExists("%s already exists", resource).WithCause(err)
	case errors.Is(err, store.ErrPreconditionRequired):
		return apierror.InvalidArgument("%s UID and version are required", resource).WithCause(err)
	case errors.Is(err, store.ErrUIDConflict):
		return apierror.Aborted("%s UID conflict", resource).WithCause(err)
	case errors.Is(err, store.ErrVersionConflict):
		return apierror.Aborted("%s version conflict", resource).WithCause(err)
	case errors.Is(err, context.Canceled):
		return context.Canceled
	case errors.Is(err, context.DeadlineExceeded):
		return context.DeadlineExceeded
	}
	// Keep validation errors, but don't send database details to clients.
	if _, ok := errors.AsType[*apierror.Error](err); ok {
		return err
	}
	return apierror.Internal("error accessing %s", resource).WithCause(err)
}

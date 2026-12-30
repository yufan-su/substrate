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

package apivalidation

import (
	"context"

	"go.ate.dev/substrate/api/ateapi/v1"
	"go.ate.dev/substrate/internal/preview"
	"k8s.io/apimachinery/pkg/api/operation"
	"k8s.io/apimachinery/pkg/util/validation"
	"k8s.io/apimachinery/pkg/util/validation/field"
)

// ValidateCreateEgressExtensionRequest checks a new registration.
func ValidateCreateEgressExtensionRequest(ctx context.Context, gates *preview.Gates, req *ateapi.CreateEgressExtensionRequest) field.ErrorList {
	return Validate_CreateEgressExtensionRequest(ctx, MakeCreateOp(ctx, gates), nil, req, nil)
}

// ValidateGetEgressExtensionRequest checks the global registration reference.
func ValidateGetEgressExtensionRequest(ctx context.Context, gates *preview.Gates, req *ateapi.GetEgressExtensionRequest) field.ErrorList {
	return Validate_GetEgressExtensionRequest(ctx, MakeCreateOp(ctx, gates), nil, req, nil)
}

// ValidateListEgressExtensionsRequest checks pagination options.
func ValidateListEgressExtensionsRequest(ctx context.Context, gates *preview.Gates, req *ateapi.ListEgressExtensionsRequest) field.ErrorList {
	return Validate_ListEgressExtensionsRequest(ctx, MakeCreateOp(ctx, gates), nil, req, nil)
}

// ValidateUpdateEgressExtensionRequest checks the request before the store lookup.
func ValidateUpdateEgressExtensionRequest(ctx context.Context, gates *preview.Gates, req *ateapi.UpdateEgressExtensionRequest) field.ErrorList {
	return Validate_UpdateEgressExtensionRequest(ctx, MakeCreateOp(ctx, gates), nil, req, nil)
}

// ValidateDeleteEgressExtensionRequest checks the reference and delete options.
func ValidateDeleteEgressExtensionRequest(ctx context.Context, gates *preview.Gates, req *ateapi.DeleteEgressExtensionRequest) field.ErrorList {
	return Validate_DeleteEgressExtensionRequest(ctx, MakeCreateOp(ctx, gates), nil, req, nil)
}

// ValidateEgressExtensionUpdate checks the replacement against the stored registration.
func ValidateEgressExtensionUpdate(ctx context.Context, gates *preview.Gates, p *field.Path, newVal, oldVal *ateapi.EgressExtension) field.ErrorList {
	return Validate_EgressExtension(ctx, MakeUpdateOp(ctx, gates), p, newVal, oldVal)
}

// ValidateCustom_EgressExtensionService_Name checks Kubernetes Service names.
func ValidateCustom_EgressExtensionService_Name(_ context.Context, _ operation.Operation, p *field.Path, name, _ *string) field.ErrorList {
	var errs field.ErrorList
	for _, msg := range validation.IsDNS1035Label(*name) {
		errs = append(errs, field.Invalid(p, *name, msg))
	}
	return errs
}

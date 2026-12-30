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
	"fmt"
	"strings"

	"go.ate.dev/substrate/api/ateapi/v1"
	"go.ate.dev/substrate/internal/egresspolicy"
	"go.ate.dev/substrate/internal/preview"
	"k8s.io/apimachinery/pkg/api/operation"
	"k8s.io/apimachinery/pkg/api/validate/content"
	"k8s.io/apimachinery/pkg/util/validation/field"
)

// ValidateCreateAtespaceEgressExtensionPolicyRequest checks the parent and policy.
func ValidateCreateAtespaceEgressExtensionPolicyRequest(ctx context.Context, gates *preview.Gates, req *ateapi.CreateAtespaceEgressExtensionPolicyRequest) field.ErrorList {
	return Validate_CreateAtespaceEgressExtensionPolicyRequest(ctx, MakeCreateOp(ctx, gates), nil, req, nil)
}

// ValidateGetAtespaceEgressExtensionPolicyRequest checks the parent and singleton name.
func ValidateGetAtespaceEgressExtensionPolicyRequest(ctx context.Context, gates *preview.Gates, req *ateapi.GetAtespaceEgressExtensionPolicyRequest) field.ErrorList {
	return Validate_GetAtespaceEgressExtensionPolicyRequest(ctx, MakeCreateOp(ctx, gates), nil, req, nil)
}

// ValidateUpdateAtespaceEgressExtensionPolicyRequest checks the parent and replacement policy.
func ValidateUpdateAtespaceEgressExtensionPolicyRequest(ctx context.Context, gates *preview.Gates, req *ateapi.UpdateAtespaceEgressExtensionPolicyRequest) field.ErrorList {
	return Validate_UpdateAtespaceEgressExtensionPolicyRequest(ctx, MakeCreateOp(ctx, gates), nil, req, nil)
}

// ValidateDeleteAtespaceEgressExtensionPolicyRequest checks the parent, name and delete options.
func ValidateDeleteAtespaceEgressExtensionPolicyRequest(ctx context.Context, gates *preview.Gates, req *ateapi.DeleteAtespaceEgressExtensionPolicyRequest) field.ErrorList {
	return Validate_DeleteAtespaceEgressExtensionPolicyRequest(ctx, MakeCreateOp(ctx, gates), nil, req, nil)
}

// ValidateEgressExtensionPolicyUpdate checks the replacement against the stored policy.
func ValidateEgressExtensionPolicyUpdate(ctx context.Context, gates *preview.Gates, p *field.Path, newVal, oldVal *ateapi.EgressExtensionPolicy) field.ErrorList {
	return Validate_EgressExtensionPolicy(ctx, MakeUpdateOp(ctx, gates), p, newVal, oldVal)
}

// ValidateCustom_EgressExtensionPolicy_Bindings rejects repeated extension names.
func ValidateCustom_EgressExtensionPolicy_Bindings(_ context.Context, _ operation.Operation, p *field.Path, bindings, _ []*ateapi.EgressExtensionBinding) field.ErrorList {
	var errs field.ErrorList
	seen := make(map[string]bool, len(bindings))
	for i, binding := range bindings {
		name := binding.GetExtension().GetName()
		if name == "" {
			continue // Required by DV.
		}
		if seen[name] {
			errs = append(errs, field.Duplicate(p.Index(i).Child("extension", "name"), name))
		}
		seen[name] = true
	}
	return errs
}

// ValidateCustom_EgressExtensionDestination_Hostname accepts only exact names
// the egress policy parser recognizes, with each label within the DNS limit.
func ValidateCustom_EgressExtensionDestination_Hostname(_ context.Context, _ operation.Operation, p *field.Path, hostname, _ *string) field.ErrorList {
	if _, err := egresspolicy.ParseHostnamePattern(*hostname, egresspolicy.WithoutWildcards()); err != nil {
		return field.ErrorList{field.Invalid(p, *hostname, "must be an exact lowercase DNS hostname without a trailing dot")}
	}
	for label := range strings.SplitSeq(*hostname, ".") {
		if len(label) > content.DNS1123LabelMaxLength {
			return field.ErrorList{field.Invalid(p, *hostname, "each DNS label must be at most 63 bytes")}
		}
	}
	return nil
}

// ValidateEgressExtensionBindings rejects overlapping destinations within a
// profile. The store resolves the validated policy's references in the write
// transaction so that each profile belongs to the registration being bound.
func ValidateEgressExtensionBindings(policy *ateapi.EgressExtensionPolicy, extensions map[string]*ateapi.EgressExtension) field.ErrorList {
	type key struct {
		hostname string
		port     int32
		enforce  bool
	}
	var errs field.ErrorList
	seen := make(map[key]string)
	p := field.NewPath("egress_extension_policy", "bindings")
	for i, binding := range policy.Bindings {
		name := binding.Extension.Name
		extension := extensions[name]
		for j, dest := range binding.Destinations {
			k := key{dest.Hostname, dest.Port, extension.Enforce != nil}
			if prior, ok := seen[k]; ok {
				path := p.Index(i).Child("destinations").Index(j)
				errs = append(errs, field.Invalid(path, dest, fmt.Sprintf("overlaps extension %q with the same profile", prior)))
				continue
			}
			seen[k] = name
		}
	}
	return errs
}

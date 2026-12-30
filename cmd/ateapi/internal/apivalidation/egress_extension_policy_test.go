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
	"fmt"
	"strings"
	"testing"

	"go.ate.dev/substrate/api/ateapi/v1"
	"go.ate.dev/substrate/internal/preview"
	"go.ate.dev/substrate/internal/resources"
	"k8s.io/apimachinery/pkg/util/validation/field"
)

func extensionPolicy(bindings ...*ateapi.EgressExtensionBinding) *ateapi.EgressExtensionPolicy {
	return &ateapi.EgressExtensionPolicy{
		Metadata: &ateapi.ResourceMetadata{Name: resources.SingletonName},
		Bindings: bindings,
	}
}

func extensionBinding(name string, destinations ...*ateapi.EgressExtensionDestination) *ateapi.EgressExtensionBinding {
	return &ateapi.EgressExtensionBinding{
		Extension:    &ateapi.ObjectRef{Name: name},
		Destinations: destinations,
	}
}

func TestValidateCreateAtespaceEgressExtensionPolicyRequest(t *testing.T) {
	p := field.NewPath("egress_extension_policy")
	bindings := p.Child("bindings")
	ref := bindings.Index(0).Child("extension")
	destinations := bindings.Index(0).Child("destinations")
	host := destinations.Index(0).Child("hostname")
	port := destinations.Index(0).Child("port")
	first := &ateapi.EgressExtensionDestination{Hostname: "tools.example", Port: 443}
	second := &ateapi.EgressExtensionDestination{Hostname: "tools.example", Port: 80}
	guard := extensionBinding("guard", first)
	policy := func(hostname string, port int32) *ateapi.EgressExtensionPolicy {
		return extensionPolicy(extensionBinding("guard", &ateapi.EgressExtensionDestination{Hostname: hostname, Port: port}))
	}
	manyBindings := make([]*ateapi.EgressExtensionBinding, 17)
	for i := range manyBindings {
		manyBindings[i] = extensionBinding(fmt.Sprintf("ext-%d", i), first)
	}
	manyDestinations := make([]*ateapi.EgressExtensionDestination, 65)
	for i := range manyDestinations {
		manyDestinations[i] = &ateapi.EgressExtensionDestination{Hostname: "tools.example", Port: int32(i + 1)}
	}
	wrongName := extensionPolicy(guard)
	wrongName.Metadata.Name = "other"
	scoped := extensionPolicy(guard)
	scoped.Metadata.Atespace = testAtespace
	scopedRef := extensionBinding("guard", first)
	scopedRef.Extension.Atespace = testAtespace
	invalidHost := field.ErrorList{field.Invalid(host, nil, "")}
	tests := []struct {
		name   string
		policy *ateapi.EgressExtensionPolicy
		want   field.ErrorList
	}{
		{"same_host_different_ports", extensionPolicy(extensionBinding("guard", first, second)), nil},
		{"max_bindings", extensionPolicy(manyBindings[:16]...), nil},
		{"max_destinations", extensionPolicy(extensionBinding("guard", manyDestinations[:64]...)), nil},
		{"max_port_and_label", policy(strings.Repeat("a", 63)+".example", 65535), nil},
		{"missing_policy", nil, field.ErrorList{field.Required(p, "")}},
		{"wrong_name", wrongName, field.ErrorList{field.Invalid(p.Child("metadata", "name"), nil, "").WithOrigin("format=ate-singleton-name")}},
		{"scoped_policy", scoped, field.ErrorList{field.Forbidden(p.Child("metadata", "atespace"), "")}},
		{"empty_bindings", extensionPolicy(), field.ErrorList{field.Required(bindings, "")}},
		{"nil_binding", extensionPolicy(nil), field.ErrorList{field.Required(bindings.Index(0), "")}},
		{"too_many_bindings", extensionPolicy(manyBindings...), field.ErrorList{field.TooMany(bindings, 17, 16).WithOrigin("maxItems")}},
		{"missing_ref", extensionPolicy(&ateapi.EgressExtensionBinding{Destinations: guard.Destinations}), field.ErrorList{field.Required(ref, "")}},
		{"missing_name", extensionPolicy(extensionBinding("", first)), field.ErrorList{field.Required(ref.Child("name"), "")}},
		{"scoped_ref", extensionPolicy(scopedRef), field.ErrorList{field.Forbidden(ref.Child("atespace"), "")}},
		{"duplicate_extension", extensionPolicy(guard, extensionBinding("guard", second)), field.ErrorList{field.Duplicate(bindings.Index(1).Child("extension", "name"), "guard")}},
		{"empty_destinations", extensionPolicy(extensionBinding("guard")), field.ErrorList{field.Required(destinations, "")}},
		{"nil_destination", extensionPolicy(extensionBinding("guard", nil)), field.ErrorList{field.Required(destinations.Index(0), "")}},
		{"too_many_destinations", extensionPolicy(extensionBinding("guard", manyDestinations...)), field.ErrorList{field.TooMany(destinations, 65, 64).WithOrigin("maxItems")}},
		{"duplicate_destination", extensionPolicy(extensionBinding("guard", first, first)), field.ErrorList{field.Duplicate(destinations.Index(1), nil)}},
		{"empty_host", policy("", 443), field.ErrorList{field.Required(host, "")}},
		{"wildcard", policy("*.example", 443), invalidHost},
		{"all", policy("*", 443), invalidHost},
		{"uppercase", policy("Tools.example", 443), invalidHost},
		{"trailing_dot", policy("tools.example.", 443), invalidHost},
		{"url", policy("https://tools.example", 443), invalidHost},
		{"authority", policy("tools.example:443", 443), invalidHost},
		{"ipv4", policy("192.0.2.1", 443), invalidHost},
		{"ipv6", policy("2001:db8::1", 443), invalidHost},
		{"numeric_suffix", policy("tools.123", 443), invalidHost},
		{"long_label", policy(strings.Repeat("x", 64)+".example", 443), invalidHost},
		{"missing_port", policy("tools.example", 0), field.ErrorList{field.Required(port, "")}},
		{"negative_port", policy("tools.example", -1), field.ErrorList{field.Invalid(port, nil, "").WithOrigin("minimum")}},
		{"high_port", policy("tools.example", 65536), field.ErrorList{field.Invalid(port, nil, "").WithOrigin("maximum")}},
	}
	gates := preview.NewForTest(t)
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			req := &ateapi.CreateAtespaceEgressExtensionPolicyRequest{Atespace: &ateapi.ObjectRef{Name: testAtespace}, EgressExtensionPolicy: tc.policy}
			assertValidateErr(t, ValidateCreateAtespaceEgressExtensionPolicyRequest(t.Context(), gates, req), tc.want)
		})
	}
}

func TestValidateGetAtespaceEgressExtensionPolicyRequest(t *testing.T) {
	parent := &ateapi.ObjectRef{Name: testAtespace}
	tests := []struct {
		name string
		req  *ateapi.GetAtespaceEgressExtensionPolicyRequest
		want field.ErrorList
	}{
		{"valid", &ateapi.GetAtespaceEgressExtensionPolicyRequest{Atespace: parent, Name: resources.SingletonName}, nil},
		{"missing_parent", &ateapi.GetAtespaceEgressExtensionPolicyRequest{Name: resources.SingletonName}, field.ErrorList{field.Required(field.NewPath("atespace"), "")}},
		{"missing_name", &ateapi.GetAtespaceEgressExtensionPolicyRequest{Atespace: parent}, field.ErrorList{field.Required(field.NewPath("name"), "")}},
		{"wrong_name", &ateapi.GetAtespaceEgressExtensionPolicyRequest{Atespace: parent, Name: "other"}, field.ErrorList{field.Invalid(field.NewPath("name"), nil, "").WithOrigin("format=ate-singleton-name")}},
	}
	gates := preview.NewForTest(t)
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			assertValidateErr(t, ValidateGetAtespaceEgressExtensionPolicyRequest(t.Context(), gates, tc.req), tc.want)
		})
	}
}

func TestValidateUpdateAtespaceEgressExtensionPolicyRequest(t *testing.T) {
	parent := &ateapi.ObjectRef{Name: testAtespace}
	policy := extensionPolicy(extensionBinding("guard", &ateapi.EgressExtensionDestination{Hostname: "tools.example", Port: 443}))
	tests := []struct {
		name string
		req  *ateapi.UpdateAtespaceEgressExtensionPolicyRequest
		want field.ErrorList
	}{
		{"valid", &ateapi.UpdateAtespaceEgressExtensionPolicyRequest{Atespace: parent, EgressExtensionPolicy: policy}, nil},
		{"scoped_parent", &ateapi.UpdateAtespaceEgressExtensionPolicyRequest{Atespace: &ateapi.ObjectRef{Name: testAtespace, Atespace: "other"}, EgressExtensionPolicy: policy}, field.ErrorList{field.Forbidden(field.NewPath("atespace", "atespace"), "")}},
		{"empty_bindings", &ateapi.UpdateAtespaceEgressExtensionPolicyRequest{Atespace: parent, EgressExtensionPolicy: extensionPolicy()}, field.ErrorList{field.Required(field.NewPath("egress_extension_policy", "bindings"), "")}},
	}
	gates := preview.NewForTest(t)
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			assertValidateErr(t, ValidateUpdateAtespaceEgressExtensionPolicyRequest(t.Context(), gates, tc.req), tc.want)
		})
	}
}

func TestValidateDeleteAtespaceEgressExtensionPolicyRequest(t *testing.T) {
	parent := &ateapi.ObjectRef{Name: testAtespace}
	tests := []struct {
		name string
		req  *ateapi.DeleteAtespaceEgressExtensionPolicyRequest
		want field.ErrorList
	}{
		{"valid", &ateapi.DeleteAtespaceEgressExtensionPolicyRequest{Atespace: parent, Name: resources.SingletonName}, nil},
		{"missing_parent", &ateapi.DeleteAtespaceEgressExtensionPolicyRequest{Name: resources.SingletonName}, field.ErrorList{field.Required(field.NewPath("atespace"), "")}},
		{"wrong_name", &ateapi.DeleteAtespaceEgressExtensionPolicyRequest{Atespace: parent, Name: "other"}, field.ErrorList{field.Invalid(field.NewPath("name"), nil, "").WithOrigin("format=ate-singleton-name")}},
		{"invalid_uid", &ateapi.DeleteAtespaceEgressExtensionPolicyRequest{Atespace: parent, Name: resources.SingletonName, Options: &ateapi.DeleteOptions{Uid: "bad"}}, field.ErrorList{field.Invalid(field.NewPath("options", "uid"), nil, "").WithOrigin("format=k8s-uuid")}},
	}
	gates := preview.NewForTest(t)
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			assertValidateErr(t, ValidateDeleteAtespaceEgressExtensionPolicyRequest(t.Context(), gates, tc.req), tc.want)
		})
	}
}

func TestValidateEgressExtensionPolicyUpdate(t *testing.T) {
	p := field.NewPath("egress_extension_policy")
	old := extensionPolicy(extensionBinding("guard", &ateapi.EgressExtensionDestination{Hostname: "tools.example", Port: 443}))
	tests := []struct {
		name   string
		policy *ateapi.EgressExtensionPolicy
		want   field.ErrorList
	}{
		{"replace", extensionPolicy(extensionBinding("meter", &ateapi.EgressExtensionDestination{Hostname: "api.example", Port: 80})), nil},
		{"empty", extensionPolicy(), field.ErrorList{field.Required(p.Child("bindings"), "")}},
	}
	gates := preview.NewForTest(t)
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			assertValidateErr(t, ValidateEgressExtensionPolicyUpdate(t.Context(), gates, p, tc.policy, old), tc.want)
		})
	}
}

func TestValidateEgressExtensionBindings(t *testing.T) {
	first := &ateapi.EgressExtensionDestination{Hostname: "tools.example", Port: 443}
	second := &ateapi.EgressExtensionDestination{Hostname: "tools.example", Port: 80}
	conflict := field.NewPath("egress_extension_policy", "bindings").Index(1).Child("destinations").Index(1)
	guard := extensionBinding("guard", first)
	other := extensionBinding("other", second, first)
	tests := []struct {
		name         string
		guard, other *ateapi.EgressExtension
		binding      *ateapi.EgressExtensionBinding
		want         field.ErrorList
	}{
		{"different_ports", validEgressExtension(), validEgressExtension(), extensionBinding("other", second), nil},
		{"different_profiles", validEgressExtension(), validEgressExtension(observeOnly), other, nil},
		{"two_enforcers", validEgressExtension(), validEgressExtension(), other, field.ErrorList{field.Invalid(conflict, nil, "")}},
		{"two_observers", validEgressExtension(observeOnly), validEgressExtension(observeOnly), other, field.ErrorList{field.Invalid(conflict, nil, "")}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			extensions := map[string]*ateapi.EgressExtension{"guard": tc.guard, "other": tc.other}
			assertValidateErr(t, ValidateEgressExtensionBindings(extensionPolicy(guard, tc.binding), extensions), tc.want)
		})
	}
}

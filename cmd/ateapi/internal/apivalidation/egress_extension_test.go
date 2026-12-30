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
	"testing"

	"go.ate.dev/substrate/api/ateapi/v1"
	"go.ate.dev/substrate/internal/preview"
	"k8s.io/apimachinery/pkg/util/validation/field"
)

func validEgressExtension(changes ...func(*ateapi.EgressExtension)) *ateapi.EgressExtension {
	ext := &ateapi.EgressExtension{
		Metadata: &ateapi.ResourceMetadata{Name: "guard"},
		Service:  &ateapi.EgressExtensionService{Namespace: "extensions", Name: "guard", Port: 9000},
		Enforce:  &ateapi.EgressExtensionEnforce{MessageTimeoutMillis: 500},
	}
	for _, change := range changes {
		change(ext)
	}
	return ext
}

func observeOnly(ext *ateapi.EgressExtension) {
	ext.Enforce = nil
	ext.Observe = &ateapi.EgressExtensionObserve{}
}

func TestValidateCreateEgressExtensionRequest(t *testing.T) {
	valid := validEgressExtension
	p := field.NewPath("egress_extension")
	service := p.Child("service")
	enforce := p.Child("enforce")
	timeout := enforce.Child("message_timeout_millis")
	tests := []struct {
		name string
		ext  *ateapi.EgressExtension
		want field.ErrorList
	}{
		{"headers_only", valid(), nil},
		{"enforce_bodies", valid(func(e *ateapi.EgressExtension) {
			e.Service.Port = 65535
			e.Enforce.MessageTimeoutMillis = 30000
			e.Enforce.RequestBody = ateapi.RequestBodyMode_REQUEST_BODY_MODE_BUFFERED
			e.Enforce.ResponseBody = ateapi.ResponseBodyMode_RESPONSE_BODY_MODE_STREAMED
		}), nil},
		{"observe_headers", valid(observeOnly), nil},
		{"observe_body", valid(observeOnly, func(e *ateapi.EgressExtension) {
			e.Observe.ResponseBody = ateapi.ResponseBodyMode_RESPONSE_BODY_MODE_STREAMED
		}), nil},
		{"missing_extension", nil, field.ErrorList{field.Required(p, "")}},
		{"scoped", valid(func(e *ateapi.EgressExtension) { e.Metadata.Atespace = testAtespace }), field.ErrorList{field.Forbidden(p.Child("metadata", "atespace"), "")}},
		{"missing_service", valid(func(e *ateapi.EgressExtension) { e.Service = nil }), field.ErrorList{field.Required(service, "")}},
		{"empty_service", valid(func(e *ateapi.EgressExtension) { e.Service = &ateapi.EgressExtensionService{} }), field.ErrorList{
			field.Required(service.Child("namespace"), ""), field.Required(service.Child("name"), ""), field.Required(service.Child("port"), ""),
		}},
		{"invalid_namespace", valid(func(e *ateapi.EgressExtension) { e.Service.Namespace = "a.b" }), field.ErrorList{field.Invalid(service.Child("namespace"), nil, "").WithOrigin("format=k8s-short-name")}},
		{"numeric_service", valid(func(e *ateapi.EgressExtension) { e.Service.Name = "1guard" }), field.ErrorList{field.Invalid(service.Child("name"), nil, "")}},
		{"service_address", valid(func(e *ateapi.EgressExtension) { e.Service.Name = "guard.example" }), field.ErrorList{field.Invalid(service.Child("name"), nil, "")}},
		{"service_port", valid(func(e *ateapi.EgressExtension) { e.Service.Port = 65536 }), field.ErrorList{field.Invalid(service.Child("port"), nil, "").WithOrigin("maximum")}},
		{"missing_profile", valid(func(e *ateapi.EgressExtension) { e.Enforce = nil }), field.ErrorList{field.Invalid(p, nil, "").WithOrigin("union")}},
		{"two_profiles", valid(func(e *ateapi.EgressExtension) { e.Observe = &ateapi.EgressExtensionObserve{} }), field.ErrorList{field.Invalid(p, nil, "").WithOrigin("union")}},
		{"unset_timeout", valid(func(e *ateapi.EgressExtension) { e.Enforce.MessageTimeoutMillis = 0 }), field.ErrorList{field.Required(timeout, "")}},
		{"negative_timeout", valid(func(e *ateapi.EgressExtension) { e.Enforce.MessageTimeoutMillis = -1 }), field.ErrorList{field.Invalid(timeout, nil, "").WithOrigin("minimum")}},
		{"excessive_timeout", valid(func(e *ateapi.EgressExtension) { e.Enforce.MessageTimeoutMillis = 30001 }), field.ErrorList{field.Invalid(timeout, nil, "").WithOrigin("maximum")}},
		{"unknown_grants", valid(func(e *ateapi.EgressExtension) {
			e.Enforce.RequestBody = 2
			e.Enforce.ResponseBody = -1
		}), field.ErrorList{
			field.Invalid(enforce.Child("request_body"), nil, "").WithOrigin("maximum"),
			field.Invalid(enforce.Child("response_body"), nil, "").WithOrigin("minimum"),
		}},
		{"unknown_observe_mode", valid(observeOnly, func(e *ateapi.EgressExtension) { e.Observe.ResponseBody = 2 }), field.ErrorList{field.Invalid(p.Child("observe", "response_body"), nil, "").WithOrigin("maximum")}},
	}
	gates := preview.NewForTest(t)
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			req := &ateapi.CreateEgressExtensionRequest{EgressExtension: tc.ext}
			assertValidateErr(t, ValidateCreateEgressExtensionRequest(t.Context(), gates, req), tc.want)
		})
	}
}

func TestValidateGetEgressExtensionRequest(t *testing.T) {
	p := field.NewPath("egress_extension")
	tests := []struct {
		name string
		ref  *ateapi.ObjectRef
		want field.ErrorList
	}{
		{"valid", &ateapi.ObjectRef{Name: "guard"}, nil},
		{"missing", nil, field.ErrorList{field.Required(p, "")}},
		{"scoped", &ateapi.ObjectRef{Name: "guard", Atespace: testAtespace}, field.ErrorList{field.Forbidden(p.Child("atespace"), "")}},
	}
	gates := preview.NewForTest(t)
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			req := &ateapi.GetEgressExtensionRequest{EgressExtension: tc.ref}
			assertValidateErr(t, ValidateGetEgressExtensionRequest(t.Context(), gates, req), tc.want)
		})
	}
}

func TestValidateListEgressExtensionsRequest(t *testing.T) {
	tests := []struct {
		name    string
		options *ateapi.ListOptions
		want    field.ErrorList
	}{
		{"default", nil, nil},
		{"negative", &ateapi.ListOptions{PageSize: -1}, field.ErrorList{field.Invalid(field.NewPath("options", "page_size"), nil, "").WithOrigin("minimum")}},
	}
	gates := preview.NewForTest(t)
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			req := &ateapi.ListEgressExtensionsRequest{Options: tc.options}
			assertValidateErr(t, ValidateListEgressExtensionsRequest(t.Context(), gates, req), tc.want)
		})
	}
}

func TestValidateUpdateEgressExtensionRequest(t *testing.T) {
	p := field.NewPath("egress_extension", "metadata")
	tests := []struct {
		name string
		ext  *ateapi.EgressExtension
		want field.ErrorList
	}{
		{"valid", validEgressExtension(), nil},
		{"missing_metadata", validEgressExtension(func(e *ateapi.EgressExtension) { e.Metadata = nil }), field.ErrorList{field.Required(p, "")}},
		{"scoped", validEgressExtension(func(e *ateapi.EgressExtension) { e.Metadata.Atespace = testAtespace }), field.ErrorList{field.Forbidden(p.Child("atespace"), "")}},
		{"invalid_uid", validEgressExtension(func(e *ateapi.EgressExtension) { e.Metadata.Uid = "bad" }), field.ErrorList{field.Invalid(p.Child("uid"), nil, "").WithOrigin("format=k8s-uuid")}},
	}
	gates := preview.NewForTest(t)
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			req := &ateapi.UpdateEgressExtensionRequest{EgressExtension: tc.ext}
			assertValidateErr(t, ValidateUpdateEgressExtensionRequest(t.Context(), gates, req), tc.want)
		})
	}
}

func TestValidateDeleteEgressExtensionRequest(t *testing.T) {
	p := field.NewPath("egress_extension")
	tests := []struct {
		name string
		req  *ateapi.DeleteEgressExtensionRequest
		want field.ErrorList
	}{
		{"valid", &ateapi.DeleteEgressExtensionRequest{EgressExtension: &ateapi.ObjectRef{Name: "guard"}}, nil},
		{"missing", &ateapi.DeleteEgressExtensionRequest{}, field.ErrorList{field.Required(p, "")}},
		{"scoped", &ateapi.DeleteEgressExtensionRequest{EgressExtension: &ateapi.ObjectRef{Name: "guard", Atespace: testAtespace}}, field.ErrorList{field.Forbidden(p.Child("atespace"), "")}},
		{"invalid_uid", &ateapi.DeleteEgressExtensionRequest{EgressExtension: &ateapi.ObjectRef{Name: "guard"}, Options: &ateapi.DeleteOptions{Uid: "bad"}}, field.ErrorList{field.Invalid(field.NewPath("options", "uid"), nil, "").WithOrigin("format=k8s-uuid")}},
	}
	gates := preview.NewForTest(t)
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			assertValidateErr(t, ValidateDeleteEgressExtensionRequest(t.Context(), gates, tc.req), tc.want)
		})
	}
}

func TestValidateEgressExtensionUpdate(t *testing.T) {
	p := field.NewPath("egress_extension")
	valid := validEgressExtension
	immutable := func(name string, fields ...string) field.ErrorList {
		return field.ErrorList{field.Invalid(p.Child(name, fields...), nil, "").WithOrigin("immutable")}
	}
	tests := []struct {
		name     string
		old, new *ateapi.EgressExtension
		want     field.ErrorList
	}{
		{"timeout_only", valid(), valid(func(e *ateapi.EgressExtension) { e.Enforce.MessageTimeoutMillis = 1 }), nil},
		{"service", valid(), valid(func(e *ateapi.EgressExtension) { e.Service.Port++ }), immutable("service")},
		{"enforce_to_observe", valid(), valid(observeOnly), immutable("observe")},
		{"observe_to_enforce", valid(observeOnly), valid(), field.ErrorList{
			field.Invalid(p.Child("observe"), nil, "").WithOrigin("immutable"),
			field.Invalid(p.Child("enforce", "request_body"), nil, "").WithOrigin("immutable"),
			field.Invalid(p.Child("enforce", "response_body"), nil, "").WithOrigin("immutable"),
		}},
		{"request_grant", valid(), valid(func(e *ateapi.EgressExtension) {
			e.Enforce.RequestBody = ateapi.RequestBodyMode_REQUEST_BODY_MODE_BUFFERED
		}), immutable("enforce", "request_body")},
		{"remove_response_grant", valid(func(e *ateapi.EgressExtension) {
			e.Enforce.ResponseBody = ateapi.ResponseBodyMode_RESPONSE_BODY_MODE_STREAMED
		}), valid(), immutable("enforce", "response_body")},
		{"observe_grant", valid(observeOnly), valid(observeOnly, func(e *ateapi.EgressExtension) {
			e.Observe.ResponseBody = ateapi.ResponseBodyMode_RESPONSE_BODY_MODE_STREAMED
		}), immutable("observe")},
	}
	gates := preview.NewForTest(t)
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			assertValidateErr(t, ValidateEgressExtensionUpdate(t.Context(), gates, p, tc.new, tc.old), tc.want)
		})
	}
}

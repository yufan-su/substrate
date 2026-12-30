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

package networkextension_test

import (
	"testing"

	corepb "github.com/envoyproxy/go-control-plane/envoy/config/core/v3"
	modepb "github.com/envoyproxy/go-control-plane/envoy/extensions/filters/http/ext_proc/v3"
	envoypb "github.com/envoyproxy/go-control-plane/envoy/service/ext_proc/v3"
	typepb "github.com/envoyproxy/go-control-plane/envoy/type/v3"
	extensionpb "go.ate.dev/substrate/api/networkextension/v1"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/structpb"
)

// TestEnvoyWireCompatibility compares decoded messages directly because a
// round trip can preserve unknown fields without decoding them.
func TestEnvoyWireCompatibility(t *testing.T) {
	attributes := map[string]*structpb.Struct{
		"envoy.filters.http.ext_proc": {Fields: map[string]*structpb.Value{
			"filter_state['dev.ate.actor.uid']":      structpb.NewStringValue("demo-uid"),
			"filter_state['dev.ate.actor.identity']": structpb.NewStringValue("spiffe://example.test/actor/demo-uid"),
		}},
	}
	envoyHeaders := &envoypb.HttpHeaders{
		Headers: &corepb.HeaderMap{Headers: []*corepb.HeaderValue{
			{Key: "x-tag", RawValue: []byte{0xff}},
			{Key: "x-tag", RawValue: []byte("second")},
		}},
		EndOfStream: true,
	}
	extensionHeaders := &extensionpb.HttpHeaders{
		Headers: &extensionpb.HeaderMap{Headers: []*extensionpb.HeaderValue{
			{Key: "x-tag", RawValue: []byte{0xff}},
			{Key: "x-tag", RawValue: []byte("second")},
		}},
		EndOfStream: true,
	}
	envoyAck := &envoypb.ProcessingResponse_RequestHeaders{RequestHeaders: &envoypb.HeadersResponse{}}
	extensionAck := &extensionpb.ProcessingResponse_RequestHeaders{RequestHeaders: &extensionpb.HeadersResponse{}}
	tests := []struct {
		name             string
		envoy, extension proto.Message
	}{
		{
			name: "request_headers",
			envoy: &envoypb.ProcessingRequest{
				Request:           &envoypb.ProcessingRequest_RequestHeaders{RequestHeaders: envoyHeaders},
				Attributes:        attributes,
				ObservabilityMode: true,
			},
			extension: &extensionpb.ProcessingRequest{
				Request:           &extensionpb.ProcessingRequest_RequestHeaders{RequestHeaders: extensionHeaders},
				Attributes:        attributes,
				ObservabilityMode: true,
			},
		},
		{
			name: "response_headers",
			envoy: &envoypb.ProcessingRequest{
				Request:           &envoypb.ProcessingRequest_ResponseHeaders{ResponseHeaders: &envoypb.HttpHeaders{}},
				ObservabilityMode: true,
			},
			extension: &extensionpb.ProcessingRequest{
				Request:           &extensionpb.ProcessingRequest_ResponseHeaders{ResponseHeaders: &extensionpb.HttpHeaders{}},
				ObservabilityMode: true,
			},
		},
		{
			name: "request_body",
			envoy: &envoypb.ProcessingRequest{Request: &envoypb.ProcessingRequest_RequestBody{
				RequestBody: &envoypb.HttpBody{Body: []byte("upload"), EndOfStream: true},
			}},
			extension: &extensionpb.ProcessingRequest{Request: &extensionpb.ProcessingRequest_RequestBody{
				RequestBody: &extensionpb.HttpBody{Body: []byte("upload"), EndOfStream: true},
			}},
		},
		{
			name: "response_body",
			envoy: &envoypb.ProcessingRequest{Request: &envoypb.ProcessingRequest_ResponseBody{
				ResponseBody: &envoypb.HttpBody{Body: []byte("chunk")},
			}},
			extension: &extensionpb.ProcessingRequest{Request: &extensionpb.ProcessingRequest_ResponseBody{
				ResponseBody: &extensionpb.HttpBody{Body: []byte("chunk")},
			}},
		},
		{
			name:      "request_headers_ack",
			envoy:     &envoypb.ProcessingResponse{Response: envoyAck},
			extension: &extensionpb.ProcessingResponse{Response: extensionAck},
		},
		{
			name: "request_headers_mode_override",
			envoy: &envoypb.ProcessingResponse{
				Response: envoyAck,
				ModeOverride: &modepb.ProcessingMode{
					RequestBodyMode:  modepb.ProcessingMode_BUFFERED,
					ResponseBodyMode: modepb.ProcessingMode_STREAMED,
				},
			},
			extension: &extensionpb.ProcessingResponse{
				Response: extensionAck,
				ModeOverride: &extensionpb.ProcessingMode{
					RequestBodyMode:  extensionpb.ProcessingMode_BUFFERED,
					ResponseBodyMode: extensionpb.ProcessingMode_STREAMED,
				},
			},
		},
		{
			name: "request_body_ack",
			envoy: &envoypb.ProcessingResponse{Response: &envoypb.ProcessingResponse_RequestBody{
				RequestBody: &envoypb.BodyResponse{},
			}},
			extension: &extensionpb.ProcessingResponse{Response: &extensionpb.ProcessingResponse_RequestBody{
				RequestBody: &extensionpb.BodyResponse{},
			}},
		},
		{
			name: "response_body_ack",
			envoy: &envoypb.ProcessingResponse{Response: &envoypb.ProcessingResponse_ResponseBody{
				ResponseBody: &envoypb.BodyResponse{},
			}},
			extension: &extensionpb.ProcessingResponse{Response: &extensionpb.ProcessingResponse_ResponseBody{
				ResponseBody: &extensionpb.BodyResponse{},
			}},
		},
		{
			name: "denial",
			envoy: &envoypb.ProcessingResponse{Response: &envoypb.ProcessingResponse_ImmediateResponse{
				ImmediateResponse: &envoypb.ImmediateResponse{
					Status: &typepb.HttpStatus{Code: typepb.StatusCode_Forbidden},
				},
			}},
			extension: &extensionpb.ProcessingResponse{Response: &extensionpb.ProcessingResponse_ImmediateResponse{
				ImmediateResponse: &extensionpb.ImmediateResponse{
					Status: &extensionpb.HttpStatus{Code: extensionpb.HttpStatus_FORBIDDEN},
				},
			}},
		},
	}
	for _, tc := range tests {
		for _, direction := range []struct {
			name       string
			from, want proto.Message
		}{
			{name: "to_envoy", from: tc.extension, want: tc.envoy},
			{name: "from_envoy", from: tc.envoy, want: tc.extension},
		} {
			t.Run(tc.name+"_"+direction.name, func(t *testing.T) {
				wire, err := proto.Marshal(direction.from)
				if err != nil {
					t.Fatalf("proto.Marshal(%v): %v", direction.from, err)
				}
				got := direction.want.ProtoReflect().New().Interface()
				if err := proto.Unmarshal(wire, got); err != nil {
					t.Fatalf("proto.Unmarshal(%x, %T): %v", wire, got, err)
				}
				if !proto.Equal(got, direction.want) {
					t.Errorf("proto.Unmarshal(%x, %T) = %v, want %v", wire, got, got, direction.want)
				}
			})
		}
	}
}

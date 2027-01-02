// SPDX-License-Identifier: MIT
// Copyright (c) Simple Container

package main

import (
	"encoding/json"
	"testing"

	scpluginv1 "github.com/simple-container-com/api/pkg/plugin/proto/v1"
	mongoApi "github.com/simple-container-com/sc-plugin-mongodb/api"
)

func TestAtlasNetworkAndOplogSettingsCrossScalarTransport(t *testing.T) {
	yes := true
	cidrs := []string{"203.0.113.10/32"}
	const roleArn = "arn:aws:iam::123456789012:role/meeting"
	want := &mongoApi.AtlasConfig{OplogReaders: []string{"meeting/staging"}, AwsIamConsumers: map[string]string{"meeting/staging": roleArn}, NetworkConfig: &mongoApi.AtlasNetworkConfig{AllowAllIps: &yes, AllowCidrs: &cidrs}}
	raw, err := json.Marshal(want)
	if err != nil {
		t.Fatal(err)
	}
	var fields map[string]any
	if err := json.Unmarshal(raw, &fields); err != nil {
		t.Fatal(err)
	}
	// Match the older core serializer: only scalars survive.
	inputs := map[string]*scpluginv1.InputValue{}
	for key, value := range fields {
		if text, ok := value.(string); ok {
			inputs[key] = &scpluginv1.InputValue{Value: &scpluginv1.InputValue_StringValue{StringValue: text}}
		}
	}
	got := &mongoApi.AtlasConfig{}
	if err := decodeInputsAs(inputs, got); err != nil {
		t.Fatal(err)
	}
	if got.AwsIamRoleFor("meeting--staging", "staging") != roleArn || !got.AllowsOplog("meeting", "staging") || !got.NetworkConfig.AllowsAllIPs() || got.NetworkConfig.AllowCidrs == nil || (*got.NetworkConfig.AllowCidrs)[0] != cidrs[0] {
		t.Fatalf("settings lost across plugin bus: %+v", got)
	}
}

func TestAtlasRejectsInvalidCompleteConfig(t *testing.T) {
	inputs := map[string]*scpluginv1.InputValue{"atlasConfigJson": {Value: &scpluginv1.InputValue_StringValue{StringValue: "invalid json"}}}
	if err := decodeInputsAs(inputs, &mongoApi.AtlasConfig{}); err == nil {
		t.Fatal("invalid complete config ignored")
	}
}

func TestLegacyAndHardenedNetworkDefaultsCrossScalarTransport(t *testing.T) {
	for _, disable := range []bool{false, true} {
		inputs := map[string]*scpluginv1.InputValue{}
		if disable {
			inputs["disableDefaultPublicAccess"] = &scpluginv1.InputValue{Value: &scpluginv1.InputValue_BoolValue{BoolValue: true}}
		}
		got := &mongoApi.AtlasConfig{}
		if err := decodeInputsAs(inputs, got); err != nil {
			t.Fatal(err)
		}
		// The scalar still has to cross the bus: a stack that set it early
		// keeps it in server.yaml, and a transport that rejected or dropped
		// the field would fail that stack's provision over a field whose only
		// remaining job is to be ignored.
		if got.DisableDefaultPublicAccess != disable {
			t.Fatalf("deprecated scalar lost across the plugin bus: got %v, want %v", got.DisableDefaultPublicAccess, disable)
		}
		// And it must not decide anything. This used to assert the opposite —
		// that the field was the only thing standing between a default
		// server.yaml and 0.0.0.0/0. Closed is now the default, so neither
		// value of the field opens the cluster.
		if got.NetworkConfig != nil || got.AllowsPublicAccess() {
			t.Fatalf("scalar transport produced a publicly reachable default: %+v", got)
		}
	}
}

// passwordVersion is the Atlas credential-rotation lever, so a transport that
// silently drops it would turn `sc provision` into a no-op that reports
// success — the exact failure mode of setting a knob a stale plugin pin does
// not have. Pin all three shapes it can arrive in: the JSON fallback (what
// AtlasConfig.MarshalJSON emits), and the int/double scalars an older core's
// harvest produces.
func TestAtlasPasswordVersionCrossesTransport(t *testing.T) {
	for _, tc := range []struct {
		name   string
		inputs map[string]*scpluginv1.InputValue
		want   int
	}{
		{
			name:   "complete json fallback",
			inputs: map[string]*scpluginv1.InputValue{"atlasConfigJson": {Value: &scpluginv1.InputValue_StringValue{StringValue: `{"passwordVersion":3}`}}},
			want:   3,
		},
		{
			name:   "int scalar",
			inputs: map[string]*scpluginv1.InputValue{"passwordVersion": {Value: &scpluginv1.InputValue_IntValue{IntValue: 3}}},
			want:   3,
		},
		{
			name:   "double scalar",
			inputs: map[string]*scpluginv1.InputValue{"passwordVersion": {Value: &scpluginv1.InputValue_DoubleValue{DoubleValue: 3}}},
			want:   3,
		},
		{
			// Omitted must decode as 0, which keeps the historical password
			// resource name. A degraded transport may cost an operator a
			// rotation; it must never cause an unasked-for one.
			name:   "unset",
			inputs: map[string]*scpluginv1.InputValue{},
			want:   0,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := &mongoApi.AtlasConfig{}
			if err := decodeInputsAs(tc.inputs, got); err != nil {
				t.Fatal(err)
			}
			if got.PasswordVersion != tc.want {
				t.Fatalf("passwordVersion = %d, want %d (lost across the plugin bus)", got.PasswordVersion, tc.want)
			}
		})
	}
}

// SPDX-License-Identifier: MIT
// Copyright (c) Simple Container

package main

import (
	"encoding/json"
	scpluginv1 "github.com/simple-container-com/api/pkg/plugin/proto/v1"
	mongoApi "github.com/simple-container-com/sc-plugin-mongodb/api"
	"testing"
)

func TestAtlasNetworkAndOplogSettingsCrossScalarTransport(t *testing.T) {
	yes := true
	cidrs := []string{"203.0.113.10/32"}
	want := &mongoApi.AtlasConfig{OplogReaders: []string{"meeting/staging"}, NetworkConfig: &mongoApi.AtlasNetworkConfig{AllowAllIps: &yes, AllowCidrs: &cidrs}}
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
	if !got.AllowsOplog("meeting", "staging") || !got.NetworkConfig.AllowsAllIPs() || got.NetworkConfig.AllowCidrs == nil || (*got.NetworkConfig.AllowCidrs)[0] != cidrs[0] {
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
		if got.NetworkConfig != nil || got.AllowsPublicAccess() == disable {
			t.Fatalf("legacy/scalar default changed: %+v", got)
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

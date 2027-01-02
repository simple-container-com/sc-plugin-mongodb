// SPDX-License-Identifier: MIT
// Copyright (c) Simple Container

package mongodb

import "testing"

func TestNetworkAccessRequiresExplicitOptIn(t *testing.T) {
	no, yes := false, true
	for _, cfg := range []*AtlasNetworkConfig{{}, {AllowAllIps: &no}} {
		if cfg.AllowsAllIPs() {
			t.Fatalf("open by default: %+v", cfg)
		}
	}
	if !(&AtlasNetworkConfig{AllowAllIps: &yes}).AllowsAllIPs() {
		t.Fatal("explicit compatibility opt in ignored")
	}
}

func TestOplogReadersAreScopedToStackAndEnvironment(t *testing.T) {
	cfg := &AtlasConfig{OplogReaders: []string{"meeting/staging"}}
	if !cfg.AllowsOplog("meeting", "staging") {
		t.Fatal("explicit oplog reader rejected")
	}
	for _, identity := range [][2]string{{"meeting", "production"}, {"other", "staging"}, {"meeting", ""}, {"", "staging"}} {
		if cfg.AllowsOplog(identity[0], identity[1]) {
			t.Fatalf("unexpected grant to %v", identity)
		}
	}
	cfg.OplogReaders = []string{"*", "meeting"}
	if cfg.AllowsOplog("meeting", "staging") {
		t.Fatal("wildcard/bare name must not grant access")
	}
}

// TestPublicAccessIsClosedByDefault is the inverse of the test that used to
// stand here. That one asserted "missing networkConfig must retain 0.0.0.0/0"
// — it pinned the open default as a compatibility guarantee, which is exactly
// the behaviour being removed, so it is replaced rather than amended.
func TestPublicAccessIsClosedByDefault(t *testing.T) {
	no, yes := false, true
	for name, cfg := range map[string]*AtlasConfig{
		"no networkConfig at all":           {},
		"an empty networkConfig":            {NetworkConfig: &AtlasNetworkConfig{}},
		"allowAllIps explicitly false":      {NetworkConfig: &AtlasNetworkConfig{AllowAllIps: &no}},
		"the deprecated field set":          {DisableDefaultPublicAccess: true},
		"the deprecated field set to false": {DisableDefaultPublicAccess: false},
		"cidrs but no allowAllIps": {NetworkConfig: &AtlasNetworkConfig{
			AllowCidrs: &[]string{"203.0.113.10/32"},
		}},
	} {
		if cfg.AllowsPublicAccess() {
			t.Fatalf("%s must not open the cluster to 0.0.0.0/0: %+v", name, cfg)
		}
	}

	// The one way in, and it has to be typed out.
	if !(&AtlasConfig{NetworkConfig: &AtlasNetworkConfig{AllowAllIps: &yes}}).AllowsPublicAccess() {
		t.Fatal("explicit allowAllIps: true was refused — there would then be no way to be public at all")
	}

	// A nil receiver reaches this through a resource with no config block;
	// closed is the only safe answer.
	var nilCfg *AtlasConfig
	if nilCfg.AllowsPublicAccess() {
		t.Fatal("nil config must read as closed")
	}
}

// TestDisableDefaultPublicAccessIsANoOp pins the field as accepted-and-ignored.
// It must keep decoding — a stack that opted in early still has it in
// server.yaml — but it no longer changes anything, in either direction.
func TestDisableDefaultPublicAccessIsANoOp(t *testing.T) {
	yes := true
	with := &AtlasConfig{DisableDefaultPublicAccess: true, NetworkConfig: &AtlasNetworkConfig{AllowAllIps: &yes}}
	if !with.AllowsPublicAccess() {
		t.Fatal("the deprecated field must not override an explicit allowAllIps: true")
	}
}

func TestDeclaresNetworkPosture(t *testing.T) {
	no := false
	for name, tc := range map[string]struct {
		cfg  *AtlasConfig
		want bool
	}{
		"nil config":                            {nil, false},
		"no networkConfig":                      {&AtlasConfig{}, false},
		"empty networkConfig":                   {&AtlasConfig{NetworkConfig: &AtlasNetworkConfig{}}, false},
		"empty cidr list":                       {&AtlasConfig{NetworkConfig: &AtlasNetworkConfig{AllowCidrs: &[]string{}}}, false},
		"allowAllIps false is a decision":       {&AtlasConfig{NetworkConfig: &AtlasNetworkConfig{AllowAllIps: &no}}, true},
		"cidrs":                                 {&AtlasConfig{NetworkConfig: &AtlasNetworkConfig{AllowCidrs: &[]string{"203.0.113.10/32"}}}, true},
		"private link":                          {&AtlasConfig{NetworkConfig: &AtlasNetworkConfig{PrivateLinkEndpoint: &PrivateLinkEndpoint{ProviderName: "AWS"}}}, true},
		"the deprecated field is NOT a posture": {&AtlasConfig{DisableDefaultPublicAccess: true}, false},
	} {
		if got := tc.cfg.DeclaresNetworkPosture(); got != tc.want {
			t.Fatalf("%s: DeclaresNetworkPosture() = %v, want %v", name, got, tc.want)
		}
	}
}

// TestMayHoldLegacyPublicEntry pins the predicate the closed-by-default warning
// is gated on. The old default created the 0.0.0.0/0 entry only when
// `networkConfig` was absent AND `disableDefaultPublicAccess` was unset — the
// old code read `if c.NetworkConfig == nil && c.DisableDefaultPublicAccess {
// return false }` before falling through to a nil-receiver AllowsAllIPs() that
// answered true. So `networkConfig: {}` and the deprecated flag on its own never
// produced an entry, and a stack in either shape has nothing in its Pulumi state
// for this provision to collide with. Warning them is false, which is why this
// is narrower than !DeclaresNetworkPosture().
func TestMayHoldLegacyPublicEntry(t *testing.T) {
	yes, no := true, false
	for name, tc := range map[string]struct {
		cfg  *AtlasConfig
		want bool
	}{
		"nil config": {nil, false},
		"no networkConfig, flag unset: the one case":   {&AtlasConfig{}, true},
		"no networkConfig, deprecated flag set":        {&AtlasConfig{DisableDefaultPublicAccess: true}, false},
		"empty networkConfig never made an entry":      {&AtlasConfig{NetworkConfig: &AtlasNetworkConfig{}}, false},
		"empty cidr list is still a networkConfig":     {&AtlasConfig{NetworkConfig: &AtlasNetworkConfig{AllowCidrs: &[]string{}}}, false},
		"allowAllIps true: declared, nothing to lose":  {&AtlasConfig{NetworkConfig: &AtlasNetworkConfig{AllowAllIps: &yes}}, false},
		"allowAllIps true beside the deprecated flag":  {&AtlasConfig{DisableDefaultPublicAccess: true, NetworkConfig: &AtlasNetworkConfig{AllowAllIps: &yes}}, false},
		"allowAllIps false: the decision is on record": {&AtlasConfig{NetworkConfig: &AtlasNetworkConfig{AllowAllIps: &no}}, false},
		"cidrs declared": {&AtlasConfig{NetworkConfig: &AtlasNetworkConfig{AllowCidrs: &[]string{"203.0.113.10/32"}}}, false},
	} {
		if got := tc.cfg.MayHoldLegacyPublicEntry(); got != tc.want {
			t.Fatalf("%s: MayHoldLegacyPublicEntry() = %v, want %v", name, got, tc.want)
		}
	}
}

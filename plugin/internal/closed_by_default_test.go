// SPDX-License-Identifier: MIT
// Copyright (c) Simple Container

package mongodb

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"testing"

	"github.com/pulumi/pulumi-mongodbatlas/sdk/v3/go/mongodbatlas"
	"github.com/pulumi/pulumi/sdk/v3/go/common/resource"
	sdk "github.com/pulumi/pulumi/sdk/v3/go/pulumi"
	"github.com/samber/lo"
	"github.com/simple-container-com/api/pkg/api"
	"github.com/simple-container-com/api/pkg/api/logger"
	pApi "github.com/simple-container-com/api/pkg/clouds/pulumi/api"
	mongoApi "github.com/simple-container-com/sc-plugin-mongodb/api"
)

// capturingLog is a logger.Logger that keeps every formatted line. Closing the
// default turns a silent behaviour into a loud one, so the warning text is part
// of the change and is asserted rather than eyeballed in test output.
type capturingLog struct {
	mu    sync.Mutex
	lines map[string][]string
}

func newCapturingLog() *capturingLog { return &capturingLog{lines: map[string][]string{}} }

func (l *capturingLog) record(level, format string, a ...any) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.lines[level] = append(l.lines[level], fmt.Sprintf(format, a...))
}

func (l *capturingLog) Error(_ context.Context, f string, a ...any) { l.record("error", f, a...) }
func (l *capturingLog) Warn(_ context.Context, f string, a ...any)  { l.record("warn", f, a...) }
func (l *capturingLog) Info(_ context.Context, f string, a ...any)  { l.record("info", f, a...) }
func (l *capturingLog) Debug(_ context.Context, f string, a ...any) { l.record("debug", f, a...) }

func (l *capturingLog) SetLogLevel(ctx context.Context, _ int) context.Context { return ctx }
func (l *capturingLog) Silent(ctx context.Context) context.Context             { return ctx }

// at joins every line logged at one level, so a test can assert on the text an
// operator sees without depending on how many other lines a provision emits.
func (l *capturingLog) at(level string) string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return strings.Join(l.lines[level], "\n")
}

var _ logger.Logger = (*capturingLog)(nil)

// protectRecordingMocks records the `protect` flag each resource is registered
// with. The compatibility harness cannot: its mock keeps Inputs only, and
// sdk.Protect is a resource OPTION, not an input — it travels in the register
// RPC. Protecting the access-list entry is what makes closing the default a
// migration instead of a silent delete, so it needs its own assertion.
type protectRecordingMocks struct {
	mu      sync.Mutex
	protect map[string]bool
}

func (m *protectRecordingMocks) Call(a sdk.MockCallArgs) (resource.PropertyMap, error) {
	return a.Args, nil
}

func (m *protectRecordingMocks) NewResource(a sdk.MockResourceArgs) (string, resource.PropertyMap, error) {
	m.mu.Lock()
	if a.RegisterRPC != nil {
		m.protect[a.TypeToken+"/"+a.Name] = a.RegisterRPC.GetProtect()
	}
	m.mu.Unlock()
	out := a.Inputs.Copy()
	if a.TypeToken == "random:index/randomPassword:RandomPassword" {
		out["result"] = resource.NewStringProperty("test-password")
	}
	if a.TypeToken == "mongodbatlas:index/cluster:Cluster" {
		out["mongoUri"] = resource.NewStringProperty("mongodb+srv://example.net")
		out["mongoUriWithOptions"] = resource.NewStringProperty("mongodb+srv://example.net/?retryWrites=true")
		out["connectionStrings"] = resource.NewArrayProperty(nil)
	}
	return a.Name, out, nil
}

// provisionCluster renders one cluster and reports what the operator was told
// and which resources were registered protected.
func provisionCluster(t *testing.T, cfg *mongoApi.AtlasConfig) (*capturingLog, map[string]bool) {
	t.Helper()
	log := newCapturingLog()
	mocks := &protectRecordingMocks{protect: map[string]bool{}}
	err := sdk.RunErr(func(ctx *sdk.Context) error {
		provider, err := mongodbatlas.NewProvider(ctx, "atlas", nil)
		if err != nil {
			return err
		}
		_, err = Cluster(ctx, api.Stack{Name: "parent"}, api.ResourceInput{
			Descriptor:  &api.ResourceDescriptor{Name: "mongodb", Type: mongoApi.ResourceTypeMongodbAtlas, Config: api.Config{Config: cfg}},
			StackParams: &api.StackParams{StackName: "parent", Environment: "prod"},
		}, pApi.ProvisionParams{
			Provider:    provider,
			Log:         log,
			ParentStack: &pApi.ParentInfo{StackName: "parent", StackEnv: "prod"},
		})
		return err
	}, sdk.WithMocks("project", "stack", mocks))
	if err != nil {
		t.Fatal(err)
	}
	return log, mocks.protect
}

func baseAtlasConfig() *mongoApi.AtlasConfig {
	return &mongoApi.AtlasConfig{InstanceSize: "M10", Region: "EU_WEST_1", CloudProvider: "AWS"}
}

// TestClosedByDefaultWarnsWithAWayOut covers the case that makes this change
// operationally awkward: an EXISTING cluster whose server.yaml says nothing.
// Its access-list entry may or may not be protected — #18 added the protection,
// so state written by an earlier release has the entry without it and the
// delete goes through — and the operator can only get past either outcome by
// choosing. A warning that announced the new default without naming the
// resource, both outcomes and the project-wide blast radius would leave them
// acting on a promise that does not hold for their stack, so the text is
// asserted, not just its presence.
func TestClosedByDefaultWarnsWithAWayOut(t *testing.T) {
	log, _ := provisionCluster(t, baseAtlasConfig())
	warn := log.at("warn")

	if !strings.Contains(warn, "CLOSED BY DEFAULT") {
		t.Fatalf("no closed-by-default warning was logged; warnings were:\n%s", warn)
	}
	for _, want := range []string{
		"parent--mongodb--prod-ip-access-list", // the exact resource to unprotect
		"pulumi state unprotect",               // how to close it
		"allowAllIps: true",                    // how to keep it open
		"allowCidrs",                           // how to narrow it
		"allowAllIps: false",                   // how to record "closed" and silence this
		"DECIDE BEFORE YOU PROVISION",          // neither outcome is recoverable after the fact
		"v2026.11.13-815dda7",                  // which release's state is protected
		"NOT protected",                        // and what happens to state written before it
		"PROJECT-WIDE",                         // deleting it also cuts off the project's other clusters
	} {
		if !strings.Contains(warn, want) {
			t.Errorf("warning does not mention %q — an operator cannot act on it:\n%s", want, warn)
		}
	}
	// The promise this warning used to make. It holds only for state written by
	// v2026.11.13-815dda7 or later, and an operator of an older stack who
	// believes it provisions straight into an outage, so it must not come back.
	if strings.Contains(warn, "this provision fails until you choose") {
		t.Errorf("the warning promises the provision will stop, which is false for state written before #18:\n%s", warn)
	}
}

// TestPublicAccessEntryStaysProtected pins the option that makes the migration
// fail-closed in both directions: Pulumi refuses to delete a protected
// resource, so the entry can be neither silently dropped by this change nor
// silently severed by a sibling stack's destroy.
func TestPublicAccessEntryStaysProtected(t *testing.T) {
	cfg := baseAtlasConfig()
	cfg.NetworkConfig = &mongoApi.AtlasNetworkConfig{AllowAllIps: lo.ToPtr(true)}
	log, protect := provisionCluster(t, cfg)

	const key = "mongodbatlas:index/projectIpAccessList:ProjectIpAccessList/parent--mongodb--prod-ip-access-list"
	got, ok := protect[key]
	if !ok {
		t.Fatalf("allowAllIps: true did not register %s; registered: %v", key, protect)
	}
	if !got {
		t.Error("the 0.0.0.0/0 access-list entry is not protected — a sibling stack's destroy can sever it for the whole Atlas project")
	}
	// Opting in is allowed, but it is not allowed to be quiet.
	if warn := log.at("warn"); !strings.Contains(warn, "PUBLIC ACCESS") || !strings.Contains(warn, "0.0.0.0/0") {
		t.Errorf("an explicitly public cluster provisioned without warning:\n%s", warn)
	}
}

// TestDeclaredPostureIsNotWarnedAbout: the warning is for an operator who never
// chose. One who set allowCidrs has chosen, and warning them on every provision
// is how a warning becomes noise and stops being read.
func TestDeclaredPostureIsNotWarnedAbout(t *testing.T) {
	for name, networkConfig := range map[string]*mongoApi.AtlasNetworkConfig{
		"cidrs":             {AllowCidrs: lo.ToPtr([]string{"203.0.113.10/32"})},
		"allowAllIps false": {AllowAllIps: lo.ToPtr(false)},
	} {
		t.Run(name, func(t *testing.T) {
			cfg := baseAtlasConfig()
			cfg.NetworkConfig = networkConfig
			log, protect := provisionCluster(t, cfg)
			if warn := log.at("warn"); strings.Contains(warn, "CLOSED BY DEFAULT") {
				t.Errorf("warned a stack that declared its posture:\n%s", warn)
			}
			for key := range protect {
				if strings.Contains(key, "-ip-access-list") {
					t.Errorf("%s declared no public access but %s was registered", name, key)
				}
			}
		})
	}
}

// TestDeprecatedDisableFieldIsAnnounced: the field's godoc promises the plugin
// says it is no longer needed. A deprecation nobody is told about is a field
// that stays in every server.yaml forever.
func TestDeprecatedDisableFieldIsAnnounced(t *testing.T) {
	cfg := baseAtlasConfig()
	cfg.DisableDefaultPublicAccess = true
	log, protect := provisionCluster(t, cfg)

	info := log.at("info")
	if !strings.Contains(info, "disableDefaultPublicAccess") || !strings.Contains(info, "no-op") {
		t.Errorf("the deprecated field was accepted silently:\n%s", info)
	}
	// Ignored means ignored: it must not open the cluster.
	for key := range protect {
		if strings.Contains(key, "-ip-access-list") {
			t.Errorf("the deprecated field still registered %s", key)
		}
	}
	// But it must NOT draw the migration warning either. A stack that set this
	// flag never had the 0.0.0.0/0 entry created — the old AllowsPublicAccess
	// returned false for `networkConfig` absent + the flag set — so there is
	// nothing in its state for this provision to delete, and telling its
	// operator to decide before provisioning is crying wolf. Raised by Cre-eD
	// on #24.
	if warn := log.at("warn"); strings.Contains(warn, "CLOSED BY DEFAULT") {
		t.Errorf("warned a stack that never had the entry to begin with:\n%s", warn)
	}
	// It is still told that the cluster is closed, at info level, because
	// otherwise this is the one config shape that hears nothing at all about
	// who may reach the cluster.
	if !strings.Contains(info, "closed to the internet") {
		t.Errorf("the closed posture was not stated at all:\n%s", info)
	}
}

// TestEmptyNetworkConfigIsNotWarnedAbout is the other config Cre-eD named:
// `networkConfig: {}` declares no posture, so the old warning fired on it, but
// the old default never created the entry for a non-nil networkConfig either.
// Same reasoning, different shape, and the gate has to cover both.
func TestEmptyNetworkConfigIsNotWarnedAbout(t *testing.T) {
	cfg := baseAtlasConfig()
	cfg.NetworkConfig = &mongoApi.AtlasNetworkConfig{}
	log, protect := provisionCluster(t, cfg)

	if warn := log.at("warn"); strings.Contains(warn, "CLOSED BY DEFAULT") {
		t.Errorf("warned an empty networkConfig, which never had the entry:\n%s", warn)
	}
	if info := log.at("info"); !strings.Contains(info, "closed to the internet") {
		t.Errorf("the closed posture was not stated at all:\n%s", info)
	}
	for key := range protect {
		if strings.Contains(key, "-ip-access-list") {
			t.Errorf("an empty networkConfig registered %s", key)
		}
	}
}

// TestAllowAllCidrIsWarnedAbout covers the hole the closed-by-default change
// would otherwise leave: `allowCidrs: ["0.0.0.0/0"]` is the public posture
// written in the narrow field, and before this it provisioned with nothing but
// an info line saying a CIDR was allowed. It is still honoured — so the test
// also pins that it is honoured — but it must be loud, and the spellings an
// operator can write are not limited to the two literals, so each is driven
// through the real provision rather than through isAllowAllCidr alone.
func TestAllowAllCidrIsWarnedAbout(t *testing.T) {
	for name, cidr := range map[string]string{
		"ipv4":                "0.0.0.0/0",
		"ipv6":                "::/0",
		"ipv6 padded":         "0000:0000:0000:0000:0000:0000:0000:0000/0",
		"address with a /0":   "198.51.100.7/0",
		"surrounded by space": " 0.0.0.0/0 ",
	} {
		t.Run(name, func(t *testing.T) {
			cfg := baseAtlasConfig()
			cfg.NetworkConfig = &mongoApi.AtlasNetworkConfig{AllowCidrs: lo.ToPtr([]string{cidr})}
			log, protect := provisionCluster(t, cfg)

			warn := log.at("warn")
			if !strings.Contains(warn, "ALLOW-ALL CIDR") {
				t.Fatalf("%q provisioned without an allow-all warning; warnings were:\n%s", cidr, warn)
			}
			for _, want := range []string{
				cidr,                                // which entry is the problem
				"allowAllIps: true",                 // what to say if it is meant
				"allowCidrs: [<your egress IP>/32]", // what to say if it is not
				"two",                               // and that the switch takes two provisions
				"rename the existing resource in Pulumi state",
			} {
				if !strings.Contains(warn, want) {
					t.Errorf("warning does not mention %q — an operator cannot act on it:\n%s", want, warn)
				}
			}
			// The advice this warning used to give. Swapping the per-CIDR entry
			// for the allowAllIps one in a single provision can delete the entry
			// that was just created, because both carry the same Atlas project
			// and CIDR — so the bare "say allowAllIps: true instead" must not
			// come back. Raised by Cre-eD on #24.
			if strings.Contains(warn, "say `allowAllIps: true` instead") {
				t.Errorf("the warning advises a one-provision swap that can cut access:\n%s", warn)
			}

			// Warning, not refusing: the entry is still created, and it is
			// still the unprotected per-CIDR resource rather than the
			// protected `-ip-access-list` one. Both halves are what the
			// warning tells the operator, so both are asserted.
			var found bool
			for key, isProtected := range protect {
				if strings.Contains(key, "-ip-access-list") {
					t.Errorf("an allowCidrs stack registered the allowAllIps resource %s", key)
				}
				if strings.Contains(key, "ProjectIpAccessList") {
					found = true
					if isProtected {
						t.Errorf("%s is protected, but the warning tells the operator it is not", key)
					}
				}
			}
			if !found {
				t.Errorf("no access-list entry was registered at all — the warning must not have become a refusal: %v", protect)
			}
		})
	}
}

// TestNarrowCidrIsNotWarnedAbout is the other half: a warning that fires on a
// /32 is noise, and noise is how the allow-all case stops being read. The
// malformed case is here because parsing is now in the path — a CIDR Atlas will
// reject must still reach Atlas to be rejected there, not die in a warning.
func TestNarrowCidrIsNotWarnedAbout(t *testing.T) {
	for name, cidr := range map[string]string{
		"ipv4 host":    "203.0.113.10/32",
		"ipv4 network": "203.0.113.0/24",
		"ipv6 network": "2001:db8::/32",
		"malformed":    "not-a-cidr",
	} {
		t.Run(name, func(t *testing.T) {
			cfg := baseAtlasConfig()
			cfg.NetworkConfig = &mongoApi.AtlasNetworkConfig{AllowCidrs: lo.ToPtr([]string{cidr})}
			log, _ := provisionCluster(t, cfg)
			if warn := log.at("warn"); strings.Contains(warn, "ALLOW-ALL CIDR") {
				t.Errorf("%q was warned about as allow-all:\n%s", cidr, warn)
			}
		})
	}
}

// TestAllowAllCidrSetIsWarnedAbout closes the gap Cre-eD found in the
// entry-by-entry check: `0.0.0.0/1` and `128.0.0.0/1` are two ordinary halves
// and neither is a /0, so isAllowAllCidr passes both and the cluster ends up
// public with nothing said. The split can be wider than two, and it can be
// IPv6, so the coverage test is driven through the real provision for each.
func TestAllowAllCidrSetIsWarnedAbout(t *testing.T) {
	for name, cidrs := range map[string][]string{
		"two ipv4 halves":    {"0.0.0.0/1", "128.0.0.0/1"},
		"four ipv4 quarters": {"0.0.0.0/2", "64.0.0.0/2", "128.0.0.0/2", "192.0.0.0/2"},
		"out of order":       {"128.0.0.0/1", "0.0.0.0/1"},
		"with a narrow one":  {"203.0.113.10/32", "0.0.0.0/1", "128.0.0.0/1"},
		"overlapping":        {"0.0.0.0/1", "64.0.0.0/2", "128.0.0.0/1"},
		"two ipv6 halves":    {"::/1", "8000::/1"},
		"padded halves":      {" 0.0.0.0/1 ", "128.0.0.0/1"},
	} {
		t.Run(name, func(t *testing.T) {
			cfg := baseAtlasConfig()
			cfg.NetworkConfig = &mongoApi.AtlasNetworkConfig{AllowCidrs: lo.ToPtr(cidrs)}
			log, protect := provisionCluster(t, cfg)

			warn := log.at("warn")
			if !strings.Contains(warn, "ALLOW-ALL CIDR SET") {
				t.Fatalf("%v provisioned without a set-coverage warning; warnings were:\n%s", cidrs, warn)
			}
			// Warning, not refusing: every entry the operator asked for is
			// still created, exactly as for the single allow-all CIDR.
			var found bool
			for key := range protect {
				if strings.Contains(key, "-ip-access-list") {
					t.Errorf("an allowCidrs stack registered the allowAllIps resource %s", key)
				}
				if strings.Contains(key, "ProjectIpAccessList") {
					found = true
				}
			}
			if !found {
				t.Errorf("no access-list entry was registered — the warning must not have become a refusal: %v", protect)
			}
		})
	}
}

// TestNarrowCidrSetIsNotWarnedAbout is its other half. A set warning that fires
// on CIDRs leaving any address uncovered is worse than no set warning at all:
// it would fire on the recommended shape, and a warning on the recommended
// shape is a warning nobody reads.
func TestNarrowCidrSetIsNotWarnedAbout(t *testing.T) {
	for name, cidrs := range map[string][]string{
		"two egress ips":             {"203.0.113.10/32", "198.51.100.7/32"},
		"one half only":              {"0.0.0.0/1"},
		"a gap in the middle":        {"0.0.0.0/2", "128.0.0.0/1"},
		"halves of two families":     {"0.0.0.0/1", "8000::/1"},
		"almost everything":          {"0.0.0.0/1", "128.0.0.0/2", "192.0.0.0/3"},
		"malformed beside a narrow":  {"not-a-cidr", "203.0.113.10/32"},
		"networks but not the space": {"10.0.0.0/8", "172.16.0.0/12", "192.168.0.0/16"},
	} {
		t.Run(name, func(t *testing.T) {
			cfg := baseAtlasConfig()
			cfg.NetworkConfig = &mongoApi.AtlasNetworkConfig{AllowCidrs: lo.ToPtr(cidrs)}
			log, _ := provisionCluster(t, cfg)
			if warn := log.at("warn"); strings.Contains(warn, "ALLOW-ALL CIDR") {
				t.Errorf("%v was warned about as allow-all:\n%s", cidrs, warn)
			}
		})
	}
}

// TestPaddedCidrIsFlagged: a CIDR with whitespace around it reaches Atlas as
// written, which Atlas may reject, and it is in the Pulumi resource name too.
// The plugin does not trim it — that would rename a live resource — so the only
// correct response is to say so. The second half of Cre-eD's isAllowAllCidr
// point.
func TestPaddedCidrIsFlagged(t *testing.T) {
	cfg := baseAtlasConfig()
	cfg.NetworkConfig = &mongoApi.AtlasNetworkConfig{AllowCidrs: lo.ToPtr([]string{" 203.0.113.10/32 "})}
	log, _ := provisionCluster(t, cfg)

	warn := log.at("warn")
	if !strings.Contains(warn, "PADDED CIDR") {
		t.Fatalf("a padded CIDR was accepted silently; warnings were:\n%s", warn)
	}
	if !strings.Contains(warn, "203.0.113.10/32") {
		t.Errorf("the warning does not show the intended value:\n%s", warn)
	}
	// Flagged, not trimmed: the value Atlas gets is unchanged, so the resource
	// is not renamed behind the operator's back.
	if info := log.at("info"); !strings.Contains(info, " 203.0.113.10/32 ") {
		t.Errorf("the padded value was not provisioned as written:\n%s", info)
	}
}

// TestNarrowCidrIsNotPaddingWarned keeps the padding warning off the ordinary
// case, for the same noise reason as everything else in this file.
func TestNarrowCidrIsNotPaddingWarned(t *testing.T) {
	cfg := baseAtlasConfig()
	cfg.NetworkConfig = &mongoApi.AtlasNetworkConfig{AllowCidrs: lo.ToPtr([]string{"203.0.113.10/32"})}
	log, _ := provisionCluster(t, cfg)
	if warn := log.at("warn"); strings.Contains(warn, "PADDED CIDR") {
		t.Errorf("a clean CIDR was flagged as padded:\n%s", warn)
	}
}

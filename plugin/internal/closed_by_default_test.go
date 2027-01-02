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
// Its access-list entry is protected, so the next provision fails rather than
// deleting it, and the operator can only get past that by choosing. A warning
// that announced the new default without naming the resource to unprotect
// would leave them reading Pulumi's refusal with no idea what to do, so the
// text is asserted, not just its presence.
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
	} {
		if !strings.Contains(warn, want) {
			t.Errorf("warning does not mention %q — an operator cannot act on it:\n%s", want, warn)
		}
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
	log, _ := provisionCluster(t, cfg)

	info := log.at("info")
	if !strings.Contains(info, "disableDefaultPublicAccess") || !strings.Contains(info, "no-op") {
		t.Errorf("the deprecated field was accepted silently:\n%s", info)
	}
	// Ignored means ignored: it must not be read as a declared posture, so the
	// closed-by-default warning still has to fire.
	if warn := log.at("warn"); !strings.Contains(warn, "CLOSED BY DEFAULT") {
		t.Errorf("the deprecated field suppressed the closed-by-default warning:\n%s", warn)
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
			} {
				if !strings.Contains(warn, want) {
					t.Errorf("warning does not mention %q — an operator cannot act on it:\n%s", want, warn)
				}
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

// SPDX-License-Identifier: MIT
// Copyright (c) Simple Container

package mongodb

import (
	"sort"
	"strings"
	"testing"

	sdk "github.com/pulumi/pulumi/sdk/v3/go/pulumi"
	"github.com/simple-container-com/api/pkg/api"
	pApi "github.com/simple-container-com/api/pkg/clouds/pulumi/api"
	mongoApi "github.com/simple-container-com/sc-plugin-mongodb/api"
)

const passwordToken = "random:index/randomPassword:RandomPassword/"

// passwordNames returns the logical names of every generated password in the
// graph, with the resource-type token stripped.
func passwordNames(graph mongoGraph) []string {
	var out []string
	for key := range graph.resources {
		if name, ok := strings.CutPrefix(key, passwordToken); ok {
			out = append(out, name)
		}
	}
	sort.Strings(out)
	return out
}

func userNames(graph mongoGraph) []string {
	var out []string
	for key := range graph.resources {
		if name, ok := strings.CutPrefix(key, "mongodbatlas:index/databaseUser:DatabaseUser/"); ok {
			out = append(out, name)
		}
	}
	sort.Strings(out)
	return out
}

func TestDbUserPasswordResourceName(t *testing.T) {
	for _, tc := range []struct {
		name    string
		version int
		want    string
	}{
		// 0 (unset) and 1 must be byte-for-byte the pre-rotation name, or
		// every existing stack would regenerate its password on the next
		// provision and break every consumer at once.
		{name: "unset", version: 0, want: "project-app-password"},
		{name: "one", version: 1, want: "project-app-password"},
		{name: "two", version: 2, want: "project-app-password-v2"},
		{name: "seventeen", version: 17, want: "project-app-password-v17"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := dbUserPasswordResourceName("project", "app", tc.version); got != tc.want {
				t.Errorf("dbUserPasswordResourceName(version=%d) = %q, want %q", tc.version, got, tc.want)
			}
		})
	}
}

// renderClusterWithConfig provisions a non-adopted cluster so the parent-side
// admin/developer users are registered.
func renderClusterWithConfig(t *testing.T, cfg *mongoApi.AtlasConfig) mongoGraph {
	t.Helper()
	return renderMongoGraph(t, func(ctx *sdk.Context, params pApi.ProvisionParams, _ *compatibilityCollector) error {
		_, err := Cluster(ctx, api.Stack{Name: "myexample-co"}, api.ResourceInput{
			Descriptor:  &api.ResourceDescriptor{Name: "mongodb", Type: mongoApi.ResourceTypeMongodbAtlas, Config: api.Config{Config: cfg}},
			StackParams: &api.StackParams{StackName: "myexample-co", Environment: "prod"},
		}, params)
		return err
	})
}

func atlasConfigWithUsers(version int) *mongoApi.AtlasConfig {
	return &mongoApi.AtlasConfig{
		Admins: []string{"dbadmin"}, Developers: []string{"backup"},
		InstanceSize: "M20", Region: "EU_CENTRAL_1", CloudProvider: "AWS",
		PasswordVersion: version,
	}
}

func TestClusterPasswordVersionUnsetOrOneKeepsLegacyNames(t *testing.T) {
	legacy := []string{
		"myexample-co--mongodb--prod-backup-password",
		"myexample-co--mongodb--prod-dbadmin-password",
	}
	for _, version := range []int{0, 1} {
		got := passwordNames(renderClusterWithConfig(t, atlasConfigWithUsers(version)))
		if len(got) != len(legacy) {
			t.Fatalf("passwordVersion=%d registered %v, want %v", version, got, legacy)
		}
		for i, name := range got {
			if name != legacy[i] {
				t.Errorf("passwordVersion=%d: password %d is %q, want the legacy name %q", version, i, name, legacy[i])
			}
		}
	}
}

// A bump must rotate the password and nothing else: same Atlas user resource,
// same exports. Changing only DatabaseUser.Password is an in-place Atlas PATCH,
// so the user keeps its roles and scopes instead of being deleted and re-added.
func TestClusterPasswordVersionRotatesOnlyThePassword(t *testing.T) {
	before := renderClusterWithConfig(t, atlasConfigWithUsers(0))
	after := renderClusterWithConfig(t, atlasConfigWithUsers(3))

	wantRotated := []string{
		"myexample-co--mongodb--prod-backup-password-v3",
		"myexample-co--mongodb--prod-dbadmin-password-v3",
	}
	got := passwordNames(after)
	if len(got) != len(wantRotated) {
		t.Fatalf("passwordVersion=3 registered passwords %v, want %v", got, wantRotated)
	}
	for i, name := range got {
		if name != wantRotated[i] {
			t.Errorf("password %d is %q, want %q", i, name, wantRotated[i])
		}
	}

	// Every other resource keeps its identity, so the bump plans one
	// create + one delete per password and no replacements elsewhere.
	if len(after.resources) != len(before.resources) {
		t.Errorf("passwordVersion=3 registered %d resources, want %d — only the password names may change",
			len(after.resources), len(before.resources))
	}
	beforeUsers, afterUsers := userNames(before), userNames(after)
	if strings.Join(beforeUsers, ",") != strings.Join(afterUsers, ",") {
		t.Errorf("database users renamed by the bump: %v -> %v (a rename replaces the Atlas user instead of PATCHing its password)",
			beforeUsers, afterUsers)
	}
}

// The exports are the consumer contract: a rotation must publish the new
// password under the names consumers already read.
func TestPasswordVersionKeepsExportNames(t *testing.T) {
	cfg := func(version int) *mongoApi.AtlasConfig {
		return &mongoApi.AtlasConfig{
			Admins: []string{"dbadmin"}, Developers: []string{"backup"},
			InstanceSize: "M20", Region: "EU_CENTRAL_1", CloudProvider: "AWS",
			PasswordVersion: version,
		}
	}
	before, after := renderExports(t, cfg(0)), renderExports(t, cfg(4))
	beforeKeys, afterKeys := keysOf(before), keysOf(after)
	sort.Strings(beforeKeys)
	sort.Strings(afterKeys)
	if strings.Join(beforeKeys, ",") != strings.Join(afterKeys, ",") {
		t.Errorf("export names changed by passwordVersion bump:\nbefore %v\nafter  %v", beforeKeys, afterKeys)
	}
}

func TestNegativePasswordVersionRejected(t *testing.T) {
	cfg := atlasConfigWithUsers(-1)
	_, err := Cluster(nil, api.Stack{Name: "myexample-co"}, api.ResourceInput{
		Descriptor:  &api.ResourceDescriptor{Name: "mongodb", Type: mongoApi.ResourceTypeMongodbAtlas, Config: api.Config{Config: cfg}},
		StackParams: &api.StackParams{StackName: "myexample-co", Environment: "prod"},
	}, pApi.ProvisionParams{})
	if err == nil {
		t.Fatal("negative passwordVersion accepted")
	}
	if !strings.Contains(err.Error(), "passwordVersion") {
		t.Errorf("error %q does not name the offending field", err)
	}
}

// The per-consumer service user is the one behind MONGO_PASSWORD/MONGO_URI —
// the credential class that was actually leaked — and the derived oplog user
// must rotate with it rather than being left on the old password.
func TestServiceUserPasswordVersionRotatesIncludingOplogUser(t *testing.T) {
	render := func(version int) mongoGraph {
		return renderMongoGraph(t, func(ctx *sdk.Context, params pApi.ProvisionParams, c *compatibilityCollector) error {
			return appendUsesResourceContext(ctx, appendParams{
				stack:     api.Stack{Name: "app"},
				collector: c,
				input: api.ResourceInput{
					Descriptor:  &api.ResourceDescriptor{Type: mongoApi.ResourceTypeMongodbAtlas, Name: "db"},
					StackParams: &api.StackParams{Environment: "prod"},
				},
				clusterName: "cluster", projectId: "project", mongoUri: "mongodb+srv://example.net",
				provisionParams: params,
				readOplog:       true,
				leastPrivilege:  true,
				passwordVersion: version,
			})
		})
	}

	before, after := passwordNames(render(0)), passwordNames(render(5))
	if len(before) != 2 {
		t.Fatalf("expected the legacy user and its derived oplog user, got %v", before)
	}
	if len(after) != len(before) {
		t.Fatalf("passwordVersion=5 registered %v, want %d passwords", after, len(before))
	}
	for i, name := range after {
		if !strings.HasSuffix(name, "-password-v5") {
			t.Errorf("service password %d is %q, want a -password-v5 suffix", i, name)
		}
		if want := strings.TrimSuffix(name, "-v5"); want != before[i] {
			t.Errorf("rotated password %q does not correspond to %q — the user identity changed, not just the version", name, before[i])
		}
	}
}

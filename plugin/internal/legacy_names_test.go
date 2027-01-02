// SPDX-License-Identifier: MIT
// Copyright (c) Simple Container

package mongodb

import (
	"testing"

	"github.com/pulumi/pulumi/sdk/v3/go/common/resource"
	sdk "github.com/pulumi/pulumi/sdk/v3/go/pulumi"
	"github.com/samber/lo"
	"github.com/simple-container-com/api/pkg/api"
	pApi "github.com/simple-container-com/api/pkg/clouds/pulumi/api"
	mongoApi "github.com/simple-container-com/sc-plugin-mongodb/api"
)

// The names are literal expectations from SC 2025.12.6, not derived with the
// naming helpers under test. The config reproduces a real parent stack's
// mongodb resources without loading credentials or requiring Atlas/Pulumi.
func TestClusterPreserves2025126LegacyNames(t *testing.T) {
	for _, tc := range []struct {
		env, size, project, cluster, user, accessList, backup, password string
	}{
		{
			env: "prod", size: "M20",
			project:    "myexample-co--mongodb--prod",
			cluster:    "myexample---godb--prod",
			user:       "myexample---godb--prod-dbadmin-user",
			accessList: "myexample---godb--prod-ip-access-list",
			backup:     "myexample---godb--prod-backups-schedule",
			password:   "myexample-co--mongodb--prod-dbadmin-password",
		},
		{
			env: "staging", size: "M0",
			project:    "myexample-co--mongodb--staging",
			cluster:    "myexample---b--staging",
			user:       "myexample---b--staging-dbadmin-user",
			accessList: "myexample---b--staging-ip-access-list",
			password:   "myexample-co--mongodb--staging-dbadmin-password",
		},
	} {
		t.Run(tc.env, func(t *testing.T) {
			graph := renderMongoGraph(t, func(ctx *sdk.Context, params pApi.ProvisionParams, _ *compatibilityCollector) error {
				cfg := &mongoApi.AtlasConfig{
					Admins: []string{"dbadmin"}, Developers: []string{},
					InstanceSize: tc.size, Region: "EU_CENTRAL_1", CloudProvider: "AWS",
					// This test is about NAMES, not network posture. Public
					// access is no longer the default, so ask for it here
					// explicitly — otherwise there is no access-list resource
					// left whose 2025.12.6 name could be pinned, and the
					// rename protection this test exists for would quietly
					// stop covering it. `TestDefaultMongoNetworkMatchesOriginMain`
					// is where the default itself is asserted.
					NetworkConfig: &mongoApi.AtlasNetworkConfig{AllowAllIps: lo.ToPtr(true)},
				}
				if tc.backup != "" {
					cfg.Backup = &mongoApi.AtlasBackup{Every: "1h", Retention: "24h"}
				}
				_, err := Cluster(ctx, api.Stack{Name: "myexample-co"}, api.ResourceInput{
					Descriptor:  &api.ResourceDescriptor{Name: "mongodb", Type: mongoApi.ResourceTypeMongodbAtlas, Config: api.Config{Config: cfg}},
					StackParams: &api.StackParams{StackName: "myexample-co", Environment: tc.env},
				}, params)
				return err
			})
			// Type token + logical name determines the resource's Pulumi identity.
			// Check physical names/references as well: aliases alone cannot prevent
			// replacement when the Atlas cluster's Name changes.
			want := map[string]map[string]string{
				"mongodbatlas:index/project:Project/" + tc.project:                            {"name": tc.project},
				"mongodbatlas:index/cluster:Cluster/" + tc.cluster + "-cluster":               {"name": tc.cluster, "projectId": tc.project},
				"mongodbatlas:index/databaseUser:DatabaseUser/" + tc.user:                     {"username": "dbadmin", "projectId": tc.project, "authDatabaseName": "admin"},
				"mongodbatlas:index/projectIpAccessList:ProjectIpAccessList/" + tc.accessList: {"cidrBlock": "0.0.0.0/0", "projectId": tc.project},
				"random:index/randomPassword:RandomPassword/" + tc.password:                   {},
			}
			if tc.backup != "" {
				want["mongodbatlas:index/cloudBackupSchedule:CloudBackupSchedule/"+tc.backup] = map[string]string{"clusterName": tc.cluster, "projectId": tc.project}
			}
			if len(graph.resources) != len(want)+1 { // plus the mock Atlas provider
				t.Errorf("registered %d resources, want %d", len(graph.resources), len(want)+1)
			}
			for key, props := range want {
				got, ok := graph.resources[key]
				if !ok {
					t.Errorf("missing legacy resource %s", key)
					continue
				}
				for name, value := range props {
					if prop := got[resource.PropertyKey(name)]; !prop.IsString() || prop.StringValue() != value {
						t.Errorf("%s: %s = %v, want %q", key, name, prop, value)
					}
				}
			}
		})
	}
}

func TestLegacyNamingDefaultsAndParentEnvironment(t *testing.T) {
	for _, tc := range []struct {
		name   string
		config *mongoApi.AtlasConfig
		want   string
	}{
		{name: "no config", want: "myexample---godb--prod"},
		{name: "omitted version", config: &mongoApi.AtlasConfig{}, want: "myexample---godb--prod"},
		{name: "explicit legacy", config: &mongoApi.AtlasConfig{NamingStrategyVersion: lo.ToPtr(1)}, want: "myexample---godb--prod"},
		{name: "unknown version", config: &mongoApi.AtlasConfig{NamingStrategyVersion: lo.ToPtr(3)}, want: "myexample---godb--prod"},
		{name: "explicit hash opt in", config: &mongoApi.AtlasConfig{NamingStrategyVersion: lo.ToPtr(2)}, want: "myexample-co--mong-8e0e"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			input := createTestResourceInput("mongodb", tc.config)
			input.StackParams.Environment = "staging"
			input.StackParams.ParentEnv = "prod"
			if got := toClusterName("myexample-co", input); got != tc.want {
				t.Errorf("cluster name = %q, want %q", got, tc.want)
			}
			if got := toProjectName("myexample-co", input); got != "myexample-co--mongodb--prod" {
				t.Errorf("project name = %q, want myexample-co--mongodb--prod", got)
			}
		})
	}
}

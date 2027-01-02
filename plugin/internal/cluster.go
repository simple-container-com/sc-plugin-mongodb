// SPDX-License-Identifier: MIT
// Copyright (c) Simple Container

package mongodb

import (
	"encoding/json"
	"fmt"
	"net/netip"
	"strings"
	"time"

	"github.com/pkg/errors"
	"github.com/pulumi/pulumi-mongodbatlas/sdk/v3/go/mongodbatlas"
	"github.com/pulumi/pulumi-random/sdk/v4/go/random"
	sdk "github.com/pulumi/pulumi/sdk/v3/go/pulumi"
	"github.com/samber/lo"
	"github.com/simple-container-com/api/pkg/api"
	pApi "github.com/simple-container-com/api/pkg/clouds/pulumi/api"
	"github.com/simple-container-com/api/pkg/util"

	"github.com/simple-container-com/sc-plugin-mongodb/api"
)

type ClusterOutput struct {
	DbUsers                    sdk.Output
	Cluster                    *mongodbatlas.Cluster
	Project                    *mongodbatlas.Project
	PrivateLinkEndpointService *mongodbatlas.PrivateLinkEndpointService
}

func Cluster(ctx *sdk.Context, stack api.Stack, input api.ResourceInput, params pApi.ProvisionParams) (*api.ResourceOutput, error) {
	if input.Descriptor.Type != mongodb.ResourceTypeMongodbAtlas {
		return nil, errors.Errorf("unsupported mongodb-atlas type %q", input.Descriptor.Type)
	}

	out := &ClusterOutput{}

	atlasCfg, ok := input.Descriptor.Config.Config.(*mongodb.AtlasConfig)
	if !ok {
		return nil, errors.Errorf("failed to convert mongodb atlas config for %q", input.Descriptor.Type)
	}
	if err := validatePasswordVersion(atlasCfg); err != nil {
		return nil, err
	}
	if err := atlasCfg.ValidateAwsIamConsumers(); err != nil {
		return nil, err
	}

	// Handle resource adoption - exit early if adopting
	if atlasCfg.Adopt {
		return AdoptCluster(ctx, stack, input, params)
	}

	projectName := toProjectName(stack.Name, input)
	clusterName := toClusterName(stack.Name, input)

	// exportClusterName is the Atlas-visible cluster name — operator's custom
	// `clusterName:` verbatim when set, else the auto-generated one.
	// Export keys and the Atlas `Name` arg use this. The Pulumi RESOURCE
	// NAME keeps `clusterName` (which may differ when the custom name
	// exceeds `TrimStringMiddle`'s budget) so the URN stays stable across
	// a config change that adds `clusterName:`. This has been caught live:
	// adding `clusterName:` to an existing parent for adoption put the name
	// through `TrimStringMiddle(., 21, "--")`, which renamed every export
	// key, so downstream `uses: [mongodb]` lookups found nothing, consuming
	// stacks rendered without MONGO_USER / MONGO_PASSWORD, and resources
	// that had become orphans were deleted.
	exportClusterName := clusterName
	if atlasCfg.ClusterName != "" {
		exportClusterName = atlasCfg.ClusterName
	}

	// Deletion protection check
	if atlasCfg.DeletionProtection {
		params.Log.Info(ctx.Context(), "⚠️ Deletion protection ENABLED for MongoDB cluster %q - resource will be protected from accidental deletion", clusterName)
	}

	// Log cluster naming information for transparency
	if atlasCfg.ClusterName != "" {
		params.Log.Info(ctx.Context(), "📝 Using custom cluster name %q for MongoDB resource %q in stack %q",
			clusterName, input.Descriptor.Name, input.StackParams.StackName)
	} else {
		params.Log.Info(ctx.Context(), "📝 Generated cluster name %q for MongoDB resource %q in stack %q",
			clusterName, input.Descriptor.Name, input.StackParams.StackName)
	}

	var projectId sdk.StringOutput
	opts := []sdk.ResourceOption{
		sdk.Provider(params.Provider),
	}

	// Apply deletion protection if enabled
	if atlasCfg.DeletionProtection {
		opts = append(opts, sdk.Protect(true))
		params.Log.Info(ctx.Context(), "🔒 Deletion protection applied to MongoDB cluster %q - use 'pulumi state unprotect' to disable", clusterName)
	}
	if atlasCfg.ProjectId == "" {
		projName := lo.If(atlasCfg.ProjectName != "", atlasCfg.ProjectName).Else(projectName)

		params.Log.Info(ctx.Context(), "configure MongoDB Atlas project %q for stack %q in %q", projName, input.StackParams.StackName, input.StackParams.Environment)
		project, err := mongodbatlas.NewProject(ctx, projectName, &mongodbatlas.ProjectArgs{
			Name:  sdk.String(projName),
			OrgId: sdk.String(atlasCfg.OrgId),
		}, opts...)
		if err != nil {
			return nil, errors.Wrapf(err, "failed to create mongodb project for stack %q", stack.Name)
		}
		out.Project = project
		projectId = project.ID().ToStringOutput()
		opts = append(opts, sdk.DependsOn([]sdk.Resource{project}))
	} else {
		projectRes, err := mongodbatlas.LookupProject(ctx, &mongodbatlas.LookupProjectArgs{
			ProjectId: &atlasCfg.ProjectId,
		}, sdk.Provider(params.Provider))
		if err != nil {
			return nil, errors.Wrapf(err, "failed to lookup mongodb project for stack %q", stack.Name)
		}
		projectId = sdk.String(*projectRes.ProjectId).ToStringOutput()
	}
	ctx.Export(toProjectIdExport(projectName), projectId)

	sharedInstanceSizes := []string{"M0", "M2", "M5"}
	_, isSharedInstanceSize := lo.Find(sharedInstanceSizes, func(size string) bool {
		return size == atlasCfg.InstanceSize
	})

	params.Log.Info(ctx.Context(), "configure MongoDB Atlas cluster %q for stack %q in %q", clusterName, input.StackParams.StackName, input.StackParams.Environment)
	// terminationProtectionEnabled is the Atlas API-side belt. sdk.Protect(true)
	// above is the Pulumi-side braces. The former refuses the terminate API
	// call regardless of what the IaC tool wants to do; the latter makes the
	// IaC tool refuse to even try. Both wired to the same `deletionProtection`
	// config field for operator ergonomics. A cascade delete has already
	// destroyed a whole Atlas project once, which is why this is required
	// rather than advisory.
	cluster, err := mongodbatlas.NewCluster(ctx, fmt.Sprintf("%s-cluster", clusterName), &mongodbatlas.ClusterArgs{
		Name:                         sdk.StringPtr(exportClusterName),
		ProviderRegionName:           sdk.StringPtr(atlasCfg.Region),
		ProviderInstanceSizeName:     sdk.String(atlasCfg.InstanceSize),
		ClusterType:                  sdk.StringPtr("REPLICASET"),
		ProjectId:                    projectId,
		BackingProviderName:          sdk.StringPtrFromPtr(lo.If(isSharedInstanceSize, &atlasCfg.CloudProvider).Else(nil)),
		ProviderName:                 sdk.String(lo.If(isSharedInstanceSize, "TENANT").Else(atlasCfg.CloudProvider)),
		DiskSizeGb:                   sdk.Float64PtrFromPtr(atlasCfg.DiskSizeGB),
		CloudBackup:                  sdk.BoolPtr(lo.If(atlasCfg.Backup != nil, true).Else(false)),
		NumShards:                    sdk.IntPtrFromPtr(atlasCfg.NumShards),
		TerminationProtectionEnabled: sdk.BoolPtr(atlasCfg.DeletionProtection),
	}, opts...)
	if err != nil {
		return nil, errors.Wrapf(err, "failed to create mongodb cluster for stack %q", stack.Name)
	}
	out.Cluster = cluster

	if atlasCfg.Backup != nil {
		// Configure backup schedule - support both basic and advanced configurations
		backupArgs := &mongodbatlas.CloudBackupScheduleArgs{
			ProjectId:       projectId,
			ClusterName:     cluster.Name,
			UpdateSnapshots: sdk.Bool(true),
		}

		// Note: Point-in-Time Recovery is handled at the cluster level via PitEnabled field
		// PITR configuration should be set when creating the cluster itself, not in backup schedule

		var err error
		if atlasCfg.Backup.Advanced != nil {
			// Use advanced backup configuration
			err = configureAdvancedBackup(backupArgs, atlasCfg.Backup.Advanced)
		} else if atlasCfg.Backup.Every != "" && atlasCfg.Backup.Retention != "" {
			// Use legacy basic configuration for backwards compatibility
			err = configureBasicBackup(backupArgs, atlasCfg.Backup.Every, atlasCfg.Backup.Retention)
		} else {
			return nil, errors.New("backup configuration must specify either 'advanced' schedules or basic 'every'/'retention' values")
		}

		if err != nil {
			return nil, errors.Wrapf(err, "failed to configure backup schedules")
		}

		_, err = mongodbatlas.NewCloudBackupSchedule(ctx, fmt.Sprintf("%s-backups-schedule", clusterName), backupArgs, opts...)
		if err != nil {
			return nil, errors.Wrapf(err, "failed to create mongodb backups schedule for stack %q", stack.Name)
		}
	}

	if atlasCfg.DisableDefaultPublicAccess {
		params.Log.Info(ctx.Context(), "`disableDefaultPublicAccess` is set on cluster %q in stack %q in %q and is now a "+
			"no-op: public access is off unless `networkConfig.allowAllIps: true` asks for it. The field still decodes, "+
			"so nothing breaks, but it can be removed from server.yaml.",
			clusterName, input.StackParams.StackName, input.StackParams.Environment)
	}

	networkConfig := atlasCfg.NetworkConfig
	if networkConfig != nil {
		warnAllowAllCidrs(ctx, params, clusterName, input, lo.FromPtr(networkConfig.AllowCidrs))
		if networkConfig.PrivateLinkEndpoint != nil {
			// sc-plugin-mongodb v1 does not support PrivateLink. The in-tree
			// driver reached into pulumi-aws for SecurityGroup + VpcEndpoint;
			// moving that into the plugin would re-import the 200 MB of AWS
			// SDK the plugin split exists to remove. The Phase 1e PeerInvoke
			// path (SCCore + BrokerAware) is the clean way to broker those
			// AWS resources from sc-plugin-aws without a Go-module
			// dependency — follow-up slice. Until then, this is a refusal.
			return nil, errors.Errorf(
				"PrivateLink for cluster %q in stack %q in %q is not yet supported by sc-plugin-mongodb — "+
					"the follow-up slice adds it via PeerInvoke to sc-plugin-aws. For now, use `networkConfig.allowCidrs` "+
					"or `networkConfig.allowAllIps`.",
				clusterName, input.StackParams.StackName, input.StackParams.Environment,
			)
		} else if networkConfig.AllowCidrs != nil {
			for _, cidrBlock := range lo.FromPtr(networkConfig.AllowCidrs) {
				params.Log.Info(ctx.Context(), "configure MongoDB Atlas to allow cidr block %q for cluster %q in stack %q in %q",
					cidrBlock, clusterName, input.StackParams.StackName, input.StackParams.Environment)
				_, err := mongodbatlas.NewProjectIpAccessList(ctx, fmt.Sprintf("%s-cidr-block-%s", clusterName, cidrBlock), &mongodbatlas.ProjectIpAccessListArgs{
					CidrBlock: sdk.StringPtr(cidrBlock),
					Comment:   sdk.Sprintf("Allow cidr %s explicitly", cidrBlock),
					ProjectId: projectId,
				}, opts...)
				if err != nil {
					return nil, errors.Wrapf(err, "failed to create mongodb cidr block %q stack %q", cidrBlock, stack.Name)
				}
			}
		}
	}

	// Preserve the legacy access-list resource only where it was asked for.
	// Closed by default — see AllowsPublicAccess in /api.
	if atlasCfg.AllowsPublicAccess() {
		// Break-glass, and loud about it. A stack with no fixed egress
		// address has no better option today, but the warning has to appear
		// on every provision so "temporarily public" cannot quietly become
		// the permanent posture again.
		params.Log.Warn(ctx.Context(), "PUBLIC ACCESS: cluster %q in stack %q in %q is reachable from 0.0.0.0/0 — "+
			"every address on the internet — because `networkConfig.allowAllIps: true` is set. "+
			"Replace it with `networkConfig.allowCidrs: [<your egress IP>/32]` as soon as the stack has a fixed "+
			"outbound address. Atlas database auditing should be on while this entry exists.",
			clusterName, input.StackParams.StackName, input.StackParams.Environment)
		params.Log.Info(ctx.Context(), "configure MongoDB Atlas ip access list for cluster %q in stack %q in %q",
			clusterName, input.StackParams.StackName, input.StackParams.Environment)
		// sdk.Protect guards against a cross-stack destroy incident.
		// Atlas IP allow entries are PROJECT-level, not per-cluster — two
		// Pulumi stacks that share one Atlas project both "own" the same
		// `0.0.0.0/0` entry in their own state. The second stack's
		// `sc destroy` deletes the entry on both sides, severing the
		// shared allow-all policy for every cluster in the project until
		// an operator re-adds it manually. This has happened: a short-lived
		// smoke-test stack sharing an Atlas project with a live staging
		// cluster removed the entry for both. Operators who want to drop the
		// entry on purpose do so with explicit `pulumi state unprotect` + a
		// `sc destroy` after, matching how deletionProtection is managed on
		// the cluster itself.
		//
		// The same protection is why dropping `allowAllIps` is a migration
		// rather than an edit: see warnClosedByDefault below.
		protectOpts := append([]sdk.ResourceOption{}, opts...)
		protectOpts = append(protectOpts, sdk.Protect(true))
		_, err := mongodbatlas.NewProjectIpAccessList(ctx, fmt.Sprintf("%s-ip-access-list", clusterName), &mongodbatlas.ProjectIpAccessListArgs{
			CidrBlock: sdk.StringPtr("0.0.0.0/0"),
			Comment:   sdk.StringPtr("Allow all access to the cluster (TODO: restrict to our cluster only)"),
			ProjectId: projectId,
		}, protectOpts...)
		if err != nil {
			return nil, errors.Wrapf(err, "failed to create mongodb ip access list for stack %q", stack.Name)
		}
	} else if networkConfig != nil && len(lo.FromPtr(networkConfig.AllowCidrs)) > 0 {
		// Unchanged from origin/main, duplicate resource name and all: the
		// loop higher up already creates a `<cluster>-cidr-block-<cidr>` entry
		// for each of these same CIDRs, so an `allowCidrs` stack carries two
		// Pulumi resources per CIDR. That duplication pre-dates this change
		// and is deliberately left alone — dropping this loop would delete a
		// live access-list resource from every such stack, which is a
		// migration, and a separate review from closing the default.
		for _, cidr := range lo.FromPtr(networkConfig.AllowCidrs) {
			params.Log.Info(ctx.Context(), "configure MongoDB Atlas access cidr %q for cluster %q in stack %q in %q",
				cidr, clusterName, input.StackParams.StackName, input.StackParams.Environment)
			_, err := mongodbatlas.NewProjectIpAccessList(ctx, fmt.Sprintf("%s-ip-access-cidr-%q", clusterName, cidr), &mongodbatlas.ProjectIpAccessListArgs{
				CidrBlock: sdk.StringPtr(cidr),
				Comment:   sdk.StringPtr(fmt.Sprintf("Allow access to the cluster from %q", cidr)),
				ProjectId: projectId,
			}, opts...)
			if err != nil {
				return nil, errors.Wrapf(err, "failed to create mongodb cidr access from %q for cluster %q", cidr, clusterName)
			}
		}
	} else if !atlasCfg.DeclaresNetworkPosture() {
		warnClosedByDefault(ctx, params, clusterName, input)
	}

	ctx.Export(toClusterIdExport(exportClusterName), cluster.ClusterId)

	// mongo-uri + mongo-uri-with-options carry the cluster-admin user's
	// password embedded in the connection string (`mongodb+srv://user:pass@…`).
	// Wrap in sdk.ToSecret() so Pulumi state encrypts them + `sc stack
	// outputs` masks them + cross-stack consumers via PluginResourceOutput
	// see `secret: true`. These exports were plaintext once, which put the
	// database password in every operator's `sc stack outputs` log — hence
	// the wrap, and hence not removing it.
	ctx.Export(toMongoUriExport(exportClusterName), sdk.ToSecret(cluster.MongoUri))
	// mongodb v1 has no PrivateLink path (above refusal), so the standard
	// MongoUriWithOptions is always what consumers want. The PrivateLink
	// follow-up re-adds the LookupCluster branch here.
	ctx.Export(toMongoUriWithOptionsExport(exportClusterName), sdk.ToSecret(cluster.MongoUriWithOptions))

	// Slice 1d.3 of sc-components-platform: per-cluster primary database
	// name. When the operator declares `config.database:`, sibling resources
	// (sc-component-backup's MatchConsumerToDatabase matcher via the
	// `-database` suffix) resolve the backup target without duplicating
	// the DB name in their own config. Legacy stacks that pre-date the
	// field skip the export entirely — no empty-string key published.
	if atlasCfg.Database != "" {
		ctx.Export(toDatabaseExport(exportClusterName), sdk.String(atlasCfg.Database))
	}

	usersOutput := sdk.All(projectId).ApplyT(func(args []any) any {
		return createDatabaseUsers(ctx, cluster, atlasCfg, params)
	})
	ctx.Export(fmt.Sprintf("%s-users", projectName), usersOutput)
	// The map export above never survives core's harvest; these scalars do.
	exportDbUserCredentials(ctx, projectName, atlasCfg, usersOutput)

	out.DbUsers = usersOutput

	return &api.ResourceOutput{Ref: out}, nil
}

// isAllowAllCidr reports whether a CIDR covers every address in its family.
// Matching the literal strings `0.0.0.0/0` and `::/0` would miss the equivalent
// spellings an operator can legitimately write — `::0/0`, a zero-padded IPv6
// form, or any address at all with a /0 on the end — so the prefix is parsed
// and judged by its length. A /0 ignores the address entirely, which is
// precisely what makes it allow-all. Anything that is not a CIDR is not our
// problem here: Atlas rejects it, and that error belongs at that call, not
// inside a warning about something else.
func isAllowAllCidr(cidr string) bool {
	prefix, err := netip.ParsePrefix(strings.TrimSpace(cidr))
	if err != nil {
		return false
	}
	return prefix.Bits() == 0
}

// warnAllowAllCidrs fires for `allowCidrs` entries that are `allowAllIps`
// wearing a CIDR. They are still provisioned — narrowing one here would delete
// a live access-list entry behind the operator's back, and a stack with no
// fixed egress address may genuinely mean it — but closing the default buys
// little if `0.0.0.0/0` can walk back in through the field whose whole purpose
// is to be the narrow one.
//
// The warning also names the two ways this path differs from `allowAllIps`,
// because both surface later and neither is obvious from server.yaml: the entry
// is NOT created protected, so a sibling stack sharing the Atlas project can
// sever it on destroy (see the Protect call above), and it is named per-CIDR
// rather than `<cluster>-ip-access-list`, so it is a different Pulumi resource
// from the one warnClosedByDefault talks about.
func warnAllowAllCidrs(ctx *sdk.Context, params pApi.ProvisionParams, clusterName string, input api.ResourceInput, cidrs []string) {
	for _, cidr := range cidrs {
		if !isAllowAllCidr(cidr) {
			continue
		}
		params.Log.Warn(ctx.Context(), "ALLOW-ALL CIDR: `networkConfig.allowCidrs` on cluster %q in stack %q in %q contains "+
			"%q, which is every address on the internet — the same posture as `networkConfig.allowAllIps: true`, reached "+
			"through the field meant to narrow it. This provision honours it. If you mean it, say `allowAllIps: true` "+
			"instead: that entry is created protected, so a sibling stack sharing the Atlas project cannot sever it on "+
			"destroy, and it is the resource the closed-by-default migration names. If you do not, replace it with your "+
			"egress addresses, e.g. `allowCidrs: [<your egress IP>/32]`. Atlas database auditing should be on while this "+
			"entry exists.",
			clusterName, input.StackParams.StackName, input.StackParams.Environment, cidr)
	}
}

// warnClosedByDefault runs for a cluster whose server.yaml says nothing at all
// about who may reach it — no allowAllIps, no allowCidrs, no privateLinkEndpoint.
//
// For a NEW cluster that is simply the closed default, and there is nothing to
// do. For a cluster provisioned before the default changed, it is a migration
// the operator has to finish by hand, and the reason is the sdk.Protect(true)
// on the access-list entry above: this program no longer declares that
// resource, so the next provision plans a DELETE for it — and Pulumi refuses
// to delete a protected resource, failing the update instead of quietly
// dropping the entry. A cluster cannot therefore be closed by this change
// alone, and it cannot be opened up by accident either.
//
// Both halves of that are deliberate. Failing loudly beats either silently
// severing a project-level entry other stacks in the same Atlas project share
// (the comment on the Protect call records one such incident) or silently
// leaving a cluster the operator now believes is closed open to the internet.
// So the warning names both ways out rather than picking one.
func warnClosedByDefault(ctx *sdk.Context, params pApi.ProvisionParams, clusterName string, input api.ResourceInput) {
	params.Log.Warn(ctx.Context(), "CLOSED BY DEFAULT: cluster %q in stack %q in %q declares no `networkConfig`, so this "+
		"provision does NOT ask for an Atlas 0.0.0.0/0 access-list entry. A cluster first provisioned by an older "+
		"version HAS such an entry, created protected, and Pulumi will refuse to delete a protected resource rather "+
		"than drop it — so this provision fails until you choose. To close the cluster: `pulumi state unprotect` the "+
		"%q resource, then provision again. To keep it reachable from anywhere: set `networkConfig.allowAllIps: true`, "+
		"which re-declares the same entry and leaves it in place. To reach it from known addresses only: set "+
		"`networkConfig.allowCidrs: [<your egress IP>/32]` — and unprotect the old entry, since that does not replace it.",
		clusterName, input.StackParams.StackName, input.StackParams.Environment,
		fmt.Sprintf("%s-ip-access-list", clusterName))
}

func toMongoUriExport(clusterName string) string {
	return fmt.Sprintf("%s-mongo-uri", clusterName)
}

func toMongoUriWithOptionsExport(clusterName string) string {
	return fmt.Sprintf("%s-mongo-uri-options", clusterName)
}

func toClusterIdExport(clusterName string) string {
	return fmt.Sprintf("%s-cluster-id", clusterName)
}

// toDatabaseExport is the per-cluster primary database export key. Opt-in
// via `AtlasConfig.Database`; sibling matchers (sc-component-backup's
// `MatchConsumerToDatabase`) read it via the `-database` suffix.
func toDatabaseExport(clusterName string) string {
	return fmt.Sprintf("%s-database", clusterName)
}

func toProjectIdExport(projectName string) string {
	return fmt.Sprintf("%s-id", projectName)
}

// toDbUserExport is the per-user credential export key. `-db-user` rather than
// `-user`, so it cannot collide with the compute processor's
// `<cluster><suffix>-service-user` keys or with the DatabaseUser resource names.
func toDbUserExport(projectName, username string) string {
	return fmt.Sprintf("%s-%s-db-user", projectName, username)
}

// exportDbUserCredentials publishes one SCALAR export per configured admin and
// developer, carrying that user's {userName,password,dbUri} JSON.
//
// The `<projectName>-users` export next to it looks like it already does this
// and does not: its value is a MAP, and SC core's harvest
// (api/pkg/plugin/runtime/harvest.go:anyToInputValue) carries only string,
// bool, int, int64, float64 and []byte — anything else converts to nil and
// HarvestExports then drops the key entirely, with no warning. So every
// operator password the plugin generates has been invisible to
// `sc stack outputs` on both the create and the adopt path, for as long as
// both have existed. Caught live on an adopted cluster whose `admins:` and
// `developers:` lists produced the users in Atlas and four scalar keys in the
// stack, none of them a credential.
//
// One key per user instead of fixing the harvest to flatten maps: a map-aware
// harvest would start publishing every plugin's map exports at once, and
// nothing in this plugin marks anything secret, so the first thing it would
// publish is these passwords in plaintext.
//
// Hence sdk.ToSecret here. The per-value secret flag survives the harvest and
// is re-applied when core re-exports onto the stack root
// (api plugin_sidecars.go), so the checkpoint stores these encrypted;
// `sc stack outputs` still renders them, which is the point.
//
// The usernames come from config and are known before the apply, so each
// export is registered at the top level of the RunFunc — not inside the apply
// that creates the users. An export registered inside an apply races the
// RunFunc's return and can be dropped (the failure mode sc-plugin-cloudflare#2
// fixed for resource registrations).
func exportDbUserCredentials(ctx *sdk.Context, projectName string, cfg *mongodb.AtlasConfig, usersOutput sdk.Output) {
	usernames := make([]string, 0, len(cfg.Admins)+len(cfg.Developers))
	usernames = append(usernames, cfg.Admins...)
	usernames = append(usernames, cfg.Developers...)

	for _, username := range usernames {
		user := username
		ctx.Export(toDbUserExport(projectName, user), sdk.ToSecret(
			usersOutput.ApplyT(func(resolved any) (string, error) {
				return dbUserFromUsersOutput(resolved, user)
			}),
		))
	}
}

// dbUserFromUsersOutput picks one user's JSON out of whatever
// createDatabaseUsers resolved to.
//
// The two call paths nest differently — the create path wraps
// createDatabaseUsers in another sdk.All().ApplyT(), the adopt path calls it
// directly — and ApplyT unwraps a returned Output one level per hop, so both
// arrive here as a resolved map. The map's value type is not pinned by
// anything, hence both shapes.
//
// An unexpected shape is an error, not an empty string: a credential export
// that silently resolves to "" reads exactly like a user whose password is
// blank.
func dbUserFromUsersOutput(resolved any, username string) (string, error) {
	switch m := resolved.(type) {
	case map[string]any:
		s, ok := m[username].(string)
		if !ok {
			return "", errors.Errorf("mongodb user %q is absent from the users output (has %v)",
				username, lo.Keys(m))
		}
		return s, nil
	case map[string]string:
		s, ok := m[username]
		if !ok {
			return "", errors.Errorf("mongodb user %q is absent from the users output (has %v)",
				username, lo.Keys(m))
		}
		return s, nil
	default:
		return "", errors.Errorf("mongodb users output is %T, not a map: cannot read user %q",
			resolved, username)
	}
}

func toProjectName(stackName string, input api.ResourceInput) string {
	return input.ToResName(fmt.Sprintf("%s--%s", stackName, input.Descriptor.Name))
}

func toClusterName(stackName string, input api.ResourceInput) string {
	// Get config to check custom cluster name and naming strategy version
	var atlasCfg *mongodb.AtlasConfig
	if cfg, ok := input.Descriptor.Config.Config.(*mongodb.AtlasConfig); ok {
		atlasCfg = cfg
	}

	// Check if a custom cluster name is specified
	if atlasCfg != nil && atlasCfg.ClusterName != "" {
		// Use custom name but ensure it fits MongoDB Atlas naming constraints
		return util.TrimStringMiddle(atlasCfg.ClusterName, 21, "--")
	}

	// SC 2025.12.6 always used v1, including when the config omitted a
	// naming version. Preserve both Pulumi identities and Atlas names on
	// upgrade; hash-based naming must be an explicit opt-in for new stacks.
	namingVersion := 1
	if atlasCfg != nil && atlasCfg.NamingStrategyVersion != nil {
		namingVersion = *atlasCfg.NamingStrategyVersion
	}

	switch namingVersion {
	case 1:
		// Version 1: Original TrimStringMiddle logic (for existing clusters)
		return toClusterNameV1(stackName, input)
	case 2:
		// Version 2: Improved hash-based logic (for new clusters)
		return toClusterNameV2(stackName, input)
	default:
		// Unknown versions must not silently rename existing resources.
		return toClusterNameV1(stackName, input)
	}
}

// Version 1: Exact original behavior (preserves existing clusters)
func toClusterNameV1(stackName string, input api.ResourceInput) string {
	projectName := toProjectName(stackName, input)
	return util.TrimStringMiddle(projectName, 21, "--") // Original logic: Atlas truncates cluster names to 23 characters
}

// Version 2: Improved logic with proper length constraints and conflict resolution
func toClusterNameV2(stackName string, input api.ResourceInput) string {
	resourceName := input.Descriptor.Name
	env := input.StackParams.Environment
	if input.StackParams.ParentEnv != "" {
		env = input.StackParams.ParentEnv
	}

	// Build base cluster name
	baseClusterName := fmt.Sprintf("%s--%s", stackName, resourceName)
	if env != "" {
		baseClusterName = fmt.Sprintf("%s--%s", baseClusterName, env)
	}

	// If base name fits MongoDB Atlas 23-character limit, use it directly
	if len(baseClusterName) <= 23 {
		return baseClusterName
	}

	// For long names, use hash-based truncation for uniqueness and proper length
	hashInput := 0
	for i, char := range baseClusterName {
		hashInput += int(char) * (i + 1) // Position-weighted character sum
	}
	hashInput += len(baseClusterName) * 37        // Length multiplier
	hash := fmt.Sprintf("%04x", hashInput&0xFFFF) // Use lower 16 bits

	// Calculate max prefix length: total (23) - separator (1) - hash (4) = 18
	maxPrefixLen := 23 - 1 - len(hash)
	if maxPrefixLen > len(baseClusterName) {
		maxPrefixLen = len(baseClusterName)
	}
	if maxPrefixLen < 1 {
		maxPrefixLen = 1
	}

	prefix := baseClusterName[:maxPrefixLen]
	// Remove trailing hyphens from prefix
	prefix = strings.TrimRight(prefix, "-")
	result := fmt.Sprintf("%s-%s", prefix, hash)

	// Final safety check for MongoDB Atlas 23-character limit
	if len(result) > 23 {
		shortPrefix := baseClusterName[:1]
		result = fmt.Sprintf("%s-%s", shortPrefix, hash)
	}

	return result
}

type dbRole struct {
	dbName string
	role   string
}

type dbUserInput struct {
	projectId   string
	clusterName string
	dbUri       string
	username    string
	roles       []dbRole
	dependency  sdk.Resource
	suffix      string
	// passwordVersion mirrors AtlasConfig.PasswordVersion; see
	// dbUserPasswordResourceName for the naming contract.
	passwordVersion int
}

type DbUserOutput struct {
	UserName string `json:"userName" yaml:"userName"`
	Password string `json:"password" yaml:"password"`
	DbUri    string `json:"dbUri" yaml:"dbUri"`
	// Set only for users that authenticate with an IAM role.
	AuthMechanism string `json:"authMechanism,omitempty" yaml:"authMechanism,omitempty"`
	Database      string `json:"database,omitempty" yaml:"database,omitempty"`
}

func (o DbUserOutput) ToJson() string {
	res, err := json.Marshal(o)
	if err != nil {
		panic(err)
	}
	return string(res)
}

// dbUserPasswordResourceName is the Pulumi logical name of a database user's
// generated password. Versions 0 (unset) and 1 must stay byte-for-byte the
// historical name, or every existing stack would regenerate every password on
// its next provision. N >= 2 appends "-v<N>", which is what makes a bump
// create a new password and delete the previous one.
func dbUserPasswordResourceName(projectId, username string, version int) string {
	if version <= 1 {
		return fmt.Sprintf("%s-%s-password", projectId, username)
	}
	return fmt.Sprintf("%s-%s-password-v%d", projectId, username, version)
}

// validatePasswordVersion rejects a negative passwordVersion at the entry
// point, so a typo fails as a plain config error rather than surfacing from
// inside an Output apply half-way through user creation.
func validatePasswordVersion(cfg *mongodb.AtlasConfig) error {
	if cfg != nil && cfg.PasswordVersion < 0 {
		return errors.Errorf("mongodb-atlas: `passwordVersion` must not be negative, got %d", cfg.PasswordVersion)
	}
	return nil
}

func createDatabaseUser(ctx *sdk.Context, user dbUserInput, params pApi.ProvisionParams) (sdk.Output, error) {
	if user.passwordVersion < 0 {
		return nil, errors.Errorf("mongodb-atlas user %q: `passwordVersion` must not be negative, got %d", user.username, user.passwordVersion)
	}
	// Generate a random password for the MongoDB Atlas database user.
	passwordName := dbUserPasswordResourceName(user.projectId, user.username, user.passwordVersion)
	password, err := random.NewRandomPassword(ctx, passwordName, &random.RandomPasswordArgs{
		Length:  sdk.Int(20),
		Special: sdk.Bool(false),
	})
	if err != nil {
		// SECURITY: Never log actual password objects that might contain credential values
		params.Log.Error(ctx.Context(), "failed to generate random password for user %q", user.username)
		return nil, errors.Wrapf(err, "failed to generate random password for mongodb for user %q", user.username)
	}

	userObjectName := fmt.Sprintf("%s-%s%s-user", user.clusterName, user.username, user.suffix)
	roles := mongodbatlas.DatabaseUserRoleArray{}

	for _, role := range user.roles {
		roles = append(roles, mongodbatlas.DatabaseUserRoleArgs{
			RoleName:     sdk.String(role.role),
			DatabaseName: sdk.String(role.dbName),
		})
	}
	opts := []sdk.ResourceOption{
		sdk.Provider(params.Provider),
		sdk.DependsOn([]sdk.Resource{password}),
	}
	if user.dependency != nil {
		opts = append(opts, sdk.DependsOn([]sdk.Resource{user.dependency}))
	}
	dbUser, err := mongodbatlas.NewDatabaseUser(ctx, userObjectName, &mongodbatlas.DatabaseUserArgs{
		AuthDatabaseName: sdk.String("admin"),
		Password:         password.Result,
		ProjectId:        sdk.String(user.projectId),
		Roles:            roles,
		Username:         sdk.String(user.username),
	}, opts...)
	if err != nil {
		params.Log.Error(ctx.Context(), "failed to create database user %q", user.username)
		return nil, errors.Wrapf(err, "failed to create database user %q", user.username)
	}
	return sdk.All(dbUser.Username, dbUser.Password).ApplyT(func(args []any) (any, error) {
		username := args[0].(string)
		password := args[1].(*string)
		return DbUserOutput{
			UserName: username,
			Password: *password,
			DbUri:    user.dbUri,
		}.ToJson(), nil
	}), nil
}

func createDatabaseUsers(ctx *sdk.Context, cluster *mongodbatlas.Cluster, cfg *mongodb.AtlasConfig, params pApi.ProvisionParams) any {
	return sdk.All(cluster.Name, cluster.ProjectId, cluster.MongoUriWithOptions, cluster.ConnectionStrings).ApplyT(func(args []any) (any, error) {
		res := make(map[string]any)
		clusterName := args[0].(string)
		projectId := args[1].(string)
		mongoUri := args[2].(string)

		for _, usr := range cfg.Admins {
			dbUser, err := createDatabaseUser(ctx, dbUserInput{
				dependency:      cluster,
				clusterName:     clusterName,
				projectId:       projectId,
				dbUri:           mongoUri,
				username:        usr,
				passwordVersion: cfg.PasswordVersion,
				roles: []dbRole{
					{dbName: "admin", role: "readWriteAnyDatabase"},
					{dbName: "local", role: "read"},
				},
			}, params)
			if err != nil {
				return nil, errors.Wrapf(err, "failed to create mongodb user %q", usr)
			}
			res[usr] = dbUser
		}
		for _, usr := range cfg.Developers {
			dbUser, err := createDatabaseUser(ctx, dbUserInput{
				dependency:      cluster,
				clusterName:     clusterName,
				projectId:       projectId,
				dbUri:           mongoUri,
				username:        usr,
				passwordVersion: cfg.PasswordVersion,
				roles: []dbRole{
					{dbName: "admin", role: "readAnyDatabase"},
					{dbName: "local", role: "read"},
				},
			}, params)
			if err != nil {
				return nil, errors.Wrapf(err, "failed to create mongodb user %q", usr)
			}
			res[usr] = dbUser
		}
		return sdk.ToMapOutput(lo.MapValues(res, func(value any, key string) sdk.Output {
			return value.(sdk.Output)
		})), nil
	})
}

// configureBasicBackup handles the legacy simple backup configuration for backwards compatibility
func configureBasicBackup(backupArgs *mongodbatlas.CloudBackupScheduleArgs, every, retention string) error {
	everyDuration, err := time.ParseDuration(every)
	if err != nil {
		return errors.Wrapf(err, "failed to parse schedule %q", every)
	}
	retentionDuration, err := time.ParseDuration(retention)
	if err != nil {
		return errors.Wrapf(err, "failed to parse retention %q", retention)
	}

	// Convert to the appropriate backup policy based on frequency
	if everyDuration.Hours() < 24 {
		// Hourly backups
		backupArgs.PolicyItemHourly = &mongodbatlas.CloudBackupSchedulePolicyItemHourlyArgs{
			FrequencyInterval: sdk.Int(int(everyDuration.Hours())),
			RetentionUnit:     sdk.String("days"),
			RetentionValue:    sdk.Int(int(retentionDuration.Hours() / 24)),
		}
	} else if everyDuration.Hours() >= 24 && everyDuration.Hours() < 24*7 {
		// Daily backups
		backupArgs.PolicyItemDaily = &mongodbatlas.CloudBackupSchedulePolicyItemDailyArgs{
			FrequencyInterval: sdk.Int(int(everyDuration.Hours() / 24)),
			RetentionUnit:     sdk.String("days"),
			RetentionValue:    sdk.Int(int(retentionDuration.Hours() / 24)),
		}
	} else {
		// Weekly backups
		backupArgs.PolicyItemWeeklies = mongodbatlas.CloudBackupSchedulePolicyItemWeeklyArray{
			&mongodbatlas.CloudBackupSchedulePolicyItemWeeklyArgs{
				FrequencyInterval: sdk.Int(int(everyDuration.Hours() / 24 / 7)),
				RetentionUnit:     sdk.String("days"),
				RetentionValue:    sdk.Int(int(retentionDuration.Hours() / 24)),
			},
		}
	}

	return nil
}

// configureAdvancedBackup handles the new multi-tier backup configuration
func configureAdvancedBackup(backupArgs *mongodbatlas.CloudBackupScheduleArgs, advanced *mongodb.AtlasAdvancedBackup) error {
	// Configure hourly backups
	if advanced.Hourly != nil {
		policy := advanced.Hourly
		unit := policy.Unit
		if unit == "" {
			unit = "days" // Default unit for hourly backups
		}
		backupArgs.PolicyItemHourly = &mongodbatlas.CloudBackupSchedulePolicyItemHourlyArgs{
			FrequencyInterval: sdk.Int(policy.Every),
			RetentionUnit:     sdk.String(unit),
			RetentionValue:    sdk.Int(policy.RetainFor),
		}
	}

	// Configure daily backups
	if advanced.Daily != nil {
		policy := advanced.Daily
		unit := policy.Unit
		if unit == "" {
			unit = "days" // Default unit for daily backups
		}
		backupArgs.PolicyItemDaily = &mongodbatlas.CloudBackupSchedulePolicyItemDailyArgs{
			FrequencyInterval: sdk.Int(policy.Every),
			RetentionUnit:     sdk.String(unit),
			RetentionValue:    sdk.Int(policy.RetainFor),
		}
	}

	// Configure weekly backups
	if advanced.Weekly != nil {
		policy := advanced.Weekly
		unit := policy.Unit
		if unit == "" {
			unit = "weeks" // Default unit for weekly backups
		}
		weeklyArgs := &mongodbatlas.CloudBackupSchedulePolicyItemWeeklyArgs{
			FrequencyInterval: sdk.Int(policy.Every),
			RetentionUnit:     sdk.String(unit),
			RetentionValue:    sdk.Int(policy.RetainFor),
		}

		// Note: DayOfWeek configuration not supported in current MongoDB Atlas provider version

		backupArgs.PolicyItemWeeklies = mongodbatlas.CloudBackupSchedulePolicyItemWeeklyArray{weeklyArgs}
	}

	// Configure monthly backups
	if advanced.Monthly != nil {
		policy := advanced.Monthly
		unit := policy.Unit
		if unit == "" {
			unit = "months" // Default unit for monthly backups
		}
		monthlyArgs := &mongodbatlas.CloudBackupSchedulePolicyItemMonthlyArgs{
			FrequencyInterval: sdk.Int(policy.Every),
			RetentionUnit:     sdk.String(unit),
			RetentionValue:    sdk.Int(policy.RetainFor),
		}

		// Note: DayOfMonth configuration not supported in current MongoDB Atlas provider version

		backupArgs.PolicyItemMonthlies = mongodbatlas.CloudBackupSchedulePolicyItemMonthlyArray{monthlyArgs}
	}

	// Note: Backup export configuration not supported in current MongoDB Atlas provider version
	// Export functionality would need to be configured separately through MongoDB Atlas UI/API

	return nil
}

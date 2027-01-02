// SPDX-License-Identifier: MIT
// Copyright (c) Simple Container

package mongodb

import (
	"encoding/json"

	"github.com/simple-container-com/api/pkg/api"
)

const ResourceTypeMongodbAtlas = "mongodb-atlas"

type AtlasConfig struct {
	// Opt-in hardening; omitted flags preserve existing resources and credentials.
	DisableDefaultPublicAccess bool `json:"disableDefaultPublicAccess,omitempty" yaml:"disableDefaultPublicAccess,omitempty"`
	LeastPrivilegeUsers        bool `json:"leastPrivilegeUsers,omitempty" yaml:"leastPrivilegeUsers,omitempty"`

	// PasswordVersion rotates the generated password of every non-scoped
	// database user on this cluster — admins, developers and the
	// per-consumer service users behind MONGO_PASSWORD/MONGO_URI.
	//
	// 0 (unset) and 1 keep the original password (Pulumi resource
	// "<projectId>-<username>-password"); N >= 2 names it
	// "<projectId>-<username>-password-v<N>", so bumping the number makes
	// the next provision generate a new password and drop the previous one.
	//
	// The Atlas user itself is never replaced: the password is an in-place
	// update on mongodbatlas.DatabaseUser, so the rotation is a PATCH and
	// the user keeps its roles and scopes throughout.
	//
	// Rotation is staged, not atomic. Admins and developers rotate on the
	// parent stack's next `sc provision`; each consumer's service user
	// rotates on that consumer's next `sc deploy`, and that consumer is
	// broken with an authentication failure in between. Bump the number
	// once, then redeploy consumers deliberately.
	//
	// Does not affect peer-invoke-minted scoped users, whose lever is
	// ScopedUserPasswordSalt.
	PasswordVersion int `json:"passwordVersion,omitempty" yaml:"passwordVersion,omitempty"`

	// OplogReaders explicitly lists consuming stack/environment identities allowed
	// read access to local. That access exposes all databases' writes.
	OplogReaders []string `json:"oplogReaders,omitempty" yaml:"oplogReaders,omitempty"`

	// Database is the per-cluster primary database name. When set, the
	// cluster exports `<cluster>-database` so sibling resources (e.g. the
	// sc-component-backup plugin's MatchConsumerToDatabase matcher) can
	// resolve the target DB without duplicating it in their own config.
	//
	// Atlas does not model databases as first-class resources — a DB
	// appears when a user writes to it — so this field is purely
	// advisory on the provider side. It only drives the export.
	//
	// Empty by default: operator stacks that pre-date the field don't
	// set it, no `-database` export is published, and sibling matchers
	// return "no match" (safe degradation). The scoped-user mint on the
	// backup component is the first consumer; operators who want
	// per-consumer scoped users on their Mongo cluster declare it.
	Database string `json:"database,omitempty" yaml:"database,omitempty"`

	// ScopedUserPasswordSalt is the secret every peer-invoke-minted
	// scoped user's password is derived from — HMAC-SHA256 over the
	// salt and the user's identity, so one consumer's password is
	// stable across its deploys and distinct from every other
	// consumer's. See plugin/internal/peer.DerivePassword.
	//
	// Required by the `mint-scoped-user` capability: without it the
	// handler refuses rather than falling back to a random password.
	// A random password is the bug it replaces — Atlas never returns
	// one, so the mint reply is its only copy and every deploy
	// rotates it, which means any deploy that fails to deliver the
	// reply has silently broken that consumer's stored credential
	// with no repair path short of another full deploy.
	//
	// Not required by anything else: clusters with no peer-invoke
	// consumers (no sc-component-backup, no sc-component-observatory)
	// never reach the handler and can leave it unset.
	//
	// Fleet convention is a value in the SC registry, referenced as
	// "${secret:<name>}". Changing it rotates every derived password
	// on that cluster, which takes effect per consumer as each one
	// redeploys.
	ScopedUserPasswordSalt string `json:"scopedUserPasswordSalt,omitempty" yaml:"scopedUserPasswordSalt,omitempty"`

	Admins         []string                      `json:"admins" yaml:"admins"`
	Developers     []string                      `json:"developers" yaml:"developers"`
	InstanceSize   string                        `json:"instanceSize" yaml:"instanceSize"`
	OrgId          string                        `json:"orgId" yaml:"orgId"`
	ProjectId      string                        `json:"projectId" yaml:"projectId"`
	ProjectName    string                        `json:"projectName" yaml:"projectName"`
	Region         string                        `json:"region" yaml:"region"`
	PrivateKey     string                        `json:"privateKey" yaml:"privateKey"`
	PublicKey      string                        `json:"publicKey" yaml:"publicKey"`
	CloudProvider  string                        `json:"cloudProvider" yaml:"cloudProvider"`
	Backup         *AtlasBackup                  `json:"backup,omitempty" yaml:"backup,omitempty"`
	NetworkConfig  *AtlasNetworkConfig           `json:"networkConfig,omitempty" yaml:"networkConfig,omitempty"`
	ExtraProviders map[string]api.AuthDescriptor `json:"extraProviders,omitempty" yaml:"extraProviders,omitempty"`
	DiskSizeGB     *float64                      `json:"diskSizeGB,omitempty" yaml:"diskSizeGB,omitempty"`
	NumShards      *int                          `json:"numShards,omitempty" yaml:"numShards,omitempty"`
	// Resource adoption fields
	Adopt       bool   `json:"adopt,omitempty" yaml:"adopt,omitempty"`
	ClusterName string `json:"clusterName,omitempty" yaml:"clusterName,omitempty"`
	// Deletion protection
	DeletionProtection bool `json:"deletionProtection,omitempty" yaml:"deletionProtection,omitempty"`
	// Naming strategy version control
	NamingStrategyVersion *int `json:"namingStrategyVersion,omitempty" yaml:"namingStrategyVersion,omitempty"` // Default 1 (legacy); 2 explicitly opts into hash-based names
}

// MarshalJSON preserves structured Atlas settings through older SC plugin
// transports, which forward only top-level scalar InputValues. Newer transports
// also retain the normal fields; atlasConfigJson is the scalar fallback.
func (c AtlasConfig) MarshalJSON() ([]byte, error) {
	type plain AtlasConfig
	raw, err := json.Marshal(plain(c))
	if err != nil {
		return nil, err
	}
	var fields map[string]any
	if err := json.Unmarshal(raw, &fields); err != nil {
		return nil, err
	}
	fields["atlasConfigJson"] = string(raw)
	return json.Marshal(fields)
}

func (c *AtlasConfig) AllowsOplog(stack, environment string) bool {
	if c == nil || stack == "" || environment == "" {
		return false
	}
	for _, reader := range c.OplogReaders {
		if reader == stack+"/"+environment {
			return true
		}
	}
	return false
}

type AtlasNetworkConfig struct {
	PrivateLinkEndpoint *PrivateLinkEndpoint `json:"privateLinkEndpoint,omitempty" yaml:"privateLinkEndpoint,omitempty"`
	AllowAllIps         *bool                `json:"allowAllIps,omitempty" yaml:"allowAllIps,omitempty"`
	AllowCidrs          *[]string            `json:"allowCidrs,omitempty" yaml:"allowCidrs,omitempty"` // format "0.0.0.0/0"
}

// AllowsAllIPs preserves the legacy public-access default when networkConfig is absent.
func (c *AtlasNetworkConfig) AllowsAllIPs() bool {
	return c == nil || (c.AllowAllIps != nil && *c.AllowAllIps)
}

// AllowsPublicAccess uses a top-level scalar flag so the legacy default does
// not depend on nested-map transport support.
func (c *AtlasConfig) AllowsPublicAccess() bool {
	if c.NetworkConfig == nil && c.DisableDefaultPublicAccess {
		return false
	}
	return c.NetworkConfig.AllowsAllIPs()
}

type PrivateLinkEndpoint struct {
	ProviderName string `json:"providerName" yaml:"providerName"`
}

type AtlasBackup struct {
	// Basic configuration (backwards compatible)
	Every     string `json:"every,omitempty" yaml:"every,omitempty"`         // e.g. 2h
	Retention string `json:"retention,omitempty" yaml:"retention,omitempty"` // e.g. 24h

	// Advanced multi-tier backup configuration
	Advanced *AtlasAdvancedBackup `json:"advanced,omitempty" yaml:"advanced,omitempty"`
}

// AtlasAdvancedBackup provides sophisticated backup scheduling with multiple retention tiers
type AtlasAdvancedBackup struct {
	// Individual schedule policies (can be combined)
	Hourly  *AtlasBackupPolicy `json:"hourly,omitempty" yaml:"hourly,omitempty"`
	Daily   *AtlasBackupPolicy `json:"daily,omitempty" yaml:"daily,omitempty"`
	Weekly  *AtlasBackupPolicy `json:"weekly,omitempty" yaml:"weekly,omitempty"`
	Monthly *AtlasBackupPolicy `json:"monthly,omitempty" yaml:"monthly,omitempty"`

	// Point-in-Time Recovery configuration
	PointInTimeRecovery *AtlasPointInTimeRecovery `json:"pointInTimeRecovery,omitempty" yaml:"pointInTimeRecovery,omitempty"`

	// Export configuration for cross-region/project backups
	Export *AtlasBackupExport `json:"export,omitempty" yaml:"export,omitempty"`
}

// AtlasBackupPolicy defines a backup schedule with retention
type AtlasBackupPolicy struct {
	// Schedule frequency
	Every int `json:"every" yaml:"every"` // e.g. 1 for every 1 hour/day/week/month

	// Retention duration (unit inferred from backup type context)
	RetainFor int    `json:"retainFor" yaml:"retainFor"`           // e.g. 2 for retain for 2 days/weeks/months
	Unit      string `json:"unit,omitempty" yaml:"unit,omitempty"` // "days", "weeks", "months" (optional, defaults based on backup type)

	// Weekly-specific configuration (not supported in current provider)
	DayOfWeek *int `json:"dayOfWeek,omitempty" yaml:"dayOfWeek,omitempty"` // 1=Sunday, 7=Saturday

	// Monthly-specific configuration (not supported in current provider)
	DayOfMonth *int `json:"dayOfMonth,omitempty" yaml:"dayOfMonth,omitempty"` // 1-31
}

// AtlasPointInTimeRecovery configures continuous oplog streaming
type AtlasPointInTimeRecovery struct {
	Enabled bool `json:"enabled" yaml:"enabled"`

	// Oplog retention window
	OplogSizeGB            *float64 `json:"oplogSizeGB,omitempty" yaml:"oplogSizeGB,omitempty"`                       // GB of oplog to retain
	OplogMinRetentionHours *int     `json:"oplogMinRetentionHours,omitempty" yaml:"oplogMinRetentionHours,omitempty"` // Minimum oplog retention in hours
}

// AtlasBackupExport configures cross-region or cross-project backup exports
type AtlasBackupExport struct {
	// Export frequency (typically less frequent than main backups)
	FrequencyType string `json:"frequencyType" yaml:"frequencyType"` // "daily", "weekly", "monthly"

	// Export destinations
	ExportBucketId  string  `json:"exportBucketId" yaml:"exportBucketId"`                       // Atlas-managed cloud storage bucket
	ExportBucketUrl *string `json:"exportBucketUrl,omitempty" yaml:"exportBucketUrl,omitempty"` // Custom S3/GCS bucket URL
}

func ReadAtlasConfig(config *api.Config) (api.Config, error) {
	return api.ConvertConfig(config, &AtlasConfig{})
}

func (r *AtlasConfig) CredentialsValue() string {
	return r.PrivateKey
}

func (r *AtlasConfig) ProjectIdValue() string {
	return r.ProjectId
}

func (r *AtlasConfig) DependencyProviders() map[string]api.AuthDescriptor {
	return r.ExtraProviders
}

func (r *AtlasConfig) ProviderType() string {
	return ProviderType
}

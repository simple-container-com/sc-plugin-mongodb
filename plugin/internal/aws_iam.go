// SPDX-License-Identifier: MIT
// Copyright (c) Simple Container

package mongodb

import (
	"crypto/sha256"
	"fmt"
	"strings"

	"github.com/pkg/errors"
	"github.com/pulumi/pulumi-mongodbatlas/sdk/v3/go/mongodbatlas"
	sdk "github.com/pulumi/pulumi/sdk/v3/go/pulumi"
	"github.com/simple-container-com/api/pkg/util"
)

const awsIamAuthMechanism = "MONGODB-AWS"

// awsIamBinding is where one consumer's credential-free connection goes: the
// `uses` and `dependencies` paths differ only in these names.
type awsIamBinding struct {
	export      string
	uriEnv      string
	databaseEnv string
	addTemplate func(map[string]string)
}

// awsIamUserResourceName has no cluster or dependency in it on purpose. Atlas
// has one user per project and ARN, so a stack that would register the same
// role twice gets Pulumi's duplicate-URN error instead of two resources
// fighting over one user's roles.
func awsIamUserResourceName(projectId, roleArn string) string {
	identity := sha256.Sum256([]byte(roleArn))
	return fmt.Sprintf("%s-aws-iam-%x-user", projectId, identity[:8])
}

func appendAwsIamContext(ctx *sdk.Context, params appendParams, dbName string, binding awsIamBinding) error {
	roles := mongodbatlas.DatabaseUserRoleArray{}
	for _, role := range serviceDatabaseRoles(dbName, params.readOplog) {
		roles = append(roles, mongodbatlas.DatabaseUserRoleArgs{
			RoleName:     sdk.String(role.role),
			DatabaseName: sdk.String(role.dbName),
		})
	}
	dbUser, err := mongodbatlas.NewDatabaseUser(ctx, awsIamUserResourceName(params.projectId, params.awsIamRole), &mongodbatlas.DatabaseUserArgs{
		AuthDatabaseName: sdk.String("$external"),
		AwsIamType:       sdk.String("ROLE"),
		ProjectId:        sdk.String(params.projectId),
		Roles:            roles,
		Username:         sdk.String(params.awsIamRole),
	}, sdk.Provider(params.provisionParams.Provider))
	if err != nil {
		return errors.Wrapf(err, "failed to create database user for IAM role %q", params.awsIamRole)
	}

	ctx.Export(binding.export, dbUser.Username.ApplyT(func(username string) string {
		return DbUserOutput{
			UserName:      username,
			DbUri:         awsIamMongoUri(params.mongoUri, dbName),
			AuthMechanism: awsIamAuthMechanism,
			Database:      dbName,
		}.ToJson()
	}))

	params.collector.AddOutput(ctx, dbUser.Username.ApplyT(func(string) (any, error) {
		resType, resName, parentName := params.input.Descriptor.Type, params.input.Descriptor.Name, params.provisionParams.ParentStack.StackName
		values := map[string]string{
			"uri":    awsIamMongoUri(params.mongoUri, dbName),
			"dbName": dbName,
		}
		if params.readOplog {
			values["oplogUri"] = awsIamMongoUri(params.mongoUri, "local")
		}
		if binding.databaseEnv != "" {
			params.collector.AddEnvVariableIfNotExist(util.ToEnvVariableName(binding.databaseEnv), dbName, resType, resName, parentName)
		}
		// Not a credential, but it stays on the channel consumers already read it from.
		params.collector.AddSecretEnvVariableIfNotExist(util.ToEnvVariableName(binding.uriEnv), values["uri"], resType, resName, parentName)
		binding.addTemplate(values)
		return nil, nil
	}))
	return nil
}

// awsIamMongoUri points a MongoDB URI at dbName with MONGODB-AWS and no
// credentials. Atlas URIs may carry authSource=admin, which has to go: the
// user lives in $external. String surgery for the reason given on
// AppendUserPasswordAndDBToMongoUri.
func awsIamMongoUri(mongoUri, dbName string) string {
	scheme, rest, ok := strings.Cut(mongoUri, "://")
	if !ok {
		return mongoUri
	}
	hosts, query, _ := strings.Cut(rest, "?")
	if at := strings.LastIndex(hosts, "@"); at != -1 {
		hosts = hosts[at+1:]
	}
	hosts, _, _ = strings.Cut(hosts, "/")

	options := make([]string, 0, 4)
	for _, option := range strings.Split(query, "&") {
		key, _, _ := strings.Cut(option, "=")
		switch strings.ToLower(key) {
		case "", "authsource", "authmechanism", "authmechanismproperties":
		default:
			options = append(options, option)
		}
	}
	options = append(options, "authSource=%24external", "authMechanism="+awsIamAuthMechanism)
	return scheme + "://" + hosts + "/" + dbName + "?" + strings.Join(options, "&")
}

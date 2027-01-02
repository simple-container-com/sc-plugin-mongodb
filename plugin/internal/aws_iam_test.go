// SPDX-License-Identifier: MIT
// Copyright (c) Simple Container

package mongodb

import (
	"context"
	"encoding/json"
	"reflect"
	"strings"
	"testing"

	"github.com/pulumi/pulumi/sdk/v3/go/auto"
	"github.com/pulumi/pulumi/sdk/v3/go/common/resource"
	sdk "github.com/pulumi/pulumi/sdk/v3/go/pulumi"
	"github.com/pulumi/pulumi/sdk/v3/go/pulumi/internals"
	"go.mongodb.org/mongo-driver/mongo/options"

	"github.com/simple-container-com/api/pkg/api"
	pApi "github.com/simple-container-com/api/pkg/clouds/pulumi/api"
	mongoApi "github.com/simple-container-com/sc-plugin-mongodb/api"
)

const (
	testRoleArn     = "arn:aws:iam::123456789012:role/orders"
	databaseUserTok = "mongodbatlas:index/databaseUser:DatabaseUser/"
)

type contextBuilder func(*sdk.Context, appendParams) error

// renderConsumer renders one consumer's resources plus its resolved exports.
func renderConsumer(t *testing.T, build contextBuilder, roleArn string, readOplog bool) (mongoGraph, map[string]awaitedExport) {
	t.Helper()
	exports := map[string]awaitedExport{}
	graph := renderMongoGraph(t, func(ctx *sdk.Context, params pApi.ProvisionParams, c *compatibilityCollector) error {
		if err := build(ctx, appendParams{
			stack: api.Stack{Name: "orders--prod"}, collector: c,
			input: api.ResourceInput{
				Descriptor:  &api.ResourceDescriptor{Type: mongoApi.ResourceTypeMongodbAtlas, Name: "db"},
				StackParams: &api.StackParams{Environment: "prod"},
			},
			dependency:  api.StackConfigDependencyResource{Name: "database", Owner: "org/parent", Resource: "db"},
			clusterName: "cluster", projectId: "project",
			mongoUri:        "mongodb://a.example.net:27017,b.example.net:27017/?ssl=true&authSource=admin&replicaSet=rs0",
			provisionParams: params, readOplog: readOplog, awsIamRole: roleArn,
		}); err != nil {
			return err
		}
		for name, input := range ctx.GetCurrentExportMap() {
			res, err := internals.UnsafeAwaitOutput(ctx.Context(), sdk.ToOutput(input))
			exports[name] = awaitedExport{value: res.Value, secret: res.Secret, err: err}
		}
		return nil
	})
	return graph, exports
}

func TestConsumerWithoutIamRoleMatchesOriginMainIncludingExports(t *testing.T) {
	for name, tc := range map[string]struct{ old, current contextBuilder }{
		"uses":       {originMainUsesResourceContext, appendUsesResourceContext},
		"dependency": {originMainDependsOnResourceContext, appendDependsOnResourceContext},
	} {
		t.Run(name, func(t *testing.T) {
			wantGraph, wantExports := renderConsumer(t, tc.old, "", true)
			gotGraph, gotExports := renderConsumer(t, tc.current, "", true)
			if !reflect.DeepEqual(gotGraph, wantGraph) {
				t.Errorf("resources/env/templates differ\nwant %+v\ngot  %+v", wantGraph, gotGraph)
			}
			if len(wantExports) != 1 || !reflect.DeepEqual(gotExports, wantExports) {
				t.Errorf("exports differ\nwant %+v\ngot  %+v", wantExports, gotExports)
			}
		})
	}
}

func TestIamRoleConsumerGetsPasswordlessUser(t *testing.T) {
	const wantURI = "mongodb://a.example.net:27017,b.example.net:27017/DB?ssl=true&replicaSet=rs0&authSource=%24external&authMechanism=MONGODB-AWS"
	uriFor := func(db string) string { return strings.Replace(wantURI, "/DB?", "/"+db+"?", 1) }
	for name, tc := range map[string]struct {
		build                                contextBuilder
		database, export, uriEnv, templateOf string
	}{
		"uses":       {appendUsesResourceContext, "orders--prod", "cluster-service-user", "MONGO_URI", "db"},
		"dependency": {appendDependsOnResourceContext, "parent--prod", "cluster--to--parent--db", "MONGO_DEP_PARENT_URI", "database/db"},
	} {
		for _, readOplog := range []bool{false, true} {
			t.Run(name+map[bool]string{false: "", true: " with oplog"}[readOplog], func(t *testing.T) {
				graph, exports := renderConsumer(t, tc.build, testRoleArn, readOplog)

				if got := passwordNames(graph); len(got) != 0 {
					t.Errorf("generated passwords %v for an IAM role user", got)
				}
				users := userNames(graph)
				if len(users) != 1 {
					t.Fatalf("registered users %v, want exactly one", users)
				}
				user := graph.resources[databaseUserTok+users[0]]
				for key, want := range map[resource.PropertyKey]string{
					"awsIamType": "ROLE", "authDatabaseName": "$external", "username": testRoleArn, "projectId": "project",
				} {
					if !user[key].IsString() || user[key].StringValue() != want {
						t.Errorf("%s = %v, want %q", key, user[key], want)
					}
				}
				if user.HasValue("password") {
					t.Error("an IAM role user was registered with a password")
				}
				wantRoles := map[string]string{"dbAdmin": tc.database, "readWrite": tc.database}
				if readOplog {
					wantRoles["read"] = "local"
				}
				gotRoles := map[string]string{}
				for _, role := range user["roles"].ArrayValue() {
					gotRoles[role.ObjectValue()["roleName"].StringValue()] = role.ObjectValue()["databaseName"].StringValue()
				}
				if !reflect.DeepEqual(gotRoles, wantRoles) {
					t.Errorf("roles = %v, want %v", gotRoles, wantRoles)
				}

				env := map[string]string{}
				for _, v := range append(graph.env, graph.secrets...) {
					env[v.Name] = v.Value
				}
				wantEnv := map[string]string{tc.uriEnv: uriFor(tc.database)}
				if name == "uses" {
					wantEnv["MONGO_DATABASE"] = tc.database
				}
				if !reflect.DeepEqual(env, wantEnv) {
					t.Errorf("env = %v, want %v", env, wantEnv)
				}

				wantTemplate := map[string]string{"uri": uriFor(tc.database), "dbName": tc.database}
				if readOplog {
					wantTemplate["oplogUri"] = uriFor("local")
				}
				if got := graph.templates[tc.templateOf]; !reflect.DeepEqual(got, wantTemplate) {
					t.Errorf("template = %v, want %v", got, wantTemplate)
				}

				if len(exports) != 1 || exports[tc.export].err != nil {
					t.Fatalf("exports = %+v, want only %q", exports, tc.export)
				}
				published, _ := exports[tc.export].value.(string)
				var out DbUserOutput
				if err := json.Unmarshal([]byte(published), &out); err != nil {
					t.Fatalf("export is not the user JSON: %v", err)
				}
				if out.Password != "" || out.UserName != testRoleArn || out.Database != tc.database || out.AuthMechanism != "MONGODB-AWS" {
					t.Errorf("export = %+v", out)
				}
			})
		}
	}
}

// One Atlas user exists per project and ARN. Both consumption paths must name
// it identically, so a stack that hits it twice fails on a duplicate URN.
func TestIamUserResourceNameIsPerProjectAndRole(t *testing.T) {
	uses, _ := renderConsumer(t, appendUsesResourceContext, testRoleArn, false)
	dependency, _ := renderConsumer(t, appendDependsOnResourceContext, testRoleArn, false)
	if a, b := userNames(uses), userNames(dependency); !reflect.DeepEqual(a, b) {
		t.Errorf("the same role is registered as %v and %v", a, b)
	}
	other, _ := renderConsumer(t, appendUsesResourceContext, testRoleArn+"-2", false)
	if a, b := userNames(uses), userNames(other); reflect.DeepEqual(a, b) {
		t.Errorf("two roles share the resource name %v", a)
	}
}

func TestComputeProcessorSelectsIamPerConsumer(t *testing.T) {
	render := func(t *testing.T, consumers map[string]string) (mongoGraph, error) {
		t.Helper()
		mocks := &parentOutputMocks{
			mongoCompatibilityMocks: mongoCompatibilityMocks{inputs: map[string]resource.PropertyMap{}},
			outputs: resource.PropertyMap{
				"alphamind-co--mongodb--prod-id":           resource.NewStringProperty("project-id"),
				"alphamind---godb--prod-mongo-uri-options": resource.NewStringProperty("mongodb+srv://example.net/?retryWrites=true"),
			},
		}
		var runErr error
		graph := renderMongoGraphWith(t, mocks, &mocks.mongoCompatibilityMocks, func(ctx *sdk.Context, params pApi.ProvisionParams, c *compatibilityCollector) error {
			input := createTestResourceInput("mongodb", &mongoApi.AtlasConfig{AwsIamConsumers: consumers})
			input.StackParams.Environment = "staging"
			input.StackParams.ParentEnv = "prod"
			params.ParentStack = &pApi.ParentInfo{StackName: "alphamind-co", FullReference: "/alphamind-co/alphamind-co", ParentEnv: "prod", StackEnv: "staging", UsesResource: true}
			_, runErr = ClusterComputeProcessor(ctx, api.Stack{Name: "orders--staging"}, input, c, params)
			return nil
		})
		return graph, runErr
	}

	baseline, err := render(t, nil)
	if err != nil || len(passwordNames(baseline)) != 1 {
		t.Fatalf("baseline did not render a password user: %v %v", passwordNames(baseline), err)
	}
	unlisted, err := render(t, map[string]string{"orders/production": testRoleArn})
	if err != nil || !reflect.DeepEqual(unlisted, baseline) {
		t.Errorf("listing another environment changed this consumer: %v\nwant %+v\ngot  %+v", err, baseline, unlisted)
	}
	listed, err := render(t, map[string]string{"orders/staging": testRoleArn})
	if err != nil {
		t.Fatal(err)
	}
	if len(passwordNames(listed)) != 0 || len(userNames(listed)) != 1 {
		t.Errorf("listed consumer rendered passwords %v, users %v", passwordNames(listed), userNames(listed))
	}
	invalid, err := render(t, map[string]string{"orders/staging": "arn:aws:iam::123456789012:user/orders"})
	if err == nil || len(userNames(invalid)) != 0 {
		t.Errorf("invalid ARN: error = %v, users = %v", err, userNames(invalid))
	}
}

func TestParentGraphDoesNotDependOnAwsIamConsumers(t *testing.T) {
	cfg := atlasConfigWithUsers(0)
	cfg.AwsIamConsumers = map[string]string{"orders/prod": testRoleArn}
	want, got := renderClusterWithConfig(t, atlasConfigWithUsers(0)), renderClusterWithConfig(t, cfg)
	if !reflect.DeepEqual(got, want) {
		t.Errorf("parent resources moved\nwant %+v\ngot  %+v", want, got)
	}
}

func TestAwsIamMongoUri(t *testing.T) {
	const auth = "authSource=%24external&authMechanism=MONGODB-AWS"
	for name, tc := range map[string]struct{ in, want string }{
		"srv without options":      {"mongodb+srv://example.net", "mongodb+srv://example.net/app?" + auth},
		"embedded credentials":     {"mongodb+srv://u:p@example.net/old?w=majority", "mongodb+srv://example.net/app?w=majority&" + auth},
		"authSource any case":      {"mongodb://a:1,b:2/?authsource=admin&ssl=true", "mongodb://a:1,b:2/app?ssl=true&" + auth},
		"other mechanism replaced": {"mongodb://a:1/?authMechanism=SCRAM-SHA-256&ssl=true", "mongodb://a:1/app?ssl=true&" + auth},
	} {
		t.Run(name, func(t *testing.T) {
			if got := awsIamMongoUri(tc.in, "app"); got != tc.want {
				t.Errorf("got  %q\nwant %q", got, tc.want)
			}
		})
	}
}

func TestDriverAcceptsAwsIamMongoUri(t *testing.T) {
	opts := options.Client().ApplyURI(awsIamMongoUri("mongodb://u:p@a.example.net:27017,b.example.net:27017/?authSource=admin&replicaSet=rs0", "app"))
	if err := opts.Validate(); err != nil {
		t.Fatal(err)
	}
	if opts.Auth == nil || opts.Auth.AuthMechanism != "MONGODB-AWS" || opts.Auth.AuthSource != "$external" || opts.Auth.Username != "" || opts.Auth.PasswordSet {
		t.Fatalf("driver read auth as %+v", opts.Auth)
	}
}

func TestPreDestroySkipsIamRoleUser(t *testing.T) {
	log := newCapturingLog()
	stack := api.Stack{Client: api.ClientDescriptor{Stacks: map[string]api.StackClientDescriptor{
		"staging": {Config: api.Config{Config: map[string]any{"cloudExtras": map[string]any{"mongoDbDestroyDatabase": true}}}},
	}}}
	_, exports := renderConsumer(t, appendUsesResourceContext, testRoleArn, false)
	outputs := auto.OutputMap{"cluster-service-user": {Value: exports["cluster-service-user"].value}}

	ctx, cancel := context.WithCancel(context.Background())
	cancel() // a missing guard must fail fast here, not dial example.net
	dropDatabasesForOutputs(ctx, stack, api.DestroyParams{StackParams: api.StackParams{Environment: "staging"}}, outputs, log)

	if info := log.at("info"); strings.Contains(info, "dropping") {
		t.Errorf("tried to drop a database without credentials: %s", info)
	}
	if warn := log.at("warn"); !strings.Contains(warn, `"orders--prod" is not dropped`) {
		t.Errorf("no warning that the database survives: %q", warn)
	}
}

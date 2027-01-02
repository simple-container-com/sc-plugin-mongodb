// SPDX-License-Identifier: MIT
// Copyright (c) Simple Container

package mongodb

import (
	"strings"
	"testing"

	"github.com/simple-container-com/api/pkg/api"
)

const testRoleArn = "arn:aws:iam::123456789012:role/orders"

func TestValidateAwsIamConsumers(t *testing.T) {
	for name, tc := range map[string]struct {
		consumers map[string]string
		wantErr   string
	}{
		"unset":             {nil, ""},
		"role":              {map[string]string{"orders/staging": testRoleArn}, ""},
		"role with path":    {map[string]string{"orders/staging": "arn:aws:iam::123456789012:role/apps/eu/orders"}, ""},
		"china":             {map[string]string{"orders/staging": "arn:aws-cn:iam::123456789012:role/orders"}, ""},
		"govcloud":          {map[string]string{"orders/staging": "arn:aws-us-gov:iam::123456789012:role/orders"}, ""},
		"IAM user":          {map[string]string{"orders/staging": "arn:aws:iam::123456789012:user/orders"}, "IAM role ARN"},
		"STS session":       {map[string]string{"orders/staging": "arn:aws:sts::123456789012:assumed-role/orders/task"}, "IAM role ARN"},
		"short account id":  {map[string]string{"orders/staging": "arn:aws:iam::12345678901:role/orders"}, "IAM role ARN"},
		"unknown partition": {map[string]string{"orders/staging": "arn:aws-x:iam::123456789012:role/orders"}, "IAM role ARN"},
		"no role name":      {map[string]string{"orders/staging": "arn:aws:iam::123456789012:role/"}, "IAM role ARN"},
		"trailing newline":  {map[string]string{"orders/staging": testRoleArn + "\n"}, "IAM role ARN"},
		"empty":             {map[string]string{"orders/staging": ""}, "IAM role ARN"},
		"bare stack key":    {map[string]string{"orders": testRoleArn}, "<stack-name>/<environment>"},
		"empty environment": {map[string]string{"orders/": testRoleArn}, "<stack-name>/<environment>"},
		"shared role":       {map[string]string{"orders/staging": testRoleArn, "billing/staging": testRoleArn}, "the same role"},
	} {
		t.Run(name, func(t *testing.T) {
			err := (&AtlasConfig{AwsIamConsumers: tc.consumers}).ValidateAwsIamConsumers()
			if tc.wantErr == "" {
				if err != nil {
					t.Fatalf("rejected: %v", err)
				}
				return
			}
			if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("error = %v, want containing %q", err, tc.wantErr)
			}
		})
	}
}

func TestAwsIamRoleForIsScopedToStackAndEnvironment(t *testing.T) {
	cfg := &AtlasConfig{AwsIamConsumers: map[string]string{"orders/staging": testRoleArn}}
	// SC core deploys a child stack as "<name>--<env>".
	for _, stack := range []string{"orders", "orders--staging"} {
		if got := cfg.AwsIamRoleFor(stack, "staging"); got != testRoleArn {
			t.Errorf("AwsIamRoleFor(%q, staging) = %q, want the configured role", stack, got)
		}
	}
	for _, id := range [][2]string{{"orders--production", "production"}, {"orders--staging", "production"}, {"billing--staging", "staging"}, {"orders", ""}, {"", "staging"}} {
		if got := cfg.AwsIamRoleFor(id[0], id[1]); got != "" {
			t.Errorf("AwsIamRoleFor(%q, %q) = %q, want none", id[0], id[1], got)
		}
	}
}

// A password cannot be expressed next to a role: an entry is the ARN itself,
// so anything richer fails to decode instead of being silently ignored.
func TestAwsIamConsumerRejectsPassword(t *testing.T) {
	read := func(entry any) error {
		_, err := ReadAtlasConfig(&api.Config{Config: map[string]any{"awsIamConsumers": map[string]any{"orders/staging": entry}}})
		return err
	}
	if err := read(testRoleArn); err != nil {
		t.Fatalf("plain ARN rejected: %v", err)
	}
	if err := read(map[string]any{"awsIamRole": testRoleArn, "password": "x"}); err == nil {
		t.Fatal("an entry carrying a password next to the role was accepted")
	}
}

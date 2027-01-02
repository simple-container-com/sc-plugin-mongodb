// SPDX-License-Identifier: MIT
// Copyright (c) Simple Container

package mongodb

import (
	"fmt"
	"regexp"
	"sort"
	"strings"
)

var awsIamConsumerKey = regexp.MustCompile(`^[^/\s]+/[^/\s]+$`)

// The path segment follows the IAM API definition: any printable ASCII
// between slashes.
var awsIamRoleArn = regexp.MustCompile(`^arn:aws(-cn|-us-gov)?:iam::[0-9]{12}:role/([!-~]+/)?[A-Za-z0-9_+=,.@-]{1,64}$`)

// AwsIamRoleFor returns the IAM role ARN configured for a consuming stack, or
// "" when that consumer authenticates with a password. stackName may be the
// bare client stack name or the "<name>--<environment>" form SC core deploys
// child stacks under.
func (c *AtlasConfig) AwsIamRoleFor(stackName, environment string) string {
	if c == nil || stackName == "" || environment == "" {
		return ""
	}
	return c.AwsIamConsumers[strings.TrimSuffix(stackName, "--"+environment)+"/"+environment]
}

// ValidateAwsIamConsumers checks every entry, not only the one being deployed,
// so a bad entry fails on the parent's provision.
func (c *AtlasConfig) ValidateAwsIamConsumers() error {
	if c == nil {
		return nil
	}
	consumers := make([]string, 0, len(c.AwsIamConsumers))
	for consumer := range c.AwsIamConsumers {
		consumers = append(consumers, consumer)
	}
	sort.Strings(consumers)

	owners := map[string]string{}
	for _, consumer := range consumers {
		arn := c.AwsIamConsumers[consumer]
		if !awsIamConsumerKey.MatchString(consumer) {
			return fmt.Errorf("mongodb-atlas: `awsIamConsumers` key %q must be \"<stack-name>/<environment>\"", consumer)
		}
		if !awsIamRoleArn.MatchString(arn) {
			return fmt.Errorf("mongodb-atlas: `awsIamConsumers[%s]` must be an IAM role ARN "+
				"(arn:aws:iam::<12 digits>:role/<name>), got %q", consumer, arn)
		}
		// Atlas keys a user by project and ARN, so two consumers sharing a role
		// would overwrite each other's database grants.
		if owner, taken := owners[arn]; taken {
			return fmt.Errorf("mongodb-atlas: `awsIamConsumers` gives %q and %q the same role %q; each consumer needs its own",
				owner, consumer, arn)
		}
		owners[arn] = consumer
	}
	return nil
}

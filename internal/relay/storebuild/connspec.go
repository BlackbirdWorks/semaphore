package storebuild

import (
	"fmt"

	"github.com/blackbirdworks/semaphore/internal/connection"
	"github.com/blackbirdworks/semaphore/internal/relay/bootstrap"
	"github.com/blackbirdworks/semaphore/pkgs/secret"
)

// ConnectionSpec turns an AWS backed connection of the file into the spec the connection factory takes, with
// its secrets resolved. A connection of type file or http has no spec (it is not an AWS client): found is false and the
// spec is nil. The error names the setting, never a value.
//
//nolint:ireturn // the factory takes the interface
func ConnectionSpec(
	conn bootstrap.Connection,
	opts bootstrap.LoadOptions,
) (connection.Spec, bool, error) {
	var (
		spec connection.Spec
		err  error
	)

	// a failed build returns the typed nil of its spec, as the connection of its kind did before found existed
	switch {
	case conn.S3 != nil:
		spec, err = S3Spec(conn.S3, opts)
	case conn.Kinesis != nil:
		spec, err = awsSpec(bootstrap.TypeKinesis, &conn.Kinesis.AWS, opts)
	case conn.SQS != nil:
		spec, err = awsSpec(bootstrap.TypeSQS, &conn.SQS.AWS, opts)
	case conn.Cloud.DynamoDB() != nil:
		dynamo, dynamoErr := awsSpec(bootstrap.TypeDynamoDB, &conn.Cloud.Dynamo.AWS, opts)
		if dynamoErr == nil {
			dynamo.DAXEndpoint = conn.Cloud.Dynamo.DAXEndpoint
		}

		spec, err = dynamo, dynamoErr
	case conn.Redshift != nil:
		spec, err = awsSpec(bootstrap.TypeRedshift, &conn.Redshift.AWS, opts)
	default:
		return nil, false, nil
	}

	return spec, true, err
}

// S3Spec turns the S3 connection of the bootstrap file into the spec of the factory, resolving the secrets.
func S3Spec(conn *bootstrap.S3Connection, opts bootstrap.LoadOptions) (*connection.S3Spec, error) {
	common, err := commonSpec(&conn.AWS, opts)
	if err != nil {
		return nil, err
	}

	return &connection.S3Spec{
		Common:                     common,
		Bucket:                     conn.Bucket,
		RequestChecksumCalculation: connection.ChecksumMode(conn.RequestChecksumCalculation),
		ResponseChecksumValidation: connection.ChecksumMode(conn.ResponseChecksumValidation),
		PathStyle:                  conn.PathStyle,
	}, nil
}

func awsSpec(kind string, aws *bootstrap.AWS, opts bootstrap.LoadOptions) (*connection.AWSSpec, error) {
	common, err := commonSpec(aws, opts)
	if err != nil {
		return nil, err
	}

	return &connection.AWSSpec{Common: common, Type: kind}, nil
}

func commonSpec(aws *bootstrap.AWS, opts bootstrap.LoadOptions) (connection.Common, error) {
	creds, err := specCredentials(aws.Credentials, opts)
	if err != nil {
		return connection.Common{}, err
	}

	com := connection.Common{
		Credentials:  creds,
		Endpoint:     aws.Endpoint,
		Region:       aws.Region,
		CABundleFile: aws.CABundleFile,
		Client:       aws.Client,
	}

	if aws.Timeouts != nil {
		com.ConnectTimeout = duration(aws.Timeouts.Connect)
		com.RequestTimeout = duration(aws.Timeouts.Request)
	}

	if aws.Retry != nil {
		com.Retry.MaxBackoff = duration(aws.Retry.MaxBackoff)

		if aws.Retry.MaxAttempts != nil {
			com.Retry.MaxAttempts = *aws.Retry.MaxAttempts
		}
	}

	return com, nil
}

func specCredentials(cred *bootstrap.Credentials, opts bootstrap.LoadOptions) (connection.Credentials, error) {
	if cred == nil {
		return connection.Credentials{Type: connection.CredentialsChain}, nil
	}

	out := connection.Credentials{
		Type:        connection.CredentialsType(cred.Type),
		RoleARN:     cred.RoleARN,
		SessionName: cred.SessionName,
		TokenFile:   cred.TokenFile,
	}

	ext, err := resolveValue(cred.ExternalID, opts)
	if err != nil {
		return out, fmt.Errorf("credentials.externalId: %w", err)
	}

	out.ExternalID = ext

	for _, field := range []struct {
		dst  *secret.Secret
		name string
		src  bootstrap.Secret
	}{
		{&out.AccessKeyID, "accessKeyId", cred.AccessKeyID},
		{&out.SecretAccessKey, "secretAccessKey", cred.SecretAccessKey},
		{&out.SessionToken, "sessionToken", cred.SessionToken},
	} {
		value, resolveErr := resolveValue(field.src, opts)
		if resolveErr != nil {
			return out, fmt.Errorf("credentials.%s: %w", field.name, resolveErr)
		}

		*field.dst = secret.New(value)
	}

	return out, nil
}

func resolveValue(s bootstrap.Secret, opts bootstrap.LoadOptions) (string, error) {
	if !s.IsSet() {
		return "", nil
	}

	r, err := s.Resolve(opts)
	if err != nil {
		return "", fmt.Errorf("resolve secret: %w", err)
	}

	return r.Reveal(), nil
}

package ofrepconformance_test

const (
	goSDK     = "github.com/open-feature/go-sdk"
	javaSDK   = "dev.openfeature:sdk"
	dotnetSDK = "OpenFeature"

	goSDKVersion     = "1.20.1"
	javaSDKVersion   = "1.23.0"
	jsSDKVersion     = "1.23.0"
	dotnetSDKVersion = "2.14.2"
	jsServerSDK      = "@openfeature/server-sdk"

	jsonContext = "context"
	jsonAbsent  = "absent"
	attrEmail   = "email"
	reasonError = "ERROR"
	cacheOff    = "disabled"
	missed      = "miss"
)

// providerPin is the provider package and the OpenFeature SDK of one client of the driver images that
// ../compose.yaml pins.
type providerPin struct{ pkg, version, sdk, sdkVersion string }

// providerPins are the clients by image and kind. The docker test (drivers_docker_test.go) compares them with what the
// drivers report, and the compatibility page holds them (docs_test.go): change them here and in the page when a new
// release moves them.
func providerPins() map[string]providerPin {
	return map[string]providerPin{
		"go/ofrep": {
			pkg: "github.com/open-feature/go-sdk-contrib/providers/ofrep", version: "0.1.7",
			sdk: goSDK, sdkVersion: goSDKVersion,
		},
		"go/goff": {
			pkg: "github.com/open-feature/go-sdk-contrib/providers/go-feature-flag", version: "1.3.0",
			sdk: goSDK, sdkVersion: goSDKVersion,
		},
		"go/goff-inprocess": {
			pkg: "github.com/open-feature/go-sdk-contrib/providers/go-feature-flag", version: "1.3.0",
			sdk: goSDK, sdkVersion: goSDKVersion,
		},
		"java/ofrep": {
			pkg: "dev.openfeature.contrib.providers:ofrep", version: "0.0.2",
			sdk: javaSDK, sdkVersion: javaSDKVersion,
		},
		"java/goff": {
			pkg: "dev.openfeature.contrib.providers:go-feature-flag", version: "2.3.0",
			sdk: javaSDK, sdkVersion: javaSDKVersion,
		},
		"java/goff-inprocess": {
			pkg: "dev.openfeature.contrib.providers:go-feature-flag", version: "2.3.0",
			sdk: javaSDK, sdkVersion: javaSDKVersion,
		},
		"dotnet/ofrep": {
			pkg: "OpenFeature.Providers.Ofrep", version: "0.1.7",
			sdk: dotnetSDK, sdkVersion: dotnetSDKVersion,
		},
		"dotnet/goff": {
			pkg: "OpenFeature.Providers.GOFeatureFlag", version: "1.5.0",
			sdk: dotnetSDK, sdkVersion: dotnetSDKVersion,
		},
		"dotnet/goff-inprocess": {
			pkg: "OpenFeature.Providers.GOFeatureFlag", version: "1.5.0",
			sdk: dotnetSDK, sdkVersion: dotnetSDKVersion,
		},
		"dotnet/goff-contrib": {
			pkg: "OpenFeature.Contrib.GOFeatureFlag", version: "0.2.1",
			sdk: dotnetSDK, sdkVersion: dotnetSDKVersion,
		},
		"python/ofrep": {
			pkg: "openfeature-provider-ofrep", version: "0.3.0",
			sdk: "openfeature-sdk", sdkVersion: "0.11.0",
		},
		"js/ofrep-web": {
			pkg: "@openfeature/ofrep-web-provider", version: "0.4.3",
			sdk: "@openfeature/web-sdk", sdkVersion: "1.10.0",
		},
		"js/ofrep-server": {
			pkg: "@openfeature/ofrep-provider", version: "0.2.5",
			sdk: jsServerSDK, sdkVersion: jsSDKVersion,
		},
		"js/goff": {
			pkg: "@openfeature/go-feature-flag-provider", version: "2.3.1",
			sdk: jsServerSDK, sdkVersion: jsSDKVersion,
		},
		"js/goff-inprocess": {
			pkg: "@openfeature/go-feature-flag-provider", version: "2.3.1",
			sdk: jsServerSDK, sdkVersion: jsSDKVersion,
		},
		"js/goff-web": {
			pkg: "@openfeature/go-feature-flag-web-provider", version: "0.2.11",
			sdk: "@openfeature/web-sdk", sdkVersion: "1.10.0",
		},
	}
}

// notExpressibleSteps are the request steps of sequences.json that the OFREP web provider cannot send, by sequence:
//   - a tag it does not hold (another context or flag set, or an answer it has replaced);
//   - stream query values other than the ones the stream event gave;
//   - a conditional request without the stream query between two events, which a provider that follows the stream
//     does not send.
func notExpressibleSteps() map[string][]int {
	return map[string][]int{
		"bulk ETag: a flag value changed and published":                                          {4},
		"bulk ETag: a tag of one context never validates another context whose result differs":   {1, 3},
		"flag sets are isolated, single and bulk":                                                {3, 4, 5, 6},
		"a replica that is behind answers a change-triggered refetch from the new configuration": {4, 6},
		"a replica that is behind, notified with the date only":                                  {4},
		"a made up configuration identity is answered with what the relay has":                   {1, 2, 3},
	}
}

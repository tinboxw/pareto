// Package builder exposes application metadata supplied at link time.
package builder

// Build metadata can be set at link time with -ldflags, for example
//
//	-X github.com/zourva/pareto/builder.Version=v1.2.3
var (
	Organization = "unknown"
	Product      = "unknown"
	Version      = "unknown"

	GoVersion = "unknown"
	GitCommit = "unknown"
	OSArch    = "unknown"
	BuildTime = "unknown"
)

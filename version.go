// Package fastmesh exposes top-level SDK metadata for the FastMesh module.
package fastmesh

import (
	"runtime/debug"
	"sync"
)

const modulePath = "github.com/fastabc/fastmesh"

var (
	versionOnce sync.Once
	versionStr  = "dev"
)

// Version returns the FastMesh module version recorded by the Go toolchain,
// falling back to the VCS revision or "dev" for untagged local builds.
func Version() string {
	versionOnce.Do(func() {
		info, ok := debug.ReadBuildInfo()
		versionStr = versionFromBuildInfo(info, ok)
	})
	return versionStr
}

func versionFromBuildInfo(info *debug.BuildInfo, ok bool) string {
	if !ok || info == nil {
		return "dev"
	}
	if info.Main.Path == modulePath && validModuleVersion(info.Main.Version) {
		return info.Main.Version
	}
	for _, dep := range info.Deps {
		if dep.Path != modulePath {
			continue
		}
		if dep.Replace != nil && validModuleVersion(dep.Replace.Version) {
			return dep.Replace.Version
		}
		if validModuleVersion(dep.Version) {
			return dep.Version
		}
	}
	var rev string
	var modified bool
	for _, setting := range info.Settings {
		switch setting.Key {
		case "vcs.revision":
			rev = setting.Value
		case "vcs.modified":
			modified = setting.Value == "true"
		}
	}
	if len(rev) > 12 {
		rev = rev[:12]
	}
	if rev != "" {
		if modified {
			return "dev-" + rev + "-dirty"
		}
		return "dev-" + rev
	}
	return "dev"
}

func validModuleVersion(v string) bool {
	return v != "" && v != "(devel)"
}

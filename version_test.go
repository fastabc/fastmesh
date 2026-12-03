package fastmesh

import (
	"runtime/debug"
	"testing"
)

func TestVersionFromBuildInfo(t *testing.T) {
	cases := []struct {
		name string
		info *debug.BuildInfo
		ok   bool
		want string
	}{
		{
			name: "missing build info",
			ok:   false,
			want: "dev",
		},
		{
			name: "tagged main module",
			ok:   true,
			info: &debug.BuildInfo{
				Main: debug.Module{Path: modulePath, Version: "v0.2.0"},
			},
			want: "v0.2.0",
		},
		{
			name: "tagged dependency module",
			ok:   true,
			info: &debug.BuildInfo{
				Main: debug.Module{Path: "example.com/app", Version: "v1.0.0"},
				Deps: []*debug.Module{
					{Path: modulePath, Version: "v0.2.0"},
				},
			},
			want: "v0.2.0",
		},
		{
			name: "replaced dependency module",
			ok:   true,
			info: &debug.BuildInfo{
				Main: debug.Module{Path: "example.com/app", Version: "v1.0.0"},
				Deps: []*debug.Module{
					{
						Path:    modulePath,
						Version: "v0.1.0",
						Replace: &debug.Module{Path: modulePath, Version: "v0.2.1"},
					},
				},
			},
			want: "v0.2.1",
		},
		{
			name: "devel with clean vcs revision",
			ok:   true,
			info: &debug.BuildInfo{
				Main: debug.Module{Path: modulePath, Version: "(devel)"},
				Settings: []debug.BuildSetting{
					{Key: "vcs.revision", Value: "240d6ef1234567890abcdef"},
					{Key: "vcs.modified", Value: "false"},
				},
			},
			want: "dev-240d6ef12345",
		},
		{
			name: "devel with dirty vcs revision",
			ok:   true,
			info: &debug.BuildInfo{
				Main: debug.Module{Path: modulePath, Version: "(devel)"},
				Settings: []debug.BuildSetting{
					{Key: "vcs.revision", Value: "240d6ef1234567890abcdef"},
					{Key: "vcs.modified", Value: "true"},
				},
			},
			want: "dev-240d6ef12345-dirty",
		},
		{
			name: "devel without vcs metadata",
			ok:   true,
			info: &debug.BuildInfo{
				Main: debug.Module{Path: modulePath, Version: "(devel)"},
			},
			want: "dev",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := versionFromBuildInfo(tc.info, tc.ok); got != tc.want {
				t.Fatalf("versionFromBuildInfo() = %q, want %q", got, tc.want)
			}
		})
	}
}

func TestVersionNonEmpty(t *testing.T) {
	if got := Version(); got == "" {
		t.Fatal("Version() returned empty string")
	}
}

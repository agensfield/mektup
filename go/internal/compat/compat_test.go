package compat

import (
	"errors"
	"testing"
)

func TestClassify(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name      string
		userAgent string
		version   string
		class     Class
		warning   string
	}{
		{"tested", "codex_cli_rs/0.154.0 (Mac OS; arm64)", "0.154.0", Tested, ""},
		{"tested build metadata", "codex_app_server/0.154.0+managed", "0.154.0+managed", Tested, ""},
		{"prior tested", "codex_cli_rs/0.155.1 (Mac OS; arm64)", "0.155.1", Tested, ""},
		{"in-between tested", "codex_cli_rs/0.156.0 (Linux; arm64)", "0.156.0", Tested, ""},
		{"patch tested", "codex_cli_rs/0.156.1 (Linux; arm64)", "0.156.1", Tested, ""},
		{"prior latest tested", "codex_cli_rs/0.157.0 (Linux; arm64)", "0.157.0", Tested, ""},
		{"previous release tested", "codex_cli_rs/0.158.0 (Linux; arm64)", "0.158.0", Tested, ""},
		{"new release tested", "codex_cli_rs/0.159.0 (Linux; arm64)", "0.159.0", Tested, ""},
		{"new patch tested", "codex_cli_rs/0.159.1 (Linux; arm64)", "0.159.1", Tested, ""},
		{"previous patch tested", "codex_cli_rs/0.159.2 (Linux; arm64)", "0.159.2", Tested, ""},
		{"previous minor tested", "codex_cli_rs/0.160.0 (Linux; arm64)", "0.160.0", Tested, ""},
		{"qualified 0.160.1", "codex_cli_rs/0.160.1 (Linux; amd64)", "0.160.1", Tested, ""},
		{"qualified 0.161.0", "codex_cli_rs/0.161.0 (Linux; amd64)", "0.161.0", Tested, ""},
		{"qualified 0.162.0", "codex_cli_rs/0.162.0 (Linux; amd64)", "0.162.0", Tested, ""},
		{"qualified 0.162.1", "codex_cli_rs/0.162.1 (Linux; amd64)", "0.162.1", Tested, ""},
		{"qualified 0.163.0", "codex_cli_rs/0.163.0 (Linux; amd64)", "0.163.0", Tested, ""},
		{"qualified 0.164.0", "codex_cli_rs/0.164.0 (Linux; amd64)", "0.164.0", Tested, ""},
		{"qualified 0.165.0", "codex_cli_rs/0.165.0 (Linux; amd64)", "0.165.0", Tested, ""},
		{"qualified 0.166.0", "codex_cli_rs/0.166.0 (Linux; amd64)", "0.166.0", Tested, ""},
		{"qualified 0.167.0", "codex_cli_rs/0.167.0 (Linux; amd64)", "0.167.0", Tested, ""},
		{"qualified 0.167.1", "codex_cli_rs/0.167.1 (Linux; amd64)", "0.167.1", Tested, ""},
		{"qualified 0.168.0", "codex_cli_rs/0.168.0 (Linux; amd64)", "0.168.0", Tested, ""},
		{"qualified 0.169.0", "codex_cli_rs/0.169.0 (Linux; amd64)", "0.169.0", Tested, ""},
		{"qualified 0.171.0", "codex_cli_rs/0.171.0 (Linux; amd64)", "0.171.0", Tested, ""},
		{"qualified 0.179.0", "codex_cli_rs/0.179.0 (Linux; amd64)", "0.179.0", Tested, ""},
		{"qualified 0.180.0", "codex_cli_rs/0.180.0 (Linux; amd64)", "0.180.0", Tested, ""},
		{"latest tested build metadata", "codex_app_server/0.180.0+managed", "0.180.0+managed", Tested, ""},
		{"newer", "codex_cli_rs/0.155.0", "0.155.0", Untested, WarningUntested},
		{"future patch", "codex_cli_rs/0.180.1", "0.180.1", Untested, WarningUntested},
		{"prerelease", "codex_cli_rs/0.180.0-alpha.1", "0.180.0-alpha.1", Untested, WarningUntested},
		{"between floor and tested", "codex_cli_rs/0.142.1", "0.142.1", Untested, WarningUntested},
		{"floor", "codex_cli_rs/0.142.0", "0.142.0", Unsupported, ""},
		{"floor prerelease", "codex_cli_rs/0.142.0-rc.1", "0.142.0-rc.1", Unsupported, ""},
		{"older", "codex_cli_rs/0.141.9", "0.141.9", Unsupported, ""},
		{"unparseable", "codex_cli_rs/dev-build", "dev-build", Unknown, WarningUnknown},
		{"abbreviated tested", "codex_cli_rs/0.154", "0.154", Unknown, WarningUnknown},
		{"abbreviated floor", "codex_cli_rs/0.142", "0.142", Unknown, WarningUnknown},
		{"abbreviated major", "codex_cli_rs/0", "0", Unknown, WarningUnknown},
		{"invalid leading zero", "codex_cli_rs/0.154.00", "0.154.00", Unknown, WarningUnknown},
		{"unrecognized shape", "codex-app-server 0.154.0", "", Unknown, WarningUnknown},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			got, err := Classify(test.userAgent)
			if err != nil {
				t.Fatal(err)
			}
			if got.Version != test.version || got.Class != test.class || got.Warning != test.warning {
				t.Fatalf("Classify(%q) = %#v", test.userAgent, got)
			}
		})
	}
}

func TestClassifyRequiresUserAgent(t *testing.T) {
	t.Parallel()
	_, err := Classify("  ")
	if !errors.Is(err, ErrMissingUserAgent) {
		t.Fatalf("expected ErrMissingUserAgent, got %v", err)
	}
}

func TestRequireSupported(t *testing.T) {
	t.Parallel()
	unsupported, err := Classify("codex_cli_rs/0.142.0")
	if err != nil {
		t.Fatal(err)
	}
	if err := RequireSupported(unsupported); err == nil {
		t.Fatal("expected compatibility floor error")
	}

	unknown, err := Classify("codex_cli_rs/dev")
	if err != nil {
		t.Fatal(err)
	}
	if err := RequireSupported(unknown); err != nil {
		t.Fatalf("unknown version should proceed best-effort: %v", err)
	}
}

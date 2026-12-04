package environment

import (
	"os"
	"path/filepath"
	"testing"
)

func TestLicenceComesFromTheEnvironmentFirst(t *testing.T) {
	getenv := func(name string) string {
		return map[string]string{"DEPLOYAGRAM_LICENSE": "from-env", "DEPLOYAGRAM_LICENSE_KEY": "key"}[name]
	}

	licence, key, err := licenceSettings(Options{Dir: t.TempDir()}, getenv)

	if err != nil || licence != "from-env" || key != "key" {
		t.Fatalf("got %q %q %v", licence, key, err)
	}
}

func TestLicenceFallsBackToTheFileInTheDirectory(t *testing.T) {
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, ".deployagram"), []byte("from-file"), 0o600); err != nil {
		t.Fatal(err)
	}
	getenv := func(name string) string {
		if name == "DEPLOYAGRAM_LICENSE_KEY" {
			return "key"
		}
		return ""
	}

	licence, _, err := licenceSettings(Options{Dir: dir}, getenv)

	if err != nil || licence != "from-file" {
		t.Fatalf("got %q %v", licence, err)
	}
}

func TestMissingLicenceKeyIsAnError(t *testing.T) {
	_, _, err := licenceSettings(Options{Dir: t.TempDir()}, func(string) string { return "" })

	if err == nil {
		t.Fatal("expected an error when DEPLOYAGRAM_LICENSE_KEY is not set")
	}
}

func TestDefaultProxyConfigHasPlaceholderEntries(t *testing.T) {
	if len(DefaultProxyConfig) != 3 {
		t.Fatalf("the Proxy needs one entry per map setting, got %d", len(DefaultProxyConfig))
	}
}

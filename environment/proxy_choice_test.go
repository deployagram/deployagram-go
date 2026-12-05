package environment

import "testing"

func TestOneRunningProxyIsReused(t *testing.T) {
	only := runningContainer{id: "abc", url: "http://localhost:4001"}

	got, ok := chooseRunningProxy([]runningContainer{only})

	if !ok || got != only {
		t.Fatalf("a single running Proxy must be reused, got %+v %v", got, ok)
	}
}

func TestNoRunningProxyMeansStartingOwn(t *testing.T) {
	if _, ok := chooseRunningProxy(nil); ok {
		t.Fatal("with no running Proxy this run must start its own")
	}
}

func TestSeveralRunningProxiesMeanStartingOwn(t *testing.T) {
	candidates := []runningContainer{
		{id: "abc", url: "http://localhost:4001"},
		{id: "def", url: "http://localhost:4002"},
	}

	if _, ok := chooseRunningProxy(candidates); ok {
		t.Fatal("with more than one running Proxy this run must start its own")
	}
}

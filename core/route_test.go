package core

import "testing"

func TestRouteBuildsTheThreeProxySettings(t *testing.T) {
	routing := Route("DontForget", "ORG_x:Emailer", "Emailer/email", "http://host.docker.internal:9000/Emailer/email")

	want := map[string]string{
		"proxy.namesOfSourceApps.Emailer/email": "DontForget",
		"proxy.proxiedAppNames.Emailer/email":   "ORG_x:Emailer",
		"proxy.proxiedApps.Emailer/email":       "http://host.docker.internal:9000/Emailer/email",
	}
	if len(routing) != len(want) {
		t.Fatalf("got %v", routing)
	}
	for key, value := range want {
		if routing[key] != value {
			t.Fatalf("%s: want %q, got %q", key, value, routing[key])
		}
	}
}

package core

import "fmt"

// Route returns the three Proxy settings for one routed call: the calling app, the called app's name on the
// diagram, and the URL the Proxy forwards to. endpoint is the path without the leading slash, for example
// "Emailer/email". Names owned by another organisation are namespaced, for example
// "ORG_ctm_01m2zttafctbr81r36aem7z8qw:Emailer".
func Route(source, callee, endpoint, targetURL string) map[string]string {
	return map[string]string{
		fmt.Sprintf("proxy.namesOfSourceApps.%s", endpoint): source,
		fmt.Sprintf("proxy.proxiedAppNames.%s", endpoint):   callee,
		fmt.Sprintf("proxy.proxiedApps.%s", endpoint):       targetURL,
	}
}

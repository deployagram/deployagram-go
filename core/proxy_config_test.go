package core

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestPostProxyConfigSendsTheSettingsAsJSON(t *testing.T) {
	var gotPath, gotBody string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		data, _ := io.ReadAll(r.Body)
		gotPath, gotBody = r.URL.Path, string(data)
		w.WriteHeader(http.StatusOK)
	}))
	defer server.Close()

	err := PostProxyConfig(context.Background(), server.URL+"/", map[string]string{"proxy.proxiedApps.Emailer/email": "http://x"})

	if err != nil {
		t.Fatal(err)
	}
	if gotPath != "/addNewConfigToProxy" {
		t.Fatalf("got path %s", gotPath)
	}
	var sent map[string]string
	if err := json.Unmarshal([]byte(gotBody), &sent); err != nil || sent["proxy.proxiedApps.Emailer/email"] != "http://x" {
		t.Fatalf("got body %s", gotBody)
	}
}

func TestPostProxyConfigReturnsRejection(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusBadRequest)
		_, _ = w.Write([]byte("empty"))
	}))
	defer server.Close()

	err := PostProxyConfig(context.Background(), server.URL, map[string]string{})

	configErr, ok := err.(*ProxyConfigError)
	if !ok || configErr.Status != http.StatusBadRequest {
		t.Fatalf("expected ProxyConfigError with 400, got %v", err)
	}
}

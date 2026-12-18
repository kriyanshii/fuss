package main

import (
	"encoding/base64"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
)

func TestMockForgeEndpoints(t *testing.T) {
	markersPath := filepath.Join(t.TempDir(), "markers.log")
	h := newHandler("http://127.0.0.1:9999", markersPath, "0.5", 0)

	t.Run("healthz", func(t *testing.T) {
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/healthz", nil))
		if rec.Code != http.StatusOK || strings.TrimSpace(rec.Body.String()) != "OK" {
			t.Fatalf("healthz = %d %q", rec.Code, rec.Body.String())
		}
	})

	t.Run("oauth_authorize_redirects_with_code_and_state", func(t *testing.T) {
		rec := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodGet, "/login/oauth/authorize?redirect_uri=http://127.0.0.1:8000/authorize&state=xyz", nil)
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusFound {
			t.Fatalf("authorize code = %d, want 302", rec.Code)
		}
		loc := rec.Header().Get("Location")
		if !strings.Contains(loc, "code=mock-oauth-code") || !strings.Contains(loc, "state=xyz") {
			t.Fatalf("unexpected Location %q", loc)
		}
	})

	t.Run("oauth_token_exchange", func(t *testing.T) {
		rec := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodPost, "/login/oauth/access_token", strings.NewReader("code=mock-oauth-code"))
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("token code = %d", rec.Code)
		}
		var out map[string]any
		if err := json.Unmarshal(rec.Body.Bytes(), &out); err != nil {
			t.Fatal(err)
		}
		if out["access_token"] != "mock-access-token" {
			t.Fatalf("token body = %v", out)
		}
	})

	t.Run("repo_activation_and_branch_head", func(t *testing.T) {
		for _, tc := range []struct {
			method, path string
			wantCode     int
		}{
			{http.MethodGet, "/api/v1/version", http.StatusOK},
			{http.MethodGet, "/api/v1/user", http.StatusOK},
			{http.MethodGet, "/api/v1/orgs/probe", http.StatusNotFound},
			{http.MethodGet, "/api/v1/users/probe", http.StatusOK},
			{http.MethodGet, "/api/v1/user/repos?page=1", http.StatusOK},
			{http.MethodGet, "/api/v1/user/repos?page=2", http.StatusOK},
			{http.MethodGet, "/api/v1/repositories/1", http.StatusOK},
			{http.MethodPost, "/api/v1/repos/probe/demo/hooks", http.StatusCreated},
			{http.MethodGet, "/api/v1/repos/probe/demo/branches/main", http.StatusOK},
			{http.MethodPost, "/api/v1/repos/probe/demo/statuses/" + commitSHA, http.StatusCreated},
			{http.MethodGet, "/api/v1/repos/probe/demo/contents/.woodpecker", http.StatusNotFound},
		} {
			rec := httptest.NewRecorder()
			h.ServeHTTP(rec, httptest.NewRequest(tc.method, tc.path, nil))
			if rec.Code != tc.wantCode {
				t.Fatalf("%s %s = %d, want %d", tc.method, tc.path, rec.Code, tc.wantCode)
			}
		}
	})

	t.Run("workflow_yaml_served_raw_and_contents", func(t *testing.T) {
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/v1/repos/probe/demo/raw/.woodpecker.yaml?ref="+commitSHA, nil))
		if rec.Code != http.StatusOK {
			t.Fatalf("raw yaml code = %d", rec.Code)
		}
		rawBody := rec.Body.String()
		if !strings.Contains(rawBody, "skip_clone: true") || !strings.Contains(rawBody, markersPath) {
			t.Fatalf("raw yaml missing expected fields: %q", rawBody)
		}

		rec2 := httptest.NewRecorder()
		h.ServeHTTP(rec2, httptest.NewRequest(http.MethodGet, "/api/v1/repos/probe/demo/contents/.woodpecker.yaml", nil))
		if rec2.Code != http.StatusOK {
			t.Fatalf("contents yaml code = %d", rec2.Code)
		}
		var body struct {
			Content string `json:"content"`
		}
		if err := json.NewDecoder(io.NopCloser(rec2.Body)).Decode(&body); err != nil {
			t.Fatal(err)
		}
		decoded, err := base64.StdEncoding.DecodeString(body.Content)
		if err != nil {
			t.Fatal(err)
		}
		if string(decoded) != rawBody {
			t.Fatalf("contents yaml mismatch:\ngot:  %q\nwant: %q", string(decoded), rawBody)
		}
	})
}

package main

import (
	"encoding/base64"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/url"
	"os"
	"strings"
	"time"
)

const (
	commitSHA = "1111111111111111111111111111111111111111"
	repoOwner = "probe"
	repoName  = "demo"
)

func main() {
	addr := flag.String("addr", "127.0.0.1:0", "listen address")
	markersFile := flag.String("markers-file", "", "path to external markers.log written by pipeline steps")
	stepSleep := flag.String("step-sleep", "1.5", "seconds for step to sleep")
	apiDelay := flag.Duration("api-delay", 0, "optional simulated forge API latency per request")
	flag.Parse()

	if *markersFile == "" {
		log.Fatal("-markers-file is required")
	}

	mux := newHandler("http://"+*addr, *markersFile, *stepSleep, *apiDelay)
	log.Printf("mockforge listening on %s (markers=%s)", *addr, *markersFile)
	if err := http.ListenAndServe(*addr, mux); err != nil {
		fmt.Fprintf(os.Stderr, "mockforge error: %v\n", err)
		os.Exit(1)
	}
}

func newHandler(baseURL, markersFile, stepSleep string, apiDelay time.Duration) http.Handler {
	workflowYAML := fmt.Sprintf(`when:
  event: [manual, push]
skip_clone: true
steps:
  - name: mark
    image: bash
    commands:
      - printf '%%s,%%s,%%s\n' "$CI_PIPELINE_NUMBER" "$$" "$(date +%%s)" >> %q
      - sleep %s
`, markersFile, stepSleep)

	repoObj := map[string]any{
		"id":             1,
		"name":           repoName,
		"full_name":      repoOwner + "/" + repoName,
		"default_branch": "main",
		"private":        false,
		"archived":       false,
		"html_url":       baseURL + "/" + repoOwner + "/" + repoName,
		"clone_url":      baseURL + "/" + repoOwner + "/" + repoName + ".git",
		"owner": map[string]any{
			"id":         1,
			"login":      repoOwner,
			"username":   repoOwner,
			"email":      "probe@local.test",
			"avatar_url": "",
			"visibility": "public",
		},
		"permissions": map[string]any{
			"admin": true,
			"push":  true,
			"pull":  true,
		},
	}

	userObj := map[string]any{
		"id":         1,
		"login":      repoOwner,
		"username":   repoOwner,
		"email":      "probe@local.test",
		"avatar_url": "",
		"visibility": "public",
	}

	branchObj := map[string]any{
		"name": "main",
		"commit": map[string]any{
			"id":  commitSHA,
			"url": baseURL + "/" + repoOwner + "/" + repoName + "/commit/" + commitSHA,
		},
	}

	mux := http.NewServeMux()
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		p := r.URL.Path
		if apiDelay > 0 && p != "/healthz" {
			time.Sleep(apiDelay)
		}

		if p == "/login/oauth/authorize" {
			redir := r.URL.Query().Get("redirect_uri")
			state := r.URL.Query().Get("state")
			u, err := url.Parse(redir)
			if err != nil {
				http.Error(w, "bad redirect_uri", http.StatusBadRequest)
				return
			}
			q := u.Query()
			q.Set("code", "mock-oauth-code")
			q.Set("state", state)
			u.RawQuery = q.Encode()
			http.Redirect(w, r, u.String(), http.StatusFound)
			return
		}

		if p == "/login/oauth/access_token" && r.Method == http.MethodPost {
			_, _ = io.Copy(io.Discard, r.Body)
			writeJSON(w, http.StatusOK, map[string]any{
				"access_token":  "mock-access-token",
				"token_type":    "bearer",
				"refresh_token": "mock-refresh-token",
				"expires_in":    86400,
			})
			return
		}

		if p == "/healthz" {
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte("OK\n"))
			return
		}

		if p == "/api/v1/version" {
			writeJSON(w, http.StatusOK, map[string]any{"version": "1.22.0"})
			return
		}

		if p == "/api/v1/settings/api" {
			writeJSON(w, http.StatusOK, map[string]any{
				"max_response_items":         50,
				"default_paging_num":         30,
				"default_git_trees_per_page": 1000,
			})
			return
		}

		if p == "/api/v1/user" || p == "/api/v1/users/"+repoOwner {
			writeJSON(w, http.StatusOK, userObj)
			return
		}

		if p == "/api/v1/user/orgs" {
			writeJSON(w, http.StatusOK, []any{})
			return
		}

		if p == "/api/v1/orgs/"+repoOwner {
			http.NotFound(w, r)
			return
		}

		if p == "/api/v1/user/repos" {
			page := r.URL.Query().Get("page")
			if page != "" && page != "1" {
				writeJSON(w, http.StatusOK, []any{})
				return
			}
			writeJSON(w, http.StatusOK, []any{repoObj})
			return
		}

		if p == "/api/v1/repositories/1" || p == "/api/v1/repos/"+repoOwner+"/"+repoName {
			writeJSON(w, http.StatusOK, repoObj)
			return
		}

		if p == "/api/v1/repos/"+repoOwner+"/"+repoName+"/hooks" {
			if r.Method == http.MethodPost {
				_, _ = io.Copy(io.Discard, r.Body)
				writeJSON(w, http.StatusCreated, map[string]any{
					"id":     1,
					"type":   "gitea",
					"active": true,
					"config": map[string]string{"url": baseURL, "content_type": "json"},
				})
				return
			}
			writeJSON(w, http.StatusOK, []any{})
			return
		}

		if p == "/api/v1/repos/"+repoOwner+"/"+repoName+"/branches" {
			page := r.URL.Query().Get("page")
			if page != "" && page != "1" {
				writeJSON(w, http.StatusOK, []any{})
				return
			}
			writeJSON(w, http.StatusOK, []any{branchObj})
			return
		}

		if p == "/api/v1/repos/"+repoOwner+"/"+repoName+"/branches/main" {
			writeJSON(w, http.StatusOK, branchObj)
			return
		}

		if strings.HasPrefix(p, "/api/v1/repos/"+repoOwner+"/"+repoName+"/statuses/") && r.Method == http.MethodPost {
			_, _ = io.Copy(io.Discard, r.Body)
			writeJSON(w, http.StatusCreated, map[string]any{"id": 1, "status": "success"})
			return
		}

		if strings.HasPrefix(p, "/api/v1/repos/"+repoOwner+"/"+repoName+"/raw/") {
			if strings.HasSuffix(p, "/.woodpecker.yaml") {
				w.Header().Set("Content-Type", "text/plain; charset=utf-8")
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write([]byte(workflowYAML))
				return
			}
			http.NotFound(w, r)
			return
		}

		if p == "/api/v1/repos/"+repoOwner+"/"+repoName+"/contents/.woodpecker.yaml" {
			writeJSON(w, http.StatusOK, map[string]any{
				"name":     ".woodpecker.yaml",
				"path":     ".woodpecker.yaml",
				"type":     "file",
				"encoding": "base64",
				"content":  base64.StdEncoding.EncodeToString([]byte(workflowYAML)),
			})
			return
		}

		if strings.HasPrefix(p, "/api/v1/repos/"+repoOwner+"/"+repoName+"/contents/") {
			http.NotFound(w, r)
			return
		}

		if p == "/api/v1/repos/"+repoOwner+"/"+repoName+"/keys" {
			writeJSON(w, http.StatusOK, []any{})
			return
		}

		http.NotFound(w, r)
	})

	return mux
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}

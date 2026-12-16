package main

import (
	"os"
	"regexp"
	"strings"
	"testing"
)

func TestSubcommandsDocumented(t *testing.T) {
	docs := []string{"README.md", "docs/cli.md", "skills/fuss/SKILL.md"}
	bodies := make([]string, len(docs))
	for i, path := range docs {
		bodies[i] = readDoc(t, path)
	}
	for _, cmd := range cliSubcommands {
		want := "fuss " + cmd
		for i, body := range bodies {
			if !strings.Contains(body, want) {
				t.Errorf("%s does not document %q", docs[i], want)
			}
		}
	}
}

func TestDocVersionPinsMatchChangelog(t *testing.T) {
	latest := latestRelease(t, readDoc(t, "CHANGELOG.md"))
	patterns := []*regexp.Regexp{
		regexp.MustCompile(`github\.com/kriyanshii/fuss@v\d+\.\d+\.\d+`),
		regexp.MustCompile(`ghcr\.io/kriyanshii/fuss:v\d+\.\d+\.\d+`),
		regexp.MustCompile(`kriyanshii/fuss@v\d+\.\d+\.\d+`),
	}
	version := regexp.MustCompile(`v\d+\.\d+\.\d+`)
	for _, path := range []string{"README.md", "docs/quickstart.md"} {
		body := readDoc(t, path)
		var pins []string
		for _, pattern := range patterns {
			pins = append(pins, pattern.FindAllString(body, -1)...)
		}
		if len(pins) == 0 {
			t.Errorf("%s: no fuss install, image, or action version pin", path)
			continue
		}
		for _, pin := range pins {
			got := version.FindString(pin)
			if got != latest {
				t.Errorf("%s pin %q is %s, latest CHANGELOG release is %s", path, pin, got, latest)
			}
		}
	}
}

func latestRelease(t *testing.T, changelog string) string {
	t.Helper()
	heading := regexp.MustCompile(`^## (v\d+\.\d+\.\d+)\b`)
	for _, line := range strings.Split(changelog, "\n") {
		line = strings.TrimRight(line, "\r")
		if strings.HasPrefix(line, "## Unreleased") {
			continue
		}
		if m := heading.FindStringSubmatch(line); m != nil {
			return m[1]
		}
	}
	t.Fatal("CHANGELOG.md has no released version heading")
	return ""
}

func readDoc(t *testing.T, path string) string {
	t.Helper()
	body, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read %s: %v", path, err)
	}
	return string(body)
}

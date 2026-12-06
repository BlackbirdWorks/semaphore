package docstest_test

import (
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	siteConfig        = docsRoot + "/.vitepress/config.mts"
	guidePageCap      = 150
	guideBootstrapCap = 300
	guideIntegrateCap = 100
	guideBootstrap    = "relay-proxy/bootstrap-config.md"
	guideSchema       = "reference/schema.md"
	guideHome         = "index.md"
)

var (
	markdownLink = regexp.MustCompile(`\]\(([^)\s]+)`)
	sidebarLink  = regexp.MustCompile(`link: '(/[^']*)'`)
)

// guidePagePaths lists every Markdown page of the user guide, relative to its root, slash separated.
func guidePagePaths(t *testing.T) []string {
	t.Helper()

	var found []string

	err := filepath.WalkDir(guideRoot, func(path string, entry fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}

		if entry.IsDir() || filepath.Ext(path) != ".md" {
			return nil
		}

		rel, relErr := filepath.Rel(guideRoot, path)
		if relErr != nil {
			return fmt.Errorf("relative path of %s: %w", path, relErr)
		}

		found = append(found, filepath.ToSlash(rel))

		return nil
	})
	require.NoError(t, err)

	slices.Sort(found)

	return found
}

// linksOf returns the targets of the Markdown links of a page, leaving out fenced code blocks.
func linksOf(text string) []string {
	var links []string

	inFence := false

	for line := range strings.SplitSeq(text, "\n") {
		if strings.HasPrefix(strings.TrimSpace(line), "```") {
			inFence = !inFence

			continue
		}

		if inFence {
			continue
		}

		for _, match := range markdownLink.FindAllStringSubmatch(line, -1) {
			links = append(links, match[1])
		}
	}

	return links
}

// sidebarPath is the site path a page is published at.
func sidebarPath(page string) string {
	switch {
	case page == "overview.md":
		return "/overview"
	case page == "README.md" || strings.HasSuffix(page, "/README.md"):
		return "/" + strings.TrimSuffix(page, "README.md")
	default:
		return "/" + strings.TrimSuffix(page, ".md")
	}
}

func TestUserGuide_PageLength(t *testing.T) {
	t.Parallel()

	for _, page := range guidePagePaths(t) {
		t.Run(page, func(t *testing.T) {
			t.Parallel()

			raw, err := os.ReadFile(filepath.Join(guideRoot, page))
			require.NoError(t, err)

			limit := guidePageCap

			switch {
			case page == guideSchema:
				return
			case page == guideBootstrap:
				limit = guideBootstrapCap
			case strings.HasPrefix(page, "integrations/"):
				limit = guideIntegrateCap
			}

			assert.LessOrEqual(t, strings.Count(string(raw), "\n"), limit, "%s is longer than %d lines", page, limit)
		})
	}
}

func TestUserGuide_LinksStayInside(t *testing.T) {
	t.Parallel()

	for _, page := range guidePagePaths(t) {
		t.Run(page, func(t *testing.T) {
			t.Parallel()

			raw, err := os.ReadFile(filepath.Join(guideRoot, page))
			require.NoError(t, err)

			for _, link := range linksOf(string(raw)) {
				target, _, _ := strings.Cut(link, "#")
				if target == "" || strings.HasPrefix(target, "http://") || strings.HasPrefix(target, "https://") ||
					strings.HasPrefix(target, "mailto:") {
					continue
				}

				resolved := filepath.Join(guideRoot, filepath.Dir(page), filepath.FromSlash(target))
				if strings.HasPrefix(target, "/") {
					// A root-absolute link is a site path: it must be a page of the guide.
					resolved = filepath.Join(guideRoot, filepath.FromSlash(target))
					if filepath.Ext(resolved) == "" {
						resolved += ".md"
					}
				}

				rel, relErr := filepath.Rel(guideRoot, resolved)
				require.NoError(t, relErr)

				assert.False(t, strings.HasPrefix(rel, ".."), "%s links outside the user guide: %s", page, link)

				_, statErr := os.Stat(resolved)
				assert.NoError(t, statErr, "%s links to a missing file: %s", page, link)
			}
		})
	}
}

func TestUserGuide_SidebarMatchesPages(t *testing.T) {
	t.Parallel()

	raw, err := os.ReadFile(siteConfig)
	require.NoError(t, err)

	inSidebar := map[string]bool{}

	_, sidebarText, found := strings.Cut(string(raw), "sidebar:")
	require.True(t, found, "%s has no sidebar block", siteConfig)

	for _, match := range sidebarLink.FindAllStringSubmatch(sidebarText, -1) {
		inSidebar[match[1]] = true
	}

	published := map[string]bool{}

	for _, page := range guidePagePaths(t) {
		if page == guideHome {
			continue
		}

		published[sidebarPath(page)] = true

		assert.True(t, inSidebar[sidebarPath(page)], "%s is not linked in the sidebar of the site", page)
	}

	for link := range inSidebar {
		if strings.HasPrefix(link, "/") && !strings.Contains(link, "//") {
			assert.True(t, published[link], "the site links %s, which has no page in the user guide", link)
		}
	}
}

// retiredText are the ports and placeholders that the guide no longer uses.
func retiredText() []string {
	return []string{"28731", "28732", "shop-key-1", "replace-with-a-key", "<api-key>", "web-key"}
}

var (
	curlKeyValue = regexp.MustCompile(
		`(?i)(?:x-api-key|authorization)\s*:\s*(?:bearer\s+)?([A-Za-z0-9_.<>-]+)|apiKey=([A-Za-z0-9_.<>-]+)`)
	curlHostPort = regexp.MustCompile(`(?:localhost|127\.0\.0\.1):(\d+)`)
	standardKey  = regexp.MustCompile(`^example-[a-z-]*key-change-me$`)
)

// Every page of the guide uses the placeholders and ports that the guide settled on: no retired value is left, a curl
// line reaches a port that the guide shows, and a line that sends an API key sends a standard placeholder or a key that
// a config block of the same page defines.
func TestGuidePagesUseConsistentKeysAndPorts(t *testing.T) {
	t.Parallel()

	for _, rel := range guidePagePaths(t) {
		data, err := os.ReadFile(filepath.Join(guideRoot, filepath.FromSlash(rel)))
		require.NoError(t, err)

		page := string(data)
		config := configText(page)

		for number, line := range strings.Split(page, "\n") {
			where := fmt.Sprintf("%s:%d", rel, number+1)

			for _, old := range retiredText() {
				assert.NotContains(t, line, old, "%s uses the retired value %q", where, old)
			}

			if strings.Contains(line, "curl") {
				for _, match := range curlHostPort.FindAllStringSubmatch(line, -1) {
					assert.Contains(t, shownPorts(), match[1],
						"%s: curl reaches port %s, which the guide does not use", where, match[1])
				}
			}

			for _, match := range curlKeyValue.FindAllStringSubmatch(line, -1) {
				key := match[1] + match[2]
				if standardKey.MatchString(key) {
					continue
				}

				assert.Contains(t, config, key,
					"%s: sends key %q, which no config block on the page defines", where, key)
			}
		}
	}
}

// configText returns the lines of the fenced blocks of a page that do not send a key, so a key found in it is defined.
func configText(page string) string {
	var out strings.Builder

	inFence := false

	for line := range strings.SplitSeq(page, "\n") {
		if strings.HasPrefix(strings.TrimSpace(line), "```") {
			inFence = !inFence

			continue
		}

		if inFence && !curlKeyValue.MatchString(line) {
			out.WriteString(line + "\n")
		}
	}

	return out.String()
}

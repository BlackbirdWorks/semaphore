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

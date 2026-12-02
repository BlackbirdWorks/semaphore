package cloudfake

import (
	"encoding/xml"
	"net/http"
	"slices"
	"strconv"
	"strings"
)

// azModified is the modification time every blob of the fake has.
const azModified = "Fri, 02 Jan 2026 03:04:05 GMT"

// azMaxResults is the page size of a listing that names none, as the service has it.
const azMaxResults = 5000

type azListProps struct {
	LastModified  string `xml:"Last-Modified"`
	ETag          string `xml:"Etag"`
	ContentLength int    `xml:"Content-Length"`
}

type azListBlob struct {
	Name       string      `xml:"Name"`
	Properties azListProps `xml:"Properties"`
}

type azListPrefix struct {
	Name string `xml:"Name"`
}

type azListBlobs struct {
	Blob   []azListBlob   `xml:"Blob"`
	Prefix []azListPrefix `xml:"BlobPrefix"`
}

type azListResult struct {
	XMLName       xml.Name    `xml:"EnumerationResults"`
	ContainerName string      `xml:"ContainerName,attr"`
	Blobs         azListBlobs `xml:"Blobs"`
	NextMarker    string      `xml:"NextMarker"`
}

// serveList answers List Blobs: sorted names under the prefix, at most maxresults of them, the marker being the last
// name of the page, and a delimiter that folds names into BlobPrefix entries.
func (a *Azure) serveList(w http.ResponseWriter, r *http.Request) {
	if a.down.Load() {
		azError(w, http.StatusServiceUnavailable, "ServerUnavailable", nil)

		return
	}

	query := r.URL.Query()
	limit, err := strconv.Atoi(query.Get("maxresults"))

	if err != nil || limit <= 0 {
		limit = azMaxResults
	}

	delimiter := query.Get("delimiter")
	after := query.Get("marker")
	result := azListResult{ContainerName: AzureContainer}
	seen := map[string]bool{}
	count := 0
	last := ""

	for _, name := range a.listNames(query.Get("prefix")) {
		if name <= after {
			continue
		}

		if count == limit {
			result.NextMarker = last

			break
		}

		count++

		if rest, ok := strings.CutPrefix(name, query.Get("prefix")); ok && delimiter != "" {
			if folder, _, found := strings.Cut(rest, delimiter); found {
				dir := query.Get("prefix") + folder + delimiter
				if !seen[dir] {
					seen[dir] = true

					result.Blobs.Prefix = append(result.Blobs.Prefix, azListPrefix{Name: dir})
					// every name of the folder sorts below this marker: the next page does not repeat it
					last = dir + "\U0010ffff"
				} else {
					count--
				}

				continue
			}
		}

		last = name
		blob, _ := a.lookup(name, 0)
		result.Blobs.Blob = append(result.Blobs.Blob, azListBlob{
			Name: name,
			Properties: azListProps{
				LastModified: azModified, ETag: azTag(blob.id), ContentLength: len(blob.content),
			},
		})
	}

	w.Header().Set("Content-Type", "application/xml")
	w.WriteHeader(http.StatusOK)

	out, _ := xml.Marshal(result)
	_, _ = w.Write([]byte(xml.Header))
	_, _ = w.Write(out)
}

// listNames is the sorted names of the current blobs under the prefix.
func (a *Azure) listNames(prefix string) []string {
	a.mu.Lock()
	defer a.mu.Unlock()

	names := make([]string, 0, len(a.current))

	for name := range a.current {
		if strings.HasPrefix(name, prefix) {
			names = append(names, name)
		}
	}

	slices.Sort(names)

	return names
}

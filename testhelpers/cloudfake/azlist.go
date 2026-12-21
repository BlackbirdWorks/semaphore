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

type azListMeta struct {
	Folder string `xml:"hdi_isfolder"`
}

type azListBlob struct {
	Metadata   *azListMeta `xml:"Metadata,omitempty"`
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
	NextMarker    string      `xml:"NextMarker"`
	Blobs         azListBlobs `xml:"Blobs"`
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
	withMetadata := slices.Contains(strings.Split(query.Get("include"), ","), "metadata")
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

		result.Blobs.Blob = append(result.Blobs.Blob, a.listItem(name, withMetadata))
	}

	w.Header().Set("Content-Type", "application/xml")
	w.WriteHeader(http.StatusOK)

	out, _ := xml.Marshal(result)
	writeParts(w, []byte(xml.Header), out)
}

// writeParts writes the parts in order; a write that fails is answered with a 500, so the test that listed fails.
func writeParts(w http.ResponseWriter, parts ...[]byte) {
	for _, part := range parts {
		_, err := w.Write(part)
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)

			return
		}
	}
}

// listItem is the entry of one blob; the metadata of a directory is shown only when the listing asks for it.
func (a *Azure) listItem(name string, withMetadata bool) azListBlob {
	blob, _ := a.lookup(name, 0)
	item := azListBlob{
		Name: name,
		Properties: azListProps{
			LastModified: azModified, ETag: strings.Trim(azTag(blob.id), `"`), ContentLength: len(blob.content),
		},
	}

	if withMetadata && a.isDirectory(name) {
		item.Metadata = &azListMeta{Folder: "true"}
	}

	return item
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

// PutDirectory writes the directory entry of an account with a hierarchical namespace: an empty blob at the full name
// whose metadata says it is a folder. A listing shows the metadata only when it asks for it.
func (a *Azure) PutDirectory(name string) {
	a.write(name, nil)

	a.dirMu.Lock()
	defer a.dirMu.Unlock()

	a.dirs[name] = true
}

func (a *Azure) isDirectory(name string) bool {
	a.dirMu.Lock()
	defer a.dirMu.Unlock()

	return a.dirs[name]
}

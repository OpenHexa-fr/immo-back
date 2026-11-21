package dvf

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/openhexa-fr/core/estest"
)

// fakeES simule l'index DVF : bulk toujours accepté, `_meta` et comptages réglables.
type fakeES struct {
	mu    sync.Mutex
	meta  map[string]any
	stale int
}

func (f *fakeES) handle(t *testing.T) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		f.mu.Lock()
		defer f.mu.Unlock()
		switch {
		case r.URL.Path == "/_bulk":
			body, _ := io.ReadAll(r.Body)
			var items []any
			for line := range strings.SplitSeq(strings.TrimSpace(string(body)), "\n") {
				var action map[string]map[string]any
				if json.Unmarshal([]byte(line), &action) == nil && action["index"] != nil {
					items = append(items, map[string]any{"index": map[string]any{"_id": action["index"]["_id"], "status": 201}})
				}
			}
			estest.JSON(w, 200, map[string]any{"errors": false, "items": items})
		case strings.HasSuffix(r.URL.Path, "/_mapping") && r.Method == http.MethodGet:
			estest.JSON(w, 200, map[string]any{"dvf-000001": map[string]any{"mappings": map[string]any{"_meta": f.meta}}})
		case strings.HasSuffix(r.URL.Path, "/_count"):
			estest.JSON(w, 200, map[string]any{"count": f.stale})
		case strings.HasSuffix(r.URL.Path, "/_delete_by_query"):
			estest.JSON(w, 200, map[string]any{"deleted": f.stale})
		default:
			estest.JSON(w, 200, map[string]any{"acknowledged": true})
		}
	}
}

// geoDVF simule files.data.gouv.fr : un index de millésimes, un fichier par année.
func geoDVF(t *testing.T, files map[int]string) *httptest.Server {
	t.Helper()
	var server *httptest.Server
	server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/csv/" {
			for year := range files {
				fmt.Fprintf(w, `<a href="/csv/%d/">%d/</a>`, year, year)
			}
			return
		}
		var year int
		if _, err := fmt.Sscanf(r.URL.Path, "/csv/%d/full.csv.gz", &year); err != nil || files[year] == "" {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Last-Modified", "Mon, 18 May 2026 12:56:30 GMT")
		_, _ = io.WriteString(w, files[year])
	}))
	t.Cleanup(server.Close)
	return server
}

func TestIngestStampsEachDocument(t *testing.T) {
	es := &fakeES{}
	client, recorder := estest.New(t, es.handle(t))

	success, failed, err := Ingest(t.Context(), client, "dvf", strings.NewReader(csvHeader+csvMaison), "2026-11-15T20:00:00Z")

	if err != nil || success != 1 || failed != 0 {
		t.Fatalf("success=%d failed=%d err=%v", success, failed, err)
	}
	body := string(recorder.Find("POST", "/_bulk")[0].Body)
	if !strings.Contains(body, `"ingere_le":"2026-11-15T20:00:00Z"`) || !strings.Contains(body, `"identifiant_ban":"01158_0090_00454"`) {
		t.Errorf("bulk : %s", body)
	}
}

func TestDiscoverYearsReadsThePublishedYears(t *testing.T) {
	source := geoDVF(t, map[int]string{2025: "x", 2021: "x", 2023: "x"})

	years, err := DiscoverYears(t.Context(), source.URL+"/csv/")

	if err != nil || fmt.Sprint(years) != "[2021 2023 2025]" {
		t.Errorf("years=%v err=%v", years, err)
	}
	if _, err := DiscoverYears(t.Context(), source.URL+"/csv/2025/"); err == nil {
		t.Error("un index sans millésime doit être une erreur, pas « rien à ingérer »")
	}
}

func TestIngestYearsArchivesAndKeepsWithdrawnYears(t *testing.T) {
	archive := t.TempDir()
	// 2019 n'est plus publié par l'État : seule l'archive le conserve.
	if err := os.WriteFile(filepath.Join(archive, "2019.csv.gz"), []byte(csvHeader+csvMaison), 0o644); err != nil {
		t.Fatal(err)
	}
	source := geoDVF(t, map[int]string{2025: csvHeader + csvMaison, 2026: ""}) // 2026 annoncé mais absent
	es := &fakeES{}
	client, recorder := estest.New(t, es.handle(t))
	sources := Sources{IndexURL: source.URL + "/csv/", ArchiveDir: archive}

	success, _, err := IngestYears(t.Context(), client, "dvf", sources, false)

	if success != 1 || err == nil || !strings.Contains(err.Error(), "2026") {
		t.Errorf("success=%d err=%v : 2025 ingéré, l'échec de 2026 remonté", success, err)
	}
	if got, _ := os.ReadFile(filepath.Join(archive, "2025.csv.gz")); string(got) != csvHeader+csvMaison {
		t.Errorf("2025 doit être archivé intégralement : %q", got)
	}
	if leftovers, _ := filepath.Glob(filepath.Join(archive, "*.tmp")); len(leftovers) != 0 {
		t.Errorf("fichiers temporaires restants : %v", leftovers)
	}
	if strings.Count(bulkBodies(recorder), `"index"`) != 1 {
		t.Error("hors `force`, un millésime retiré n'est pas réingéré : il est conservé tel quel")
	}

	success, _, _ = IngestYears(t.Context(), client, "dvf", sources, true)
	if success != 2 {
		t.Errorf("force : %d documents, attendu 2025 depuis la source et 2019 depuis l'archive", success)
	}
}

func TestIngestYearsSkipsAnUnchangedFile(t *testing.T) {
	source := geoDVF(t, map[int]string{2025: csvHeader + csvMaison})
	es := &fakeES{meta: map[string]any{"sources_ingerees": map[string]any{
		source.URL + "/csv/2025/full.csv.gz": "Mon, 18 May 2026 12:56:30 GMT",
	}}}
	client, recorder := estest.New(t, es.handle(t))
	sources := Sources{IndexURL: source.URL + "/csv/"}

	if success, _, err := IngestYears(t.Context(), client, "dvf", sources, false); err != nil || success != 0 {
		t.Errorf("fichier inchangé : success=%d err=%v", success, err)
	}
	if success, _, err := IngestYears(t.Context(), client, "dvf", sources, true); err != nil || success != 1 {
		t.Errorf("force : success=%d err=%v", success, err)
	}
	if len(recorder.Find("PUT", "/dvf/_mapping")) != 1 {
		t.Errorf("la version ingérée doit être mémorisée : %+v", recorder.Requests())
	}
}

func TestRepublicationRemovesOnlyTheYearsWithdrawnRows(t *testing.T) {
	// Millésime republié de 20 ventes.
	file := csvHeader
	for i := range 20 {
		file += strings.Replace(csvMaison, "2025-1,", fmt.Sprintf("2025-%d,", i), 1)
	}
	source := geoDVF(t, map[int]string{2025: file})

	// 2 lignes retirées sur 20 : une correction ; 5 sur 20 : un fichier suspect.
	for stale, wantDelete := range map[int]bool{0: false, 2: true, 5: false} {
		es := &fakeES{stale: stale}
		client, recorder := estest.New(t, es.handle(t))

		if _, _, err := IngestYears(t.Context(), client, "dvf", Sources{IndexURL: source.URL + "/csv/"}, true); err != nil {
			t.Fatal(err)
		}

		deletes := recorder.Find("POST", "/dvf/_delete_by_query")
		if (len(deletes) == 1) != wantDelete {
			t.Errorf("%d lignes périmées : %d suppressions", stale, len(deletes))
			continue
		}
		if wantDelete && !strings.Contains(string(deletes[0].Body), `"date_mutation":{"gte":"2025-01-01","lt":"2026-01-01"}`) {
			t.Errorf("la suppression doit se limiter au millésime réingéré : %s", deletes[0].Body)
		}
	}
}

func TestStaleZonesAreRemovedUnlessTheyOutnumberTheFreshOnes(t *testing.T) {
	for stale, wantDelete := range map[int]bool{0: false, 59: true, 101: false} {
		es := &fakeES{stale: stale}
		client, recorder := estest.New(t, es.handle(t))

		if err := removeStaleZones(t.Context(), client, "zones", "2026-11-21T10:00:00.000000+00:00", 100); err != nil {
			t.Fatal(err)
		}

		deletes := recorder.Find("POST", "/zones/_delete_by_query")
		if (len(deletes) == 1) != wantDelete {
			t.Errorf("%d zones périmées sur 100 : %d suppressions", stale, len(deletes))
		} else if wantDelete && !strings.Contains(string(deletes[0].Body), `"calcule_le":{"lt":"2026-11-21T10:00:00.000000+00:00"}`) {
			t.Errorf("seules les zones d'un calcul antérieur sont supprimées : %s", deletes[0].Body)
		}
	}
}

func bulkBodies(recorder *estest.Recorder) string {
	var all strings.Builder
	for _, request := range recorder.Find("POST", "/_bulk") {
		all.Write(request.Body)
	}
	return all.String()
}

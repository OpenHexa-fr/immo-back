package dvf

// Millésimes DVF : découverte, téléchargement, archivage et conservation.
//
// L'État ne publie que les cinq derniers millésimes (`geo-dvf/latest`) : une
// année sort de la fenêtre à chaque nouvelle publication. OpenHexa garde tout :
//
//   - l'index n'efface jamais un millésime retiré de la source ;
//   - chaque fichier téléchargé est archivé (DVF_ARCHIVE_DIR), si bien qu'une
//     année retirée reste recalculable après une évolution du code (prix au
//     m², jointure), par `immo-back ingest --source dvf` ;
//   - seule une republication d'un millésime encore publié peut retirer des
//     lignes de l'index : celles que la nouvelle version ne contient plus.

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"time"

	"github.com/elastic/go-elasticsearch/v9"

	"github.com/openhexa-fr/immo-back/internal/esx"
)

// Le téléchargement et le parsing d'un millésime prennent quelques minutes ;
// au-delà, la source est considérée comme bloquée.
const downloadTimeout = 30 * time.Minute

// metaSources est la clé du `_meta` de l'index DVF qui retient, par URL, le
// `Last-Modified` du dernier fichier ingéré avec succès.
const metaSources = "sources_ingerees"

// minRepublishedShare est la taille minimale d'une republication, rapportée à
// la version déjà indexée : en deçà, le fichier est jugé tronqué et l'ancienne
// version est conservée. La part de lignes *remplacées*, elle, ne dit rien :
// `id_mutation` n'est pas stable d'une livraison à l'autre, donc une livraison
// normale peut changer l'`_id` de toutes les lignes.
const minRepublishedShare = 0.90

// Sources décrit où trouver les fichiers DVF.
type Sources struct {
	// IndexURL est l'index des millésimes publiés (un dossier `<année>/` chacun).
	IndexURL string
	// DataURL, si renseignée, remplace les millésimes publiés (une seule URL,
	// sans archive ni nettoyage) : réservé au développement.
	DataURL string
	// ArchiveDir, si renseigné, reçoit `<année>.csv.gz` à chaque téléchargement.
	ArchiveDir string
}

var yearHref = regexp.MustCompile(`href="[^"]*/((?:19|20)\d{2})/"`)

// DiscoverYears lit dans l'index de la source les millésimes publiés.
func DiscoverYears(ctx context.Context, indexURL string) ([]int, error) {
	ctx, cancel := context.WithTimeout(ctx, time.Minute)
	defer cancel()
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, indexURL, nil)
	if err != nil {
		return nil, err
	}
	response, err := http.DefaultClient.Do(request)
	if err != nil {
		return nil, err
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("dvf: index des millésimes %s a répondu %d", indexURL, response.StatusCode)
	}
	page, err := io.ReadAll(io.LimitReader(response.Body, 1<<20))
	if err != nil {
		return nil, err
	}
	var years []int
	for _, match := range yearHref.FindAllSubmatch(page, -1) {
		year, _ := strconv.Atoi(string(match[1]))
		years = append(years, year)
	}
	slices.Sort(years)
	years = slices.Compact(years)
	if len(years) == 0 {
		// Un index au format inattendu ne doit pas passer pour « rien à ingérer ».
		return nil, fmt.Errorf("dvf: aucun millésime trouvé dans %s", indexURL)
	}
	return years, nil
}

// archivedYears liste les millésimes présents dans l'archive.
func archivedYears(dir string) []int {
	if dir == "" {
		return nil
	}
	paths, _ := filepath.Glob(filepath.Join(dir, "*.csv.gz"))
	var years []int
	for _, path := range paths {
		if year, err := strconv.Atoi(filepath.Base(path)[:len(filepath.Base(path))-len(".csv.gz")]); err == nil {
			years = append(years, year)
		}
	}
	slices.Sort(years)
	return years
}

func archivePath(dir string, year int) string {
	return filepath.Join(dir, strconv.Itoa(year)+".csv.gz")
}

// lastModified retourne l'en-tête `Last-Modified` de `sourceURL`, vide s'il
// est indisponible (le fichier sera alors ingéré, par prudence).
func lastModified(ctx context.Context, sourceURL string) string {
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	request, err := http.NewRequestWithContext(ctx, http.MethodHead, sourceURL, nil)
	if err != nil {
		return ""
	}
	response, err := http.DefaultClient.Do(request)
	if err != nil {
		return ""
	}
	response.Body.Close()
	if response.StatusCode != http.StatusOK {
		return ""
	}
	return response.Header.Get("Last-Modified")
}

// IngestYears ingère les millésimes DVF.
//
// Chaque millésime publié est ingéré, sauf si son `Last-Modified` n'a pas
// bougé depuis sa dernière ingestion réussie (DVF n'est republié que deux fois
// par an ; réindexer sans raison effacerait aussi, pour des heures, les
// étiquettes DPE posées par la jointure). `force` réingère tout, y compris,
// depuis l'archive, les millésimes que l'État ne publie plus.
//
// L'échec d'un millésime n'interrompt pas les autres, mais toutes les erreurs
// sont retournées : un job planifié doit pouvoir signaler le cycle en échec.
func IngestYears(
	ctx context.Context, client *elasticsearch.Client, indexAlias string, sources Sources, force bool,
) (success, failed int, err error) {
	if sources.DataURL != "" {
		return ingestURL(ctx, client, indexAlias, sources.DataURL, 0, "")
	}
	published, err := DiscoverYears(ctx, sources.IndexURL)
	if err != nil {
		return 0, 0, err
	}

	known := map[string]any{}
	if value, err := esx.Meta(ctx, client, indexAlias, metaSources); err != nil {
		slog.Warn("dvf_sources_meta_unreadable", "error", err.Error())
	} else if m, ok := value.(map[string]any); ok {
		known = m
	}

	var errs []error
	record := func(year int, s, f int, err error) {
		success += s
		failed += f
		if err != nil {
			slog.Error("dvf_year_ingestion_failed", "annee", year, "error", err.Error())
			errs = append(errs, fmt.Errorf("millésime %d : %w", year, err))
		}
	}
	for _, year := range published {
		if ctx.Err() != nil {
			break
		}
		sourceURL := fmt.Sprintf("%s%d/full.csv.gz", sources.IndexURL, year)
		version := lastModified(ctx, sourceURL)
		if !force && version != "" && known[sourceURL] == version {
			slog.Info("dvf_year_unchanged", "annee", year, "last_modified", version)
			continue
		}
		s, f, err := ingestURL(ctx, client, indexAlias, sourceURL, year, sources.ArchiveDir)
		record(year, s, f, err)
		// Des lignes refusées par Elasticsearch laissent le millésime à refaire.
		if err == nil && f == 0 && version != "" {
			known[sourceURL] = version
			if err := esx.SetMeta(ctx, client, indexAlias, metaSources, known); err != nil {
				slog.Warn("dvf_sources_meta_not_saved", "error", err.Error())
			}
		}
	}

	for _, year := range archivedYears(sources.ArchiveDir) {
		if slices.Contains(published, year) || ctx.Err() != nil {
			continue
		}
		if !force {
			slog.Info("dvf_year_kept", "annee", year, "raison", "retiré de la source, conservé")
			continue
		}
		s, f, err := ingestFile(ctx, client, indexAlias, archivePath(sources.ArchiveDir, year), year)
		record(year, s, f, err)
	}
	return success, failed, errors.Join(errs...)
}

// ingestURL télécharge et ingère un millésime. Avec `archiveDir`, le fichier
// est copié au fil de la lecture (un seul téléchargement), et l'archive n'est
// remplacée qu'une fois l'ingestion réussie : une version tronquée n'écrase
// jamais la précédente.
func ingestURL(
	ctx context.Context, client *elasticsearch.Client, indexAlias, sourceURL string, year int, archiveDir string,
) (success, failed int, err error) {
	ctx, cancel := context.WithTimeout(ctx, downloadTimeout)
	defer cancel()

	request, err := http.NewRequestWithContext(ctx, http.MethodGet, sourceURL, nil)
	if err != nil {
		return 0, 0, err
	}
	// files.data.gouv.fr redirige (302) vers un bucket S3 : le client HTTP de
	// Go suit les redirections par défaut.
	response, err := http.DefaultClient.Do(request)
	if err != nil {
		return 0, 0, err
	}
	defer response.Body.Close()
	if response.StatusCode < 200 || response.StatusCode > 299 {
		return 0, 0, fmt.Errorf("dvf: %s a répondu %d", sourceURL, response.StatusCode)
	}

	var source io.Reader = response.Body
	var archive *os.File
	if archiveDir != "" && year != 0 {
		archive, err = os.CreateTemp(archiveDir, strconv.Itoa(year)+".*.tmp")
		if err != nil {
			// L'archive est une assurance, pas une condition : la fraîcheur des
			// données passe avant, mais l'échec doit se voir.
			slog.Error("dvf_archive_failed", "annee", year, "error", err.Error())
		} else {
			defer os.Remove(archive.Name()) // sans effet une fois renommée
			defer archive.Close()
			source = io.TeeReader(response.Body, archive)
		}
	}

	previous, err := indexedVersionSize(ctx, client, indexAlias, year)
	if err != nil {
		return 0, 0, err
	}
	start := time.Now().UTC()
	success, failed, err = Ingest(ctx, client, indexAlias, source, start.Format(time.RFC3339))
	if err != nil {
		return success, failed, err
	}
	slog.Info("dvf_ingestion_completed", "source_url", sourceURL, "success", success, "errors", failed)

	if archive != nil {
		// Le parsing s'arrête au dernier enregistrement CSV : on archive aussi
		// les octets restants (fin du flux gzip) pour garder un fichier intègre.
		_, copyErr := io.Copy(io.Discard, source)
		if closeErr := archive.Close(); copyErr == nil {
			copyErr = closeErr
		}
		if copyErr == nil {
			copyErr = os.Rename(archive.Name(), archivePath(archiveDir, year))
		}
		if copyErr != nil {
			slog.Error("dvf_archive_failed", "annee", year, "error", copyErr.Error())
		} else {
			slog.Info("dvf_year_archived", "annee", year, "path", archivePath(archiveDir, year))
		}
	}
	if failed == 0 && year != 0 {
		if err := removeStaleYear(ctx, client, indexAlias, year, start, success, previous); err != nil {
			slog.Error("dvf_stale_removal_failed", "annee", year, "error", err.Error())
		}
	}
	return success, failed, nil
}

// ingestFile réingère un millésime depuis l'archive.
func ingestFile(ctx context.Context, client *elasticsearch.Client, indexAlias, path string, year int) (success, failed int, err error) {
	file, err := os.Open(path)
	if err != nil {
		return 0, 0, err
	}
	defer file.Close()
	previous, err := indexedVersionSize(ctx, client, indexAlias, year)
	if err != nil {
		return 0, 0, err
	}
	start := time.Now().UTC()
	success, failed, err = Ingest(ctx, client, indexAlias, file, start.Format(time.RFC3339))
	if err != nil {
		return success, failed, err
	}
	slog.Info("dvf_ingestion_completed", "source", path, "success", success, "errors", failed)
	if failed == 0 {
		if err := removeStaleYear(ctx, client, indexAlias, year, start, success, previous); err != nil {
			slog.Error("dvf_stale_removal_failed", "annee", year, "error", err.Error())
		}
	}
	return success, failed, nil
}

func yearFilter(year int) map[string]any {
	return map[string]any{"range": map[string]any{"date_mutation": map[string]any{
		"gte": fmt.Sprintf("%d-01-01", year), "lt": fmt.Sprintf("%d-01-01", year+1),
	}}}
}

// indexedVersionSize retourne le nombre de lignes de la version indexée du
// millésime `year`, à lire avant de le réingérer.
//
// Les lignes d'une ingestion partagent leur `ingere_le` : on retient le plus
// gros groupe, et non le total, que gonfleraient les restes d'une ingestion
// interrompue.
func indexedVersionSize(ctx context.Context, client *elasticsearch.Client, indexAlias string, year int) (int64, error) {
	var response struct {
		Aggregations struct {
			Versions struct {
				Buckets []struct {
					DocCount int64 `json:"doc_count"`
				} `json:"buckets"`
			} `json:"versions"`
		} `json:"aggregations"`
	}
	err := esx.Search(ctx, client, indexAlias, map[string]any{
		"size":  0,
		"query": yearFilter(year),
		"aggs": map[string]any{"versions": map[string]any{"terms": map[string]any{
			"field": "ingere_le", "size": 1, "missing": "1970-01-01T00:00:00Z",
		}}},
	}, &response)
	if err != nil || len(response.Aggregations.Versions.Buckets) == 0 {
		return 0, err
	}
	return response.Aggregations.Versions.Buckets[0].DocCount, nil
}

// removeStaleYear supprime les lignes du millésime `year` que l'ingestion
// complète commencée à `start` n'a pas réécrites : retirées ou corrigées par
// la republication, ou renumérotées par elle (`id_mutation` entre dans l'`_id`).
// Les documents d'avant `ingere_le` comptent comme non réécrits. `previous` est
// la taille de la version remplacée (voir indexedVersionSize).
func removeStaleYear(
	ctx context.Context, client *elasticsearch.Client, indexAlias string, year int, start time.Time, ingested int, previous int64,
) error {
	query := map[string]any{"bool": map[string]any{
		"filter": []any{yearFilter(year)},
		"should": []any{
			map[string]any{"range": map[string]any{"ingere_le": map[string]any{"lt": start.Format(time.RFC3339)}}},
			map[string]any{"bool": map[string]any{"must_not": []any{
				map[string]any{"exists": map[string]any{"field": "ingere_le"}},
			}}},
		},
		"minimum_should_match": 1,
	}}
	stale, err := esx.CountQuery(ctx, client, indexAlias, query)
	if err != nil || stale == 0 {
		return err
	}
	if float64(ingested) < minRepublishedShare*float64(previous) {
		slog.Warn("dvf_stale_removal_skipped", "annee", year, "stale", stale, "ingested", ingested, "previous", previous)
		return nil
	}
	deleted, err := esx.DeleteByQuery(ctx, client, indexAlias, query)
	if err == nil {
		slog.Info("dvf_stale_removed", "annee", year, "deleted", deleted)
	}
	return err
}

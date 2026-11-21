// Package esx complète core/es pour les besoins propres au domaine immobilier :
// recherches arbitraires (agrégations, `collapse`, point-in-time), comptages
// filtrés et métadonnées d'index.
package esx

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"strings"
	"time"

	"github.com/elastic/go-elasticsearch/v9"
	"github.com/elastic/go-elasticsearch/v9/esapi"

	"github.com/openhexa-fr/core/es"
)

func body(v any) (io.Reader, error) {
	payload, err := json.Marshal(v)
	if err != nil {
		return nil, err
	}
	return bytes.NewReader(payload), nil
}

func check(res *esapi.Response) error {
	if !res.IsError() {
		return nil
	}
	payload, _ := io.ReadAll(io.LimitReader(res.Body, 4096))
	return &es.APIError{Status: res.StatusCode, Body: strings.TrimSpace(string(payload))}
}

// Search exécute `request` sur `index` (vide : requête point-in-time, sans
// index) et décode la réponse dans `out`. Les nombres sont décodés en
// json.Number quand `out` contient des `any`.
func Search(ctx context.Context, client *elasticsearch.Client, index string, request map[string]any, out any) error {
	reader, err := body(request)
	if err != nil {
		return err
	}
	options := []func(*esapi.SearchRequest){client.Search.WithContext(ctx), client.Search.WithBody(reader)}
	if index != "" {
		options = append(options, client.Search.WithIndex(index))
	}
	res, err := client.Search(options...)
	if err != nil {
		return err
	}
	defer res.Body.Close()
	if err := check(res); err != nil {
		return err
	}
	decoder := json.NewDecoder(res.Body)
	decoder.UseNumber()
	if err := decoder.Decode(out); err != nil {
		return fmt.Errorf("esx: réponse de recherche illisible : %w", err)
	}
	return nil
}

// Hit est un résultat de recherche dont le `_source` est décodé en T.
type Hit[T any] struct {
	ID     string `json:"_id"`
	Source T      `json:"_source"`
	Sort   []any  `json:"sort"`
}

// Hits est l'enveloppe `hits` d'une réponse de recherche.
type Hits[T any] struct {
	Hits struct {
		Hits []Hit[T] `json:"hits"`
	} `json:"hits"`
}

// SearchHits exécute `request` et retourne les hits, `_source` décodé en T.
func SearchHits[T any](ctx context.Context, client *elasticsearch.Client, index string, request map[string]any) ([]Hit[T], error) {
	var response Hits[T]
	if err := Search(ctx, client, index, request, &response); err != nil {
		return nil, err
	}
	return response.Hits.Hits, nil
}

// CountQuery retourne le nombre de documents de `index` répondant à `query`.
func CountQuery(ctx context.Context, client *elasticsearch.Client, index string, query map[string]any) (int64, error) {
	reader, err := body(map[string]any{"query": query})
	if err != nil {
		return 0, err
	}
	res, err := client.Count(client.Count.WithContext(ctx), client.Count.WithIndex(index), client.Count.WithBody(reader))
	if err != nil {
		return 0, err
	}
	defer res.Body.Close()
	if err := check(res); err != nil {
		return 0, err
	}
	var response struct {
		Count int64 `json:"count"`
	}
	if err := json.NewDecoder(res.Body).Decode(&response); err != nil {
		return 0, err
	}
	return response.Count, nil
}

// OpenPointInTime ouvre un point-in-time sur `index`.
func OpenPointInTime(ctx context.Context, client *elasticsearch.Client, index, keepAlive string) (string, error) {
	duration, err := time.ParseDuration(keepAlive)
	if err != nil {
		return "", fmt.Errorf("esx: keep-alive %q illisible : %w", keepAlive, err)
	}
	res, err := client.OpenPointInTime([]string{index}, duration, client.OpenPointInTime.WithContext(ctx))
	if err != nil {
		return "", err
	}
	defer res.Body.Close()
	if err := check(res); err != nil {
		return "", err
	}
	var response struct {
		ID string `json:"id"`
	}
	if err := json.NewDecoder(res.Body).Decode(&response); err != nil {
		return "", err
	}
	return response.ID, nil
}

// ClosePointInTime ferme un point-in-time. Les erreurs sont ignorées : un PIT
// non fermé expire de lui-même à l'issue de son keep-alive.
func ClosePointInTime(ctx context.Context, client *elasticsearch.Client, id string) {
	reader, err := body(map[string]any{"id": id})
	if err != nil {
		return
	}
	res, err := client.ClosePointInTime(reader, client.ClosePointInTime.WithContext(ctx))
	if err == nil {
		res.Body.Close()
	}
}

// Meta lit la métadonnée `key` du mapping de `index` (alias accepté), ou nil
// si elle est absente. Le `_meta` du mapping garde un petit état d'ingestion
// sans document parasite dans l'index, et survit aux mises à jour de mapping
// qui ne le mentionnent pas.
func Meta(ctx context.Context, client *elasticsearch.Client, index, key string) (any, error) {
	meta, err := allMeta(ctx, client, index)
	if err != nil {
		return nil, err
	}
	return meta[key], nil
}

// SetMeta pose la métadonnée `key` du mapping de `index`, sans toucher aux
// autres (Elasticsearch remplace le `_meta` en entier à chaque mise à jour).
func SetMeta(ctx context.Context, client *elasticsearch.Client, index, key string, value any) error {
	meta, err := allMeta(ctx, client, index)
	if err != nil {
		return err
	}
	meta[key] = value
	reader, err := body(map[string]any{"_meta": meta})
	if err != nil {
		return err
	}
	res, err := client.Indices.PutMapping([]string{index}, reader, client.Indices.PutMapping.WithContext(ctx))
	if err != nil {
		return err
	}
	defer res.Body.Close()
	return check(res)
}

func allMeta(ctx context.Context, client *elasticsearch.Client, index string) (map[string]any, error) {
	res, err := client.Indices.GetMapping(client.Indices.GetMapping.WithContext(ctx), client.Indices.GetMapping.WithIndex(index))
	if err != nil {
		return nil, err
	}
	defer res.Body.Close()
	if err := check(res); err != nil {
		return nil, err
	}
	var response map[string]struct {
		Mappings struct {
			Meta map[string]any `json:"_meta"`
		} `json:"mappings"`
	}
	if err := json.NewDecoder(res.Body).Decode(&response); err != nil {
		return nil, err
	}
	meta := map[string]any{}
	for _, concrete := range response { // un alias résout vers un seul index d'écriture
		for k, v := range concrete.Mappings.Meta {
			meta[k] = v
		}
	}
	return meta, nil
}

// String rend une valeur JSON décodée (chaîne, json.Number) en chaîne ; ""
// pour nil.
func String(value any) string {
	switch v := value.(type) {
	case nil:
		return ""
	case string:
		return v
	case json.Number:
		return v.String()
	}
	return fmt.Sprint(value)
}

// Float rend une valeur JSON décodée en *float64 ; nil si absente ou non numérique.
func Float(value any) *float64 {
	switch v := value.(type) {
	case json.Number:
		if f, err := v.Float64(); err == nil {
			return &f
		}
	case float64:
		return &v
	}
	return nil
}

// DeleteByQuery supprime les documents de `index` répondant à `query` et
// retourne leur nombre.
func DeleteByQuery(ctx context.Context, client *elasticsearch.Client, index string, query map[string]any) (int64, error) {
	reader, err := body(map[string]any{"query": query})
	if err != nil {
		return 0, err
	}
	res, err := client.DeleteByQuery([]string{index}, reader,
		client.DeleteByQuery.WithContext(ctx), client.DeleteByQuery.WithConflicts("proceed"))
	if err != nil {
		return 0, err
	}
	defer res.Body.Close()
	if err := check(res); err != nil {
		return 0, err
	}
	var response struct {
		Deleted int64 `json:"deleted"`
	}
	if err := json.NewDecoder(res.Body).Decode(&response); err != nil {
		return 0, err
	}
	return response.Deleted, nil
}

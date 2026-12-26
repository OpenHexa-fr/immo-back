// Package polling fait tourner l'ingestion dans le serveur web
// (INGESTION_MODE=in_process) : une boucle par source.
package polling

import (
	"context"
	"log/slog"
	"sync"

	"github.com/elastic/go-elasticsearch/v9"

	"github.com/openhexa-fr/core/polling"

	"github.com/openhexa-fr/immo-back/internal/config"
	"github.com/openhexa-fr/immo-back/internal/dpe"
	"github.com/openhexa-fr/immo-back/internal/dvf"
)

func dvfSources(settings config.Settings) dvf.Sources {
	return dvf.Sources{IndexURL: settings.DVFIndexURL, DataURL: settings.DVFDataURL, ArchiveDir: settings.DVFArchiveDir}
}

// Start lance les boucles d'ingestion en tâche de fond ; le WaitGroup
// retourné se libère quand `ctx` est annulé et que les boucles ont rendu la main.
//
// Le cycle DVF enchaîne ingestion des millésimes modifiés, rapprochement avec
// les DPE et recalcul des zones (qui en dérivent). Le cycle DPE est incrémental
// une fois une moisson intégrale aboutie.
func Start(ctx context.Context, client *elasticsearch.Client, settings config.Settings) *sync.WaitGroup {
	dvfAlias, dpeAlias, zonesAlias := settings.Alias("dvf"), settings.Alias("dpe"), settings.Alias("dvf-zones")
	var wg sync.WaitGroup

	wg.Add(2)
	go func() {
		defer wg.Done()
		// L'intervalle repart de zéro à chaque démarrage : le premier passage n'est
		// sauté que si le dernier cycle est récent et complet, sans quoi un serveur
		// redémarré chaque semaine ne mettrait jamais DVF à jour.
		polling.Loop(ctx, "dvf", settings.DVFPollingInterval,
			func(ctx context.Context) bool {
				return dvf.CycleIsFresh(ctx, client, dvfAlias, zonesAlias, settings.DVFPollingInterval)
			},
			func(ctx context.Context) error {
				// Un millésime en échec est journalisé et retenté au prochain
				// cycle (sa version n'est pas mémorisée) ; la jointure et les
				// zones tournent quand même sur les données déjà indexées.
				if _, _, err := dvf.IngestYears(ctx, client, dvfAlias, dvfSources(settings), false); err != nil {
					slog.Error("dvf_ingestion_failed", "error", err.Error())
				}
				if _, _, err := dvf.JoindreDPE(ctx, client, dvfAlias, dpeAlias); err != nil {
					slog.Error("dvf_dpe_jointure_failed", "error", err.Error())
				}
				_, _, err := dvf.ComputeZones(ctx, client, dvfAlias, zonesAlias)
				return err
			})
	}()
	go func() {
		defer wg.Done()
		// Une moisson intégrale interrompue (redémarrage, incident réseau) est
		// relancée dès le démarrage, sans attendre l'intervalle.
		polling.Loop(ctx, "dpe", settings.DPEPollingInterval,
			func(ctx context.Context) bool { return dpe.MoissonComplete(ctx, client, dpeAlias) },
			func(ctx context.Context) error {
				_, _, err := dpe.Ingest(ctx, client, dpeAlias, settings.DPEDataURL, false)
				return err
			})
	}()
	return &wg
}

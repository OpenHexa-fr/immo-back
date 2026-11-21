package config

import (
	"testing"
	"time"
)

func clearEnv(t *testing.T) {
	t.Helper()
	t.Setenv("ES_URL", "http://localhost:9200")
	for _, key := range []string{
		"PORT", "INGESTION_MODE", "DVF_INDEX_URL", "DVF_DATA_URL", "DVF_ARCHIVE_DIR", "DPE_DATA_URL",
		"HTTP_CACHE_MAX_AGE_SECONDS", "HTTP_CACHE_STALE_WHILE_REVALIDATE_SECONDS",
		"DVF_POLLING_INTERVAL_SECONDS", "DPE_POLLING_INTERVAL_SECONDS", "ES_INDEX_PREFIX",
	} {
		t.Setenv(key, "")
	}
}

func TestLoadDefaults(t *testing.T) {
	clearEnv(t)

	settings, err := Load()

	if err != nil {
		t.Fatal(err)
	}
	if settings.Addr != ":8000" || settings.IngestionMode != IngestionInProcess ||
		settings.DVFPollingInterval != 7*24*time.Hour || settings.DPEPollingInterval != 24*time.Hour ||
		settings.HTTPCacheMaxAge != time.Hour || settings.HTTPCacheStaleWhileRevalidate != 24*time.Hour {
		t.Errorf("settings = %+v", settings)
	}
	if settings.Alias("dvf-zones") != "openhexa-dvf-zones" {
		t.Errorf("alias = %s", settings.Alias("dvf-zones"))
	}
}

func TestLoadReadsTheEnvironment(t *testing.T) {
	clearEnv(t)
	t.Setenv("ES_INDEX_PREFIX", "openhexa-immo")
	t.Setenv("PORT", "9000")
	t.Setenv("INGESTION_MODE", "job")
	t.Setenv("DVF_ARCHIVE_DIR", "/archives/dvf")

	settings, err := Load()

	if err != nil {
		t.Fatal(err)
	}
	if settings.Addr != ":9000" || settings.IngestionMode != IngestionJob || settings.DVFArchiveDir != "/archives/dvf" ||
		settings.DVFIndexURL != "https://files.data.gouv.fr/geo-dvf/latest/csv/" ||
		settings.Alias("dpe") != "openhexa-immo-dpe" {
		t.Errorf("settings = %+v", settings)
	}
}

func TestLoadRejectsInvalidValues(t *testing.T) {
	clearEnv(t)
	t.Setenv("INGESTION_MODE", "cron")
	if _, err := Load(); err == nil {
		t.Error("mode inconnu : erreur attendue")
	}

	t.Setenv("INGESTION_MODE", "")
	t.Setenv("DVF_POLLING_INTERVAL_SECONDS", "une semaine")
	if _, err := Load(); err == nil {
		t.Error("intervalle non numérique : erreur attendue")
	}
}

package dvf

import (
	"bytes"
	"compress/gzip"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/openhexa-fr/core/es"
)

func ptr[T any](v T) *T { return &v }

func baseRow() Row {
	return Row{
		IDMutation: "2024-1", DateMutation: "2024-01-15",
		NumeroDisposition: ptr("000001"), IDParcelle: ptr("13001000AB0042"), Lot1Numero: ptr("001"),
		ValeurFonciere: 250000, SurfaceReelleBati: ptr[int64](80), TypeLocal: ptr("Appartement"),
		NomCommune: ptr("Marseille"), CodePostal: ptr("13001"), CodeDepartement: ptr("13"),
		CodeCommune: ptr("13001"), Latitude: ptr(43.29), Longitude: ptr(5.37),
	}
}

func TestDocumentBuildsDeterministicID(t *testing.T) {
	row := baseRow()

	document := Document(row)

	if id, _ := document["_id"].(string); len(id) != 16 || id != Document(baseRow())["_id"] {
		t.Errorf("_id = %v", document["_id"])
	}
	if !reflect.DeepEqual(document["location"], map[string]any{"lat": 43.29, "lon": 5.37}) {
		t.Errorf("location = %v", document["location"])
	}
	if *document["code_section"].(*string) != "13001000AB" || document["doc_id"] != document["_id"] {
		t.Errorf("section=%v doc_id=%v", document["code_section"], document["doc_id"])
	}
	row.Occurrence = 1
	if Document(row)["_id"] == document["_id"] {
		t.Error("l'occurrence doit distinguer deux lignes identiques")
	}
}

func prixOf(t *testing.T, rows ...Row) ([]any, []es.Document) {
	t.Helper()
	var prix []any
	var documents []es.Document
	for document := range MutationDocuments(slices.Values(rows)) {
		documents = append(documents, document)
		if p, ok := document["prix_m2"].(*float64); ok && p != nil {
			prix = append(prix, *p)
		} else {
			prix = append(prix, nil)
		}
	}
	return prix, documents
}

func TestMutationPriceIsCarriedByOneBuiltRow(t *testing.T) {
	// Maison de 100 m² sur sa parcelle (deux natures de culture : deux lignes
	// pour le même local), plus une parcelle annexe de 500 m², vendues 300 000 €.
	maison := Row{IDMutation: "m1", ValeurFonciere: 300000, IDParcelle: ptr("A1"), CodeTypeLocal: ptr("1"),
		SurfaceReelleBati: ptr[int64](100), SurfaceTerrain: ptr[int64](400)}
	jardin := maison
	jardin.SurfaceTerrain = ptr[int64](200)
	annexe := Row{IDMutation: "m1", ValeurFonciere: 300000, IDParcelle: ptr("A2"), SurfaceTerrain: ptr[int64](500)}

	prix, _ := prixOf(t, annexe, maison, jardin)

	// 300 000 / 100 m², sur la ligne bâtie seulement : jamais 600 €/m² de « terrain ».
	if !reflect.DeepEqual(prix, []any{nil, 3000.0, nil}) {
		t.Errorf("prix par ligne : %v", prix)
	}
}

func TestBlockSaleDividesByTheTotalBuiltSurface(t *testing.T) {
	appartement := func(lot string) Row {
		return Row{IDMutation: "m1", ValeurFonciere: 1_000_000, IDParcelle: ptr("A1"), CodeTypeLocal: ptr("2"),
			Lot1Numero: ptr(lot), SurfaceReelleBati: ptr[int64](50)}
	}
	autre := Row{IDMutation: "m2", ValeurFonciere: 200000, IDParcelle: ptr("B1"), SurfaceReelleBati: ptr[int64](40)}

	prix, documents := prixOf(t, appartement("1"), appartement("2"), appartement("3"), appartement("4"), autre)

	// 4 appartements de 50 m² vendus en bloc : 1 000 000 / 200 m², pas 20 000 €/m² × 4.
	if !reflect.DeepEqual(prix, []any{5000.0, nil, nil, nil, 5000.0}) || len(documents) != 5 {
		t.Errorf("prix par ligne : %v", prix)
	}
}

func TestLandOnlyMutationUsesDistinctParcels(t *testing.T) {
	parcelle := Row{IDMutation: "m1", ValeurFonciere: 100000, IDParcelle: ptr("A1"), SurfaceTerrain: ptr[int64](1000)}
	culture := parcelle // même parcelle, autre nature de culture : surface déjà comptée

	if prix, _ := prixOf(t, parcelle, culture); !reflect.DeepEqual(prix, []any{100.0, nil}) {
		t.Errorf("prix : %v", prix)
	}
	if prix, _ := prixOf(t, Row{IDMutation: "m1", ValeurFonciere: 0, SurfaceTerrain: ptr[int64](10)}); prix[0] != nil {
		t.Errorf("valeur nulle : %v", prix)
	}
}

func TestDocumentWithoutParcelleOrLocation(t *testing.T) {
	row := baseRow()
	row.IDParcelle, row.Latitude = nil, nil

	document := Document(row)

	if document["location"] != nil || document["code_section"].(*string) != nil {
		t.Errorf("location=%v section=%v", document["location"], document["code_section"])
	}
}

func TestAdresse(t *testing.T) {
	tests := []struct {
		numero        *int64
		suffixe, voie *string
		want          *string
	}{
		{ptr[int64](28), nil, ptr("RUE DE LA POTERNE"), ptr("28 RUE DE LA POTERNE")},
		{ptr[int64](12), ptr("B"), ptr("RUE DE TUNIS"), ptr("12B RUE DE TUNIS")},
		{ptr[int64](12), nil, nil, nil},
		{nil, nil, ptr("LIEU DIT"), ptr("LIEU DIT")},
	}
	for _, tc := range tests {
		if got := Adresse(tc.numero, tc.suffixe, tc.voie); !reflect.DeepEqual(got, tc.want) {
			t.Errorf("Adresse = %v, attendu %v", deref(got), deref(tc.want))
		}
	}
}

func TestIdentifiantBAN(t *testing.T) {
	tests := []struct {
		name          string
		commune, voie *string
		numero        *int64
		suffixe       *string
		want          *string
	}{
		{"format ADEME", ptr("59350"), ptr("0550"), ptr[int64](28), nil, ptr("59350_0550_00028")},
		{"code voie alphanumérique", ptr("01158"), ptr("B078"), ptr[int64](4), nil, ptr("01158_B078_00004")},
		{"bis", ptr("59350"), ptr("0550"), ptr[int64](12), ptr("B"), ptr("59350_0550_00012_bis")},
		{"ter en minuscule", ptr("59350"), ptr("0550"), ptr[int64](12), ptr(" t "), ptr("59350_0550_00012_ter")},
		{"suffixe ambigu", ptr("59350"), ptr("0550"), ptr[int64](12), ptr("A"), nil},
		{"sans numéro", ptr("59350"), ptr("0550"), nil, nil, nil},
		{"sans voie", ptr("59350"), nil, ptr[int64](12), nil, nil},
	}
	for _, tc := range tests {
		if got := IdentifiantBAN(tc.commune, tc.voie, tc.numero, tc.suffixe); !reflect.DeepEqual(got, tc.want) {
			t.Errorf("%s : %v, attendu %v", tc.name, deref(got), deref(tc.want))
		}
	}
}

// En-tête et lignes au format réel de geo-dvf (colonnes inutiles comprises).
const csvHeader = "id_mutation,date_mutation,numero_disposition,nature_mutation,valeur_fonciere,adresse_numero," +
	"adresse_suffixe,adresse_nom_voie,adresse_code_voie,code_postal,code_commune,nom_commune,code_departement," +
	"ancien_code_commune,ancien_nom_commune,id_parcelle,ancien_id_parcelle,numero_volume,lot1_numero," +
	"lot1_surface_carrez,lot2_numero,lot2_surface_carrez,lot3_numero,lot3_surface_carrez,lot4_numero," +
	"lot4_surface_carrez,lot5_numero,lot5_surface_carrez,nombre_lots,code_type_local,type_local," +
	"surface_reelle_bati,nombre_pieces_principales,code_nature_culture,nature_culture," +
	"code_nature_culture_speciale,nature_culture_speciale,surface_terrain,longitude,latitude\n"

const csvMaison = "2025-1,2025-01-07,000001,Vente,468000,454,,RUE DE LA REPUBLIQUE,0090,01550,01158,Farges,01,,," +
	"011580000B0910,,,,,,,,,,,,,0,1,Maison,111,5,S,sols,,,133,5.907186,46.170782\n"

func parse(t *testing.T, raw []byte) []Row {
	t.Helper()
	var err error
	var rows []Row
	for row := range ParseRows(bytes.NewReader(raw), &err) {
		rows = append(rows, row)
	}
	if err != nil {
		t.Fatal(err)
	}
	return rows
}

func TestParseRowsReadsTheRealFormat(t *testing.T) {
	rows := parse(t, []byte(csvHeader+csvMaison))

	if len(rows) != 1 {
		t.Fatalf("%d lignes", len(rows))
	}
	row := rows[0]
	// Les codes gardent leurs zéros initiaux (département de l'Ain).
	if *row.CodePostal != "01550" || *row.CodeDepartement != "01" || *row.CodeCommune != "01158" ||
		*row.AdresseCodeVoie != "0090" || *row.NumeroDisposition != "000001" {
		t.Errorf("codes : %+v", row)
	}
	if row.ValeurFonciere != 468000 || *row.SurfaceReelleBati != 111 || *row.SurfaceTerrain != 133 ||
		*row.NombrePiecesPrincipales != 5 || *row.AdresseNumero != 454 || *row.Latitude != 46.170782 {
		t.Errorf("valeurs : %+v", row)
	}
	if row.Lot1Numero != nil || row.AdresseSuffixe != nil {
		t.Errorf("les champs vides doivent être nil : %+v", row)
	}
	if got := *Document(row)["identifiant_ban"].(*string); got != "01158_0090_00454" {
		t.Errorf("identifiant_ban = %s", got)
	}
}

func TestParseRowsDecompressesGzip(t *testing.T) {
	var compressed bytes.Buffer
	writer := gzip.NewWriter(&compressed)
	_, _ = writer.Write([]byte(csvHeader + csvMaison))
	_ = writer.Close()

	if rows := parse(t, compressed.Bytes()); len(rows) != 1 {
		t.Errorf("%d lignes", len(rows))
	}
}

func TestParseRowsDropsRowsWithoutValeurFonciere(t *testing.T) {
	sansValeur := strings.Replace(csvMaison, "Vente,468000,", "Vente,,", 1)
	sansValeur = strings.Replace(sansValeur, "2025-1,", "2025-0,", 1)

	rows := parse(t, []byte(csvHeader+sansValeur+csvMaison))

	if len(rows) != 1 || rows[0].IDMutation != "2025-1" {
		t.Errorf("rows = %+v", rows)
	}
}

func TestParseRowsDisambiguatesIdenticalRows(t *testing.T) {
	rows := parse(t, []byte(csvHeader+csvMaison+csvMaison+csvMaison))

	ids := map[any]bool{}
	for _, row := range rows {
		ids[Document(row)["_id"]] = true
	}
	if len(ids) != 3 {
		t.Errorf("%d _id distincts pour 3 lignes identiques", len(ids))
	}
}

func TestParseRowsRequiresKnownColumns(t *testing.T) {
	var err error
	for range ParseRows(strings.NewReader("id_mutation,valeur_fonciere\n1,2\n"), &err) {
		t.Error("aucune ligne attendue")
	}
	if err == nil || !strings.Contains(err.Error(), "absente") {
		t.Errorf("erreur attendue sur colonne manquante, reçu %v", err)
	}
}

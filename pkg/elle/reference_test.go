package elle

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
)

type refCase struct {
	File               string        `json:"file"`
	Models             []Model       `json:"models"`
	ExpectedValid      bool          `json:"expected_valid"`
	ExpectedAnomalies  []AnomalyKind `json:"expected_anomalies"`
	ForbiddenAnomalies []AnomalyKind `json:"forbidden_anomalies"`
	ExpectedNotModels  []Model       `json:"expected_not_models"`
}

func TestElleReferenceFixtures(t *testing.T) {
	raw, err := os.ReadFile(filepath.Join("testdata", "elle_ref", "manifest.json"))
	if err != nil {
		t.Fatal(err)
	}
	var cases []refCase
	if err := json.Unmarshal(raw, &cases); err != nil {
		t.Fatal(err)
	}
	if len(cases) < 30 {
		t.Fatalf("need 30+ fixtures, got %d", len(cases))
	}
	for _, tc := range cases {
		t.Run(tc.File, func(t *testing.T) {
			f, err := os.Open(filepath.Join("testdata", "elle_ref", tc.File))
			if err != nil {
				t.Fatal(err)
			}
			defer f.Close()
			h, err := ParseJSONHistory(f)
			if err != nil {
				t.Fatal(err)
			}
			opts := Options{}
			if len(tc.Models) > 0 {
				opts.ConsistencyModels = tc.Models
			}
			res := Check(h, opts)
			if res.Valid != tc.ExpectedValid {
				t.Fatalf("valid=%v want %v\n%s", res.Valid, tc.ExpectedValid, Explain(res))
			}
			if res.Unknown {
				t.Fatalf("unknown: %s", res.UnknownReason)
			}
			for _, k := range tc.ExpectedAnomalies {
				if len(res.Anomalies[k]) == 0 {
					t.Fatalf("missing anomaly %s\n%s", k, Explain(res))
				}
			}
			for _, k := range tc.ForbiddenAnomalies {
				if len(res.Anomalies[k]) > 0 {
					t.Fatalf("forbidden anomaly %s\n%s", k, Explain(res))
				}
			}
			if len(tc.ExpectedNotModels) > 0 {
				got := map[Model]bool{}
				for _, m := range res.NotModels {
					got[m] = true
				}
				for _, m := range tc.ExpectedNotModels {
					if !got[m] {
						t.Fatalf("missing not-model %s; got %v\n%s", m, res.NotModels, Explain(res))
					}
				}
			}
		})
	}
}

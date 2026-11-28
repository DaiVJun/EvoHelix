package inference

import (
	"os"
	"strings"
	"testing"
)

func TestQuotaBurstHeadroomAndSteadyRefill(t *testing.T) {
	source, err := os.ReadFile("quota.go")
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{
		"local req_cap = rpm",
		"if rpm > 60 then req_cap = math.max(1.0, rpm - (rpm / 60.0)) end",
		"local tok_cap = tpm",
		"if tpm > 60 then tok_cap = math.max(cost, tpm - (tpm / 60.0)) end",
		"local req_tokens = req_cap",
		"local tok_tokens = tok_cap",
		"math.min(req_cap, tonumber(row[2]) + elapsed * (rpm / 60.0))",
		"math.min(tok_cap, tonumber(row[3]) + elapsed * (tpm / 60.0))",
	} {
		if !strings.Contains(string(source), want) {
			t.Errorf("quota script missing %q", want)
		}
	}
}

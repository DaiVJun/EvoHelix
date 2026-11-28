package evolution

import (
	"context"
	"fmt"
	"slices"
	"strings"

	"github.com/Tsubaki-01/EvoHelix/internal/configcenter"
	"github.com/Tsubaki-01/EvoHelix/internal/model"
)

// Example is a redacted, corrected badcase pair used to synthesize a candidate config.
type Example struct {
	Input  string
	Answer string
	Trace  string
}

// Proposal carries a generated candidate configuration and its provenance trace IDs.
type Proposal struct {
	Config  configcenter.Config
	Sources []string
}

// EvolutionStrategy decouples candidate prompt/memory generation from the
// downstream offline regression gate and canary rollout control plane.
type EvolutionStrategy interface {
	Generate(ctx context.Context, base configcenter.Config, examples []Example) (Proposal, error)
}

// FewShotStrategy appends redacted badcase corrections as few-shot demonstrations.
type FewShotStrategy struct{}

func (FewShotStrategy) Generate(_ context.Context, base configcenter.Config, examples []Example) (Proposal, error) {
	cfg := base
	cfg.System = maskPII(cfg.System)
	cfg.FewShot = slices.Clone(base.FewShot)
	for i := range cfg.FewShot {
		cfg.FewShot[i].Content = maskPII(cfg.FewShot[i].Content)
	}
	sources := make([]string, 0, len(examples))
	for _, ex := range examples {
		cfg.FewShot = append(cfg.FewShot,
			model.Message{Role: "user", Content: maskPII(ex.Input)},
			model.Message{Role: "assistant", Content: maskPII(ex.Answer)},
		)
		sources = append(sources, ex.Trace)
	}
	return Proposal{Config: cfg, Sources: sources}, nil
}

// LLMPromptDiffStrategy uses a single LLM call to synthesize an improved system prompt
// from aggregated redacted badcases while preserving the base model and existing examples.
type LLMPromptDiffStrategy struct {
	Client model.Client
	Model  string
}

func (s LLMPromptDiffStrategy) Generate(ctx context.Context, base configcenter.Config, examples []Example) (Proposal, error) {
	var summary strings.Builder
	summary.WriteString("Current system prompt:\n")
	summary.WriteString(maskPII(base.System))
	summary.WriteString("\n\nRedacted failure corrections:\n")

	sources := make([]string, 0, len(examples))
	for i, ex := range examples {
		fmt.Fprintf(&summary, "%d. Input: %s\n   Expected: %s\n", i+1, maskPII(ex.Input), maskPII(ex.Answer))
		sources = append(sources, ex.Trace)
	}

	targetModel := s.Model
	if targetModel == "" {
		targetModel = base.Model
	}
	comp, err := s.Client.Complete(ctx, model.Request{
		Model: targetModel,
		Messages: []model.Message{
			{Role: "system", Content: "EVOHELIX_EVOLVE: Revise the system prompt concisely to fix the listed failures. Return only the revised system prompt."},
			{Role: "user", Content: summary.String()},
		},
	})
	if err != nil {
		return Proposal{}, fmt.Errorf("llm prompt evolution: %w", err)
	}

	cfg := base
	cfg.FewShot = slices.Clone(base.FewShot)
	cfg.System = maskPII(strings.TrimSpace(comp.Content))
	return Proposal{Config: cfg, Sources: sources}, nil
}

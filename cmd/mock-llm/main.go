// mock-llm provides a controllable OpenAI-compatible LLM server with dual RPM/TPM token buckets.
package main

import (
	"log"

	"github.com/Tsubaki-01/EvoHelix/internal/model"
	"github.com/Tsubaki-01/EvoHelix/internal/platform"
)

func main() {
	reg, err := model.LoadRegistryFromEnv()
	if err != nil {
		log.Fatal(err)
	}
	mock := model.NewMock(reg.Limits())
	mock.LogMessages = platform.EnvBool("MOCK_LOG_MESSAGES", false)
	if err := platform.Serve(platform.Env("MOCK_ADDR", ":8080"), mock.Handler()); err != nil {
		log.Fatal(err)
	}
}

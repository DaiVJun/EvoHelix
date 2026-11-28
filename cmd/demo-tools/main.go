package main

import (
	"github.com/Tsubaki-01/EvoHelix/internal/gateway"
	"github.com/Tsubaki-01/EvoHelix/internal/platform"
	"log"
)

func main() { log.Fatal(platform.Serve(platform.Env("LISTEN_ADDR", ":8083"), gateway.ToolsHandler())) }

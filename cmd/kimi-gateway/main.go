package main

import (
	"context"
	"fmt"
	"os"

	"github.com/simiooo/kimimi-gateway/internal/config"
	"github.com/simiooo/kimimi-gateway/internal/version"
)

func main() {
	if len(os.Args) < 2 {
		usage()
		os.Exit(2)
	}
	sub := os.Args[1]
	_ = os.Args[2:]
	switch sub {
	case "serve":
		cfg, err := config.Load("")
		if err != nil {
			fmt.Fprintln(os.Stderr, "load config:", err)
			os.Exit(1)
		}
		_ = ctxBackground()
		fmt.Fprintf(os.Stdout, "kimi-gateway %s serve starting on %s (driver=%s)\n", version.Version, cfg.Server.ListenAddr, cfg.Database.Driver)
	case "version", "--version":
		fmt.Println(version.Version)
	case "create-admin", "pair", "hook-relay":
		fmt.Fprintf(os.Stderr, "subcommand %q pending implementation in module workstream\n", sub)
		os.Exit(1)
	default:
		usage()
		os.Exit(2)
	}
}

func usage() {
	fmt.Fprintln(os.Stderr, "usage: kimi-gateway <serve|create-admin|pair|hook-relay|version> [flags]")
}

func ctxBackground() context.Context { return context.Background() }

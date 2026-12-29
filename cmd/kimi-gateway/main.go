package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"syscall"

	"github.com/simiooo/kimimi-gateway/internal/autorecover"
	"github.com/simiooo/kimimi-gateway/internal/config"
	"github.com/simiooo/kimimi-gateway/internal/httpapi"
	"github.com/simiooo/kimimi-gateway/internal/version"
)

func main() {
	if len(os.Args) < 2 {
		usage()
		os.Exit(2)
	}
	sub := os.Args[1]
	args := os.Args[2:]
	switch sub {
	case "serve":
		fs := flag.NewFlagSet("serve", flag.ContinueOnError)
		cfgPath := fs.String("config", os.Getenv("KIMI_GATEWAY_CONFIG"), "path to config yaml")
		if err := fs.Parse(args); err != nil {
			os.Exit(2)
		}
		cfg, err := config.Load(*cfgPath)
		if err != nil {
			fmt.Fprintln(os.Stderr, "load config:", err)
			os.Exit(1)
		}
		ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
		defer stop()
		if err := runServe(ctx, cfg); err != nil {
			fmt.Fprintln(os.Stderr, "serve error:", err)
			os.Exit(1)
		}
	case "version", "--version":
		fmt.Println(version.Version)
	case "hook-relay":
		os.Exit(autorecover.RunHookRelayCLI(args, os.Stdin, os.Stdout, os.Stderr))
	case "create-admin":
		os.Exit(runCreateAdminCLI(context.Background(), args, os.Stdin, os.Stdout, os.Stderr))
	case "pair":
		os.Exit(runPairCLI(context.Background(), args, os.Stdout, os.Stderr))
	default:
		usage()
		os.Exit(2)
	}
}

func usage() {
	fmt.Fprintln(os.Stderr, "usage: kimimi-gateway <serve|create-admin|pair|hook-relay|version> [flags]")
}

func runServe(ctx context.Context, cfg config.Config) error {
	app, err := httpapi.NewApp(ctx, cfg)
	if err != nil {
		return err
	}
	return app.ListenAndServe(ctx)
}

package main

import (
	"context"
	"flag"
	"fmt"
	"io"
	"log"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"github.com/simiooo/kimimi-gateway/internal/autorecover"
	"github.com/simiooo/kimimi-gateway/internal/config"
	"github.com/simiooo/kimimi-gateway/internal/httpapi"
	"github.com/simiooo/kimimi-gateway/internal/selfupdate"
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
		t := textFor(resolveCLILang(preScanLangArg(args)))
		fs := flag.NewFlagSet("serve", flag.ContinueOnError)
		cfgPath := fs.String("config", os.Getenv("KIMI_GATEWAY_CONFIG"), t.flagConfigDesc)
		langFlag := fs.String("lang", "", t.flagLangDesc)
		if err := fs.Parse(args); err != nil {
			os.Exit(2)
		}
		log.SetOutput(os.Stderr)
		slog.SetDefault(slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelInfo})))
		cfg, err := config.Load(*cfgPath)
		if err != nil {
			fmt.Fprintln(os.Stderr, t.loadConfigPrefix, err)
			os.Exit(1)
		}
		ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
		defer stop()
		if err := runServe(ctx, cfg, *cfgPath, os.Stdout, resolveCLILang(*langFlag)); err != nil {
			fmt.Fprintln(os.Stderr, t.serveErrPrefix, err)
			os.Exit(1)
		}
	case "supervise":
		t := textFor(resolveCLILang(preScanLangArg(args)))
		fs := flag.NewFlagSet("supervise", flag.ContinueOnError)
		cfgPath := fs.String("config", os.Getenv("KIMI_GATEWAY_CONFIG"), t.flagConfigDesc)
		if err := fs.Parse(args); err != nil {
			os.Exit(2)
		}
		ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
		defer stop()
		if err := selfupdate.RunSupervisor(ctx, selfupdate.SupervisorConfig{
			ConfigPath: *cfgPath,
			ExtraArgs:  fs.Args(),
		}); err != nil {
			fmt.Fprintln(os.Stderr, t.serveErrPrefix, err)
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
	fmt.Fprintln(os.Stderr, textFor(resolveCLILang("")).usageLine)
}

func runServe(ctx context.Context, cfg config.Config, configPath string, stdout io.Writer, langOpt ...cliLang) error {
	lang := pickCLILang(langOpt)
	app, err := httpapi.NewApp(ctx, cfg, httpapi.WithOnListening(func(summary httpapi.StartupSummary) {
		writeStartupCard(stdout, summary, configPath, lang)
	}))
	if err != nil {
		return err
	}
	return app.ListenAndServe(ctx)
}

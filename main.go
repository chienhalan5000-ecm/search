// Command search is the search service. `search api` answers HTTP, `search worker` consumes Kafka events: one image, two
// processes that scale and fail on their own.
package main

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	platform "github.com/chienhalan5000-ecm/go-platform"

	"github.com/chienhalan5000-ecm/search/internal/inbox"
	"github.com/chienhalan5000-ecm/search/internal/ping"
)

// The topics of the services this one listens to, and what it does with their events. Other types are skipped.
var topics = []string{"pricing.events"}

func handlers(cfg *platform.Config) map[string]inbox.Handler {
	all := map[string]inbox.Handler{
		// Real events go here.
	}
	if cfg.Env == "dev" {
		all["pricing.dev.pinged"] = ping.Pinged
	}
	return all
}

func routes(mux *http.ServeMux, cfg *platform.Config, service *ping.Service) {
	// Real routes go here.
	if cfg.Env == "dev" {
		platform.Handle(mux, "GET /dev/ping/{id}", service.Get)
	}
}

func main() {
	command := ""
	if len(os.Args) == 2 {
		command = os.Args[1]
	}
	var err error
	switch command {
	case "api", "worker":
		err = run(command)
	case "healthcheck":
		err = healthcheck()
	default:
		err = errors.New("usage: search api | worker | healthcheck")
	}
	if err != nil {
		slog.New(slog.NewJSONHandler(os.Stdout, nil)).Error("search stopped", "command", command, "error", err.Error())
		os.Exit(1)
	}
}

func run(command string) error {
	cfg, err := platform.LoadConfig(command == "worker")
	if err != nil {
		return err
	}
	stop, cancel := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
	defer cancel()
	// Docker sends SIGKILL after 10 seconds. The limits of everything below add up to 8.5 seconds: the running events 6,
	// Kafka 1.5 (HTTP has 7 at the same time), the database 0.5, telemetry 0.5. This is for what nobody thought of.
	context.AfterFunc(stop, func() {
		time.AfterFunc(9*time.Second, func() {
			slog.Error("shutdown took too long")
			os.Exit(1)
		})
	})

	flush, err := platform.StartTelemetry(cfg)
	if err != nil {
		return err
	}
	defer flush()
	db, closeDB, err := platform.OpenDatabase(cfg)
	if err != nil {
		return err
	}
	defer closeDB()

	mux := http.NewServeMux()
	ready := db.Ping
	var consumer *inbox.Consumer
	if command == "worker" {
		consumer, err = inbox.NewConsumer(cfg.Kafka, db, "search.worker", topics, "search.dlq", handlers(cfg))
		if err != nil {
			return err
		}
		ready = func(ctx context.Context) error { return errors.Join(db.Ping(ctx), consumer.Ready()) }
	} else {
		routes(mux, cfg, &ping.Service{DB: db})
	}
	platform.HandleHealth(mux, ready)
	closeServer, err := platform.Serve(cfg.HTTPAddr, mux)
	if err != nil {
		return err
	}
	slog.Info("started", "command", command, "env", cfg.Env)

	var running sync.WaitGroup
	if consumer != nil {
		running.Go(func() { consumer.Run(stop) })
	}
	<-stop.Done()
	slog.Info("stopping")
	closeServer()
	running.Wait()
	return nil
}

// healthcheck is for the container: the image has no shell and no curl.
func healthcheck() error {
	_, port, err := net.SplitHostPort(cmp.Or(os.Getenv("HTTP_ADDR"), platform.DefaultHTTPAddr))
	if err != nil {
		return err
	}
	client := http.Client{Timeout: 2 * time.Second}
	resp, err := client.Get("http://" + net.JoinHostPort("127.0.0.1", port) + "/healthz")
	if err != nil {
		return err
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("healthz answered %s", resp.Status)
	}
	return nil
}

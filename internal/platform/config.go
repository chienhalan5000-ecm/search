// Package platform is the part that every Go service of ECM shares: settings, telemetry, HTTP and the Kafka consumer.
// It knows nothing about search. Other services copy this folder unchanged.
//
// The consumer needs the table processed_event in the database of the service, with the right to insert for the app role.
// Copy it from the first migration in db/migrations.
package platform

import (
	"cmp"
	"errors"
	"fmt"
	"net"
	"net/url"
	"os"
	"strings"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

const DefaultHTTPAddr = ":8080"

type Config struct {
	Env      string // dev or production
	Service  string
	HTTPAddr string
	Database *pgxpool.Config
	Kafka    KafkaConfig // empty for a process that does not use Kafka
}

type KafkaConfig struct {
	Brokers            []string
	Username, Password string
}

// LoadConfig reads the environment and reports everything that is wrong at once. No message contains a value from a
// secret file.
func LoadConfig(kafka bool) (*Config, error) {
	var problems []error
	wrong := func(name, format string, args ...any) {
		problems = append(problems, fmt.Errorf(name+": "+format, args...))
	}
	required := func(name string) string {
		value := os.Getenv(name)
		if value == "" {
			wrong(name, "is required")
		}
		return value
	}
	secret := func(name string) string {
		path := required(name)
		if path == "" {
			return ""
		}
		content, err := os.ReadFile(path)
		if err != nil {
			wrong(name, "%w", err)
			return ""
		}
		value := strings.TrimSpace(string(content))
		if value == "" {
			wrong(name, "%s is empty", path)
		}
		return value
	}

	cfg := &Config{
		Env:      required("APP_ENV"),
		Service:  required("OTEL_SERVICE_NAME"),
		HTTPAddr: cmp.Or(os.Getenv("HTTP_ADDR"), DefaultHTTPAddr),
	}
	if cfg.Env != "" && cfg.Env != "dev" && cfg.Env != "production" {
		wrong("APP_ENV", "must be dev or production, not %q", cfg.Env)
	}
	// The OpenTelemetry SDK reads this one itself and would silently fall back to localhost.
	if endpoint := required("OTEL_EXPORTER_OTLP_ENDPOINT"); endpoint != "" {
		if u, err := url.Parse(endpoint); err != nil || u.Host == "" || u.Scheme != "http" && u.Scheme != "https" {
			wrong("OTEL_EXPORTER_OTLP_ENDPOINT", "must look like http://otel-collector:4318")
		}
	}
	if dsn := secret("DATABASE_URL_FILE"); dsn != "" {
		db, err := pgxpool.ParseConfig(dsn)
		if err != nil {
			wrong("DATABASE_URL_FILE", "does not contain a valid PostgreSQL URL") // err could quote the password
		} else {
			db.MaxConns = 5 // the platform allows a service 15 connections: API, worker and a spare set
			db.ConnConfig.ConnectTimeout = 3 * time.Second
			db.ConnConfig.RuntimeParams["application_name"] = cfg.Service
			cfg.Database = db
		}
	}
	if kafka {
		cfg.Kafka = KafkaConfig{
			Brokers:  strings.Split(required("KAFKA_BROKERS"), ","),
			Username: required("KAFKA_USERNAME"),
			Password: secret("KAFKA_PASSWORD_FILE"),
		}
		for _, broker := range cfg.Kafka.Brokers {
			if _, _, err := net.SplitHostPort(broker); broker != "" && err != nil {
				wrong("KAFKA_BROKERS", "%q is not host:port", broker)
			}
		}
	}
	return cfg, errors.Join(problems...)
}

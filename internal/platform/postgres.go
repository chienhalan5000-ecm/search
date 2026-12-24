package platform

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

const closeTimeout = 500 * time.Millisecond

// OpenDatabase does not connect: a service must start while its database is away, and report it in /readyz.
func OpenDatabase(cfg *Config) (db *pgxpool.Pool, closeDB func(), err error) {
	db, err = pgxpool.NewWithConfig(context.Background(), cfg.Database)
	return db, func() {
		done := make(chan struct{})
		go func() {
			defer close(done)
			db.Close()
		}()
		select {
		case <-done:
		case <-time.After(closeTimeout): // Close can wait 15 seconds for a server that does not answer
		}
	}, err
}

// ErrorText is what logs and dead letters may say about err. Values never go there. PostgreSQL quotes them in errors of
// class 22, a RAISE in a trigger (P0) can, and pgx does when a value does not fit the type on the other side.
func ErrorText(err error) string {
	var pg *pgconn.PgError
	var scan pgx.ScanArgError
	switch text := err.Error(); {
	case errors.As(err, &pg):
		if strings.HasPrefix(pg.Code, "22") || strings.HasPrefix(pg.Code, "P0") {
			return fmt.Sprintf("PostgreSQL refused a value (SQLSTATE %s)", pg.Code)
		}
		return pg.Error()
	case errors.As(err, &scan):
		return fmt.Sprintf("column %d (%s) does not fit its Go variable", scan.ColumnIndex, scan.FieldName)
	case strings.Contains(text, "unable to encode"), strings.Contains(text, "failed to encode"): // pgx has no type for it
		return "pgx cannot encode a value for its PostgreSQL type"
	default:
		return text
	}
}

// isUnavailable is true when a store did not answer, so that trying again later makes sense.
func isUnavailable(err error) bool {
	var connect *pgconn.ConnectError
	var network net.Error
	return errors.Is(err, ErrUnavailable) || errors.As(err, &connect) || errors.As(err, &network) ||
		errors.Is(err, io.ErrUnexpectedEOF) || errors.Is(err, context.DeadlineExceeded)
}

// blamesData tells errors that the data causes from every other error of PostgreSQL. A missing table or right is not the
// fault of the data.
func blamesData(pg *pgconn.PgError) bool {
	switch pg.Code[:min(2, len(pg.Code))] {
	case "21", // the same row twice in one upsert
		"22", // a value that does not fit
		"23", // a violated constraint
		"44", // a row that a view refuses
		"54", // too long for an index or a tsvector
		"P0": // RAISE in a trigger or function
		return true
	}
	return false
}

package platform

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"strings"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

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
		case <-time.After(time.Second): // Close can wait 15 seconds for a server that does not answer
		}
	}, err
}

// ErrorText is what logs and dead letters may say about err. PostgreSQL quotes the refused value in errors of class 22,
// and values never go to a log.
func ErrorText(err error) string {
	var pg *pgconn.PgError
	if !errors.As(err, &pg) {
		return err.Error()
	}
	if strings.HasPrefix(pg.Code, "22") {
		return fmt.Sprintf("PostgreSQL refused a value (SQLSTATE %s)", pg.Code)
	}
	return pg.Error()
}

// isUnavailable is true when the database did not answer, so that trying again later makes sense.
func isUnavailable(err error) bool {
	var connect *pgconn.ConnectError
	var network net.Error
	return errors.As(err, &connect) || errors.As(err, &network) || errors.Is(err, io.ErrUnexpectedEOF) ||
		errors.Is(err, context.DeadlineExceeded)
}

// blamesData tells errors that the data causes from every other error of PostgreSQL: class 22 is a value that does not
// fit, class 23 a violated constraint. A missing table or right is not the fault of the data.
func blamesData(pg *pgconn.PgError) bool {
	return strings.HasPrefix(pg.Code, "22") || strings.HasPrefix(pg.Code, "23")
}

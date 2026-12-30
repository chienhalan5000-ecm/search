// Package ping is the sample trace of the skeleton. It shows the shape of a feature: an HTTP handler, an event handler
// and their SQL in one package. ECM-9 removes it.
package ping

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"uuid"

	platform "github.com/chienhalan5000-ecm/go-platform"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/chienhalan5000-ecm/search/internal/inbox"
)

type ping struct {
	ID      uuid.UUID `json:"id"`
	Version int64     `json:"version"`
}

// Pinged handles pricing.dev.pinged.
func Pinged(ctx context.Context, tx pgx.Tx, e inbox.Event) (applied bool, err error) {
	var p ping
	if err := e.Decode(&p); err != nil {
		return false, err
	}
	if p.ID == uuid.Nil() || p.Version < 1 {
		return false, fmt.Errorf("%w: payload: id and version are required", inbox.ErrUnreadable)
	}
	// The condition makes the order of arrival irrelevant: an older version never replaces a newer one.
	tag, err := tx.Exec(ctx, `INSERT INTO dev_ping AS d (id, version) VALUES ($1, $2)
		ON CONFLICT (id) DO UPDATE SET version = EXCLUDED.version WHERE d.version < EXCLUDED.version`, p.ID, p.Version)
	return tag.RowsAffected() == 1, err
}

type Service struct{ DB *pgxpool.Pool }

func (s *Service) Get(w http.ResponseWriter, r *http.Request) error {
	if _, err := platform.Query(r); err != nil {
		return err
	}
	id, err := uuid.Parse(r.PathValue("id"))
	if err != nil {
		return platform.Problem{Status: http.StatusUnprocessableEntity, Detail: "The id is not a UUID."}
	}
	p := ping{ID: id}
	err = s.DB.QueryRow(r.Context(), "SELECT version FROM dev_ping WHERE id = $1", id).Scan(&p.Version)
	if errors.Is(err, pgx.ErrNoRows) {
		return platform.Problem{Status: http.StatusNotFound, Detail: "There is no ping with this id."}
	}
	if err != nil {
		return err
	}
	return platform.WriteJSON(w, http.StatusOK, p)
}

package server

import (
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/pkg/errors"

	"github.com/armadaproject/armada/internal/server/configuration"
)

// openQueryApiPool returns the connection pool the Query API reads through, and a function that closes it.
//
// Without connection settings for the Query API this is shared, the pool the server uses for queues, retry policies and
// job deduplication, and closing it is left to the caller, which owns it. With them it is a pool of its own, so that
// queries that are slow cannot use up the connections the others need, which closing it is then up to.
//
// A pool that was asked for and cannot be opened is an error, not a reason to fall back to the shared one: that would
// start the server without the protection that the setting was made for, which an operator would not know.
func openQueryApiPool(
	config configuration.QueryApiConfig,
	shared *pgxpool.Pool,
	open func(configuration.PostgresConfig) (*pgxpool.Pool, error),
) (pool *pgxpool.Pool, closePool func(), err error) {
	if len(config.Postgres.Connection) == 0 {
		return shared, func() {}, nil
	}
	pool, err = open(config.Postgres)
	if err != nil {
		return nil, nil, errors.WithMessage(err, "error creating the postgres pool of the query api")
	}
	return pool, pool.Close, nil
}

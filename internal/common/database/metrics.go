package database

import (
	"github.com/IBM/pgxpoolprometheus"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/pkg/errors"
	"github.com/prometheus/client_golang/prometheus"
)

// MainDatabase is the database label value for the pool a service opens on its own database.
const MainDatabase = "main"

// RegisterPoolMetrics registers a collector that exports the pool's connection statistics (the pgxpool_*
// metrics: acquired, idle and total connections, acquire count and duration, and so on) with registerer.
// Every sample carries a "database" label set to databaseName, so all services export the same label set.
// A process with more than one pool must give each a different name, otherwise registration fails.
func RegisterPoolMetrics(registerer prometheus.Registerer, pool *pgxpool.Pool, databaseName string) error {
	collector := pgxpoolprometheus.NewCollector(pool, map[string]string{"database": databaseName})
	if err := registerer.Register(collector); err != nil {
		return errors.WithMessage(err, "error registering postgres pool metrics")
	}
	return nil
}

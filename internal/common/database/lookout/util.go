package lookout

import (
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/armadaproject/armada/internal/common/armadacontext"
	"github.com/armadaproject/armada/internal/common/database"
	lookoutschema "github.com/armadaproject/armada/internal/lookout/schema"
	lookouthcschema "github.com/armadaproject/armada/internal/lookouthc/schema"
)

// WithUnpartitionedLookoutDb runs action on a fresh clone of the migrated
// Lookout schema.
func WithUnpartitionedLookoutDb(action func(*pgxpool.Pool) error) error {
	migrations, err := lookoutschema.LookoutMigrations()
	if err != nil {
		return err
	}
	return database.WithTestDb(migrations, action)
}

// WithLookoutDb runs action on separate ordinary and hot/cold Lookout databases.
func WithLookoutDb(action func(*pgxpool.Pool) error) error {
	if err := WithUnpartitionedLookoutDb(action); err != nil {
		return err
	}
	return withHotColdLookoutDb(action)
}

// WithLookoutDbs makes both isolated schemas available to one test fixture.
func WithLookoutDbs(action func(ordinary, hotCold *pgxpool.Pool) error) error {
	return WithUnpartitionedLookoutDb(func(ordinary *pgxpool.Pool) error {
		return withHotColdLookoutDb(func(hotCold *pgxpool.Pool) error {
			return action(ordinary, hotCold)
		})
	})
}

func withHotColdLookoutDb(action func(*pgxpool.Pool) error) error {
	migrations, err := lookoutschema.LookoutMigrations()
	if err != nil {
		return err
	}
	return database.WithPreparedTestDb(migrations, "lookout-hot-cold", func(db *pgxpool.Pool) error {
		return lookouthcschema.ApplyPartitioner(armadacontext.Background(), db)
	}, action)
}

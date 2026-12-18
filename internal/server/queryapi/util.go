package queryapi

import (
	"time"

	"github.com/gogo/protobuf/types"
	"github.com/jackc/pgx/v5/pgtype"

	protoutil "github.com/armadaproject/armada/internal/common/proto"
	"github.com/armadaproject/armada/internal/lookout/model"
)

func NilStringToString(s *string) string {
	if s == nil {
		return ""
	}
	return *s
}

func DbTimeToTimestamp(t pgtype.Timestamp) *types.Timestamp {
	if !t.Valid {
		return nil
	}
	return protoutil.ToTimestamp(t.Time.UTC())
}

// TimeToTimestamp is the time of the API for a time that may not be set: nil, or the zero time, which is what a column
// that has no time is read as, is no time at all and not the year 1. It is DbTimeToTimestamp, for a time that is not in
// a column, so the two cannot disagree about what a time is in the API.
func TimeToTimestamp(t *time.Time) *types.Timestamp {
	if t == nil || t.IsZero() {
		return nil
	}
	return DbTimeToTimestamp(pgtype.Timestamp{Time: *t, Valid: true})
}

// PostgreSQLTimeToTimestamp is TimeToTimestamp for the time of a run as Lookout reads it.
func PostgreSQLTimeToTimestamp(t *model.PostgreSQLTime) *types.Timestamp {
	if t == nil {
		return nil
	}
	return TimeToTimestamp(&t.Time)
}

// int32Value is a number that may not be set, which is not the same as 0, such as the exit code of a run.
func int32Value(v *int32) *types.Int32Value {
	if v == nil {
		return nil
	}
	return &types.Int32Value{Value: *v}
}

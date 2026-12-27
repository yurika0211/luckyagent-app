//go:build cgo

package server

import (
	"errors"

	"github.com/mattn/go-sqlite3"
)

func isRecommendationBusy(err error) bool {
	var dbErr sqlite3.Error
	return errors.As(err, &dbErr) && dbErr.Code == sqlite3.ErrBusy
}

package storage

import (
	"context"
	"databot/internal/model"
)

type DataRepository interface {
	// SaveRaw persists the raw byte payload
	SaveRaw(ctx context.Context, data []model.RawMarketData) error
}

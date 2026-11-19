package storage

import (
	"context"
	"time"
)

// CatalogModel holds the display metadata returned by provider discovery.
type CatalogModel struct {
	ID          string `json:"id"`
	Name        string `json:"name"`
	Description string `json:"description,omitempty"`
}

// ModelCatalog contains discovery data and the time of the last successful fetch.
type ModelCatalog struct {
	FetchedAt time.Time      `json:"fetchedAt"`
	Models    []CatalogModel `json:"models"`
}

type ModelCatalogs struct{ Records Records }

func (s ModelCatalogs) Get(ctx context.Context, identity string) (ModelCatalog, error) {
	var result ModelCatalog
	err := transact(ctx, s.Records, "model-catalogs", identity, func(v *ModelCatalog, _ bool) (bool, error) {
		result = *v
		return false, nil
	})
	return result, err
}

func (s ModelCatalogs) Put(ctx context.Context, identity string, value ModelCatalog) error {
	return transact(ctx, s.Records, "model-catalogs", identity, func(v *ModelCatalog, _ bool) (bool, error) {
		*v = value
		return true, nil
	})
}

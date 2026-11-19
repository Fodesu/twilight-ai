package localapp

import (
	"context"
	"log/slog"
	"sync"
	"time"

	"github.com/felinics/twilight/agent/server/storage"
)

const modelCatalogTTL = time.Hour
const modelCatalogRetry = time.Minute

// Discovery belongs to the provider connection, independently of session model
// selection. Readers share one fetch and can keep using an expired snapshot.
type modelDiscovery struct {
	mu       sync.Mutex
	store    storage.ModelCatalogs
	identity string
	catalog  storage.ModelCatalog
	nextTry  time.Time
	loading  chan struct{}
	warning  string
}

func (a *App) listProviderModels(ctx context.Context) (map[string]any, error) {
	c := &a.models
	c.mu.Lock()
	if time.Now().After(c.nextTry) && c.loading == nil {
		a.mu.Lock()
		if a.ctx.Err() == nil {
			c.loading = make(chan struct{})
			a.wg.Add(1)
			go a.refreshModels()
		}
		a.mu.Unlock()
	}
	// Only the initial discovery waits for the network. Its lifetime belongs
	// to the daemon so a disconnected reader cannot cancel other readers.
	if c.catalog.FetchedAt.IsZero() && c.loading != nil {
		done := c.loading
		c.mu.Unlock()
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-done:
		}
		c.mu.Lock()
	}
	defer c.mu.Unlock()
	items := []any{map[string]any{"id": a.defaultModel, "name": a.defaultModel}}
	for _, item := range c.catalog.Models {
		if item.ID != a.defaultModel {
			items = append(items, map[string]any{"id": item.ID, "name": item.Name, "description": item.Description})
		}
	}
	return map[string]any{
		"models": items, "provider": a.providerName, "warning": c.warning,
		"fetchedAt": c.catalog.FetchedAt.Format(time.RFC3339), "refreshing": c.loading != nil,
		"stale": !c.catalog.FetchedAt.IsZero() && time.Since(c.catalog.FetchedAt) >= modelCatalogTTL,
	}, nil
}

func (a *App) refreshModels() {
	defer a.wg.Done()
	ctx, cancel := context.WithTimeout(a.ctx, 15*time.Second)
	defer cancel()
	models, err := a.providerModel.Provider.ListModels(ctx)
	catalog := storage.ModelCatalog{FetchedAt: time.Now(), Models: []storage.CatalogModel{}}
	seen := make(map[string]bool)
	for _, model := range models {
		if model.ID == "" || seen[model.ID] {
			continue
		}
		seen[model.ID] = true
		name := model.DisplayName
		if name == "" {
			name = model.ID
		}
		catalog.Models = append(catalog.Models, storage.CatalogModel{ID: model.ID, Name: name, Description: model.Description})
	}
	c := &a.models
	if err == nil {
		if storeErr := c.store.Put(ctx, c.identity, catalog); storeErr != nil && ctx.Err() == nil {
			slog.Warn("persist model catalog cache", "error", storeErr)
		}
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if err == nil {
		c.catalog = catalog
		c.warning = ""
		c.nextTry = catalog.FetchedAt.Add(modelCatalogTTL)
	} else {
		c.warning = "Model discovery failed. Enter a model ID supported by your provider."
		if !c.catalog.FetchedAt.IsZero() {
			c.warning = "Model discovery failed. Using the cached provider model list."
		}
		c.nextTry = time.Now().Add(modelCatalogRetry)
	}
	close(c.loading)
	c.loading = nil
}

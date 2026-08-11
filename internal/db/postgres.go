package db

import (
	"database/sql"
	"fmt"
	"sync"

	_ "github.com/lib/pq"
)

type Tenant struct {
	ID          string  `json:"id"`
	APIKey      string  `json:"api_key"`
	Tier        string  `json:"tier"`
	BudgetLimit float64 `json:"budget_limit"`
	Weight      float64 `json:"weight"`
}

type Store struct {
	db    *sql.DB
	cache sync.Map
}

func NewStore(connStr string) (*Store, error) {
	db, err := sql.Open("postgres", connStr)
	if err != nil {
		return nil, err
	}

	if err := db.Ping(); err != nil {
		return nil, err
	}

	return &Store{
		db: db,
	}, nil
}

func (s *Store) DB() *sql.DB {
	return s.db
}

func (s *Store) GetTenantByAPIKey(apiKey string) (*Tenant, error) {
	// 1. Check in-memory cache first (hot path)
	if val, ok := s.cache.Load(apiKey); ok {
		return val.(*Tenant), nil
	}

	// 2. Query Postgres
	var t Tenant
	query := `SELECT id, api_key, tier, budget_limit, weight FROM tenants WHERE api_key = $1`
	err := s.db.QueryRow(query, apiKey).Scan(&t.ID, &t.APIKey, &t.Tier, &t.BudgetLimit, &t.Weight)
	if err != nil {
		if err == sql.ErrNoRows {
			return nil, fmt.Errorf("tenant not found")
		}
		return nil, err
	}

	// 3. Update cache
	s.cache.Store(apiKey, &t)
	return &t, nil
}

func (s *Store) CreateTenant(t Tenant) error {
	query := `INSERT INTO tenants (id, api_key, tier, budget_limit, weight) VALUES ($1, $2, $3, $4, $5)`
	_, err := s.db.Exec(query, t.ID, t.APIKey, t.Tier, t.BudgetLimit, t.Weight)
	return err
}

func (s *Store) UpdateTenantCache(apiKey string) {
	s.cache.Delete(apiKey) // Next request will fetch fresh data from DB
}

func (s *Store) ListTenants() ([]Tenant, error) {
	query := `SELECT id, api_key, tier, budget_limit, weight FROM tenants ORDER BY created_at DESC`
	rows, err := s.db.Query(query)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var tenants []Tenant
	for rows.Next() {
		var t Tenant
		if err := rows.Scan(&t.ID, &t.APIKey, &t.Tier, &t.BudgetLimit, &t.Weight); err != nil {
			return nil, err
		}
		tenants = append(tenants, t)
	}
	return tenants, nil
}

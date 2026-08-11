CREATE TABLE IF NOT EXISTS tenants (
    id VARCHAR(50) PRIMARY KEY,
    api_key VARCHAR(100) UNIQUE NOT NULL,
    tier VARCHAR(20) NOT NULL DEFAULT 'free',
    budget_limit NUMERIC(10, 4) NOT NULL DEFAULT 1.0000,
    weight NUMERIC(10, 4) NOT NULL DEFAULT 10.0000,
    created_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP
);

-- Insert a default test tenant
INSERT INTO tenants (id, api_key, tier, budget_limit, weight) 
VALUES ('test-org', 'sk-test-12345', 'premium', 10.0000, 50.0000)
ON CONFLICT (id) DO NOTHING;

CREATE TABLE IF NOT EXISTS backends (
    id VARCHAR(50) PRIMARY KEY,
    url VARCHAR(255) NOT NULL,
    status VARCHAR(20) NOT NULL DEFAULT 'unknown',
    last_health_check TIMESTAMP WITH TIME ZONE
);

CREATE TABLE IF NOT EXISTS audit_log (
    id BIGSERIAL PRIMARY KEY,
    trace_id VARCHAR(64) NOT NULL,
    org_id VARCHAR(50),
    endpoint VARCHAR(255),
    decision VARCHAR(30) NOT NULL, -- 'allowed' | 'rate_limited' | 'budget_exceeded' | 'fair_share_exceeded' | 'circuit_open' | 'unauthorized'
    backend_served_by VARCHAR(255),
    status_code INT,
    latency_ms INT,
    cost_usd NUMERIC(10,4),
    created_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP
);
CREATE INDEX IF NOT EXISTS idx_audit_log_org_id ON audit_log(org_id);
CREATE INDEX IF NOT EXISTS idx_audit_log_created_at ON audit_log(created_at);

CREATE TABLE IF NOT EXISTS circuit_breaker_events (
    id BIGSERIAL PRIMARY KEY,
    backend_url VARCHAR(255) NOT NULL,
    from_state VARCHAR(20) NOT NULL,
    to_state VARCHAR(20) NOT NULL,
    reason VARCHAR(255),
    created_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS customers (
    customer_id INTEGER PRIMARY KEY,
    full_name VARCHAR(100) NOT NULL,
    email VARCHAR(120) NOT NULL,
    is_active BOOLEAN NOT NULL,
    balance NUMERIC(10, 2) NOT NULL,
    updated_at TIMESTAMP NOT NULL
);

CREATE TABLE IF NOT EXISTS migration_audit_logs (
    run_id SERIAL PRIMARY KEY,
    table_name VARCHAR(100) NOT NULL,
    migration_mode VARCHAR(20) NOT NULL,
    source_count INTEGER NOT NULL,
    target_count INTEGER NOT NULL,
    missing_records INTEGER NOT NULL,
    mismatched_records INTEGER NOT NULL,
    checksum_matched BOOLEAN NOT NULL,
    status VARCHAR(20) NOT NULL,
    executed_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

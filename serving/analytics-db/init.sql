-- ============================================
-- Analytics Database Initialization Script
-- ============================================

-- Create schemas
CREATE SCHEMA IF NOT EXISTS raw;
CREATE SCHEMA IF NOT EXISTS analytics;

-- ============================================
-- RAW TABLES (Synced from Data Lake)
-- ============================================

CREATE TABLE IF NOT EXISTS raw.users (
    id BIGINT PRIMARY KEY,
    first_name VARCHAR(255) NOT NULL,
    last_name VARCHAR(255) NOT NULL,
    username VARCHAR(255),
    email VARCHAR(255),
    mobile_no VARCHAR(50),
    country_code VARCHAR(10),
    phone VARCHAR(50),
    iso_code VARCHAR(10),
    zipcode VARCHAR(20),
    city VARCHAR(255),
    address TEXT,
    state VARCHAR(255),
    shop_name VARCHAR(255),
    description TEXT,
    stripe_customer_id VARCHAR(255),
    created_at TIMESTAMP,
    updated_at TIMESTAMP,
    synced_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX IF NOT EXISTS idx_users_email ON raw.users(email);
CREATE INDEX IF NOT EXISTS idx_users_city ON raw.users(city);
CREATE INDEX IF NOT EXISTS idx_users_created_at ON raw.users(created_at);

-- ============================================
-- ANALYTICS TABLES (Aggregated Views)
-- ============================================

-- User statistics by city
CREATE TABLE IF NOT EXISTS analytics.users_by_city (
    city VARCHAR(255) PRIMARY KEY,
    user_count BIGINT NOT NULL,
    first_user_date DATE,
    last_user_date DATE,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- Daily user signups
CREATE TABLE IF NOT EXISTS analytics.daily_signups (
    signup_date DATE PRIMARY KEY,
    new_users BIGINT NOT NULL,
    cumulative_users BIGINT,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- User activity summary
CREATE TABLE IF NOT EXISTS analytics.user_summary (
    metric_name VARCHAR(100) PRIMARY KEY,
    metric_value NUMERIC,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- ============================================
-- VIEWS FOR API CONSUMPTION
-- ============================================

CREATE OR REPLACE VIEW analytics.v_user_stats AS
SELECT
    COUNT(*) as total_users,
    COUNT(DISTINCT city) as unique_cities,
    COUNT(DISTINCT state) as unique_states,
    MIN(created_at) as first_user_date,
    MAX(created_at) as latest_user_date
FROM raw.users;

CREATE OR REPLACE VIEW analytics.v_top_cities AS
SELECT
    city,
    COUNT(*) as user_count,
    ROUND(COUNT(*) * 100.0 / SUM(COUNT(*)) OVER (), 2) as percentage
FROM raw.users
WHERE city IS NOT NULL AND city != ''
GROUP BY city
ORDER BY user_count DESC
LIMIT 20;

-- ============================================
-- SEED DATA (for testing)
-- ============================================

INSERT INTO analytics.user_summary (metric_name, metric_value)
VALUES 
    ('total_users', 0),
    ('active_users', 0),
    ('avg_daily_signups', 0)
ON CONFLICT (metric_name) DO NOTHING;

-- ============================================
-- GRANTS (for API user)
-- ============================================

GRANT USAGE ON SCHEMA raw TO analytics;
GRANT USAGE ON SCHEMA analytics TO analytics;
GRANT SELECT ON ALL TABLES IN SCHEMA raw TO analytics;
GRANT SELECT, INSERT, UPDATE ON ALL TABLES IN SCHEMA analytics TO analytics;

-- 智能工厂数据库初始化脚本

-- 创建 TimescaleDB 扩展
CREATE EXTENSION IF NOT EXISTS timescaledb;

-- 创建 MQTT 用户表
CREATE TABLE IF NOT EXISTS mqtt_user (
    id SERIAL PRIMARY KEY,
    username VARCHAR(100) UNIQUE NOT NULL,
    password_hash VARCHAR(100) NOT NULL,
    salt VARCHAR(100) NOT NULL,
    is_superuser BOOLEAN DEFAULT FALSE,
    created TIMESTAMP WITH TIME ZONE DEFAULT NOW()
);

-- 创建 MQTT 用户表索引
CREATE INDEX IF NOT EXISTS idx_mqtt_user_username ON mqtt_user(username);

-- 创建位置表
CREATE TABLE IF NOT EXISTS locations (
    id SERIAL PRIMARY KEY,
    name VARCHAR(255) NOT NULL UNIQUE,
    building VARCHAR(255),
    tenant VARCHAR(255),
    area INTEGER
);

-- 创建设备表
CREATE TABLE IF NOT EXISTS devices (
    id VARCHAR(50) PRIMARY KEY,
    location_id INTEGER,
    dev_addr VARCHAR(8),
    device_name VARCHAR(100),
    device_type VARCHAR(50),
    application_id VARCHAR(10),
    application_name VARCHAR(50),
    device_status INTEGER DEFAULT 1,
    ipso_version VARCHAR(20),
    first_seen TIMESTAMP WITH TIME ZONE DEFAULT NOW(),
    last_seen TIMESTAMP WITH TIME ZONE DEFAULT NOW(),
    warning_yellow_threshold DOUBLE PRECISION,
    warning_red_threshold DOUBLE PRECISION,
    created_at TIMESTAMP WITH TIME ZONE DEFAULT NOW(),
    updated_at TIMESTAMP WITH TIME ZONE DEFAULT NOW()
);

-- 创建设备表索引
CREATE INDEX IF NOT EXISTS idx_devices_status ON devices(device_status);
CREATE INDEX IF NOT EXISTS idx_devices_last_seen ON devices(last_seen);
-- 添加注释
COMMENT ON COLUMN devices.warning_yellow_threshold IS '黄色警告阈值 (W) - 未设置时不发出警告';
COMMENT ON COLUMN devices.warning_red_threshold IS '红色警告阈值 (W) - 未设置时不发出警告';
COMMENT ON COLUMN devices.device_type IS '设备类型 - virtual表示虚拟设备';

-- 接下来，要确保updated_at在每次更新记录时都会更改，你需要创建一个触发器。首先，定义一个触发器函数：
CREATE OR REPLACE FUNCTION update_modified_column()
RETURNS TRIGGER AS $$
BEGIN
    NEW.updated_at = NOW();
    RETURN NEW;
END;
$$ language 'plpgsql';
-- 然后，为devices表创建一个触发器，以在每次更新记录时调用这个函数：
CREATE TRIGGER update_device_modtime
BEFORE UPDATE ON devices
FOR EACH ROW
EXECUTE FUNCTION update_modified_column();


-- 创建设备关联表（虚拟设备）
CREATE TABLE IF NOT EXISTS device_associations (
    virtual_device_id VARCHAR(50) REFERENCES devices(id) ON DELETE CASCADE,
    real_device_id VARCHAR(50) REFERENCES devices(id) ON DELETE CASCADE,
    created_at TIMESTAMP WITH TIME ZONE DEFAULT NOW(),
    PRIMARY KEY (virtual_device_id, real_device_id)
);

-- 创建设备关联表索引
CREATE INDEX IF NOT EXISTS idx_device_associations_virtual ON device_associations(virtual_device_id);
CREATE INDEX IF NOT EXISTS idx_device_associations_real ON device_associations(real_device_id);


-- 创建能源数据表
CREATE TABLE IF NOT EXISTS energy_data (
    id SERIAL,
    device_id VARCHAR(50) NOT NULL REFERENCES devices(id) ON DELETE CASCADE,
    timestamp TIMESTAMP WITH TIME ZONE DEFAULT NOW() NOT NULL,
    current DOUBLE PRECISION,  -- 电流 (A)
    total_current DOUBLE PRECISION,  -- 小时总电流 (Ah)
    voltage DOUBLE PRECISION DEFAULT 220,
    power DOUBLE PRECISION GENERATED ALWAYS AS (current * voltage) STORED,
    total_power DOUBLE PRECISION GENERATED ALWAYS AS (total_current * voltage) STORED,
    power_factor DOUBLE PRECISION,
    energy DOUBLE PRECISION,
    raw_data JSONB,
    PRIMARY KEY (id, timestamp),
    -- 确保至少有一个电流值
    CONSTRAINT check_current_values CHECK (current IS NOT NULL OR total_current IS NOT NULL)
);

-- 创建 TimescaleDB 超表
SELECT create_hypertable('energy_data', 'timestamp', if_not_exists => TRUE);

-- 创建能源数据表索引
CREATE INDEX IF NOT EXISTS idx_energy_data_device_timestamp 
ON energy_data (device_id, timestamp DESC);

CREATE INDEX IF NOT EXISTS idx_energy_data_timestamp 
ON energy_data (timestamp DESC);

-- 创建数据保留策略 (保留 1 年数据)
SELECT add_retention_policy('energy_data', INTERVAL '1 year', if_not_exists => TRUE);

-- 创建压缩策略 (7天后压缩数据)
ALTER TABLE energy_data SET (
    timescaledb.compress,
    timescaledb.compress_segmentby = 'device_id'
);

-- SELECT add_compression_policy('energy_data', INTERVAL '7 days', if_not_exists => TRUE);

-- 插入示例设备数据
--INSERT INTO devices (dev_eui, dev_addr, device_name, application_id, application_name, device_status, ipso_version)
--VALUES 
    ('24e124746e472341', '07278e49', '3 phase power meter', '1', 'cloud', 1, 'v0.1')
--ON CONFLICT (dev_eui) DO NOTHING;

-- 创建视图：最新设备状态
CREATE OR REPLACE VIEW device_latest_status AS
SELECT 
    d.id,
    d.dev_eui,
    d.device_name,
    d.device_status,
    d.last_seen,
    ed.total_current,
    ed.total_power,
    ed.timestamp as last_data_time
FROM devices d
LEFT JOIN LATERAL (
    SELECT total_current, total_power, timestamp
    FROM energy_data 
    WHERE device_id = d.id 
    ORDER BY timestamp DESC 
    LIMIT 1
) ed ON true;

-- 创建视图：设备每小时统计
--CREATE OR REPLACE VIEW device_hourly_stats AS
--SELECT 
--    d.device_name,
--    d.dev_eui,
--    time_bucket('1 hour', ed.timestamp) as hour,
--    AVG(ed.total_current) as avg_current,
--    MAX(ed.total_current) as max_current,
--    MIN(ed.total_current) as min_current,
--    AVG(ed.total_power) as avg_power,
--    MAX(ed.total_power) as max_power,
--    MIN(ed.total_power) as min_power,
--    COUNT(*) as data_points
--FROM devices d
--JOIN energy_data ed ON d.id = ed.device_id
--GROUP BY d.device_name, d.dev_eui, hour
--ORDER BY hour DESC;

-- 创建函数：获取设备统计信息
CREATE OR REPLACE FUNCTION get_device_stats()
RETURNS TABLE(
    total_devices INTEGER,
    physical_devices INTEGER,
    virtual_devices INTEGER,
    online_devices INTEGER,
    offline_devices INTEGER
) AS $$
BEGIN
    RETURN QUERY
    SELECT 
        (SELECT COUNT(*)::INTEGER FROM devices) as total_devices,
        (SELECT COUNT(*)::INTEGER FROM devices WHERE device_type IS NULL OR device_type != 'virtual') as physical_devices,
        (SELECT COUNT(*)::INTEGER FROM devices WHERE device_type = 'virtual') as virtual_devices,
        (SELECT COUNT(*)::INTEGER FROM devices WHERE device_status = 1) as online_devices,
        (SELECT COUNT(*)::INTEGER FROM devices WHERE device_status = 0) as offline_devices;
END;
$$ LANGUAGE plpgsql;

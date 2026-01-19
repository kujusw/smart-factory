-- 创建生产数据表
CREATE TABLE IF NOT EXISTS prod_data (
    id SERIAL PRIMARY KEY,
    prod_no VARCHAR(50) NOT NULL,
    item_no VARCHAR(50),
    prod_qty INTEGER,
    thread_no VARCHAR(50),
    finish_qty INTEGER,
    missing_rate INTEGER,
    end_date TIMESTAMP WITHOUT TIME ZONE,
    steel_date TIMESTAMP WITHOUT TIME ZONE,
    steel_qty INTEGER,
    spi_total INTEGER,
    spi_begin_time TIMESTAMP WITHOUT TIME ZONE,
    spi_end_time TIMESTAMP WITHOUT TIME ZONE,
    spi_fails INTEGER,
    smt_total INTEGER,
    smt_begin_time TIMESTAMP WITHOUT TIME ZONE,
    smt_end_time TIMESTAMP WITHOUT TIME ZONE,
    aoi_total INTEGER,
    aoi_begin_time TIMESTAMP WITHOUT TIME ZONE,
    aoi_end_time TIMESTAMP WITHOUT TIME ZONE,
    aoi_fails INTEGER,
    record_sync_time TIMESTAMP WITHOUT TIME ZONE,
    plan_created_time TIMESTAMP WITHOUT TIME ZONE,
    use_qty INTEGER,
    plan_seq INTEGER,
    board_qty VARCHAR(50)
);

-- 创建索引
CREATE INDEX IF NOT EXISTS idx_prod_data_prod_no ON prod_data(prod_no);
CREATE INDEX IF NOT EXISTS idx_prod_data_thread_no ON prod_data(thread_no);
CREATE INDEX IF NOT EXISTS idx_prod_data_record_sync_time ON prod_data(record_sync_time);

-- 创建SMT线别表
CREATE TABLE IF NOT EXISTS smt_lines (
    id SERIAL PRIMARY KEY,
    name VARCHAR(255) NOT NULL UNIQUE,
    location_id INTEGER,
    order_types VARCHAR(255),
    created_at TIMESTAMP WITHOUT TIME ZONE DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP WITHOUT TIME ZONE DEFAULT CURRENT_TIMESTAMP,
    CONSTRAINT fk_smt_lines_location_id FOREIGN KEY (location_id) REFERENCES locations(id)
);

-- 创建索引
CREATE INDEX IF NOT EXISTS idx_smt_lines_name ON smt_lines(name);

-- 创建更新时间触发器
CREATE OR REPLACE FUNCTION update_updated_at_column()
RETURNS TRIGGER AS $$
BEGIN
    NEW.updated_at = CURRENT_TIMESTAMP;
    RETURN NEW;
END;
$$ language 'plpgsql';

CREATE TRIGGER update_smt_lines_updated_at 
    BEFORE UPDATE ON smt_lines 
    FOR EACH ROW 
    EXECUTE FUNCTION update_updated_at_column();


-- 分档阈值子表（按 50/100/300/500/700 存差异化阈值）
CREATE TABLE IF NOT EXISTS smt_line_thresholds (
    id SERIAL PRIMARY KEY,
    line_id INTEGER NOT NULL,
    order_type INTEGER NOT NULL,

    -- 丝印
    silkscreen_prod_rate_yellow FLOAT,
    silkscreen_prod_rate_red FLOAT,

    -- SPI
    spi_prod_rate_yellow FLOAT,
    spi_prod_rate_red FLOAT,
    spi_fail_rate_yellow FLOAT,
    spi_fail_rate_red FLOAT,

    -- SMT
    smt_prod_rate_yellow FLOAT,
    smt_prod_rate_red FLOAT,

    -- AOI
    aoi_prod_rate_yellow FLOAT,
    aoi_prod_rate_red FLOAT,
    aoi_fail_rate_yellow FLOAT,
    aoi_fail_rate_red FLOAT,

    created_at TIMESTAMP WITHOUT TIME ZONE DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP WITHOUT TIME ZONE DEFAULT CURRENT_TIMESTAMP,

    CONSTRAINT fk_threshold_line_id FOREIGN KEY (line_id) REFERENCES smt_lines(id) ON DELETE CASCADE,
    CONSTRAINT uq_line_order_type UNIQUE (line_id, order_type)
);

CREATE INDEX IF NOT EXISTS idx_thresholds_line_id ON smt_line_thresholds(line_id);



-- 一次性回填现有线别到 smt_lines
INSERT INTO smt_lines (name)
SELECT DISTINCT thread_no
FROM prod_data
WHERE thread_no IS NOT NULL AND thread_no <> ''
ON CONFLICT (name) DO NOTHING;

-- 触发器：prod_data 新增时自动同步线别到 smt_lines
CREATE OR REPLACE FUNCTION sync_smt_line_from_prod_data()
RETURNS TRIGGER AS $$
BEGIN
    IF NEW.thread_no IS NOT NULL AND NEW.thread_no <> '' THEN
        INSERT INTO smt_lines (name)
        SELECT NEW.thread_no
        WHERE NOT EXISTS (SELECT 1 FROM smt_lines WHERE name = NEW.thread_no);
    END IF;
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

DROP TRIGGER IF EXISTS trg_sync_smt_line_from_prod_data ON prod_data;

CREATE TRIGGER trg_sync_smt_line_from_prod_data
AFTER INSERT ON prod_data
FOR EACH ROW
EXECUTE FUNCTION sync_smt_line_from_prod_data();


-- 告警结果表：存储每条生产记录在各工序的告警判定
CREATE TABLE IF NOT EXISTS smt_order_alerts (
    id SERIAL PRIMARY KEY,
    prod_no VARCHAR(50),
    thread_no VARCHAR(50),
    line_id INTEGER,
    line_name VARCHAR(255),
    order_type INTEGER,

    -- 计算率（百分比）和状态
    silkscreen_rate FLOAT,
    silkscreen_status VARCHAR(10), -- pass/yellow/red

    spi_rate FLOAT,
    spi_status VARCHAR(10),
    spi_fail_rate FLOAT,
    spi_fail_status VARCHAR(10),

    smt_rate FLOAT,
    smt_status VARCHAR(10),

    aoi_rate FLOAT,
    aoi_status VARCHAR(10),
    aoi_fail_rate FLOAT,
    aoi_fail_status VARCHAR(10),

    aoi_end_time TIMESTAMP WITHOUT TIME ZONE,
    created_at TIMESTAMP WITHOUT TIME ZONE DEFAULT CURRENT_TIMESTAMP,

    CONSTRAINT fk_alerts_line_id FOREIGN KEY (line_id) REFERENCES smt_lines(id) ON DELETE SET NULL
);

CREATE INDEX IF NOT EXISTS idx_alerts_line_id ON smt_order_alerts(line_id);
CREATE INDEX IF NOT EXISTS idx_alerts_thread_no ON smt_order_alerts(thread_no);
CREATE INDEX IF NOT EXISTS idx_alerts_aoi_end_time ON smt_order_alerts(aoi_end_time);


-- 触发器函数：prod_data 插入时计算各工序告警并写入 smt_order_alerts
CREATE OR REPLACE FUNCTION trg_compute_alerts_on_insert()
RETURNS TRIGGER AS $$
DECLARE
    v_line_id INTEGER;
    v_line_name VARCHAR(255);
    v_order_type INTEGER;

    th RECORD;

    v_prod_qty FLOAT;
    v_silkscreen_rate FLOAT;
    v_spi_rate FLOAT;
    v_smt_rate FLOAT;
    v_aoi_rate FLOAT;
    v_spi_fail_rate FLOAT;
    v_aoi_fail_rate FLOAT;

    s_silkscreen VARCHAR(10);
    s_spi VARCHAR(10);
    s_spi_fail VARCHAR(10);
    s_smt VARCHAR(10);
    s_aoi VARCHAR(10);
    s_aoi_fail VARCHAR(10);
BEGIN
    IF NEW.thread_no IS NULL OR NEW.thread_no = '' THEN
        RETURN NEW; -- 无线别无法匹配阈值，跳过
    END IF;

    SELECT id, name INTO v_line_id, v_line_name FROM smt_lines WHERE name = NEW.thread_no LIMIT 1;

    -- 计算档位
    IF NEW.use_qty IS NULL THEN
        v_order_type := NULL;
    ELSIF NEW.use_qty <= 50 THEN
        v_order_type := 50;
    ELSIF NEW.use_qty <= 100 THEN
        v_order_type := 100;
    ELSIF NEW.use_qty <= 300 THEN
        v_order_type := 300;
    ELSIF NEW.use_qty <= 500 THEN
        v_order_type := 500;
    ELSE
        v_order_type := 700;
    END IF;

    -- 拿阈值
    IF v_line_id IS NOT NULL AND v_order_type IS NOT NULL THEN
        SELECT * INTO th FROM smt_line_thresholds WHERE line_id = v_line_id AND order_type = v_order_type LIMIT 1;
    END IF;

    v_prod_qty := COALESCE(NEW.prod_qty, 0);
    v_silkscreen_rate := CASE WHEN v_prod_qty = 0 THEN NULL ELSE COALESCE(NEW.steel_qty,0) * 100.0 / v_prod_qty END;
    v_spi_rate := CASE WHEN v_prod_qty = 0 THEN NULL ELSE COALESCE(NEW.spi_total,0) * 100.0 / v_prod_qty END;
    v_smt_rate := CASE WHEN v_prod_qty = 0 THEN NULL ELSE COALESCE(NEW.smt_total,0) * 100.0 / v_prod_qty END;
    v_aoi_rate := CASE WHEN v_prod_qty = 0 THEN NULL ELSE COALESCE(NEW.aoi_total,0) * 100.0 / v_prod_qty END;

    v_spi_fail_rate := CASE WHEN COALESCE(NEW.spi_total,0) = 0 THEN NULL ELSE COALESCE(NEW.spi_fails,0) * 100.0 / NEW.spi_total END;
    v_aoi_fail_rate := CASE WHEN COALESCE(NEW.aoi_total,0) = 0 THEN NULL ELSE COALESCE(NEW.aoi_fails,0) * 100.0 / NEW.aoi_total END;

    -- 状态判定辅助
    IF th IS NULL THEN
        s_silkscreen := NULL; s_spi := NULL; s_spi_fail := NULL; s_smt := NULL; s_aoi := NULL; s_aoi_fail := NULL;
    ELSE
        -- 达成率：小于红阈=red，小于黄阈=yellow，否则pass
        IF v_silkscreen_rate IS NULL OR th.silkscreen_prod_rate_red IS NULL OR th.silkscreen_prod_rate_yellow IS NULL THEN
            s_silkscreen := NULL;
        ELSIF v_silkscreen_rate < th.silkscreen_prod_rate_red THEN s_silkscreen := 'red';
        ELSIF v_silkscreen_rate < th.silkscreen_prod_rate_yellow THEN s_silkscreen := 'yellow';
        ELSE s_silkscreen := 'pass'; END IF;

        IF v_spi_rate IS NULL OR th.spi_prod_rate_red IS NULL OR th.spi_prod_rate_yellow IS NULL THEN
            s_spi := NULL;
        ELSIF v_spi_rate < th.spi_prod_rate_red THEN s_spi := 'red';
        ELSIF v_spi_rate < th.spi_prod_rate_yellow THEN s_spi := 'yellow';
        ELSE s_spi := 'pass'; END IF;

        IF v_smt_rate IS NULL OR th.smt_prod_rate_red IS NULL OR th.smt_prod_rate_yellow IS NULL THEN
            s_smt := NULL;
        ELSIF v_smt_rate < th.smt_prod_rate_red THEN s_smt := 'red';
        ELSIF v_smt_rate < th.smt_prod_rate_yellow THEN s_smt := 'yellow';
        ELSE s_smt := 'pass'; END IF;

        IF v_aoi_rate IS NULL OR th.aoi_prod_rate_red IS NULL OR th.aoi_prod_rate_yellow IS NULL THEN
            s_aoi := NULL;
        ELSIF v_aoi_rate < th.aoi_prod_rate_red THEN s_aoi := 'red';
        ELSIF v_aoi_rate < th.aoi_prod_rate_yellow THEN s_aoi := 'yellow';
        ELSE s_aoi := 'pass'; END IF;

        -- 失败率：>=红阈=red，>=黄阈=yellow，否则pass
        IF v_spi_fail_rate IS NULL OR th.spi_fail_rate_red IS NULL OR th.spi_fail_rate_yellow IS NULL THEN
            s_spi_fail := NULL;
        ELSIF v_spi_fail_rate >= th.spi_fail_rate_red THEN s_spi_fail := 'red';
        ELSIF v_spi_fail_rate >= th.spi_fail_rate_yellow THEN s_spi_fail := 'yellow';
        ELSE s_spi_fail := 'pass'; END IF;

        IF v_aoi_fail_rate IS NULL OR th.aoi_fail_rate_red IS NULL OR th.aoi_fail_rate_yellow IS NULL THEN
            s_aoi_fail := NULL;
        ELSIF v_aoi_fail_rate >= th.aoi_fail_rate_red THEN s_aoi_fail := 'red';
        ELSIF v_aoi_fail_rate >= th.aoi_fail_rate_yellow THEN s_aoi_fail := 'yellow';
        ELSE s_aoi_fail := 'pass'; END IF;
    END IF;

    INSERT INTO smt_order_alerts (
        prod_no, thread_no, line_id, line_name, order_type,
        silkscreen_rate, silkscreen_status,
        spi_rate, spi_status, spi_fail_rate, spi_fail_status,
        smt_rate, smt_status,
        aoi_rate, aoi_status, aoi_fail_rate, aoi_fail_status,
        aoi_end_time
    ) VALUES (
        NEW.prod_no, NEW.thread_no, v_line_id, v_line_name, v_order_type,
        v_silkscreen_rate, s_silkscreen,
        v_spi_rate, s_spi, v_spi_fail_rate, s_spi_fail,
        v_smt_rate, s_smt,
        v_aoi_rate, s_aoi, v_aoi_fail_rate, s_aoi_fail,
        NEW.aoi_end_time
    );

    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

DROP TRIGGER IF EXISTS trg_compute_alerts_on_insert ON prod_data;
CREATE TRIGGER trg_compute_alerts_on_insert
AFTER INSERT ON prod_data
FOR EACH ROW
EXECUTE FUNCTION trg_compute_alerts_on_insert();


-- 一次性回填历史数据到 smt_order_alerts（可重复执行，先清理后插入）
-- 注意：仅回填 aoi_end_time 不为空的记录
-- 清理策略可按需替换为按时间删除
-- DELETE FROM smt_order_alerts; -- 如需全量重建，取消注释

INSERT INTO smt_order_alerts (
    prod_no, thread_no, line_id, line_name, order_type,
    silkscreen_rate, silkscreen_status,
    spi_rate, spi_status, spi_fail_rate, spi_fail_status,
    smt_rate, smt_status,
    aoi_rate, aoi_status, aoi_fail_rate, aoi_fail_status,
    aoi_end_time
)
SELECT
    p.prod_no,
    p.thread_no,
    l.id AS line_id,
    l.name AS line_name,
    CASE
        WHEN p.use_qty IS NULL THEN NULL
        WHEN p.use_qty <= 50 THEN 50
        WHEN p.use_qty <= 100 THEN 100
        WHEN p.use_qty <= 300 THEN 300
        WHEN p.use_qty <= 500 THEN 500
        ELSE 700
    END AS order_type,

    -- 率
    CASE WHEN COALESCE(p.prod_qty,0)=0 THEN NULL ELSE COALESCE(p.steel_qty,0)*100.0/NULLIF(p.prod_qty,0) END AS silkscreen_rate,
    CASE
        WHEN t.silkscreen_prod_rate_red IS NULL OR t.silkscreen_prod_rate_yellow IS NULL OR COALESCE(p.prod_qty,0)=0 THEN NULL
        WHEN (COALESCE(p.steel_qty,0)*100.0/NULLIF(p.prod_qty,0)) < t.silkscreen_prod_rate_red THEN 'red'
        WHEN (COALESCE(p.steel_qty,0)*100.0/NULLIF(p.prod_qty,0)) < t.silkscreen_prod_rate_yellow THEN 'yellow'
        ELSE 'pass'
    END AS silkscreen_status,

    CASE WHEN COALESCE(p.prod_qty,0)=0 THEN NULL ELSE COALESCE(p.spi_total,0)*100.0/NULLIF(p.prod_qty,0) END AS spi_rate,
    CASE
        WHEN t.spi_prod_rate_red IS NULL OR t.spi_prod_rate_yellow IS NULL OR COALESCE(p.prod_qty,0)=0 THEN NULL
        WHEN (COALESCE(p.spi_total,0)*100.0/NULLIF(p.prod_qty,0)) < t.spi_prod_rate_red THEN 'red'
        WHEN (COALESCE(p.spi_total,0)*100.0/NULLIF(p.prod_qty,0)) < t.spi_prod_rate_yellow THEN 'yellow'
        ELSE 'pass'
    END AS spi_status,
    CASE WHEN COALESCE(p.spi_total,0)=0 THEN NULL ELSE COALESCE(p.spi_fails,0)*100.0/NULLIF(p.spi_total,0) END AS spi_fail_rate,
    CASE
        WHEN t.spi_fail_rate_red IS NULL OR t.spi_fail_rate_yellow IS NULL OR COALESCE(p.spi_total,0)=0 THEN NULL
        WHEN (COALESCE(p.spi_fails,0)*100.0/NULLIF(p.spi_total,0)) >= t.spi_fail_rate_red THEN 'red'
        WHEN (COALESCE(p.spi_fails,0)*100.0/NULLIF(p.spi_total,0)) >= t.spi_fail_rate_yellow THEN 'yellow'
        ELSE 'pass'
    END AS spi_fail_status,

    CASE WHEN COALESCE(p.prod_qty,0)=0 THEN NULL ELSE COALESCE(p.smt_total,0)*100.0/NULLIF(p.prod_qty,0) END AS smt_rate,
    CASE
        WHEN t.smt_prod_rate_red IS NULL OR t.smt_prod_rate_yellow IS NULL OR COALESCE(p.prod_qty,0)=0 THEN NULL
        WHEN (COALESCE(p.smt_total,0)*100.0/NULLIF(p.prod_qty,0)) < t.smt_prod_rate_red THEN 'red'
        WHEN (COALESCE(p.smt_total,0)*100.0/NULLIF(p.prod_qty,0)) < t.smt_prod_rate_yellow THEN 'yellow'
        ELSE 'pass'
    END AS smt_status,

    CASE WHEN COALESCE(p.prod_qty,0)=0 THEN NULL ELSE COALESCE(p.aoi_total,0)*100.0/NULLIF(p.prod_qty,0) END AS aoi_rate,
    CASE
        WHEN t.aoi_prod_rate_red IS NULL OR t.aoi_prod_rate_yellow IS NULL OR COALESCE(p.prod_qty,0)=0 THEN NULL
        WHEN (COALESCE(p.aoi_total,0)*100.0/NULLIF(p.prod_qty,0)) < t.aoi_prod_rate_red THEN 'red'
        WHEN (COALESCE(p.aoi_total,0)*100.0/NULLIF(p.prod_qty,0)) < t.aoi_prod_rate_yellow THEN 'yellow'
        ELSE 'pass'
    END AS aoi_status,
    CASE WHEN COALESCE(p.aoi_total,0)=0 THEN NULL ELSE COALESCE(p.aoi_fails,0)*100.0/NULLIF(p.aoi_total,0) END AS aoi_fail_rate,
    CASE
        WHEN t.aoi_fail_rate_red IS NULL OR t.aoi_fail_rate_yellow IS NULL OR COALESCE(p.aoi_total,0)=0 THEN NULL
        WHEN (COALESCE(p.aoi_fails,0)*100.0/NULLIF(p.aoi_total,0)) >= t.aoi_fail_rate_red THEN 'red'
        WHEN (COALESCE(p.aoi_fails,0)*100.0/NULLIF(p.aoi_total,0)) >= t.aoi_fail_rate_yellow THEN 'yellow'
        ELSE 'pass'
    END AS aoi_fail_status,

    p.aoi_end_time
FROM prod_data p
LEFT JOIN smt_lines l ON l.name = p.thread_no
LEFT JOIN smt_line_thresholds t
  ON t.line_id = l.id
 AND t.order_type = CASE
        WHEN p.use_qty IS NULL THEN NULL
        WHEN p.use_qty <= 50 THEN 50
        WHEN p.use_qty <= 100 THEN 100
        WHEN p.use_qty <= 300 THEN 300
        WHEN p.use_qty <= 500 THEN 500
        ELSE 700
    END
WHERE p.aoi_end_time IS NOT NULL
  AND NOT EXISTS (
        SELECT 1 FROM smt_order_alerts a
        WHERE a.prod_no = p.prod_no AND a.thread_no = p.thread_no AND a.aoi_end_time = p.aoi_end_time
  );


-- 依据最新阈值重算指定线别与档位的告警（可按时间范围限制）
CREATE OR REPLACE FUNCTION recompute_alerts_for_threshold(p_line_id INTEGER, p_order_type INTEGER, p_since TIMESTAMP WITHOUT TIME ZONE)
RETURNS VOID AS $$
BEGIN
    -- 删除旧告警（限定该线别+档位+时间）
    DELETE FROM smt_order_alerts a
    WHERE (a.line_id = p_line_id OR p_line_id IS NULL)
      AND (a.order_type = p_order_type OR p_order_type IS NULL)
      AND (p_since IS NULL OR a.aoi_end_time >= p_since);

    -- 重新插入计算结果（与回填逻辑一致，但带过滤条件）
    INSERT INTO smt_order_alerts (
        prod_no, thread_no, line_id, line_name, order_type,
        silkscreen_rate, silkscreen_status,
        spi_rate, spi_status, spi_fail_rate, spi_fail_status,
        smt_rate, smt_status,
        aoi_rate, aoi_status, aoi_fail_rate, aoi_fail_status,
        aoi_end_time
    )
    SELECT
        p.prod_no,
        p.thread_no,
        l.id AS line_id,
        l.name AS line_name,
        CASE
            WHEN p.use_qty IS NULL THEN NULL
            WHEN p.use_qty <= 50 THEN 50
            WHEN p.use_qty <= 100 THEN 100
            WHEN p.use_qty <= 300 THEN 300
            WHEN p.use_qty <= 500 THEN 500
            ELSE 700
        END AS order_type,

        CASE WHEN COALESCE(p.prod_qty,0)=0 THEN NULL ELSE COALESCE(p.steel_qty,0)*100.0/NULLIF(p.prod_qty,0) END AS silkscreen_rate,
        CASE
            WHEN t.silkscreen_prod_rate_red IS NULL OR t.silkscreen_prod_rate_yellow IS NULL OR COALESCE(p.prod_qty,0)=0 THEN NULL
            WHEN (COALESCE(p.steel_qty,0)*100.0/NULLIF(p.prod_qty,0)) < t.silkscreen_prod_rate_red THEN 'red'
            WHEN (COALESCE(p.steel_qty,0)*100.0/NULLIF(p.prod_qty,0)) < t.silkscreen_prod_rate_yellow THEN 'yellow'
            ELSE 'pass'
        END AS silkscreen_status,

        CASE WHEN COALESCE(p.prod_qty,0)=0 THEN NULL ELSE COALESCE(p.spi_total,0)*100.0/NULLIF(p.prod_qty,0) END AS spi_rate,
        CASE
            WHEN t.spi_prod_rate_red IS NULL OR t.spi_prod_rate_yellow IS NULL OR COALESCE(p.prod_qty,0)=0 THEN NULL
            WHEN (COALESCE(p.spi_total,0)*100.0/NULLIF(p.prod_qty,0)) < t.spi_prod_rate_red THEN 'red'
            WHEN (COALESCE(p.spi_total,0)*100.0/NULLIF(p.prod_qty,0)) < t.spi_prod_rate_yellow THEN 'yellow'
            ELSE 'pass'
        END AS spi_status,
        CASE WHEN COALESCE(p.spi_total,0)=0 THEN NULL ELSE COALESCE(p.spi_fails,0)*100.0/NULLIF(p.spi_total,0) END AS spi_fail_rate,
        CASE
            WHEN t.spi_fail_rate_red IS NULL OR t.spi_fail_rate_yellow IS NULL OR COALESCE(p.spi_total,0)=0 THEN NULL
            WHEN (COALESCE(p.spi_fails,0)*100.0/NULLIF(p.spi_total,0)) >= t.spi_fail_rate_red THEN 'red'
            WHEN (COALESCE(p.spi_fails,0)*100.0/NULLIF(p.spi_total,0)) >= t.spi_fail_rate_yellow THEN 'yellow'
            ELSE 'pass'
        END AS spi_fail_status,

        CASE WHEN COALESCE(p.prod_qty,0)=0 THEN NULL ELSE COALESCE(p.smt_total,0)*100.0/NULLIF(p.prod_qty,0) END AS smt_rate,
        CASE
            WHEN t.smt_prod_rate_red IS NULL OR t.smt_prod_rate_yellow IS NULL OR COALESCE(p.prod_qty,0)=0 THEN NULL
            WHEN (COALESCE(p.smt_total,0)*100.0/NULLIF(p.prod_qty,0)) < t.smt_prod_rate_red THEN 'red'
            WHEN (COALESCE(p.smt_total,0)*100.0/NULLIF(p.prod_qty,0)) < t.smt_prod_rate_yellow THEN 'yellow'
            ELSE 'pass'
        END AS smt_status,

        CASE WHEN COALESCE(p.prod_qty,0)=0 THEN NULL ELSE COALESCE(p.aoi_total,0)*100.0/NULLIF(p.prod_qty,0) END AS aoi_rate,
        CASE
            WHEN t.aoi_prod_rate_red IS NULL OR t.aoi_prod_rate_yellow IS NULL OR COALESCE(p.prod_qty,0)=0 THEN NULL
            WHEN (COALESCE(p.aoi_total,0)*100.0/NULLIF(p.prod_qty,0)) < t.aoi_prod_rate_red THEN 'red'
            WHEN (COALESCE(p.aoi_total,0)*100.0/NULLIF(p.prod_qty,0)) < t.aoi_prod_rate_yellow THEN 'yellow'
            ELSE 'pass'
        END AS aoi_status,
        CASE WHEN COALESCE(p.aoi_total,0)=0 THEN NULL ELSE COALESCE(p.aoi_fails,0)*100.0/NULLIF(p.aoi_total,0) END AS aoi_fail_rate,
        CASE
            WHEN t.aoi_fail_rate_red IS NULL OR t.aoi_fail_rate_yellow IS NULL OR COALESCE(p.aoi_total,0)=0 THEN NULL
            WHEN (COALESCE(p.aoi_fails,0)*100.0/NULLIF(p.aoi_total,0)) >= t.aoi_fail_rate_red THEN 'red'
            WHEN (COALESCE(p.aoi_fails,0)*100.0/NULLIF(p.aoi_total,0)) >= t.aoi_fail_rate_yellow THEN 'yellow'
            ELSE 'pass'
        END AS aoi_fail_status,

        p.aoi_end_time
    FROM prod_data p
    LEFT JOIN smt_lines l ON l.name = p.thread_no
    LEFT JOIN smt_line_thresholds t
      ON t.line_id = l.id
     AND t.order_type = CASE
            WHEN p.use_qty IS NULL THEN NULL
            WHEN p.use_qty <= 50 THEN 50
            WHEN p.use_qty <= 100 THEN 100
            WHEN p.use_qty <= 300 THEN 300
            WHEN p.use_qty <= 500 THEN 500
            ELSE 700
        END
    WHERE p.aoi_end_time IS NOT NULL
      AND (p_since IS NULL OR p.aoi_end_time >= p_since)
      AND (p_line_id IS NULL OR l.id = p_line_id)
      AND (p_order_type IS NULL OR t.order_type = p_order_type);
END;
$$ LANGUAGE plpgsql;

-- 当阈值新增或修改时，自动触发重算最近90天的数据（可按需调整窗口）
CREATE OR REPLACE FUNCTION trg_recompute_alerts_on_threshold_change()
RETURNS TRIGGER AS $$
BEGIN
    PERFORM recompute_alerts_for_threshold(NEW.line_id, NEW.order_type, CURRENT_TIMESTAMP - INTERVAL '90 days');
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

DROP TRIGGER IF EXISTS trg_recompute_alerts_on_threshold_change ON smt_line_thresholds;
CREATE TRIGGER trg_recompute_alerts_on_threshold_change
AFTER INSERT OR UPDATE ON smt_line_thresholds
FOR EACH ROW
EXECUTE FUNCTION trg_recompute_alerts_on_threshold_change();

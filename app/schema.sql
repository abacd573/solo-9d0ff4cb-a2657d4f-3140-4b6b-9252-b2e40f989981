-- Kubernetes 本地卷调度演练：SQLite 表结构
-- 并发安全依赖两层保障：
--   1) binding.pv_id / binding.pvc_id 上的 UNIQUE 约束（硬约束，数据库兜底）
--   2) 调度事务使用 BEGIN IMMEDIATE 提前拿写锁，让并发提交串行化

PRAGMA journal_mode=WAL;

-- 调度提交记录（先建，binding.run_id 外键引用它）
CREATE TABLE IF NOT EXISTS pod_run (
    id              INTEGER PRIMARY KEY AUTOINCREMENT,
    pod_name        TEXT    NOT NULL,
    candidate_nodes TEXT    NOT NULL,          -- 候选节点，逗号分隔，保留提交顺序
    required_pvcs   TEXT    NOT NULL,          -- 所需 PVC 名称，逗号分隔
    status          TEXT    NOT NULL,          -- success / failed
    selected_node   TEXT,                      -- 成功时选定的节点
    message         TEXT    NOT NULL,          -- 给页面展示的结论/卡点说明
    -- 判定与绑定所依据的挂载状态快照：node#序号@摘要，逗号分隔
    mount_state     TEXT    NOT NULL DEFAULT '',
    created_at      TEXT    NOT NULL DEFAULT (datetime('now', 'localtime'))
);

-- 本地持久卷：带节点亲和（卷所在节点）与容量（整数 GiB）
-- mount_dir / fs_uuid 为可选的预期挂载登记；两者都为空表示未登记，按原规则调度
CREATE TABLE IF NOT EXISTS pv (
    id           INTEGER PRIMARY KEY AUTOINCREMENT,
    name         TEXT    NOT NULL UNIQUE,
    node         TEXT    NOT NULL,
    capacity_gib INTEGER NOT NULL CHECK (capacity_gib > 0),
    mount_dir    TEXT,                         -- 预期挂载目录（如 /mnt/data）
    fs_uuid      TEXT,                         -- 预期文件系统 UUID（小写）
    created_at   TEXT    NOT NULL DEFAULT (datetime('now', 'localtime'))
);

-- 值班员按节点上报的全量挂载清单（保留历史，最新一份 = 该节点 MAX(seq)）
-- 同一节点只接受序号严格更高的清单；空清单对应 entry_count = 0
CREATE TABLE IF NOT EXISTS mount_report (
    id             INTEGER PRIMARY KEY AUTOINCREMENT,
    node           TEXT    NOT NULL,
    seq            INTEGER NOT NULL CHECK (seq >= 0),
    entry_count    INTEGER NOT NULL CHECK (entry_count >= 0),
    entries_json   TEXT    NOT NULL,           -- 规范化后的 [{"mount_dir":...,"fs_uuid":...}]
    entries_digest TEXT    NOT NULL,           -- 清单规范内容的 SHA-256，用于审计
    submitted_at   TEXT    NOT NULL DEFAULT (datetime('now', 'localtime')),
    UNIQUE (node, seq)
);

CREATE INDEX IF NOT EXISTS idx_mount_report_node_seq
    ON mount_report (node, seq DESC);

-- 持久卷声明：带申请容量（整数 GiB）
CREATE TABLE IF NOT EXISTS pvc (
    id           INTEGER PRIMARY KEY AUTOINCREMENT,
    name         TEXT    NOT NULL UNIQUE,
    request_gib  INTEGER NOT NULL CHECK (request_gib > 0),
    created_at   TEXT    NOT NULL DEFAULT (datetime('now', 'localtime'))
);

-- PV-PVC 绑定：一个 PV 最多分给一个 PVC，一个 PVC 最多绑定一次
CREATE TABLE IF NOT EXISTS binding (
    id         INTEGER PRIMARY KEY AUTOINCREMENT,
    pv_id      INTEGER NOT NULL UNIQUE REFERENCES pv(id),
    pvc_id     INTEGER NOT NULL UNIQUE REFERENCES pvc(id),
    run_id     INTEGER REFERENCES pod_run(id),
    created_at TEXT    NOT NULL DEFAULT (datetime('now', 'localtime'))
);

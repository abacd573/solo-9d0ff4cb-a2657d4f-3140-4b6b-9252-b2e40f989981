"""Kubernetes 本地卷调度演练页（Flask + SQLite）。

业务规则
--------
1. 页面录入带节点的本地 PV（含容量）和待用 PVC（含容量）。
2. 为 Pod 选择候选节点和所需 PVC 后提交一次调度：
   - 已绑定的 PVC 沿用原卷，使用它的 Pod 只能调度到该卷所在节点。
   - 对每个候选节点，尝试用该节点上仍空闲、且容量足够的 PV 满足全部未绑定 PVC
     （降序贪心 + 最小适配），只要有一个候选节点可行即选定该节点并落库新绑定。
   - 所有候选节点都凑不齐 → 说明卡点，保留原有绑定，本次不新增任何绑定。
3. 挂载核对（防止克隆盘沿用原文件系统 UUID 造成两个「同一块盘」）：
   - PV 可登记预期挂载目录与预期文件系统 UUID；未登记的卷按原规则调度。
   - 值班员按节点上报带序号的全量挂载清单；空清单表示该节点已无挂载。
   - 每个节点只接受序号严格更高的清单，重启后仍沿用各节点最新一份。
   - 已登记卷只有在「预期节点、预期目录挂着登记 UUID」且该 UUID 在
     所有节点最新清单里只出现一次时，才可用于新绑定；重复 UUID 及其所在
     节点/目录在页面列出。核对只读最新快照，所以其他节点上报撤下副本后，
     原卷无需重报即恢复资格。
   - 核对不通过的卷保留已有绑定，但拒绝依赖该绑定的新调度并说明原因。
4. 并发安全：
   - SQLite 调度事务以 BEGIN IMMEDIATE 开启，提交串行化；清单上报同样先拿写锁，
     因此一次调度的判定与绑定基于同一份已提交的挂载状态（pod_run.mount_state
     记录该快照摘要，便于审计）；
   - binding 表 pv_id / pvc_id 均为 UNIQUE，数据库层面兜底，
     同一 PVC 只绑定一次、同一 PV 只分给一个 PVC。
"""

import hashlib
import json
import os
import posixpath
import re
import sqlite3

from flask import (
    Flask,
    flash,
    g,
    jsonify,
    redirect,
    render_template,
    request,
    url_for,
)

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
DB_PATH = os.environ.get("SCHED_DB_PATH", os.path.join(BASE_DIR, "data", "sched.db"))
SCHEMA_PATH = os.path.join(BASE_DIR, "schema.sql")

app = Flask(__name__)
app.config["SECRET_KEY"] = os.environ.get("SECRET_KEY", "local-drill-secret-key")


# --------------------------------------------------------------------------- #
# 数据库连接
# --------------------------------------------------------------------------- #
def get_db():
    if "db" not in g:
        os.makedirs(os.path.dirname(DB_PATH), exist_ok=True)
        conn = sqlite3.connect(DB_PATH, timeout=30)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA foreign_keys = ON")
        conn.execute("PRAGMA journal_mode = WAL")
        conn.execute("PRAGMA busy_timeout = 30000")
        g.db = conn
    return g.db


@app.teardown_appcontext
def close_db(exc):
    db = g.pop("db", None)
    if db is not None:
        db.close()


def init_db():
    """建表（幂等，容器启动时执行），并给旧库补齐新增列。"""
    os.makedirs(os.path.dirname(DB_PATH), exist_ok=True)
    conn = sqlite3.connect(DB_PATH)
    try:
        conn.execute("PRAGMA journal_mode = WAL")
        with open(SCHEMA_PATH, "r", encoding="utf-8") as f:
            conn.executescript(f.read())
        _migrate(conn)
        conn.commit()
    finally:
        conn.close()


def _migrate(conn):
    """就地升级演练库：CREATE TABLE IF NOT EXISTS 不会给老表加列。"""
    pv_cols = {row[1] for row in conn.execute("PRAGMA table_info(pv)")}
    for name in ("mount_dir", "fs_uuid"):
        if name not in pv_cols:
            conn.execute(f"ALTER TABLE pv ADD COLUMN {name} TEXT")
    run_cols = {row[1] for row in conn.execute("PRAGMA table_info(pod_run)")}
    if "mount_state" not in run_cols:
        conn.execute(
            "ALTER TABLE pod_run ADD COLUMN mount_state TEXT NOT NULL DEFAULT ''"
        )
    # 旧 PV 若有登记但 fs_uuid 大小写不一，统一成小写以便精确比对
    conn.execute(
        "UPDATE pv SET fs_uuid = lower(trim(fs_uuid))"
        " WHERE fs_uuid IS NOT NULL AND fs_uuid != lower(trim(fs_uuid))"
    )


# --------------------------------------------------------------------------- #
# 辅助
# --------------------------------------------------------------------------- #
def _parse_csv(raw):
    """把表单里的逗号/空白分隔文本解析成去重、去空、保序的列表。"""
    seen = set()
    items = []
    for part in raw.replace("，", ",").split(","):
        name = part.strip()
        if name and name not in seen:
            seen.add(name)
            items.append(name)
    return items


def _parse_int(raw, field):
    try:
        value = int(str(raw).strip())
    except (TypeError, ValueError):
        raise ValueError(f"{field}必须是正整数（GiB）")
    if value <= 0:
        raise ValueError(f"{field}必须大于 0")
    return value


# --------------------------------------------------------------------------- #
# 挂载清单：解析、规范化、最新快照与核对
# --------------------------------------------------------------------------- #
_UUID_RE = re.compile(r"^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$")


def _normalize_uuid(raw, field="UUID"):
    value = str(raw).strip().strip("\"'").strip()
    if value.lower().startswith("uuid="):
        value = value[5:].strip().strip("\"'")
    value = value.lower()
    if not _UUID_RE.match(value):
        raise ValueError(
            f"{field} 格式不合法：{raw!r}，应为 8-4-4-4-12 的十六进制 UUID"
        )
    return value


def _normalize_mount_dir(raw):
    value = str(raw).strip()
    if not value:
        raise ValueError("挂载目录不能为空")
    if not value.startswith("/"):
        raise ValueError(f"挂载目录必须是绝对路径：{raw!r}")
    if any(ch.isspace() or ord(ch) < 32 for ch in value):
        raise ValueError(f"挂载目录不能包含空白或控制字符：{raw!r}")
    # 统一斜杠、去掉多余分隔符，避免同一目录因写法不同核对失败
    normalized = posixpath.normpath(value)
    if normalized.startswith("//"):
        normalized = "/" + normalized.lstrip("/")
    if not normalized.startswith("/"):
        raise ValueError(f"挂载目录必须是绝对路径：{raw!r}")
    return normalized


def _parse_mount_entries(raw):
    """解析值班员填写的挂载清单。

    每行一条挂载：目录 + UUID，二者用逗号或空白分隔；空行与 # 注释忽略。
    整段文本为空 → 空清单（该节点已无挂载）。同一份清单内目录不可重复。
    """
    entries = []
    seen_dirs = {}
    for lineno, line in enumerate(str(raw or "").splitlines(), start=1):
        text = line.strip()
        if not text or text.startswith("#"):
            continue
        parts = [p for p in re.split(r"[,\t ]+", text) if p]
        if len(parts) != 2:
            raise ValueError(
                f"第 {lineno} 行格式不对：{text!r}，应为「目录 UUID」（逗号或空格分隔）"
            )
        mount_dir = _normalize_mount_dir(parts[0])
        fs_uuid = _normalize_uuid(parts[1])
        if mount_dir in seen_dirs:
            raise ValueError(
                f"第 {lineno} 行目录 {mount_dir} 与第 {seen_dirs[mount_dir]} 行重复，"
                "同一份清单内挂载目录必须唯一"
            )
        seen_dirs[mount_dir] = lineno
        entries.append({"mount_dir": mount_dir, "fs_uuid": fs_uuid})
    # 规范排序，便于生成稳定摘要（顺序不影响语义）
    entries.sort(key=lambda e: (e["mount_dir"], e["fs_uuid"]))
    return entries


def _entries_digest(entries):
    canonical = json.dumps(
        [[e["mount_dir"], e["fs_uuid"]] for e in entries],
        ensure_ascii=False, separators=(",", ":"),
    )
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def _load_mount_state(db):
    """读取每个节点最新一份已提交清单（MAX(seq)），构造核对所需快照。

    必须在调度事务（BEGIN IMMEDIATE）内或上报提交之后读取，
    这样一次调度的判定与绑定基于同一份已提交的挂载状态。
    """
    rows = db.execute(
        """
        SELECT r.*
          FROM mount_report r
          JOIN (
                SELECT node, MAX(seq) AS max_seq
                  FROM mount_report
                 GROUP BY node
               ) m
            ON m.node = r.node AND m.max_seq = r.seq
         ORDER BY r.node
        """
    ).fetchall()

    reports = {}
    uuid_places = {}
    snap_parts = []
    for row in rows:
        entries = json.loads(row["entries_json"])
        by_dir = {e["mount_dir"]: e["fs_uuid"] for e in entries}
        reports[row["node"]] = {
            "node": row["node"],
            "seq": row["seq"],
            "entries": entries,
            "by_dir": by_dir,
            "submitted_at": row["submitted_at"],
            "digest": row["entries_digest"],
        }
        for e in entries:
            uuid_places.setdefault(e["fs_uuid"], []).append(
                {"node": row["node"], "mount_dir": e["mount_dir"]}
            )
        snap_parts.append(
            f"{row['node']}#{row['seq']}#{row['entries_digest'][:12]}"
        )

    duplicates = {
        uuid: places
        for uuid, places in uuid_places.items()
        if len(places) > 1
    }
    return {
        "reports": reports,
        "uuid_places": uuid_places,
        "duplicates": duplicates,
        "snapshot": ",".join(snap_parts),
    }


def _pv_registered(pv):
    return bool(pv["mount_dir"] and pv["fs_uuid"])


def _pv_mount_check(pv, mount_state):
    """核对单个 PV 的预期挂载。

    返回 (ok, reason)：
      - 未登记目录/UUID 的卷按原规则调度，恒为 ok；
      - 已登记卷必须同时满足：
          1) 预期节点最新清单里，预期目录挂着的正是登记 UUID；
          2) 该 UUID 在所有节点最新清单里只出现一次（本地盘克隆会沿用 UUID）。
    核对只读最新清单，因此其他节点上报撤下副本后，原卷无需重报即恢复资格。
    """
    if not _pv_registered(pv):
        return True, None

    node, mount_dir, fs_uuid = pv["node"], pv["mount_dir"], pv["fs_uuid"]
    report = mount_state["reports"].get(node)
    if report is None:
        return False, f"节点 {node} 尚未上报挂载清单，无法核对"

    actual = report["by_dir"].get(mount_dir)
    if actual is None:
        return False, (
            f"节点 {node} 最新清单（序号 {report['seq']}）中没有目录 {mount_dir}"
        )
    if actual != fs_uuid:
        return False, (
            f"节点 {node} 目录 {mount_dir} 挂着 UUID {actual}，"
            f"与登记 UUID {fs_uuid} 不符"
        )

    places = mount_state["uuid_places"].get(fs_uuid, [])
    if len(places) > 1:
        detail = "、".join(
            f"{p['node']}:{p['mount_dir']}" for p in places
        )
        return False, (
            f"UUID {fs_uuid} 在最新清单中出现 {len(places)} 次（{detail}），"
            "疑似克隆盘，无法确定唯一挂载点"
        )

    return True, None


def _mount_status_map(pvs, mount_state):
    """返回 {pv_id: (ok, reason)}，供调度与页面共用。"""
    return {pv["id"]: _pv_mount_check(pv, mount_state) for pv in pvs}


def _rollback_quietly(db):
    """回滚事务；连接已不在事务态时忽略错误，保证异常路径不二次抛错。"""
    try:
        db.execute("ROLLBACK")
    except sqlite3.Error:
        pass


def _load_snapshot(db):
    """读取当前 PV / PVC / 绑定 / 调度记录 / 挂载清单，供页面渲染。"""
    pvs = db.execute(
        "SELECT * FROM pv ORDER BY node, name"
    ).fetchall()
    pvcs = db.execute(
        "SELECT * FROM pvc ORDER BY name"
    ).fetchall()
    bindings = db.execute(
        """
        SELECT b.id, b.pv_id, b.pvc_id, b.run_id, b.created_at,
               p.name AS pv_name, p.node AS pv_node, p.capacity_gib,
               p.mount_dir AS pv_mount_dir, p.fs_uuid AS pv_fs_uuid,
               c.name AS pvc_name, c.request_gib
          FROM binding b
          JOIN pv p  ON p.id = b.pv_id
          JOIN pvc c ON c.id = b.pvc_id
         ORDER BY b.id
        """
    ).fetchall()
    runs = db.execute(
        "SELECT * FROM pod_run ORDER BY id DESC LIMIT 20"
    ).fetchall()
    mount_state = _load_mount_state(db)
    mount_status = _mount_status_map(pvs, mount_state)
    return pvs, pvcs, bindings, runs, mount_state, mount_status


def _try_node(node, pvc_rows, pv_by_id, bound_by_pvc, bound_pv_ids,
              mount_status):
    """判断某节点能否满足本次全部 PVC。

    返回 (plan, reason)：
      plan   —— 可行时为 {pvc_id: pv_id} 的新绑定方案（只含未绑定 PVC）
      reason —— 不可行时的人类可读卡点说明
    纯读操作，不写库；调用方在 IMMEDIATE 事务里串行调用。
    """
    plan = {}

    # 1) 已绑定 PVC：沿用原卷，原卷不在本节点即否决
    #    （绑定卷挂载核对不通过的情况已在 _do_schedule 统一拦截）
    for pvc in pvc_rows:
        existing = bound_by_pvc.get(pvc["id"])
        if existing is None:
            continue
        pv = pv_by_id[existing["pv_id"]]
        if pv["node"] != node:
            return None, (
                f"PVC {pvc['name']} 已绑定卷 {pv['name']}（节点 {pv['node']}），"
                f"Pod 只能去 {pv['node']}，候选节点 {node} 不满足"
            )

    # 2) 未绑定 PVC：申请量大的先挑，同容量按名字稳定排序
    unbound = [p for p in pvc_rows if p["id"] not in bound_by_pvc]
    unbound.sort(key=lambda p: (-p["request_gib"], p["name"]))

    # 3) 该节点上仍空闲的本地卷：排除全局已绑定的卷；
    #    plan.values() 再排除本次方案内已占用的卷。
    #    挂载核对不通过的登记卷不能用于新绑定。
    free_pvs = [
        pv for pv in pv_by_id.values()
        if pv["node"] == node and pv["id"] not in bound_pv_ids
    ]
    usable_pvs = [pv for pv in free_pvs if mount_status[pv["id"]][0]]
    rejected_pvs = [pv for pv in free_pvs if not mount_status[pv["id"]][0]]

    for pvc in unbound:
        candidates = [
            pv for pv in usable_pvs
            if pv["id"] not in plan.values()
            and pv["capacity_gib"] >= pvc["request_gib"]
        ]
        if not candidates:
            free_on_node = [
                pv for pv in usable_pvs if pv["id"] not in plan.values()
            ]
            reject_detail = ""
            if rejected_pvs:
                reject_detail = "；另有挂载核对未通过的卷不可用：" + "；".join(
                    f"{pv['name']}（{mount_status[pv['id']][1]}）"
                    for pv in rejected_pvs
                )
            free_word = "可用" if rejected_pvs else ""
            if not free_on_node:
                reason = (
                    f"节点 {node} 上已无{free_word}空闲本地卷可分配给 "
                    f"PVC {pvc['name']}（申请 {pvc['request_gib']} GiB）"
                    + reject_detail
                )
            else:
                detail = "、".join(
                    f"{pv['name']} {pv['capacity_gib']}GiB" for pv in free_on_node
                )
                reason = (
                    f"节点 {node} 上没有容量 ≥ {pvc['request_gib']} GiB 的{free_word}空闲卷"
                    f"可分配给 PVC {pvc['name']}（剩余空闲卷：{detail}）"
                    + reject_detail
                )
            return None, reason
        # 最小适配：能装下的卷里选容量最小的，给大 PVC 留大卷
        chosen = min(candidates, key=lambda pv: (pv["capacity_gib"], pv["name"]))
        plan[pvc["id"]] = chosen["id"]

    return plan, None


def _do_schedule(db, pod_name, candidate_nodes, pvc_rows, pv_by_id,
                 bound_by_pvc, bound_pv_ids, mount_state, mount_status):
    """在已开启的 IMMEDIATE 事务内执行调度，返回 (status, node, message, run_id)。"""
    snapshot = mount_state["snapshot"]

    # 0) 依赖的已有绑定若所在卷挂载核对不通过：保留绑定，但拒绝本次新调度
    bad_bound = []
    for pvc in pvc_rows:
        existing = bound_by_pvc.get(pvc["id"])
        if existing is None:
            continue
        pv = pv_by_id[existing["pv_id"]]
        ok, reason = mount_status[pv["id"]]
        if not ok:
            bad_bound.append(
                f"PVC {pvc['name']} 已绑定卷 {pv['name']}（节点 {pv['node']}），"
                f"但该卷挂载核对未通过：{reason}"
            )
    if bad_bound:
        reason_text = (
            "保留原有绑定，拒绝依赖该绑定的新调度：" + "；".join(bad_bound)
        )
        db.execute(
            "INSERT INTO pod_run (pod_name, candidate_nodes, required_pvcs,"
            " status, selected_node, message, mount_state)"
            " VALUES (?, ?, ?, 'failed', NULL, ?, ?)",
            (
                pod_name,
                ",".join(candidate_nodes),
                ",".join(p["name"] for p in pvc_rows),
                reason_text,
                snapshot,
            ),
        )
        return "failed", None, reason_text, None

    # 已绑定 PVC 会把候选节点收敛到原卷所在节点
    forced_nodes = {
        pv_by_id[bound_by_pvc[pvc["id"]]["pv_id"]]["node"]
        for pvc in pvc_rows
        if pvc["id"] in bound_by_pvc
    }
    effective_nodes = [
        n for n in candidate_nodes
        if not forced_nodes or n in forced_nodes
    ]

    failure_reasons = []
    for node in effective_nodes:
        plan, reason = _try_node(
            node, pvc_rows, pv_by_id, bound_by_pvc, bound_pv_ids, mount_status
        )
        if plan is not None:
            cur = db.execute(
                "INSERT INTO pod_run (pod_name, candidate_nodes, required_pvcs,"
                " status, selected_node, message, mount_state)"
                " VALUES (?, ?, ?, 'success', ?, ?, ?)",
                (
                    pod_name,
                    ",".join(candidate_nodes),
                    ",".join(p["name"] for p in pvc_rows),
                    node,
                    f"已选定节点 {node}，新增 {len(plan)} 条绑定"
                    + ("，其余 PVC 沿用原卷" if len(plan) < len(pvc_rows) else ""),
                    snapshot,
                ),
            )
            run_id = cur.lastrowid
            for pvc_id, pv_id in plan.items():
                # UNIQUE(pv_id)/UNIQUE(pvc_id) 兜底：并发下撞车即 IntegrityError，
                # 由上层回滚整笔事务，原有绑定不受影响
                db.execute(
                    "INSERT INTO binding (pv_id, pvc_id, run_id) VALUES (?, ?, ?)",
                    (pv_id, pvc_id, run_id),
                )
            return "success", node, "调度成功", run_id
        failure_reasons.append(f"[{node}] {reason}")

    reason_text = "；".join(failure_reasons)
    if forced_nodes and not effective_nodes:
        reason_text = (
            f"候选节点 {candidate_nodes} 与已绑定 PVC 强制要求的节点 "
            f"{sorted(forced_nodes)} 无交集"
        )
    db.execute(
        "INSERT INTO pod_run (pod_name, candidate_nodes, required_pvcs,"
        " status, selected_node, message, mount_state)"
        " VALUES (?, ?, ?, 'failed', NULL, ?, ?)",
        (
            pod_name,
            ",".join(candidate_nodes),
            ",".join(p["name"] for p in pvc_rows),
            f"所有候选节点都凑不齐，未新增任何绑定。{reason_text}",
            snapshot,
        ),
    )
    return "failed", None, reason_text, None


# --------------------------------------------------------------------------- #
# 路由
# --------------------------------------------------------------------------- #
@app.route("/")
def index():
    db = get_db()
    pvs, pvcs, bindings, runs, mount_state, mount_status = _load_snapshot(db)
    return render_template(
        "index.html",
        pvs=pvs,
        pvcs=pvcs,
        bindings=bindings,
        runs=runs,
        mount_state=mount_state,
        mount_status=mount_status,
    )


@app.route("/state")
def state():
    """JSON 快照，供自动化试跑脚本核对库内状态。"""
    db = get_db()
    pvs, pvcs, bindings, runs, mount_state, mount_status = _load_snapshot(db)
    reports = mount_state["reports"]
    return jsonify(
        {
            "pvs": [
                dict(row, mount_ok=mount_status[row["id"]][0],
                     mount_reason=mount_status[row["id"]][1])
                for row in pvs
            ],
            "pvcs": [dict(row) for row in pvcs],
            "bindings": [dict(row) for row in bindings],
            "runs": [dict(row) for row in runs],
            "mount_reports": [
                {
                    "node": r["node"],
                    "seq": r["seq"],
                    "entry_count": len(r["entries"]),
                    "entries": r["entries"],
                    "digest": r["digest"],
                    "submitted_at": r["submitted_at"],
                }
                for r in reports.values()
            ],
            "mount_snapshot": mount_state["snapshot"],
            "mount_history": [
                {
                    "node": row["node"],
                    "seq": row["seq"],
                    "entry_count": row["entry_count"],
                    "entries": json.loads(row["entries_json"]),
                    "digest": row["entries_digest"],
                    "submitted_at": row["submitted_at"],
                }
                for row in db.execute(
                    "SELECT * FROM mount_report ORDER BY node, seq"
                ).fetchall()
            ],
            "duplicate_uuids": [
                {"fs_uuid": uuid, "places": places}
                for uuid, places in sorted(mount_state["duplicates"].items())
            ],
            "run_count": db.execute(
                "SELECT COUNT(*) FROM pod_run"
            ).fetchone()[0],
            "run_success": db.execute(
                "SELECT COUNT(*) FROM pod_run WHERE status='success'"
            ).fetchone()[0],
            "run_failed": db.execute(
                "SELECT COUNT(*) FROM pod_run WHERE status='failed'"
            ).fetchone()[0],
        }
    )


@app.route("/pv-mounts", methods=["POST"])
def update_pv_mount():
    """为已有 PV 登记/修改预期挂载目录与 UUID（两栏都留空 = 取消登记）。"""
    name = request.form.get("name", "").strip()
    mount_dir_raw = request.form.get("mount_dir", "")
    fs_uuid_raw = request.form.get("fs_uuid", "")
    try:
        if not name:
            raise ValueError("PV 名称不能为空")
        mount_dir = mount_dir_raw.strip()
        fs_uuid = fs_uuid_raw.strip()
        if bool(mount_dir) != bool(fs_uuid):
            raise ValueError("预期挂载目录与 UUID 必须同时填写或同时留空")
        if mount_dir:
            mount_dir = _normalize_mount_dir(mount_dir)
            fs_uuid = _normalize_uuid(fs_uuid)
        else:
            mount_dir, fs_uuid = None, None
        db = get_db()
        cur = db.execute(
            "UPDATE pv SET mount_dir = ?, fs_uuid = ? WHERE name = ?",
            (mount_dir, fs_uuid, name),
        )
        if cur.rowcount == 0:
            db.rollback()
            flash(f"PV {name} 不存在，未登记挂载信息", "error")
        else:
            db.commit()
            if mount_dir:
                flash(
                    f"已为 PV {name} 登记预期挂载：目录 {mount_dir}，UUID {fs_uuid}",
                    "success",
                )
            else:
                flash(f"已取消 PV {name} 的挂载登记，按原规则调度", "success")
    except ValueError as exc:
        flash(str(exc), "error")
    return redirect(url_for("index"))


@app.route("/mount-reports", methods=["POST"])
def create_mount_report():
    """值班员上报某节点带序号的全量挂载清单。

    只接受序号严格高于该节点已收到最新清单的上报；空文本表示该节点已无挂载。
    """
    node = request.form.get("node", "").strip()
    raw_seq = request.form.get("seq", "").strip()
    raw_entries = request.form.get("entries", "")
    try:
        if not node:
            raise ValueError("节点不能为空")
        try:
            seq = int(raw_seq)
        except ValueError:
            raise ValueError("序号必须是整数")
        if seq < 0:
            raise ValueError("序号不能为负数")
        entries = _parse_mount_entries(raw_entries)
        digest = _entries_digest(entries)

        db = get_db()
        db.isolation_level = None
        db.execute("BEGIN IMMEDIATE")
        try:
            latest = db.execute(
                "SELECT MAX(seq) FROM mount_report WHERE node = ?", (node,)
            ).fetchone()[0]
            if latest is not None and seq <= latest:
                db.execute("ROLLBACK")
                flash(
                    f"拒绝节点 {node} 序号 {seq} 的清单：该节点已收到序号 {latest} 的"
                    "更新清单，只接受序号更高的上报",
                    "error",
                )
                return redirect(url_for("index"))
            db.execute(
                "INSERT INTO mount_report"
                " (node, seq, entry_count, entries_json, entries_digest)"
                " VALUES (?, ?, ?, ?, ?)",
                (
                    node, seq, len(entries),
                    json.dumps(entries, ensure_ascii=False, separators=(",", ":")),
                    digest,
                ),
            )
            db.execute("COMMIT")
        except Exception:
            _rollback_quietly(db)
            raise
        finally:
            db.isolation_level = ""

        if entries:
            flash(
                f"已接收节点 {node} 序号 {seq} 的挂载清单："
                f"{len(entries)} 条挂载（摘要 {digest[:12]}）",
                "success",
            )
        else:
            flash(
                f"已接收节点 {node} 序号 {seq} 的空清单：该节点已无挂载",
                "success",
            )
    except ValueError as exc:
        flash(str(exc), "error")
    return redirect(url_for("index"))


@app.route("/pvs", methods=["POST"])
def create_pv():
    name = request.form.get("name", "").strip()
    node = request.form.get("node", "").strip()
    try:
        capacity = _parse_int(request.form.get("capacity_gib"), "容量")
        if not name:
            raise ValueError("PV 名称不能为空")
        if not node:
            raise ValueError("节点不能为空")
        mount_dir = request.form.get("mount_dir", "").strip()
        fs_uuid = request.form.get("fs_uuid", "").strip()
        if bool(mount_dir) != bool(fs_uuid):
            raise ValueError("预期挂载目录与 UUID 必须同时填写或同时留空")
        if mount_dir:
            mount_dir = _normalize_mount_dir(mount_dir)
            fs_uuid = _normalize_uuid(fs_uuid)
        else:
            mount_dir, fs_uuid = None, None
        db = get_db()
        db.execute(
            "INSERT INTO pv (name, node, capacity_gib, mount_dir, fs_uuid)"
            " VALUES (?, ?, ?, ?, ?)",
            (name, node, capacity, mount_dir, fs_uuid),
        )
        db.commit()
        extra = (
            f"，登记挂载 {mount_dir} / {fs_uuid}" if mount_dir else ""
        )
        flash(f"已录入本地 PV {name}（节点 {node}，{capacity} GiB{extra}）", "success")
    except sqlite3.IntegrityError:
        db.rollback()
        flash(f"PV 名称 {name} 已存在，未重复录入", "error")
    except ValueError as exc:
        flash(str(exc), "error")
    return redirect(url_for("index"))


@app.route("/pvcs", methods=["POST"])
def create_pvc():
    name = request.form.get("name", "").strip()
    try:
        request_gib = _parse_int(request.form.get("request_gib"), "申请容量")
        if not name:
            raise ValueError("PVC 名称不能为空")
        db = get_db()
        db.execute(
            "INSERT INTO pvc (name, request_gib) VALUES (?, ?)",
            (name, request_gib),
        )
        db.commit()
        flash(f"已录入 PVC {name}（申请 {request_gib} GiB）", "success")
    except sqlite3.IntegrityError:
        db.rollback()
        flash(f"PVC 名称 {name} 已存在，未重复录入", "error")
    except ValueError as exc:
        flash(str(exc), "error")
    return redirect(url_for("index"))


@app.route("/schedule", methods=["POST"])
def schedule():
    pod_name = request.form.get("pod_name", "").strip() or "未命名Pod"
    candidate_nodes = _parse_csv(request.form.get("candidate_nodes", ""))
    # 复选框同名多值，必须用 getlist
    pvc_names = _parse_csv(",".join(request.form.getlist("required_pvcs")))

    if not candidate_nodes:
        flash("至少填写一个候选节点", "error")
        return redirect(url_for("index"))
    if not pvc_names:
        flash("至少选择一个所需 PVC", "error")
        return redirect(url_for("index"))

    db = get_db()
    # BEGIN IMMEDIATE：立刻获取 RESERVED 写锁，并发调度在这里排队，避免死锁
    db.isolation_level = None
    db.execute("BEGIN IMMEDIATE")
    try:
        placeholders = ",".join("?" for _ in pvc_names)
        pvc_rows = db.execute(
            f"SELECT * FROM pvc WHERE name IN ({placeholders})", pvc_names
        ).fetchall()
        found_names = {row["name"] for row in pvc_rows}
        missing = [n for n in pvc_names if n not in found_names]
        if missing:
            _rollback_quietly(db)
            flash(f"PVC 不存在：{', '.join(missing)}，本次未调度", "error")
            return redirect(url_for("index"))

        # 按表单顺序还原 PVC 列表（IN 查询不保证顺序）
        pvc_by_name = {row["name"]: row for row in pvc_rows}
        pvc_rows = [pvc_by_name[n] for n in pvc_names]

        pv_rows = db.execute("SELECT * FROM pv").fetchall()
        pv_by_id = {row["id"]: row for row in pv_rows}
        bound_rows = db.execute("SELECT * FROM binding").fetchall()
        bound_by_pvc = {row["pvc_id"]: row for row in bound_rows}
        bound_pv_ids = {row["pv_id"] for row in bound_rows}

        # 兜底一致性检查：已绑定卷必须还在
        for row in bound_rows:
            if row["pv_id"] not in pv_by_id:
                _rollback_quietly(db)
                flash("数据异常：绑定引用的 PV 不存在，已中止", "error")
                return redirect(url_for("index"))

        # 判定与绑定共用同一份已提交的挂载状态：在 IMMEDIATE 事务内读取，
        # 期间上报清单同样要拿写锁，因此不会读到半套状态
        mount_state = _load_mount_state(db)
        mount_status = _mount_status_map(pv_rows, mount_state)

        status, node, reason, _ = _do_schedule(
            db, pod_name, candidate_nodes, pvc_rows, pv_by_id,
            bound_by_pvc, bound_pv_ids, mount_state, mount_status,
        )

        if status == "success":
            db.execute("COMMIT")
            # 提交后再查一次，展示本次实际落库的绑定
            fresh = db.execute(
                """
                SELECT p.name AS pv_name, p.node, c.name AS pvc_name
                  FROM binding b
                  JOIN pv p ON p.id = b.pv_id
                  JOIN pvc c ON c.id = b.pvc_id
                 WHERE c.name IN ({})
                 ORDER BY c.name
                """.format(",".join("?" for _ in pvc_names)),
                pvc_names,
            ).fetchall()
            detail = "；".join(
                f"PVC {r['pvc_name']} → 卷 {r['pv_name']}（节点 {r['node']}）"
                for r in fresh
            )
            flash(
                f"Pod {pod_name} 调度成功：选定节点 {node}。绑定：{detail}",
                "success",
            )
        else:
            # 失败也提交 pod_run 审计记录；INSERT binding 一条都没执行，
            # 原有绑定原样保留
            db.execute("COMMIT")
            flash(
                f"Pod {pod_name} 调度失败，保留原有绑定、本次不新增。卡点：{reason}",
                "error",
            )
    except sqlite3.IntegrityError as exc:
        # 并发下 UNIQUE(pv_id)/UNIQUE(pvc_id) 撞车：整笔回滚
        _rollback_quietly(db)
        flash(
            f"并发冲突：所需卷或 PVC 刚被其他请求占用（{exc}），本次提交已回滚，"
            "原有绑定不受影响，请重试",
            "error",
        )
    except Exception:
        _rollback_quietly(db)
        raise
    finally:
        db.isolation_level = ""
    return redirect(url_for("index"))


@app.route("/reset", methods=["POST"])
def reset():
    """清空演练数据（含挂载清单），方便反复试跑。"""
    db = get_db()
    db.execute("PRAGMA foreign_keys = OFF")
    db.execute("DELETE FROM binding")
    db.execute("DELETE FROM pod_run")
    db.execute("DELETE FROM pv")
    db.execute("DELETE FROM pvc")
    db.execute("DELETE FROM mount_report")
    db.execute("PRAGMA foreign_keys = ON")
    db.commit()
    flash("已清空全部 PV、PVC、绑定、调度记录与挂载清单", "success")
    return redirect(url_for("index"))


if __name__ == "__main__":
    init_db()
    app.run(host="0.0.0.0", port=5000)

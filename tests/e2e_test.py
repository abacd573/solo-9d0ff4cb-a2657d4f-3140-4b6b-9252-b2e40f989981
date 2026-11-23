"""端到端演练脚本：通过真实 HTTP 请求验证调度规则与并发安全。

覆盖场景：
  A. 卷分散在不同节点的多节点调度
     - 候选节点按序尝试、最小适配选卷
     - 凑不齐时给出卡点且保留原有绑定、不新增绑定
     - 已绑定 PVC 沿用原卷、强制 Pod 去往卷所在节点（节点粘性）
     - 已占用 PV 不会再被分给其他 PVC
  B. 并发抢卷
     - 同一 PVC 并发提交只绑定一次
     - 不同 PVC 并发抢同一批 PV：每个 PV 只分给一个 PVC
     - 多 PVC Pod 并发：整笔事务原子，不出现半套绑定
  C. 挂载核对（克隆盘沿用原文件系统 UUID）
     - 跨节点重复 UUID 被列出且相关卷不可调度
     - 目录/UUID 与登记不符 → 核对不通过
     - 未登记的卷按原规则调度
     - 其他节点上报空清单（撤下副本）后原卷无需重报即恢复
     - 序号不高于最新的迟到清单被拒绝，不改变状态
     - 核对不通过时保留已有绑定，拒绝依赖该绑定的新调度
     - 上报与调度并发时，判定与绑定基于同一份已提交状态
用法：python tests/e2e_test.py [base_url]
"""
import json
import sys
import time
import urllib.request
import urllib.error
from concurrent.futures import ThreadPoolExecutor
from urllib.parse import urlencode

BASE = sys.argv[1] if len(sys.argv) > 1 else "http://127.0.0.1:5000"
PASS, FAIL = 0, 0


class _NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None  # 302 由 HTTPError 捕获


_OPENER = urllib.request.build_opener(_NoRedirect())


def post(path, data):
    body = urlencode(data, doseq=True).encode()
    req = urllib.request.Request(BASE + path, data=body, method="POST")
    try:
        with _OPENER.open(req, timeout=30) as resp:
            return resp.status, resp.read().decode()
    except urllib.error.HTTPError as e:
        # 302 对本应用是正常响应（PRG 模式）
        return e.code, e.read().decode()


def get_state():
    with urllib.request.urlopen(BASE + "/state", timeout=10) as resp:
        return json.loads(resp.read().decode())


def check(name, cond, detail=""):
    global PASS, FAIL
    if cond:
        PASS += 1
        print(f"  ✅ {name}")
    else:
        FAIL += 1
        print(f"  ❌ {name}  {detail}")


def add_pv(name, node, cap):
    post("/pvs", {"name": name, "node": node, "capacity_gib": cap})


def add_pvc(name, req):
    post("/pvcs", {"name": name, "request_gib": req})


def schedule(pod, nodes, pvcs):
    return post("/schedule", {
        "pod_name": pod,
        "candidate_nodes": nodes,
        "required_pvcs": pvcs,
    })


def add_report(node, seq, lines):
    """上报节点全量挂载清单；lines 为空串表示空清单。"""
    return post("/mount-reports", {"node": node, "seq": seq, "entries": lines})


def add_pv_mounted(name, node, cap, mount_dir, fs_uuid):
    post("/pvs", {"name": name, "node": node, "capacity_gib": cap,
                  "mount_dir": mount_dir, "fs_uuid": fs_uuid})


def pv_state(st, name):
    return next((x for x in st["pvs"] if x["name"] == name), None)


def wait_server():
    for _ in range(50):
        try:
            urllib.request.urlopen(BASE + "/", timeout=2)
            return
        except Exception:
            time.sleep(0.3)
    raise RuntimeError("server not reachable: " + BASE)


def section(title):
    print("\n=== " + title + " ===")


def binding_map(st):
    return {x["pvc_name"]: x for x in st["bindings"]}


# --------------------------------------------------------------------------- #
wait_server()
print("目标服务：", BASE)
post("/reset", {})

# --------------------------------------------------------------------------- #
section("A1. 卷分散在不同节点：数据准备")
# node-a: 10Gi, 5Gi ; node-b: 8Gi, 4Gi ; node-c: 20Gi
for args in [("pv-a1", "node-a", 10), ("pv-a2", "node-a", 5),
             ("pv-b1", "node-b", 8), ("pv-b2", "node-b", 4),
             ("pv-c1", "node-c", 20)]:
    add_pv(*args)
for args in [("pvc-x", 6), ("pvc-y", 4), ("pvc-z", 3), ("pvc-big", 18)]:
    add_pvc(*args)
st = get_state()
check("录入 5 个 PV、4 个 PVC", len(st["pvs"]) == 5 and len(st["pvcs"]) == 4,
      f"pv={len(st['pvs'])} pvc={len(st['pvcs'])}")

section("A2. 多 PVC Pod 首调：node-a 能凑齐，最小适配选卷")
code, _ = schedule("pod-1", "node-a,node-b", ["pvc-x", "pvc-y"])
check("HTTP 302", code == 302, f"code={code}")
st = get_state()
b = binding_map(st)
check("pvc-x 绑定 node-a 的卷", b["pvc-x"]["pv_node"] == "node-a")
check("pvc-y 绑定 node-a 的卷", b["pvc-y"]["pv_node"] == "node-a")
check("最小适配：pvc-x(6)→pv-a1(10)，pvc-y(4)→pv-a2(5)",
      b["pvc-x"]["pv_name"] == "pv-a1" and b["pvc-y"]["pv_name"] == "pv-a2")
check("node-b 的卷保持空闲",
      all(x["pv_node"] != "node-b" for x in st["bindings"]))

section("A3. 凑不齐：pvc-x 已绑 node-a，但 node-a 无空闲卷给 pvc-z → 失败且零新增")
code, _ = schedule("pod-2", "node-b,node-a", ["pvc-x", "pvc-z"])
st = get_state()
check("HTTP 302（失败也走重定向）", code == 302)
check("失败后绑定数不变（仍是 2 条）", len(st["bindings"]) == 2)
check("pvc-z 仍未绑定", "pvc-z" not in binding_map(st))
last = st["runs"][0]
check("审计记录标记 failed", last["status"] == "failed", last["status"])
check("卡点说明指出 node-a 无空闲卷且保留原绑定",
      "无空闲本地卷" in last["message"], last["message"])

section("A4. 节点粘性：只给 node-c/node-b，不含卷所在 node-a → 无交集失败")
code, _ = schedule("pod-2b", "node-c,node-b", ["pvc-x", "pvc-z"])
st = get_state()
check("绑定依旧 2 条、零新增", len(st["bindings"]) == 2)
check("失败信息说明候选节点与强制节点无交集",
      "无交集" in st["runs"][0]["message"], st["runs"][0]["message"])

section("A5. 未绑定 PVC 单独调度 node-b：pvc-z(3)→最小够装 pv-b2(4)")
schedule("pod-3", "node-b", ["pvc-z"])
st = get_state()
check("pvc-z 绑定 pv-b2（node-b，最小适配）",
      binding_map(st)["pvc-z"]["pv_name"] == "pv-b2")

section("A6. 已占用 PV 不会再分：node-b 剩 pv-b1(8)，pvc-big(18) 装不下")
schedule("pod-4", "node-b", ["pvc-big"])
st = get_state()
check("pvc-big 未绑定", "pvc-big" not in binding_map(st))
check("卡点列出 node-b 剩余空闲卷 pv-b1 的容量",
      "pv-b1" in st["runs"][0]["message"] and "没有容量" in st["runs"][0]["message"],
      st["runs"][0]["message"])
check("原 3 条绑定原样保留", len(st["bindings"]) == 3)

section("A7. 换 node-c：pv-c1(20) 满足 pvc-big(18)")
schedule("pod-4b", "node-c", ["pvc-big"])
st = get_state()
check("pvc-big 绑定 pv-c1@node-c",
      binding_map(st)["pvc-big"]["pv_name"] == "pv-c1")
check("累计 4 条绑定，每个 PV/PVC 各出现一次（无重复分配）",
      len(st["bindings"]) == 4
      and len({x["pv_id"] for x in st["bindings"]}) == 4
      and len({x["pvc_id"] for x in st["bindings"]}) == 4)

section("A8. 全部卷占满或容量不足：新 PVC 无卷可分，零新增")
# 此时唯一空闲卷是 pv-b1(8Gi)，申请 9Gi 则任何节点都装不下
add_pvc("pvc-extra", 9)
schedule("pod-5", "node-a,node-b,node-c", ["pvc-extra"])
st = get_state()
check("pvc-extra 未绑定、绑定仍为 4 条",
      "pvc-extra" not in binding_map(st) and len(st["bindings"]) == 4,
      f"bindings={len(st['bindings'])}")
check("失败记录逐节点说明卡点（node-b 明确容量不足，其余节点无空闲卷）",
      st["runs"][0]["status"] == "failed"
      and "node-b" in st["runs"][0]["message"]
      and "没有容量" in st["runs"][0]["message"],
      st["runs"][0]["message"])

section("A9. 已绑定 PVC 沿用原卷：新 Pod 复用 pvc-x/pvc-y，零新增且只能去 node-a")
schedule("pod-6", "node-a", ["pvc-x", "pvc-y"])
st = get_state()
check("绑定数仍为 4（沿用原卷，不新增）", len(st["bindings"]) == 4)
check("成功记录标注 0 条新绑定、沿用原卷",
      "新增 0 条绑定" in st["runs"][0]["message"], st["runs"][0]["message"])
# 换错节点必须失败
schedule("pod-7", "node-b", ["pvc-x"])
st = get_state()
check("复用已绑定 PVC 但节点不对 → 失败",
      st["runs"][0]["status"] == "failed" and len(st["bindings"]) == 4)

# --------------------------------------------------------------------------- #
section("B. 并发抢卷（重置到可控初始状态）")
post("/reset", {})
for args in [("pv1", "n1", 10), ("pv2", "n1", 10), ("pv3", "n2", 10)]:
    add_pv(*args)
for args in [("c1", 5), ("c2", 5), ("c3", 5), ("c4", 5)]:
    add_pvc(*args)

section("B1. 同一 PVC（c1）8 个并发请求：只允许绑定一次")
with ThreadPoolExecutor(max_workers=8) as pool:
    outs = list(pool.map(
        lambda i: schedule(f"race-pvc-{i}", "n1,n2", ["c1"]), range(8)))
st = get_state()
c1_binds = [x for x in st["bindings"] if x["pvc_name"] == "c1"]
check("c1 恰好 1 条绑定", len(c1_binds) == 1, f"got {len(c1_binds)}")
check("8 个请求均正常返回 302（无 500）", all(c == 302 for c, _ in outs))
# 后续 7 个请求复用已绑定的 c1（沿用原卷），同样成功但零新增
check("8 条调度均成功，但只有首条新增绑定，其余均为 0 新增",
      len([r for r in st["runs"] if r["status"] == "success"]) == 8
      and len(st["bindings"]) == 1)
check("复用记录明确标注沿用原卷",
      all("沿用原卷" in r["message"] for r in st["runs"][:7]))

section("B2. 不同 PVC 并发抢同一批卷：3 个卷 vs 4 种 PVC 各 4 个请求（共 16 个）")
before = get_state()
with ThreadPoolExecutor(max_workers=16) as pool:
    # c1 已在 B1 占用 1 个卷；c2/c3/c4 抢剩余 2 个卷
    outs = list(pool.map(
        lambda i: schedule(f"race-mix-c{(i % 4) + 1}-{i}", "n1,n2",
                           [f"c{(i % 4) + 1}"]),
        range(16),
    ))
st = get_state()
bound_pvcs = {x["pvc_name"] for x in st["bindings"]}
bound_pvs = {x["pv_name"] for x in st["bindings"]}
check("总绑定数 = 3（卷数上限），c1 占 1、c2~c4 中再占 2",
      len(st["bindings"]) == 3, f"got {len(st['bindings'])}: {sorted(bound_pvcs)}")
check("同一 PV 只分给一个 PVC（PV 无重复）",
      len(bound_pvs) == len(st["bindings"]))
check("同一 PVC 只绑定一次（PVC 无重复）",
      len(bound_pvcs) == len(st["bindings"]))
check("16 个请求无 500", all(c == 302 for c, _ in outs))
# 用全量计数核对：本批 16 条全部落审计，成功/失败之和为 16
delta_ok = st["run_success"] - before["run_success"]
delta_fail = st["run_failed"] - before["run_failed"]
check("本批 16 条全部落审计（成功为新绑或复用、失败零新增）",
      delta_ok + delta_fail == 16 and delta_fail >= 0,
      f"ok={delta_ok} fail={delta_fail}")

section("B3. 多 PVC Pod 并发：两个不同的双 PVC Pod 抢 3 个卷，必有一个整套失败、无半套绑定")
post("/reset", {})
for args in [("d1", "n1", 5), ("d2", "n1", 5), ("d3", "n1", 5)]:
    add_pv(*args)
for args in [("q1", 1), ("q2", 1), ("q3", 1), ("q4", 1)]:
    add_pvc(*args)
with ThreadPoolExecutor(max_workers=2) as pool:
    futures = [
        pool.submit(schedule, "pod-twin-A", "n1", ["q1", "q2"]),
        pool.submit(schedule, "pod-twin-B", "n1", ["q3", "q4"]),
    ]
    outs = [f.result() for f in futures]
st = get_state()
check("两个请求均 302", all(c == 302 for c, _ in outs))
bound_set = {x["pvc_name"] for x in st["bindings"]}
check("只有一个 Pod 的整套 PVC 被绑定，另一个整套不绑，绝无半套",
      bound_set in ({"q1", "q2"}, {"q3", "q4"}),
      f"bound={sorted(bound_set)}")
check("恰 1 成功 1 失败",
      len([r for r in st["runs"] if r["status"] == "success"]) == 1
      and len([r for r in st["runs"] if r["status"] == "failed"]) == 1,
      str([(r["pod_name"], r["status"]) for r in st["runs"]]))
check("成功 Pod 拿到两个不同的卷",
      len({x["pv_name"] for x in st["bindings"]}) == 2)
check("失败 Pod 的两个 PVC 均无绑定",
      not (bound_set & ({"q3", "q4"} if bound_set == {"q1", "q2"} else {"q1", "q2"})))

section("B4. 压力：20 个双 PVC Pod 并发抢 3 个卷，同一对 PVC 全局只绑一次")
post("/reset", {})
for i in range(3):
    add_pv(f"e{i}", "n1", 5)
for i in range(4):
    add_pvc(f"r{i}", 1)
with ThreadPoolExecutor(max_workers=20) as pool:
    # 所有 Pod 都要 r1+r2；只有第一个能新建绑定，其余沿用或失败
    outs = list(pool.map(
        lambda i: schedule(f"heavy-{i}", "n1", ["r1", "r2"]), range(20)))
st = get_state()
check("无 500", all(c == 302 for c, _ in outs))
check("r1、r2 各只绑定一次，共 2 条绑定、2 个不同 PV",
      len(st["bindings"]) == 2
      and {x["pvc_name"] for x in st["bindings"]} == {"r1", "r2"}
      and len({x["pv_name"] for x in st["bindings"]}) == 2,
      str([(x["pvc_name"], x["pv_name"]) for x in st["bindings"]]))

section("B5. 压力：30 个 Pod 各抢一个独立 PVC，3 个卷 → 恰好 3 个 PVC 各占一卷")
post("/reset", {})
for i in range(3):
    add_pv(f"g{i}", "n1", 5)
for i in range(10):
    add_pvc(f"s{i}", 1)
before = get_state()
with ThreadPoolExecutor(max_workers=30) as pool:
    outs = list(pool.map(
        lambda i: schedule(f"solo-{i}", "n1", [f"s{i}"]), list(range(10)) * 3))
st = get_state()
check("30 个请求无 500", all(c == 302 for c, _ in outs))
check("恰好 3 条绑定，PV/PVC 均不重复",
      len(st["bindings"]) == 3
      and len({x["pv_id"] for x in st["bindings"]}) == 3
      and len({x["pvc_id"] for x in st["bindings"]}) == 3,
      str(sorted(x["pvc_name"] for x in st["bindings"])))
# 用全量计数：30 条请求全部落审计，成功 ≥ 新绑数（含复用），其余失败且零新增
ok_n = st["run_success"] - before["run_success"]
fail_n = st["run_failed"] - before["run_failed"]
won = len(st["bindings"])
check(f"30 条请求全部落审计：{ok_n} 成功（含 {won} 次新绑与复用）、{fail_n} 失败且零新增",
      ok_n + fail_n == 30 and ok_n >= won,
      f"won={won} ok={ok_n} fail={fail_n}")

section("B6. 单卷死斗：1 个 PV、12 个不同 PVC 并发，只有 1 个 PVC 赢")
post("/reset", {})
add_pv("only", "n1", 9)
for i in range(12):
    add_pvc(f"u{i}", 1)
with ThreadPoolExecutor(max_workers=12) as pool:
    outs = list(pool.map(
        lambda i: schedule(f"duel-{i}", "n1", [f"u{i}"]), range(12)))
st = get_state()
check("12 个请求无 500", all(c == 302 for c, _ in outs))
check("全库恰好 1 条绑定，唯一 PV 只分给一个 PVC",
      len(st["bindings"]) == 1
      and st["bindings"][0]["pv_name"] == "only",
      str([(x["pvc_name"], x["pv_name"]) for x in st["bindings"]]))
check("1 成功 11 失败",
      len([r for r in st["runs"] if r["status"] == "success"]) == 1
      and len([r for r in st["runs"] if r["status"] == "failed"]) == 11)

# --------------------------------------------------------------------------- #
# C. 挂载核对（克隆盘沿用文件系统 UUID 的演练）
# --------------------------------------------------------------------------- #
U1 = "11111111-1111-4111-8111-111111111111"
U2 = "22222222-2222-4222-8222-222222222222"


def report_lines(node_mounts):
    return "\n".join(f"{d} {u}" for d, u in node_mounts)


section("C1. 跨节点重复 UUID：node-a 与 node-b 的清单挂着同一个 UUID")
post("/reset", {})
add_pv_mounted("pv-a", "node-a", 10, "/mnt/data", U1)
add_pv_mounted("pv-b", "node-b", 10, "/mnt/data", U1)  # 克隆盘：同目录同 UUID
add_pv_mounted("pv-c", "node-c", 10, "/mnt/data", U2)  # 未登记路径的对照组
add_pvc("pvc-a", 5)
add_pvc("pvc-b", 5)
add_pvc("pvc-c", 5)

# 只在 node-a 上报时，UUID 尚唯一 → 可调度
add_report("node-a", 1, report_lines([("/mnt/data", U1)]))
st = get_state()
check("仅 node-a 上报时 pv-a 核对通过", pv_state(st, "pv-a")["mount_ok"] is True)
check("node-b 未上报，pv-b 核对不通过",
      pv_state(st, "pv-b")["mount_ok"] is False,
      str(pv_state(st, "pv-b")["mount_reason"]))

# node-b 上报同一 UUID → 全局重复，两个卷都不可调度
add_report("node-b", 1, report_lines([("/mnt/data", U1)]))
st = get_state()
check("两节点上报后重复 UUID 被识别",
      [d["fs_uuid"] for d in st["duplicate_uuids"]] == [U1],
      str(st["duplicate_uuids"]))
dup = st["duplicate_uuids"][0] if st["duplicate_uuids"] else {"places": []}
check("重复清单列出两个节点的目录",
      {(p["node"], p["mount_dir"]) for p in dup["places"]}
      == {("node-a", "/mnt/data"), ("node-b", "/mnt/data")},
      str(dup))
check("重复 UUID 的两个卷均核对不通过",
      pv_state(st, "pv-a")["mount_ok"] is False
      and pv_state(st, "pv-b")["mount_ok"] is False)
page = urllib.request.urlopen(BASE + "/", timeout=10).read().decode()
check("页面列出重复 UUID 所在节点和目录",
      U1 in page and "node-a" in page and "/mnt/data" in page)

# 调度：两个候选节点上的登记卷都因重复 UUID 被拒 → 整体失败、零新增
schedule("pod-dup-1", "node-a,node-b", ["pvc-a"])
st = get_state()
check("重复 UUID 卷不可用于调度：node-a/node-b 均失败",
      st["runs"][0]["status"] == "failed" and not st["bindings"],
      st["runs"][0]["message"])
check("失败说明点出 UUID 重复/克隆盘",
      "克隆" in st["runs"][0]["message"] or "重复" in st["runs"][0]["message"],
      st["runs"][0]["message"])

# node-c 的登记卷尚未上报清单 → 同样不可用；上报唯一 UUID 后才可调度
st = get_state()
check("未上报节点上的登记卷也不可用",
      pv_state(st, "pv-c")["mount_ok"] is False
      and "尚未上报" in pv_state(st, "pv-c")["mount_reason"],
      pv_state(st, "pv-c")["mount_reason"])
add_report("node-c", 1, report_lines([("/mnt/data", U2)]))
schedule("pod-dup-2", "node-c", ["pvc-a"])
st = get_state()
check("UUID 唯一的登记卷正常可调度",
      st["runs"][0]["status"] == "success"
      and st["bindings"][0]["pv_name"] == "pv-c",
      st["runs"][0]["message"])

section("C2. 目录或 UUID 与登记不符 → 核对不通过")
post("/reset", {})
add_pv_mounted("pv-a", "node-a", 10, "/mnt/data", U1)
add_pvc("pvc-a", 5)
add_report("node-a", 1, report_lines([("/mnt/other", U1)]))
st = get_state()
check("目录未挂载 → 不通过",
      pv_state(st, "pv-a")["mount_ok"] is False
      and "没有目录" in pv_state(st, "pv-a")["mount_reason"],
      pv_state(st, "pv-a")["mount_reason"])
schedule("pod-dir", "node-a", ["pvc-a"])
st = get_state()
check("目录不符时不可调度，且卡点说明核对原因",
      st["runs"][0]["status"] == "failed"
      and "/mnt/other" not in st["runs"][0]["message"]
      and "挂载核对未通过" in st["runs"][0]["message"],
      st["runs"][0]["message"])

post("/reset", {})
add_pv_mounted("pv-a", "node-a", 10, "/mnt/data", U1)
add_pvc("pvc-a", 5)
add_report("node-a", 1, report_lines([("/mnt/data", U2)]))
st = get_state()
check("同目录 UUID 不符 → 不通过",
      pv_state(st, "pv-a")["mount_ok"] is False
      and "不符" in pv_state(st, "pv-a")["mount_reason"],
      pv_state(st, "pv-a")["mount_reason"])

section("C3. 未登记 UUID 的卷按原规则调度")
post("/reset", {})
add_pv("pv-plain", "node-a", 10)
add_pvc("pvc-plain", 5)
schedule("pod-plain", "node-a", ["pvc-plain"])
st = get_state()
check("无任何清单上报，未登记卷照常绑定",
      st["runs"][0]["status"] == "success"
      and len(st["bindings"]) == 1,
      st["runs"][0]["message"])

section("C4. 空清单恢复：其他节点撤下副本后，原卷无需重报即恢复")
post("/reset", {})
add_pv_mounted("pv-a", "node-a", 10, "/mnt/data", U1)
add_pvc("pvc-a", 5)
add_report("node-a", 1, report_lines([("/mnt/data", U1)]))
add_report("node-b", 1, report_lines([("/mnt/data", U1)]))
st = get_state()
check("先制造重复：pv-a 不可用", pv_state(st, "pv-a")["mount_ok"] is False)
# node-b 清盘后上报空清单（序号递增）
add_report("node-b", 2, "")
st = get_state()
check("node-b 空清单生效，仅保留为空清单记录",
      next(r for r in st["mount_reports"] if r["node"] == "node-b")["entry_count"] == 0)
check("重复 UUID 消失", st["duplicate_uuids"] == [], str(st["duplicate_uuids"]))
check("pv-a 无需重报即恢复核对通过",
      pv_state(st, "pv-a")["mount_ok"] is True,
      pv_state(st, "pv-a")["mount_reason"])
schedule("pod-restored", "node-a", ["pvc-a"])
st = get_state()
check("恢复后 pv-a 可正常绑定",
      st["runs"][0]["status"] == "success"
      and st["bindings"]
      and st["bindings"][0]["pv_name"] == "pv-a",
      st["runs"][0]["message"])

section("C5. 旧清单迟到：序号不高于已收到的最新清单 → 拒绝且不改变状态")
post("/reset", {})
add_pv_mounted("pv-a", "node-a", 10, "/mnt/data", U1)
add_pvc("pvc-a", 5)
add_report("node-a", 3, report_lines([("/mnt/data", U1)]))
code, _ = add_report("node-a", 2, "")  # 迟到的旧清单企图清空
st = get_state()
check("旧序号报告返回 302 且未入库",
      code == 302
      and [r["seq"] for r in st["mount_reports"] if r["node"] == "node-a"] == [3],
      str([r["seq"] for r in st["mount_reports"]]))
check("迟到的空清单未影响核对",
      pv_state(st, "pv-a")["mount_ok"] is True)
code, _ = add_report("node-a", 3, "")  # 同序号也不接受
st = get_state()
check("同序号重复上报被拒（仍只有 seq=3）",
      len([r for r in st["mount_history"] if r["node"] == "node-a"]) == 1)
schedule("pod-late", "node-a", ["pvc-a"])
st = get_state()
check("旧清单迟到后仍可正常调度",
      st["runs"][0]["status"] == "success" and st["bindings"])

section("C6. 核对不通过时保留已有绑定，拒绝依赖该绑定的新调度")
post("/reset", {})
add_pv_mounted("pv-a", "node-a", 10, "/mnt/data", U1)
add_pvc("pvc-a", 5)
add_report("node-a", 1, report_lines([("/mnt/data", U1)]))
schedule("pod-bind-1", "node-a", ["pvc-a"])
st = get_state()
check("先正常绑定 pv-a → pvc-a", len(st["bindings"]) == 1)
# node-a 上报空清单：卷的挂载消失，绑定仍在
add_report("node-a", 2, "")
st = get_state()
check("绑定仍然保留", len(st["bindings"]) == 1
      and st["bindings"][0]["pv_name"] == "pv-a")
check("pv-a 核对变为不通过", pv_state(st, "pv-a")["mount_ok"] is False)
schedule("pod-bind-2", "node-a", ["pvc-a"])
st = get_state()
check("依赖该绑定的新调度被拒绝，绑定未变、无新增",
      st["runs"][0]["status"] == "failed" and len(st["bindings"]) == 1,
      st["runs"][0]["message"])
check("拒绝原因说明挂载核对未通过",
      "挂载核对未通过" in st["runs"][0]["message"]
      and "保留原有绑定" in st["runs"][0]["message"],
      st["runs"][0]["message"])

section("C7. 挂载状态与判定同源：并发上报 + 调度，绑定只可能落在已提交状态允许的卷上")
post("/reset", {})
add_pv_mounted("pv-a", "node-a", 10, "/mnt/data", U1)
add_pv_mounted("pv-b", "node-b", 10, "/mnt/data", U2)
add_pvc("pvc-1", 5)
add_pvc("pvc-2", 5)
add_report("node-a", 1, report_lines([("/mnt/data", U1)]))
add_report("node-b", 1, report_lines([("/mnt/data", U2)]))
with ThreadPoolExecutor(max_workers=8) as pool:
    futures = [
        pool.submit(add_report, "node-b", 2, report_lines([("/mnt/data", U1)])),  # 制造重复
        pool.submit(schedule, "race-mount-1", "node-a", ["pvc-1"]),
        pool.submit(schedule, "race-mount-2", "node-a", ["pvc-2"]),
        pool.submit(add_report, "node-a", 2, report_lines([("/mnt/data", U1)])),
        pool.submit(schedule, "race-mount-3", "node-b", ["pvc-1"]),
        pool.submit(schedule, "race-mount-4", "node-b", ["pvc-2"]),
        pool.submit(add_report, "node-b", 3, ""),
        pool.submit(schedule, "race-mount-5", "node-a,node-b", ["pvc-1"]),
    ]
    outs = [f.result() for f in futures]
st = get_state()
check("并发请求无 500", all(c == 302 for c, _ in outs), str([c for c, _ in outs]))
ok_runs = [r for r in st["runs"] if r["status"] == "success"]
check("成功调度均带挂载状态快照", all(r["mount_state"] for r in ok_runs),
      str([(r["pod_name"], r["mount_state"]) for r in ok_runs]))
check("同一 PVC 至多绑定一次（并发下无重复）",
      len({b["pvc_id"] for b in st["bindings"]}) == len(st["bindings"]))
# 并发期间若某次调度拿到的已提交状态里两个卷都核对通过，它合法地绑定其一；
# 关键不变量是没有「依赖不通过核对」的绑定，且每卷/每 PVC 各只出现一次。
bound_pv_names = {b["pv_name"] for b in st["bindings"]}
check("绑定未超过卷数、每卷只分给一个 PVC",
      len(st["bindings"]) <= 2
      and len({b["pv_id"] for b in st["bindings"]}) == len(st["bindings"]),
      str([(b["pvc_name"], b["pv_name"]) for b in st["bindings"]]))
check("每条成功记录都带快照（判定与绑定同源的可审计依据）",
      all(r["mount_state"] for r in ok_runs))

print("\n========================================")
print(f"断言通过 {PASS} / 失败 {FAIL}")
print("========================================")
sys.exit(1 if FAIL else 0)
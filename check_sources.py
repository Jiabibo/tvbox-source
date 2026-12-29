#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
TVBox 订阅源自维护脚本
----------------------
作用：读取 pool.json（候选仓池）→ 逐个拉取配置 → 抽测片源接口 → 只把健康的仓
      写进 multi.json（多仓配置）和 report.md（体检报告）

设计原则：
  1. 只用标准库，GitHub Actions 上零安装直接跑
  2. 任何一步失败都不会让整个流程崩掉，最坏情况是沿用上一次的 multi.json
  3. 上游全挂时保留旧结果（fallback），避免"自己把自己搞挂"

用法：
  python3 check_sources.py            # 正常检测并重建 multi.json
  python3 check_sources.py --dry-run  # 只出报告，不动 multi.json
"""
import concurrent.futures as cf
import hashlib
import json
import os
import re
import ssl
import sys
import time
import urllib.parse
import urllib.request

HERE = os.path.dirname(os.path.abspath(__file__))
POOL = os.path.join(HERE, "pool.json")
MULTI = os.path.join(HERE, "multi.json")
REPORT = os.path.join(HERE, "report.md")

UA = {"User-Agent": "okhttp/4.9.0"}
CTX = ssl.create_default_context()
CTX.check_hostname = False
CTX.verify_mode = ssl.CERT_NONE

# 抽测参数
SAMPLE_PER_HOUSE = 6      # 每个仓抽测几个站点
SITE_TIMEOUT = 6          # 单站点超时（秒）
CFG_TIMEOUT = 12          # 配置超时
MIN_ALIVE_RATIO = 0.5     # 存活率门槛：抽测站点里至少一半活着才入选
MIN_SITES = 30            # 片源太少的仓不要（宁可少选，不要看着空）
MAX_HOUSES = 12           # multi.json 最多保留几个仓（电视端太多会拖慢启动）


def fix_url(u: str) -> str:
    """把 URL 里非 ASCII 的路径/查询做转义（含中文的仓地址必需）"""
    sp = urllib.parse.urlsplit(u)
    return urllib.parse.urlunsplit((
        sp.scheme, sp.netloc,
        urllib.parse.quote(sp.path, safe="/%:"),
        urllib.parse.quote(sp.query, safe="=&%:"),
        "",
    ))


def raw_get(url: str, timeout: int):
    req = urllib.request.Request(fix_url(url), headers=UA)
    t0 = time.time()
    with urllib.request.urlopen(req, timeout=timeout, context=CTX) as r:
        body = r.read()
    return body, int((time.time() - t0) * 1000)


def fetch_json(url: str, timeout: int = CFG_TIMEOUT):
    body, ms = raw_get(url, timeout)
    text = body.decode("utf-8-sig", "replace")
    try:
        return json.loads(text), ms
    except Exception:
        m = re.search(r"(\{.*\}|\[.*\])", text, re.S)  # 兼容前后缀包装
        if m:
            return json.loads(m.group(1)), ms
        raise ValueError("not json")


def site_alive(api: str) -> bool:
    if not str(api).startswith("http"):
        return False
    try:
        body, _ = raw_get(api, SITE_TIMEOUT)
        return len(body) > 30
    except Exception:
        return False


def examine(entry: dict) -> dict:
    """检测单个仓：返回 {name,url,ok,total,cms,alive,tested,ms,err}"""
    name, url = entry["name"], entry["url"]
    out = dict(name=name, url=url, ok=False, total=0, cms=0,
               alive=0, tested=0, ms=None, err=None)
    try:
        obj, ms = fetch_json(url)
    except Exception as e:
        out["err"] = f"{type(e).__name__}: {e}"
        return out

    out["ms"] = ms
    if not isinstance(obj, dict):
        out["err"] = "配置不是单仓格式（可能是多仓，请直接列子仓地址）"
        return out

    sites = obj.get("sites") or []
    out["total"] = len(sites)
    if not sites:
        out["err"] = "配置里没有 sites"
        return out

    # jar(csp) 型片源要靠配置里的 spider 引擎才能跑；没有 spider 的话这些源点开就是解析失败
    jar_like = sum(1 for s in sites if str(s.get("api", "")).startswith(("csp_", "lib")))
    if jar_like and not str(obj.get("spider") or "").strip():
        out["err"] = f"配置无 spider 引擎，{jar_like} 个 jar 型片源不可用"
        return out

    # type 1/2 = 直连 cms 接口（解析链最短，失败率最低）
    apis = [s.get("api") for s in sites if s.get("type") in (1, 2) and str(s.get("api", "")).startswith("http")]
    out["cms"] = len(apis)

    # 抽测：优先测直连站点，不够再补 jar 型里带 http 的
    sample = apis[:SAMPLE_PER_HOUSE]
    if len(sample) < SAMPLE_PER_HOUSE:
        extra = [s.get("api") for s in sites
                 if str(s.get("api", "")).startswith("http") and s.get("api") not in apis]
        sample += extra[: SAMPLE_PER_HOUSE - len(sample)]

    out["tested"] = len(sample)
    out["alive"] = sum(1 for a in sample if site_alive(a)) if sample else 0
    out["ok"] = True

    # 内容指纹：用来识别"同一个仓的不同镜像"，避免电视上出现重复项
    api_all = sorted(str(s.get("api", "")) for s in sites)
    out["sig"] = hashlib.md5("|".join(api_all[:200]).encode()).hexdigest()
    return out


def main() -> int:
    dry = "--dry-run" in sys.argv
    with open(POOL, encoding="utf-8") as f:
        pool = json.load(f)

    print(f"候选仓 {len(pool)} 个，开始检测…")
    with cf.ThreadPoolExecutor(12) as ex:
        results = list(ex.map(examine, pool))

    # 入选规则：能拉取 + 抽测过 + 存活率达标 + 片源数量够
    # 评分 = 存活率 55% + 片源规模 30% + 直连比例 15%（直连越多，解析越不容易失败）
    picked = []
    for r in results:
        if not r["ok"] or r["tested"] == 0:
            continue
        ratio = r["alive"] / r["tested"]
        r["ratio"] = ratio
        if ratio < MIN_ALIVE_RATIO or r["total"] < MIN_SITES:
            continue
        r["score"] = (0.55 * ratio
                      + 0.30 * min(r["total"], 300) / 300
                      + 0.15 * min(r["cms"], 25) / 25)
        picked.append(r)

    picked.sort(key=lambda r: -r["score"])

    # 去重：同一个仓在不同镜像下内容一致，只保留评分最高的那个
    seen, unique = set(), []
    for r in picked:
        sig = r.get("sig")
        if sig and sig in seen:
            continue
        if sig:
            seen.add(sig)
        unique.append(r)
    picked = unique[:MAX_HOUSES]

    # 写 multi.json —— 必须是 {"urls":[...]} 对象格式，TVBox java 只认这种；裸数组会"配置解析失败"
    multi = [{"name": f'{i+1:02d}.{r["name"]}', "url": r["url"]} for i, r in enumerate(picked)]
    if not dry:
        if len(multi) >= 3:
            with open(MULTI, "w", encoding="utf-8") as f:
                json.dump({"urls": multi}, f, ensure_ascii=False, indent=1)
            print(f"已写入 multi.json（{len(multi)} 个仓）")
        else:
            print(f"健康仓只有 {len(multi)} 个，低于安全线，保留上一次的 multi.json")

    # 写报告
    lines = [
        "# 订阅源体检报告",
        "",
        f"检查时间：{time.strftime('%Y-%m-%d %H:%M:%S')}（UTC）",
        f"候选 {len(results)} 个 · 入选 {len(multi)} 个 · 门槛：抽测存活率 ≥ {int(MIN_ALIVE_RATIO*100)}%",
        "",
        "| 仓 | 片源 | 直连 | 抽测存活 | 配置耗时 | 结论 |",
        "|---|---|---|---|---|---|",
    ]
    for r in sorted(results, key=lambda x: (-(x.get("ratio") or 0), -x["total"])):
        if r["ok"] and r["tested"]:
            rate = f'{r["alive"]}/{r["tested"]}'
            if r in picked:
                verdict = "✅ 入选"
            elif r["total"] < MIN_SITES:
                verdict = f"⚪ 片源不足 {MIN_SITES} 个"
            elif r.get("ratio", 0) < MIN_ALIVE_RATIO:
                verdict = "❌ 存活率不足"
            else:
                verdict = "⚪ 与其他仓内容重复 / 评分靠后"
        else:
            verdict = "❌ " + (r["err"] or "无法拉取")[:40]
            rate = "—"
        lines.append(f'| {r["name"]} | {r["total"] or "—"} | {r["cms"]} | {rate} | '
                     f'{str(r["ms"]) + " ms" if r["ms"] else "—"} | {verdict} |')
    lines += ["", "> 由 check_sources.py 自动生成。直连 = type 1/2 的 cms 接口数，越多解析越不容易失败。"]
    with open(REPORT, "w", encoding="utf-8") as f:
        f.write("\n".join(lines))
    print("已写入 report.md")

    for r in picked:
        print(f'  入选 {r["name"][:24]:<26} 片源{r["total"]:<5} 直连{r["cms"]:<4} 存活{r["alive"]}/{r["tested"]}')
    return 0


if __name__ == "__main__":
    sys.exit(main())

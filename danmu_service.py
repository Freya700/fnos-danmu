#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""飞牛影视独立弹幕下载器（零第三方依赖，仅调用系统 curl）

功能：
  扫描媒体目录 -> 解析片名/季集 -> 从爱奇艺 / B站 / 弹弹play(可选) 匹配并下载弹幕
  -> 生成与视频同名的 ASS 外挂弹幕字幕，供飞牛影视 / Emby / PotPlayer 等加载

用法示例：
  python danmu_service.py --scan --limit 20
  python danmu_service.py --file "/media/download/animation/仙逆.S01E172.mp4"
  python danmu_service.py --title 武林外传 --ep 1 --out ./test.ass
  python danmu_service.py --daemon --interval 3600 --web 0.0.0.0:8099
"""

import argparse
import base64
import concurrent.futures
import difflib
import gzip
import hashlib
import hmac
import html
import http.server
import json
import os
import posixpath
import random
import re
import subprocess
import sys
import threading
import time
import urllib.parse
import uuid
import zlib
from collections import OrderedDict, deque

VIDEO_EXT = {".mkv", ".mp4", ".ts", ".avi", ".mov", ".flv", ".wmv", ".webm", ".m4v", ".rmvb", ".iso"}
UA = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36"
BAD_WORDS = ["解说", "混剪", "剪辑", "预告", "花絮", "片段", "合集", "盘点", "速看",
             "一口气", "吐槽", "鬼畜", "配音", "二创", "reaction", "reaction", "短片", "录屏", "reaction"]

LOG_LINES = deque(maxlen=300)
LOG_LOCK = threading.Lock()
SCAN_LOCK = threading.Lock()
SCAN_STOP = threading.Event()
WEB_STATE = {"running": False, "restyle_running": False}
LAST_DISCOVER = {"ts": 0.0, "mode": "local", "api": False, "api_files": 0, "queued": 0}
WATCH_STATE = {"active": False, "engine": "inotify", "files": 0, "pending": 0, "dirs": 0, "watches": 0, "last_event": ""}
LIB_SYNC_LOCK = threading.Lock()
LAST_LIB_SYNC = {"ts": 0.0, "at": "", "added": [], "removed": [], "changed": []}
TASK_LOCK = threading.Lock()
CACHE_LOCK = threading.RLock()   # 保护 cache / META，避免多线程下载时 "dictionary changed size during iteration"
TASK_QUEUE = []                # 待处理 / 正在处理的视频任务
TASK_DONE = OrderedDict()      # 已完成记录：文件绝对路径 -> 记录（按文件去重，重新扫描只刷新不新增）
TASK_DONE_MAX = 8000           # 最多保留的不同视频数（覆盖整个媒体库）
DISCOVER_VIA = {}              # 绝对路径 -> 发现渠道（API+扫盘 / 飞牛API / 本地扫盘 / 实时监控 / 手动）
VIA_LOCK = threading.Lock()
HASH_CACHE = OrderedDict()     # (path, mtime, size) -> 前 16MB MD5，避免重复读盘
HASH_LOCK = threading.Lock()
HASH_CACHE_MAX = 600


def set_discover_via(mapping):
    with VIA_LOCK:
        DISCOVER_VIA.clear()
        DISCOVER_VIA.update(mapping)


def take_discover_via(path):
    k = os.path.abspath(path)
    with VIA_LOCK:
        return DISCOVER_VIA.pop(k, "") or "手动"


def done_list():
    with TASK_LOCK:
        return list(TASK_DONE.values())


def fmt_done_time(ts):
    """把 epoch 秒格式化为本地时间（当年省略年份），用于「已完成」显示下载成功时间"""
    try:
        ts = float(ts)
    except (TypeError, ValueError):
        return str(ts or "")
    if ts <= 0:
        return ""
    lt = time.localtime(ts)
    if lt.tm_year == time.localtime().tm_year:
        return time.strftime("%m-%d %H:%M:%S", lt)
    return time.strftime("%Y-%m-%d %H:%M:%S", lt)


def record_done(key, rec, keep_ok=False):
    """写入一条已完成记录（去重）。keep_ok=True 时若已有「新弹幕」记录则保留原记录与成功时间，只移到最新位置"""
    with TASK_LOCK:
        prev = TASK_DONE.get(key)
        if keep_ok and prev and prev.get("status") == "ok":
            TASK_DONE.move_to_end(key)
            return
        TASK_DONE.pop(key, None)
        TASK_DONE[key] = rec
        while len(TASK_DONE) > TASK_DONE_MAX:
            TASK_DONE.popitem(last=False)


def cache_uptodate(path, ent):
    """判断缓存里该视频是否已处理完成且无需再次入队（文件未变化、弹幕文件仍在）"""
    if not isinstance(ent, dict):
        return False
    try:
        st = os.stat(path)
    except OSError:
        return False
    if ent.get("mtime") != st.st_mtime or ent.get("size") != st.st_size:
        return False
    if ent.get("miss"):
        return time.time() - float(ent.get("ts") or 0) < 86400
    ass = ent.get("ass")
    return bool(ass and os.path.isfile(ass))
META = {}
META_TTL = 21600
MAX_WORKERS = 10               # 并发下载数上限（1-10）
CONC_COND = threading.Condition()
CONC_ACTIVE = 0                # 当前正在下载的任务数


def worker_limit(cfg=None):
    try:
        return max(1, min(MAX_WORKERS, int((cfg or {}).get("workers", 3))))
    except (ValueError, TypeError):
        return 3


def acquire_slot(cfg):
    """动态并发闸门：同时下载的任务数不超过 cfg['workers']，修改后立即生效"""
    global CONC_ACTIVE
    with CONC_COND:
        while CONC_ACTIVE >= worker_limit(cfg):
            if SCAN_STOP.is_set():
                return False
            CONC_COND.wait(0.5)
        if SCAN_STOP.is_set():
            return False
        CONC_ACTIVE += 1
        return True


def release_slot():
    global CONC_ACTIVE
    with CONC_COND:
        CONC_ACTIVE = max(0, CONC_ACTIVE - 1)
        CONC_COND.notify_all()


def wake_slots():
    with CONC_COND:
        CONC_COND.notify_all()


def normalize_scan_mode(v):
    s = str(v or "").strip().lower()
    if s in ("realtime", "watch", "monitor", "实时", "实时监控", "实时监控模式"):
        return "realtime"
    return "interval"


def scan_interval_min(cfg):
    try:
        v = int(float((cfg or {}).get("scan_interval_min", 360)))
    except (TypeError, ValueError):
        v = 360
    return max(1, min(10080, v))


def format_interval(mins):
    mins = int(mins or 0)
    if mins >= 1440 and mins % 1440 == 0:
        return "%d 天" % (mins // 1440)
    if mins >= 60 and mins % 60 == 0:
        return "%d 小时" % (mins // 60)
    return "%d 分钟" % mins


def init_lib_fields(cfg):
    """初始化影视库目录字段：lib_fnos=飞牛原始目录，lib_override=各设备自定义本地目录覆盖"""
    changed = False
    if not isinstance(cfg.get("lib_fnos"), dict):
        cfg["lib_fnos"] = dict(cfg.get("libraries") or {})
        changed = True
    if not isinstance(cfg.get("lib_override"), dict):
        cfg["lib_override"] = {}
        changed = True
    return changed


def init_scan_settings(cfg, cli_interval=None):
    """确保配置里存在扫盘模式与间隔（默认定时每 6 小时；旧配置自动补全）"""
    changed = False
    m = normalize_scan_mode(cfg.get("scan_mode", "interval"))
    if cfg.get("scan_mode") != m:
        cfg["scan_mode"] = m
        changed = True
    if "scan_interval_min" not in cfg:
        sec = cli_interval if cli_interval else 21600
        cfg["scan_interval_min"] = max(1, min(10080, int(round(float(sec) / 60.0)) or 1))
        changed = True
    else:
        v = scan_interval_min(cfg)
        if cfg.get("scan_interval_min") != v:
            cfg["scan_interval_min"] = v
            changed = True
    return changed


EP_SXXEXX_RE = re.compile(r"(?i)S(\d{1,2})\s*[._\- ]?\s*E(\d{1,4})")
EP_CN_RE = re.compile(r"第\s*0*(\d{1,4})\s*[集话期回]")


def split_episode(name):
    """从文件名拆出 (剧名, 集标签, 排序号)；电影等无集数时集标签为空"""
    stem = os.path.splitext(os.path.basename(name or ""))[0]
    m = EP_SXXEXX_RE.search(stem)
    if m:
        series = stem[:m.start()].strip(" ._-　")
        sn, ep = int(m.group(1)), int(m.group(2))
        return series or stem, "S%02dE%02d" % (sn, ep), sn * 10000 + ep
    m = EP_CN_RE.search(stem)
    if m:
        series = stem[:m.start()].strip(" ._-　")
        ep = int(m.group(1))
        return series or stem, "第%d集" % ep, ep
    return stem, "", None


def classify_category(lib, names=None):
    """把影视库/条目归类为 电影 / 电视剧 / 综艺 / 动漫 / 其他"""
    s = str(lib or "").strip()
    low = s.lower()
    if any(k in s for k in ("综艺", "真人秀", "脱口秀", "晚会", "访谈")) or "variety" in low:
        return "综艺"
    if any(k in s for k in ("电影", "短片")) or "movie" in low or "film" in low:
        return "电影"
    if any(k in s for k in ("动漫", "动画", "番剧")) or "anime" in low:
        return "动漫"
    if any(k in s for k in ("电视剧", "剧集", "连续剧", "短剧", "美剧", "韩剧", "日剧", "英剧", "港剧", "台剧", "怀旧")) or low in ("tv", "tv series"):
        return "电视剧"
    text = " ".join(str(x) for x in (names or []))
    if re.search(r"第\s*\d+\s*期", text) or re.search(r"(?i)variety|脱口秀|真人秀|综艺", text):
        return "综艺"
    if re.search(r"(?i)S\d{1,2}\s*E\d{1,4}|第\s*\d+\s*[集话]", text):
        return "电视剧"
    if len(names or []) == 1 and not re.search(r"(?i)S\d{1,2}\s*E\d{1,4}", text):
        return "电影"
    return "其他"


def group_done(items):
    """把已完成任务按 (影视库, 剧名) 分组；组内按集数倒序，组间按最近一次成功时间从近到远"""
    groups, order = {}, []
    for idx, t in enumerate(items):
        name = t.get("name", "")
        series = t.get("series") or ""
        ep_label = t.get("ep") or ""
        ep_order = None
        if not series or not ep_label:
            series, ep_label, ep_order = split_episode(name)
        if ep_label:
            m = EP_SXXEXX_RE.search(ep_label) or EP_CN_RE.search(ep_label)
            if m:
                gs = m.groups()
                ep_order = (int(gs[0]) * 10000 + int(gs[1])) if len(gs) == 2 else int(gs[0])
        lib = t.get("lib", "")
        key = lib + "\x00" + series
        g = groups.get(key)
        if g is None:
            g = {"key": lib + "|" + series, "lib": lib, "series": series,
                 "has_ep": False, "latest": idx, "latest_at": 0.0, "episodes": []}
            groups[key] = g
            order.append(key)
        g["latest"] = idx
        if ep_label:
            g["has_ep"] = True
        try:
            at = float(t.get("at") or 0)
        except (TypeError, ValueError):
            at = 0.0
        if at > g["latest_at"]:
            g["latest_at"] = at
        g["episodes"].append({
            "name": name, "ep": ep_label, "order": ep_order,
            "status": t.get("status", ""), "count": t.get("count", 0),
            "source": t.get("source", ""), "at": at,
            "via": t.get("via", ""),
            "ts": str(t.get("ts") or (fmt_done_time(at) if at else "")),
        })
    out = []
    for key in order:
        g = groups[key]
        eps = g["episodes"]
        if any(e["order"] is not None for e in eps):
            eps.sort(key=lambda e: (e["order"] is None, -(e["order"] or 0), e["name"]))
        else:
            eps.sort(key=lambda e: (-(e.get("at") or 0), e["name"]))
        latest = max((e for e in eps if e.get("ts")), key=lambda e: e.get("at") or 0, default=None)
        out.append({
            "key": g["key"], "lib": g["lib"], "series": g["series"],
            "category": classify_category(g["lib"], [e.get("name", "") for e in eps]),
            "has_ep": g["has_ep"], "latest": g["latest"],
            "latest_at": g["latest_at"],
            "latest_time": (latest or {}).get("ts", ""),
            "total": len(eps),
            "ok": sum(1 for e in eps if e["status"] in ("ok", "exists")),
            "comments": sum(e.get("count", 0) for e in eps),
            "episodes": eps,
        })
    out.sort(key=lambda g: (-(g.get("latest_at") or 0), -g.get("latest", 0)))
    return out


def log(msg):
    line = time.strftime("%Y-%m-%d %H:%M:%S") + " " + str(msg)
    with LOG_LOCK:
        LOG_LINES.append(line)
    print(line, flush=True)
    return line


def load_config(path):
    with open(path, encoding="utf-8") as f:
        return json.load(f)


def save_config(path, cfg):
    parent = os.path.dirname(os.path.abspath(path))
    if parent:
        os.makedirs(parent, exist_ok=True)
    tmp = path + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(cfg, f, ensure_ascii=False, indent=2)
    try:
        os.chmod(tmp, 0o600)  # 配置中含 NAS / 弹弹play 凭证
    except Exception:
        pass
    os.replace(tmp, path)


# ---------------------------------------------------------------- HTTP ----

def http_bytes(url, referer=None, headers=None, timeout=25, data=None):
    """用 curl 发起请求（兼容性/抗指纹优于 urllib），返回解压后的 bytes"""
    cmd = ["curl", "-s", "-L", "--compressed", "-m", str(timeout), "-H", "User-Agent: " + UA]
    if referer:
        cmd += ["-H", "Referer: " + referer]
    for h in (headers or []):
        cmd += ["-H", h]
    if data is not None:
        cmd += ["--data-binary", "@-"]
    cmd.append(url)
    try:
        kw = {}
        if data is not None:
            kw["input"] = data.encode("utf-8") if isinstance(data, str) else data
        p = subprocess.run(cmd, capture_output=True, timeout=timeout + 5, **kw)
    except Exception as e:
        log("HTTP 失败 %s: %s" % (url[:120], e))
        return b""
    raw = p.stdout
    if raw[:2] == b"\x1f\x8b":
        try:
            raw = gzip.decompress(raw)
        except Exception:
            pass
    return raw


def http_json(url, referer=None, headers=None, timeout=25):
    raw = http_bytes(url, referer, headers, timeout)
    if not raw:
        return {}
    try:
        return json.loads(raw.decode("utf-8", "replace"))
    except Exception:
        return {}


def http_post_json(url, obj, referer=None, headers=None, timeout=25):
    hdrs = ["Content-Type: application/json"] + list(headers or [])
    body = json.dumps(obj, ensure_ascii=False, separators=(",", ":"))
    raw = http_bytes(url, referer=referer, headers=hdrs, timeout=timeout, data=body)
    if not raw:
        return {}
    try:
        return json.loads(raw.decode("utf-8", "replace"))
    except Exception:
        return {}


def _strip_html(s):
    return re.sub(r"<[^>]+>", "", str(s or ""))


def _sample_even(items, limit):
    """均匀抽样，避免单段弹幕过多（对齐插件的 ExtractToNumber 逻辑）"""
    items = list(items)
    n = len(items)
    if n <= limit:
        return items
    step = (n + limit - 1) // limit
    return [items[i] for i in range(0, n, step)][:limit]


def _parallel_map(fn, seq, workers=3):
    seq = list(seq)
    if not seq:
        return []
    if len(seq) == 1 or workers <= 1:
        return [fn(x) for x in seq]
    with concurrent.futures.ThreadPoolExecutor(max_workers=workers) as ex:
        return list(ex.map(fn, seq))


# ------------------------------------------------------- 飞牛影视连接 ----

FNOS_SECRET = "NDzZTVxnRKP8Z0jXg1VAMonaG8akvh"
FNOS_APIKEY = "16CCEB3D-AB42-077D-36A1-F355324E4237"


def fnos_call(base, method, path, body=None, token=None, timeout=12):
    """按飞牛 Web 客户端 authx 签名调用 /v/api/v1 接口"""
    base = str(base or "").strip().rstrip("/")
    if not base.startswith(("http://", "https://")):
        return {}, "地址需以 http:// 或 https:// 开头"
    method = method.upper()
    if method == "GET":
        o = hashlib.md5(b"").hexdigest()
        data = None
    else:
        a = json.dumps(body, ensure_ascii=False, separators=(",", ":")) if body is not None else ""
        o = hashlib.md5(a.encode("utf-8")).hexdigest()
        data = a.encode("utf-8")
    nonce = str(random.randint(100000, 999999))
    ts = str(int(time.time() * 1000))
    raw = "_".join([FNOS_SECRET, path, nonce, ts, o, FNOS_APIKEY])
    authx = "nonce=%s&timestamp=%s&sign=%s" % (nonce, ts, hashlib.md5(raw.encode("utf-8")).hexdigest())
    cmd = ["curl", "-s", "-m", str(timeout), "-X", method,
           "-H", "authx: " + authx, "-H", "X-Trim-Client: web",
           "-H", "X-Trim-Client-Version: 640"]
    if data is not None:
        cmd += ["-H", "content-type: application/json", "--data-binary", "@-"]
    if token:
        cmd += ["-H", "Authorization: " + token]
    cmd.append(base + path)
    try:
        p = subprocess.run(cmd, input=data, capture_output=True, timeout=timeout + 5)
    except Exception as e:
        return {}, "无法连接飞牛服务器：%s" % e
    txt = p.stdout.decode("utf-8", "replace")
    try:
        j = json.loads(txt)
    except Exception:
        return {}, "飞牛接口未返回有效 JSON（请检查地址与端口，须填到 :5666）"
    return j, ""


def fnos_path_to_local(cfg, p):
    """把飞牛 API 返回的宿主机绝对路径换算成容器内路径：
    原路径在容器里存在则原样使用；否则按 cfg['path_map'] 做前缀替换
    （如 {"/vol2/1000/media": "/media"}，即宿主机媒体目录映射到容器内 /media）"""
    p = str(p or "").strip()
    if not p:
        return p
    np = posixpath.normpath(p)
    if os.path.exists(np):
        return np
    pm = (cfg or {}).get("path_map")
    if isinstance(pm, dict):
        pairs = []
        for k, v in pm.items():
            sk, dv = str(k or "").strip().rstrip("/"), str(v or "").strip().rstrip("/")
            if sk and dv:
                pairs.append((sk, dv))
        for src, dst in sorted(pairs, key=lambda kv: len(kv[0]), reverse=True):
            if np == src:
                return dst
            if np.startswith(src + "/"):
                return posixpath.normpath(dst + np[len(src):])
    return np


def learn_path_map(cfg, raw):
    """根据已配置且真实存在的容器内库目录，推导飞牛宿主机路径前缀映射并写入 cfg['path_map']。
    例：飞牛返回 /vol1/1000/media/movie，而本地库目录 /media/movie 存在（同为 movie）→ 记录 /vol1/1000/media -> /media。"""
    if not isinstance(raw, dict):
        return False
    libs = cfg.get("libraries") if isinstance(cfg.get("libraries"), dict) else {}
    by_base = {}
    for d in list(libs.values()):
        d = str(d or "").rstrip("/")
        if d and os.path.isdir(d):
            by_base.setdefault(posixpath.basename(d), d)
    pm = cfg.get("path_map")
    if not isinstance(pm, dict):
        pm = {}
    added = False
    for name, rd in raw.items():
        rd = str(rd or "").rstrip("/")
        if not rd or os.path.exists(rd):
            continue
        if fnos_path_to_local(cfg, rd) != posixpath.normpath(rd):
            continue    # 已有映射
        ld = str(libs.get(name) or "").rstrip("/")
        if not (ld and os.path.isdir(ld)):
            ld = by_base.get(posixpath.basename(rd), "")
        if not ld or posixpath.basename(ld) != posixpath.basename(rd):
            continue
        src_p, dst_p = posixpath.dirname(rd), posixpath.dirname(ld)
        if src_p and src_p != "/" and dst_p:
            if src_p not in pm:
                pm[src_p] = dst_p
                added = True
    if added:
        cfg["path_map"] = pm
    return added


def fnos_connect(base, username, password, cfg=None):
    """验证飞牛账号密码并读取媒体库映射；返回 (ok, msg, libraries, token)"""
    j, err = fnos_call(base, "POST", "/v/api/v1/login",
                       body={"username": username, "password": password})
    if err:
        return False, err, {}, ""
    data = j.get("data") if isinstance(j, dict) else None
    token = data.get("token") if isinstance(data, dict) else None
    if not token:
        msg = (j.get("msg") or j.get("message")) if isinstance(j, dict) else ""
        return False, "登录失败：%s" % (msg or "账号或密码错误"), {}, ""
    j2, err2 = fnos_call(base, "GET", "/v/api/v1/mdb/list", token=token)
    if err2:
        return False, "登录成功，但读取媒体库失败：%s" % err2, {}, token
    libs = j2.get("data") if isinstance(j2, dict) else None
    if not isinstance(libs, list):
        return False, "登录成功，但媒体库列表格式异常：%s" % (j2.get("msg") if isinstance(j2, dict) else ""), {}, token
    mapping = {}
    for lib in libs:
        name = lib.get("name") if isinstance(lib, dict) else None
        dirs = lib.get("dir_list") if isinstance(lib, dict) else None
        if name and isinstance(dirs, list) and dirs:
            mapping[name] = str(dirs[0]).rstrip("/")
    if not mapping:
        return False, "登录成功，但该账号下没有可用媒体库", {}, token
    if cfg is not None:
        raw = dict(mapping)
        if learn_path_map(cfg, raw):
            log("已推导飞牛路径映射：%s" % "、".join("%s -> %s" % kv for kv in cfg.get("path_map", {}).items()))
        mapping = {n: fnos_path_to_local(cfg, d) for n, d in raw.items()}
    missing = [d for d in mapping.values() if not os.path.isdir(d)]
    msg = "登录成功，已读取 %d 个影视库：%s" % (len(mapping), "、".join(mapping.keys()))
    if missing:
        msg += "（注意：容器内未找到媒体目录，请把宿主机媒体目录挂载到容器内 /media，或在 config.json 的 path_map 配置映射）"
    return True, msg, mapping, token



def fnos_api_get(cfg, method, path, body=None):
    """带登录态调用飞牛影视接口；token 失效时用已保存的账号密码自动重新登录一次"""
    fn = cfg.get("fnos") or {}
    base = str(fn.get("base") or "").strip()
    if not base or not fn.get("username"):
        return None, "未配置飞牛连接"
    if not base.startswith(("http://", "https://")):
        base = "http://" + base
    token = fn.get("token") or ""
    j, err = fnos_call(base, method, path, body=body, token=token)
    if not err and isinstance(j, dict) and j.get("code") in (0, None):
        return j, ""
    pwd = fn.get("password") or ""
    if pwd:
        ok, _msg, _mapping, new_token = fnos_connect(base, fn.get("username"), pwd, cfg=cfg)
        if ok and new_token:
            fn["token"] = new_token
            fn["connected"] = True
            try:
                save_config(CONFIG_PATH, cfg)
            except Exception:
                pass
            j, err = fnos_call(base, method, path, body=body, token=new_token)
            if not err and isinstance(j, dict) and j.get("code") in (0, None):
                return j, ""
    msg = err
    if not msg and isinstance(j, dict):
        msg = str(j.get("msg") or j.get("message") or "飞牛接口返回异常")
    return None, msg or "飞牛接口不可用"


def _parse_fnos_libs(libs):
    """把飞牛 /mdb/list 返回的媒体库列表解析成 {库名: 目录}"""
    mapping = {}
    if isinstance(libs, list):
        for lib in libs:
            if not isinstance(lib, dict):
                continue
            name = lib.get("name")
            dirs = lib.get("dir_list")
            if name and isinstance(dirs, list) and dirs:
                mapping[str(name)] = str(dirs[0]).rstrip("/")
    return mapping


def sync_fnos_libraries(cfg, force=False, reason="auto"):
    """同步飞牛影视库列表到本地配置：新增库自动加入并勾选、已移除的库去掉、目录变更更新；
    每个库若设置了自定义本地目录（lib_override）则保留自定义路径，不被飞牛目录覆盖。
    默认 30 秒内只同步一次；force=True 用于手动点「同步飞牛影视库」。"""
    fn = cfg.get("fnos") or {}
    if not (fn.get("base") and fn.get("username") and (fn.get("password") or fn.get("token"))):
        return {"ok": False, "msg": "尚未配置飞牛影视账号，请先在 ① 登录飞牛影视", "skipped": True}
    with LIB_SYNC_LOCK:
        now = time.time()
        if not force and LAST_LIB_SYNC.get("ts") and now - LAST_LIB_SYNC["ts"] < 30:
            return {"ok": True, "msg": "刚刚已同步过影视库", "skipped": True}
        j, err = fnos_api_get(cfg, "GET", "/v/api/v1/mdb/list")
        LAST_LIB_SYNC["ts"] = time.time()
        if not j:
            return {"ok": False, "msg": "读取飞牛影视库失败：%s" % (err or "接口不可用")}
        raw = _parse_fnos_libs(j.get("data"))
        if not raw:
            return {"ok": False, "msg": "飞牛返回的影视库列表为空（可能接口暂不可用）"}
        pm_changed = learn_path_map(cfg, raw)
        mapping = {n: fnos_path_to_local(cfg, d) for n, d in raw.items()}
        old_libs = dict(cfg.get("libraries") or {})
        fnos_old = cfg.get("lib_fnos") if isinstance(cfg.get("lib_fnos"), dict) else dict(old_libs)
        ov_old = cfg.get("lib_override") if isinstance(cfg.get("lib_override"), dict) else {}
        old_sel = list(cfg.get("selected_libs") or [])
        added = [n for n in mapping if n not in old_libs]
        removed = [n for n in old_libs if n not in mapping]
        changed = [n for n in mapping if n in fnos_old and fnos_old[n] != mapping[n]]
        order = [n for n in old_libs if n in mapping] + added
        new_fnos = {n: mapping[n] for n in order}
        new_eff = {n: (ov_old.get(n) or mapping[n]) for n in order}
        new_ov = {n: v for n, v in ov_old.items() if n in new_fnos and v and v != new_fnos.get(n)}
        sel = [n for n in old_sel if n in mapping]
        for n in added:
            if n not in sel:
                sel.append(n)
        if not sel:
            sel = list(order)
        libs_changed = (new_eff != old_libs) or (new_fnos != fnos_old) or (sel != old_sel) or pm_changed
        cfg["libraries"] = new_eff
        cfg["lib_fnos"] = new_fnos
        cfg["lib_override"] = new_ov
        cfg["selected_libs"] = sel
        LAST_LIB_SYNC.update({"ts": time.time(), "at": time.strftime("%Y-%m-%d %H:%M:%S"),
                              "added": added, "removed": removed, "changed": changed})
        if libs_changed:
            save_config(CONFIG_PATH, cfg)
            log("同步飞牛影视库：共 %d 个%s%s%s%s" % (
                len(mapping),
                ("，新增：%s" % "、".join(added)) if added else "",
                ("，移除：%s" % "、".join(removed)) if removed else "",
                ("，飞牛目录变更：%s" % "、".join(changed)) if changed else "",
                ("，本地自定义目录：%s" % "、".join(sorted(new_ov.keys()))) if new_ov else ""))
        else:
            log("同步飞牛影视库：共 %d 个，无变化" % len(mapping))
        msg = "已同步飞牛影视库：共 %d 个库" % len(mapping)
        if added:
            msg += "，新增 %s（已自动勾选）" % "、".join(added)
        if removed:
            msg += "，移除 %s" % "、".join(removed)
        if not (added or removed):
            msg += "（无变化）"
        return {"ok": True, "msg": msg, "added": added, "removed": removed,
                "changed": changed, "libraries": order, "selected_libs": sel}


def fnos_discover(cfg, names, recent_days=None):
    """调用飞牛影视 API 发现所选影视库新增/变更的视频文件。
    返回 (paths, err)：paths 为 None 表示 API 未启用或不可用（调用方回退本地目录扫描）。
    判定依据是飞牛入库记录里的文件 create_time（而非本地文件 mtime），可发现保留旧时间戳的新入库文件。
    """
    fn = cfg.get("fnos") or {}
    if not (fn.get("base") and fn.get("username") and fn.get("password")):
        return None, "未配置飞牛账号"
    j, err = fnos_api_get(cfg, "POST", "/v/api/v1/item/list", {"page": 1, "page_size": 500})
    if not j:
        return None, err
    data = j.get("data") or {}
    items = list(data.get("list") or [])
    total = int(data.get("total") or len(items))
    page = 1
    while len(items) < total and page < 30:
        page += 1
        jj, _e2 = fnos_api_get(cfg, "POST", "/v/api/v1/item/list", {"page": page, "page_size": 500})
        more = ((jj or {}).get("data") or {}).get("list") or []
        if not more:
            break
        items.extend(more)
    want = set(str(x) for x in (names or []))
    if not want:
        return [], ""
    cut_ms = (time.time() - recent_days * 86400) * 1000 if recent_days else None
    found = {}
    for it in items:
        if str(it.get("ancestor_name") or "") not in want:
            continue
        guid = it.get("guid")
        if not guid:
            continue
        jf, _ef = fnos_api_get(cfg, "GET", "/v/api/v1/media/itemfile/%s" % guid)
        if not jf:
            continue
        for f in (jf.get("data") or []):
            p = fnos_path_to_local(cfg, str(f.get("file_path") or "").strip())
            if not p or os.path.splitext(p)[1].lower() not in VIDEO_EXT:
                continue
            if not os.path.isfile(p):
                continue
            if cut_ms is not None:
                try:
                    ct = float(f.get("create_time"))
                except (TypeError, ValueError):
                    ct = os.stat(p).st_mtime * 1000
                if ct < cut_ms:
                    continue
            found[os.path.normpath(p)] = True
    return sorted(found.keys()), ""


def _parse_mp_date(val):
    """解析 MoviePilot 整理历史中的日期字符串为 epoch 秒"""
    if not val:
        return 0.0
    txt = str(val).strip()[:19]
    for fmt in ("%Y-%m-%d %H:%M:%S", "%Y-%m-%dT%H:%M:%S", "%Y-%m-%d"):
        try:
            return time.mktime(time.strptime(txt, fmt))
        except ValueError:
            pass
    return 0.0


def moviepilot_call(cfg, path, params=None):
    """调用 MoviePilot REST API（X-API-KEY 认证），返回 (json, err)"""
    mp = cfg.get("moviepilot") or {}
    base = str(mp.get("base") or "").strip().rstrip("/")
    key = str(mp.get("api_key") or "").strip()
    if not (base and key):
        return None, "未配置 MoviePilot 地址或 API Key"
    if not base.startswith(("http://", "https://")):
        base = "http://" + base
    url = base + path
    if params:
        url += "?" + urllib.parse.urlencode(params)
    cmd = ["curl", "-s", "-m", "15", "-H", "X-API-KEY: " + key,
           "-H", "Accept: application/json", url]
    txt = ""
    try:
        p = subprocess.run(cmd, capture_output=True, timeout=20)
        txt = p.stdout.decode("utf-8", "replace").strip()
        j = json.loads(txt)
    except Exception as e:
        return None, "MoviePilot 请求失败：%s" % e
    if not isinstance(j, dict) or not j.get("success"):
        msg = (j.get("message") or txt[:120]) if isinstance(j, dict) else txt[:120]
        return None, "MoviePilot 返回错误：%s" % (msg or "请检查地址和 API Key")
    return j, ""


def moviepilot_discover(cfg, names, recent_days=None):
    """从 MoviePilot 整理历史发现经它入库的视频文件。
    返回 (paths, err)：paths 为 None 表示未配置或不可用（不影响飞牛 API 与本地扫盘）。
    """
    mp = cfg.get("moviepilot") or {}
    if not (str(mp.get("base") or "").strip() and str(mp.get("api_key") or "").strip()):
        return None, "未配置 MoviePilot"
    cut = (time.time() - recent_days * 86400) if recent_days else 0.0
    _, dirs = resolve_libs(cfg, None)
    prefixes = tuple(os.path.abspath(d).rstrip("/") + "/" for d in dirs if d)
    found = {}
    for page in range(1, 21):
        j, err = moviepilot_call(cfg, "/api/v1/history/transfer",
                                 {"page": page, "count": 100, "status": "true"})
        if not j:
            return None, err
        data = j.get("data") or {}
        rows = data.get("list") or []
        if not rows:
            break
        stop = False
        for it in rows:
            if it.get("status") is False:
                continue
            dt = _parse_mp_date(it.get("date"))
            if cut and dt and dt < cut:
                stop = True
                continue
            p = fnos_path_to_local(cfg, str(it.get("dest") or "").strip())
            if not p or os.path.splitext(p)[1].lower() not in VIDEO_EXT:
                continue
            if not os.path.isfile(p):
                continue
            ap = os.path.abspath(p)
            if prefixes and not any(ap.startswith(d) for d in prefixes):
                continue
            if cut and not dt:
                try:
                    if os.path.getmtime(p) < cut:
                        continue
                except OSError:
                    continue
            found[ap] = dt
        if stop or len(rows) < 100 or page * 100 >= int(data.get("total") or 0):
            break
    return sorted(found.keys()), ""


def dandan_verify(dcfg):
    """实际调用弹弹play 接口校验 AppId / AppSecret 签名"""
    app_id, app_secret = dcfg.get("app_id", "").strip(), dcfg.get("app_secret", "").strip()
    if not app_id or not app_secret:
        return False, "请先填写完整的 AppId 和 AppSecret"
    if not re.fullmatch(r"\d{4,12}", app_id):
        return False, "AppId 是开发者中心的数字编号，不是弹弹play 网站账号；请到 dev.dandanplay.com 创建应用获取"
    if len(app_secret) < 16:
        return False, "AppSecret 是开发者中心分配的长密钥，不是网站登录密码；请到 dev.dandanplay.com 创建应用获取"
    path = "/api/v2/search/episodes"
    q = urllib.parse.urlencode({"anime": "武林外传", "episode": 1})
    url = "https://api.dandanplay.net" + path + "?" + q
    cmd = ["curl", "-s", "-m", "12", "-i", "-H", "User-Agent: " + UA]
    for h in dandan_headers(path, dcfg):
        cmd += ["-H", h]
    cmd.append(url)
    try:
        p = subprocess.run(cmd, capture_output=True, timeout=17)
    except Exception as e:
        return False, "无法连接弹弹play：%s" % e
    head, _, body = p.stdout.partition(b"\r\n\r\n")
    htxt = head.decode("utf-8", "replace")
    m = re.search(r"HTTP/\S+\s+(\d{3})", htxt)
    code = int(m.group(1)) if m else 0
    eh = re.search(r"(?i)X-Error-Message:\s*([^\r\n]+)", htxt)
    if code == 200:
        try:
            j = json.loads(body.decode("utf-8", "replace"))
        except Exception:
            return False, "弹弹play 返回异常响应，凭证未启用"
        if isinstance(j, dict) and isinstance(j.get("animes"), list):
            return True, "凭证验证成功，已启用弹弹play"
        detail = j.get("message") if isinstance(j, dict) else ""
        return False, "凭证验证失败：%s" % (detail or "未知错误")
    if code in (401, 403):
        return False, "凭证验证失败：%s（请检查 AppId / AppSecret）" % (
            eh.group(1).strip() if eh else "签名无效或凭证错误")
    if code:
        return False, "弹弹play 返回 HTTP %d，凭证未启用" % code
    return False, "无法连接弹弹play（网络超时或被拦截），凭证未启用"


# ------------------------------------------------------------ 文件名解析 ----

def clean_title(raw):
    # 方括号/书名号内的中文常是影片中文名（如 [末世行者]The.Dog.Stars...）
    for b in re.findall(r"[\[【]([^\]】]*)[\]】]", raw):
        if re.search(r"[\u4e00-\u9fff]", b):
            return b.strip(" -:：.")
    s = re.sub(r"[\[\(（【][^\]\)）】]*[\]\)）】]", " ", raw)
    s = re.sub(r"(?i)\bS\d{1,2}\s*E\d{1,4}\b.*$", "", s)
    s = re.sub(r"(?i)\b(?:19|20)\d{2}\b", " ", s)
    s = re.sub(r"[_\-\s]+", ".", s)
    parts = [p.strip() for p in s.split(".") if p.strip()]
    tech = re.compile(
        r"(?i)^(2160p|1080p|720p|480p|4k|uhd|hdr|dv|web-?dl|web|bluray|blu-?ray|remux|"
        r"h\.?264|h\.?265|x264|x265|hevc|avc|aac\d?(\.\d)?|dts.*|truehd|atmos|ac3|"
        r"flac|mp4|mkv|ts|chs|cht|gb|big5|mweb|ailmweb|carpt|tx|frds|chr|media|"
        r"中字|国配|粤语|国语|简繁|无水印|超清|高清|全集|完结|season\s*\d+|episode\s*\d+)$")
    parts = [p for p in parts if not tech.match(p)]
    chinese = [p for p in parts if re.search(r"[\u4e00-\u9fff]", p)]
    if chinese:
        # 取第一段连续中文，并去掉末尾英文残留
        first = chinese[0]
        m = re.search(r"[\u4e00-\u9fff][\u4e00-\u9fff0-9·:：!！?？\- ]*", first)
        return (m.group(0) if m else first).strip(" -:：.")
    return parts[0] if parts else ""


def parse_media(path, aliases=None):
    stem = os.path.splitext(os.path.basename(path))[0]
    parent = os.path.basename(os.path.dirname(path))
    m = re.search(r"(?i)\bS(\d{1,2})\s*E(\d{1,4})\b", stem)
    season, episode = (int(m.group(1)), int(m.group(2))) if m else (1, None)
    if episode is None:
        m2 = re.search(r"第\s*(\d{1,4})\s*集", stem)
        if m2:
            episode = int(m2.group(1))
        else:
            m3 = re.search(r"(?i)(?:\b|\.)(?:E|EP)\s*(\d{1,4})(?:\b|\.)", stem)
            if m3:
                episode = int(m3.group(1))
    ym = re.search(r"(?:\(|（|\.|^)(19\d{2}|20[0-2]\d)(?:\)|）|\.|_|$)", stem)
    year = int(ym.group(1)) if ym else None
    title = clean_title(stem)
    if not title or not re.search(r"[\u4e00-\u9fff]", title):
        t2 = clean_title(parent)
        if t2 and re.search(r"[\u4e00-\u9fff]", t2):
            title = t2
    for k, v in (aliases or {}).items():
        if k.lower() in stem.lower() or k.lower() in title.lower():
            title = v
            break
    is_movie = episode is None and not re.search(r"(?i)\bS\d{1,2}\b", stem)
    return {"title": title, "season": season, "episode": episode, "year": year, "is_movie": is_movie}


def similarity(a, b):
    if not a or not b:
        return 0.0
    a, b = a.lower(), b.lower()
    ratio = difflib.SequenceMatcher(None, a, b).ratio()
    if a == b:
        return 1.0
    if a in b or b in a:
        return max(ratio, 0.78 * min(len(a), len(b)) / max(len(a), len(b)) + 0.2)
    return ratio


def has_bad(title):
    t = title.lower()
    return any(w in t for w in BAD_WORDS)


# --------------------------------------------------------------- 爱奇艺 ----

def iqiyi_candidates(title):
    url = "https://search.video.iqiyi.com/o?if=html5&key=" + urllib.parse.quote(title)
    d = http_json(url)
    data = d.get("data")
    if not isinstance(data, dict):
        return []
    out = []
    for doc in (data.get("docinfos") or []):
        a = doc.get("albumDocInfo") or {}
        meta = a.get("video_lib_meta") or {}
        aid = meta.get("qipu_id") or a.get("albumId")
        if not aid:
            continue
        sc = similarity(title, a.get("albumTitle", ""))
        channel = a.get("channel", "")
        if not meta:
            sc -= 0.30  # 片花/剪辑
        if any(k in channel for k in ("电视剧", "动漫", "电影", "少儿", "纪录片")):
            sc += 0.12
        if has_bad(a.get("albumTitle", "")):
            sc -= 0.4
        out.append((sc, str(aid), a.get("albumTitle", ""), channel, a.get("videoinfos") or []))
    out.sort(key=lambda x: -x[0])
    return out[:6]


def iqiyi_episode_list(aid):
    url = "https://pcw-api.iqiyi.com/albums/album/avlistinfo?aid=%s&page=1&size=999&callback=" % aid
    d = http_json(url)
    data = d.get("data")
    if not isinstance(data, dict):
        return []
    return data.get("epsodelist") or []


def iqiyi_danmu(tvid, max_pages=40, delay=0.25):
    comments = []
    path_part = "%s/%s" % (str(tvid)[-4:-2], str(tvid)[-2:])
    for page in range(1, max_pages + 1):
        url = "https://cmts.iqiyi.com/bullet/%s/%s_300_%d.z" % (path_part, tvid, page)
        raw = http_bytes(url, referer="https://www.iqiyi.com/")
        if not raw:
            break
        try:
            xml = zlib.decompress(raw).decode("utf-8", "replace")
        except Exception:
            break
        entries = re.findall(r"<bulletInfo>(.*?)</bulletInfo>", xml, re.S)
        if not entries:
            break
        for e in entries:
            text = html.unescape((re.search(r"<content>(.*?)</content>", e, re.S) or [None, ""])[1]).strip()
            tm = re.search(r"<showTime>([\d.]+)</showTime>", e)
            if not text or not tm:
                continue
            color = (re.search(r"<color>([0-9a-fA-F]{6})</color>", e) or [None, "ffffff"])[1]
            pos = (re.search(r"<position>(\d+)</position>", e) or [None, "0"])[1]
            comments.append({"time": float(tm.group(1)), "text": text, "color": color, "mode": int(pos)})
        if delay:
            time.sleep(delay)
    return comments


def fetch_iqiyi(meta, cfg):
    delay = cfg.get("request_delay", 0.4)
    mk = "iqiyi:" + meta["title"]
    cached = META.get(mk)
    if cached and time.time() - cached.get("ts", 0) < META_TTL:
        eps_map = cached.get("eps") or {}
        if not eps_map:
            return [], ""
        tvid = eps_map.get("movie") if meta["is_movie"] else eps_map.get(str(meta["episode"]))
        if tvid:
            comments = iqiyi_danmu(tvid, delay=delay)
            if len(comments) >= cfg.get("min_comments", 10):
                log("  爱奇艺命中(缓存): %s 第%s集 (%d 条)" % (meta["title"], meta["episode"], len(comments)))
                return comments, "iqiyi:%s:%s" % (cached.get("aid"), tvid)
            return [], ""
    found_eps, chosen_aid, chosen_eps, chosen_title = {}, "", [], ""
    for sc, aid, album_title, channel, videoinfos in iqiyi_candidates(meta["title"]):
        if sc < 0.25:
            continue
        eps = iqiyi_episode_list(aid)
        if not eps:
            eps = [v for v in videoinfos if v.get("tvId")]
        if not eps:
            continue
        found_eps = {str(e.get("order") or e.get("itemNumber")): e.get("tvId")
                     for e in eps if (e.get("order") or e.get("itemNumber")) and e.get("tvId")}
        if found_eps:
            chosen_aid, chosen_eps, chosen_title = aid, eps, album_title
            break
    if not found_eps:
        META[mk] = {"ts": time.time(), "eps": {}}
        return [], ""
    ep = meta["episode"]
    if meta["is_movie"] or ep is None:
        chosen = chosen_eps[0]
    else:
        chosen = None
        for e in chosen_eps:
            if str(e.get("order") or e.get("itemNumber")) == str(ep):
                chosen = e
                break
        if chosen is None:
            for e in chosen_eps:
                if re.search(r"第\s*0*%d\s*[集话]" % ep, str(e.get("name") or e.get("itemTitle") or "")):
                    chosen = e
                    break
        if chosen is None and 1 <= ep <= len(chosen_eps):
            chosen = chosen_eps[ep - 1]
    if chosen is None:
        META[mk] = {"ts": time.time(), "eps": found_eps, "aid": chosen_aid}
        return [], ""
    if meta["is_movie"]:
        found_eps["movie"] = chosen["tvId"]
    META[mk] = {"ts": time.time(), "eps": found_eps, "aid": chosen_aid}
    comments = iqiyi_danmu(chosen["tvId"], delay=delay)
    if len(comments) >= cfg.get("min_comments", 10):
        log("  爱奇艺命中: %s / %s (tvId=%s, %d 条)" % (chosen_title, chosen.get("name", ""), chosen["tvId"], len(comments)))
        return comments, "iqiyi:%s:%s" % (chosen_aid, chosen["tvId"])
    return [], ""


# --------------------------------------------------------------- 腾讯视频 ----

TENCENT_HEADERS = [
    "Referer: https://v.qq.com/",
    "Origin: https://v.qq.com",
    "Cookie: pgv_pvid=40b67e3b06027f3d; video_platform=2; vversion_name=8.2.95; video_bucketid=4; video_omgid=0a1ff6bc9407c0b1cff86ee5d359614d",
]


def tencent_candidates(meta):
    title = meta["title"]
    d = http_post_json(
        "https://pbaccess.video.qq.com/trpc.videosearch.mobile_search.MultiTerminalSearch/MbSearch?vplatform=2",
        {"filterValue": "", "retry": 0, "query": title, "pagenum": 0, "pagesize": 20,
         "adRequestInfo": "", "sdkRequestInfo": ""},
        headers=TENCENT_HEADERS, timeout=20)
    data = d.get("data") or {}
    boxes = [((data.get("normalList") or {}).get("itemList") or [])]
    for ab in (data.get("areaBoxList") or []):
        boxes.append(ab.get("itemList") or [])
    out, seen = [], set()
    for box in boxes:
        for it in box:
            vi = it.get("videoInfo") or {}
            cid = str((it.get("doc") or {}).get("id") or "")
            if not vi or not cid or cid in seen or vi.get("videoDoc") is not None:
                continue
            sites = vi.get("playSites") or []
            if sites and not any(s.get("enName") == "qq" for s in sites):
                continue
            t = _strip_html(vi.get("title", ""))
            if not t:
                continue
            if meta.get("is_movie") and vi.get("typeName") != "电影":
                continue
            if not meta.get("is_movie") and vi.get("typeName") == "电影":
                continue
            sc = similarity(title, t)
            yr = vi.get("year")
            if meta.get("year") and yr and str(yr).isdigit() and int(meta["year"]) == int(yr):
                sc += 0.08
            seen.add(cid)
            out.append((sc, cid, t, vi.get("typeName") or "", yr))
    out.sort(key=lambda x: -x[0])
    return out[:6]


def tencent_episodes(cid):
    """腾讯剧集列表：长剧/年番按每 30 集一个 tab 分段，需要遍历 tabs 的 page_context 取全部集数"""
    url = ("https://pbaccess.video.qq.com/trpc.universal_backend_service.page_server_rpc.PageServer/"
           "GetPageData?video_appid=3000010&vplatform=2")
    eps, seen = [], set()

    def add_items(arr):
        for x in arr or []:
            p = x.get("item_params") or {}
            if not p.get("vid") or p.get("is_trailer") == "1":
                continue
            t = str(p.get("title") or "")
            if any(w in t for w in ("直拍", "彩蛋", "直播回顾")):
                continue
            vid = str(p.get("vid"))
            if vid in seen:
                continue
            seen.add(vid)
            eps.append(p)

    def fetch(page):
        d = http_post_json(url, {"has_cache": 1, "page_params": page}, headers=TENCENT_HEADERS, timeout=25)
        data = d.get("data") or {}
        mld = data.get("module_list_datas") or []
        md = ((mld[0].get("module_datas") or [{}])[0]) if mld else {}
        arr = (md.get("item_data_lists") or {}).get("item_datas") or []
        return md, arr

    base = {"page_type": "detail_operation", "page_id": "vsite_episode_list", "id_type": "1",
            "page_size": "30", "cid": cid, "lid": "0", "req_from": "web_mobile"}
    md, arr = fetch(base)
    add_items(arr)
    tabs = []
    try:
        tabs = json.loads((md.get("module_params") or {}).get("tabs") or "[]")
    except Exception:
        tabs = []
    if isinstance(tabs, list) and len(tabs) > 1:
        for t in tabs:
            if not isinstance(t, dict) or t.get("selected") or not t.get("page_context"):
                continue
            page = dict(base)
            page["page_context"] = t["page_context"]
            _md2, arr2 = fetch(page)
            add_items(arr2)
        return eps
    # 无分段 tabs 的普通剧集：沿用翻页逻辑兜底
    next_ctx, last_id = "", ""
    for _ in range(6):
        if next_ctx:
            page = dict(base)
            page["page_size"] = "100"
            page["page_context"] = next_ctx
            _md2, arr = fetch(page)
            add_items(arr)
        if not arr or len(arr) < 100:
            break
        last = (arr[-1].get("item_params") or {}).get("vid")
        if not last or last == last_id:
            break
        last_id = last
        begin = len(eps) + 1
        next_ctx = "episode_begin=%d&episode_end=%d&episode_step=100" % (begin, begin + 99)
    return eps


def tencent_danmu(vid, delay=0.05):
    base = http_json("https://dm.video.qq.com/barrage/base/" + vid, referer="https://v.qq.com/", timeout=20)
    idx = base.get("segment_index") or {}
    if not idx:
        return []
    try:
        start = int(base.get("segment_start") or 0)
        span = int(base.get("segment_span") or 30000)
    except (TypeError, ValueError):
        start, span = 0, 30000
    keys = []
    if span > 0:
        i = start
        while str(i) in idx and len(keys) < 3000:
            keys.append(str(i))
            i += span
    else:
        keys = sorted(idx.keys(), key=lambda k: int(k))
    def fetch_seg(k):
        name = (idx.get(k) or {}).get("segment_name")
        if not name:
            return []
        d = http_json("https://dm.video.qq.com/barrage/segment/%s/%s" % (vid, name),
                      referer="https://v.qq.com/", timeout=20)
        return d.get("barrage_list") or []

    comments = []
    for items in _parallel_map(fetch_seg, keys, 4):
        for c in _sample_even(items, 100):
            text = str(c.get("content") or "").replace("VIP :", "").strip()
            if not text:
                continue
            try:
                t = float(c.get("time_offset") or 0) / 1000.0
            except (TypeError, ValueError):
                continue
            color, mode = "ffffff", 0
            cs = c.get("content_style")
            if isinstance(cs, str) and cs:
                try:
                    cs = json.loads(cs)
                except Exception:
                    cs = None
            if isinstance(cs, dict):
                col = str(cs.get("color") or "").strip().lstrip("#")
                if re.fullmatch(r"[0-9a-fA-F]{6}", col):
                    color = col.lower()
                pos = cs.get("position")
                if pos == 2:
                    mode = 1
                elif pos == 3:
                    mode = 2
            comments.append({"time": t, "text": text, "color": color, "mode": mode})
    return comments


def fetch_tencent(meta, cfg):
    delay = cfg.get("request_delay", 0.4)
    mk = "tencent:" + meta["title"]
    cached = META.get(mk)
    if cached and time.time() - cached.get("ts", 0) < META_TTL:
        vid = (cached.get("eps") or {}).get("movie" if meta["is_movie"] else str(meta["episode"]))
        if vid:
            comments = tencent_danmu(vid, delay=min(delay, 0.1))
            if len(comments) >= cfg.get("min_comments", 10):
                log("  腾讯视频命中(缓存): %s 第%s集 (%d 条)" % (meta["title"], meta["episode"], len(comments)))
                return comments, "tencent:%s" % vid
        return [], ""
    eps_map, chosen_cid, chosen_vid, chosen_title = {}, "", "", ""
    for sc, cid, title, type_name, year in tencent_candidates(meta):
        if sc < 0.5:
            continue
        # 校验候选是否为该剧集的官方条目：片名需与查询名基本一致且去掉“年番/第X季/正在更新中”等后缀；
        # 排除同名/近似的搬运号合集或其他番（如 牧神记 ≠ 妖神记、凡人修仙传 ≠ 沙雕动画/专栏合集）
        ct = re.sub(r"[《》【】\[\]\s]", "", title or "")
        ct = re.sub(r"(?:动漫|动画|年番|第[一二三四五六七八九十\d]+季|正在更新中|全集)+$", "", ct).strip()
        if similarity(meta["title"], ct) < 0.85:
            continue
        eps = tencent_episodes(cid)
        if not eps:
            continue
        if not meta.get("is_movie") and len(eps) >= 3:
            numlike = sum(1 for e in eps if re.fullmatch(r"\s*(?:第\s*)?\d+\s*(?:集|话)?\s*", str(e.get("title") or "")))
            if numlike < len(eps) * 0.6:
                continue
        ep_map, pick = {}, None
        for i, e in enumerate(eps, 1):
            m = re.search(r"(\d+)", str(e.get("title") or ""))
            num = str(int(m.group(1))) if m else str(i)
            ep_map.setdefault(num, str(e.get("vid")))
        if meta["is_movie"]:
            pick = eps[0]
            ep_map["movie"] = str(pick.get("vid"))
        else:
            ep = meta["episode"]
            if ep is not None:
                pick = next((e for e in eps if str(e.get("vid")) == ep_map.get(str(ep))), None)
                if pick is None and 1 <= ep <= len(eps):
                    pick = eps[ep - 1]
        if not pick:
            continue
        eps_map, chosen_cid = ep_map, cid
        chosen_vid, chosen_title = str(pick.get("vid")), title
        break
    if not chosen_vid:
        META[mk] = {"ts": time.time(), "eps": {}}
        return [], ""
    META[mk] = {"ts": time.time(), "eps": eps_map, "cid": chosen_cid}
    comments = tencent_danmu(chosen_vid, delay=min(delay, 0.1))
    if len(comments) >= cfg.get("min_comments", 10):
        log("  腾讯视频命中: %s / %s (%d 条)" % (chosen_title, meta["episode"], len(comments)))
        return comments, "tencent:%s" % chosen_vid
    return [], ""


# ---------------------------------------------------------------- B 站 ----

def bilibili_bangumi_lookup(meta):
    """B站搜索中的番剧/国创/电影季（search/all/v2 的 media_bangumi/media_ft 块），返回按相似度排序的 (score, season_id, title, type, eps)"""
    title = meta["title"]
    mk = "bili_season:" + title
    cached = META.get(mk)
    if cached and time.time() - cached.get("ts", 0) < META_TTL:
        return cached.get("seasons") or []
    try:
        d = http_json("https://api.bilibili.com/x/web-interface/search/all/v2?" +
                      urllib.parse.urlencode({"keyword": title}))
    except Exception:
        return []
    cands = []
    for block in (d.get("data", {}).get("result") or []):
        rt = block.get("result_type")
        if rt not in ("media_bangumi", "media_ft"):
            continue
        for x in (block.get("data") or []):
            sid = x.get("season_id")
            if not sid:
                continue
            t = html.unescape(re.sub(r"<[^>]+>", "", str(x.get("title") or ""))).strip()
            stype = str(x.get("season_type_name") or "")
            sc = similarity(title, t)
            cands.append((sc, int(sid), t, stype, int(x.get("ep_size") or 0)))
    cands.sort(key=lambda z: -z[0])
    seasons = [c for c in cands if c[0] >= 0.6][:4]
    META[mk] = {"ts": time.time(), "seasons": seasons}
    return seasons


def bilibili_bangumi_episode(meta):
    """在匹配到的 B站官方季里按集数定位正片（排除几十秒的预告），返回 (season_id, season_title, ep)"""
    ep = meta.get("episode")
    for sc, sid, stitle, stype, total in bilibili_bangumi_lookup(meta):
        if meta.get("is_movie") and stype and "电影" not in stype:
            continue
        if not meta.get("is_movie") and stype == "电影":
            continue
        mk2 = "bili_eps:%d" % sid
        cached = META.get(mk2)
        if not cached or time.time() - cached.get("ts", 0) > META_TTL:
            try:
                d = http_json("https://api.bilibili.com/pgc/view/web/season?season_id=%s" % sid,
                              referer="https://www.bilibili.com/")
            except Exception:
                continue
            eps = ((d.get("result") or {}).get("episodes") or [])
            slim = []
            for e in eps:
                cid = e.get("cid")
                if not cid:
                    continue
                try:
                    dur = int(e.get("duration") or 0)
                except (TypeError, ValueError):
                    dur = 0
                slim.append({"title": str(e.get("title") or "").strip(),
                             "long": str(e.get("long_title") or "").strip(),
                             "cid": str(cid), "dur": dur,
                             "badge": str(e.get("badge") or ""),
                             "bvid": str(e.get("bvid") or "")})
            cached = {"ts": time.time(), "eps": slim}
            META[mk2] = cached
        eps = cached.get("eps") or []
        if not eps:
            continue
        if meta.get("is_movie"):
            pick = max(eps, key=lambda e: e["dur"])
            if pick["dur"] >= 180000:
                return sid, stitle, pick
            continue
        if ep is None:
            continue
        same = [e for e in eps if e["title"] == str(ep)]
        if not same:
            main = [e for e in eps if e["badge"] != "预告" and e["dur"] >= 180000]
            if 1 <= ep <= len(main):
                same = [main[ep - 1]]
        if not same:
            continue
        pick = max(same, key=lambda e: e["dur"])
        if pick["dur"] < 180000:
            continue
        return sid, stitle, pick
    return None


def bilibili_candidates(meta):
    title, ep = meta["title"], meta["episode"]
    if ep and not meta["is_movie"]:
        kws = ["%s 第%d集" % (title, ep), title]
    elif meta["is_movie"]:
        kws = [title + " 电影", title]
    else:
        kws = [title]
    videos, seen_bvid = [], set()
    for kw in kws:
        d = http_json("https://api.bilibili.com/x/web-interface/search/all/v2?" +
                      urllib.parse.urlencode({"keyword": kw}))
        for block in (d.get("data", {}).get("result") or []):
            if block.get("result_type") == "video":
                for x in (block.get("data") or []):
                    if x.get("bvid") and x["bvid"] not in seen_bvid:
                        seen_bvid.add(x["bvid"])
                        videos.append(x)
        time.sleep(0.2)
    out = []
    for x in videos:
        t = html.unescape(re.sub(r"<[^>]+>", "", x.get("title", "")))
        sc = similarity(title, t) * 0.7
        if ep is not None and (str(ep) in t or "第%d集" % ep in t or "EP%d" % ep in t.upper()):
            sc += 0.4
        if has_bad(t):
            sc -= 0.7
        if re.search(r"\d+:\d+", str(x.get("duration", ""))):
            sc += 0.03
        out.append((sc, x.get("bvid"), t, x.get("duration")))
    out.sort(key=lambda z: -z[0])
    return out[:8]


def bilibili_danmu(bvid, delay=0.3):
    v = http_json("https://api.bilibili.com/x/web-interface/view?bvid=" + bvid)
    data = v.get("data") or {}
    cid = data.get("cid")
    if not cid:
        return []
    return bilibili_danmu_cid(cid, delay=delay)


def bilibili_danmu_cid(cid, delay=0.3):
    xml = http_bytes("https://api.bilibili.com/x/v1/dm/list.so?oid=%s" % cid,
                     referer="https://www.bilibili.com/").decode("utf-8", "replace")
    comments = []
    for m in re.finditer(r'<d p="([^"]+)">(.*?)</d>', xml, re.S):
        parts = m.group(1).split(",")
        if len(parts) < 4:
            continue
        try:
            tm = float(parts[0])
            mode = int(parts[1])
            color = int(parts[3])
        except ValueError:
            continue
        text = html.unescape(m.group(2)).strip()
        if not text:
            continue
        color_hex = "%02x%02x%02x" % ((color >> 16) & 255, (color >> 8) & 255, color & 255)
        # B站弹幕模式：1/2/3 滚动，4 底部，5 顶部；内部约定 0=滚动 1=顶部 2=底部
        bmode = 2 if mode == 4 else (1 if mode == 5 else 0)
        comments.append({"time": tm, "text": text, "color": color_hex, "mode": bmode})
    if delay:
        time.sleep(delay)
    return comments


def fetch_bilibili(meta, cfg):
    delay = cfg.get("request_delay", 0.4)
    mk = "bili_miss:" + meta["title"]
    cached = META.get(mk)
    if cached and time.time() - cached < 1800:
        return [], ""
    # 1) 优先匹配 B站官方番剧/国创季的正片（如 牧神记、凡人修仙传 等独播/同步年番）
    hit = bilibili_bangumi_episode(meta)
    if hit:
        sid, stitle, e = hit
        comments = bilibili_danmu_cid(e["cid"], delay=min(delay, 0.2))
        if len(comments) >= cfg.get("min_comments", 10):
            log("  B站番剧命中: %s 第%s集 (%s, %d 条)" % (
                stitle, meta.get("episode") if meta.get("episode") is not None else "电影",
                e.get("bvid") or e["cid"], len(comments)))
            return comments, "bilibili:%s" % (e.get("bvid") or e["cid"])
        time.sleep(delay)
    # 2) 普通投稿视频搜索兜底
    for sc, bvid, title, dur in bilibili_candidates(meta):
        if sc < 0.22 or not bvid:
            continue
        comments = bilibili_danmu(bvid, delay=delay)
        if len(comments) >= cfg.get("min_comments", 10):
            log("  B站命中: %s (%s, %d 条)" % (title[:60], bvid, len(comments)))
            return comments, "bilibili:%s" % bvid
        time.sleep(delay)
    META[mk] = time.time()
    return [], ""


# ------------------------------------------------------------------ 优酷 ----

YOUKU_APPKEY = "24679788"
YOUKU_MSIGN_SALT = "MkmC9SoIw6xCkSKHhJ7b5D2r51kBiREr"
YOUKU_LOCK = threading.Lock()
YOUKU_TOKENS = {"ts": 0.0, "cna": "", "token": "", "cookie": ""}


def _parse_set_cookies(raw):
    out = {}
    for line in str(raw or "").splitlines():
        m = re.match(r"(?i)^set-cookie: *([^=]+)=([^;]+)", line.strip())
        if m:
            out[m.group(1).strip()] = m.group(2).strip()
    return out


def _curl_head(url, referer=None, timeout=15):
    cmd = ["curl", "-s", "-i", "-m", str(timeout), "-H", "User-Agent: " + UA]
    if referer:
        cmd += ["-H", "Referer: " + referer]
    cmd.append(url)
    try:
        p = subprocess.run(cmd, capture_output=True, timeout=timeout + 5)
        return p.stdout.decode("utf-8", "replace")
    except Exception:
        return ""


def youku_tokens(force=False):
    """获取 cna 与 mtop 令牌 Cookie（对标插件 YoukuApi.EnsureTokenCookie）"""
    with YOUKU_LOCK:
        t = YOUKU_TOKENS
        if not force and t["token"] and t["cna"] and time.time() - t["ts"] < 1500:
            return t["cna"], t["token"], t["cookie"]
        cna = _parse_set_cookies(_curl_head("https://log.mmstat.com/eg.js")).get("cna", "")
        ck = _parse_set_cookies(_curl_head(
            "https://acs.youku.com/h5/mtop.com.youku.aplatform.weakget/1.0/?jsv=2.5.1&appKey=" + YOUKU_APPKEY))
        token = ck.get("_m_h5_tk", "").split("_")[0]
        cookie = "; ".join("%s=%s" % (k, v) for k, v in ck.items())
        if cna and token:
            t.update({"ts": time.time(), "cna": cna, "token": token, "cookie": cookie})
        return cna, token, cookie


def youku_candidates(meta):
    title = meta["title"]
    url = "https://search.youku.com/api/search?" + urllib.parse.urlencode({
        "keyword": title, "userAgent": UA, "site": 1, "categories": 0, "ftype": 0, "ob": 0, "pg": 1})
    d = http_json(url, referer="https://so.youku.com/", timeout=20)
    out = []
    for comp in (d.get("pageComponentList") or []):
        cd = comp.get("commonData") or {}
        td = cd.get("titleDTO") or {}
        if not cd or not td or cd.get("hasYouku") != 1 or cd.get("isYouku") != 1:
            continue
        display = str(td.get("displayName") or "")
        if any(w in display for w in ("中配版", "抢先看", "非正片", "解读", "揭秘", "赏析", "《")):
            continue
        t = re.sub(r"\[.+?\]|\(.+?\)|【.+?】", "", display)
        feat = str(cd.get("feature") or "")
        ym = re.search(r"(?:18|19|20)\d{2}", feat)
        year = int(ym.group(0)) if ym else None
        is_movie = "电影" in feat
        if bool(meta.get("is_movie")) != is_movie:
            continue
        sc = similarity(title, t)
        if meta.get("year") and year and int(meta["year"]) == year:
            sc += 0.08
        sid = str(cd.get("showId") or "")
        if sid:
            out.append((sc, sid, t, year, int(cd.get("episodeTotal") or 0)))
    out.sort(key=lambda x: -x[0])
    return out[:6]


def youku_episodes(show_id):
    eps, page = [], 1
    while page <= 8:
        url = ("https://openapi.youku.com/v2/shows/videos.json?client_id=53e6cc67237fc59a"
               "&package=com.huawei.hwvplayer.youku&ext=show&show_id=%s&page=%d&count=20" % (show_id, page))
        d = http_json(url, referer="https://v.youku.com/", timeout=20)
        arr = d.get("videos") or []
        if not arr:
            break
        total = int(d.get("total") or 0)
        variety = str(arr[0].get("category") or "") in ("综艺", "娱乐")
        for v in arr:
            t = str(v.get("title") or "")
            if "彩蛋" in t:
                continue
            if variety:
                if "：" in t and t.split("：")[0].strip() not in ("上", "中", "下"):
                    continue
                if v.get("category") == "娱乐":
                    continue
            eps.append(v)
        if page * 20 >= total:
            break
        page += 1
        time.sleep(0.15)
    return eps


def youku_pick_episode(eps, meta):
    if not eps:
        return None
    if meta.get("is_movie"):
        return eps[0]
    ep = meta.get("episode")
    if ep is None:
        return None
    for v in eps:
        if str(v.get("seq")) == str(ep):
            return v
    for v in eps:
        t = str(v.get("title") or "")
        if re.search(r"第\s*0*%d\s*[集话]" % ep, t) or re.search(r"(?:^|\D)0*%d$" % ep, t):
            return v
    if 1 <= ep <= len(eps):
        return eps[ep - 1]
    return None


def youku_segment(vid, mat, cna, token, cookie):
    msg = {"pid": 0, "ctype": 10004, "sver": "3.1.0", "cver": "v1.0", "ctime": int(time.time() * 1000),
           "guid": cna, "vid": vid, "mat": mat, "mcount": 1, "type": 1}
    ordered = {k: msg[k] for k in sorted(msg)}
    msg_enc = base64.b64encode(json.dumps(ordered, separators=(",", ":"), ensure_ascii=False).encode("utf-8")).decode()
    msg["msg"] = msg_enc
    msg["sign"] = hashlib.md5((msg_enc + YOUKU_MSIGN_SALT).encode()).hexdigest()
    data = json.dumps(msg, separators=(",", ":"), ensure_ascii=False)
    t = str(int(time.time() * 1000))
    sig = hashlib.md5(("%s&%s&%s&%s" % (token, t, YOUKU_APPKEY, data)).encode()).hexdigest()
    qs = urllib.parse.urlencode({
        "jsv": "2.7.0", "appKey": YOUKU_APPKEY, "t": t, "sign": sig, "api": "mopen.youku.danmu.list",
        "v": "1.0", "type": "originaljson", "dataType": "jsonp", "timeout": "20000", "jsonpIncPrefix": "utility"})
    url = "https://acs.youku.com/h5/mopen.youku.danmu.list/1.0/?" + qs
    raw = http_bytes(url, referer="https://v.youku.com/",
                     headers=["Cookie: " + cookie, "Content-Type: application/x-www-form-urlencoded"],
                     timeout=20, data="data=" + urllib.parse.quote(data))
    try:
        j = json.loads(raw.decode("utf-8", "replace"))
    except Exception:
        return [], "parse"
    ret = " ".join(str(x) for x in (j.get("ret") or []))
    inner = (j.get("data") or {}).get("result") if isinstance(j.get("data"), dict) else None
    if inner:
        try:
            cj = json.loads(inner) if isinstance(inner, str) else inner
            return ((cj.get("data") or {}).get("result") or []), ""
        except Exception:
            return [], "parse"
    if "TOKEN" in ret.upper() or "令牌" in ret:
        return [], "token"
    return [], ret or "empty"


def youku_danmu(vid, delay=0.05):
    cna, token, cookie = youku_tokens()
    basic = http_json("https://openapi.youku.com/v2/videos/show_basic.json?client_id=53e6cc67237fc59a"
                      "&package=com.huawei.hwvplayer.youku&video_id=%s" % vid,
                      referer="https://v.youku.com/", timeout=20)
    try:
        dur = float(basic.get("duration") or 0)
    except (TypeError, ValueError):
        dur = 0.0
    total = min(600, int(dur // 60) + 1)

    def fetch_mat(mat):
        try:
            return youku_segment(vid, mat, cna, token, cookie)
        except Exception:
            return [], "err"

    results = _parallel_map(fetch_mat, range(total), 3)
    if any(err == "token" for _, err in results):
        cna, token, cookie = youku_tokens(force=True)
        for i, (items, err) in enumerate(results):
            if err == "token":
                try:
                    results[i] = youku_segment(vid, i, cna, token, cookie)
                except Exception:
                    results[i] = ([], "err")
    comments = []
    for items, err in results:
        for c in _sample_even(items, 200):
            text = str(c.get("content") or "").strip()
            if not text:
                continue
            try:
                t = float(c.get("playat") or 0) / 1000.0
            except (TypeError, ValueError):
                continue
            color = "ffffff"
            prop = c.get("propertis")
            if isinstance(prop, str) and prop:
                try:
                    prop = json.loads(prop)
                except Exception:
                    prop = None
            if isinstance(prop, dict) and prop.get("color") is not None:
                try:
                    rgb = int(prop["color"])
                    color = "%02x%02x%02x" % ((rgb >> 16) & 255, (rgb >> 8) & 255, rgb & 255)
                except (TypeError, ValueError):
                    pass
            comments.append({"time": t, "text": text, "color": color, "mode": 0})
    return comments


def fetch_youku(meta, cfg):
    delay = cfg.get("request_delay", 0.4)
    mk = "youku:" + meta["title"]
    cached = META.get(mk)
    if cached and time.time() - cached.get("ts", 0) < META_TTL:
        vid = (cached.get("eps") or {}).get("movie" if meta["is_movie"] else str(meta["episode"]))
        if vid:
            comments = youku_danmu(vid, delay=min(delay, 0.08))
            if len(comments) >= cfg.get("min_comments", 10):
                log("  优酷命中(缓存): %s 第%s集 (%d 条)" % (meta["title"], meta["episode"], len(comments)))
                return comments, "youku:%s" % vid
        return [], ""
    eps_map, chosen, chosen_title = {}, None, ""
    for sc, sid, title, year, total in youku_candidates(meta):
        if sc < 0.5:
            continue
        eps = youku_episodes(sid)
        if not eps:
            continue
        pick = youku_pick_episode(eps, meta)
        if not pick:
            continue
        ep_map = {}
        for i, e in enumerate(eps, 1):
            ep_map.setdefault(str(e.get("seq") or i), str(e.get("id")))
        if meta["is_movie"]:
            ep_map["movie"] = str(eps[0].get("id"))
        eps_map, chosen, chosen_title = ep_map, pick, title
        break
    if not chosen or not chosen.get("id"):
        META[mk] = {"ts": time.time(), "eps": {}}
        return [], ""
    vid = str(chosen.get("id"))
    META[mk] = {"ts": time.time(), "eps": eps_map}
    comments = youku_danmu(vid, delay=min(delay, 0.08))
    if len(comments) >= cfg.get("min_comments", 10):
        log("  优酷命中: %s / %s (%d 条)" % (chosen_title, chosen.get("title", ""), len(comments)))
        return comments, "youku:%s" % vid
    return [], ""


# ---------------------------------------------------------------- 芒果TV ----

MGTV_SECRET = "xHAa3YZflWLogZUOzl"


def _encode_uri(s):
    return urllib.parse.quote(str(s), safe=";,/?:@&=+$#-_.!~*'()")


def mgtv_search(keyword):
    ts = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
    params = [("allowedRC", "1"), ("src", "mgtv"), ("did", str(uuid.uuid4())), ("timestamp", ts),
              ("signVersion", "1"), ("signNonce", uuid.uuid4().hex), ("q", keyword), ("pn", "1"),
              ("pc", "30"), ("uid", ""), ("corr", "0"), ("_support", "10000000")]
    sign_q = "&".join("%s=%s" % (_encode_uri(k), _encode_uri(v)) for k, v in sorted(params, key=lambda kv: kv[0]) if v)
    sig = hashlib.md5((MGTV_SECRET + sign_q + MGTV_SECRET).encode("utf-8")).hexdigest()
    query = "&".join("%s=%s" % (urllib.parse.quote(k, safe="-_.~"), urllib.parse.quote(v, safe="-_.~"))
                     for k, v in params)
    return http_json("https://mobileso.bz.mgtv.com/pc/search/v2?" + query + "&signature=" + sig,
                     referer="https://www.mgtv.com/", timeout=20)


def mgtv_candidates(meta):
    d = mgtv_search(meta["title"])
    out, seen = [], set()
    for c in ((d.get("data") or {}).get("contents") or []):
        kind = c.get("type")
        items = []
        data = c.get("data") or {}
        if kind in ("serial", "movie"):
            if data:
                items.append(data)
        elif kind == "program":
            for y in (data.get("yearList") or []):
                items.append(y)
        for it in items:
            title = _strip_html(it.get("title") or it.get("hitTitle") or "").strip()
            if not title:
                continue
            sources = it.get("sourceList") or []
            url = ""
            for src in sources:
                if src.get("source") == "imgo" and src.get("url"):
                    url = src["url"]
                    break
            if not url:
                for src in sources:
                    if src.get("url"):
                        url = src["url"]
                        break
            m = re.search(r"/(?:b|h)/(\d+)", str(url))
            cid = m.group(1) if m else str(it.get("id") or "")
            if not cid or cid in seen:
                continue
            type_name = ""
            for desc in (it.get("desc") or []):
                if desc.get("label") == "类型":
                    type_name = str(desc.get("text") or "")
                    break
            if meta.get("is_movie") and "电影" not in type_name:
                continue
            if not meta.get("is_movie") and type_name == "电影":
                continue
            year = None
            raw_year = it.get("year")
            if raw_year and str(raw_year).isdigit():
                year = int(raw_year)
            else:
                for src in sources:
                    ym = re.search(r"year=(\d{4})", str(src.get("moreUrl") or ""))
                    if ym:
                        year = int(ym.group(1))
                        break
            sc = similarity(meta["title"], title)
            if meta.get("year") and year and int(meta["year"]) == year:
                sc += 0.08
            seen.add(cid)
            out.append((sc, cid, title, year))
    out.sort(key=lambda x: -x[0])
    return out[:6]


def _mgtv_ep_num(x):
    for key in ("t2", "t1"):
        m = re.search(r"第\s*(\d+)\s*集", str(x.get(key) or ""))
        if m:
            return int(m.group(1))
    return 0


def mgtv_episodes(cid):
    base = "https://pcweb.api.mgtv.com/variety/showlist?allowedRC=1&collection_id=%s&page=1&_support=10000000" % cid
    d = http_json(base + "&month=", referer="https://www.mgtv.com/", timeout=20)
    data = d.get("data") or {}
    items = list(data.get("list") or [])
    months = []
    for tab in (data.get("tab_m") or data.get("tabs") or []):
        m = tab.get("m") or tab.get("month")
        if m and m not in months:
            months.append(m)
    for m in months:
        d2 = http_json(base + "&month=" + str(m), referer="https://www.mgtv.com/", timeout=20)
        items.extend((d2.get("data") or {}).get("list") or [])
        time.sleep(0.12)
    seen, eps = set(), []
    for it in items:
        vid = str(it.get("video_id") or "")
        if not vid or vid in seen:
            continue
        src = str(it.get("sourceClipId") or it.get("src_clip_id") or cid)
        if src != str(cid):
            continue
        seen.add(vid)
        eps.append(it)
    if any(_mgtv_ep_num(x) for x in eps):
        eps.sort(key=lambda x: (_mgtv_ep_num(x) or 99999, int(x.get("video_id") or 0)))
    else:
        eps.sort(key=lambda x: int(x.get("video_id") or 0))
    return eps


def _mgtv_total_minutes(s):
    s = str(s or "").strip()
    parts = s.split(":")
    try:
        nums = [float(x) for x in parts]
    except ValueError:
        return 60
    if len(nums) == 2:
        sec = nums[0] * 60 + nums[1]
    elif len(nums) == 3:
        sec = nums[0] * 3600 + nums[1] * 60 + nums[2]
    else:
        return 60
    return int(sec // 60) + (1 if sec % 60 else 0)


def _mgtv_parse_comments(items):
    out = []
    for c in _sample_even(items, 200):
        text = str(c.get("content") or "").strip()
        if not text:
            continue
        try:
            t = float(c.get("time") or 0) / 1000.0
        except (TypeError, ValueError):
            continue
        color = "ffffff"
        v2 = c.get("v2_color")
        cl = v2.get("color_left") if isinstance(v2, dict) else None
        if isinstance(cl, dict):
            try:
                r, g, b = int(cl.get("r", 255)), int(cl.get("g", 255)), int(cl.get("b", 255))
                if min(r, g, b) >= 0:
                    color = "%02x%02x%02x" % (min(255, r), min(255, g), min(255, b))
            except (TypeError, ValueError):
                pass
        out.append({"time": t, "text": text, "color": color, "mode": 0})
    return out


def mgtv_danmu(cid, vid, delay=0.05):
    ctl = http_json("https://galaxy.bz.mgtv.com/getctlbarrage?version=8.1.39&abroad=0&uuid=&os=10.15.7"
                    "&platform=0&mac=&vid=%s&pid=&cid=%s&ticket=" % (vid, cid),
                    referer="https://www.mgtv.com/", timeout=20)
    data = ctl.get("data") or {}
    version = str(data.get("cdn_version") or "")
    hosts = [h.strip() for h in str(data.get("cdn_list") or "").split(",") if h.strip() and "-ws" not in h]
    host = hosts[0] if hosts else "bullet-ali.hitv.com"
    comments = []
    if version:
        info = http_json("https://pcweb.api.mgtv.com/video/info?allowedRC=1&cid=%s&vid=%s&change=3"
                         "&datatype=1&type=1&_support=10000000" % (cid, vid),
                         referer="https://www.mgtv.com/", timeout=20)
        total_min = _mgtv_total_minutes(((info.get("data") or {}).get("info") or {}).get("time") or "")

        def fetch_seg(i):
            d = http_json("https://%s/%s/%d.json" % (host, version, i), referer="https://www.mgtv.com/", timeout=20)
            return (d.get("data") or {}).get("items")

        for items in _parallel_map(fetch_seg, range(max(1, min(total_min, 300))), 4):
            if items:
                comments.extend(_mgtv_parse_comments(items))
        return comments
    # 回退：opbarrage 分段接口
    tm = 0
    for _ in range(150):
        d = http_json("https://galaxy.bz.mgtv.com/cdn/opbarrage?vid=%s&pid=&cid=%s&ticket=&time=%d&allowedRC=1"
                      % (vid, cid, tm), referer="https://www.mgtv.com/", timeout=20)
        dd = d.get("data") or {}
        items = dd.get("items")
        if not items:
            break
        comments.extend(_mgtv_parse_comments(items))
        tm = int(dd.get("next") or 0)
        if tm <= 0:
            break
        if delay:
            time.sleep(delay)
    return comments


def fetch_mgtv(meta, cfg):
    delay = cfg.get("request_delay", 0.4)
    mk = "mgtv:" + meta["title"]
    cached = META.get(mk)
    if cached and time.time() - cached.get("ts", 0) < META_TTL:
        entry = (cached.get("eps") or {}).get("movie" if meta["is_movie"] else str(meta["episode"]))
        if entry and "," in entry:
            cid, vid = entry.split(",", 1)
            comments = mgtv_danmu(cid, vid, delay=min(delay, 0.08))
            if len(comments) >= cfg.get("min_comments", 10):
                log("  芒果TV命中(缓存): %s 第%s集 (%d 条)" % (meta["title"], meta["episode"], len(comments)))
                return comments, "mgtv:%s:%s" % (cid, vid)
        return [], ""
    eps_map, chosen_cid, chosen_vid, chosen_title = {}, "", "", ""
    for sc, cid, title, year in mgtv_candidates(meta):
        if sc < 0.5:
            continue
        eps = mgtv_episodes(cid)
        if not eps:
            continue
        ep_map, pick = {}, None
        for i, e in enumerate(eps, 1):
            num = _mgtv_ep_num(e) or i
            ep_map.setdefault(str(num), "%s,%s" % (cid, e.get("video_id")))
        if meta["is_movie"]:
            pick = eps[0]
            ep_map["movie"] = "%s,%s" % (cid, pick.get("video_id"))
        else:
            ep = meta["episode"]
            if ep is not None:
                for e in eps:
                    if (_mgtv_ep_num(e) or 0) == ep:
                        pick = e
                        break
                if pick is None and 1 <= ep <= len(eps):
                    pick = eps[ep - 1]
        if not pick:
            continue
        eps_map, chosen_cid = ep_map, cid
        chosen_vid, chosen_title = str(pick.get("video_id")), title
        break
    if not chosen_vid:
        META[mk] = {"ts": time.time(), "eps": {}}
        return [], ""
    META[mk] = {"ts": time.time(), "eps": eps_map}
    comments = mgtv_danmu(chosen_cid, chosen_vid, delay=min(delay, 0.08))
    if len(comments) >= cfg.get("min_comments", 10):
        log("  芒果TV命中: %s / %s (%d 条)" % (chosen_title, meta["episode"], len(comments)))
        return comments, "mgtv:%s:%s" % (chosen_cid, chosen_vid)
    return [], ""


# ------------------------------------------------------------ 弹弹play ----

def dandan_headers(path, dcfg):
    app_id, app_secret = dcfg.get("app_id", ""), dcfg.get("app_secret", "")
    ts = str(int(time.time()))
    sig = base64.b64encode(hashlib.sha256((app_id + ts + path + app_secret).encode()).digest()).decode()
    return ["X-AppId: " + app_id, "X-Timestamp: " + ts, "X-Signature: " + sig]


def video_file_hash(path):
    """计算视频前 16MB 数据的 MD5（弹弹play fileHash 规范），按 (path,mtime,size) 缓存避免重复读盘"""
    try:
        st = os.stat(path)
    except OSError:
        return ""
    ck = (os.path.abspath(path), st.st_mtime, st.st_size)
    with HASH_LOCK:
        if ck in HASH_CACHE:
            HASH_CACHE.move_to_end(ck)
            return HASH_CACHE[ck]
        while len(HASH_CACHE) >= HASH_CACHE_MAX:
            HASH_CACHE.popitem(last=False)
    if st.st_size <= 0:
        return ""
    h = hashlib.md5()
    try:
        with open(path, "rb") as f:
            left = 16 * 1024 * 1024
            while left > 0:
                chunk = f.read(min(left, 1024 * 1024))
                if not chunk:
                    break
                h.update(chunk)
                left -= len(chunk)
    except OSError as e:
        log("  计算文件哈希失败 %s: %s" % (os.path.basename(path), e))
        return ""
    digest = h.hexdigest()
    with HASH_LOCK:
        HASH_CACHE[ck] = digest
    return digest


def dandan_match_episode(path, cfg):
    """用视频文件哈希调用弹弹play /api/v2/match 精确识别弹幕库，返回 (episodeId, animeTitle, episodeTitle)"""
    dcfg = cfg.get("dandanplay") or {}
    if not dcfg.get("enabled") or not dcfg.get("app_id") or not dcfg.get("app_secret"):
        return None
    fh = video_file_hash(path)
    if not fh:
        return None
    path_api = "/api/v2/match"
    obj = {"fileName": os.path.basename(path), "fileHash": fh, "matchMode": "hashAndFileName"}
    try:
        d = http_post_json("https://api.dandanplay.net" + path_api, obj,
                           headers=dandan_headers(path_api, dcfg), timeout=20)
    except Exception as e:
        log("  哈希匹配请求异常: %s" % e)
        return None
    matches = d.get("matches") or []
    if not d.get("isMatched") or not matches:
        return None
    m = matches[0]
    ep_id = m.get("episodeId")
    if not ep_id:
        return None
    return ep_id, str(m.get("animeTitle") or ""), str(m.get("episodeTitle") or "")


def fetch_dandanplay_episode(ep_id, cfg):
    """按已知 episodeId 直接拉取弹弹play 弹幕（哈希精确匹配命中后使用）"""
    dcfg = cfg.get("dandanplay") or {}
    if not dcfg.get("enabled") or not dcfg.get("app_id") or not ep_id:
        return [], ""
    cpath = "/api/v2/comment/%s" % ep_id
    d2 = http_json("https://api.dandanplay.net%s?withRelated=true&chConvert=0" % cpath,
                   headers=dandan_headers(cpath, dcfg))
    comments = []
    for c in (d2.get("comments") or []):
        p = str(c.get("p", "")).split(",")
        if not p:
            continue
        try:
            tm = float(p[0])
            mode = int(c.get("mode", 1))
        except ValueError:
            continue
        rgb = int(c.get("color", 16777215))
        color_hex = "%02x%02x%02x" % ((rgb >> 16) & 255, (rgb >> 8) & 255, rgb & 255)
        bmode = 2 if mode == 4 else (1 if mode == 5 else 0)  # 4 底部 / 5 顶部 / 其余滚动
        comments.append({"time": tm, "text": c.get("text", ""), "color": color_hex, "mode": bmode})
    if len(comments) >= cfg.get("min_comments", 10):
        log("  弹弹play命中: %s (%d 条)" % (ep_id, len(comments)))
        return comments, "dandanplay:%s" % ep_id
    return [], ""


def fetch_dandanplay(meta, cfg):
    dcfg = cfg.get("dandanplay") or {}
    if not dcfg.get("enabled") or not dcfg.get("app_id"):
        return [], ""
    delay = cfg.get("request_delay", 0.4)
    path = "/api/v2/search/episodes"
    q = urllib.parse.urlencode({"anime": meta["title"], "episode": meta["episode"] or 1})
    d = http_json("https://api.dandanplay.net" + path + "?" + q, headers=dandan_headers(path, dcfg))
    anime_list = d.get("animes") or []
    best = None
    for a in anime_list:
        sc = similarity(meta["title"], a.get("animeTitle", ""))
        for e in (a.get("episodes") or []):
            if meta["episode"] is not None and str(e.get("episodeNumber")) != str(meta["episode"]):
                continue
            if best is None or sc > best[0]:
                best = (sc, e.get("episodeId"), a.get("animeTitle", ""), e.get("episodeTitle", ""))
        if meta["is_movie"] and anime_list:
            e = (anime_list[0].get("episodes") or [{}])[0]
            best = (sc, e.get("episodeId"), a.get("animeTitle", ""), e.get("episodeTitle", ""))
            break
    if not best or not best[1]:
        return [], ""
    comments, src = fetch_dandanplay_episode(best[1], cfg)
    if comments:
        log("  弹弹play标题命中: %s / %s (%d 条)" % (best[2], best[3], len(comments)))
        return comments, src
    if delay:
        time.sleep(delay)
    return [], ""


FETCHERS = {"iqiyi": fetch_iqiyi, "tencent": fetch_tencent, "youku": fetch_youku,
            "mgtv": fetch_mgtv, "bilibili": fetch_bilibili, "dandanplay": fetch_dandanplay}
DEFAULT_SOURCES = ["iqiyi", "tencent", "youku", "mgtv", "bilibili", "dandanplay"]


# ----------------------------------------------------------- ASS 生成 ----

def ass_time(sec):
    sec = max(0.0, float(sec))
    h = int(sec // 3600)
    m = int((sec % 3600) // 60)
    s = sec % 60
    return "%d:%02d:%05.2f" % (h, m, s)


def ass_color(rgb):
    if isinstance(rgb, int):
        r, g, b = (rgb >> 16) & 255, (rgb >> 8) & 255, rgb & 255
    else:
        s = str(rgb).lstrip("#")
        if len(s) != 6:
            return "&H00FFFFFF"
        r, g, b = int(s[0:2], 16), int(s[2:4], 16), int(s[4:6], 16)
    return "&H00%02X%02X%02X" % (b, g, r)


def escape_ass(text):
    text = re.sub(r"[\r\n]+", " ", str(text))
    text = text.replace("\\", "\\\\").replace("{", "｛").replace("}", "｝")
    return text


def ass_alpha(a):
    opacity = max(0.1, min(1.0, float(a.get("opacity", 0.88))))
    return "%02X" % int(round((1 - opacity) * 255))


AREA_RATIOS = {"full": 1.0, "half": 0.5, "third": 1.0 / 3.0}
AREA_NAMES = {"full": "全屏", "half": "半屏", "third": "三分之一屏"}


def normalize_area(v):
    """把显示区域参数归一化为 full / half / third"""
    s = str(v or "full").strip().lower()
    if s in ("half", "1/2", "0.5", "50", "半屏"):
        return "half"
    if s in ("third", "1/3", "0.33", "0.333", "33", "三分之一", "三分之一屏", "1/3屏"):
        return "third"
    return "full"


def _lane_count(max_lines, res_y, area, size, margin=28):
    ratio = AREA_RATIOS.get(normalize_area(area), 1.0)
    line_h = max(18.0, float(size) * 1.35)
    region_h = res_y * ratio
    span = max(0.0, region_h - 8.0 - line_h - margin)
    fit = max(1, int(span // line_h) + 1)
    return max(1, min(48, int(max_lines), fit))


def ass_layout(res_y, area, size, top_lines=3, bottom_lines=3, margin=28):
    """按显示区域(全屏/半屏/1/3屏)与字号划分互不重叠的行：
    top = 顶部固定弹幕专用行（最上方），scroll = 滚动弹幕行（中间，占多数），
    bottom = 底部固定弹幕专用行（最下方，由下往上堆叠）。
    返回 dict(line_h, region_h, fit, scroll, top, bottom)。"""
    ratio = AREA_RATIOS.get(normalize_area(area), 1.0)
    line_h = max(18.0, float(size) * 1.35)
    region_h = res_y * ratio
    top = float(margin)
    span = max(0.0, region_h - 8.0 - line_h - top)
    fit = max(1, int(span // line_h) + 1)
    step = span / (fit - 1) if fit > 1 else 0.0
    ys = [int(round(top + i * step)) for i in range(fit)]
    # 小区域（全屏以下）优先把行留给滚动弹幕；只有行数富余时才给顶/底部固定弹幕留专用行
    side = max(0, (fit - 2) // 4)
    nt = min(max(0, int(top_lines)), side)
    nb = min(max(0, int(bottom_lines)), side)
    return {
        "line_h": line_h, "region_h": region_h, "fit": fit,
        "top": ys[:nt],
        "scroll": ys[nt:fit - nb],
        "bottom": list(reversed(ys[fit - nb:])) if nb else [],
    }


def text_width(text, size):
    """估算弹幕实际像素宽度（中文全角按 1em、英文数字约 0.56em），用于防重叠排轨与滚动时长"""
    w = 0.0
    for ch in str(text):
        o = ord(ch)
        if o < 128:
            if ch == " " or ch in "ilI.,:;'|!`":
                w += 0.30
            elif ch in "mwMW@":
                w += 0.85
            else:
                w += 0.56
        elif 0xFF61 <= o <= 0xFF9F:
            w += 0.5
        else:
            w += 1.0
    return max(40.0, w * size * 1.02 + 24.0)


def scroll_duration(width, speed, res_x):
    """滚动穿越时长由速度决定：距离 / 速度"""
    return max(1.0, min((res_x + width) / max(20.0, speed), 180.0))


def build_ass(comments, cfg):
    a = cfg.get("ass") or {}
    font = a.get("font", "Microsoft YaHei")
    size = max(16, int(a.get("font_size", 46)))
    dur = max(1.0, float(a.get("duration", 8.0)))
    speed = max(20.0, float(a.get("speed", 220.0)))
    top_lines = max(0, int(a.get("top_lines", 3)))
    bottom_lines = max(0, int(a.get("bottom_lines", 3)))
    res_x, res_y = 1920, 1080
    alpha_hex = ass_alpha(a)
    block = set(a.get("block_words") or [])
    max_comments = int(a.get("max_comments", 20000))
    area = normalize_area(a.get("area", "full"))
    lay = ass_layout(res_y, area, size, top_lines, bottom_lines)
    scroll_ys, top_ys, bottom_ys = lay["scroll"], lay["top"], lay["bottom"]
    lane_free = [0.0] * len(scroll_ys)
    top_free = [0.0] * len(top_ys)
    bottom_free = [0.0] * len(bottom_ys)
    gap_px = max(24.0, size * 0.6)

    comments = sorted(comments, key=lambda c: c["time"])
    if len(comments) > max_comments:
        step = len(comments) / float(max_comments)
        comments = [comments[int(i * step)] for i in range(max_comments)]
    seen = set()
    lines = [
        "[Script Info]",
        "Title: fnos-danmu",
        "ScriptType: v4.00+",
        "PlayResX: %d" % res_x,
        "PlayResY: %d" % res_y,
        "ScaledBorderAndShadow: yes",
        "WrapStyle: 2",
        "",
        "[V4+ Styles]",
        "Format: Name, Fontname, Fontsize, PrimaryColour, SecondaryColour, OutlineColour, BackColour, Bold, Italic, Underline, StrikeOut, ScaleX, ScaleY, Spacing, Angle, BorderStyle, Outline, Shadow, Alignment, MarginL, MarginR, MarginV, Encoding",
        "Style: Scroll,%s,%d,&H%sFFFFFF,&H00FFFFFF,&H%s000000,&H80000000,0,0,0,0,100,100,0,0,1,1.5,0,7,10,10,0,1" % (font, size, alpha_hex, alpha_hex),
        "Style: Top,%s,%d,&H%sFFFFFF,&H00FFFFFF,&H%s000000,&H80000000,0,0,0,0,100,100,0,0,1,1.5,0,8,10,10,0,1" % (font, size, alpha_hex, alpha_hex),
        "Style: Bottom,%s,%d,&H%sFFFFFF,&H00FFFFFF,&H%s000000,&H80000000,0,0,0,0,100,100,0,0,1,1.5,0,8,10,10,0,1" % (font, size, alpha_hex, alpha_hex),
        "",
        "[Events]",
        "Format: Layer, Start, End, Style, Name, MarginL, MarginR, MarginV, Effect, Text",
    ]
    count = 0
    for c in comments:
        text = escape_ass(c.get("text", "")).strip()
        if not text or len(text) > 120:
            continue
        if any(w in text for w in block):
            continue
        key = (round(c["time"], 1), text)
        if key in seen:
            continue
        seen.add(key)
        t0 = float(c["time"])
        color = ass_color(c.get("color", "ffffff"))
        mode = int(c.get("mode", 0) or 0)
        placed = False
        if mode in (1, 2):
            # 顶部 / 底部固定弹幕占用专用行，同一行前一条结束后才放下一条
            lanes = top_ys if mode == 1 else bottom_ys
            frees = top_free if mode == 1 else bottom_free
            best = next((i for i, ft in enumerate(frees) if ft <= t0), None) if lanes else None
            if best is not None:
                y = lanes[best]
                frees[best] = t0 + dur + 0.05
                effect = "{\\an8\\pos(%d,%d)\\c%s}" % (res_x // 2, y, color)
                style = "Top" if mode == 1 else "Bottom"
                t1 = t0 + dur
                placed = True
        if not placed:
            # 滚动弹幕：按实际文字宽度排轨，同轨前一条完全进入画面后再排下一条；
            # 所有轨道都忙时跳过该条，保证任何时刻都不重叠（固定弹幕无空位时也回退到这里）
            best = next((i for i, ft in enumerate(lane_free) if ft <= t0), None)
            if best is None:
                continue
            width = text_width(text, size)
            td = scroll_duration(width, speed, res_x)
            y = scroll_ys[best]
            lane_free[best] = t0 + (width + gap_px) / speed
            effect = "{\\an7\\move(%d,%d,%d,%d)\\c%s}" % (res_x, y, -int(width), y, color)
            style = "Scroll"
            t1 = t0 + td
        lines.append("Dialogue: 0,%s,%s,%s,,0,0,0,,%s%s" % (ass_time(t0), ass_time(t1), style, effect, text))
        count += 1
        if count >= max_comments:
            break
    return "\n".join(lines) + "\n", count


# --------------------------------------------------- 已有 ASS 重排（行数/速度） ----

ASS_TIME_RE = re.compile(r"^(\d+):(\d{2}):(\d{2})\.(\d{1,3})$")
MOVE_RE = re.compile(r"\\move\(\s*([-\d.]+)\s*,\s*([-\d.]+)\s*,\s*([-\d.]+)\s*,\s*([-\d.]+)\s*(?:,\s*([-\d.]+)\s*,\s*([-\d.]+))?\s*\)")
POS_RE = re.compile(r"\\pos\(\s*([-\d.]+)\s*,\s*([-\d.]+)\s*\)")


def ass_time_to_sec(s):
    m = ASS_TIME_RE.match(str(s).strip())
    if not m:
        return 0.0
    h, mi, sec, frac = m.groups()
    return int(h) * 3600 + int(mi) * 60 + int(sec) + float("0." + frac)


def ass_format_cols(header_line):
    return [x.strip().lower() for x in header_line.split(":", 1)[1].split(",")]


def parse_ass_tags(text):
    """把 ASS 文本拆成 (标签串, 纯文本)，并分离 move/pos 标签以重排"""
    m = re.search(r"\{([^{}]*)\}", text)
    if not m:
        return "", text, "", ""
    tags = m.group(1)
    prefix = text[:m.start()]
    suffix = text[m.end():]
    mv = MOVE_RE.search(tags)
    ps = POS_RE.search(tags)
    pos_anchor = re.search(r"\\an(\d)", tags)
    rest = MOVE_RE.sub("", POS_RE.sub("", tags))
    rest = re.sub(r"\\(?:move|pos)\b[^\\]*", "", rest)
    rest = re.sub(r"\\an\d", "", rest)
    return prefix, suffix, rest, (mv, ps, pos_anchor.group(1) if pos_anchor else "")


def restyle_ass_file(path, cfg):
    """按当前「显示区域 / 速度 / 字号 / 透明度」重排已生成的 ASS 弹幕文件（不重新下载）：
    按真实文字宽度重新排轨，轨道已满的弹幕直接丢弃，保证画面不重叠"""
    a = cfg.get("ass") or {}
    size = max(16, int(a.get("font_size", 46)))
    dur = max(1.0, float(a.get("duration", 8.0)))
    speed = max(20.0, float(a.get("speed", 220.0)))
    top_lines = max(0, int(a.get("top_lines", 3)))
    bottom_lines = max(0, int(a.get("bottom_lines", 3)))
    area = normalize_area(a.get("area", "full"))
    alpha_hex = ass_alpha(a)
    with open(path, encoding="utf-8-sig", errors="replace") as f:
        raw = f.read()
    lines = raw.replace("\r\n", "\n").split("\n")
    res_x, res_y = 1920, 1080
    s_fmt_idx, e_fmt_idx, t_fmt_idx, st_fmt_idx = None, None, None, None
    section = ""
    lay = ass_layout(res_y, area, size, top_lines, bottom_lines)
    scroll_ys, top_ys, bottom_ys = lay["scroll"], lay["top"], lay["bottom"]
    lane_free = [0.0] * len(scroll_ys)
    top_free = [0.0] * len(top_ys)
    bottom_free = [0.0] * len(bottom_ys)
    gap_px = max(24.0, size * 0.6)
    out = []
    changed = 0

    for line in lines:
        s = line.strip()
        if s.startswith("[") and s.endswith("]"):
            section = s
            out.append(line)
            continue
        if section == "[Script Info]" and s.lower().startswith("playresx:"):
            try:
                res_x = max(320, int(s.split(":", 1)[1].strip()))
            except ValueError:
                pass
            out.append(line)
            continue
        if section == "[Script Info]" and s.lower().startswith("playresy:"):
            try:
                res_y = max(240, int(s.split(":", 1)[1].strip()))
            except ValueError:
                pass
            lay = ass_layout(res_y, area, size, top_lines, bottom_lines)
            scroll_ys, top_ys, bottom_ys = lay["scroll"], lay["top"], lay["bottom"]
            lane_free = [0.0] * len(scroll_ys)
            top_free = [0.0] * len(top_ys)
            bottom_free = [0.0] * len(bottom_ys)
            out.append(line)
            continue
        if section == "[V4+ Styles]":
            if s.lower().startswith("format:"):
                out.append(line)
                continue
            if s.lower().startswith("style:"):
                cols = [x.strip() for x in s.split(":", 1)[1].split(",")]
                hdr = ass_format_cols(next((l for l in lines if l.strip().lower().startswith("format:")), ""))
                if "fontsize" in hdr:
                    i = hdr.index("fontsize")
                    if i < len(cols):
                        cols[i] = str(size)
                for key in ("primarycolour", "outlinecolour"):
                    if key in hdr:
                        i = hdr.index(key)
                        if i < len(cols) and re.match(r"^&H[0-9A-Fa-f]{8}$", cols[i]):
                            cols[i] = "&H" + alpha_hex + cols[i][4:]
                # 滚动样式改为左上对齐，固定弹幕改顶部对齐，配合显式 \an 标签
                if cols and "alignment" in hdr:
                    nm = cols[0].strip().lower()
                    if nm in ("scroll", "top", "bottom"):
                        ai = hdr.index("alignment")
                        if ai < len(cols):
                            cols[ai] = "7" if nm == "scroll" else "8"
                out.append("Style: " + ",".join(cols))
                continue
            out.append(line)
            continue
        if section == "[Events]" and s.lower().startswith("format:"):
            fmt = ass_format_cols(s)
            s_fmt_idx = fmt.index("start") if "start" in fmt else 1
            e_fmt_idx = fmt.index("end") if "end" in fmt else 2
            t_fmt_idx = fmt.index("text") if "text" in fmt else 9
            st_fmt_idx = fmt.index("style") if "style" in fmt else 3
            out.append(line)
            continue
        if section == "[Events]" and s.lower().startswith("dialogue:") and s_fmt_idx is not None:
            # 前 9 个字段用逗号分隔，第 10 个字段 Text 可含逗号（\move 参数、正文）
            cols = s.split(":", 1)[1].split(",", 9)
            if max(s_fmt_idx, e_fmt_idx, t_fmt_idx) >= len(cols):
                out.append(line)
                continue
            t0 = ass_time_to_sec(cols[s_fmt_idx])
            text = cols[t_fmt_idx]
            prefix, suffix, rest, (mv, ps, anchor) = parse_ass_tags(text)
            style_name = cols[st_fmt_idx].strip() if st_fmt_idx is not None and st_fmt_idx < len(cols) else ""
            color = ""
            cm = re.search(r"\\(?:1?c)&H[0-9A-Fa-f]+", rest)
            if cm:
                color = "\\c&H" + cm.group(0).split("&H", 1)[1]
                rest = rest.replace(cm.group(0), "")
            tail = ("\\" + rest.lstrip("\\")) if rest else ""
            plain = prefix + suffix

            if mv is not None:
                width = text_width(plain, size)
                best = next((i for i, ft in enumerate(lane_free) if ft <= t0), None)
                if best is None:
                    # 该时刻所有滚动轨道均被占用，丢弃此条以避免重叠
                    changed += 1
                    continue
                td = scroll_duration(width, speed, res_x)
                y = scroll_ys[best]
                lane_free[best] = t0 + (width + gap_px) / speed
                tags = "\\an7\\move(%d,%d,%d,%d)" % (res_x, y, -int(width), y) + color + tail
                cols[0] = cols[0].strip()
                cols[e_fmt_idx] = ass_time(t0 + td)
                cols[t_fmt_idx] = prefix + "{" + tags + "}" + suffix
                out.append("Dialogue: " + ",".join(cols))
                changed += 1
                continue

            if ps is not None and style_name in ("Top", "Bottom") and anchor in ("2", "8"):
                lanes = top_ys if style_name == "Top" else bottom_ys
                frees = top_free if style_name == "Top" else bottom_free
                best = next((i for i, ft in enumerate(frees) if ft <= t0), None) if lanes else None
                if best is not None:
                    y = lanes[best]
                    frees[best] = t0 + dur + 0.05
                    tags = "\\an8\\pos(%d,%d)" % (res_x // 2, y) + color + tail
                    cols[t_fmt_idx] = prefix + "{" + tags + "}" + suffix
                    out.append("Dialogue: " + ",".join(cols))
                    changed += 1
                    continue
                # 固定行已满：回退为滚动弹幕；滚动也没空位则丢弃
                best = next((i for i, ft in enumerate(lane_free) if ft <= t0), None)
                if best is None:
                    changed += 1
                    continue
                width = text_width(plain, size)
                td = scroll_duration(width, speed, res_x)
                y = scroll_ys[best]
                lane_free[best] = t0 + (width + gap_px) / speed
                tags = "\\an7\\move(%d,%d,%d,%d)" % (res_x, y, -int(width), y) + color + tail
                if st_fmt_idx is not None and st_fmt_idx < len(cols):
                    cols[st_fmt_idx] = "Scroll"
                cols[e_fmt_idx] = ass_time(t0 + td)
                cols[t_fmt_idx] = prefix + "{" + tags + "}" + suffix
                out.append("Dialogue: " + ",".join(cols))
                changed += 1
                continue

            out.append(line)
            continue
        out.append(line)

    with open(path, "w", encoding="utf-8-sig") as f:
        f.write("\n".join(out) + "\n")
    try:
        os.chmod(path, 0o644)
    except Exception:
        pass
    return changed


def restyle_libraries(cfg, libs=None):
    """重排所选影视库下所有已生成的 *_danmu].ass"""
    _, dirs = resolve_libs(cfg, libs)
    files = []
    for d in dirs:
        if not os.path.isdir(d):
            continue
        for root, _, names in os.walk(d):
            for fn in names:
                if fn.endswith("_danmu].ass"):
                    files.append(os.path.join(root, fn))
    log("开始重排弹幕样式: %d 个 ASS 文件（显示区域=%s, 速度=%s px/s）" % (
        len(files), AREA_NAMES.get(normalize_area((cfg.get("ass") or {}).get("area")), "全屏"),
        (cfg.get("ass") or {}).get("speed")))
    total, done = 0, 0
    for p in sorted(files):
        try:
            n = restyle_ass_file(p, cfg)
            total += n
            done += 1
        except Exception as e:
            log("  重排失败 %s: %s" % (os.path.basename(p), e))
    log("重排完成: %d 个文件, %d 条弹幕" % (done, total))
    return {"files": done, "comments": total}


# ------------------------------------------------------------- 主流程 ----

def resolve_libs(cfg, libs=None):
    """把所选影视库名称解析为 (库名列表, 目录列表)

    libs=None  -> 使用配置 selected_libs（未配置则使用 media_dirs）
    ["all"]    -> 全部影视库
    []         -> 不扫描任何库
    ["电影"]   -> 只扫描指定库（也允许直接传目录路径）
    """
    mapping = cfg.get("libraries") or {}
    if libs is None:
        libs = cfg.get("selected_libs")
        if libs is None:
            return list(mapping.keys()), list(cfg.get("media_dirs") or [])
    if isinstance(libs, str):
        libs = [libs]
    libs = [str(x).strip() for x in libs if str(x).strip()]
    if not libs:
        return [], []
    names, dirs = [], []
    if "all" in [x.lower() for x in libs] or "__all__" in libs:
        names = list(mapping.keys())
        dirs = list(mapping.values()) or list(cfg.get("media_dirs") or [])
    else:
        for x in libs:
            if x in mapping:
                names.append(x)
                dirs.append(mapping[x])
            elif x in mapping.values():
                names.append(x)
                dirs.append(x)
            else:
                for k, v in mapping.items():
                    if x.lower() == k.lower() or os.path.normpath(x) == os.path.normpath(v):
                        names.append(k)
                        dirs.append(v)
                        break
    seen, uniq = set(), []
    for d in dirs:
        nd = os.path.normpath(d)
        if nd not in seen:
            seen.add(nd)
            uniq.append(d)
    return names, uniq


def scan_videos(dirs):
    out = []
    for d in dirs:
        if not os.path.isdir(d):
            continue
        for root, _, files in os.walk(d):
            for fn in files:
                if os.path.splitext(fn)[1].lower() in VIDEO_EXT:
                    out.append(os.path.join(root, fn))
    return sorted(out)


def load_cache(path):
    if os.path.isfile(path):
        try:
            with open(path, encoding="utf-8") as f:
                return json.load(f)
        except Exception:
            pass
    return {}


def save_cache(path, cache):
    os.makedirs(os.path.dirname(os.path.abspath(path)), exist_ok=True)
    tmp = path + ".tmp"
    with CACHE_LOCK:
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(cache, f, ensure_ascii=False, indent=1)
        os.replace(tmp, path)


def find_existing_danmu(path, meta):
    """复用同目录下已存在的弹幕 ASS（含 Emby 弹幕插件此前生成的，命名可能不同）"""
    d = os.path.dirname(path)
    try:
        names = os.listdir(d)
    except Exception:
        return None
    sn, ep = meta.get("season"), meta.get("episode")
    for fn in names:
        if not fn.endswith("_danmu].ass"):
            continue
        m = re.search(r"(?i)S(\d{1,2})\s*E(\d{1,4})", fn)
        if m and int(m.group(1)) == sn and (ep is None or int(m.group(2)) == ep):
            return os.path.join(d, fn)
        if ep:
            m2 = re.search(r"第\s*0*(\d+)\s*[集话]", fn)
            if m2 and int(m2.group(1)) == ep:
                return os.path.join(d, fn)
    return None


def process_video(path, cfg, cache, force=False):
    st = os.stat(path)
    key = os.path.abspath(path)
    ass_path = os.path.splitext(path)[0] + "_danmu].ass"
    meta = parse_media(path, cfg.get("aliases"))
    with CACHE_LOCK:
        old = dict(cache.get(key) or {}) or None
    if not force:
        existing = find_existing_danmu(path, meta)
        if existing and os.path.isfile(existing):
            ass_path = existing
    if not force and os.path.isfile(ass_path) and os.path.getsize(ass_path) > 1000:
        # 复用已存在的弹幕文件（含 Emby 弹幕插件此前生成的），绝不覆盖外挂字幕
        with open(ass_path, encoding="utf-8-sig", errors="ignore") as f:
            cnt = sum(1 for line in f if line.startswith("Dialogue: "))
        prev_src = ""
        if old and old.get("ass") == ass_path and old.get("source") and old.get("source") != "existing":
            prev_src = old.get("source")
        with CACHE_LOCK:
            cache[key] = {"mtime": st.st_mtime, "size": st.st_size, "source": prev_src or "existing",
                          "count": cnt, "ass": ass_path, "ts": time.time(), "title": meta["title"]}
        return "exists", cnt
    if not force and old and old.get("mtime") == st.st_mtime and old.get("size") == st.st_size:
        if old.get("miss") and time.time() - old.get("ts", 0) < 86400:
            return "skip", 0
        if os.path.isfile(ass_path):
            return "skip", old.get("count", 0)
    if not meta["title"]:
        return "no-title", 0
    log("处理: %s -> 片名=%s 季=%s 集=%s 电影=%s" % (
        os.path.basename(path), meta["title"], meta["season"], meta["episode"], meta["is_movie"]))
    comments, src = [], ""
    hash_fn = None
    dcfg = cfg.get("dandanplay") or {}
    if cfg.get("hash_match") and dcfg.get("enabled") and dcfg.get("app_id") and dcfg.get("app_secret"):
        hit = dandan_match_episode(path, cfg)
        if hit:
            ep_id, anime_title, ep_title = hit
            log("  哈希精确匹配命中: %s / %s (episodeId=%s)" % (anime_title, ep_title, ep_id))
            def _by_hash(_meta, _cfg, _ep=ep_id):
                return fetch_dandanplay_episode(_ep, _cfg)
            hash_fn = _by_hash
        else:
            log("  哈希匹配未命中，回退标题匹配: %s" % os.path.basename(path))
    order = list(cfg.get("sources", DEFAULT_SOURCES))
    if hash_fn:
        order = ["dandanplay"] + [n for n in order if n != "dandanplay"]
    for name in order:
        fn = hash_fn if hash_fn and name == "dandanplay" else FETCHERS.get(name)
        if not fn:
            continue
        try:
            comments, src = fn(meta, cfg)
        except Exception as e:
            log("  %s 异常: %s" % (name, e))
            continue
        if len(comments) >= cfg.get("min_comments", 10):
            break
    if not comments:
        log("  未找到弹幕: %s" % meta["title"])
        with CACHE_LOCK:
            cache[key] = {"mtime": st.st_mtime, "size": st.st_size, "miss": True,
                          "ts": time.time(), "title": meta["title"]}
        return "miss", 0
    content, count = build_ass(comments, cfg)
    with open(ass_path, "w", encoding="utf-8-sig") as f:
        f.write(content)
    try:
        os.chmod(ass_path, 0o644)
    except Exception:
        pass
    with CACHE_LOCK:
        cache[key] = {"mtime": st.st_mtime, "size": st.st_size, "source": src,
                      "count": count, "ass": ass_path, "ts": time.time(), "title": meta["title"]}
    log("  已写入 %s (%d 条, 来源 %s)" % (os.path.basename(ass_path), count, src))
    return "ok", count


def sync_meta(cache):
    meta_snap = dict(META)   # dict 浅拷贝在 GIL 下是原子的
    with CACHE_LOCK:
        for k in list(cache.keys()):
            if k.startswith("@"):
                del cache[k]
        for k, v in meta_snap.items():
            cache["@" + k] = v


def run_scan(cfg, cache, limit=None, force=False, recent_days=None, libs=None, explicit_files=None):
    if not SCAN_LOCK.acquire(blocking=False):
        log("已有扫描任务进行中，跳过本次任务")
        return None
    WEB_STATE["running"] = True
    try:
        return _run_scan_locked(cfg, cache, limit=limit, force=force, recent_days=recent_days, libs=libs,
                                explicit_files=explicit_files)
    finally:
        WEB_STATE["running"] = False
        SCAN_LOCK.release()


def lib_name_for(path, cfg):
    np = os.path.normpath(path)
    for name, d in (cfg.get("libraries") or {}).items():
        if np.startswith(os.path.normpath(d) + os.sep):
            return name
    return ""


def restore_done(cache, cfg):
    """启动时从缓存恢复「已完成」列表，重启/更新容器后按剧集分组的记录不丢"""
    rows = []
    with CACHE_LOCK:
        snap = list(cache.items())
    for k, v in snap:
        if k.startswith("@") or not isinstance(v, dict):
            continue
        ts = v.get("ts")
        if not isinstance(ts, (int, float)):
            continue
        if v.get("miss"):
            status, count, src = "miss", 0, ""
            at = float(ts)
        elif v.get("ass") and os.path.isfile(v["ass"]):
            status = "exists" if v.get("source") == "existing" else "ok"
            count, src = int(v.get("count", 0) or 0), v.get("source", "")
            try:
                at = os.path.getmtime(v["ass"])   # 弹幕文件写入时间 = 下载成功时间
            except OSError:
                at = float(ts)
        else:
            continue
        name = os.path.basename(k)
        series, ep_label, _ = split_episode(name)
        rows.append((at, os.path.abspath(k), {
            "name": name, "lib": lib_name_for(k, cfg), "series": series, "ep": ep_label,
            "status": status, "count": count, "source": src,
            "via": v.get("via") or "历史记录",
            "at": at, "ts": fmt_done_time(at),
        }))
    rows.sort(key=lambda x: x[0])
    with TASK_LOCK:
        TASK_DONE.clear()
    for _, path, rec in rows:
        record_done(path, rec)


def process_tracked(path, cfg, cache, force):
    """包装 process_video，同步维护 Web 队列 / 已完成列表（受动态并发闸门限制）"""
    if not acquire_slot(cfg):
        return "skip", 0
    try:
        with TASK_LOCK:
            for t in TASK_QUEUE:
                if t["file"] == path:
                    t["status"] = "running"
                    break
        try:
            status, count = process_video(path, cfg, cache, force)
            with CACHE_LOCK:
                ent = dict(cache.get(os.path.abspath(path)) or {})
            src = ent.get("source", "")
        except Exception as e:
            log("  任务异常 %s: %s" % (os.path.basename(path), e))
            status, count, src, ent = "miss", 0, str(e)[:80], {}
        name = os.path.basename(path)
        series, ep_label, _ = split_episode(name)
        with TASK_LOCK:
            TASK_QUEUE[:] = [t for t in TASK_QUEUE if t["file"] != path]
        if status != "skip":
            via = take_discover_via(path)
            ck = os.path.abspath(path)
            with CACHE_LOCK:
                if isinstance(cache.get(ck), dict):
                    cache[ck]["via"] = via
            # 下载成功时间：优先取 ASS 弹幕文件的写入时间（下载/生成时刻），没有则取本次处理时间
            ass_file = str(ent.get("ass") or "")
            at = 0.0
            if status in ("ok", "exists") and ass_file and os.path.isfile(ass_file):
                try:
                    at = os.path.getmtime(ass_file)
                except OSError:
                    at = 0.0
            if not at:
                try:
                    at = float(ent.get("ts") or time.time())
                except (TypeError, ValueError):
                    at = time.time()
            record_done(os.path.abspath(path), {
                "name": name, "lib": lib_name_for(path, cfg),
                "series": series, "ep": ep_label,
                "status": status, "count": count, "source": src, "via": via,
                "at": at, "ts": fmt_done_time(at),
            }, keep_ok=(status == "exists"))
        return status, count
    finally:
        release_slot()


def _run_scan_locked(cfg, cache, limit=None, force=False, recent_days=None, libs=None, explicit_files=None):
    if explicit_files is None:
        try:
            sync_fnos_libraries(cfg, reason="scan")
        except Exception as e:
            log("同步飞牛影视库异常: %s" % e)
    names, dirs = resolve_libs(cfg, libs)
    if explicit_files is not None:
        # 实时监控模式：只处理本次发现的新增/变更文件，不走全库枚举与飞牛 API
        videos = sorted(set(os.path.abspath(p) for p in explicit_files if os.path.isfile(p)))
        log("实时监控待处理视频 %d 个" % len(videos))
        if not videos:
            return {"ok": 0, "exists": 0, "skip": 0, "miss": 0, "no-title": 0, "comments": 0}
    else:
        log("目标影视库: %s" % (", ".join(names) if names else "无"))
        local_videos = scan_videos(dirs)
        if recent_days:
            cutoff = time.time() - recent_days * 86400
            local_recent = [p for p in local_videos if os.stat(p).st_mtime >= cutoff]
        else:
            local_recent = local_videos
        api_paths, api_err = fnos_discover(cfg, names, recent_days)
        api_ok = api_paths is not None
        mp_paths, mp_err = moviepilot_discover(cfg, names, recent_days)
        mp_ok = mp_paths is not None
        mp_set = set(mp_paths or [])
        if api_ok or mp_ok:
            videos = sorted(set(local_recent) | set(api_paths or []) | mp_set)
            log("检测新增：飞牛 API 入库记录 %d 个 + MoviePilot 整理记录 %s + 本地目录（%s）%d 个，合并去重 %d 个视频" % (
                len(api_paths or []), str(len(mp_paths)) if mp_ok else "未启用",
                ("最近 %d 天" % recent_days) if recent_days else "全量",
                len(local_recent), len(videos)))
        else:
            videos = local_recent
            log("检测新增：飞牛 API 不可用（%s），回退本地目录扫描 %d 个视频%s" % (
                api_err, len(videos), ("（最近 %d 天）" % recent_days) if recent_days else ""))
        LAST_DISCOVER.update({"ts": time.time(), "mode": "fnos_api+moviepilot+local" if (api_ok and mp_ok) else ("fnos_api+local" if api_ok else "local"),
                              "api": api_ok, "api_files": len(api_paths or []),
                              "moviepilot": mp_ok, "moviepilot_files": len(mp_paths or []),
                              "queued": len(videos), "up_to_date": 0, "recent_days": recent_days})
        if not force:
            # 已处理过且文件未变化（缓存完成 + 弹幕文件仍在）的视频不再入队，避免定时扫描时队列刷出一大堆任务
            with CACHE_LOCK:
                old_snap = {os.path.abspath(p): cache.get(os.path.abspath(p)) for p in videos}
            todo = [p for p in videos if not cache_uptodate(p, old_snap.get(os.path.abspath(p)))]
            up_to_date = len(videos) - len(todo)
            if up_to_date:
                log("其中 %d 个已是最新（已处理且文件未变化），无需重复处理；实际待处理 %d 个" % (
                    up_to_date, len(todo)))
            videos = todo
            LAST_DISCOVER["up_to_date"] = up_to_date
            LAST_DISCOVER["queued"] = len(videos)
    if limit:
        videos = videos[:limit]
    if explicit_files is not None:
        via_map = {os.path.abspath(p): "实时监控" for p in videos}
    else:
        local_set = set(os.path.abspath(p) for p in local_recent)
        api_set = set(os.path.abspath(p) for p in (api_paths or []))
        via_map = {}
        for p in videos:
            ap = os.path.abspath(p)
            in_local, in_api = ap in local_set, ap in api_set
            via_map[ap] = ("MoviePilot" if ap in mp_set else
                           "API+扫盘" if (in_local and in_api) else
                           "飞牛API" if in_api else
                           "本地扫盘" if in_local else "飞牛API")
    set_discover_via(via_map)
    with TASK_LOCK:
        TASK_QUEUE[:] = [{"file": p, "name": os.path.basename(p),
                          "lib": lib_name_for(p, cfg), "status": "queued",
                          "via": via_map.get(os.path.abspath(p), "")} for p in videos]
    stats = {"ok": 0, "exists": 0, "skip": 0, "miss": 0, "no-title": 0, "comments": 0}
    lock = threading.Lock()
    log("并发下载数: %d（可在 Web 界面随时调整 1-10）" % worker_limit(cfg))
    try:
        # 线程池固定开到上限，实际并发由 acquire_slot 按 cfg['workers'] 动态控制
        with concurrent.futures.ThreadPoolExecutor(max_workers=MAX_WORKERS) as ex:
            futs = {ex.submit(process_tracked, p, cfg, cache, force): p for p in videos}
            for i, fut in enumerate(concurrent.futures.as_completed(futs), 1):
                if SCAN_STOP.is_set():
                    log("收到中止信号，取消剩余扫描任务")
                    for f in futs:
                        f.cancel()
                    break
                try:
                    status, count = fut.result()
                except Exception as e:
                    log("  任务异常 %s: %s" % (os.path.basename(futs[fut]), e))
                    status, count = "miss", 0
                with lock:
                    stats[status] = stats.get(status, 0) + 1
                    stats["comments"] += count
                    if i % 20 == 0 or i == len(videos):
                        log("进度 %d/%d | ok=%d skip=%d miss=%d 弹幕=%d" % (
                            i, len(videos), stats["ok"], stats["skip"], stats["miss"], stats["comments"]))
                        sync_meta(cache)
                        save_cache(cfg["cache_file"], cache)
    finally:
        with TASK_LOCK:
            TASK_QUEUE[:] = [t for t in TASK_QUEUE if t["status"] == "running"]
    sync_meta(cache)
    save_cache(cfg["cache_file"], cache)
    log("完成: %s" % stats)
    return stats


def _video_snapshot(dirs):
    """列出目录下所有视频文件的 (mtime, size)，用于实时监控比对新增/变化"""
    snap = {}
    for d in dirs:
        if not os.path.isdir(d):
            continue
        for root, _, names in os.walk(d):
            for fn in names:
                if os.path.splitext(fn)[1].lower() not in VIDEO_EXT:
                    continue
                p = os.path.join(root, fn)
                try:
                    st = os.stat(p)
                except OSError:
                    continue
                snap[os.path.abspath(p)] = (round(st.st_mtime, 3), st.st_size)
    return snap


# ------------------------------------------------------- inotify engine ----
# Linux inotify 常量（只在本引擎内使用 ctypes，无第三方依赖）
IN_ATTRIB      = 0x00000004
IN_CLOSE_WRITE = 0x00000008
IN_MOVED_FROM  = 0x00000040
IN_MOVED_TO    = 0x00000080
IN_CREATE      = 0x00000100
IN_DELETE      = 0x00000200
IN_DELETE_SELF = 0x00000400
IN_MOVE_SELF   = 0x00000800
IN_Q_OVERFLOW  = 0x00004000
IN_IGNORED     = 0x00008000
IN_ISDIR       = 0x40000000
IN_NONBLOCK    = 0x00000800
IN_CLOEXEC     = 0x00080000
INO_WATCH_MASK = (IN_ATTRIB | IN_CLOSE_WRITE | IN_CREATE | IN_MOVED_TO | IN_MOVED_FROM
                  | IN_DELETE | IN_DELETE_SELF | IN_MOVE_SELF | IN_IGNORED | IN_Q_OVERFLOW)


class Inotify:
    """标准库 ctypes 封装的 Linux inotify：仅在目录内容变化时由内核主动推送事件，空闲零 IO。"""

    def __init__(self):
        import ctypes
        import ctypes.util
        import errno
        if not sys.platform.startswith("linux"):
            raise RuntimeError("仅 Linux 支持 inotify")
        self.errno = errno
        self.libc = ctypes.CDLL(ctypes.util.find_library("c") or "libc.so.6", use_errno=True)
        self.libc.inotify_init1.argtypes = [ctypes.c_int]
        self.libc.inotify_init1.restype = ctypes.c_int
        self.libc.inotify_add_watch.argtypes = [ctypes.c_int, ctypes.c_char_p, ctypes.c_uint32]
        self.libc.inotify_add_watch.restype = ctypes.c_int
        self.libc.inotify_rm_watch.argtypes = [ctypes.c_int, ctypes.c_int]
        self.libc.inotify_rm_watch.restype = ctypes.c_int
        self.ctypes = ctypes
        self.fd = self.libc.inotify_init1(IN_NONBLOCK | IN_CLOEXEC)
        if self.fd < 0:
            raise OSError(self.ctypes.get_errno(), "inotify_init1 失败")
        self.wd2path = {}
        self.path2wd = {}
        self.ignored = set()

    def add_dir(self, path):
        p = os.path.abspath(path)
        if p in self.path2wd or p in self.ignored:
            return 0
        wd = self.libc.inotify_add_watch(self.fd, p.encode("utf-8"), INO_WATCH_MASK)
        if wd < 0:
            err = self.ctypes.get_errno()
            if err in (self.errno.ENOENT, self.errno.ENOTDIR, self.errno.EACCES, self.errno.EPERM):
                self.ignored.add(p)
                return 0
            raise OSError(err, "inotify_add_watch 失败: %s" % p)
        self.wd2path[wd] = p
        self.path2wd[p] = wd
        return 1

    def add_tree(self, root):
        root = os.path.abspath(root)
        n = self.add_dir(root)
        for cur, dirs, _ in os.walk(root):
            for d in list(dirs):
                n += self.add_dir(os.path.join(cur, d))
        return n

    def remove_path(self, path):
        wd = self.path2wd.pop(path, None)
        if wd is not None:
            self.wd2path.pop(wd, None)
            try:
                self.libc.inotify_rm_watch(self.fd, wd)
            except OSError:
                pass

    def remove_tree(self, root):
        root = os.path.abspath(root)
        for p in [k for k in self.path2wd if k == root or k.startswith(root + os.sep)]:
            self.remove_path(p)

    def read(self, timeout=1.0):
        import select
        import struct
        try:
            r, _, _ = select.select([self.fd], [], [], timeout)
        except (OSError, ValueError):
            return []
        if not r:
            return []
        try:
            data = os.read(self.fd, 256 * 1024)
        except OSError:
            return []
        out = []
        off = 0
        while off + 16 <= len(data):
            wd, mask, cookie, ln = struct.unpack_from("iIII", data, off)
            off += 16
            name = data[off:off + ln].split(b"\0", 1)[0].decode("utf-8", "replace") if ln else ""
            off += ln
            out.append((wd, mask, name))
        return out

    def close(self):
        try:
            os.close(self.fd)
        except OSError:
            pass
        self.wd2path.clear()
        self.path2wd.clear()


def _watch_loop_inotify(cfg, cache, settle):
    """inotify 事件驱动实时监控：空闲时不轮询、不 stat、不访问媒体目录，允许硬盘正常休眠。"""
    ino = Inotify()
    dirs = ()
    snap = {}          # 启动时一次基线：绝对路径 -> (mtime, size)，之后仅随事件局部更新
    pending = {}       # 待稳定后复核的视频 -> {"changed": ts}
    last_lib_sync = time.time()
    last_overflow = 0.0
    WATCH_STATE.update({"active": True, "engine": "inotify", "files": 0, "pending": 0,
                        "dirs": 0, "watches": 0, "last_event": ""})
    log("实时监控已启动（Linux inotify 事件驱动）：空闲零轮询、不访问媒体目录，不阻止硬盘休眠")
    try:
        while cfg.get("service_enabled", True) and normalize_scan_mode(cfg.get("scan_mode")) == "realtime":
            # 每 30 分钟核对一次飞牛影视库与所选库配置；空闲期间不做任何目录遍历或 stat
            if time.time() - last_lib_sync >= 1800:
                last_lib_sync = time.time()
                try:
                    synced = sync_fnos_libraries(cfg, reason="watch")
                except Exception as e:
                    synced = {"ok": False, "msg": "同步影视库异常: %s" % e}
                names, cur_dirs = resolve_libs(cfg, None)
                cur_dirs = tuple(os.path.abspath(d) for d in cur_dirs if os.path.isdir(d))
                lib_changed = bool(synced.get("added") or synced.get("changed") or synced.get("removed"))
                if lib_changed or cur_dirs != dirs:
                    log("实时监控：影视库或所选目录发生变化，补扫一轮后重建 inotify 监听")
                    run_scan(cfg, cache, recent_days=cfg.get("recent_days", 7))
                    ino.close(); ino = Inotify()
                    dirs = (); pending.clear()
                    continue
            if not dirs:
                names, dirs = resolve_libs(cfg, None)
                dirs = tuple(os.path.abspath(d) for d in dirs if os.path.isdir(d))
                if not dirs:
                    WATCH_STATE.update({"files": 0, "pending": 0, "dirs": 0, "watches": 0})
                    time.sleep(2.0)
                    continue
                for d in dirs:
                    ino.add_tree(d)
                snap = _video_snapshot(dirs)
                pending.clear()
                WATCH_STATE.update({"files": len(snap), "pending": 0, "dirs": len(dirs), "watches": len(ino.wd2path)})
                log("inotify 就绪：%d 个影视库目录、%d 个监听子目录、%d 个视频基线（此后仅在文件变化时触发）" % (
                    len(dirs), len(ino.wd2path), len(snap)))
            events = ino.read(timeout=1.0)
            now = time.time()
            overflow = False
            for wd, mask, name in events:
                if mask & IN_Q_OVERFLOW:
                    overflow = True
                    continue
                if mask & IN_IGNORED:
                    ino.wd2path.pop(wd, None)
                    continue
                base = ino.wd2path.get(wd)
                if not base:
                    continue
                full = os.path.abspath(os.path.join(base, name)) if name else base
                if (mask & IN_ISDIR) and (mask & (IN_CREATE | IN_MOVED_TO)):
                    # 新建/移入目录：立刻挂 watch，并把目录中已存在的视频纳入待处理，避免漏掉挂载前的写入
                    ino.add_tree(full)
                    for p in _video_snapshot([full]):
                        if p not in snap:
                            pending[p] = {"changed": now}
                    WATCH_STATE["watches"] = len(ino.wd2path)
                    WATCH_STATE["last_event"] = time.strftime("%H:%M:%S")
                elif mask & (IN_DELETE_SELF | IN_MOVE_SELF):
                    ino.remove_tree(full)
                    for p in [k for k in pending if k == full or k.startswith(full + os.sep)]:
                        pending.pop(p, None)
                    snap.pop(full, None)
                    WATCH_STATE["watches"] = len(ino.wd2path)
                elif mask & (IN_DELETE | IN_MOVED_FROM):
                    pending.pop(full, None)
                    snap.pop(full, None)
                elif ((mask & (IN_CREATE | IN_CLOSE_WRITE | IN_MOVED_TO | IN_ATTRIB))
                      and os.path.splitext(full)[1].lower() in VIDEO_EXT):
                    rec = pending.get(full)
                    if not rec or (mask & IN_CLOSE_WRITE):
                        pending[full] = {"changed": now}  # 写入完成，重新起算防抖
                    else:
                        rec["changed"] = now
                    WATCH_STATE["last_event"] = time.strftime("%H:%M:%S")
            if overflow and now - last_overflow > 30:
                last_overflow = now
                log("inotify 事件队列溢出，重建基线并补查遗漏文件")
                cur = _video_snapshot(dirs)
                for p, sig in cur.items():
                    if snap.get(p) != sig:
                        pending[p] = {"changed": now}
                snap = cur
            # 仅对已触发事件且稳定超过 settle 秒的文件做 stat，不遍历全库
            ready = []
            for p, rec in list(pending.items()):
                if now - rec["changed"] < settle:
                    continue
                pending.pop(p, None)
                try:
                    st = os.stat(p)
                except OSError:
                    snap.pop(p, None)
                    continue
                sig = (round(st.st_mtime, 3), st.st_size)
                if snap.get(p) != sig:
                    snap[p] = sig
                    ready.append(p)
            if ready:
                names2 = "、".join(os.path.basename(p) for p in ready[:3])
                log("inotify 发现 %d 个新视频/变更文件，开始下载弹幕：%s%s" % (
                    len(ready), names2, " 等" if len(ready) > 3 else ""))
                res = run_scan(cfg, cache, recent_days=None, explicit_files=ready)
                if res is None:
                    for p in ready:
                        pending[p] = {"changed": time.time() - settle}
            WATCH_STATE["pending"] = len(pending)
            WATCH_STATE["files"] = len(snap)
    finally:
        ino.close()
        WATCH_STATE.update({"active": False, "pending": 0})
        log("实时监控模式已停止")


def _watch_loop_poll(cfg, cache, settle):
    """回退方案：每约 2 秒比对所选影视库目录（inotify 不可用时启用）。"""
    poll = max(1.0, min(10.0, float(cfg.get("watch_poll_sec", 2.0) or 2.0)))
    last_dirs = None
    snap = {}
    pending = {}
    last_lib_sync = time.time()
    WATCH_STATE.update({"active": True, "engine": "poll", "files": 0, "pending": 0, "dirs": 0, "watches": 0, "last_event": ""})
    log("实时监控模式已启动（目录轮询回退）：每 %.1f 秒检查所选影视库的新增/变化文件" % poll)
    try:
        while cfg.get("service_enabled", True) and normalize_scan_mode(cfg.get("scan_mode")) == "realtime":
            names, dirs = resolve_libs(cfg, None)
            dirs = tuple(os.path.abspath(d) for d in dirs if os.path.isdir(d))
            if time.time() - last_lib_sync >= 300:
                last_lib_sync = time.time()
                try:
                    synced = sync_fnos_libraries(cfg, reason="watch")
                except Exception as e:
                    synced = {"ok": False, "msg": "同步影视库异常: %s" % e}
                if synced.get("added") or synced.get("changed") or synced.get("removed"):
                    log("实时监控：影视库发生变化，补扫一轮后重建监听基线")
                    run_scan(cfg, cache, recent_days=cfg.get("recent_days", 7))
                    last_dirs = None
                    continue
            if dirs != last_dirs:
                last_dirs = dirs
                snap = _video_snapshot(dirs)
                pending.clear()
                WATCH_STATE.update({"files": len(snap), "pending": 0, "dirs": len(dirs)})
                log("实时监控就绪：监听 %d 个影视库目录、%d 个视频文件（此后新增/变更会自动下载）" % (len(dirs), len(snap)))
            cur = _video_snapshot(dirs)
            now = time.time()
            changed = 0
            for p, sig in cur.items():
                if snap.get(p) != sig:
                    rec = pending.get(p)
                    if not rec or rec.get("sig") != sig:
                        pending[p] = {"sig": sig, "changed": now}
                        changed += 1
            for p in list(pending.keys()):
                if p not in cur:
                    pending.pop(p, None)
            if changed:
                WATCH_STATE["last_event"] = time.strftime("%H:%M:%S")
            snap = cur
            ready = [p for p, rec in pending.items() if now - rec["changed"] >= settle]
            if ready:
                for p in ready:
                    pending.pop(p, None)
                names2 = "、".join(os.path.basename(p) for p in ready[:3])
                log("实时监控发现 %d 个新视频，开始下载弹幕：%s%s" % (
                    len(ready), names2, " 等" if len(ready) > 3 else ""))
                res = run_scan(cfg, cache, recent_days=None, explicit_files=ready)
                if res is None:
                    for p in ready:
                        if p in cur:
                            pending[p] = {"sig": cur[p], "changed": time.time() - settle}
            WATCH_STATE["pending"] = len(pending)
            WATCH_STATE["files"] = len(cur)
            time.sleep(poll)
    finally:
        WATCH_STATE.update({"active": False, "pending": 0})
        log("实时监控模式已停止")


def watch_loop(cfg, cache):
    """实时监控入口：优先 Linux inotify 事件驱动，不可用时自动回退目录轮询。"""
    settle = max(2.0, min(60.0, float(cfg.get("watch_settle_sec", 4.0) or 4.0)))
    try:
        _watch_loop_inotify(cfg, cache, settle)
    except Exception as e:
        log("inotify 初始化失败（%s），回退目录轮询实时监控" % e)
        _watch_loop_poll(cfg, cache, settle)


# ------------------------------------------------------------ Auth & Icon ----
AUTH_COOKIE = "fnos_danmu_sid"
AUTH_SESSIONS = {}          # sid -> 过期时间（内存会话，容器重启后需重新登录）
AUTH_LOCK = threading.Lock()
AUTH_TTL = 7 * 86400
AUTH_SALT = "fnos-danmu-v1"

FAVICON_SVG = """<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 64 64"><defs><linearGradient id="g" x1="0" y1="0" x2="1" y2="1"><stop offset="0" stop-color="#60a5fa"/><stop offset=".52" stop-color="#3b82f6"/><stop offset="1" stop-color="#4f46e5"/></linearGradient></defs><rect width="64" height="64" rx="15" fill="url(#g)"/><g fill="#fff" opacity=".28"><rect x="6" y="11" width="30" height="4" rx="2"/><rect x="30" y="48" width="28" height="4" rx="2"/><rect x="42" y="18" width="16" height="3" rx="1.5"/></g><text x="32" y="44" text-anchor="middle" font-family="Microsoft YaHei,PingFang SC,Noto Sans CJK SC,sans-serif" font-size="36" font-weight="800" fill="#fff" paint-order="stroke" stroke="#1d4ed8" stroke-width="1.2" stroke-opacity=".25">弹</text></svg>"""


def auth_hash(pwd):
    return hashlib.sha256((AUTH_SALT + ":" + str(pwd or "")).encode("utf-8")).hexdigest()


def ensure_auth(cfg):
    """确保配置中存在登录账号密码（默认均为 666）；返回是否发生了初始化写入"""
    a = cfg.get("auth")
    if not isinstance(a, dict):
        a = {}
    changed = False
    if not str(a.get("username") or "").strip():
        a["username"] = "666"
        changed = True
    if not a.get("password_hash"):
        a["password_hash"] = auth_hash(a.get("password") or "666")
        a.pop("password", None)
        changed = True
    elif "password" in a:
        a.pop("password", None)
        changed = True
    cfg["auth"] = a
    return changed


def auth_check(cfg, username, password):
    ensure_auth(cfg)
    a = cfg.get("auth") or {}
    u_ok = str(username or "") == str(a.get("username") or "666")
    p_ok = hmac.compare_digest(auth_hash(password), str(a.get("password_hash") or ""))
    return u_ok and p_ok


def new_auth_session():
    sid = uuid.uuid4().hex + uuid.uuid4().hex[:16]
    now = time.time()
    with AUTH_LOCK:
        for k in list(AUTH_SESSIONS):
            if AUTH_SESSIONS[k] < now:
                AUTH_SESSIONS.pop(k, None)
        AUTH_SESSIONS[sid] = now + AUTH_TTL
    return sid


def session_valid(raw_cookie):
    sid = ""
    for part in (raw_cookie or "").split(";"):
        k, _, v = part.strip().partition("=")
        if k == AUTH_COOKIE:
            sid = v.strip().strip('"')
            break
    if not sid:
        return False
    with AUTH_LOCK:
        exp = AUTH_SESSIONS.get(sid)
        if exp and exp > time.time():
            return True
        AUTH_SESSIONS.pop(sid, None)
    return False


def login_page():
    return r"""<!doctype html><html lang="zh-CN"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>登录 · 飞牛弹幕下载器</title>
<link rel="icon" type="image/svg+xml" href="/favicon.svg">
<style>
*{box-sizing:border-box}
body{font-family:system-ui,-apple-system,"Microsoft YaHei",sans-serif;margin:0;min-height:100vh;display:flex;align-items:center;justify-content:center;padding:28px 18px;color:#1e293b;background:radial-gradient(900px 420px at 8% -12%,#dbeafe 0,transparent 60%),radial-gradient(760px 380px at 100% -4%,#e6e2ff 0,transparent 55%),#f3f6fb;position:relative}
body::after{content:"";position:absolute;inset:0;pointer-events:none;background-image:radial-gradient(#cbd5e1 .7px,transparent .7px);background-size:22px 22px;opacity:.35}
.card{position:relative;z-index:1;width:100%;max-width:392px;background:#fff;border:1px solid #e6ecf3;border-radius:20px;padding:34px 34px 28px;box-shadow:0 2px 4px rgba(15,23,42,.03),0 24px 60px -28px rgba(15,23,42,.28)}
.logo{width:72px;height:72px;display:block;margin:0 auto 16px;border-radius:18px;filter:drop-shadow(0 8px 16px rgba(37,99,235,.28))}
h1{text-align:center;font-size:21px;font-weight:800;color:#0f172a;margin:0 0 5px;letter-spacing:-.3px}
.sub{text-align:center;font-size:12.5px;color:#64748b;margin:0 0 24px}
.fld{display:block;margin-bottom:14px}
.fld span{display:block;font-size:12.5px;font-weight:600;color:#334155;margin:0 0 6px}
.inp{position:relative}
.inp input{width:100%;padding:11px 13px 11px 40px;border:1px solid #d9e2ec;border-radius:10px;font-size:13.5px;background:#fff;color:#1e293b;outline:none;font-family:inherit;transition:border-color .15s,box-shadow .15s}
.inp input:focus{border-color:#60a5fa;box-shadow:0 0 0 3px rgba(59,130,246,.16)}
.inp svg{position:absolute;left:12px;top:50%;transform:translateY(-50%);width:17px;height:17px;color:#94a3b8}
button{width:100%;padding:12px;border:0;border-radius:10px;background:linear-gradient(135deg,#3b82f6,#2563eb);color:#fff;font-size:14px;font-weight:700;cursor:pointer;margin:6px 0 0;box-shadow:0 4px 12px rgba(37,99,235,.3);transition:transform .12s,filter .12s}
button:hover{filter:brightness(1.05);transform:translateY(-1px)}
button:disabled{opacity:.6;cursor:not-allowed;transform:none}
.err{display:none;margin:12px 0 0;padding:9px 12px;border-radius:9px;background:#fef2f2;border:1px solid #fecaca;color:#b91c1c;font-size:12.5px}
.err.show{display:block}
.hint{margin:18px 0 0;padding-top:14px;border-top:1px dashed #e2e8f0;text-align:center;font-size:12px;color:#64748b;line-height:1.7}
.hint code{background:#eff6ff;color:#1d4ed8;padding:1px 6px;border-radius:5px;font-size:12px;font-weight:700}
.foot{text-align:center;margin-top:14px;font-size:11px;color:#94a3b8}
</style></head><body>
<form class="card" id="f" onsubmit="return doLogin(event)">
<img class="logo" src="/favicon.svg" alt="弹">
<h1>飞牛弹幕下载器</h1>
<p class="sub">登录后管理影视库弹幕下载与服务设置</p>
<label class="fld"><span>账号</span><div class="inp">
<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.8"><circle cx="12" cy="8" r="4"/><path d="M4 21c0-4 3.6-6.5 8-6.5s8 2.5 8 6.5"/></svg>
<input id="u" type="text" placeholder="请输入账号" autocomplete="username" autofocus></div></label>
<label class="fld"><span>密码</span><div class="inp">
<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.8"><rect x="4" y="10" width="16" height="11" rx="2"/><path d="M8 10V7a4 4 0 018 0v3"/></svg>
<input id="p" type="password" placeholder="请输入密码" autocomplete="current-password"></div></label>
<button id="btn" type="submit">登 录</button>
<div class="err" id="err"></div>
<div class="hint">首次使用默认账号 <code>666</code> · 密码 <code>666</code><br>登录后可在页面底部「登录账号与密码」中修改</div>
<div class="foot">fnos-danmu · 飞牛影视弹幕服务</div>
</form>
<script>
function doLogin(e){
  e.preventDefault();
  const err=document.getElementById('err'), btn=document.getElementById('btn');
  err.classList.remove('show'); btn.disabled=true; btn.textContent='登录中…';
  fetch('/api/login',{method:'POST',headers:{'Content-Type':'application/json'},
    body:JSON.stringify({username:document.getElementById('u').value.trim(),password:document.getElementById('p').value})})
  .then(r=>r.json()).then(d=>{
    if(d.ok){location.reload();return;}
    err.textContent=d.msg||'账号或密码错误，请重新输入'; err.classList.add('show');
    btn.disabled=false; btn.textContent='登 录';
  }).catch(()=>{err.textContent='请求失败，请稍后重试';err.classList.add('show');btn.disabled=false;btn.textContent='登 录';});
  return false;
}
</script></body></html>"""


# ------------------------------------------------------------ Web UI ----

def make_handler(cfg, cache, state):
    stat_cache = {"ts": 0.0, "data": []}

    def library_stats():
        now = time.time()
        if now - stat_cache["ts"] < 5:
            return stat_cache["data"]
        out = []
        for name, d in (cfg.get("libraries") or {}).items():
            videos, ass = 0, 0
            if os.path.isdir(d):
                for root, _, names in os.walk(d):
                    for fn in names:
                        ext = os.path.splitext(fn)[1].lower()
                        if ext in VIDEO_EXT:
                            videos += 1
                        elif fn.endswith("_danmu].ass"):
                            ass += 1
            out.append({"name": name, "dir": d, "videos": videos, "ass": ass,
                        "fnos_dir": (cfg.get("lib_fnos") or {}).get(name, ""),
                        "custom": bool((cfg.get("lib_override") or {}).get(name))})
        stat_cache["data"] = out
        stat_cache["ts"] = now
        return out

    class Handler(http.server.BaseHTTPRequestHandler):
        def log_message(self, fmt, *args):
            pass

        def _send(self, body, ctype="text/html; charset=utf-8", code=200, extra=None):
            data = body.encode("utf-8") if isinstance(body, str) else body
            self.send_response(code)
            self.send_header("Content-Type", ctype)
            self.send_header("Content-Length", str(len(data)))
            for k, v in (extra or {}).items():
                self.send_header(k, v)
            self.end_headers()
            self.wfile.write(data)

        def _authed(self):
            return session_valid(self.headers.get("Cookie", ""))

        def _deny(self):
            self._send(json.dumps({"ok": False, "msg": "未登录，请先登录", "need_login": True},
                                  ensure_ascii=False), "application/json; charset=utf-8", 401)

        def do_GET(self):
            if self.path.startswith("/favicon.svg"):
                self._send(FAVICON_SVG, "image/svg+xml; charset=utf-8",
                           extra={"Cache-Control": "public, max-age=86400"})
                return
            if not self._authed():
                if self.path.startswith("/api/"):
                    self._deny()
                else:
                    self._send(login_page())
                return
            if self.path.startswith("/api/fs_list"):
                q = urllib.parse.parse_qs(urllib.parse.urlparse(self.path).query)
                raw = (q.get("path") or [""])[0].strip()
                if not raw:
                    cand = [d for d in (cfg.get("libraries") or {}).values() if d and os.path.isdir(d)]
                    raw = cand[0] if cand else "/"
                target = os.path.normpath(raw) if raw.startswith("/") else "/"
                if not os.path.isdir(target):
                    self._send(json.dumps({"ok": False, "msg": "目录不存在：%s" % raw, "path": raw},
                                          ensure_ascii=False), "application/json; charset=utf-8")
                    return
                shortcuts = []
                for sp in ["/", "/vol1", "/vol2", "/media", "/mnt", "/data", "/config",
                           os.path.dirname(target)]:
                    sp = os.path.normpath(sp)
                    if sp not in shortcuts and os.path.isdir(sp):
                        shortcuts.append(sp)
                dirs, total = [], 0
                try:
                    with os.scandir(target) as it:
                        for e in it:
                            try:
                                if e.name.startswith(".") or not e.is_dir():
                                    continue
                            except OSError:
                                continue
                            total += 1
                            if len(dirs) < 400:
                                dirs.append({"name": e.name, "path": os.path.join(target, e.name)})
                except Exception as ex:
                    self._send(json.dumps({"ok": False, "msg": "无法读取目录：%s" % ex, "path": target},
                                          ensure_ascii=False), "application/json; charset=utf-8")
                    return
                dirs.sort(key=lambda x: x["name"].lower())
                parent = os.path.dirname(target.rstrip("/")) or "/"
                if target == "/":
                    parent = "/"
                self._send(json.dumps({"ok": True, "path": target, "parent": parent, "dirs": dirs,
                                       "total": total, "shortcuts": shortcuts,
                                       "writable": os.access(target, os.W_OK)}, ensure_ascii=False),
                           "application/json; charset=utf-8")
                return
            if self.path.startswith("/api/status"):
                with CACHE_LOCK:
                    items = [v for k, v in cache.items() if not k.startswith("@") and isinstance(v, dict)]
                libs = library_stats()
                with TASK_LOCK:
                    queue_snap = [dict(t) for t in TASK_QUEUE[:60]]
                    queue_total = len(TASK_QUEUE)
                done_all = done_list()
                done_snap = done_all[-60:][::-1]
                done_total = len(done_all)
                done_groups = group_done(done_all)
                recent_ok = [dict(t) for t in done_all
                             if t.get("status") in ("ok", "exists") and (t.get("at") or 0) > 0]
                recent_ok.sort(key=lambda t: -(t.get("at") or 0))
                recent_ok = recent_ok[:10]
                self._send(json.dumps({
                    "queue": queue_snap, "queue_total": queue_total,
                    "completed": done_snap, "completed_total": done_total,
                    "done_groups": done_groups, "recent_ok": recent_ok,
                    "workers": worker_limit(cfg),
                    "scan_mode": normalize_scan_mode(cfg.get("scan_mode")),
                    "scan_interval_min": scan_interval_min(cfg),
                    "watch": dict(WATCH_STATE),
                    "discover": dict(LAST_DISCOVER),
                    "running": state["running"], "restyle_running": state["restyle_running"],
                    "service_enabled": cfg.get("service_enabled", True),
                    "cached": len(items), "ass_files": sum(x["ass"] for x in libs),
                    "comments": sum(v.get("count", 0) for v in items),
                    "logs": list(LOG_LINES)[-100:], "sources": cfg.get("sources"),
                    "libraries": libs,
                    "selected_libs": cfg.get("selected_libs") or list((cfg.get("libraries") or {}).keys()),
                    "ass": dict(cfg.get("ass") or {}, area=normalize_area((cfg.get("ass") or {}).get("area"))),
                    "dandanplay": {"enabled": cfg.get("dandanplay", {}).get("enabled", False),
                                   "app_id": cfg.get("dandanplay", {}).get("app_id", "")},
                    "hash_match": bool(cfg.get("hash_match", False)),
                    "fnos": {"base": (cfg.get("fnos") or {}).get("base", ""),
                             "username": (cfg.get("fnos") or {}).get("username", ""),
                             "has_password": bool((cfg.get("fnos") or {}).get("password")),
                             "connected": bool((cfg.get("fnos") or {}).get("connected"))},
                    "auth_username": (cfg.get("auth") or {}).get("username", "666"),
                    "moviepilot": {"base": (cfg.get("moviepilot") or {}).get("base", ""),
                                   "has_key": bool((cfg.get("moviepilot") or {}).get("api_key")),
                                   "connected": bool((cfg.get("moviepilot") or {}).get("connected")),
                                   "last_msg": (cfg.get("moviepilot") or {}).get("last_msg", "")},
                }, ensure_ascii=False), "application/json; charset=utf-8")
                return
            html_page = r"""<!doctype html><html lang="zh-CN"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>飞牛弹幕下载器</title>
<link rel="icon" type="image/svg+xml" href="/favicon.svg">
<style>
*{box-sizing:border-box}
body{font-family:system-ui,-apple-system,"Microsoft YaHei",sans-serif;max-width:1120px;margin:24px auto;padding:0 20px;background:#f6f7f9;color:#1f2937}
h1{font-size:21px;margin:0 0 4px} h2{font-size:15px;margin:0 0 10px}
.card{background:#fff;border:1px solid #e5e7eb;border-radius:12px;padding:16px 18px;margin:14px 0;box-shadow:0 1px 2px rgba(0,0,0,.03)}
button{padding:8px 14px;border:0;border-radius:7px;background:#2563eb;color:#fff;cursor:pointer;font-size:13px;margin:4px 6px 4px 0}
button:hover{background:#1d4ed8} button.secondary{background:#e5e7eb;color:#374151} button.secondary:hover{background:#d1d5db}
button.warn{background:#d97706} button.warn:hover{background:#b45309}
button:disabled{opacity:.5;cursor:not-allowed}
input{padding:7px 9px;border:1px solid #d1d5db;border-radius:6px;font-size:13px;margin-right:6px}
input[type=number]{width:84px}
pre{background:#111827;color:#d1d5db;padding:12px;border-radius:8px;overflow:auto;max-height:360px;font-size:12px;line-height:1.5}
.muted{color:#6b7280;font-size:12px;margin:4px 0 10px}
.link{color:#2563eb;text-decoration:none} .link:hover{text-decoration:underline}
#stat{display:flex;flex-wrap:wrap;gap:26px;font-size:13px}
#stat b{color:#2563eb;font-size:16px}
.libs{display:grid;grid-template-columns:repeat(auto-fill,minmax(190px,1fr));gap:8px;margin-bottom:10px}
.lib{display:flex;align-items:center;gap:8px;border:1px solid #e5e7eb;border-radius:8px;padding:9px 11px;cursor:pointer;background:#fcfcfd}
.lib:hover{border-color:#93c5fd} .lib input{width:15px;height:15px;margin:0}
.lib .meta{margin-left:auto;color:#6b7280;font-size:11px}
.fields{display:flex;flex-wrap:wrap;gap:10px 18px;align-items:center;margin-bottom:10px}
.fields label{font-size:13px;display:flex;align-items:center;gap:6px}
#msg{font-size:13px;color:#059669;margin-left:8px}
.feedback{font-size:13px;margin-left:8px} .feedback.ok{color:#059669} .feedback.err{color:#dc2626}
.tag{font-size:11px;background:#eff6ff;color:#1d4ed8;padding:2px 7px;border-radius:99px;margin-left:6px}
.onerow{display:flex;align-items:center;gap:8px;flex-wrap:nowrap}
.onerow input{margin-right:0;flex-shrink:0}
.onerow button{flex-shrink:0;margin:0}
.onerow .feedback{flex:1;min-width:0;white-space:nowrap;overflow:hidden;text-overflow:ellipsis;margin-left:4px}
#appid{width:180px} #appsecret{width:220px}
.hashrow{display:flex;align-items:center;gap:10px;flex-wrap:wrap;margin-top:11px;padding-top:11px;border-top:1px dashed #e5e7eb}
.hashrow label{display:flex;align-items:center;gap:6px;font-size:13px;white-space:nowrap;cursor:pointer}
.hashrow input[type=checkbox]{width:15px;height:15px;margin:0}
.hashrow .muted{flex:1;min-width:220px}
#fnosBase{width:220px} #fnosUser{width:100px} #fnosPass{width:140px}
.servicebar{display:flex;align-items:center;gap:12px;flex-wrap:wrap}
.servicebar .muted{margin:0}
.badge{padding:3px 10px;border-radius:99px;font-size:12px;font-weight:600}
.badge.on{background:#dcfce7;color:#15803d} .badge.off{background:#fee2e2;color:#b91c1c}
#svcBtn{margin-left:auto}
.lists{display:grid;grid-template-columns:1fr 1fr;gap:14px}
.listbox{height:220px;overflow:auto;border:1px solid #e5e7eb;border-radius:8px;padding:8px;background:#fcfcfd;font-size:12px}
.taskrow{padding:5px 7px;margin-bottom:5px;background:#fff;border:1px solid #f3f4f6;border-radius:6px;white-space:nowrap;overflow:hidden;text-overflow:ellipsis}
.taskrow .st{font-size:11px;padding:1px 6px;border-radius:99px;margin-right:6px}
.st.run{background:#dbeafe;color:#1d4ed8}.st.wait{background:#f3f4f6;color:#6b7280}
.st.ok{background:#dcfce7;color:#15803d}.st.exists,.st.skip{background:#fef3c7;color:#92400e}
.st.miss,.st.no-title{background:#fee2e2;color:#b91c1c}
.st.part{background:#fef3c7;color:#92400e}
.empty{color:#9ca3af;text-align:center;padding:24px 0}
.grp{border:1px solid #e5e7eb;border-radius:8px;margin-bottom:6px;background:#fff;overflow:hidden}
.grphead{display:flex;align-items:center;gap:6px;padding:7px 9px;cursor:pointer;font-size:12px;user-select:none}
.grphead:hover{background:#f1f5f9}
.grphead .st{flex-shrink:0;margin-right:0}
.caret{width:10px;color:#6b7280;font-size:9px;flex-shrink:0;transition:transform .15s;display:inline-block}
.grp.open .caret{transform:rotate(90deg)}
.grpname{font-weight:600;color:#111827;overflow:hidden;text-overflow:ellipsis;white-space:nowrap;flex:1;min-width:0}
.grpmeta{color:#6b7280;font-size:11px;flex-shrink:0}
.eps{display:none;border-top:1px solid #f3f4f6;padding:4px 6px 4px 20px;background:#fcfcfd}
.grp.open .eps{display:block}
.eprow{display:flex;align-items:center;gap:6px;padding:4px 7px;margin:3px 0;border-radius:5px;background:#fff;border:1px solid #f3f4f6;font-size:12px}
.eprow .st{flex-shrink:0;margin-right:0}
.epname{font-weight:600;color:#374151;white-space:nowrap}
.epmeta{color:#6b7280;font-size:11px;flex-shrink:0}
.doneitem,.recentrow{display:flex;align-items:center;gap:6px}
.recentrow .st{min-width:48px;text-align:center}
.dname{flex:1;min-width:0;overflow:hidden;text-overflow:ellipsis;white-space:nowrap}
.dcount{color:#6b7280;font-size:11px;flex-shrink:0}
.rowtime{margin-left:auto;color:#94a3b8;font-size:11px;flex-shrink:0;white-space:nowrap}
.viatag{font-size:10px;line-height:1.4;padding:1px 6px;border-radius:99px;background:#f1f5f9;color:#64748b;border:1px solid #e2e8f0;flex-shrink:0;white-space:nowrap}
.viatag.api{background:#ecfdf5;color:#047857;border-color:#d1fae5}
.viatag.both{background:#eff6ff;color:#1d4ed8;border-color:#dbeafe}
.viatag.watch{background:#fffbeb;color:#b45309;border-color:#fef3c7}
.viatag.mp{background:#fdf2f8;color:#be185d;border-color:#fce7f3}
.plattag{font-size:10px;line-height:1.4;padding:1px 6px;border-radius:99px;background:#f1f5f9;color:#475569;border:1px solid #e2e8f0;flex-shrink:0;white-space:nowrap;font-weight:600}
.plattag.bilibili{background:#fff1f2;color:#e11d48;border-color:#ffe4e6}
.plattag.tencent{background:#eff6ff;color:#2563eb;border-color:#dbeafe}
.plattag.youku{background:#f0fdfa;color:#0d9488;border-color:#ccfbf1}
.plattag.mgtv{background:#fff7ed;color:#ea580c;border-color:#ffedd5}
.plattag.iqiyi{background:#f0fdf4;color:#16a34a;border-color:#dcfce7}
.plattag.dandanplay{background:#f5f3ff;color:#7c3aed;border-color:#ede9fe}
/* ---------- UI v2 ---------- */
body{max-width:1280px;margin:0 auto;padding:28px 24px 48px;font-size:13.5px;line-height:1.5;color:#1e293b;background:radial-gradient(1100px 460px at 8% -12%,#dbeafe 0,transparent 60%),radial-gradient(900px 420px at 100% -4%,#e6e2ff 0,transparent 55%),#f3f6fb}
.hero{display:flex;align-items:flex-end;justify-content:space-between;gap:12px;flex-wrap:wrap;margin:0 0 16px}
h1{font-size:24px;font-weight:800;letter-spacing:-.3px;margin:0 0 5px;color:#0f172a}
.hero .sub{font-size:13px;color:#64748b;margin:0}
.hero .tag{background:#e0ecff;color:#1d4ed8;font-size:12px;padding:6px 13px;border-radius:99px;margin:0;font-weight:600}
.card{background:#fff;border:1px solid #e6ecf3;border-radius:16px;padding:18px 20px;margin:16px 0;box-shadow:0 1px 2px rgba(15,23,42,.04),0 10px 28px -22px rgba(15,23,42,.25)}
.card h2{font-size:15.5px;font-weight:700;color:#0f172a;margin:0 0 12px;display:flex;align-items:center;gap:8px}
.card h2::after{content:"";flex:1;height:1px;background:linear-gradient(90deg,#e8eef6,transparent);margin-left:4px}
.muted{color:#64748b;font-size:12.5px;margin:0 0 12px;line-height:1.6}
button{padding:9px 16px;border:0;border-radius:9px;background:linear-gradient(135deg,#3b82f6,#2563eb);color:#fff;font-size:13px;font-weight:600;cursor:pointer;margin:4px 8px 4px 0;box-shadow:0 2px 6px rgba(37,99,235,.28);transition:transform .12s,box-shadow .12s,filter .12s,background .12s}
button:hover{filter:brightness(1.05);box-shadow:0 4px 12px rgba(37,99,235,.32);transform:translateY(-1px)}
button:active{transform:translateY(0)}
button.secondary{background:#fff;color:#334155;border:1px solid #d9e2ec;box-shadow:0 1px 2px rgba(15,23,42,.05)}
button.secondary:hover{background:#f1f5f9;border-color:#c4d1e0;filter:none;box-shadow:0 2px 6px rgba(15,23,42,.08)}
button.warn{background:linear-gradient(135deg,#f59e0b,#ea580c);box-shadow:0 2px 6px rgba(234,88,12,.28)}
button.warn:hover{box-shadow:0 4px 12px rgba(234,88,12,.32)}
button:disabled{opacity:.45;cursor:not-allowed;transform:none;box-shadow:none;filter:none}
input,select{padding:8px 10px;border:1px solid #d9e2ec;border-radius:8px;font-size:13px;background:#fff;color:#1e293b;margin-right:6px;font-family:inherit;outline:none;transition:border-color .15s,box-shadow .15s}
input:focus,select:focus{border-color:#60a5fa;box-shadow:0 0 0 3px rgba(59,130,246,.16)}
input[type=number]{width:88px}
input[type=checkbox]{width:15px;height:15px;accent-color:#2563eb;margin:0;vertical-align:-2px}
.servicebar{display:flex;align-items:center;gap:12px;flex-wrap:wrap;border-radius:14px;padding:14px 18px;background:linear-gradient(120deg,#fff 55%,#eff6ff)}
.servicebar b{font-size:14px;color:#0f172a}
.badge{padding:4px 11px;border-radius:99px;font-size:12px;font-weight:700;display:inline-flex;align-items:center;gap:6px}
.badge::before{content:"";width:7px;height:7px;border-radius:50%;background:currentColor}
.badge.on{background:#dcfce7;color:#15803d}.badge.off{background:#fee2e2;color:#b91c1c}
#svcBtn{margin-left:auto}
#stat{display:grid;grid-template-columns:repeat(auto-fit,minmax(150px,1fr));gap:12px;padding:14px 16px;margin-top:0}
.stat-item{background:linear-gradient(180deg,#fbfdff,#f4f8fc);border:1px solid #e8eef5;border-radius:12px;padding:10px 13px;display:flex;flex-direction:column;gap:3px;min-width:0}
.stat-item span{font-size:11.5px;color:#64748b;letter-spacing:.2px}
#stat .stat-item b{font-size:18px;font-weight:800;color:#1d4ed8;line-height:1.25}
#stat .stat-item.wide b{font-size:12px;font-weight:600;color:#334155;line-height:1.5;word-break:break-word}
.libs{grid-template-columns:repeat(auto-fill,minmax(210px,1fr));gap:10px;margin-bottom:14px}
.lib{border:1px solid #e6ecf3;border-radius:11px;padding:11px 13px;background:#fff;font-size:13px;user-select:none;transition:border-color .15s,background .15s,box-shadow .15s}
.lib:hover{border-color:#93c5fd;background:#f8fbff}
.lib:has(input:checked){border-color:#60a5fa;background:#eff6ff;box-shadow:0 0 0 3px rgba(96,165,250,.14)}
.lib .meta{color:#64748b;font-size:11px}
.lib input{margin:0;flex-shrink:0}
.fields{gap:12px 20px;margin-bottom:12px}
.fields label{font-size:13px;color:#334155;font-weight:500;gap:8px;white-space:nowrap}
.onerow{gap:8px 10px;flex-wrap:wrap}
.onerow .feedback{flex:1 1 180px}
.feedback{font-size:12.5px;margin-left:6px;font-weight:500}
#msg{font-size:12.5px;color:#059669}
.tag{font-size:11px;font-weight:700;background:#e0ecff;color:#1d4ed8;padding:2px 8px;border-radius:99px;margin-left:4px}
.tasks-card{padding-bottom:20px}
.lists{display:grid;grid-template-columns:minmax(0,1fr) minmax(0,1.15fr);gap:18px;--listh:clamp(440px,58vh,720px)}
.leftstack{display:flex;flex-direction:column;gap:14px;height:var(--listh)}
.leftpart{display:flex;flex-direction:column;min-height:0}
.leftpart.qpart{flex:0 0 38%}
.leftpart.rpart{flex:1 1 auto}
.leftpart .listcol-title{margin-bottom:8px}
.leftpart .listbox{height:auto;flex:1 1 auto;min-height:0}
.listcol-title{display:flex;align-items:center;gap:6px;font-size:13px;font-weight:700;color:#0f172a;margin:0 0 9px;padding-left:2px}
.dot{width:8px;height:8px;border-radius:50%;display:inline-block;flex-shrink:0}
.dot.blue{background:#3b82f6;box-shadow:0 0 0 3px rgba(59,130,246,.18)}
.dot.green{background:#22c55e;box-shadow:0 0 0 3px rgba(34,197,94,.18)}
.listbox{height:var(--listh);overflow:auto;border:1px solid #e3eaf2;border-radius:12px;padding:10px;background:#f7f9fc;font-size:12.5px;scrollbar-width:thin;scrollbar-color:#cbd5e1 transparent}
.listbox::-webkit-scrollbar{width:8px;height:8px}
.listbox::-webkit-scrollbar-thumb{background:#cbd5e1;border-radius:99px;border:2px solid #f7f9fc}
.listbox::-webkit-scrollbar-thumb:hover{background:#94a3b8}
.listbox::-webkit-scrollbar-track{background:transparent}
.taskrow{padding:8px 10px;margin-bottom:6px;background:#fff;border:1px solid #e9eef5;border-radius:10px;white-space:nowrap;overflow:hidden;text-overflow:ellipsis;font-size:12.5px;box-shadow:0 1px 1px rgba(15,23,42,.03)}
.grp{border:1px solid #e6ecf3;border-radius:11px;margin-bottom:7px;background:#fff;overflow:hidden;box-shadow:0 1px 1px rgba(15,23,42,.03);transition:border-color .15s,box-shadow .15s}
.grp:hover{border-color:#c7d8ec;box-shadow:0 3px 10px -6px rgba(15,23,42,.18)}
.grphead{padding:10px 12px;gap:8px;font-size:12.5px}
.grphead:hover{background:#f5f9ff}
.grp.open{border-color:#bfdbfe}
.grp.open .grphead{background:#f0f7ff}
.caret{width:12px;font-size:9px;color:#64748b;text-align:center}
.grpname{font-weight:700;color:#1e293b}
.grpmeta{color:#64748b;font-size:11.5px;font-variant-numeric:tabular-nums}
.eps{padding:6px 8px 7px 24px;background:#f8fbff;border-top:1px solid #e8f0fa}
.eprow{padding:6px 9px;margin:4px 0;border-radius:8px;background:#fff;border:1px solid #edf2f8;font-size:12.5px;transition:background .12s,border-color .12s}
.eprow:hover{background:#f5f9ff;border-color:#dbe8f7}
.epname{font-weight:700;color:#334155}
.epmeta{font-size:11.5px;color:#64748b;font-variant-numeric:tabular-nums}
.st{font-size:11px;padding:2px 9px;border-radius:99px;font-weight:700;white-space:nowrap}
.empty{color:#94a3b8;text-align:center;padding:44px 0;font-size:13px}
.cat{margin-bottom:12px}
.cat:last-child{margin-bottom:0}
.cathead{display:flex;align-items:center;gap:8px;padding:8px 12px;background:linear-gradient(90deg,#e8f1ff,#f4f8ff);border:1px solid #d5e4fb;border-radius:10px;font-size:13px;font-weight:800;color:#1d4ed8;cursor:pointer;user-select:none;transition:background .15s}
.cathead:hover{background:linear-gradient(90deg,#dbeaff,#eaf2ff)}
.cat .cathead .caret{transform:rotate(90deg);color:#3b82f6}
.cat.collapsed .cathead .caret{transform:none}
.catname{letter-spacing:.5px;white-space:nowrap}
.catcount{font-size:11px;font-weight:700;background:#fff;color:#1d4ed8;border:1px solid #cddffb;padding:1px 8px;border-radius:99px;white-space:nowrap}
.catmeta{margin-left:auto;font-size:11.5px;font-weight:500;color:#5b7bb5;white-space:nowrap;overflow:hidden;text-overflow:ellipsis}
.cat.collapsed .catbody{display:none}
.catbody{margin:7px 0 0 9px;padding-left:9px;border-left:2px solid #dbe7fb}
.libs{grid-template-columns:repeat(auto-fill,minmax(380px,1fr))}
.lib{display:flex;flex-direction:column;align-items:stretch;gap:8px;cursor:default;user-select:none}
.libtop{display:flex;align-items:center;gap:8px;cursor:pointer;width:100%}
.libtop .meta{margin-left:auto;white-space:nowrap}
.libname{font-weight:700;color:#0f172a}
.libtag{display:none;font-size:10.5px;font-weight:700;color:#b45309;background:#fef3c7;border:1px solid #fde68a;border-radius:99px;padding:1px 7px;white-space:nowrap}
.lib.custom{border-color:#f59e0b;background:#fffbeb;box-shadow:none}
.lib.custom:has(input:checked){border-color:#f59e0b;background:#fff7e6;box-shadow:0 0 0 3px rgba(245,158,11,.14)}
.lib.custom .libtag{display:inline-block}
.libdir{display:flex;align-items:center;gap:6px;width:100%}
.libdir .dirinp{flex:1 1 160px;min-width:120px;margin:0;padding:5px 8px;font-size:12px;font-family:Consolas,"Courier New",monospace;background:#f8fafc;border-radius:7px}
.libdir .mini,.modal .mini{padding:5px 9px;font-size:11.5px;border-radius:7px;margin:0;border:1px solid #bfdbfe;background:#eff6ff;color:#1d4ed8;cursor:pointer;white-space:nowrap;font-weight:600;font-family:inherit}
.libdir .mini:hover,.modal .mini:hover{background:#dbeafe}
.libdir .mini.ghost{border-color:#e2e8f0;background:#f8fafc;color:#64748b}
.libdir .mini.ghost:hover{background:#eef2f7;color:#334155}
.modal-mask{position:fixed;inset:0;background:rgba(15,23,42,.46);display:none;align-items:center;justify-content:center;z-index:99;padding:16px;backdrop-filter:blur(2px)}
.modal-mask.show{display:flex}
.modal{background:#fff;border-radius:16px;box-shadow:0 24px 70px rgba(15,23,42,.32);width:min(680px,100%);max-height:88vh;display:flex;flex-direction:column;gap:9px;padding:16px 18px}
.modal-head{display:flex;align-items:center;gap:8px;font-size:15px}
.modal-head b{color:#0f172a}
.modal-x{margin-left:auto;padding:5px 12px;font-size:12px;border-radius:8px;border:1px solid #e2e8f0;background:#f8fafc;color:#475569;cursor:pointer;font-family:inherit}
.modal-x:hover{background:#eef2f7}
.dirbar{display:flex;gap:6px;align-items:center}
.dirbar input{flex:1;min-width:0;margin:0;padding:6px 9px;font-size:12.5px;font-family:Consolas,"Courier New",monospace}
.dirquick{display:flex;gap:6px;flex-wrap:wrap}
.dirquick button{font-size:11.5px;padding:3px 9px;border-radius:99px;border:1px solid #dbe7fb;background:#f4f8ff;color:#1d4ed8;cursor:pointer;font-family:inherit}
.dirquick button:hover{background:#e0edff}
.dirlist{border:1px solid #e2e8f0;border-radius:10px;overflow:auto;height:min(40vh,320px);background:#fcfdff}
.dirrow{display:flex;align-items:center;gap:9px;padding:7px 10px;border-bottom:1px solid #f1f5f9;font-size:13px}
.dirrow:last-child{border-bottom:0}
.dirrow:hover{background:#f1f7ff}
.dirrow .ico{width:15px;height:12px;border-radius:3px;background:linear-gradient(180deg,#fcd34d,#f59e0b);flex-shrink:0;position:relative;margin-top:2px}
.dirrow .ico::before{content:"";position:absolute;top:-3px;left:0;width:8px;height:3px;border-radius:3px 3px 0 0;background:#f59e0b}
.dirrow .dname{flex:1;min-width:0;cursor:pointer;color:#1e293b;white-space:nowrap;overflow:hidden;text-overflow:ellipsis}
.dirrow .dname:hover{color:#1d4ed8;text-decoration:underline}
.dirrow .duse{font-size:11.5px;padding:3px 9px;border-radius:7px;border:1px solid #bfdbfe;background:#eff6ff;color:#1d4ed8;cursor:pointer;font-family:inherit;white-space:nowrap}
.dirrow .duse:hover{background:#dbeafe}
.modalfoot{display:flex;align-items:center;gap:8px}
.dircur{flex:1;min-width:0;font-size:12px;color:#475569;font-family:Consolas,"Courier New",monospace;overflow:hidden;text-overflow:ellipsis;white-space:nowrap}
.modal .primary{padding:7px 14px;border-radius:9px;border:0;background:linear-gradient(135deg,#2563eb,#3b82f6);color:#fff;font-size:13px;font-weight:700;cursor:pointer;font-family:inherit}
.modal .primary:hover{filter:brightness(1.05)}
@media (max-width:860px){body{padding:18px 14px 36px}h1{font-size:20px}.lists{grid-template-columns:1fr}.listbox{height:min(54vh,500px)}.leftstack{height:auto}.leftpart .listbox{height:min(26vh,240px)}.libs{grid-template-columns:1fr}}
</style></head><body>
<div class="hero"><div><h1>飞牛影视弹幕下载器</h1><p class="sub">按影视库下载 · 自定义显示区域与速度 · 自动生成 ASS 外挂弹幕字幕</p></div><div style="display:flex;align-items:center;gap:10px"><button class="secondary" onclick="openAuthModal()" style="margin:0">账号设置</button></div></div>
<div class="card servicebar"><b>服务开关</b><span id="svcBadge" class="badge on">运行中</span>
<span class="muted">暂停后停止定时与手动弹幕下载，Web 管理页仍可访问</span>
<button id="svcBtn" class="secondary" onclick="toggleService()">暂停服务</button></div>
<div class="card" id="stat"></div>

<div class="card"><h2>① 连接飞牛影视</h2>
<p class="muted">填写飞牛影视后台地址（如 http://192.168.50.130:5666）、账号和密码，登录成功后自动读取该账号下的影视库并更新下方列表；凭证仅保存在本机配置中。</p>
<div class="onerow"><input id="fnosBase" placeholder="http://192.168.50.130:5666">
<input id="fnosUser" placeholder="飞牛账号"><input id="fnosPass" type="password" placeholder="飞牛密码">
<button onclick="doFnos()">登录并读取媒体库</button>
<button class="secondary" onclick="testFnosApi()">获取并检测 API</button><span id="fnosMsg" class="feedback"></span></div>
<div id="apiMsg" class="feedback" style="display:block;margin:8px 0 0"></div></div>

<div class="card"><h2>② 选择影视库并下载弹幕</h2>
<p class="muted">勾选要处理的影视库，未勾选的库不会被扫描；下载时会复用已存在的弹幕文件，不覆盖外挂字幕。每个影视库下方可单独「选择目录」指定本机/容器内的本地文件夹（方便在不同设备上挂载路径不同时使用），留空或点「用飞牛目录」则使用飞牛同步的原始目录。</p>
<div class="libs" id="libs"></div>
<div>
<button class="dl-btn" onclick="start(false)">下载所选库（增量·近7天）</button>
<button class="dl-btn" onclick="start(true)">下载所选库（全量）</button>
<button class="secondary" onclick="saveLibs()">保存设置</button>
<button class="secondary" onclick="syncLibs()">同步飞牛影视库</button>
<button class="secondary" onclick="selectAll(true)">全选</button>
<button class="secondary" onclick="selectAll(false)">清空</button>
<label style="font-size:13px;margin-left:6px"><input type="checkbox" id="force" style="width:14px"> 强制重新下载</label>
</div><span id="msg"></span><span id="libMsg" class="feedback"></span>
<div class="fields" style="margin:12px 0 0">
<label>并发下载数（同时下载几个弹幕）<input type="number" id="workers" min="1" max="10" step="1" list="workersOpts" style="width:76px"></label>
<datalist id="workersOpts"><option value="1"></option><option value="2"></option><option value="3"></option><option value="4"></option><option value="5"></option><option value="6"></option><option value="7"></option><option value="8"></option><option value="9"></option><option value="10"></option></datalist>
<button class="secondary" onclick="saveWorkers()">保存并发数</button><span id="workersMsg" class="feedback"></span>
<span class="muted" style="margin:0">可选 1-10 或直接输入，保存后对正在进行的下载也立即生效</span>
</div></div>

<div class="card"><h2>连接 MoviePilot（可选，及时发现 MoviePilot 入库的剧集与影片）</h2>
<p class="muted">填写 MoviePilot 的 Web 地址与 API Key（设置 → 高级 → API 密钥 / <code>API_TOKEN</code>），扫描时会读取它的「整理成功记录」，比单纯飞牛 API / 本地扫盘更早发现由 MoviePilot 下载整理入库的新集与影片。地址填 Web 端口（如 <code>http://192.168.50.130:3000</code>）即可，程序会自动请求 <code>/api/v1/history/transfer</code>；留空则不启用。</p>
<div class="fields">
<label>MoviePilot 地址 <input type="text" id="mpBase" placeholder="http://192.168.50.130:3000" style="flex:1 1 220px;min-width:160px"></label>
<label>API Key <input type="password" id="mpKey" placeholder="API_TOKEN" style="flex:1 1 180px;min-width:140px"></label>
<button onclick="saveMoviePilot(true)">测试连接并检测</button>
<button class="secondary" onclick="saveMoviePilot(false)">保存设置</button>
<span id="mpMsg" class="feedback"></span>
</div>
</div>

<div class="card"><h2>本地扫盘设置（定时扫描 / 实时监控）</h2>
<p class="muted">作用于「服务开启」状态：<b>定时扫描</b>按设定间隔自动扫描所选影视库的新视频（增量近 7 天）；<b>实时监控</b>使用 Linux inotify 事件监听，空闲时零轮询、不访问媒体目录、不阻止硬盘休眠，新文件写入完成后约 4 秒自动下载弹幕，适合追更。服务暂停时两者都不运行；切换实时监控时会先补扫一轮增量。</p>
<div class="fields">
<label>扫盘方式 <select id="scan_mode" onchange="scanModeUI()" style="padding:6px 8px;border:1px solid #d9e2ec;border-radius:8px;font-size:13px;background:#fff"><option value="interval">定时扫描</option><option value="realtime">实时监控</option></select></label>
<label>定时间隔 <input type="number" id="scan_interval_min" min="1" max="10080" step="1" list="intervalOpts" style="width:96px"> 分钟</label>
<datalist id="intervalOpts"><option value="15"></option><option value="30"></option><option value="60"></option><option value="180"></option><option value="360"></option><option value="720"></option><option value="1440"></option></datalist>
<button onclick="saveScan()">保存扫盘设置</button><span id="scanMsg" class="feedback"></span>
</div>
<div class="muted" id="scanHint" style="line-height:1.7"></div>
</div>

<div class="card"><h2>③ 弹幕样式设置（显示区域 / 速度）</h2>
<p class="muted">保存后对「新下载的弹幕」生效；点击「保存并应用到已有弹幕」可按新设置重排所选库中已生成的 ASS 文件，无需重新下载，<b>服务暂停时也可使用</b>（只改写本地 ASS 文件，不改动视频和外挂字幕）。显示区域决定弹幕铺满整屏、上半屏（半屏）还是上方三分之一屏，行数会按区域高度与字号自动适配；速度越大滚得越快。</p>
<div class="fields">
<label>显示区域 <select id="area" style="padding:6px 8px;border:1px solid #d1d5db;border-radius:6px;font-size:13px;background:#fff"><option value="full">全屏</option><option value="half">半屏（上半屏）</option><option value="third">三分之一屏</option></select></label>
<label>滚动速度(px/s) <input type="number" id="speed" min="40" max="800" step="10"></label>
<label>字号 <input type="number" id="font_size" min="18" max="80"></label>
<label>不透明度 <input type="number" id="opacity" min="0.2" max="1" step="0.05"></label>
<label>固定弹幕时长(秒) <input type="number" id="duration" min="2" max="20" step="0.5"></label>
</div>
<button onclick="saveStyle(false)">保存设置</button>
<button class="warn" onclick="saveStyle(true)">保存并应用到已有弹幕</button>
</div>

<div class="card"><h2>④ 弹弹play 开放平台凭证（可选，填后匹配最准）</h2>
<p class="muted">需在 <a class="link" href="https://dev.dandanplay.com" target="_blank" rel="noopener">dev.dandanplay.com</a> 注册开发者 → 创建应用审核通过后获得 <b>AppId（数字）和 AppSecret（长密钥）</b>，<b>不是弹弹play 网站账号密码，也不是飞牛账号密码</b>。不填也能用爱奇艺 / B站源下载弹幕。</p>
<div class="onerow"><input id="appid" placeholder="AppId（数字编号）"><input id="appsecret" placeholder="AppSecret（长密钥）">
<button onclick="saveCfg()">验证并保存</button><span id="cfgMsg" class="feedback"></span></div>
<div class="hashrow"><label><input type="checkbox" id="hashMatch" onchange="saveHashMatch()"> <b>启用文件哈希精确匹配</b></label><span class="muted" style="margin:0">读取视频前 16MB 计算 MD5，调用弹弹play 文件识别精确锁定弹幕库，避免同名错季/错集；未命中自动回退标题匹配。需先填入上方凭证，仅对新下载生效。</span><span id="hashMsg" class="feedback"></span></div></div>

<div class="card tasks-card"><h2>任务队列与已完成</h2>
<div class="lists">
<div class="leftstack">
<div class="leftpart rpart"><div class="listcol-title"><span class="dot green"></span>最近下载成功（10 条）</div><div id="recentList" class="listbox"></div></div>
<div class="leftpart qpart"><div class="listcol-title"><span class="dot blue"></span>待处理队列 <span id="qCount" class="tag">0</span></div><div id="queueList" class="listbox"></div></div>
</div>
<div><div class="listcol-title"><span class="dot green"></span>已完成（按影视库分组 · 点剧集展开集数） <span id="dCount" class="tag">0</span></div><div id="doneList" class="listbox"></div></div>
</div></div>

<div id="dirModal" class="modal-mask">
  <div class="modal">
    <div class="modal-head"><b>选择本地文件夹</b><span id="dirModalLib" class="tag"></span><button type="button" class="modal-x" onclick="closeDirPicker()">关闭</button></div>
    <div class="muted" style="margin:0">正在浏览弹幕服务所在设备（容器内）的文件系统，请选择已挂载的影视库本地目录；不同设备挂载路径不同时可在此单独指定。</div>
    <div class="dirbar"><button type="button" class="mini" id="dirUpBtn">↑ 上一级</button><input id="dirPath" placeholder="/media/animation"><button type="button" class="mini" id="dirGoBtn">进入</button></div>
    <div id="dirQuick" class="dirquick"></div>
    <div id="dirList" class="dirlist"></div>
    <div class="modalfoot"><span id="dirCur" class="dircur"></span><button type="button" class="modal-x" onclick="closeDirPicker()">取消</button><button type="button" class="primary" onclick="pickCurrentDir()">使用此文件夹</button></div>
  </div>
</div>

<div id="authModal" class="modal-mask">
  <div class="modal" style="width:min(480px,100%)">
    <div class="modal-head"><b>账号设置</b><button type="button" class="modal-x" onclick="closeAuthModal()">关闭</button></div>
    <div class="muted" style="margin:0">默认账号与密码均为 <b>666</b>，建议首次登录后修改。修改需验证当前密码，保存后立即生效且当前登录保持有效。</div>
    <div style="display:grid;grid-template-columns:1fr 1fr;gap:10px 14px;margin:4px 0 0">
      <label style="font-size:12.5px;color:#334155;font-weight:600;display:flex;flex-direction:column;gap:5px">当前密码
        <input type="password" id="authOld" placeholder="验证身份" autocomplete="current-password" style="width:100%;margin:0"></label>
      <label style="font-size:12.5px;color:#334155;font-weight:600;display:flex;flex-direction:column;gap:5px">新账号
        <input type="text" id="authUser" placeholder="留空沿用当前账号" autocomplete="username" style="width:100%;margin:0"></label>
      <label style="font-size:12.5px;color:#334155;font-weight:600;display:flex;flex-direction:column;gap:5px">新密码
        <input type="password" id="authNew" placeholder="至少 3 位" autocomplete="new-password" style="width:100%;margin:0"></label>
      <label style="font-size:12.5px;color:#334155;font-weight:600;display:flex;flex-direction:column;gap:5px">确认新密码
        <input type="password" id="authNew2" placeholder="再次输入" autocomplete="new-password" style="width:100%;margin:0"></label>
    </div>
    <div class="modalfoot" style="margin-top:6px"><span id="authMsg" class="feedback" style="margin:0"></span><button type="button" class="modal-x" onclick="logout()">退出登录</button><button type="button" class="primary" onclick="saveAuth()">保存并生效</button></div>
  </div>
</div>

<script>
let firstLoad=true, libData=[], serviceEnabled=true, lastSel='', lastStatus=null, openGroups=new Set(), openCats=new Set();
function fmtInterval(m){m=+m||360;if(m>=1440&&m%1440===0)return (m/1440)+' 天';if(m%60===0)return (m/60)+' 小时';return m+' 分钟';}
function scanModeUI(){
  const m=document.getElementById('scan_mode').value;
  const inp=document.getElementById('scan_interval_min');
  inp.disabled=(m!=='interval');
  document.getElementById('scanHint').textContent=(m==='realtime')
    ?'实时监控（inotify 事件驱动）：空闲时零轮询、不读媒体目录、不影响硬盘休眠；新文件写入完成后约 4 秒自动下载弹幕，切换到实时监控时会先补扫一轮增量。'
    :'定时扫描：每隔上方设定的分钟数扫描一次所选影视库（增量近 7 天），例如 360 分钟 = 6 小时；服务暂停期间不计时。';
}
function saveScan(){
  const m=document.getElementById('scan_mode').value;
  const v=+document.getElementById('scan_interval_min').value;
  fetch('/api/config',{method:'POST',headers:{'Content-Type':'application/json'},
    body:JSON.stringify({scan_mode:m,scan_interval_min:v})})
  .then(r=>r.json()).then(d=>{feedback(scanMsg,d.msg,d.ok);refresh();});
}
function chosen(){return Array.from(document.querySelectorAll('.lib input[type=checkbox]:checked')).map(x=>x.value);}
function setServiceUI(on){
  if(serviceEnabled===on && document.getElementById('svcBadge').textContent===(on?'运行中':'已暂停'))return;
  serviceEnabled=on;
  const badge=document.getElementById('svcBadge'), btn=document.getElementById('svcBtn');
  badge.textContent=on?'运行中':'已暂停';
  badge.className='badge '+(on?'on':'off');
  btn.textContent=on?'暂停服务':'开启服务';
  btn.className=on?'secondary':'';
  document.querySelectorAll('.dl-btn').forEach(b=>b.disabled=!on);
}
function toggleService(){
  fetch('/api/service',{method:'POST',headers:{'Content-Type':'application/json'},
    body:JSON.stringify({enabled:!serviceEnabled})})
  .then(r=>r.text()).then(x=>{msg.textContent=x;refresh();});
}
function libCardHTML(x, sel){
  const dir=x.dir||'', fn=x.fnos_dir||'';
  return '<div class="lib'+(x.custom?' custom':'')+'" data-name="'+esc(x.name)+'">'+
    '<label class="libtop"><input type="checkbox" value="'+esc(x.name)+'"'+(sel.includes(x.name)?' checked':'')+'><span class="libname">'+esc(x.name)+'</span>'+
    '<span class="libtag">自定义目录</span><span class="meta">'+x.videos+' 视频 / '+x.ass+' 弹幕</span></label>'+
    '<div class="libdir"><input type="text" class="dirinp" value="'+esc(dir)+'" data-server="'+esc(dir)+'" data-fnos="'+esc(fn)+'" placeholder="本地目录（如 /media/animation）" title="当前本地目录：'+esc(dir)+'">'+
    '<button type="button" class="mini" data-act="pick">选择目录</button>'+
    '<button type="button" class="mini ghost" data-act="reset" title="恢复为该影视库在飞牛上的原始目录">用飞牛目录</button></div></div>';
}
function renderLibs(list, sel){
  const wrap=document.getElementById('libs');
  const cur=Array.from(wrap.querySelectorAll('.lib')).map(e=>e.dataset.name);
  if(cur.length===list.length && cur.every((n,i)=>n===list[i].name)){
    list.forEach((x,i)=>{
      const card=wrap.children[i];
      card.querySelector('.meta').textContent=x.videos+' 视频 / '+x.ass+' 弹幕';
      const inp=card.querySelector('.dirinp');
      if(inp){
        if(document.activeElement!==inp && inp.dataset.server!==(x.dir||'')){
          inp.value=x.dir||''; inp.dataset.server=x.dir||'';
          inp.title='当前本地目录：'+(x.dir||'');
        }
        inp.dataset.fnos=x.fnos_dir||'';
      }
      card.classList.toggle('custom', !!x.custom);
    });
    return;
  }
  libData=list;
  wrap.innerHTML=list.map(x=>libCardHTML(x,sel)).join('');
}
function selectAll(on){document.querySelectorAll('.lib input[type=checkbox]').forEach(x=>x.checked=on);}
document.getElementById('libs').addEventListener('click',e=>{
  const b=e.target.closest('button[data-act]');
  if(!b)return;
  e.preventDefault(); e.stopPropagation();
  const card=b.closest('.lib'); if(!card)return;
  const name=card.dataset.name, inp=card.querySelector('.dirinp');
  if(b.dataset.act==='pick') openDirPicker(name, inp?inp.value.trim():'');
  else if(b.dataset.act==='reset'){
    const fn=(inp&&inp.dataset.fnos)||'';
    if(inp) inp.value=fn;
    saveDirOverride(name,'');
  }
});
function collectDirOverrides(){
  const o={};
  document.querySelectorAll('#libs .lib').forEach(card=>{
    const inp=card.querySelector('.dirinp'); if(!inp)return;
    const v=inp.value.trim(), fn=inp.dataset.fnos||'';
    if(v && v!==fn) o[card.dataset.name]=v;
    else if(card.classList.contains('custom') && (!v || v===fn)) o[card.dataset.name]='';
  });
  return o;
}
let pickerLib='', pickerPath='/', pickerParent='/';
function openDirPicker(lib, curPath){
  pickerLib=lib;
  document.getElementById('dirModalLib').textContent='影视库：'+lib;
  document.getElementById('dirPath').value=curPath||'';
  document.getElementById('dirList').innerHTML='<div class="empty">读取中…</div>';
  document.getElementById('dirModal').classList.add('show');
  dirGo(curPath||'');
}
function closeDirPicker(){document.getElementById('dirModal').classList.remove('show');}
function dirGo(path){
  const listEl=document.getElementById('dirList');
  fetch('/api/fs_list?path='+encodeURIComponent(path||''))
  .then(r=>r.json()).then(d=>{
    if(d.path){pickerPath=d.path;document.getElementById('dirPath').value=d.path;document.getElementById('dirCur').textContent='当前：'+d.path;}
    if(!d.ok){listEl.innerHTML='<div class="empty">'+esc(d.msg||'无法读取目录')+'</div>';return;}
    pickerParent=d.parent||'/';
    document.getElementById('dirQuick').innerHTML=(d.shortcuts||[]).map(sp=>'<button type="button" data-path="'+esc(sp)+'">'+esc(sp)+'</button>').join('');
    const dirs=d.dirs||[];
    listEl.innerHTML=dirs.length?dirs.map(x=>'<div class="dirrow"><span class="ico"></span><span class="dname" data-path="'+esc(x.path)+'" title="进入 '+esc(x.path)+'">'+esc(x.name)+'</span><button type="button" class="duse" data-path="'+esc(x.path)+'">选择此目录</button></div>').join(''):'<div class="empty">此目录下没有子文件夹，可直接点右下角「使用此文件夹」</div>';
    listEl.scrollTop=0;
  }).catch(e=>{listEl.innerHTML='<div class="empty">读取失败：'+esc(e)+'</div>';});
}
function dirUp(){dirGo(pickerParent||'/');}
function pickCurrentDir(){useDir(pickerPath);}
function useDir(path){
  if(!pickerLib||!path)return;
  const lib=pickerLib;
  closeDirPicker();
  saveDirOverride(lib, path);
}
function saveDirOverride(lib, path){
  feedback(libMsg, path?('正在保存「'+lib+'」的本地目录…'):('正在恢复「'+lib+'」的飞牛目录…'), true);
  fetch('/api/config',{method:'POST',headers:{'Content-Type':'application/json'},
    body:JSON.stringify({dir_overrides:{[lib]:path}})})
  .then(r=>r.json()).then(d=>{feedback(libMsg,d.msg,d.ok);refresh();})
  .catch(e=>feedback(libMsg,'保存失败：'+e,false));
}
document.getElementById('dirList').addEventListener('click',e=>{
  const u=e.target.closest('.duse'); if(u){useDir(u.dataset.path);return;}
  const n=e.target.closest('.dname'); if(n){dirGo(n.dataset.path);return;}
});
document.getElementById('dirQuick').addEventListener('click',e=>{
  const b=e.target.closest('button[data-path]'); if(b)dirGo(b.dataset.path);
});
document.getElementById('dirUpBtn').addEventListener('click',dirUp);
document.getElementById('dirGoBtn').addEventListener('click',()=>dirGo(document.getElementById('dirPath').value.trim()));
document.getElementById('dirPath').addEventListener('keydown',e=>{if(e.key==='Enter'){e.preventDefault();dirGo(e.target.value.trim());}});
document.getElementById('dirModal').addEventListener('click',e=>{if(e.target.id==='dirModal')closeDirPicker();});
function selectAll(on){document.querySelectorAll('.lib input').forEach(x=>x.checked=on);}
function refresh(){fetch('/api/status').then(r=>{if(r.status===401){location.reload();throw new Error('未登录');}return r.json();}).then(d=>{
  setServiceUI(d.service_enabled!==false);
  stat.innerHTML='<div class="stat-item"><span>已生成 ASS</span><b>'+d.ass_files+'</b></div>'+
    '<div class="stat-item"><span>弹幕总数</span><b>'+d.comments+'</b></div>'+
    '<div class="stat-item"><span>下载状态</span><b>'+(d.running?'运行中':'空闲')+'</b></div>'+
    '<div class="stat-item"><span>重排状态</span><b>'+(d.restyle_running?'进行中':'空闲')+'</b></div>'+
    '<div class="stat-item"><span>新增检测</span><b>'+((d.discover&&d.discover.moviepilot)?('MoviePilot + 飞牛API + 本地'):((d.discover&&d.discover.api)?('飞牛API + 本地'):'本地目录'))+'</b></div>'+
    '<div class="stat-item"><span>扫盘方式</span><b>'+(d.scan_mode==='realtime'?('实时监控'+(d.watch&&d.watch.active?('（'+(d.watch.engine==='inotify'?'inotify · '+d.watch.watches+' 个监听目录':'目录轮询 · '+d.watch.files+' 个文件')+'）'):'')):('定时 · '+fmtInterval(d.scan_interval_min)))+'</b></div>'+
    '<div class="stat-item wide"><span>弹幕源</span><b>'+esc((d.sources||[]).join(' / '))+'</b></div>';
  renderTasks(d);
  if(firstLoad){renderLibs(d.libraries||[],d.selected_libs||[]);
    if(d.ass)area.value=d.ass.area||'full';
    ['speed','font_size','opacity','duration'].forEach(k=>{if(d.ass&&d.ass[k]!==undefined)document.getElementById(k).value=d.ass[k];});
    appid.value=d.dandanplay.app_id||'';
    document.getElementById('hashMatch').checked=!!d.hash_match;
    if(d.fnos){fnosBase.value=d.fnos.base||'';fnosUser.value=d.fnos.username||'';
      fnosPass.placeholder=d.fnos.has_password?'已保存，留空沿用':'飞牛密码';}
    if(d.moviepilot){mpBase.value=d.moviepilot.base||'';
      mpKey.placeholder=d.moviepilot.has_key?'已保存，留空则沿用':'API_TOKEN';}
    workers.value=d.workers||3;
    document.getElementById('scan_mode').value=d.scan_mode||'interval';
    document.getElementById('scan_interval_min').value=d.scan_interval_min||360;
    scanModeUI();
    lastSel=(d.selected_libs||[]).join('|');
    firstLoad=false;}else{
      let selKey=(d.selected_libs||[]).join('|');
      if(selKey!==lastSel){renderLibs(d.libraries||[],d.selected_libs||[]);lastSel=selKey;}
      else{renderLibs(d.libraries||[],chosen());}
    }
});}
function start(full){if(!serviceEnabled){msg.textContent='服务已暂停，请先开启服务';return;}
  let libs=chosen();if(!libs.length){msg.textContent='请先勾选至少一个影视库';return;}
  fetch('/api/scan',{method:'POST',headers:{'Content-Type':'application/json'},
    body:JSON.stringify({full:!!full,libs:libs,force:document.getElementById('force').checked})})
  .then(r=>r.text()).then(x=>{msg.textContent=x;refresh();});}
function feedback(el,text,ok){el.textContent=text;el.title=text;el.className='feedback '+(ok?'ok':'err');}
function openAuthModal(){
  document.getElementById('authModal').classList.add('show');
  document.getElementById('authMsg').textContent='';
  document.getElementById('authOld').focus();
}
function closeAuthModal(){document.getElementById('authModal').classList.remove('show');}
document.getElementById('authModal').addEventListener('click',e=>{if(e.target.id==='authModal')closeAuthModal();});
function logout(){fetch('/api/logout',{method:'POST',headers:{'Content-Type':'application/json'},body:'{}'}).then(()=>location.reload());}
function saveAuth(){
  const oldp=document.getElementById('authOld').value;
  const u=document.getElementById('authUser').value.trim();
  const p=document.getElementById('authNew').value;
  const p2=document.getElementById('authNew2').value;
  if(p!==p2){feedback(authMsg,'两次输入的新密码不一致',false);return;}
  fetch('/api/auth',{method:'POST',headers:{'Content-Type':'application/json'},
    body:JSON.stringify({old_password:oldp,username:u,password:p})})
  .then(r=>r.json()).then(d=>{
    feedback(authMsg,d.msg,d.ok);
    if(d.ok){
      document.getElementById('authOld').value='';
      document.getElementById('authNew').value='';
      document.getElementById('authNew2').value='';
      closeAuthModal();
      refresh();
    }
  }).catch(()=>feedback(authMsg,'请求失败，请稍后重试',false));
}
function esc(s){return String(s||'').replace(/[&<>"]/g,c=>({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;'}[c]));}
const ST={running:'运行中',queued:'排队中',ok:'新弹幕',exists:'已有',skip:'跳过',miss:'未找到','no-title':'无片名'};
function renderTasks(d){
  lastStatus=d;
  qCount.textContent=d.queue_total||0;dCount.textContent=d.completed_total||0;
  let q=d.queue||[];
  queueList.innerHTML=q.length?q.map(t=>'<div class="taskrow" title="'+esc(t.name)+'"><span class="st '+(t.status==='running'?'run':'wait')+'">'+(t.status==='running'?'运行中':'排队中')+'</span>'+viaTag(t.via)+esc((t.lib?t.lib+' / ':'')+t.name)+'</div>').join(''):'<div class="empty">暂无待处理任务</div>';
  const rec=d.recent_ok||[];
  recentList.innerHTML=rec.length?rec.map(t=>'<div class="taskrow recentrow" title="'+esc(t.name)+'">'+stTag(t.status)+platTag(t.source)+viaTag(t.via)+'<span class="dname">'+esc((t.lib?t.lib+' / ':'')+t.name)+'</span>'+(t.count?'<span class="dcount">'+t.count+'条</span>':'')+'<span class="rowtime">'+esc(t.ts||'')+'</span></div>').join(''):'<div class="empty">暂无最近下载成功记录</div>';
  renderDone(d);
}
function stTag(s){return '<span class="st '+esc(s)+'">'+esc(ST[s]||s)+'</span>';}
const PLAT={bilibili:'B站',tencent:'腾讯',youku:'优酷',mgtv:'芒果',iqiyi:'爱奇艺',dandanplay:'弹弹play'};
function platTag(src){if(!src)return '';const k=String(src).split(':')[0];const label=PLAT[k];if(!label)return '';return '<span class="plattag '+esc(k)+'" title="弹幕来源：'+esc(label)+' ('+esc(src)+')">'+esc(label)+'</span>';}
function viaTag(v){if(!v||v==='API+扫盘'||v==='历史记录')return '';const c=v==='MoviePilot'?'mp':(v.indexOf('API')>=0?'api':(v.indexOf('实时')>=0?'watch':''));return '<span class="viatag '+c+'" title="发现渠道：'+esc(v)+'">'+esc(v)+'</span>';}
function renderDone(d){
  const el=document.getElementById('doneList');
  const st=el.scrollTop;
  const gs=d.done_groups||[];
  if(!gs.length){el.innerHTML='<div class="empty">暂无已完成记录</div>';return;}
  // 按影视库分组：先按当前飞牛影视库顺序，历史记录里已不存在的旧库排在后面
  const libs=[], cats={};
  const put=(name,g)=>{if(!cats[name]){cats[name]=[];libs.push(name);}cats[name].push(g);};
  const known=(d.libraries||[]).map(x=>x.name);
  known.forEach(n=>{gs.forEach(g=>{const ln=g.lib||'未归类';if(ln===n)put(ln,g);});});
  gs.forEach(g=>{const ln=g.lib||'未归类';if(!cats[ln])put(ln,g);});
  let html='';
  libs.forEach(lib=>{
    const list=cats[lib];
    let inner='';
    list.forEach(g=>{
      if(!g.has_ep){
        const e=(g.episodes||[])[0]||{};
        inner+='<div class="taskrow doneitem" title="'+esc(e.name||g.series)+'">'+stTag(e.status)+platTag(e.source)+viaTag(e.via)+'<span class="dname">'+esc(e.name||g.series)+'</span>'+(e.count?'<span class="dcount">'+e.count+'条</span>':'')+'<span class="rowtime">'+esc(e.ts||'')+'</span></div>';
        return;
      }
      const open=openGroups.has(g.key);
      const badge=g.ok===g.total?'<span class="st ok">已完成</span>':'<span class="st part">'+g.ok+'/'+g.total+' 成功</span>';
      const eps=(g.episodes||[]).map(e=>'<div class="eprow" title="'+esc(e.name)+'">'+stTag(e.status)+platTag(e.source)+viaTag(e.via)+'<span class="epname">'+esc(e.ep||e.name)+'</span>'+(e.count?'<span class="epmeta" style="margin-left:auto">'+e.count+' 条</span>':'')+'<span class="epmeta"'+(e.count?'':' style="margin-left:auto"')+'>'+esc(e.ts||'')+'</span></div>').join('');
      inner+='<div class="grp'+(open?' open':'')+'" data-key="'+esc(g.key)+'">'+
        '<div class="grphead" data-key="'+esc(g.key)+'"><span class="caret">▶</span>'+badge+
        '<span class="grpname">'+esc(g.series)+'</span>'+
        '<span class="grpmeta">'+g.total+' 集 · '+g.comments+' 条'+(g.latest_time?' · '+esc(g.latest_time):'')+'</span></div>'+
        '<div class="eps">'+eps+'</div></div>';
    });
    const epsTotal=list.reduce((a,g)=>a+g.total,0), cmt=list.reduce((a,g)=>a+g.comments,0);
    const collapsed=!openCats.has(lib);
    html+='<div class="cat'+(collapsed?' collapsed':'')+'" data-cat="'+esc(lib)+'">'+
      '<div class="cathead" data-cat="'+esc(lib)+'"><span class="caret">▶</span><span class="catname">'+esc(lib)+'</span>'+
      '<span class="catcount">'+list.length+' 部</span><span class="catmeta">'+epsTotal+' 集 · '+cmt+' 条</span></div>'+
      '<div class="catbody">'+inner+'</div></div>';
  });
  el.innerHTML=html;el.scrollTop=st;
}
document.getElementById('doneList').addEventListener('click',e=>{
  const ch=e.target.closest('.cathead');
  if(ch){const c=ch.dataset.cat;if(openCats.has(c))openCats.delete(c);else openCats.add(c);if(lastStatus)renderDone(lastStatus);return;}
  const h=e.target.closest('.grphead');if(!h)return;
  const k=h.dataset.key;
  if(openGroups.has(k))openGroups.delete(k);else openGroups.add(k);
  if(lastStatus)renderDone(lastStatus);
});
function saveWorkers(){
  const w=Math.max(1,Math.min(10,parseInt(workers.value,10)||3));
  workers.value=w;
  fetch('/api/config',{method:'POST',headers:{'Content-Type':'application/json'},
    body:JSON.stringify({workers:w})})
  .then(r=>r.json()).then(d=>{feedback(workersMsg,d.msg,d.ok);refresh();});
}
function syncLibs(){feedback(libMsg,'正在同步飞牛影视库…',true);
  fetch('/api/sync_libs',{method:'POST',headers:{'Content-Type':'application/json'},body:'{}'})
  .then(r=>r.json()).then(d=>{feedback(libMsg,d.msg,d.ok);refresh();})
  .catch(e=>feedback(libMsg,'同步失败：'+e,false));}
function saveLibs(){fetch('/api/config',{method:'POST',headers:{'Content-Type':'application/json'},
  body:JSON.stringify({selected_libs:chosen(),dir_overrides:collectDirOverrides(),workers:Math.max(1,Math.min(10,parseInt(workers.value,10)||3))})})
  .then(r=>r.json()).then(d=>{feedback(libMsg,d.msg,d.ok);refresh();});}
function styleBody(){return {area:document.getElementById('area').value,
  speed:+document.getElementById('speed').value,font_size:+document.getElementById('font_size').value,
  opacity:+document.getElementById('opacity').value,duration:+document.getElementById('duration').value};}
function saveStyle(restyle){let libs=chosen();
  if(restyle&&!libs.length){msg.textContent='请先勾选要应用的影视库';return;}
  fetch('/api/config',{method:'POST',headers:{'Content-Type':'application/json'},
    body:JSON.stringify({selected_libs:libs,ass:styleBody(),restyle:!!restyle})})
  .then(r=>r.json()).then(d=>{feedback(libMsg,d.msg,d.ok);refresh();});}
function saveCfg(){fetch('/api/config',{method:'POST',headers:{'Content-Type':'application/json'},
  body:JSON.stringify({app_id:appid.value.trim(),app_secret:appsecret.value.trim()})})
  .then(r=>r.json()).then(d=>{feedback(cfgMsg,d.msg,d.ok);appid.value=appid.value.trim();refresh();});}
function saveHashMatch(){
  const on=document.getElementById('hashMatch').checked;
  feedback(hashMsg,'正在保存哈希匹配开关…',true);
  fetch('/api/config',{method:'POST',headers:{'Content-Type':'application/json'},
    body:JSON.stringify({hash_match:on})})
  .then(r=>r.json()).then(d=>{feedback(hashMsg,d.msg,d.ok);refresh();})
  .catch(()=>feedback(hashMsg,'请求失败，请稍后重试',false));
}
function saveMoviePilot(testOnly){
  feedback(mpMsg,testOnly?'正在连接 MoviePilot 并检测整理记录…':'正在保存并检测 MoviePilot…',true);
  fetch('/api/moviepilot',{method:'POST',headers:{'Content-Type':'application/json'},
    body:JSON.stringify({base:mpBase.value.trim(),api_key:mpKey.value.trim(),test_only:!!testOnly})})
  .then(r=>r.json()).then(d=>{
    feedback(mpMsg,d.msg,d.ok);
    if(d.ok&&!testOnly){mpKey.value='';mpKey.placeholder='已保存，留空则沿用';}
    refresh();
  }).catch(e=>feedback(mpMsg,'请求失败：'+e,false));
}
function testFnosApi(){
  feedback(apiMsg,'正在登录并获取飞牛 API…',true);
  fetch('/api/fnos_api',{method:'POST',headers:{'Content-Type':'application/json'},
    body:JSON.stringify({base:fnosBase.value.trim(),username:fnosUser.value.trim(),password:fnosPass.value})})
  .then(r=>r.json()).then(d=>feedback(apiMsg,d.msg,d.ok))
  .catch(e=>feedback(apiMsg,'请求失败：'+e,false));
}
function doFnos(){feedback(fnosMsg,'正在连接飞牛影视…',true);
  fetch('/api/fnos',{method:'POST',headers:{'Content-Type':'application/json'},
    body:JSON.stringify({base:fnosBase.value.trim(),username:fnosUser.value.trim(),password:fnosPass.value})})
  .then(r=>r.json()).then(d=>{feedback(fnosMsg,d.msg,d.ok);if(d.ok){fnosPass.value='';fnosPass.placeholder='已保存，留空则沿用';refresh();}});}
refresh();setInterval(refresh,4000);
</script></body></html>"""
            self._send(html_page)

        def do_POST(self):
            length = int(self.headers.get("Content-Length", 0))
            body = self.rfile.read(length).decode("utf-8", "replace") if length else "{}"
            if self.path == "/api/login":
                try:
                    d = json.loads(body)
                except Exception:
                    d = {}
                if auth_check(cfg, d.get("username"), d.get("password")):
                    sid = new_auth_session()
                    ck = "%s=%s; Path=/; HttpOnly; SameSite=Lax; Max-Age=%d" % (AUTH_COOKIE, sid, AUTH_TTL)
                    self._send(json.dumps({"ok": True, "msg": "登录成功"}, ensure_ascii=False),
                               "application/json; charset=utf-8", extra={"Set-Cookie": ck})
                else:
                    self._send(json.dumps({"ok": False, "msg": "账号或密码错误，请重新输入"},
                                          ensure_ascii=False), "application/json; charset=utf-8", 401)
                return
            if not self._authed():
                self._deny()
                return
            if self.path == "/api/logout":
                sid = ""
                for part in self.headers.get("Cookie", "").split(";"):
                    k, _, v = part.strip().partition("=")
                    if k == AUTH_COOKIE:
                        sid = v.strip().strip('"')
                        break
                with AUTH_LOCK:
                    AUTH_SESSIONS.pop(sid, None)
                ck = "%s=; Path=/; HttpOnly; SameSite=Lax; Max-Age=0" % AUTH_COOKIE
                self._send(json.dumps({"ok": True, "msg": "已退出登录"}, ensure_ascii=False),
                           "application/json; charset=utf-8", extra={"Set-Cookie": ck})
                return
            if self.path == "/api/auth":
                try:
                    d = json.loads(body)
                except Exception:
                    d = {}
                a = cfg.get("auth") or {}
                old_pwd = d.get("old_password") or ""
                if not hmac.compare_digest(auth_hash(old_pwd), str(a.get("password_hash") or "")):
                    self._send(json.dumps({"ok": False, "msg": "当前密码不正确"}, ensure_ascii=False),
                               "application/json; charset=utf-8")
                    return
                new_user = str(d.get("username") or a.get("username") or "").strip()
                new_pwd = d.get("password") or ""
                if len(new_user) < 2:
                    self._send(json.dumps({"ok": False, "msg": "新账号至少 2 个字符"}, ensure_ascii=False),
                               "application/json; charset=utf-8")
                    return
                if len(new_pwd) < 3:
                    self._send(json.dumps({"ok": False, "msg": "新密码至少 3 位"}, ensure_ascii=False),
                               "application/json; charset=utf-8")
                    return
                a["username"] = new_user
                a["password_hash"] = auth_hash(new_pwd)
                cfg["auth"] = a
                save_config(CONFIG_PATH, cfg)
                log("登录账号已更新：" + new_user)
                self._send(json.dumps({"ok": True, "msg": "账号密码已更新，当前登录保持有效"},
                                      ensure_ascii=False), "application/json; charset=utf-8")
                return
            if self.path == "/api/service":
                try:
                    d = json.loads(body)
                    enabled = bool(d.get("enabled"))
                except Exception:
                    self._send("参数错误", "text/plain; charset=utf-8", 400)
                    return
                cfg["service_enabled"] = enabled
                save_config(CONFIG_PATH, cfg)
                if not enabled:
                    SCAN_STOP.set()
                    log("服务已暂停（后台扫描将中止）")
                    self._send("服务已暂停", "text/plain; charset=utf-8")
                else:
                    SCAN_STOP.clear()
                    log("服务已开启")
                    def bg():
                        with SCAN_LOCK:
                            pass
                        SCAN_STOP.clear()
                        run_scan(cfg, cache, recent_days=cfg.get("recent_days", 7))
                    threading.Thread(target=bg, daemon=True).start()
                    self._send("服务已开启，开始增量扫描", "text/plain; charset=utf-8")
                return
            if self.path == "/api/fnos":
                try:
                    d = json.loads(body)
                except Exception:
                    d = {}
                base = str(d.get("base", "")).strip()
                user = str(d.get("username", "")).strip()
                pwd = d.get("password", "")
                old = cfg.get("fnos") or {}
                if not pwd and old.get("password"):
                    pwd = old["password"]
                if not base or not user or not pwd:
                    self._send(json.dumps({"ok": False, "msg": "请填写完整的飞牛地址、账号和密码"},
                                          ensure_ascii=False), "application/json; charset=utf-8")
                    return
                ok, msg, mapping, token = fnos_connect(base, user, pwd, cfg=cfg)
                fn = cfg.setdefault("fnos", {})
                fn.update({"base": base, "username": user, "password": pwd, "connected": ok})
                if ok:
                    fn["token"] = token
                    fn["last_login"] = time.strftime("%Y-%m-%d %H:%M:%S")
                    cfg["libraries"] = mapping
                    cfg["selected_libs"] = list(mapping.keys())
                    log("飞牛影视连接成功：%s（%d 个影视库）" % (base, len(mapping)))
                else:
                    log("飞牛影视登录失败：%s" % msg)
                save_config(CONFIG_PATH, cfg)
                self._send(json.dumps({"ok": ok, "msg": msg, "libraries": mapping},
                                      ensure_ascii=False), "application/json; charset=utf-8")
                return
            if self.path == "/api/fnos_api":
                try:
                    d = json.loads(body)
                except Exception:
                    d = {}
                fn = cfg.setdefault("fnos", {})
                base = str(d.get("base") or fn.get("base") or "").strip()
                user = str(d.get("username") or fn.get("username") or "").strip()
                pwd = d.get("password") or fn.get("password") or ""
                if not base or not user or not pwd:
                    self._send(json.dumps({"ok": False, "msg": "请先填写飞牛地址、账号和密码并登录"},
                                          ensure_ascii=False), "application/json; charset=utf-8")
                    return
                if not base.startswith(("http://", "https://")):
                    base = "http://" + base
                if not fn.get("token") or fn.get("base") != base or fn.get("username") != user or fn.get("password") != pwd:
                    ok, msg, _mapping, token = fnos_connect(base, user, pwd, cfg=cfg)
                    if not ok:
                        self._send(json.dumps({"ok": False, "msg": "登录失败：%s" % msg},
                                              ensure_ascii=False), "application/json; charset=utf-8")
                        return
                    fn.update({"base": base, "username": user, "password": pwd, "token": token,
                               "connected": True, "last_login": time.strftime("%Y-%m-%d %H:%M:%S")})
                    save_config(CONFIG_PATH, cfg)
                j, err = fnos_api_get(cfg, "POST", "/v/api/v1/item/list", {"page": 1, "page_size": 500})
                if not j:
                    self._send(json.dumps({"ok": False, "msg": "登录成功，但飞牛 API 不可用：%s" % err},
                                          ensure_ascii=False), "application/json; charset=utf-8")
                    return
                data = j.get("data") or {}
                items = data.get("list") or []
                total = int(data.get("total") or len(items))
                tv = sum(1 for x in items if str(x.get("type") or "") == "TV")
                mv = sum(1 for x in items if str(x.get("type") or "") == "Movie")
                days = int(cfg.get("recent_days", 7) or 7)
                names = list((cfg.get("libraries") or {}).keys())
                all_files, e_all = fnos_discover(cfg, names, None)
                recent_files, _ = fnos_discover(cfg, names, days)
                if all_files is None:
                    self._send(json.dumps({"ok": False, "msg": "飞牛 API 异常：%s" % e_all},
                                          ensure_ascii=False), "application/json; charset=utf-8")
                    return
                msg = ("飞牛 API 可用：读取到 %d 个条目（电视剧 %d / 电影 %d），%d 个本地视频文件，其中最近 %d 天入库 %d 个" % (
                    total, tv, mv, len(all_files), days, len(recent_files or [])))
                log("检测飞牛 API：" + msg)
                self._send(json.dumps({"ok": True, "msg": msg, "items": total, "files": len(all_files),
                                       "recent": len(recent_files or [])},
                                      ensure_ascii=False), "application/json; charset=utf-8")
                return
            if self.path == "/api/moviepilot":
                try:
                    d = json.loads(body)
                except Exception:
                    d = {}
                mp = cfg.setdefault("moviepilot", {})
                base = str(d.get("base") if d.get("base") is not None else mp.get("base") or "").strip()
                key = str(d.get("api_key") if d.get("api_key") is not None else mp.get("api_key") or "").strip()
                if base and not base.startswith(("http://", "https://")):
                    base = "http://" + base
                test_only = bool(d.get("test_only"))
                if not test_only:
                    mp.update({"base": base, "api_key": key})
                    save_config(CONFIG_PATH, cfg)
                if not base or not key:
                    if not test_only:
                        mp["connected"] = False
                        mp["last_msg"] = ""
                        save_config(CONFIG_PATH, cfg)
                    self._send(json.dumps({"ok": False, "msg": "请填写 MoviePilot 地址和 API Key"},
                                          ensure_ascii=False), "application/json; charset=utf-8")
                    return
                j, err = moviepilot_call(cfg, "/api/v1/history/transfer", {"page": 1, "count": 1, "status": "true"})
                if not j:
                    msg = "连接失败：" + err
                    if not test_only:
                        mp["connected"] = False
                        mp["last_msg"] = msg
                        save_config(CONFIG_PATH, cfg)
                    self._send(json.dumps({"ok": False, "msg": msg}, ensure_ascii=False),
                               "application/json; charset=utf-8")
                    return
                total = int((j.get("data") or {}).get("total") or 0)
                days = int(cfg.get("recent_days", 7) or 7)
                names, _ = resolve_libs(cfg, None)
                paths, _e = moviepilot_discover(cfg, names, days)
                all_paths, _e2 = moviepilot_discover(cfg, names, None)
                msg = ("MoviePilot 连接成功：整理成功记录 %d 条，媒体库中可读取 %d 个视频，最近 %d 天 %d 个" % (
                    total, len(all_paths or []), days, len(paths or [])))
                mp["connected"] = True
                mp["last_msg"] = msg
                mp["last_test"] = time.strftime("%Y-%m-%d %H:%M:%S")
                save_config(CONFIG_PATH, cfg)
                log("检测 MoviePilot：" + msg)
                self._send(json.dumps({"ok": True, "msg": msg, "total": total,
                                       "files": len(all_paths or []), "recent": len(paths or [])},
                                      ensure_ascii=False), "application/json; charset=utf-8")
                return
            if self.path == "/api/sync_libs":
                res = sync_fnos_libraries(cfg, force=True, reason="manual")
                if res.get("ok"):
                    stat_cache["ts"] = 0.0
                self._send(json.dumps(res, ensure_ascii=False), "application/json; charset=utf-8")
                return
            if not cfg.get("service_enabled", True) and self.path == "/api/scan":
                self._send("服务已暂停，请先在顶部开启服务", "text/plain; charset=utf-8")
                return
            if self.path == "/api/scan":
                try:
                    d = json.loads(body)
                except Exception:
                    d = {}
                full, force = bool(d.get("full")), bool(d.get("force"))
                libs = d.get("libs")
                names, dirs = resolve_libs(cfg, libs)
                if not dirs:
                    self._send("未选择影视库", "text/plain; charset=utf-8")
                    return
                days = None if full else cfg.get("recent_days", 7)
                def bg():
                    SCAN_STOP.set()          # 中断正在进行的旧扫描（含定时增量扫描）
                    with SCAN_LOCK:          # 等旧扫描退出后按新选择开始
                        pass
                    SCAN_STOP.clear()
                    run_scan(cfg, cache, recent_days=days, libs=libs, force=force)
                threading.Thread(target=bg, daemon=True).start()
                prefix = "已切换任务，正在启动" if state["running"] else "已启动下载"
                self._send("%s（%s）" % (prefix, "、".join(names)), "text/plain; charset=utf-8")
                return
            if self.path == "/api/restyle":
                if state["restyle_running"]:
                    self._send("重排已在进行中", "text/plain; charset=utf-8")
                    return
                try:
                    libs = json.loads(body).get("libs")
                except Exception:
                    libs = None
                names, dirs = resolve_libs(cfg, libs)
                if not dirs:
                    self._send("未选择影视库", "text/plain; charset=utf-8")
                    return
                def bg():
                    state["restyle_running"] = True
                    try:
                        restyle_libraries(cfg, libs)
                    finally:
                        state["restyle_running"] = False
                threading.Thread(target=bg, daemon=True).start()
                self._send("已开始重排（%s）" % "、".join(names), "text/plain; charset=utf-8")
                return
            if self.path == "/api/config":
                try:
                    d = json.loads(body)
                    msg = []
                    ok = True
                    if "selected_libs" in d and isinstance(d["selected_libs"], list):
                        cfg["selected_libs"] = d["selected_libs"]
                        msg.append("已保存所选影视库（%s），定时扫描立即按此生效" % (", ".join(d["selected_libs"]) or "无"))
                    if "workers" in d:
                        try:
                            w = max(1, min(MAX_WORKERS, int(float(d["workers"]))))
                        except (ValueError, TypeError):
                            w = worker_limit(cfg)
                        cfg["workers"] = w
                        wake_slots()
                        msg.append("并发下载数=%d" % w)
                    if "dir_overrides" in d and isinstance(d["dir_overrides"], dict):
                        fnos_map = cfg.get("lib_fnos") or {}
                        libs_map = cfg.get("libraries") or {}
                        clean, errs = {}, []
                        for raw_name, raw_path in d["dir_overrides"].items():
                            name = str(raw_name)
                            if name not in libs_map and name not in fnos_map:
                                errs.append("未知影视库 %s" % name)
                                continue
                            path = str(raw_path or "").strip()
                            if path:
                                path = os.path.normpath(path)
                                if not path.startswith("/") or not os.path.isdir(path):
                                    errs.append("%s 的目录不存在：%s" % (name, path))
                                    continue
                                fn_p = os.path.normpath(fnos_map.get(name) or "") if fnos_map.get(name) else ""
                                if fn_p and fn_p == path:
                                    path = ""   # 与飞牛原始目录相同：视为未覆盖
                            clean[name] = path
                        if errs:
                            ok = False
                            msg.append("本地目录未保存：" + "；".join(errs))
                        else:
                            ov = cfg.setdefault("lib_override", {})
                            libs_map = cfg.setdefault("libraries", {})
                            changed_dirs = False
                            for name, path in clean.items():
                                if path:
                                    if ov.get(name) != path or libs_map.get(name) != path:
                                        changed_dirs = True
                                    ov[name] = path
                                    libs_map[name] = path
                                    msg.append("「%s」本地目录=%s" % (name, path))
                                    log("设置影视库本地目录：%s -> %s" % (name, path))
                                else:
                                    base = fnos_map.get(name) or libs_map.get(name) or ""
                                    if name in ov:
                                        ov.pop(name, None)
                                        changed_dirs = True
                                    if base and libs_map.get(name) != base:
                                        libs_map[name] = base
                                        changed_dirs = True
                                    msg.append("「%s」已恢复飞牛目录%s" % (name, ("：" + base) if base else ""))
                                    log("恢复影视库飞牛目录：%s -> %s" % (name, base))
                            if changed_dirs:
                                stat_cache["ts"] = 0.0
                    if "scan_mode" in d:
                        m = normalize_scan_mode(d.get("scan_mode"))
                        old_m = normalize_scan_mode(cfg.get("scan_mode"))
                        cfg["scan_mode"] = m
                        cfg["service_enabled"] = cfg.get("service_enabled", True)
                        msg.append("扫盘方式=%s%s" % (
                            "实时监控" if m == "realtime" else "定时扫描",
                            "（切换后自动补扫一轮并开始监听所选影视库）" if m == "realtime" and m != old_m else ""))
                    if "scan_interval_min" in d:
                        try:
                            v = int(round(float(d["scan_interval_min"])))
                        except (ValueError, TypeError):
                            v = None
                        if v is None:
                            msg.append("定时间隔无效，保持 %s" % format_interval(scan_interval_min(cfg)))
                        else:
                            v = max(1, min(10080, v))
                            cfg["scan_interval_min"] = v
                            msg.append("定时间隔=%s" % format_interval(v))
                    if "ass" in d and isinstance(d["ass"], dict):
                        a = cfg.setdefault("ass", {})
                        for k in ("max_lines", "speed", "font_size", "opacity", "duration"):
                            if k in d["ass"]:
                                try:
                                    v = float(d["ass"][k])
                                except (ValueError, TypeError):
                                    continue
                                if k == "max_lines":
                                    a[k] = max(1, min(30, int(v)))
                                elif k == "speed":
                                    a[k] = max(40, min(800, v))
                                elif k == "font_size":
                                    a[k] = max(18, min(80, int(v)))
                                elif k == "opacity":
                                    a[k] = max(0.2, min(1.0, v))
                                elif k == "duration":
                                    a[k] = max(2, min(20, v))
                        if "area" in d["ass"]:
                            a["area"] = normalize_area(d["ass"]["area"])
                        msg.append("显示区域=%s 速度=%s" % (
                            AREA_NAMES.get(normalize_area(a.get("area")), "全屏"), a.get("speed")))
                    if "hash_match" in d:
                        cfg["hash_match"] = bool(d["hash_match"])
                        dd = cfg.get("dandanplay") or {}
                        if cfg["hash_match"]:
                            msg.append("哈希精确匹配=开（对新下载生效%s）" %
                                       ("" if dd.get("enabled") else "；需先填写弹弹play凭证"))
                        else:
                            msg.append("哈希精确匹配=关")
                    if "app_id" in d or "app_secret" in d:
                        dd = cfg.setdefault("dandanplay", {})
                        dd["app_id"] = d.get("app_id", dd.get("app_id", "")).strip()
                        dd["app_secret"] = d.get("app_secret", dd.get("app_secret", "")).strip()
                        ok, verify_msg = dandan_verify(dd)
                        dd["enabled"] = ok
                        META.clear()
                        with CACHE_LOCK:
                            for k in list(cache.keys()):
                                if k.startswith("@") or (isinstance(cache[k], dict) and cache[k].get("miss")):
                                    del cache[k]
                            save_cache(cfg["cache_file"], cache)
                        msg.append(verify_msg)
                        log("弹弹play凭证校验：%s" % verify_msg)
                    save_config(CONFIG_PATH, cfg)
                    if d.get("restyle") and not state["restyle_running"]:
                        libs = d.get("selected_libs", cfg.get("selected_libs"))
                        def bg():
                            state["restyle_running"] = True
                            try:
                                restyle_libraries(cfg, libs)
                            finally:
                                state["restyle_running"] = False
                        threading.Thread(target=bg, daemon=True).start()
                        msg.append("已在后台重排已有弹幕")
                    self._send(json.dumps({"ok": ok, "msg": "；".join(msg) or "已保存"},
                                          ensure_ascii=False), "application/json; charset=utf-8")
                except Exception as e:
                    self._send(json.dumps({"ok": False, "msg": "错误: %s" % e},
                                          ensure_ascii=False), "application/json; charset=utf-8")
                return
            self._send("Not found", "text/plain; charset=utf-8", 404)
    return Handler


# ---------------------------------------------------------------- CLI ----

_APP_DIR = os.path.dirname(os.path.abspath(__file__))
_DEFAULT = "/config/config.json" if os.path.isdir("/config") else os.path.join(_APP_DIR, "config.json")
CONFIG_PATH = _DEFAULT


def main():
    global CONFIG_PATH, META
    ap = argparse.ArgumentParser(description="飞牛影视独立弹幕下载器")
    ap.add_argument("--config", default=CONFIG_PATH)
    ap.add_argument("--scan", action="store_true", help="扫描媒体目录批量下载")
    ap.add_argument("--limit", type=int, default=None, help="只处理前 N 个视频")
    ap.add_argument("--force", action="store_true", help="忽略缓存重新下载")
    ap.add_argument("--file", help="处理单个视频文件")
    ap.add_argument("--title", help="按片名手动下载（配合 --ep / --out）")
    ap.add_argument("--ep", type=int, default=None)
    ap.add_argument("--movie", action="store_true")
    ap.add_argument("--out", help="手动下载输出 ASS 路径")
    ap.add_argument("--daemon", action="store_true", help="常驻定时增量扫描")
    ap.add_argument("--interval", type=int, default=3600, help="定时扫描间隔（秒）")
    ap.add_argument("--web", help="Web 管理地址，如 0.0.0.0:8099")
    ap.add_argument("--media-dir", action="append", help="覆盖配置中的媒体目录")
    ap.add_argument("--lib", action="append", help="只处理指定影视库（可重复，如 --lib 电影 --lib 动漫；all 表示全部）")
    ap.add_argument("--restyle", action="store_true", help="按当前行数/速度重排所选库中已有 ASS 弹幕")
    ap.add_argument("--recent-days", type=int, default=None, help="只扫描最近 N 天新增的视频")
    ap.add_argument("--status", action="store_true")
    args = ap.parse_args()

    CONFIG_PATH = os.path.abspath(args.config)
    fresh_cfg = not os.path.isfile(CONFIG_PATH)
    if fresh_cfg:
        # 首次部署（如新设备的 docker compose）：自动从镜像内置模板创建可持久化的配置文件
        tpl = os.path.join(_APP_DIR, "config.json")
        cfg = load_config(tpl) if os.path.isfile(tpl) and os.path.abspath(tpl) != CONFIG_PATH else {}
        log("未找到配置文件，已从模板初始化：%s" % CONFIG_PATH)
    else:
        cfg = load_config(CONFIG_PATH)
    ass_d = cfg.setdefault("ass", {})
    ass_d["area"] = normalize_area(ass_d.get("area", "full"))
    cfg.setdefault("moviepilot", {"base": "", "api_key": ""})
    try:
        cfg["workers"] = max(1, min(MAX_WORKERS, int(cfg.get("workers", 3))))
    except (ValueError, TypeError):
        cfg["workers"] = 3
    if args.media_dir:
        cfg["media_dirs"] = args.media_dir
        cfg["libraries"] = {"自定义": args.media_dir[0]}
    os.makedirs(os.path.dirname(os.path.abspath(cfg["cache_file"])), exist_ok=True)
    cache = load_cache(cfg["cache_file"])
    META = {k[1:]: v for k, v in cache.items() if k.startswith("@")}
    ch1 = init_scan_settings(cfg, args.interval if args.daemon else None)
    ch2 = init_lib_fields(cfg)
    ch3 = ensure_auth(cfg)
    if ch1 or ch2 or ch3 or fresh_cfg:
        save_config(CONFIG_PATH, cfg)
    restore_done(cache, cfg)

    if args.status:
        items = [v for k, v in cache.items() if not k.startswith("@") and isinstance(v, dict)]
        files = [v for v in items if v.get("ass") and os.path.isfile(v["ass"])]
        print("已生成 ASS: %d, 缓存条目: %d, 弹幕总数: %d" % (
            len(files), len(items), sum(v.get("count", 0) for v in items)))
        return
    if args.title:
        meta = {"title": args.title, "episode": args.ep, "season": 1, "year": None, "is_movie": args.movie or args.ep is None}
        comments, src = [], ""
        for name in cfg.get("sources", []):
            comments, src = FETCHERS[name](meta, cfg)
            if len(comments) >= cfg.get("min_comments", 10):
                break
        if not comments:
            print("未找到弹幕")
            return 1
        content, cnt = build_ass(comments, cfg)
        out = args.out or os.path.join(os.path.dirname(cfg["cache_file"]), "download_" + args.title + ".ass")
        with open(out, "w", encoding="utf-8-sig") as f:
            f.write(content)
        print("生成 %d 条弹幕 -> %s (来源 %s)" % (cnt, out, src))
        return
    if args.file:
        status, cnt = process_video(args.file, cfg, cache, force=args.force)
        save_cache(cfg["cache_file"], cache)
        print("结果:", status, cnt)
        return

    state = WEB_STATE
    if args.web:
        host, port = args.web.split(":")
        srv = http.server.ThreadingHTTPServer((host, int(port)), make_handler(cfg, cache, state))
        log("Web 管理界面已启动: http://%s:%s" % (host, port))
        threading.Thread(target=srv.serve_forever, daemon=True).start()

    if args.restyle:
        restyle_libraries(cfg, args.lib)
        if not (args.scan or args.daemon):
            return

    if args.scan or args.daemon:
        days = args.recent_days if args.recent_days is not None else (cfg.get("recent_days", 7) if args.daemon else None)
        if not args.daemon:
            if cfg.get("service_enabled", True):
                run_scan(cfg, cache, limit=args.limit, force=args.force, recent_days=days, libs=args.lib)
            else:
                log("服务已暂停，跳过扫描")
            return
        last_scan = 0.0
        last_mode = None
        paused_logged = False
        while True:
            if not cfg.get("service_enabled", True):
                if not paused_logged:
                    log("服务已暂停，跳过定时/实时扫描（开启后恢复）")
                    paused_logged = True
                WATCH_STATE["active"] = False
                last_scan = 0.0
                last_mode = None
                time.sleep(1.0)
                continue
            paused_logged = False
            mode = normalize_scan_mode(cfg.get("scan_mode"))
            if mode == "realtime":
                if last_mode != "realtime":
                    log("已切换为实时监控模式，先补扫一轮增量...")
                    run_scan(cfg, cache, recent_days=days)
                    last_scan = time.time()
                last_mode = "realtime"
                watch_loop(cfg, cache)      # 阻塞直到服务暂停或切回定时模式
                continue
            last_mode = "interval"
            interval = scan_interval_min(cfg) * 60.0
            now = time.time()
            if last_scan == 0.0 or now - last_scan >= interval:
                run_scan(cfg, cache, recent_days=days)
                last_scan = time.time()
            else:
                time.sleep(1.0)
    elif args.web:
        log("仅 Web 模式运行，等待请求...")
        try:
            while True:
                time.sleep(3600)
        except KeyboardInterrupt:
            pass
    else:
        ap.print_help()


if __name__ == "__main__":
    sys.exit(main() or 0)

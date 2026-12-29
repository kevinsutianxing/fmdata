"""Recipe-based on-demand data fetching with proxy support."""
import json
import threading
import uuid
import logging
import os
import re
import shlex
import subprocess
import sys
import time
from datetime import datetime
from pathlib import Path

import pandas as pd

from fmdata.config import (STORE_DIR, EM_API_KEY, SW_MCP_URL, SW_MCP_CODE,
                           WESTOCK_MCP_URL)

logger = logging.getLogger("fmdata.recipe_fetcher")

# ---- Agent script allowlist ----
# Only these scripts can be executed by agent recipes.
# Maps script alias → absolute path.
AGENT_SCRIPT_ALLOWLIST = {
    "fetch_cboe_historical": str(Path(STORE_DIR) / "scripts/fetch_cboe_historical.py"),
    "fetch_trading_calendar": str(Path(STORE_DIR) / "scripts/fetch_trading_calendar.py"),
    "fetch_dxy_index": str(Path(STORE_DIR) / "scripts/fetch_dxy_index.py"),
    "fetch_us_equity_kline_westock": str(Path(STORE_DIR).parent / "scripts/fetch_us_equity_kline_westock.py"),
    "fmdata_gvrm_prices": "/data/fmdata/scripts/fmdata_gvrm_prices.py",
    "fmdata_gvrm_north": "/data/fmdata/scripts/fmdata_gvrm_north.py",
    "refresh_sw_daily_full": "/home/ubuntu/fmdata/scripts/refresh_sw_daily_full.py",
    "sync_gfclaw": "/data/gfclaw/scripts/sync_locked.py",
    "refresh_sw_fundamentals": "/home/ubuntu/fmdata/scripts/refresh_sw_fundamentals.py",
    "refresh_sw_fund_flow": "/home/ubuntu/fmdata/scripts/refresh_sw_fund_flow.py",
    "compute_tech_signals": "/home/ubuntu/fmdata/scripts/compute_tech_signals.py",
    "compute_factor_matrix": "/home/ubuntu/fmdata/scripts/compute_factor_matrix.py",
    "compute_industry_median": "/home/ubuntu/fmdata/scripts/compute_industry_median.py",
    "compute_macro_monthly": "/home/ubuntu/fmdata/scripts/compute_macro_monthly.py",
    "refresh_etf_daily": "/home/ubuntu/fmdata/scripts/refresh_etf_daily.py",
    "refresh_etf_data_collection": "/home/ubuntu/fmdata/scripts/refresh_etf_daily.py",
    "refresh_etf_monthly": "/home/ubuntu/fmdata/scripts/refresh_etf_monthly.py",
    "fetch_spot_snapshot_westock": "/home/ubuntu/fmdata/store/scripts/fetch_spot_snapshot_westock.py",
    "fetch_gfclaw_macro": "/home/ubuntu/fmdata/store/scripts/fetch_gfclaw_macro.py",
    "fetch_gfclaw_financial": "/home/ubuntu/fmdata/store/scripts/fetch_gfclaw_financial.py",
    "fetch_actual_financials": "/home/ubuntu/fmdata/store/scripts/fetch_actual_financials.py",
    "fetch_active_fund_list": "/home/ubuntu/fmdata/store/scripts/fetch_active_fund_list.py",
    "refresh_consensus": "/home/ubuntu/fmdata/store/scripts/refresh_consensus.py",
    "compute_factors": "/home/ubuntu/claude-workspace/industry_rotation/compute_factors.py",
    # cjpy (长江金工/天软 TS-OPI) 数据源
    "fetch_cjpy": "/home/ubuntu/fmdata/scripts/fetch_cjpy.py",
    # 半年报追踪 (快报+预告+Q2拆解+同比/环比)
    "fetch_fund_nav": "/home/ubuntu/fmdata/store/scripts/fetch_fund_nav.py",
    "fetch_reit_dev_invest": "/home/ubuntu/fmdata/store/scripts/fetch_reit_dev_invest.py",
    # Alpha Vantage 美股盈利 (2026-11-07, 免费档25次/天全局配额, 3组轮转)
    "fetch_av_earnings": "/home/ubuntu/fmdata/store/scripts/fetch_av_earnings.py",
    # FMP /stable 三件: 财报日历/分析师预估/季度三表 (2026-11-07, 免费档250/天)
    "fetch_fmp": "/home/ubuntu/fmdata/store/scripts/fetch_fmp.py",
    # HK 日线增量 00700/09988(ifzq 主源+westock bfq 备源,2026-11-09 迁出 tushare hk_daily 配额)
    "fetch_hk_daily_incremental": "/home/ubuntu/fmdata/scripts/fetch_hk_daily_incremental.py",
    "fetch_etf_flows": "/home/ubuntu/fmdata/store/scripts/fetch_etf_flows.py",
    # 海外美股快照 (eastmoney push2his + QG 代理池)
    "fetch_us_stock_spot": "/home/ubuntu/fmdata/store/scripts/fetch_us_stock_spot.py",
    # CSI300 指数增强回测数据 (tushare, 半年分页 / 逐只 adj_factor)
    "fetch_index_weight_000300": "/home/ubuntu/fmdata/store/scripts/fetch_index_weight_000300.py",
    "fetch_index_weight_hs300_zz500": "/home/ubuntu/fmdata/store/scripts/fetch_index_weight_hs300_zz500.py",
    "fetch_adj_factor_csi300": "/home/ubuntu/fmdata/store/scripts/fetch_adj_factor_csi300.py",
    "fetch_report_rc_monthly": "/home/ubuntu/fmdata/store/scripts/fetch_report_rc_monthly.py",
    # 申万行业 PIT 映射 (tushare index_classify+index_member, monthly): 业绩披露行业归属用
    # 2026-11-25 补登记——治理 monthly(1~3 日) 唯一刷新路径自 2026-07 起每轮 502，数据停在 07-07
    "fetch_sw_industry_pts": "/home/ubuntu/fmdata/store/scripts/fetch_sw_industry_pts.py",
    "fetch_daily_window": "/home/ubuntu/fmdata/store/scripts/fetch_daily_window.py",
    "fetch_suspend_d_increment": "/home/ubuntu/fmdata/store/scripts/fetch_suspend_d_increment.py",
    # 分析师一致预期因子表 (本地 analyst_consensus/panel/snapshots + daily-matrix)
    "build_consensus_factors": "/home/ubuntu/fmdata/store/scripts/build_consensus_factors.py",
    # 统一因子库 (2026-09-14): 四源目录 + 单入口查询门面
    "build_factor_catalog": "/home/ubuntu/fmdata/store/scripts/build_factor_catalog.py",
    "factor_query": "/home/ubuntu/fmdata/store/scripts/factor_query.py",
    # 中证800 (000906) 指数权重 (tushare index_weight, 半年分页, 镜像 000300)
    "fetch_index_weight_000906": "/home/ubuntu/fmdata/store/scripts/fetch_index_weight_000906.py",
    # CSI1000/500 historical index weights
    "fetch_index_weight_000852_full": "/home/ubuntu/fmdata/store/scripts/fetch_index_weight_000852.py",
    "fetch_index_weight_000905_full": "/home/ubuntu/fmdata/store/scripts/fetch_index_weight_000905.py",
    "ingest_wind_index_daily": "/home/ubuntu/fmdata/store/scripts/ingest_wind_index_daily.py",
    "fetch_cb_cashflows_pit": "/home/ubuntu/fmdata/scripts/fetch_cb_cashflows_pit.py",
    "fetch_cb_stock_fundamentals_pit": "/home/ubuntu/fmdata/scripts/fetch_cb_stock_fundamentals_pit.py",
    "fetch_cb_stock_daily": "/home/ubuntu/fmdata/scripts/fetch_cb_stock_daily.py",
    # global-volatility-risk-monitor 补源 (2026-11-07): 五指数 em kline+datacenter / USDCNY中间价 cjpy
    "fetch_index_global_monitor": "/home/ubuntu/fmdata/scripts/fetch_index_global_monitor.py",
    "fetch_usdcny_parity": "/home/ubuntu/fmdata/scripts/fetch_usdcny_parity.py",
    # 美股个股/ETF日线 (东财 hfq全史重定基qfq锚, 2026-11-12): GVRM 美股主源, 救CBOE delayed滞后
    "fetch_us_equity_kline": "/home/ubuntu/fmdata/scripts/fetch_us_equity_kline.py",
    # CFFEX IO/MO ATM IV 期限结构 (tushare opt_daily 结算价 + Black-76, 2026-11-07): GVRM CFFEX_IO/MO
    "fetch_cffex_atm_iv": "/home/ubuntu/fmdata/scripts/fetch_cffex_atm_iv.py",
    # 个股/ETF IV surface (Cboe 延迟期权链快照, 2026-11-07): monitor 最后数据缺口
    "fetch_cboe_iv_surface": "/home/ubuntu/fmdata/store/scripts/fetch_cboe_iv_surface.py",
    # 披露/融资融券/互动易/业绩 (akshare-em 系, 2026-08-17 补登记)
    "fetch_disclosure": "/home/ubuntu/fmdata/store/scripts/fetch_disclosure.py",
    "fetch_irm_qa": "/home/ubuntu/fmdata/store/scripts/fetch_irm_qa.py",
    "fetch_margin_detail": "/home/ubuntu/fmdata/store/scripts/fetch_margin_detail.py",
    # 回购/研报/限售解禁/基金基础 (akshare-em 系, 2026-08-31 补登记——连续两晚治理 502 真因)
    "fetch_repurchase": "/home/ubuntu/fmdata/store/scripts/fetch_repurchase.py",
    "fetch_restricted_release": "/home/ubuntu/fmdata/store/scripts/fetch_restricted_release.py",
    "fetch_fund_basic_open": "/home/ubuntu/fmdata/store/scripts/fetch_fund_basic_open.py",
}

# Remote host allowlist
REMOTE_HOST_ALLOWLIST = {"hk43"}

# 东方财富「妙想」MCP Server —— 官方认证 API(stateless, NL query, 2026-08-06)。
# 非裸连:走 mxapi.eastmoney.com/mxds/mcp + em_api_key,不经 QG 代理池。
MX_MCP_URL = "https://mxapi.eastmoney.com/mxds/mcp"
MX_TOOLS = {
    "mx_ashare_finance_data", "mx_us_finance_data", "mx_hk_finance_data",
    "mx_index_block_finance_data", "mx_fund_finance_data", "mx_bond_finance_data",
    "mx_macro_data", "mx_stocks_screener", "mx_finance_search_news",
    "mx_finance_search_notice", "mx_comprehensive_finance_data",
}


# Dual QG proxy pool credentials (2026-07-01: 旧池快耗尽, kevinsu 池做 fallback via env)
_QG_POOLS = [
    {"key": os.environ.get("QG_PROXY_AUTHKEY", ""), "pwd": os.environ.get("QG_PROXY_AUTHPWD", "")},
    {"key": os.environ.get("QG_PROXY_AUTHKEY_2", ""), "pwd": os.environ.get("QG_PROXY_AUTHPWD_2", "")},
]


# 2026-10-27 省钱改造: 粘性 IP 缓存——一次 /get 取到的出口 IP 复用到失效/TTL,不再每请求抽新
# (背景: 双池 12 天烧穿 9894 单位,每次 /get 抽 IP = 1 单位; us_stock_spot 单跑 30 页 × 2-6 IP)
_QG_IP_CACHE = {"url": None, "pool": None, "ts": 0.0, "reuses": 0}
_QG_IP_TTL = float(os.environ.get("QG_IP_TTL", "600"))  # 粘性时长,默认 10 分钟
_QG_USAGE_LOG = os.path.expanduser("~/.openclaw/logs/qg-proxy-usage.log")


def _qg_usage_log(event, pool, extra=""):
    """per-caller 计数日志(Review→Rule: 池子两度烧穿,以后归因不用考古)。"""
    try:
        caller = sys._getframe(2).f_code.co_name
        script = sys.argv[0].rsplit("/", 1)[-1] if sys.argv and sys.argv[0] else "?"
        with open(_QG_USAGE_LOG, "a") as f:
            f.write(f"{time.strftime('%Y-%m-%d %H:%M:%S')} caller={caller}@{script} "
                    f"event={event} pool={pool} {extra}".rstrip() + "\n")
    except Exception:
        pass  # 计数日志绝不影响取数主路径


_pool_lock = threading.RLock()


def _qg_ip_failed():
    with _pool_lock:
        _invalidate_proxy()


def _invalidate_proxy():
    """标记粘性 IP 失效(代理连不上/被目标站拒),下次 _get_qg_proxy 抽新。"""
    if _QG_IP_CACHE["url"]:
        _qg_usage_log("invalidate", _QG_IP_CACHE["pool"] or "?",
                      extra=f"reuses={_QG_IP_CACHE['reuses']}")
    _QG_IP_CACHE.update(url=None, pool=None, ts=0.0, reuses=0)


def _get_qg_proxy(force_new=False):
    with _pool_lock:
        return _pull_proxy(force_new)


def _pull_proxy(force_new=False):
    """Fetch a QG proxy URL from dual pools with fallback.
    Tries pool 0 (primary, env-configured) then pool 1 (kevinsu fallback).
    2026-10-27 粘性复用: 缓存 IP 未过期且未失效时直接返回(0 消耗),仅 force_new/
    TTL 过期/失效标记后才打 /get(=1 单位)。连一次 IP,多取几回。
    """
    if (not force_new and _QG_IP_CACHE["url"]
            and time.time() - _QG_IP_CACHE["ts"] < _QG_IP_TTL):
        _QG_IP_CACHE["reuses"] += 1
        return _QG_IP_CACHE["url"]

    from urllib.request import urlopen, Request

    for pi, pool in enumerate(_QG_POOLS):
        key, pwd = pool["key"], pool["pwd"]
        if not key:
            continue
        url = f"https://share.proxy.qg.net/get?key={key}&num=1&format=json&distinct=true"
        try:
            resp = urlopen(Request(url), timeout=10)
            data = json.loads(resp.read())
            if data.get("data"):
                item = data["data"][0]
                server = item.get("server") or item.get("proxy_url")
                if server:
                    bare = server.split("://")[-1]
                    proxy_url = f"http://{key}:{pwd}@{bare}"
                    _QG_IP_CACHE.update(
                        url=proxy_url, pool=("primary" if pi == 0 else "fallback"),
                        ts=time.time(), reuses=0)
                    _qg_usage_log("pull", "primary" if pi == 0 else "fallback")
                    return proxy_url
        except Exception as e:
            pool_label = "primary" if pi == 0 else "fallback"
            _qg_usage_log("pool_error", pool_label, extra=str(e)[:80])
            logger.warning(f"QG proxy {pool_label} fetch failed: {e}")
    return None


def _mask_proxy(proxy_url):
    """日志里只留协议、主机、端口：代理地址里的账号和密码不进任何输出（2026-11-28）。"""
    return re.sub(r"//[^/@]+@", "//***@", str(proxy_url))


def _set_requests_proxy(proxy_url):
    """Set HTTP/HTTPS proxy for the requests library (used by akshare)."""
    if proxy_url:
        os.environ["HTTP_PROXY"] = proxy_url
        os.environ["HTTPS_PROXY"] = proxy_url
        logger.info("proxy set: %s", _mask_proxy(proxy_url))
    else:
        os.environ.pop("HTTP_PROXY", None)
        os.environ.pop("HTTPS_PROXY", None)


def _em_http_twin(url):
    """东财行情主机(push2 / push2his 及带数字前缀的 push2 子域)地址的 http 版;别的主机、已经是 http 的,返回 None。
    出口 IP 到这些主机的 443 时段性被断开(06:00 前后最明显),同一个 IP 走 80 端口取到的是同样的数据
    (2026-12-03 三个出口实测,台账 SZ3-069)。"""
    host = url[8:].split("/", 1)[0] if url.startswith("https://") else ""
    name, dot, rest = host.partition(".")
    quote = host in ("push2.eastmoney.com", "push2his.eastmoney.com") or (
        dot and name.isdigit() and rest == "push2.eastmoney.com")
    return "http://" + url[8:] if quote else None


def eastmoney_get(url, params, max_tries=8, timeout=12, backoff=0.15):
    """东财经 QG 代理池 IP 轮换抓取(2026-06-16 固化,自 refresh_sw_fund_flow 的 req_retry 抽取)。

    成功技巧(2026-06-16 03:32 生产实证:代理 IP 轮换抓到 06-15 新鲜数据):
    1. 调用方务必用 push2his.eastmoney.com(历史子域)而非 push2(实时子域)——东财对实时子域
       限速远严;akshare 内部打 push2 故经代理必断,业务侧须按 akshare 源码精确参数自连 push2his。
    2. 2026-10-27 起粘性 IP: 成功即复用同一出口 IP(_QG_IP_CACHE),失败 _qg_ip_failed()
       才轮换抽新——簇集波动窗口下抽新次数大幅下降(省 QG 余额),轮换语义仅在失败时保留。
    3. 退避递增(0.5+backoff·i)避免快速重试同一批差 IP;ProxyError 快速失败故高 max_tries 代价低。
    4. 死窗口(0%)穿不过,靠上层 cron 多次跑轮换窗口兜底(脚本诚实 exit success==0 即可)。
    5. 443 取不到(连不上、被断、回的不是 JSON)时,先在同一个出口 IP 上试 80 端口,两条都不通才换 IP
       (2026-12-03):少抽 IP,06:00 前后那一班也不再空手。80 是明文,只对东财行情主机用(_em_http_twin)。

    返回 JSON dict 或 None。
    """
    import time as _t
    import requests as _rq
    twin = _em_http_twin(url)
    for i in range(max_tries):
        p = _get_qg_proxy()
        if not p:
            _t.sleep(1)
            continue
        session = _rq.Session()
        session.trust_env = False
        session.proxies.update(http=p, https=p)
        try:
            return session.get(url, params=params, timeout=timeout).json()
        except Exception:
            pass  # 443 没取到: 同一个出口 IP 上再试 80
        if twin:
            try:
                js = session.get(twin, params=params, timeout=timeout).json()
                _qg_usage_log("http_fallback", _QG_IP_CACHE["pool"] or "?")
                return js
            except Exception:
                pass
        _qg_ip_failed()  # 两条都不通才换 IP(粘性语义: 成功复用,失败才轮换)
        _t.sleep(0.5 + i * backoff)
    return None


# ---- 申万宏源金工 MCP ----
# 16 因子官方目录(月末快照;10风格+4筹码+行业轮动+GBM量价)
SW_FACTOR_KEYS = ["估值", "低波", "低流动性", "分析师", "动量", "反转", "市值", "成长",
                  "盈利", "红利", "筹码成本差", "筹码成本", "机构筹码集中度", "筹码合成",
                  "行业轮动", "GBM量价"]
# 服务端单响应硬上限 120 行(实测 600 只请求只回 120,metadata.truncated 不可信),
# 所有调用方必须自行分块:截面 ≤100 只/次,时序 ≤110 月/次
SW_ROW_CAP = 120


class _SwMcpClient:
    """申万宏源金工 MCP 客户端(Streamable HTTP,session 制)。

    与妙想桥不同:本服务强制 mcp-session-id,须先 initialize 握手;
    session 失效(400)时自动重置重试一次。响应可能是 JSON 或 SSE。
    """

    def __init__(self, url: str, code: str):
        self.url, self.code = url.rstrip("/"), code
        self._session = None

    def _post(self, payload: dict, timeout: int) -> dict:
        import requests as _rq
        headers = {"Authorization": f"Bearer {self.code}",
                   "Content-Type": "application/json",
                   "Accept": "application/json, text/event-stream"}
        if self._session:
            headers["mcp-session-id"] = self._session
        resp = _rq.post(self.url, headers=headers, json=payload, timeout=timeout)
        resp.raise_for_status()
        sid = resp.headers.get("mcp-session-id")
        if sid:
            self._session = sid
        # 两个坑:①SSE 无 charset,resp.text 会按 ISO-8859-1 解码 → 中文 mojibake,
        # 必须显式 UTF-8;②mojibake 里的 \x85(NEL) 会被 splitlines() 当换行把
        # data 行拦腰斩断 → 只能按真实 \n 切再剥 \r
        body = resp.content.decode("utf-8", errors="replace")
        if "text/event-stream" in resp.headers.get("content-type", ""):
            for line in body.split("\n"):
                line = line.rstrip("\r")
                if line.startswith("data:"):
                    try:
                        return json.loads(line[5:].strip())
                    except Exception:
                        continue
            return {}
        return json.loads(body) if body.strip() else {}

    def _ensure_session(self, timeout: int) -> None:
        if self._session:
            return
        self._post({"jsonrpc": "2.0", "id": 0, "method": "initialize", "params": {
            "protocolVersion": "2025-03-26", "capabilities": {},
            "clientInfo": {"name": "fmdata-sw-mcp", "version": "0.1"}}}, timeout)
        self._post({"jsonrpc": "2.0", "method": "notifications/initialized"}, timeout)

    def call(self, tool: str, args: dict, timeout: int = 60) -> dict:
        """tools/call 并解析 content[0].text 为 JSON(服务端 text 里是 JSON,含裸 NaN)。"""
        payload = {"jsonrpc": "2.0", "id": 1, "method": "tools/call",
                   "params": {"name": tool, "arguments": args}}
        from fmdata.vendor_usage import count
        from fmdata.sw_budget import account, daily_limit, SWLimit
        market = tool in {"get_index_daily", "get_futures_daily"}
        history = getattr(self, "market_history", False)
        account(tool, history)
        self._ensure_session(timeout)
        try:
            count("sw",tool)
            rj = self._post(payload, timeout)
        except Exception as exc:
            if market and getattr(getattr(exc, "response", None), "status_code", None) != 400:
                raise
            self._session = None
            self._ensure_session(timeout)
            account(tool, history)
            count("sw",tool)
            rj = self._post(payload, timeout)
        if daily_limit(str(rj)[:1500]):
            if market:
                account(tool, exhausted=True)
            else:
                count("sw",tool,limited=True)
            raise SWLimit("daily_quota")
        if rj.get("error"):
            raise RuntimeError(f"SW MCP error: {rj['error']}")
        result = rj.get("result", {})
        if result.get("isError"):
            raise RuntimeError(f"SW MCP isError: {str(result.get('content'))[:200]}")
        for item in result.get("content", []) or []:
            if item.get("type") == "text":
                try:
                    return json.loads(item["text"])
                except Exception:
                    return {"raw": item["text"]}
        return {}


def westock_renew_token() -> str:
    """用 .env 里的 WESTOCK_FSKEY 登录会话重铸 access_token(~100h,无 refresh_token)。

    fskey 是用户浏览器一次登录换来的会话密钥,可反复铸 code→token;fskey 失效时
    返回空串 → 需人工重授权(浏览器开 authorize 链接后从地址栏取回新 fskey/openid)。
    成功则更新 os.environ 并就地回写 .env(保持 600 权限)。
    """
    import requests as _rq
    import hashlib as _hl
    import base64 as _b64
    import secrets as _sec
    from urllib.parse import urlencode as _uenc
    from fmdata.safe_io import locked, publishing
    from fmdata.config import FMDATA_DIR
    cid = os.environ.get("WESTOCK_CLIENT_ID", "")
    fskey = os.environ.get("WESTOCK_FSKEY", "")
    openid = os.environ.get("WESTOCK_OPENID", "")
    ru = "workbuddy://workbuddy/mcp/connector:fmdata/oauth/callback"
    if not (cid and fskey and openid):
        logger.warning("westock 续期缺 WESTOCK_CLIENT_ID/FSKEY/OPENID")
        return ""
    verifier = _sec.token_urlsafe(64)[:128]
    challenge = _b64.urlsafe_b64encode(_hl.sha256(verifier.encode()).digest()).rstrip(b"=").decode()
    state = _sec.token_urlsafe(8)
    auth = ("https://stockbuddy.qq.com/cgi/cgi-bin/openai/mcp/oauth/authorize?" + _uenc({
        "response_type": "code", "client_id": cid, "redirect_uri": ru,
        "code_challenge": challenge, "code_challenge_method": "S256",
        "scope": "read write", "state": state,
        "from": "workbuddy", "ref": "web", "openid": openid,
        "fskey": fskey, "check": "11", "consent": "1"}))
    d = _rq.get(auth, timeout=30).json()
    if not d.get("code"):
        logger.warning(f"westock 续期失败(authorize 无 code): {str(d)[:150]}")
        return ""
    t = _rq.post("https://stockbuddy.qq.com/cgi/cgi-bin/openai/mcp/oauth/token", data={
        "grant_type": "authorization_code", "code": d["code"], "redirect_uri": ru,
        "client_id": cid, "code_verifier": verifier}, timeout=30).json()
    tok = t.get("access_token", "")
    if not tok:
        logger.warning(f"westock 续期失败(token 空): {str(t)[:150]}")
        return ""
    os.environ["WESTOCK_ACCESS_TOKEN"] = tok
    try:
        env_path = FMDATA_DIR / ".env"
        with locked(env_path):
            lines = env_path.read_text().splitlines()
            out, seen = [], False
            for ln in lines:
                if ln.startswith("WESTOCK_ACCESS_TOKEN="):
                    out.append(f"WESTOCK_ACCESS_TOKEN={tok}")
                    seen = True
                else:
                    out.append(ln)
            if not seen:
                out.append(f"WESTOCK_ACCESS_TOKEN={tok}")
            with publishing(env_path, private=True) as stream:
                stream.write("\n".join(out) + "\n")
        logger.info("westock token 已续期并回写 .env")
    except Exception as e:
        logger.warning(f"westock .env 回写失败(仅进程内生效): {e}")
    return tok


class _WestockMcpClient:
    """腾讯自选股 StockBuddy MCP 客户端(OAuth Bearer;82 工具,实时/盘后快照语义)。

    服务端无 mcp-session-id(无状态);响应为 SSE(id:/data: 行),须按行取 data: 前缀
    (utf-8 显式解码)。401 时自动用 fskey 重铸 token 并重试一次。
    """

    def __init__(self, token: str = ""):
        self.url = os.environ.get("WESTOCK_MCP_URL", WESTOCK_MCP_URL)
        self.token = token or os.environ.get("WESTOCK_ACCESS_TOKEN", "")

    def call(self, tool: str, arguments: dict = None, timeout: int = 60) -> list:
        """返回 content 文本块列表;MCP error/isError 抛 RuntimeError。"""
        import requests as _rq
        headers = {"Authorization": f"Bearer {self.token}",
                   "Content-Type": "application/json",
                   "Accept": "application/json, text/event-stream"}
        payload = {"jsonrpc": "2.0", "id": 1, "method": "tools/call",
                   "params": {"name": tool, "arguments": arguments or {}}}
        for attempt in (1, 2):
            resp = _rq.post(self.url, headers=headers, json=payload, timeout=timeout)
            if resp.status_code == 401 and attempt == 1:
                new = westock_renew_token()
                if new:
                    self.token = new
                    headers["Authorization"] = f"Bearer {new}"
                    continue
            resp.raise_for_status()
            break
        for line in resp.content.decode("utf-8", errors="replace").split("\n"):
            if line.startswith("data:"):
                rj = json.loads(line[5:].strip())
                if rj.get("error"):
                    raise RuntimeError(f"westock MCP error: {rj['error']}")
                result = rj.get("result", {})
                texts = [c.get("text", "") for c in result.get("content", []) or []
                         if c.get("type") == "text"]
                if result.get("isError"):
                    raise RuntimeError(f"westock MCP isError: {''.join(texts)[:200]}")
                return texts
        raise RuntimeError(f"westock MCP 响应无 data: 行: {resp.content[:120]!r}")


def _lifecycle_mod():
    try:
        from fmdata import lifecycle as lc_mod
        return lc_mod
    except Exception:  # noqa: BLE001
        import importlib.util
        lc_path = Path(__file__).with_name("lifecycle.py")
        spec = importlib.util.spec_from_file_location("_fmdata_lifecycle_fallback", lc_path)
        mod = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(mod)
        return mod


class RecipeFetcher:
    """Execute recipes to fetch or update datasets on-demand."""

    def fetch(self, recipe: dict, *, _isolated=False) -> dict:
        """Execute a recipe and save the result. Returns status dict."""
        name = recipe.get("name", "unknown")
        # 2026-11-25 / 2026-12-15: 统一守卫——已退役/弃用禁抓(410)，manual_only/moomoo/东吴/华泰/static外部源禁误刷(409)，
        # 保留 allowlisted external 配方（如 cboe_historical/gfclaw_warehouse）的按需 /fetch 能力。
        ok_fetch, block_msg, block_status = _lifecycle_mod().can_fetch_on_demand(name, recipe)
        if not ok_fetch:
            return {"status": "error", "http_status": block_status, "message": block_msg}
        source = recipe.get("source", "unknown")
        fetch_cfg = recipe.get("fetch", {})
        needs_proxy = (fetch_cfg.get("proxy") == "qg" or source == "akshare") and fetch_cfg.get("proxy") != "direct"

        try:
            if needs_proxy and not _isolated:
                # Libraries that only accept process-wide proxy settings run in a child.
                job = {"recipe": recipe, "params": getattr(self, "params_override", None)}
                proc = subprocess.run(
                    [sys.executable, "-m", "fmdata.proxy_worker"], text=True,
                    input=json.dumps(job, default=str), capture_output=True,
                    timeout=int(fetch_cfg.get("timeout", 600)) + 30)
                if proc.returncode:
                    err = _mask_proxy((proc.stderr or "").strip())[-500:]
                    logger.warning("proxy worker failed for %s (exit %s): %s", name, proc.returncode, err)
                    return {"status": "error", "message": f"proxy worker failed (exit {proc.returncode})", "stderr": err}
                try:
                    return json.loads(proc.stdout)
                except ValueError:
                    err = _mask_proxy((proc.stderr or proc.stdout or "").strip())[-500:]
                    logger.warning("proxy worker invalid JSON for %s: %s", name, err)
                    return {"status": "error", "message": "proxy worker invalid output", "stderr": err}
            proxy_url = None
            if needs_proxy:
                proxy_url = _get_qg_proxy()
                if proxy_url:
                    _set_requests_proxy(proxy_url)
                else:
                    logger.warning(f"no proxy available for {name}, trying direct")

            if source == "akshare":
                return self._fetch_akshare(name, recipe, fetch_cfg)
            elif source == "tushare":
                return self._fetch_tushare(name, recipe, fetch_cfg)
            elif source == "agent":
                return self._fetch_agent(name, recipe, fetch_cfg)
            elif source == "remote":
                return self._fetch_remote(name, recipe, fetch_cfg)
            elif source == "eastmoney_mx":
                return self._fetch_eastmoney_mx(name, recipe, fetch_cfg)
            elif source == "sw_mcp":
                return self._fetch_sw_mcp(name, recipe, fetch_cfg)
            elif source == "westock_mcp":
                return self._fetch_westock_mcp(name, recipe, fetch_cfg)
            else:
                return {"status": "error", "message": f"unknown source: {source}"}
        except (TimeoutError, subprocess.TimeoutExpired):
            return {"status":"error", "message":"upstream timeout", "http_status":504}
        except Exception as e:
            logger.error(f"recipe fetch failed for {name}: {e}")
            return {"status": "error", "message": str(e)}
        finally:
            if needs_proxy and _isolated:
                _set_requests_proxy(None)

    def _fetch_akshare(self, name: str, recipe: dict, fetch_cfg: dict) -> dict:
        from fmdata.safe_io import locked, publishing
        func_name = fetch_cfg.get("func")
        if not func_name:
            return {"status": "error", "message": "no func specified in recipe"}

        import akshare as ak
        func = getattr(ak, func_name, None)
        if not func:
            return {"status": "error", "message": f"akshare function not found: {func_name}"}

        params = dict(fetch_cfg.get("params", {}))
        date_col = fetch_cfg.get("date_col")
        output_path = STORE_DIR / recipe.get("file", f"market/{name}.csv")
        incremental = fetch_cfg.get("incremental", True)

        # Step 1: Read existing data BEFORE fetch (for incremental merge)
        existing_df = None
        if incremental and date_col and output_path.exists():
            existing_df = pd.read_csv(output_path)
            if not existing_df.empty and date_col in existing_df.columns:
                last_date = pd.to_datetime(existing_df[date_col].astype(str)).max()
                start_key = fetch_cfg.get("start_date_param", "start_date")
                if start_key not in params:
                    params[start_key] = (last_date + pd.Timedelta(days=1)).strftime("%Y%m%d")

        # Step 2: Fetch new data — 池内单IP对东财成功率随时间簇集波动(0-50%),
        # 抽到坏IP单发即挂; 镜像 eastmoney_get 的轮换策略: 每次重试换一个出口IP
        logger.info(f"fetching {name} via akshare.{func_name}({params})")
        attempts = fetch_cfg.get("attempts", 3)
        df, last_err = None, None
        for attempt in range(1, attempts + 1):
            try:
                df = func(**params)
                last_err = None
                break
            except Exception as e:
                last_err = e
                logger.warning(f"{name} akshare attempt {attempt}/{attempts} failed: {e}")
                if attempt < attempts and fetch_cfg.get("proxy") != "direct":
                    _qg_ip_failed()  # 失败换 IP(粘性语义: 成功复用,失败才轮换)
                    _set_requests_proxy(_get_qg_proxy() or "")
        if last_err is not None:
            return {"status": "error", "message": f"{func_name}: {last_err}"}

        if df is None or df.empty:
            return {"status": "empty", "message": f"{func_name} returned no data"}

        # Re-read under lock: another fetch may have published during the network call.
        output_path.parent.mkdir(parents=True, exist_ok=True)
        with locked(output_path):
            if incremental and date_col and output_path.exists():
                existing_df = pd.read_csv(output_path)
                if date_col not in df or date_col not in existing_df:
                    raise ValueError("missing incremental date column")
                df = pd.concat([existing_df, df], ignore_index=True)
                df[date_col] = pd.to_datetime(df[date_col].astype(str), format="mixed").dt.strftime("%Y-%m-%d")
                keys = [date_col] + [k for k in ("ts_code", "symbol", "code") if k in df]
                df = df.drop_duplicates(keys, keep="last").sort_values(keys)
            with publishing(output_path) as stream:
                df.to_csv(stream, index=False)
        logger.info(f"saved {name}: {len(df)} rows to {output_path}")

        return {"status": "ok", "rows": len(df), "file": str(output_path)}

    def _fetch_tushare(self, name: str, recipe: dict, fetch_cfg: dict) -> dict:
        from fmdata.safe_io import save_csv
        func_name = fetch_cfg.get("func")
        if not func_name:
            return {"status": "error", "message": "no func specified in recipe"}

        from fmdata.fetcher import TushareFetcher
        from fmdata.refresh_gate import BASIC, contract, refresh_snapshot
        params_override = getattr(self, "params_override", None) or {}
        if name == "north_money":
            from fmdata.connect_history import refresh
            if set(params_override) - {"force"}:
                raise ValueError("north_money maintains the full shared history")
            return refresh(STORE_DIR / recipe["file"], TushareFetcher(), func_name,
                           str(fetch_cfg["params"]["start_date"]), params_override.get("force") is True)
        if contract(name, recipe) and set(params_override) <= {"force"}:
            if name in BASIC:
                from fmdata.registry import load_recipe
                if not all(contract(n, load_recipe(n) or {}) for n in BASIC):
                    raise ValueError("Paired daily_basic recipe changed")
            return refresh_snapshot(
                STORE_DIR, name,
                lambda func, day: TushareFetcher()._call(func, None, trade_date=day),
                force=params_override.get("force") is True,
            )
        tushare = TushareFetcher()
        params = dict(fetch_cfg.get("params", {}))
        # Resolve "latest" sentinel → most recent trade day, so tushare recipes can
        # stay current without a hardcoded date (mirrors akshare's auto-date path).
        if "latest" in params.values():
            from fmdata.reference import last_trade_day
            _ltd = last_trade_day()
            params = {k: (_ltd if v == "latest" else v) for k, v in params.items()}
        output_path = STORE_DIR / recipe.get("file", f"macro/{name}.csv")

        logger.info(f"fetching {name} via tushare.{func_name}({params})")
        df = tushare._call(func_name, None, **params)

        if df is None or df.empty:
            return {"status": "empty", "message": f"{func_name} returned no data"}

        output_path.parent.mkdir(parents=True, exist_ok=True)
        rows = save_csv(output_path, df, history=fetch_cfg.get("mode") == "append")
        logger.info(f"saved {name}: {len(df)} rows to {output_path}")

        return {"status": "ok", "rows": rows, "file": str(output_path)}

    def _fetch_eastmoney_mx(self, name: str, recipe: dict, fetch_cfg: dict) -> dict:
        from fmdata.safe_io import save_csv
        """东方财富「妙想」MCP NL 查询桥(官方认证 API,非裸连,无需 QG 代理)。

        非确定性 / ad-hoc / 不可用于回测 —— 仅 on-demand 查询。把多 sheet 响应展平为
        长表 CSV(sheet, row_label, col_header, value),无损。ad-hoc 查询走 Layer 1
        (agent 直调 MCP 工具);本 recipe 仅作"经 fmdata 表面可达 + catalog 可发现"的 canned 桥。
        """
        import requests as _rq
        params = fetch_cfg.get("params") or {}
        tool = fetch_cfg.get("func") or params.get("tool", "mx_ashare_finance_data")
        query = fetch_cfg.get("query") or params.get("query")
        if not query:
            return {"status": "error", "message": "eastmoney_mx recipe 需 fetch.query 或 fetch.params.query"}
        if not EM_API_KEY:
            return {"status": "error", "message": "EM_API_KEY 未配置(~/fmdata/.env)"}
        if tool not in MX_TOOLS:
            return {"status": "error", "message": f"未知妙想工具 {tool};可用:{sorted(MX_TOOLS)}"}
        headers = {"Content-Type": "application/json",
                   "Accept": "application/json, text/event-stream",
                   "em_api_key": EM_API_KEY}
        payload = {"jsonrpc": "2.0", "id": 1, "method": "tools/call",
                   "params": {"name": tool, "arguments": {"query": query}}}
        timeout = fetch_cfg.get("timeout", 90)
        logger.info(f"mx_query {name}: tool={tool} query={query!r}")
        resp = _rq.post(MX_MCP_URL, headers=headers, json=payload, timeout=timeout)
        resp.raise_for_status()
        rj = resp.json()
        if rj.get("error"):
            return {"status": "error", "message": f"MCP error: {rj['error']}"}
        result = rj.get("result", {})
        if result.get("isError"):
            return {"status": "error", "message": f"MCP isError: {str(result.get('content'))[:200]}"}
        rows = []
        for item in result.get("content", []) or []:
            if item.get("type") != "text":
                continue
            raw = item.get("text", "")
            try:
                parsed = json.loads(raw)
            except Exception:
                rows.append({"sheet": "(raw)", "row_label": "", "col_header": "text", "value": raw})
                continue
            for sheet in parsed.get("data", []) or []:
                sheet_name = sheet.get("sheetName", "")
                columns = sheet.get("columns", []) or []
                for itemrow in sheet.get("items", []) or []:
                    row_label = itemrow[0] if itemrow else ""
                    for j, val in enumerate(itemrow[1:], start=1):
                        col_header = columns[j] if j < len(columns) else f"col{j}"
                        rows.append({"sheet": sheet_name, "row_label": row_label,
                                     "col_header": str(col_header), "value": val})
        df = pd.DataFrame(rows, columns=["sheet", "row_label", "col_header", "value"])
        output_path = STORE_DIR / recipe.get("file", f"market/{name}.csv")
        output_path.parent.mkdir(parents=True, exist_ok=True)
        save_csv(output_path, df)
        logger.info(f"saved {name}: {len(df)} cells (long-format) to {output_path}")
        return {"status": "ok", "rows": len(df), "file": str(output_path)}

    def _fetch_sw_mcp(self, name: str, recipe: dict, fetch_cfg: dict) -> dict:
        from fmdata.safe_io import save_csv
        """申万宏源金工 MCP 桥(结构化参数,session 制,非 NL → 可确定性复现)。

        fetch.func = factor_value(月度截面,默认全 universe) | factor_series(个股时序)。
        120 行/响应上限由本方法内部分块;增量为 (date, ts_code) 去重合并。
        PIT 注意:月末快照结构,历史月值回测资格待"隔月重拉 diff"验证(见 RUNBOOK)。
        """
        if not SW_MCP_URL or not SW_MCP_CODE:
            return {"status": "error", "message": "SW_MCP_URL/SW_MCP_CODE 未配置(~/fmdata/.env)"}
        func = fetch_cfg.get("func", "factor_value")
        params = dict(fetch_cfg.get("params", {}))
        # 2026-11-16 修: 合并 POST body override(westock 同款坑——不 merge 则
        # factor_series 小窗口探针/按需点查的 ts_codes/start/end 全被吞)
        params.update(getattr(self, "params_override", None) or {})
        timeout = fetch_cfg.get("timeout", 90)
        output_path = STORE_DIR / recipe.get("file", "factors/sw_factor_value.csv")
        output_path.parent.mkdir(parents=True, exist_ok=True)
        cli = _SwMcpClient(SW_MCP_URL, SW_MCP_CODE)
        rows: list = []

        if name in {"sw_index_daily", "sw_futures_daily"}:
            from fmdata.sw_delivery import refresh
            return refresh(cli, recipe, output_path)

        if func == "factor_value":
            factors = params.get("factors") or SW_FACTOR_KEYS
            date = params.get("date") or datetime.now().strftime("%Y-%m-%d")
            ts_codes = params.get("ts_codes")
            if not ts_codes:
                uni_path = STORE_DIR / "factors/sw_universe.csv"
                if uni_path.exists():
                    ts_codes = pd.read_csv(uni_path)["ts_code"].tolist()
                else:
                    return {"status": "error",
                            "message": "factor_value 需 fetch.params.ts_codes 或先建 factors/sw_universe.csv(见 scripts/backfill_sw_factors.py)"}
            actual = set()
            for i in range(0, len(ts_codes), 100):
                chunk = ts_codes[i:i + 100]
                d = cli.call("get_factor_value",
                             {"factors": factors, "ts_codes": chunk, "date": date}, timeout)
                rows.extend(d.get("records", []))
                m = (d.get("metadata") or {}).get("actual_month_end")
                if m:
                    actual.add(m)
                time.sleep(0.15)  # 礼貌限速(个人邀请码授权,无文档化配额)
        elif func == "factor_series":
            factors = params.get("factors") or SW_FACTOR_KEYS
            ts_codes = params.get("ts_codes") or []
            start = params.get("start")
            end = params.get("end")
            if not (ts_codes and start and end):
                return {"status": "error", "message": "factor_series 需 params.ts_codes/start/end"}
            # 窗口按 ≤110 个月分块(上限 120 行/响应)
            window = pd.period_range(start, end, freq="M")
            for code in ts_codes:
                for w0 in range(0, len(window), 110):
                    w = window[w0:w0 + 110]
                    d = cli.call("get_factor_series",
                                 {"factors": factors, "ts_codes": [code],
                                  "start": str(w[0].start_time.date()),
                                  "end": str(w[-1].end_time.date())}, timeout)
                    rows.extend(d.get("records", []))
                    time.sleep(0.15)
        elif func in ("futures_daily", "index_daily"):
            # 2026-11-06 新增: 期货/指数日线(季度窗分片)。
            # 🔴实测单响应上限 240 行,超限静默掐头(metadata 不标 truncated)→ 窗口必须 ≤1 季度(~63行)。
            # 🔴TL.CFX 会静默别名到 T.CFX,30 年国债必须用 TL0.CFX。
            from zoneinfo import ZoneInfo
            tool = "get_futures_daily" if func == "futures_daily" else "get_index_daily"
            pkey = "instruments" if func == "futures_daily" else "indices"
            series = params.get(pkey) or []
            end = params.get("end") or datetime.now(ZoneInfo("Asia/Shanghai")).strftime("%Y%m%d")
            if not series:
                return {"status": "error",
                        "message": f"{func} 需 fetch.params.{pkey}=[{{ts_code,start}},...]"}
            # 增量: 库中已有序列从最后日期-14天重叠拉起; 新序列用 params.start
            last_dt: dict = {}
            if output_path.exists():
                old_head = pd.read_csv(output_path, usecols=["ts_code", "trade_date"],
                                       dtype={"ts_code": str, "trade_date": str})
                if not old_head.empty:
                    last_dt = old_head.groupby("ts_code")["trade_date"].max().to_dict()
            rows: list = []
            stats: dict = {}
            for s in series:
                code = s["ts_code"]
                st = s.get("start")
                if code in last_dt:
                    st = (pd.to_datetime(last_dt[code], format="%Y%m%d")
                          - pd.Timedelta(days=14)).strftime("%Y%m%d")
                if not st:
                    return {"status": "error",
                            "message": f"{pkey} 项 {code} 缺 start 且库中无该序列历史"}
                got = 0
                for w in pd.period_range(st, end, freq="Q"):
                    d = cli.call(tool, {"ts_code": code,
                                        "start_date": w.start_time.strftime("%Y%m%d"),
                                        "end_date": min(w.end_time.strftime("%Y%m%d"), end)},
                                 timeout)
                    chunk = d.get("data") or []
                    if len(chunk) >= 240:
                        logger.warning(f"{name}: {code} 窗口 {w} 返回 {len(chunk)} 行,"
                                       f"疑似触 240 行上限(掐头风险,须缩小窗口重拉)")
                    for x in chunk:
                        x["ts_code"] = code
                    rows.extend(chunk)
                    got += len(chunk)
                    time.sleep(0.15)  # 礼貌限速
                stats[code] = got
                if got == 0 and code in last_dt:
                    logger.warning(f"{name}: {code} 增量区间 0 行(服务端无新数据或下架?)")
            if not rows:
                return {"status": "empty", "message": f"SW MCP 返回 0 行({tool} 全部序列为空)"}
            df = pd.DataFrame(rows).drop_duplicates(subset=["ts_code", "trade_date"], keep="last")
            if output_path.exists():
                old = pd.read_csv(output_path, dtype={"ts_code": str, "trade_date": str})
                if not old.empty:
                    df = pd.concat([old, df], ignore_index=True)
                    df = df.drop_duplicates(subset=["ts_code", "trade_date"], keep="last")
            df = df.sort_values(["ts_code", "trade_date"]).reset_index(drop=True)
            save_csv(output_path, df)
            logger.info(f"saved {name}: {len(df)} rows to {output_path}; pulled={stats}")
            return {"status": "ok", "rows": len(df), "pulled": stats, "file": str(output_path)}
        else:
            return {"status": "error", "message": f"未知 sw_mcp func: {func}(factor_value|factor_series|futures_daily|index_daily)"}

        if not rows:
            return {"status": "empty", "message": "SW MCP 返回 0 行(月度因子更新滞后 ~T+7,换上月末日期重试)"}
        df = pd.DataFrame(rows)
        # 增量合并:(date, ts_code) 去重保留最新
        if output_path.exists():
            old = pd.read_csv(output_path)
            if not old.empty:
                df = pd.concat([old, df], ignore_index=True)
        df = df.drop_duplicates(subset=["date", "ts_code"], keep="last")
        df = df.sort_values(["date", "ts_code"]).reset_index(drop=True)
        save_csv(output_path, df)
        extra = {"actual_month_end": sorted(actual)} if func == "factor_value" else {}
        logger.info(f"saved {name}: {len(df)} rows (wide) to {output_path}")
        return {"status": "ok", "rows": len(df), "file": str(output_path), **extra}

    def _fetch_westock_mcp(self, name: str, recipe: dict, fetch_cfg: dict) -> dict:
        from fmdata.safe_io import save_csv
        """腾讯自选股 StockBuddy MCP 透传桥(OAuth Bearer;82 工具)。

        实时/盘后快照语义,无 as-of 保证 → 🔴禁回测/PIT,仅 ad-hoc 与盘中监控。
        常用:data_quote(实时行情,沪深港美)/data_kline/data_minute/data_consensus
        (一致预期)/data_lhb/data_fund_flow/data_sector/data_industry_chain。
        fetch.func=工具名,fetch.params 直传参数(codes 逗号分隔);POST body 传参勿改 YAML。
        输出:列表型响应(nodes/items)→宽表;dict 型→长表(tool,entity,key,value)。
        """
        params = dict(fetch_cfg.get("params") or {})
        # POST body 的 params 逐键覆盖 YAML(与 factor_query 直传语义一致)
        params.update(getattr(self, "params_override", None) or {})
        tool = params.pop("tool", "") or fetch_cfg.get("func", "data_quote")
        if not os.environ.get("WESTOCK_ACCESS_TOKEN"):
            return {"status": "error", "message": "WESTOCK_ACCESS_TOKEN 未配置(~/fmdata/.env)"}
        cli = _WestockMcpClient()
        timeout = fetch_cfg.get("timeout", 60)
        logger.info(f"westock_query {name}: tool={tool} params={params}")
        try:
            texts = cli.call(tool, params, timeout=timeout)
        except Exception as e:
            return {"status": "error", "message": f"westock MCP 调用失败: {e}"}
        long_rows, wide_rows = [], []
        for raw in texts:
            try:
                parsed = json.loads(raw)
            except Exception:
                long_rows.append({"tool": tool, "entity": "(raw)", "key": "text", "value": raw})
                continue
            data = parsed.get("data", parsed) if isinstance(parsed, dict) else parsed
            if isinstance(data, dict) and isinstance(data.get("nodes"), list):
                for node in data["nodes"]:
                    if isinstance(node, dict):
                        wide_rows.append({"tool": tool, **node})
            elif isinstance(data, list):
                for item in data:
                    if isinstance(item, dict):
                        wide_rows.append({"tool": tool, **item})
            elif isinstance(data, dict):
                for k, v in data.items():
                    if isinstance(v, dict):
                        for k2, v2 in v.items():
                            long_rows.append({"tool": tool, "entity": k, "key": k2, "value": v2})
                    else:
                        long_rows.append({"tool": tool, "entity": "", "key": k, "value": v})
        if wide_rows:
            df = pd.DataFrame(wide_rows)
        elif long_rows:
            df = pd.DataFrame(long_rows, columns=["tool", "entity", "key", "value"])
        else:
            return {"status": "error", "message": f"westock 响应无可解析数据: {str(texts)[:200]}"}
        output_path = STORE_DIR / recipe.get("file", f"westock/{name}.csv")
        output_path.parent.mkdir(parents=True, exist_ok=True)
        save_csv(output_path, df)
        logger.info(f"saved {name}: {len(df)} rows to {output_path}")
        return {"status": "ok", "rows": len(df), "file": str(output_path)}

    def _fetch_agent(self, name: str, recipe: dict, fetch_cfg: dict) -> dict:
        """Execute an agent recipe using the script allowlist (no shell=True)."""
        command = fetch_cfg.get("command")
        if not command:
            return {"status": "error", "message": "no command specified in agent recipe"}

        timeout = fetch_cfg.get("timeout", 300)
        output_rel = fetch_cfg.get("output", recipe.get("file", ""))
        output_path = STORE_DIR / output_rel if output_rel else None
        before = output_path.stat() if output_path and output_path.is_file() else None

        # Parse command to extract script path
        parts = shlex.split(command)
        if not parts:
            return {"status": "error", "message": "empty command"}

        # Handle python3 <script> or cp <src> <dst>
        if parts[0] == "python3" and len(parts) >= 2:
            script_path = os.path.expanduser(parts[1])
            # Check allowlist
            allowed = False
            for alias, allowed_path in AGENT_SCRIPT_ALLOWLIST.items():
                if os.path.realpath(script_path) == os.path.realpath(allowed_path):
                    allowed = True
                    break
            if not allowed:
                logger.error(f"agent script not in allowlist: {script_path}")
                return {"status": "error", "message": f"script not in allowlist: {parts[1]}"}
            if not Path(script_path).is_file():
                return {"status": "error", "http_status": 410, "message": "recipe script unavailable"}
            # Build argv without shell
            argv = ["python3", os.path.realpath(script_path)] + parts[2:]
        elif parts[0] == "cp" and len(parts) == 3:
            # Allow cp for known file copy operations (e.g. tencent_hk_adj_factor)
            src = os.path.realpath(os.path.expanduser(parts[1]))
            dst = os.path.realpath(os.path.expanduser(parts[2]))
            # Both paths must be under STORE_DIR or known safe dirs
            if not (Path(src).is_relative_to(Path(STORE_DIR).resolve().parent) or Path(src).is_relative_to(Path("/home/ubuntu/claude-workspace").resolve())):
                return {"status": "error", "message": f"cp source not allowed: {parts[1]}"}
            if not Path(dst).is_relative_to(Path(STORE_DIR).resolve().parent):
                return {"status": "error", "message": f"cp destination not allowed: {parts[2]}"}
            argv = ["cp", src, dst]
        else:
            return {"status": "error", "message": f"unsupported command: {command}. Use 'python3 <allowlisted_script>' or 'cp <src> <dst>'"}

        logger.info(f"fetching {name} via agent: {' '.join(argv)}")
        run_env = os.environ.copy()
        if name == "factor_query":
            run_env["FMDATA_QUERY_ID"] = uuid.uuid4().hex
        params_override = getattr(self, "params_override", None)
        if params_override:
            run_env["FMDATA_PARAMS"] = json.dumps(params_override, ensure_ascii=False)
        result = subprocess.run(
            argv, capture_output=True, text=True, timeout=timeout, env=run_env
        )

        if result.returncode != 0:
            if name == "factor_query" and "[factor_query] ERROR:" in result.stderr:
                return {"status": "error", "http_status": 422, "message": result.stderr.strip().splitlines()[-1][:350]}
            return {
                "status": "error",
                "message": f"command failed (exit {result.returncode})",
                "stderr": result.stderr[:500],
            }

        if name == "factor_query":
            qid = run_env["FMDATA_QUERY_ID"]
            snapshot = STORE_DIR / "factors/.queries" / (qid + ".csv")
            if not snapshot.is_file():
                return {"status": "error", "message": "missing query snapshot"}
            with snapshot.open() as stream:
                rows = sum(1 for _ in stream) - 1
            meta = next((json.loads(line.split("=", 1)[1]) for line in result.stdout.splitlines()
                         if line.startswith("FACTOR_META=")), {})
            return {"status": "ok", "rows": rows, "file": str(snapshot), "observation": meta,
                    "query_id": qid, "result_url": "/factor-results/" + qid}

        from fmdata.refresh_gate import FUNDS, INDUSTRIES
        if name in FUNDS + INDUSTRIES and Path(argv[1]).name in ("refresh_sw_daily_full.py", "refresh_etf_daily.py"):
            from fmdata.registry import load_recipe
            group = FUNDS if name in FUNDS else INDUSTRIES
            delivery = next((json.loads(line.split("=", 1)[1]) for line in result.stdout.splitlines()
                             if line.startswith("DELIVERY=")), {})
            if set(delivery) != set(group):
                raise ValueError("Unconfirmed market delivery")
            for member in group:
                meta = load_recipe(member) or {}
                if (meta.get("file") != f"market/{member}.csv"
                        or meta.get("fetch", {}).get("command") != command
                        or not (STORE_DIR / meta["file"]).is_file() or delivery[member] <= 0):
                    raise ValueError("Unverified companion dataset")
            after = output_path.stat()
            same = before and (before.st_ino, before.st_mtime_ns) == (after.st_ino, after.st_mtime_ns)
            return dict(status="unchanged" if same else "ok", rows=delivery[name],
                        delivered=delivery, file=str(output_path))

        if output_path and output_path.exists():
            rows = sum(1 for _ in open(output_path)) - 1
            after = output_path.stat()
            if before and (before.st_ino, before.st_mtime_ns, before.st_size) == (after.st_ino, after.st_mtime_ns, after.st_size):
                return {"status": "unchanged", "message": "command completed but output was not updated", "rows": rows, "file": str(output_path)}
            return {"status": "ok", "rows": rows, "file": str(output_path)}

        if output_path:
            return {"status": "error", "message": "command completed without the expected output file"}

        return {
            "status": "ok",
            "message": "command completed (no output file check)",
            "stdout": result.stdout[:500],
        }

    def _fetch_remote(self, name: str, recipe: dict, fetch_cfg: dict) -> dict:
        from fmdata.safe_io import save_csv
        """Fetch data by delegating to a remote host via SSH.

        Host must be in REMOTE_HOST_ALLOWLIST. Env vars listed in fetch.env
        are automatically injected from the local process environment.
        """
        host = fetch_cfg.get("host")
        command = fetch_cfg.get("command")
        if not host or not command:
            return {"status": "error", "message": "remote recipe needs 'host' and 'command'"}

        # Validate host
        if host not in REMOTE_HOST_ALLOWLIST:
            return {"status": "error", "message": f"host '{host}' not in allowlist: {REMOTE_HOST_ALLOWLIST}"}

        output_path = STORE_DIR / recipe.get("file", f"overseas/{name}.csv")
        timeout = fetch_cfg.get("timeout", 120)

        # Inject env vars from recipe's env list
        env_names = fetch_cfg.get("env", [])
        env_prefix = ""
        for var in env_names:
            val = os.environ.get(var, "")
            if val:
                env_prefix += f"{var}={shlex.quote(val)} "

        remote_cmd = f"{env_prefix}{command}"
        # Use subprocess without shell=True: ["ssh", host, command]
        argv = ["ssh", host, remote_cmd]
        logger.info("fetching %s via remote (%s)", name, host)

        result = subprocess.run(
            argv, capture_output=True, text=True, timeout=timeout
        )

        if result.returncode != 0:
            return {
                "status": "error",
                "message": f"remote fetch failed (exit {result.returncode})",
                "stderr": result.stderr[:500],
            }

        stdout = result.stdout.strip()
        if not stdout:
            return {"status": "empty", "message": f"remote returned no data for {name}"}

        # Parse based on parser type
        parser = fetch_cfg.get("parser", "raw")
        df = self._parse_remote_output(stdout, parser, fetch_cfg)

        if df is None or df.empty:
            return {"status": "empty", "message": f"parsed no data for {name}"}

        output_path.parent.mkdir(parents=True, exist_ok=True)
        save_csv(output_path, df)
        logger.info(f"saved {name}: {len(df)} rows to {output_path}")

        return {"status": "ok", "rows": len(df), "file": str(output_path)}

    def _parse_remote_output(self, stdout: str, parser: str, fetch_cfg: dict) -> pd.DataFrame:
        """Parse remote command output into a DataFrame."""
        import io

        if parser == "fred":
            # FRED CLI observations --format csv output
            try:
                df = pd.read_csv(io.StringIO(stdout))
                if "date" in df.columns and "value" in df.columns:
                    df["value"] = pd.to_numeric(df["value"], errors="coerce")
                    df = df.dropna(subset=["value"])
                return df
            except Exception as e:
                logger.warning(f"FRED CSV parse failed: {e}, trying JSON")
                try:
                    import json
                    data = json.loads(stdout)
                    if isinstance(data, list):
                        return pd.DataFrame(data)
                    elif isinstance(data, dict) and "observations" in data:
                        return pd.DataFrame(data["observations"])
                except Exception:
                    pass
                return None
        else:
            # raw: assume CSV
            try:
                return pd.read_csv(io.StringIO(stdout))
            except Exception:
                return None


def fetch_dataset(name: str, params_override: dict | None = None) -> dict:
    """Fetch a dataset by name using its recipe. Returns status dict.

    params_override: POST /fetch/{name} body 的 params 字段（agent recipe 经
    FMDATA_PARAMS 环境变量传给脚本，脚本可覆盖 YAML 默认参数）。
    """
    from fmdata.registry import load_recipe, update_dataset_stats, get_dataset, register_dataset

    recipe = load_recipe(name)
    if not recipe:
        return {"status": "error", "message": f"no recipe found for '{name}'"}

    fetcher = RecipeFetcher()
    if params_override:
        fetcher.params_override = params_override
    result = fetcher.fetch(recipe)

    if result.get("status") == "ok":
        output_path = result.get("file", "")
        if output_path and Path(output_path).exists():
            rows = result.get("rows", 0)
            # 若 dataset 还没进 registry(手放 YAML 首次 fetch),用 recipe 信息自动注册,
            # 否则 /data/{name} 会 404(update_dataset_stats 只更新已存在条目)。
            if not get_dataset(name):
                register_dataset(name, {
                    "file": recipe.get("file", ""),
                    "category": recipe.get("category", "unknown"),
                    "rows": 0,
                    "exists": True,
                    "source": recipe.get("source", "unknown"),
                    "update_freq": recipe.get("update_freq", "unknown"),
                    "description": recipe.get("description", ""),
                    "recipe": recipe,
                })
            update_dataset_stats(name, rows=rows)
            for peer, peer_rows in result.get("delivered", {}).items():
                if peer != name and get_dataset(peer):
                    update_dataset_stats(peer, rows=peer_rows)

    return result


def fetch_stale(max_age_hours: int = 24) -> list:
    """Fetch all active scheduled datasets that are stale (older than max_age_hours)."""
    from fmdata.registry import list_datasets

    lc_mod = _lifecycle_mod()
    results = []
    datasets = list_datasets()
    now = datetime.now()

    for name, ds in datasets.items():
        # 2026-12-14(B3) / 2026-12-15: 跳过 on_demand/ondemand、external(moomoo/东吴/华泰/citic_ai/cboe等)、
        # frozen/deprecated/archived、manual_only、retired 与 static 配方，防止批量刷新误触发外部源。
        if ds.get("update_freq") in ("on_demand", "ondemand"):
            continue
        recipe = ds.get("recipe")
        if not recipe:
            continue
        if not lc_mod.should_auto_fetch(name, recipe, ds):
            continue

        last = ds.get("last_updated")
        if last:
            try:
                last_dt = pd.to_datetime(str(last))
                age_hours = (now - last_dt).total_seconds() / 3600
                if age_hours < max_age_hours:
                    continue
            except Exception:
                pass

        result = fetch_dataset(name)
        results.append({"name": name, **result})
        time.sleep(0.5)

    return results

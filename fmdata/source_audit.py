"""Daily delivery checks by business key, independent of CSV modification times."""
from datetime import timedelta
from zoneinfo import ZoneInfo
import pandas as pd


def audit_market(store, reg, now):
    from store.scripts import trade_calendar as cal
    from fmdata.registry import load_recipe
    from fmdata.sw_delivery import spec
    errors = {}
    def read(name, cols):
        return pd.read_csv(store/reg[name]["file"], usecols=cols, dtype=str)
    cn = now.astimezone(ZoneInfo("Asia/Shanghai"))
    def expected(market):
        # Allow for close-to-publication delay. Index calendars are resolved by the unified quote reader.
        session = cal.last_closed_session(market, cn - timedelta(hours=3))
        if not session:
            raise ValueError("no trading calendar")
        return session.replace("-", "")
    try:
        for name in ("sw_futures_daily", "sw_index_daily"):
            prices = read(name, ["ts_code","trade_date"])
            last = prices.groupby("ts_code").trade_date.max()
            if set(last.index) != set(spec(load_recipe(name))):
                errors["coverage."+name] = "missing_series"
            if name=="sw_futures_daily":
                from fmdata.pro_futures import view
                last=view(store).groupby("ts_code").trade_date.max()
            late = 0
            for code, stamp in last.items():
                if name=="sw_index_daily":
                    from fmdata.index_daily import query
                    from fmdata.sw_delivery import target
                    try:
                        _,meta=query(store,code,now=cn)
                        late += meta["latest"] < target(code,cn,grace=3)
                    except Exception:
                        errors["delivery.index_daily."+code]="unverified"

                    continue
                market = {"SPX":"US", "IXIC":"US", "HSI":"HK"}.get(code,"A_SHARE")
                late += stamp < expected(market)
            if late:
                errors["lag."+("index_daily" if name=="sw_index_daily" else "futures_daily")] = int(late)
    except Exception as exc:
        errors["delivery.market"] = type(exc).__name__
    return errors

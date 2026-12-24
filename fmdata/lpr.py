"""Preserve native history, supplement missing later observations in the macro alias only."""
from datetime import date
import pandas as pd

COLUMNS = ['日期', '1年期LPR', '5年期以上LPR']

def normalized(df):
    sub = df[COLUMNS].copy()
    sub.columns = ['date','1y','5y']
    sub['date'] = pd.to_datetime(sub.date.astype(str),errors='raise').dt.strftime('%Y%m%d')
    if sub.date.isna().any() or sub.date.duplicated().any():
        raise ValueError("missing or duplicate observation dates")
    return sub.sort_values('date')


def extend(old, new):
    if list(old) != list(new):
        raise ValueError('LPR schema mismatch')
    prev, next_ = normalized(old), normalized(new)
    if next_.empty or next_.date.max() < prev.date.max():
        raise ValueError("upstream regressed")
    added = next_[next_.date > prev.date.max()]
    if added.empty:
        return old
    if not set(prev.date.tail(12)).issubset(set(next_.date)):
        raise ValueError("incomplete recent history")
    if added.date.max() > date.today().strftime('%Y%m%d') or not added[['1y','5y']].apply(
            lambda col: pd.to_numeric(col,errors="coerce").between(0,30)).all().all():
        raise ValueError("invalid LPR observation")
    tail = new.loc[added.index].copy()
    tail['日期'] = pd.to_datetime(tail['日期'].astype(str)).dt.strftime('%Y-%m-%d')
    return pd.concat([old,tail],ignore_index=True)


def combine(native, alternate):
    # The pre-reform loan rates in macro_lpr cannot be used as historical LPR.
    native = native.copy()
    native['date'] = pd.to_datetime(native.date.astype(str)).dt.strftime('%Y%m%d')
    alt = normalized(alternate)
    overlap = alt.merge(native,on='date').sort_values('date').tail(12)
    if len(overlap) < 3:
        raise ValueError('insufficient comparable LPR history')
    for col in ('1y','5y'):
        if not (overlap[col+'_x'] - overlap[col+'_y']).abs().le(1e-8).all():
            raise ValueError('recent LPR sources disagree')
    valid = alt[['1y','5y']].apply(lambda c: pd.to_numeric(c,errors="coerce").between(0,30)).all(axis=1)
    extra = alt[(alt.date > native.date.max()) & valid & (alt.date<=date.today().strftime('%Y%m%d'))]
    out = pd.concat([native, extra],ignore_index=True).sort_values("date",ascending=False)
    out["date"] = out.date.astype(int)
    out.attrs["provenance"] = dict(primary="shibor_lpr", primary_through=str(native.date.max()),
                                   supplement="macro_lpr", supplemented_dates=extra.date.tolist())
    return out


def refresh():
    from fmdata.config import MACRO_DIR
    from fmdata.fetcher import AkshareFetcher
    from fmdata.registry import load_recipe
    from fmdata.safe_io import locked, save_csv
    path = MACRO_DIR / 'macro_lpr.csv'
    data = AkshareFetcher()._call(load_recipe('macro_lpr')['fetch']['func'],None)
    with locked(path):
        old = pd.read_csv(path)
        result = extend(old,data)
        combined = combine(pd.read_csv(MACRO_DIR/'lpr.csv'),result)
        if len(result)>len(old):
            save_csv(path,result)
        print('LPR added',len(result)-len(old),'latest',combined.date.max())


if __name__=='__main__':
    refresh()

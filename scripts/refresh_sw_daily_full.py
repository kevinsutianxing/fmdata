"""统一刷新申万一级行业完整数据。

产出:
  - market/sw_daily.csv        long 格式日线 (ts_code/trade_date/OHLCV/pe/pb/...),
                               trade_date 保持无横杠 int (该文件历史格式)
  - market/sw_daily_v2.csv     11 列子集 + 带横杠日期 (active 轮动策略消费)
  - market/sw_{pe_history,pb_history,first_level_close,first_level_amount}.csv
                               wide 格式 (date × 行业), 全部带横杠日期

sw_daily.csv 是单一源; 其余 5 个文件均由 derive_derived_files 从它派生,
全带横杠 (消费者契约)。消灭旧的 refresh_sw_pe_pb/refresh_sw_data 多写者格式冲突。
"""
import sys
from pathlib import Path
import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from fmdata.config import STORE_DIR
from fmdata.market_increment import run

STORE = STORE_DIR
SW_DAILY = STORE / "market/sw_daily.csv"

# 申万一级 ts_code -> 行业名 (静态映射)。不读 sw_daily.csv 的 name 列 (99.5% 为空),
# 也不在派生时再调 tushare index_classify。32 条是 sw_daily 31 个 ts_code 的超集
# (多一个已废弃的 801020 采掘)。与 quant_allocation/industry_rotation_pro.py 的 CODE_MAP 同源。
CODE_MAP = {
    '801010.SI': '农林牧渔', '801020.SI': '采掘', '801030.SI': '化工',
    '801040.SI': '钢铁', '801050.SI': '有色金属', '801080.SI': '电子',
    '801110.SI': '家用电器', '801120.SI': '食品饮料', '801130.SI': '纺织服饰',
    '801140.SI': '轻工制造', '801150.SI': '医药生物', '801160.SI': '公用事业',
    '801170.SI': '交通运输', '801180.SI': '房地产', '801200.SI': '商业贸易',
    '801210.SI': '社会服务', '801230.SI': '综合', '801710.SI': '建筑材料',
    '801720.SI': '建筑装饰', '801730.SI': '电气设备', '801740.SI': '国防军工',
    '801750.SI': '计算机', '801760.SI': '传媒', '801770.SI': '通信',
    '801780.SI': '银行', '801790.SI': '非银金融', '801880.SI': '汽车',
    '801890.SI': '机械设备', '801950.SI': '煤炭', '801960.SI': '石油石化',
    '801970.SI': '环保', '801980.SI': '美容护理',
}

# sw_daily_v2 的 11 列 (active 轮动策略 industry_rotation_pro 期望的 schema)
V2_COLS = ['ts_code', 'trade_date', 'open', 'high', 'low', 'close',
           'pct_change', 'vol', 'amount', 'pe', 'pb']


def _to_dash(series):
    """无横杠日期列 (int 20210104) -> 带横杠 str (2021-01-04)。"""
    return pd.to_datetime(series.astype(str), format='%Y%m%d').dt.strftime('%Y-%m-%d')


def derive_derived_files(sw_df):
    """从 sw_daily.csv (long, 无横杠) 派生 5 个带横杠文件: sw_daily_v2 + 4 个 wide。
    单一写入路径, 不读已存在文件 (全量重算), 故无 int/str concat 陷阱。"""
    df = sw_df.copy()
    df['trade_date'] = _to_dash(df['trade_date'])
    df['industry'] = df['ts_code'].map(CODE_MAP)
    df = df.dropna(subset=['industry'])  # 未知 ts_code 不进 wide (防御)

    market = STORE / "market"
    market.mkdir(parents=True, exist_ok=True)

    # sw_daily_v2 (long, 11 列)
    v2 = df[[c for c in V2_COLS if c in df.columns]].sort_values(['trade_date', 'ts_code'])
    result = {market / "sw_daily_v2.csv": (v2, ["trade_date", "ts_code"])}

    # 4 个 wide: date × 行业。pe 的少量 null 保留 NaN (源数据如此, 占比 <0.01%, 不 ffill)
    last = None
    for col, out in [('close', 'sw_first_level_close.csv'),
                     ('amount', 'sw_first_level_amount.csv'),
                     ('pe', 'sw_pe_history.csv'),
                     ('pb', 'sw_pb_history.csv')]:
        last = (df.pivot_table(index='trade_date', columns='industry',
                               values=col, aggfunc='first')
                  .sort_index().reset_index()
                  .rename(columns={'trade_date': 'date'}))
        result[market / out] = (last, ["date"])
    return result


def main():
    # The legacy mining industry stays in the mapping for historical display only.
    symbols = {code: code for code in CODE_MAP if code != "801020.SI"}
    run(SW_DAILY, symbols, derive_derived_files)


if __name__ == "__main__":
    main()

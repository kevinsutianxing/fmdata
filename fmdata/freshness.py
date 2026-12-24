"""Separate file delivery cadence from the observation calendar."""
MONTHLY = {"macro_tsf", "macro_tsf_flow", "macro_retail", "macro_ip2",
           "macro_fai", "htsc_macro_quadrant"}
EVENT = {"performance_express": "公告日期", "sw_industry_pts": "in_date"}

def policy(name, frequency):
    if name in MONTHLY:
        return "monthly", None
    if name in EVENT:
        return "event", EVENT[name]
    if name == "extended_industry_median":
        return "quarterly", "period"
    if name == "fmp_us_statements":
        return "quarterly", "filing_date"
    return frequency, None



def upstream_status(now):
    """Only expose the four public observation dates and a bounded-age status."""
    import json
    from pathlib import Path
    try:
        state = json.loads((Path.home()/'.local/state/fmdata-health/latest.json').read_text())
        if not 0 <= now-state['at'] < 30*3600:
            return {}
        out = {}
        for key in ('crude_oil_wti','soochow_qdii_status','citic_ai_bonds','shibor_lpr'):
            pair=state['sources'][key]
            local, remote = pair['local'], pair['upstream']
            if not all(len(x)==8 and x.isdigit() for x in (local,remote)):
                continue
            out[key] = dict(local=local,upstream=remote,checked_at=state['at'],
                            comparison='aligned' if local==remote else ('behind' if local<remote else 'ahead'))
        return out
    except (OSError,ValueError,TypeError,KeyError):
        return {}

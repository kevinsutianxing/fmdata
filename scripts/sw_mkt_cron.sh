#!/bin/sh
# Called under the existing cron flock. Send only this invocation's summary.
set -u
export TZ=Asia/Shanghai
here=$(CDPATH="" cd -- "$(dirname -- "$0")" && pwd) || exit 1
result=$(/usr/bin/python3 "$here/sw_mkt_refresh.py")
rc=$?
printf '%s\n' "$result"
if [ "$rc" -ne 0 ]; then
    summary=$(printf '%s\n' "$result" | tail -n 1)
    case "$summary" in
        ????-??-??\ ??:??:??\ *) ;;
        *) summary="本班执行中断，请查 sw_mkt_refresh.log（退出码 $rc）" ;;
    esac
    "$HOME/.openclaw/scripts/send_feishu_alert.sh" "申万行情日常刷新异常" "$summary" warning
fi
exit "$rc"

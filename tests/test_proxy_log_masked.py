"""fmdata.recipe_fetcher._set_requests_proxy：日志里不能出现代理地址里的账号和密码（2026-11-28 补）。

以前这一行把完整的代理地址（含账号、密码）打到 INFO 日志里；agent 脚本一 import akshare，根 logger 就被调到 INFO，
所以每个套代理池的脚本都会把它打到标准输出，进到跑它的那个会话或日志里。"""
import logging

from fmdata import recipe_fetcher as rf


def test_the_log_line_never_contains_the_credentials(caplog):
    with caplog.at_level(logging.INFO, logger="fmdata.recipe_fetcher"):
        rf._set_requests_proxy("http://someuser:s3cret@10.0.0.1:8080")
    try:
        text = caplog.text
        assert "someuser" not in text and "s3cret" not in text
        assert "proxy set: http://***@10.0.0.1:8080" in text
    finally:
        rf._set_requests_proxy(None)


def test_clearing_the_proxy_logs_no_address(caplog):
    with caplog.at_level(logging.INFO, logger="fmdata.recipe_fetcher"):
        rf._set_requests_proxy("http://someuser:s3cret@10.0.0.1:8080")
        caplog.clear()
        rf._set_requests_proxy(None)
    assert "10.0.0.1" not in caplog.text


def test_masking_an_address_without_credentials_changes_nothing():
    assert rf._mask_proxy("http://10.0.0.1:8080") == "http://10.0.0.1:8080"

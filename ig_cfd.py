"""Read-only IG history client. Never change the login's preferred account."""

import logging
import math
import re
import time
from datetime import timedelta, timezone

import requests


BASE = "https://api.ig.com/gateway/deal"
RESOLUTIONS = {"1h": "HOUR", "30Min": "MINUTE_30"}
QUOTA = "error.public-api.exceeded-account-historical-data-allowance"
LOG = logging.getLogger(__name__)


class IGError(RuntimeError):
    def __init__(self, code, http=0):
        self.code = code
        self.http = http
        super().__init__(code)


class CFDSession:
    def __init__(self, account):
        self.account = account
        self.http = requests.Session()
        self.http.headers.update({"X-IG-API-KEY": account.api_key,
                                  "Accept": "application/json", "Content-Type": "application/json"})
        self.zone = None
        self.next_request = 0

    def _request(self, method, version, path="/session", **kwargs):
        for attempt in range(3 if method == "GET" else 1):
            time.sleep(max(0, self.next_request - time.monotonic()))
            self.next_request = time.monotonic() + 2.1
            try:
                response = self.http.request(method, BASE + path, headers={"VERSION": str(version)},
                                             timeout=(10, 45), allow_redirects=False, **kwargs)
            except requests.exceptions.SSLError:
                raise IGError("TLS verification failed") from None
            except (requests.Timeout, requests.ConnectionError):
                if method != "GET" or attempt == 2:
                    raise IGError("network-unavailable") from None
            else:
                if response.status_code not in (502, 503, 504) or method != "GET" or attempt == 2:
                    break
            time.sleep(2 ** (attempt + 1))
        if not 200 <= response.status_code < 300:
            try:
                code = response.json().get("errorCode")
            except (ValueError, AttributeError):
                code = None
            if not isinstance(code, str) or not re.fullmatch(r"(?:error|service)\.[\w.-]{1,120}", code):
                code = "HTTP-{}".format(response.status_code)
            raise IGError(code, response.status_code)
        for name in ("CST", "X-SECURITY-TOKEN"):
            if response.headers.get(name):
                self.http.headers[name] = response.headers[name]
        return response.json() if response.content else {}

    def login(self):
        login = self._request("POST", 2, json={"identifier": self.account.username,
                                               "password": self.account.password})
        active = login.get("currentAccountId")
        if active and login.get("accountType") == "CFD":
            target = active
        else:
            rows = self._request("GET", 1, "/accounts").get("accounts") or []
            choices = [r for r in rows if r.get("accountType") == "CFD" and r.get("accountId")
                       and r.get("status") not in ("DISABLED", "SUSPENDED", "CLOSED")]
            if len(choices) > 1:
                choices = [r for r in choices if r.get("preferred")]
            if len(choices) != 1:
                raise IGError("no-unambiguous-CFD")
            target = choices[0]["accountId"]
            if active != target:
                self._request("PUT", 1, json={"accountId": target, "defaultAccount": False})
        current = self._request("GET", 1, params={"fetchSessionTokens": "true"})
        if current.get("accountId") != target or current.get("accountType", "CFD") != "CFD":
            raise IGError("CFD-verification-failed")
        try:
            offset = float(current.get("timezoneOffset", login.get("timezoneOffset")))
            if not math.isfinite(offset) or abs(offset) >= 24:
                raise ValueError()
            self.zone = timezone(timedelta(hours=offset))
        except (ValueError, TypeError):
            raise IGError("invalid-timezoneOffset") from None

    def history(self, epic, resolution, start, end):
        if self.zone is None or start.tzinfo is None or end.tzinfo is None or start >= end:
            raise ValueError("Verified CFD and aware time window required")
        # The longest scheduled window is four days (192 half-hour bars).
        params = {"resolution": RESOLUTIONS[resolution], "pageSize": 500, "pageNumber": 1,
                  "from": start.astimezone(self.zone).strftime("%Y-%m-%dT%H:%M:%S"),
                  "to": end.astimezone(self.zone).strftime("%Y-%m-%dT%H:%M:%S")}
        data = self._request("GET", 3, "/prices/" + epic, params=params)
        meta = data.get("metadata") or {}
        if int((meta.get("pageData") or {}).get("totalPages") or 0) > 1:
            raise IGError("unexpected-pagination")
        if not isinstance(data.get("prices"), list):
            raise IGError("missing-prices")
        return data["prices"], meta.get("allowance") or {}

    def close(self):
        try:
            if "CST" in self.http.headers:
                self._request("DELETE", 1)
        except (IGError, requests.RequestException, ValueError):
            LOG.warning("IG session cleanup failed")
        finally:
            self.http.close()


class CFDPool:
    """Each configured profile can be selected only once in a scheduled run."""

    def __init__(self, accounts, store, factory=CFDSession):
        self.profiles = iter(accounts.items())
        self.store = store
        self.factory = factory
        self.client = None
        self.profile = None

    def close(self):
        if self.client is not None:
            self.client.close()
            self.client = None

    def _select(self):
        for name, account in self.profiles:
            if self.store.paused(name, account):
                continue
            self.profile = name
            self.client = self.factory(account)
            try:
                self.client.login()
            except IGError as exc:
                self.close()
                self.store.event(name, "login", exc.code)
                if exc.http != 401 and exc.code not in {
                    "no-unambiguous-CFD", "CFD-verification-failed", "invalid-timezoneOffset",
                    "error.public-api.failure.kyc.required", "error.security.client-suspended",
                    "service.security.authentication.failure-client-documents-required",
                    "error.security.api-key-disabled", "error.security.api-key-revoked",
                    "error.public-api.failure.preferred.account.disabled",
                }:
                    raise
                if exc.code.endswith(("documents-required", "client-suspended", "api-key-disabled",
                                      "api-key-revoked", "account.disabled", "kyc.required")):
                    self.store.pause(name, account, exc.code)
                continue
            self.account = account
            self.store.event(name, "login", "CFD")
            return
        raise RuntimeError("No eligible CFD profiles; check account events and allowances")

    def fetch(self, epic, resolution, start, end):
        while True:
            if self.client is None:
                self._select()
            try:
                rows, allowance = self.client.history(epic, resolution, start, end)
            except IGError as exc:
                self.store.event(self.profile, epic + "/" + resolution, exc.code)
                if exc.code == QUOTA:
                    self.store.exhausted(self.profile, self.account)
                elif exc.http != 401:
                    raise
                self.close()
                continue
            offset = self.client.zone.utcoffset(None).total_seconds() / 3600
            self.store.allowance(self.profile, self.account, allowance)
            if allowance.get("remainingAllowance") == 0:
                self.close()
            return self.profile, offset, rows

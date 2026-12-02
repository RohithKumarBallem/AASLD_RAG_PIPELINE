"""Minimal WebHDFS client (list / read / write) built on ``requests``."""
from __future__ import annotations

import requests


class WebHDFS:
    def __init__(self, base_url: str, user: str = "root", session: requests.Session | None = None, timeout: float = 30):
        self.base, self.user, self.timeout = base_url.rstrip("/"), user, timeout
        self.s = session or requests.Session()

    def _url(self, path: str, op: str, **params) -> str:
        q = "&".join(f"{k}={v}" for k, v in {"op": op, "user.name": self.user, **params}.items())
        return f"{self.base}/webhdfs/v1{path}?{q}"

    def list(self, path: str) -> list[dict]:
        r = self.s.get(self._url(path, "LISTSTATUS"), timeout=self.timeout)
        r.raise_for_status()
        return r.json()["FileStatuses"]["FileStatus"]

    def exists(self, path: str) -> bool:
        r = self.s.get(self._url(path, "GETFILESTATUS"), timeout=self.timeout)
        return r.status_code == 200

    def mkdirs(self, path: str) -> None:
        self.s.put(self._url(path, "MKDIRS"), timeout=self.timeout).raise_for_status()

    def read(self, path: str) -> bytes:
        r = self.s.get(self._url(path, "OPEN"), timeout=self.timeout, allow_redirects=True)
        r.raise_for_status()
        return r.content

    def write(self, path: str, data: bytes, overwrite: bool = True) -> None:
        # WebHDFS create is two steps: the namenode answers 307 with the datanode to PUT to
        r = self.s.put(self._url(path, "CREATE", overwrite=str(overwrite).lower()), allow_redirects=False,
                       timeout=self.timeout)
        if r.status_code not in (307, 201):
            r.raise_for_status()
        if r.status_code == 307:
            r = self.s.put(r.headers["Location"], data=data, timeout=self.timeout)
            r.raise_for_status()

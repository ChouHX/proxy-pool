#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
ProxyPool 地区中转网关（Regional Gateway）

作用：
  在服务器上启动一个代理入口（同一端口同时支持 SOCKS5 和 HTTP 代理），
  客户端用「用户名 = 地区代码（如 US/JP/TH）+ 密码 = 网关密钥」接入，
  网关从 proxy-pool 的 SQLite 池子里挑该地区已验证 HTTPS 可用的上游代理，
  把流量中转出去，从而得到「按地区代码切换出口 IP」的能力。

用法：
  python3 gateway.py --bind 0.0.0.0 --port 10809 --key YOUR_SECRET --db /app/data/pool.db

示例：
  curl -x socks5h://US:YOUR_SECRET@SERVER:10809 https://api.ipify.org
  curl -x http://JP:YOUR_SECRET@SERVER:10809 https://api.ipify.org
  用户名写 ANY 表示任意地区随机挑一个

协议支持的上游：http / https(CONNECT) / socks5 / socks4
零第三方依赖，仅标准库。
"""
from __future__ import annotations

import argparse
import base64
import hmac
import ipaddress
import json
import os
import random
import select
import signal
import socket
import socketserver
import sqlite3
import struct
import sys
import threading
import time
from urllib.parse import urlparse

DB_PATH = "/app/data/pool.db"
KEY = ""
KEY_DB_CACHE = {"key": "", "ts": 0.0}
KEY_CACHE_TTL = 5.0          # 网关密钥从池子的 settings 表热读取，5 秒缓存
PICK_POOL = 8            # 每个地区从最快的 N 个里随机挑
CONNECT_TIMEOUT = 8.0    # 连接上游代理超时
HANDSHAKE_TIMEOUT = 10.0 # 与上游 / 客户端握手超时
RELAY_TIMEOUT = 600.0    # 空闲多久断开
COUNTRY_HINT = "US, JP, TH, IN, DE, GB, SG, HK, KR, CA, ID, MX, ANY"

_log_lock = threading.Lock()
_penalty_lock = threading.Lock()
_PENALTY: dict[str, tuple[float, float]] = {}   # url -> (失效截止时间, 当前罚分ms)


def penalize(url: str, ms: int = 0) -> None:
    """标记上游失败：短期内降低其被选中的概率（可自愈，到期自动恢复）。"""
    now = time.time()
    with _penalty_lock:
        until, cur = _PENALTY.get(url, (0.0, 0.0))
        if until < now:
            cur = 0.0
        cur = min(cur + ms, 60000.0)
        _PENALTY[url] = (now + 30.0, cur)


def _penalty_of(url: str) -> float:
    now = time.time()
    with _penalty_lock:
        until, cur = _PENALTY.get(url, (0.0, 0.0))
        if until < now:
            _PENALTY.pop(url, None)
            return 0.0
        return cur


def log(msg: str) -> None:
    with _log_lock:
        sys.stdout.write(time.strftime("%Y-%m-%d %H:%M:%S ") + msg + "\n")
        sys.stdout.flush()


# ─────────────────────────── 地区 → 上游代理 ───────────────────────────
def db_connect() -> sqlite3.Connection:
    con = sqlite3.connect(DB_PATH, timeout=3.0)
    con.row_factory = sqlite3.Row
    return con


DIRECT_ALIAS = ("DIRECT", "LOCAL", "SERVER", "本机", "直连")


def is_direct(country: str) -> bool:
    return (country or "").strip().upper() in DIRECT_ALIAS


def pick_candidates(country: str, n: int = 5) -> list[dict]:
    """按地区挑候选可用代理（最快优先、带权重随机）。country='' / ANY 表示不限地区。"""
    c = (country or "").strip().upper()
    if c in ("ANY", "AUTO", "*"):
        c = ""
    where = "alive=1 AND https_ok=1"
    args: list = []
    if c:
        where += " AND UPPER(country)=?"
        args.append(c)
    else:
        where += " AND country<>''"
    try:
        con = db_connect()
        rows = con.execute(
            "SELECT url, host, port, scheme, username, password, country, latency_ms "
            "FROM proxies WHERE %s ORDER BY latency_ms ASC LIMIT ?" % where,
            args + [PICK_POOL],
        ).fetchall()
        con.close()
    except sqlite3.Error as e:
        log(f"[gateway] db error: {e}")
        return None
    if not rows:
        return []
    rows = [dict(r) for r in rows]
    # 延迟 + 近期失败罚分 排序，再从前几名里带权随机，避免总是撞同一个抖动的上游
    for r in rows:
        r["_score"] = (r.get("latency_ms") or 99999) + _penalty_of(r.get("url") or "")
    rows.sort(key=lambda r: r["_score"])
    rows = rows[:max(n * 2, 8)]
    weights = [max(1.0, 1.0 / (1 + i * 0.6)) for i in range(len(rows))]
    picked = []
    pool = list(range(len(rows)))
    while pool and len(picked) < n:
        w = [weights[i] for i in pool]
        i = random.choices(pool, weights=w, k=1)[0]
        picked.append(rows[i])
        pool.remove(i)
    return picked


def split_host_port(target: str) -> tuple[str, int]:
    """解析 host:port，支持 [ipv6]:port。"""
    target = target.strip()
    if target.startswith("["):
        end = target.find("]")
        if end < 0:
            raise ValueError("bad target")
        host = target[1:end]
        rest = target[end + 1:]
        port = int(rest[1:]) if rest.startswith(":") else 443
        return host, port
    if target.count(":") == 1:
        host, port = target.rsplit(":", 1)
        return host, int(port)
    if target.count(":") > 1:          # 裸 IPv6
        return target, 443
    return target, 443


def _recv_exact(sock: socket.socket, n: int, timeout: float) -> bytes:
    buf = b""
    end = time.time() + timeout
    while len(buf) < n:
        left = end - time.time()
        if left <= 0:
            raise socket.timeout("recv 超时")
        sock.settimeout(min(left, 5.0))
        chunk = sock.recv(n - len(buf))
        if not chunk:
            raise ConnectionError("连接被对端关闭")
        buf += chunk
    return buf


def _recv_http_head(sock: socket.socket, timeout: float) -> bytes:
    buf = b""
    end = time.time() + timeout
    while b"\r\n\r\n" not in buf:
        left = end - time.time()
        if left <= 0:
            raise socket.timeout("等待 HTTP 响应头超时")
        sock.settimeout(min(left, 5.0))
        chunk = sock.recv(4096)
        if not chunk:
            break
        buf += chunk
        if len(buf) > 65536:
            break
    return buf


def _http_headers(status_line: bytes, head: bytes) -> int:
    if not status_line.startswith(b"HTTP/"):
        raise ConnectionError(f"非 HTTP 响应: {status_line[:60]!r}")
    parts = status_line.split(b" ", 2)
    try:
        return int(parts[1])
    except (IndexError, ValueError):
        raise ConnectionError(f"无法解析响应码: {status_line[:60]!r}")


def tcp_connect(host: str, port: int, timeout: float) -> socket.socket:
    return socket.create_connection((host, port), timeout=timeout)


def http_connect_handshake(sock: socket.socket, host: str, port: int,
                           user: str = "", pwd: str = "", timeout: float = 8.0) -> None:
    auth = ""
    if user or pwd:
        tok = base64.b64encode(f"{user}:{pwd}".encode()).decode()
        auth = f"Proxy-Authorization: Basic {tok}\r\n"
    authority = f"{host}:{port}"
    if ":" in host:
        authority = f"[{host}]:{port}"
    req = (f"CONNECT {authority} HTTP/1.1\r\nHost: {authority}\r\n"
           f"User-Agent: ProxyPoolGateway/1.0\r\n{auth}\r\n").encode()
    sock.settimeout(timeout)
    sock.sendall(req)
    head = _recv_http_head(sock, timeout)
    if not head:
        raise ConnectionError("上游代理无响应")
    status = _http_headers(head.split(b"\r\n", 1)[0], head)
    if status != 200:
        raise ConnectionError(f"上游代理 CONNECT 返回 {status}")


def socks5_client_handshake(sock: socket.socket, host: str, port: int,
                            user: str = "", pwd: str = "", timeout: float = 8.0) -> None:
    sock.settimeout(timeout)
    methods = b"\x00\x02" if (user or pwd) else b"\x00"
    sock.sendall(b"\x05" + bytes([len(methods)]) + methods)
    ver, method = _recv_exact(sock, 2, timeout)
    if ver != 5:
        raise ConnectionError("socks5 版本错误")
    if method == 0x02:
        u = user.encode()
        p = pwd.encode()
        if len(u) > 255 or len(p) > 255:
            raise ConnectionError("socks5 账号过长")
        sock.sendall(b"\x01" + bytes([len(u)]) + u + bytes([len(p)]) + p)
        aver, astat = _recv_exact(sock, 2, timeout)
        if astat != 0:
            raise ConnectionError("socks5 认证失败")
    elif method != 0x00:
        raise ConnectionError(f"socks5 无可用认证方式: {method}")
    try:
        ip = ipaddress.ip_address(host)
        addr = (b"\x01" + ip.packed) if ip.version == 4 else (b"\x04" + ip.packed)
    except ValueError:
        hb = host.encode()
        if len(hb) > 255:
            raise ConnectionError("域名过长")
        addr = b"\x03" + bytes([len(hb)]) + hb
    sock.sendall(b"\x05\x01\x00" + addr + struct.pack(">H", port))
    head = _recv_exact(sock, 4, timeout)
    if head[1] != 0:
        raise ConnectionError(f"socks5 连接失败 rep={head[1]}")
    atyp = head[3]
    if atyp == 1:
        _recv_exact(sock, 6, timeout)
    elif atyp == 4:
        _recv_exact(sock, 18, timeout)
    elif atyp == 3:
        n = _recv_exact(sock, 1, timeout)[0]
        _recv_exact(sock, n + 2, timeout)
    else:
        raise ConnectionError("socks5 响应 atyp 错误")


def socks4_client_handshake(sock: socket.socket, host: str, port: int,
                            user: str = "", timeout: float = 8.0) -> None:
    """socks4a：域名以 0.0.0.x 形式给出。"""
    sock.settimeout(timeout)
    uid = user.encode()
    try:
        ip = ipaddress.ip_address(host)
        if ip.version != 4:
            raise ValueError
        ipb = ip.packed
        tail = b""
    except ValueError:
        ipb = b"\x00\x00\x00\x01"
        tail = host.encode() + b"\x00"
    sock.sendall(b"\x04\x01" + struct.pack(">H", port) + ipb + uid + b"\x00" + tail)
    resp = _recv_exact(sock, 8, timeout)
    if resp[1] != 0x5A:
        raise ConnectionError(f"socks4 连接失败 code={resp[1]}")


def open_upstream(up: dict, host: str, port: int) -> tuple[socket.socket, str]:
    """连单个候选上游。"""
    """
    连到上游代理，并建立到 host:port 的隧道。
    返回 (socket, scheme)。失败抛异常。
    """
    scheme = (up.get("scheme") or "http").lower()
    uuser = up.get("username") or ""
    upwd = up.get("password") or ""
    sock = tcp_connect(up["host"], int(up["port"]), CONNECT_TIMEOUT)
    try:
        if scheme in ("http", "https"):
            http_connect_handshake(sock, host, port, uuser, upwd, HANDSHAKE_TIMEOUT)
        elif scheme == "socks5":
            socks5_client_handshake(sock, host, port, uuser, upwd, HANDSHAKE_TIMEOUT)
        elif scheme == "socks4":
            socks4_client_handshake(sock, host, port, uuser, HANDSHAKE_TIMEOUT)
        else:
            raise ConnectionError(f"不支持的上游协议: {scheme}")
    except Exception:
        try:
            sock.close()
        except OSError:
            pass
        raise
    return sock, scheme


def open_any(ups: list[dict], host: str, port: int) -> tuple[socket.socket, dict]:
    """依次尝试多个候选上游，返回 (socket, 成功的上游)。"""
    last: Exception | None = None
    for up in ups[:5]:
        try:
            sock, _ = open_upstream(up, host, port)
            return sock, up
        except Exception as e:
            penalize(up.get("url") or "", 3000)
            last = e
            log(f"[gateway] 上游 {up.get('url')} -> {host}:{port} 失败，换下一个: {e}")
    raise last if last else ConnectionError("无可用上游")


def relay_penalized(client: socket.socket, upsock: socket.socket, up: dict) -> None:
    """转发并在「秒断」时给该上游记一次失败罚分，避免反复撞到抖动的代理。"""
    t0 = time.time()
    relay(client, upsock)
    if time.time() - t0 < 1.5:
        penalize(up.get("url") or "", 5000)


def relay(a: socket.socket, b: socket.socket) -> None:
    """双向转发直到任一方关闭。"""
    socks = [a, b]
    end = time.time() + RELAY_TIMEOUT
    try:
        while True:
            if time.time() > end:
                break
            try:
                r, _, _ = select.select(socks, [], [], 5.0)
            except (OSError, ValueError):
                break
            if not r:
                continue
            for s in r:
                other = b if s is a else a
                try:
                    data = s.recv(65536)
                except OSError:
                    return
                if not data:
                    return
                try:
                    other.sendall(data)
                except OSError:
                    return
                end = time.time() + RELAY_TIMEOUT
    finally:
        for s in socks:
            try:
                s.close()
            except OSError:
                pass


def current_key() -> str:
    """网关密钥：优先读 DB 的 settings.gateway_key（Web 设置页可改，热生效），
    读不到再退回命令行 --key / 环境变量 GATEWAY_KEY。"""
    now = time.time()
    if now - KEY_DB_CACHE["ts"] < KEY_CACHE_TTL:
        k = KEY_DB_CACHE["key"]
        return k or KEY
    k = ""
    try:
        con = db_connect()
        row = con.execute("SELECT v FROM settings WHERE k='gateway_key'").fetchone()
        con.close()
        if row and (row["v"] or "").strip():
            k = row["v"].strip()
    except sqlite3.Error:
        k = ""
    KEY_DB_CACHE["key"] = k
    KEY_DB_CACHE["ts"] = now
    return k or KEY


# ─────────────────────────── 鉴权 ───────────────────────────
def check_credentials(username: str, password: str) -> tuple[bool, str]:
    """用户名=地区代码，密码=网关密钥。返回 (是否通过, 说明)。"""
    u = (username or "").strip()
    if not u:
        return False, "缺少地区代码（用户名）"
    if not u.isascii() or not all(ch.isalnum() or ch in "-_" for ch in u) or len(u) > 16:
        return False, "用户名格式错误（应为 2 位地区代码，如 US / JP / ANY）"
    key = current_key()
    if not key:
        return False, "网关未配置密钥（请在 Web 设置页填写 gateway_key）"
    if not hmac.compare_digest(password or "", key):
        return False, "密码错误"
    return True, u.upper()


# ─────────────────────────── 处理客户端 ───────────────────────────
def _reject_socks5(sock: socket.socket, rep: int) -> None:
    try:
        sock.sendall(bytes([0x05, rep, 0x00, 0x01, 0, 0, 0, 0, 0, 0]))
    except OSError:
        pass


def handle_socks5(sock: socket.socket, first: bytes) -> None:
    # SOCKS5 握手（greeting）
    try:
        nmethods = _recv_exact(sock, 1, HANDSHAKE_TIMEOUT)[0]
        methods = _recv_exact(sock, nmethods, HANDSHAKE_TIMEOUT)
        if 0x02 not in methods:
            sock.sendall(b"\x05\xff")
            return
        sock.sendall(b"\x05\x02")
        # 用户名/密码子协商 RFC 1929
        ver_ulen = _recv_exact(sock, 2, HANDSHAKE_TIMEOUT)
        ulen = ver_ulen[1]
        uname = _recv_exact(sock, ulen, HANDSHAKE_TIMEOUT).decode("utf-8", "replace")
        plen = _recv_exact(sock, 1, HANDSHAKE_TIMEOUT)[0]
        passwd = _recv_exact(sock, plen, HANDSHAKE_TIMEOUT).decode("utf-8", "replace")
        ok, info = check_credentials(uname, passwd)
        if not ok:
            sock.sendall(b"\x01\x01")
            log(f"[socks5] 鉴权拒绝 user={uname!r}: {info}")
            return
        country = info
        sock.sendall(b"\x01\x00")
        # 请求
        req = _recv_exact(sock, 4, HANDSHAKE_TIMEOUT)
        if req[0] != 5:
            return
        cmd, atyp = req[1], req[3]
        if atyp == 1:
            host = socket.inet_ntoa(_recv_exact(sock, 4, HANDSHAKE_TIMEOUT))
        elif atyp == 3:
            n = _recv_exact(sock, 1, HANDSHAKE_TIMEOUT)[0]
            host = _recv_exact(sock, n, HANDSHAKE_TIMEOUT).decode("utf-8", "replace")
        elif atyp == 4:
            host = socket.inet_ntop(socket.AF_INET6, _recv_exact(sock, 16, HANDSHAKE_TIMEOUT))
        else:
            _reject_socks5(sock, 0x08)
            return
        port = struct.unpack(">H", _recv_exact(sock, 2, HANDSHAKE_TIMEOUT))[0]
    except (socket.timeout, ConnectionError, OSError):
        return
    if cmd != 0x01:
        _reject_socks5(sock, 0x07)
        return
    if is_direct(country):
        try:
            upsock, up = tcp_connect(host, port, CONNECT_TIMEOUT), {"url": "direct"}
        except Exception as e:
            log(f"[socks5] DIRECT {host}:{port} 直连失败: {e}")
            _reject_socks5(sock, 0x05)
            return
    else:
        ups = pick_candidates(country)
        if not ups:
            log(f"[socks5] 地区 {country} 暂无可用上游")
            _reject_socks5(sock, 0x01)
            return
        try:
            upsock, up = open_any(ups, host, port)
        except Exception as e:
            log(f"[socks5] 地区 {country} 上游全部失败 {host}:{port}: {e}")
            _reject_socks5(sock, 0x05)
            return
    _reject_socks5_ok = bytes([0x05, 0x00, 0x00, 0x01, 0, 0, 0, 0, 0, 0])
    sock.sendall(_reject_socks5_ok)
    log(f"[socks5] {country} {host}:{port} -> {up['url']}")
    relay_penalized(sock, upsock, up)


def handle_http_proxy(sock: socket.socket, first: bytes) -> None:
    # 读取完整请求头
    head = first
    try:
        while b"\r\n\r\n" not in head:
            sock.settimeout(HANDSHAKE_TIMEOUT)
            chunk = sock.recv(65536)
            if not chunk:
                return
            head += chunk
            if len(head) > 131072:
                return
    except OSError:
        return
    header_part, _, rest = head.partition(b"\r\n\r\n")
    lines = header_part.split(b"\r\n")
    if not lines:
        return
    try:
        parts = lines[0].decode("latin-1").split(" ")
        method, target, proto = parts[0].upper(), parts[1], parts[2]
    except Exception:
        sock.sendall(b"HTTP/1.1 400 Bad Request\r\nContent-Length: 0\r\n\r\n")
        return
    # 鉴权（Proxy-Authorization: Basic）
    user = passwd = ""
    auth_ok = False
    headers: list[tuple[str, str]] = []
    for ln in lines[1:]:
        s = ln.decode("latin-1", "replace")
        if ":" not in s:
            continue
        k, v = s.split(":", 1)
        kl = k.strip().lower()
        if kl == "proxy-authorization":
            v = v.strip()
            if v.lower().startswith("basic "):
                try:
                    raw = base64.b64decode(v[6:].encode()).decode("utf-8", "replace")
                    if ":" in raw:
                        user, passwd = raw.split(":", 1)
                except Exception:
                    pass
            continue
        if kl in ("proxy-connection", "connection"):
            continue
        headers.append((k.strip(), v.strip()))
    # 也支持把地区代码放进 URL 路径 /<country>? 仅当无 Basic 时 fallback：
    # 为兼容简单 curl，允许 X-Gateway-Country + X-Gateway-Key
    country = ""
    for k, v in headers:
        if k.lower() == "x-gateway-country":
            country = v
        elif k.lower() == "x-gateway-key":
            passwd = v
            user = user or country
    if method == "CONNECT":
        host, port = split_host_port(target)
    else:
        try:
            u = urlparse(target)
            if not u.hostname or u.scheme not in ("http", "https"):
                raise ValueError
            host, port = u.hostname, (u.port or (443 if u.scheme == "https" else 80))
        except ValueError:
            sock.sendall(b"HTTP/1.1 400 Bad Request\r\nContent-Length: 0\r\n\r\n")
            return
    ok, info = check_credentials(user, passwd)
    if not ok:
        body = f"gateway auth required: 用户名=地区代码(如 US/JP/ANY)，密码=网关密钥 ({info})\n".encode()
        sock.sendall(b"HTTP/1.1 407 Proxy Authentication Required\r\n"
                     b"Proxy-Authenticate: Basic realm=\"ProxyPoolGateway\"\r\n"
                     b"Content-Type: text/plain; charset=utf-8\r\n"
                     b"Content-Length: " + str(len(body)).encode() + b"\r\n\r\n" + body)
        log(f"[http] 鉴权拒绝 user={user!r}: {info}")
        return
    country = info
    if is_direct(country):
        try:
            upsock, up = tcp_connect(host, port, CONNECT_TIMEOUT), {"url": "direct"}
        except Exception as e:
            log(f"[http] DIRECT {host}:{port} 直连失败: {e}")
            sock.sendall(b"HTTP/1.1 502 Bad Gateway\r\nContent-Length: 0\r\n\r\n")
            return
    else:
        ups = pick_candidates(country)
        if not ups:
            body = f"no upstream proxy available for region {country}\n".encode()
            sock.sendall(b"HTTP/1.1 503 Service Unavailable\r\n"
                         b"Content-Type: text/plain\r\n"
                         b"Content-Length: " + str(len(body)).encode() + b"\r\n\r\n" + body)
            log(f"[http] 地区 {country} 暂无可用上游")
            return
        try:
            upsock, up = open_any(ups, host, port)
        except Exception as e:
            log(f"[http] 地区 {country} 上游全部失败 {host}:{port}: {e}")
            sock.sendall(b"HTTP/1.1 502 Bad Gateway\r\nContent-Length: 0\r\n\r\n")
            return
    if method == "CONNECT":
        sock.sendall(b"HTTP/1.1 200 Connection Established\r\n\r\n")
        log(f"[http] CONNECT {country} {host}:{port} -> {up['url']}")
        relay_penalized(sock, upsock, up)
        return
    # 普通 HTTP 请求：转发（通过已建立的 CONNECT 隧道，转成 origin-form）
    try:
        u = urlparse(target)
        path = u.path or "/"
        if u.query:
            path += "?" + u.query
        hdr = [f"{method} {path} HTTP/1.1"]
        have_host = False
        for k, v in headers:
            if k.lower() == "x-gateway-country" or k.lower() == "x-gateway-key":
                continue
            if k.lower() == "host":
                have_host = True
            hdr.append(f"{k}: {v}")
        if not have_host:
            hdr.insert(1, f"Host: {u.netloc}")
        hdr.append("Connection: close")
        upsock.sendall(("\r\n".join(hdr) + "\r\n\r\n").encode("latin-1") + rest)
        log(f"[http] {method} {country} {host}:{port} -> {up['url']}")
        relay_penalized(sock, upsock, up)
    except OSError:
        try:
            upsock.close()
        except OSError:
            pass


class GatewayHandler(socketserver.BaseRequestHandler):
    def handle(self) -> None:
        sock: socket.socket = self.request
        try:
            sock.settimeout(HANDSHAKE_TIMEOUT)
            first = sock.recv(1)
            if not first:
                return
            if first == b"\x05":
                handle_socks5(sock, first)
            else:
                handle_http_proxy(sock, first)
        except (socket.timeout, ConnectionError, OSError):
            pass
        finally:
            try:
                sock.close()
            except OSError:
                pass


class ThreadedServer(socketserver.ThreadingMixIn, socketserver.TCPServer):
    allow_reuse_address = True
    daemon_threads = True
    request_queue_size = 512


def main() -> int:
    global DB_PATH, KEY
    ap = argparse.ArgumentParser(description="ProxyPool 地区中转网关（SOCKS5 + HTTP 同端口）")
    ap.add_argument("--bind", default="127.0.0.1", help="监听地址（默认 127.0.0.1）")
    ap.add_argument("--port", type=int, default=10809, help="监听端口（默认 10809）")
    ap.add_argument("--key", default=os.environ.get("GATEWAY_KEY", ""),
                    help="网关密钥（客户端密码；也可用环境变量 GATEWAY_KEY）")
    ap.add_argument("--db", default=os.environ.get("POOL_DB", DB_PATH),
                    help="proxy-pool 的 SQLite 路径（默认 /app/data/pool.db）")
    args = ap.parse_args()
    DB_PATH = args.db
    KEY = args.key or ""
    if not os.path.exists(DB_PATH):
        print(f"警告：数据库 {DB_PATH} 不存在，网关会持续重试查询", file=sys.stderr)
    if not current_key():
        print("警告：尚未配置网关密钥，请到 Web 设置页填写 gateway_key"
              "（或用 --key / 环境变量 GATEWAY_KEY）", file=sys.stderr)

    srv = ThreadedServer((args.bind, args.port), GatewayHandler)
    log(f"ProxyPool Gateway 启动 -> {args.bind}:{args.port}  "
        f"（SOCKS5/HTTP 同端口，用户名=地区代码，密码=网关密钥）")
    log(f"地区代码示例: {COUNTRY_HINT}；DIRECT = 服务器本机直出")
    log("鉴权: 用户名=地区代码，密码=网关密钥（Web 设置页 → 地区网关密钥，热生效）")
    try:
        with open(DB_PATH, "rb") as _:
            pass
    except OSError:
        pass

    def _stop(*_a):
        threading.Thread(target=srv.shutdown, daemon=True).start()

    signal.signal(signal.SIGTERM, _stop)
    signal.signal(signal.SIGINT, _stop)
    try:
        srv.serve_forever(poll_interval=0.5)
    finally:
        srv.server_close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

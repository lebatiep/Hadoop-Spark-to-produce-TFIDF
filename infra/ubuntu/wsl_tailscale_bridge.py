"""Zero-admin TCP bridge exposing WSL2 Master ports on Windows Tailscale IP.

On Windows 10 + WSL2 (NAT mode), Tailscale's 100.x.y.z interface lives on the Windows
host while Hadoop NameNode & Spark Master/Driver run inside WSL2 Ubuntu. This lightweight
asyncio relay binds `<MASTER_IP>:<port>` on Windows and forwards traffic to WSL2 so
remote Ubuntu Worker Nodes (`worker-trang`, `worker-hai`) reach NameNode (:9000, :9870)
and Spark Master/Driver (:7077, :7078, :7079, :8080, :4040) seamlessly.
"""

from __future__ import annotations

import argparse
import asyncio
import logging
import subprocess

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] wsl_bridge - %(message)s",
)
logger = logging.getLogger("wsl_bridge")

DEFAULT_PORTS = (9000, 9870, 7077, 7078, 7079, 8080, 4040, 8765)


def detect_wsl_ip(distro: str = "Ubuntu") -> str:
    out = subprocess.check_output(
        ["wsl", "-d", distro, "--", "hostname", "-I"],
        text=True,
    ).strip()
    for token in out.split():
        if token.startswith("172.") or token.startswith("192.") or token.startswith("10."):
            return token
    return "127.0.0.1"


async def _pipe(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
    try:
        while True:
            data = await reader.read(65536)
            if not data:
                break
            writer.write(data)
            await writer.drain()
    except OSError:
        pass
    finally:
        try:
            writer.close()
            await writer.wait_closed()
        except OSError:
            pass


async def _handle_client(
    client_reader: asyncio.StreamReader,
    client_writer: asyncio.StreamWriter,
    target_host: str,
    target_port: int,
) -> None:
    try:
        upstream_reader, upstream_writer = await asyncio.open_connection(target_host, target_port)
    except OSError:
        try:
            # Fallback to 127.0.0.1 wslrelay if service bound loopback/0.0.0.0
            upstream_reader, upstream_writer = await asyncio.open_connection("127.0.0.1", target_port)
        except OSError:
            client_writer.close()
            return
    await asyncio.gather(
        _pipe(client_reader, upstream_writer),
        _pipe(upstream_reader, client_writer),
    )


async def run_bridge(bind_ip: str, target_ip: str, ports: tuple[int, ...]) -> None:
    servers = []
    for port in ports:
        srv = await asyncio.start_server(
            lambda r, w, p=port: _handle_client(r, w, target_ip, p),
            host=bind_ip,
            port=port,
        )
        servers.append(srv)
        logger.info("Bridging Tailscale %s:%d -> WSL2 %s:%d", bind_ip, port, target_ip, port)
    await asyncio.gather(*(s.serve_forever() for s in servers))


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bind-ip", required=True, help="Windows Tailscale IPv4 address")
    parser.add_argument("--wsl-ip", default=None, help="WSL2 eth0 IPv4 address (auto-detected if omitted)")
    parser.add_argument("--distro", default="Ubuntu", help="WSL2 distribution name")
    args = parser.parse_args()
    # Keep WSL2 VM alive continuously so background JVM daemons (NameNode, Spark Master) are never suspended
    keepalive = subprocess.Popen(
        ["wsl", "-d", args.distro, "--", "sleep", "infinity"],
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    try:
        target_ip = args.wsl_ip or detect_wsl_ip(args.distro)
        asyncio.run(run_bridge(args.bind_ip, target_ip, DEFAULT_PORTS))
    finally:
        keepalive.terminate()


if __name__ == "__main__":
    main()

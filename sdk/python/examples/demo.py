#!/usr/bin/env python3
"""
Zenith Grid OS — Python SDK Kullanım Örneği

Önce cluster'ı başlat:
  docker compose up -d && sleep 30

Token'ı al:
  TOKEN=$(docker logs zenith-node-1 2>&1 | sed 's/\\x1b\\[[0-9;]*m//g' | grep "token=" | awk -F'token=' '{print $2}' | awk '{print $1}')

Çalıştır:
  python3 examples/demo.py --token $TOKEN
"""

import argparse
import sys
import os

# SDK'yı import et (geliştirme sırasında path'e ekle).
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from zenith_client import ZenithClient, ZenithError


def main():
    parser = argparse.ArgumentParser(description="Zenith SDK Demo")
    parser.add_argument("--url", default="http://localhost:9081", help="API URL")
    parser.add_argument("--token", required=True, help="JWT token")
    args = parser.parse_args()

    # ─── Bağlantı ─────────────────────────────────────────
    print("═" * 50)
    print("  Zenith Grid OS — Python SDK Demo")
    print("═" * 50)
    print()

    client = ZenithClient(args.url, token=args.token)

    # ─── Health Check ─────────────────────────────────────
    print("─── Health Check ───")
    if client.is_healthy():
        print("  ✓ Node sağlıklı")
    else:
        print("  ✗ Node'a bağlanılamıyor")
        return

    # ─── Cluster Durumu ───────────────────────────────────
    print("\n─── Cluster ───")
    cluster = client.cluster()
    alive = cluster.get("alive_nodes", 0)
    total = cluster.get("total_nodes", 0)
    print(f"  {alive}/{total} node online")

    # ─── Fonksiyonlar ─────────────────────────────────────
    print("\n─── Functions ───")
    funcs = client.functions()
    print(f"  {len(funcs)} fonksiyon: {', '.join(funcs)}")

    # ─── Görev Çalıştırma ─────────────────────────────────
    print("\n─── Task Execution ───")

    # Ping
    print("  ping 8.8.8.8:")
    result = client.run("ping", "8.8.8.8")
    for line in result.strip().split("\n")[:3]:
        print(f"    {line}")

    # SHA-256
    print(f"\n  sha256('hello'):")
    hash_result = client.sha256("hello")
    print(f"    {hash_result}")

    # Calc
    print(f"\n  calc('2+3*4'):")
    calc_result = client.calc("2+3*4")
    print(f"    {calc_result}")

    # Sysinfo
    print(f"\n  sysinfo:")
    info = client.sysinfo()
    for line in info.strip().split("\n")[:4]:
        print(f"    {line}")

    # ─── KV Store ─────────────────────────────────────────
    print("\n─── KV Store ───")

    client.kv_put("sdk/demo", "Hello from Python SDK!")
    print("  PUT sdk/demo → 'Hello from Python SDK!'")

    value = client.kv_get("sdk/demo")
    print(f"  GET sdk/demo → '{value}'")

    client.kv_delete("sdk/demo")
    print("  DELETE sdk/demo → ✓")

    # ─── Dosya Sistemi ────────────────────────────────────
    print("\n─── File System ───")
    try:
        result = client.file_upload("sdk/test.txt", b"Zenith Grid OS rocks!")
        print(f"  UPLOAD sdk/test.txt → {result.get('chunks')} chunks, {result.get('checksum', '')[:16]}...")

        meta = client.file_get("sdk/test.txt")
        print(f"  GET sdk/test.txt → {meta.get('size')} bytes")

        client.file_delete("sdk/test.txt")
        print("  DELETE sdk/test.txt → ✓")
    except ZenithError as e:
        print(f"  File system: {e}")

    # ─── Sonuç ────────────────────────────────────────────
    print()
    print("═" * 50)
    print("  Demo tamamlandı!")
    print("═" * 50)


if __name__ == "__main__":
    main()
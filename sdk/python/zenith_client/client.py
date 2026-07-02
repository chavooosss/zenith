"""
Zenith Grid OS — Python Client SDK

Dağıtık hesaplama platformuna Python'dan bağlan.

Kullanım:
    from zenith_client import ZenithClient

    client = ZenithClient("http://localhost:9081", token="jwt-token-here")

    # Görev çalıştır
    result = client.run("ping", "8.8.8.8")
    print(result)

    # KV store
    client.kv_put("name", "Velican")
    print(client.kv_get("name"))

    # Dosya yükle / indir
    client.file_upload("hello.txt", b"Hello World!")
    data = client.file_download("hello.txt")
"""

import json
import time
from typing import Any, Dict, List, Optional
from urllib.request import Request, urlopen
from urllib.error import HTTPError, URLError
from urllib.parse import quote


class ZenithError(Exception):
    """Zenith API hatası."""

    def __init__(self, message: str, status_code: int = 0):
        super().__init__(message)
        self.status_code = status_code


class ZenithClient:
    """Zenith Grid OS istemcisi.

    Bu sınıf tüm Zenith REST API'lerini sarmallar.
    Her metod bir API endpoint'ine karşılık gelir.

    Args:
        base_url: Zenith node adresi (örn: "http://localhost:9081")
        token: JWT authentication token (node loglarından alınır)
        timeout: HTTP istek zaman aşımı (saniye)
    """

    def __init__(
        self,
        base_url: str = "http://localhost:9081",
        token: Optional[str] = None,
        timeout: int = 30,
    ):
        # URL sonundaki / varsa kaldır.
        self.base_url = base_url.rstrip("/")
        self.token = token
        self.timeout = timeout

    # ═══════════════════════════════════════════════════════════
    # Dahili HTTP yardımcıları
    # ═══════════════════════════════════════════════════════════

    def _headers(self) -> Dict[str, str]:
        """HTTP header'larını oluştur."""
        headers = {"Content-Type": "application/json"}
        if self.token:
            headers["Authorization"] = f"Bearer {self.token}"
        return headers

    def _request(
        self,
        method: str,
        path: str,
        data: Any = None,
        content_type: str = "application/json",
    ) -> Dict:
        """HTTP isteği gönder ve JSON yanıt döndür.

        Bu SDK'nın kalbi — tüm metodlar bunu kullanır.
        urllib kullanıyoruz (requests yerine) çünkü
        sıfır ek bağımlılık istiyoruz.

        Args:
            method: HTTP metodu (GET, POST, PUT, DELETE)
            path: API yolu (örn: "/v1/tasks")
            data: Gönderilecek veri (dict veya bytes)
            content_type: İçerik tipi

        Returns:
            JSON yanıt (dict)

        Raises:
            ZenithError: API hatası
        """
        url = f"{self.base_url}{path}"

        # Veriyi hazırla.
        if isinstance(data, dict):
            body = json.dumps(data).encode("utf-8")
        elif isinstance(data, bytes):
            body = data
        elif isinstance(data, str):
            body = data.encode("utf-8")
        else:
            body = None

        # Header'ları oluştur.
        headers = {}
        if self.token:
            headers["Authorization"] = f"Bearer {self.token}"
        if body is not None:
            headers["Content-Type"] = content_type

        # İsteği oluştur.
        req = Request(url, data=body, headers=headers, method=method)

        try:
            with urlopen(req, timeout=self.timeout) as resp:
                raw = resp.read().decode("utf-8")
                if raw:
                    try:
                        return json.loads(raw)
                    except json.JSONDecodeError:
                        return {"raw": raw}
                return {}
        except HTTPError as e:
            body = e.read().decode("utf-8", errors="replace")
            try:
                err = json.loads(body)
                msg = err.get("error", body)
            except json.JSONDecodeError:
                msg = body
            raise ZenithError(msg, status_code=e.code)
        except URLError as e:
            raise ZenithError(f"Connection failed: {e.reason}")

    # ═══════════════════════════════════════════════════════════
    # Cluster & Health — Küme durumu
    # ═══════════════════════════════════════════════════════════

    def health(self) -> Dict:
        """Node sağlık durumunu kontrol et.

        Returns:
            {"health": {"state": "running", "ready": true, ...}}
        """
        return self._request("GET", "/health")

    def status(self) -> Dict:
        """Node detaylı durumu (metrikler dahil).

        Returns:
            {"node": {...}, "health": {...}, "report": {"metrics": {...}}}
        """
        return self._request("GET", "/v1/status")

    def cluster(self) -> Dict:
        """Tüm cluster node'larının durumu.

        Returns:
            {"nodes": [...], "alive_nodes": 3, "total_nodes": 3}
        """
        return self._request("GET", "/v1/cluster")

    def is_healthy(self) -> bool:
        """Node sağlıklı mı? (basit bool kontrol)"""
        try:
            h = self.health()
            return h.get("health", {}).get("ready", False)
        except ZenithError:
            return False

    # ═══════════════════════════════════════════════════════════
    # Tasks — Görev çalıştırma
    # ═══════════════════════════════════════════════════════════

    def functions(self) -> List[str]:
        """Kullanılabilir fonksiyon listesi.

        Returns:
            ["ping", "echo", "sha256", ...]
        """
        resp = self._request("GET", "/v1/functions")
        return resp.get("functions", [])

    def submit(self, command: str, input_data: str = "") -> str:
        """Görev gönder (asenkron — task_id döner).

        Args:
            command: Fonksiyon adı (örn: "ping")
            input_data: Girdi verisi (örn: "8.8.8.8")

        Returns:
            task_id (UUID string)
        """
        resp = self._request(
            "POST",
            "/v1/tasks",
            {"command": command, "input": input_data},
        )
        return resp.get("task_id", "")

    def get_task(self, task_id: str) -> Dict:
        """Görev durumunu sorgula.

        Args:
            task_id: submit() metodundan dönen ID

        Returns:
            {"id": "...", "status": {...}, "output_text": "..."}
        """
        return self._request("GET", f"/v1/tasks/{task_id}")

    def run(self, command: str, input_data: str = "", timeout: int = 10) -> str:
        """Görev çalıştır ve sonucu bekle (senkron).

        Bu en kullanışlı metod — gönder, bekle, sonucu döndür.

        Args:
            command: Fonksiyon adı
            input_data: Girdi verisi
            timeout: Maksimum bekleme süresi (saniye)

        Returns:
            Görev çıktısı (string)

        Raises:
            ZenithError: Timeout veya hata

        Örnek:
            result = client.run("sha256", "hello")
            # "2cf24dba5fb0a30e26e83b2ac5b9e29e..."
        """
        task_id = self.submit(command, input_data)

        # Sonucu bekle — 500ms aralıklarla kontrol et.
        deadline = time.time() + timeout
        while time.time() < deadline:
            time.sleep(0.5)
            try:
                task = self.get_task(task_id)
                status = task.get("status", {})

                # Tamamlandı mı?
                if isinstance(status, dict) and "completed" in status:
                    output = task.get("output_text", "")
                    return output if output else "(empty output)"

                # Başarısız mı?
                if isinstance(status, dict) and "failed" in status:
                    error = task.get("result", {}).get("error", "unknown error")
                    raise ZenithError(f"Task failed: {error}")
            except ZenithError:
                raise
            except Exception:
                continue

        raise ZenithError(f"Task timeout after {timeout}s (task_id: {task_id})")

    # ═══════════════════════════════════════════════════════════
    # KV Store — Anahtar-değer deposu
    # ═══════════════════════════════════════════════════════════

    def kv_put(self, key: str, value: str) -> Dict:
        """KV store'a değer yaz.

        Args:
            key: Anahtar (örn: "config/db")
            value: Değer (örn: "postgresql://localhost")
        """
        return self._request(
            "PUT",
            f"/v1/kv/{quote(key, safe='')}",
            value,
            content_type="text/plain",
        )

    def kv_get(self, key: str) -> Optional[str]:
        """KV store'dan değer oku.

        Args:
            key: Anahtar

        Returns:
            Değer (string) veya None
        """
        try:
            resp = self._request("GET", f"/v1/kv/{quote(key, safe='')}")
            return resp.get("value")
        except ZenithError as e:
            if e.status_code == 404:
                return None
            raise

    def kv_delete(self, key: str) -> Dict:
        """KV store'dan değer sil."""
        return self._request("DELETE", f"/v1/kv/{quote(key, safe='')}")

    def kv_list(self, prefix: str = "") -> List[Dict]:
        """KV store'daki tüm anahtarları listele.

        Args:
            prefix: Filtre (örn: "config/" → config/ ile başlayanlar)
        """
        resp = self._request("GET", f"/v1/kv?prefix={quote(prefix, safe='')}")
        return resp.get("entries", [])

    # ═══════════════════════════════════════════════════════════
    # Files — Dağıtık dosya sistemi
    # ═══════════════════════════════════════════════════════════

    def file_upload(
        self, path: str, data: bytes, content_type: str = "application/octet-stream"
    ) -> Dict:
        """Dosya yükle (erasure coding ile dağıtılır).

        Args:
            path: Dosya yolu (örn: "photos/vacation.jpg")
            data: Dosya içeriği (bytes)
            content_type: MIME tipi

        Returns:
            {"path": "...", "size": 1234, "chunks": 9, "checksum": "..."}
        """
        return self._request(
            "PUT",
            f"/v1/files/{quote(path, safe='/')}",
            data,
            content_type=content_type,
        )

    def file_download(self, path: str) -> bytes:
        """Dosya indir (shard'lar toplanır, decode edilir, SHA-256 doğrulanır).

        Args:
            path: Dosya yolu (örn: "photos/vacation.jpg")

        Returns:
            Dosya içeriği (bytes)

        Raises:
            ZenithError: Dosya bulunamadı veya indirme hatası
        """
        url = f"{self.base_url}/v1/files/{quote(path, safe='/')}/download"
        headers = {}
        if self.token:
            headers["Authorization"] = f"Bearer {self.token}"
        req = Request(url, headers=headers, method="GET")
        try:
            with urlopen(req, timeout=self.timeout) as resp:
                return resp.read()
        except HTTPError as e:
            body = e.read().decode("utf-8", errors="replace")
            try:
                msg = json.loads(body).get("error", body)
            except json.JSONDecodeError:
                msg = body
            raise ZenithError(msg, status_code=e.code)
        except URLError as e:
            raise ZenithError(f"Connection failed: {e.reason}")

    def file_get(self, path: str) -> Dict:
        """Dosya metadata'sını al."""
        return self._request("GET", f"/v1/files/{quote(path, safe='/')}")

    def file_delete(self, path: str) -> Dict:
        """Dosya sil."""
        return self._request("DELETE", f"/v1/files/{quote(path, safe='/')}")

    def file_list(self, prefix: str = "") -> List[Dict]:
        """Dosya listele."""
        resp = self._request("GET", f"/v1/files?prefix={quote(prefix, safe='')}")
        return resp.get("files", [])

    # ═══════════════════════════════════════════════════════════
    # Plugins — WASM eklenti yönetimi
    # ═══════════════════════════════════════════════════════════

    def plugin_upload(
        self, name: str, wasm_base64: str, description: str = ""
    ) -> Dict:
        """WASM plugin yükle.

        Args:
            name: Plugin adı (fonksiyon olarak çağrılır)
            wasm_base64: Base64 encoded WASM modülü
            description: Açıklama
        """
        return self._request(
            "POST",
            "/v1/plugins",
            {"name": name, "wasm_base64": wasm_base64, "description": description},
        )

    def plugin_list(self) -> List[Dict]:
        """Yüklü plugin listesi."""
        resp = self._request("GET", "/v1/plugins")
        return resp.get("plugins", [])

    def plugin_delete(self, name: str) -> Dict:
        """Plugin sil."""
        return self._request("DELETE", f"/v1/plugins/{quote(name, safe='')}")

    # ═══════════════════════════════════════════════════════════
    # Metrics — Sistem metrikleri
    # ═══════════════════════════════════════════════════════════

    def metrics(self) -> str:
        """Prometheus metrikleri (ham text)."""
        resp = self._request("GET", "/metrics")
        return resp.get("raw", "")

    # ═══════════════════════════════════════════════════════════
    # Convenience — Kolaylık metodları
    # ═══════════════════════════════════════════════════════════

    def ping(self, target: str = "") -> str:
        """Ping çalıştır."""
        return self.run("ping", target)

    def echo(self, message: str) -> str:
        """Echo çalıştır."""
        return self.run("echo", message)

    def sha256(self, data: str) -> str:
        """SHA-256 hash hesapla."""
        return self.run("sha256", data)

    def calc(self, expression: str) -> str:
        """Matematik hesaplama."""
        return self.run("calc", expression)

    def sysinfo(self) -> str:
        """Sistem bilgisi."""
        return self.run("sysinfo")

    def __repr__(self) -> str:
        return f"ZenithClient(base_url='{self.base_url}')"
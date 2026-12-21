import asyncio
import os
import time
from pathlib import Path
from typing import Any, Dict, List, Optional
import edge_tts
import httpx
import random
import re

# Nara Mini v1 Server များ (Altare Env Var `NARA_TTS_URLS` တွင် ကော်မာခံ၍ ၂ လုံး/၃ လုံး ထည့်သုံးနိုင်သည်)
# ဥပမာ: https://8765-server1.instabox.tech,https://8765-server2.instabox.tech
DEFAULT_NARA_TTS_URLS: List[str] = [
    "https://8765-agraiuiwlmcyorqacc75m6wtha.instabox.tech",
    # ဒုတိယ Nara Server URL ကို Altare Env Var `NARA_TTS_URLS` တွင် ကော်မာခံထည့်နိုင်သလို ဤနေရာတွင်လည်း ထည့်နိုင်သည်
]
NARA_BASE_VOICES = ("shoon", "thazin", "ko-banyar", "htet-myat")
MAX_CONCURRENT_PER_NARA_NODE = 3  # Server ၁ လုံးလျှင် ၃ ခုပြိုင် (၂ လုံးဖွင့်ထားလျှင် ၆ ခုပြိုင် ဖြစ်သွားမည်)
_EDGE_TTS_SEM: Optional[asyncio.Semaphore] = None


class SmartNaraNodePool:
    """Nara Mini Server များကို အားသည့်စက်အလိုက် မျှဝေသုံးပြီး ပိတ်/Error ဖြစ်နေသည့်စက်ကို အလိုအလျောက် ကျော်ပေးမည့် Pool"""

    def __init__(self, max_per_node: int = MAX_CONCURRENT_PER_NARA_NODE):
        self._lock = asyncio.Lock()
        self._max_per_node = max(1, max_per_node)
        self._active: Dict[str, int] = {}
        self._cooldown_until: Dict[str, float] = {}

    def get_urls(self) -> List[str]:
        raw = (os.getenv("NARA_TTS_URLS") or os.getenv("NARA_TTS_URL") or "").strip()
        urls = [u.strip().rstrip("/") for u in raw.split(",") if u.strip()]
        if not urls:
            urls = [u.strip().rstrip("/") for u in DEFAULT_NARA_TTS_URLS if u.strip()]
        return list(dict.fromkeys(urls))

    async def acquire(self, exclude: set) -> Optional[str]:
        urls = self.get_urls()
        if not urls:
            return None

        deadline = time.time() + 45.0
        while time.time() < deadline:
            async with self._lock:
                now = time.time()
                healthy = [
                    u for u in urls
                    if u not in exclude and now >= self._cooldown_until.get(u, 0.0)
                ]
                if not healthy:
                    return None

                under_cap = [u for u in healthy if self._active.get(u, 0) < self._max_per_node]
                if under_cap:
                    chosen = min(under_cap, key=lambda u: self._active.get(u, 0))
                    self._active[chosen] = self._active.get(chosen, 0) + 1
                    return chosen
            await asyncio.sleep(0.15)
        return None

    async def release(self, url: str, healthy: bool = True, cooldown_sec: float = 60.0):
        async with self._lock:
            if self._active.get(url, 0) > 0:
                self._active[url] -= 1
            if not healthy:
                self._cooldown_until[url] = time.time() + max(10.0, cooldown_sec)


NARA_NODE_POOL = SmartNaraNodePool()

DEFAULT_F5_TTS_URLS: List[str] = [
    "https://8766-agrjeeq2lk2lcpgjlr57fqsc6u.instabox.tech",
    "https://8766-agq46hnnuknng2whikvzj5v5pa.instabox.tech",
    "https://8766-agrjewnbddx4dlezlcy7ysdwuy.instabox.tech",
    "https://8766-agrjezt42w6eg27j5jmba6vz3q.instabox.tech",
    "https://8766-agrjnij3ml7d2cozsuq2ratrmi.instabox.tech",
]


class SmartF5NodePool(SmartNaraNodePool):
    def __init__(self, max_per_node: int = 1):
        super().__init__(max_per_node=max_per_node)

    def get_urls(self) -> List[str]:
        raw = (os.getenv("F5_TTS_URLS") or os.getenv("F5_TTS_URL") or "").strip()
        urls = [u.strip().rstrip("/") for u in raw.split(",") if u.strip()]
        if not urls:
            urls = [u.strip().rstrip("/") for u in DEFAULT_F5_TTS_URLS if u.strip()]
        return list(dict.fromkeys(urls))

    async def acquire(self, exclude: set, wait_timeout: float = 240.0) -> Optional[str]:
        urls = self.get_urls()
        if not urls:
            return None

        deadline = time.time() + wait_timeout
        while time.time() < deadline:
            wait_sleep = 0.25
            async with self._lock:
                now = time.time()
                candidates = [u for u in urls if u not in exclude]
                if not candidates:
                    return None
                healthy = [u for u in candidates if now >= self._cooldown_until.get(u, 0.0)]
                if healthy:
                    under_cap = [u for u in healthy if self._active.get(u, 0) < self._max_per_node]
                    if under_cap:
                        chosen = min(under_cap, key=lambda u: self._active.get(u, 0))
                        self._active[chosen] = self._active.get(chosen, 0) + 1
                        return chosen
                else:
                    soonest = min(self._cooldown_until.get(u, now) for u in candidates)
                    wait_sleep = max(0.3, min(3.0, soonest - now))
            await asyncio.sleep(wait_sleep)
        return None

    async def wake_all(self):
        urls = self.get_urls()
        if not urls:
            return
        async with httpx.AsyncClient(timeout=10.0, verify=False) as client:
            async def _ping(u: str):
                for _ in range(2):
                    try:
                        r = await client.get(f"{u}/health")
                        if r.status_code == 200:
                            return
                    except Exception:
                        pass
                    await asyncio.sleep(2.0)
            await asyncio.gather(*(_ping(u) for u in urls), return_exceptions=True)


F5_NODE_POOL = SmartF5NodePool(max_per_node=1)

# မူရင်း သီဟ/နီလာ (၂) မျိုး + Nara Mini v1 Base (၄) မျိုးမှ
# လူသားသဘာဝအတိုင်း Formant-Safe Pitch & Studio EQ Timbre ဖြင့် ပွားထားသော အသံမော်ဒယ် (၁၂) မျိုး
MINGALA_VOICE_MODELS: Dict[str, Dict[str, Any]] = {
    "my-MM-ThihaNeural": {
        "id": "my-MM-ThihaNeural",
        "name": "သီဟ (မူရင်းအသံ - Standard Male)",
        "gender": "male",
        "base_voice": "my-MM-ThihaNeural",
        "fallback_neural": "my-MM-ThihaNeural",
        "semitones": 0.0,
        "tempo": 1.0,
        "eq": "",
        "raw_passthrough": True,
    },
    "my-MM-NilarNeural": {
        "id": "my-MM-NilarNeural",
        "name": "နီလာ (မူရင်းအသံ - Standard Female)",
        "gender": "female",
        "base_voice": "my-MM-NilarNeural",
        "fallback_neural": "my-MM-NilarNeural",
        "semitones": 0.0,
        "tempo": 1.0,
        "eq": "",
        "raw_passthrough": True,
    },
    "aung_thu": {
        "id": "aung_thu",
        "name": "အောင်သူ (နွေးထွေးတည်ငြိမ် - Movie Recap)",
        "gender": "male",
        "base_voice": "ko-banyar",
        "fallback_neural": "my-MM-ThihaNeural",
        "semitones": -0.7,
        "tempo": 1.02,
        "eq": "equalizer=f=160:t=q:w=1.2:g=3.0,equalizer=f=2800:t=q:w=1.5:g=1.5",
    },
    "mg_mg": {
        "id": "mg_mg",
        "name": "မောင်မောင် (သွက်လက်ကြည်လင် - TikTok/Viral)",
        "gender": "male",
        "base_voice": "htet-myat",
        "fallback_neural": "my-MM-ThihaNeural",
        "semitones": 0.8,
        "tempo": 1.06,
        "eq": "equalizer=f=220:t=q:w=1.3:g=-1.0,equalizer=f=3200:t=q:w=1.4:g=2.5",
    },
    "kyaw_gyi": {
        "id": "kyaw_gyi",
        "name": "ကျော်ကြီး (ဩဇာပြည့်ဝ - Mystery/Horror)",
        "gender": "male",
        "base_voice": "ko-banyar",
        "fallback_neural": "my-MM-ThihaNeural",
        "semitones": -1.5,
        "tempo": 0.96,
        "eq": "equalizer=f=130:t=q:w=1.1:g=4.0,equalizer=f=6000:t=q:w=1.5:g=-1.5",
    },
    "thiha_zaw": {
        "id": "thiha_zaw",
        "name": "သီဟဇော် (ပြတ်သားမှန်ကန် - News/Knowledge)",
        "gender": "male",
        "base_voice": "htet-myat",
        "fallback_neural": "my-MM-ThihaNeural",
        "semitones": 0.0,
        "tempo": 1.00,
        "eq": "equalizer=f=2500:t=q:w=1.5:g=1.5",
    },
    "min_khant": {
        "id": "min_khant",
        "name": "မင်းခန့် (ဖော်ရွေပေါ့ပါး - Vlog/Review)",
        "gender": "male",
        "base_voice": "htet-myat",
        "fallback_neural": "my-MM-ThihaNeural",
        "semitones": 0.4,
        "tempo": 1.04,
        "eq": "equalizer=f=250:t=q:w=1.3:g=2.0,equalizer=f=3000:t=q:w=1.5:g=1.5",
    },
    "nay_lin": {
        "id": "nay_lin",
        "name": "နေလင်း (ခံစားချက်အပြည့် - Drama/Story)",
        "gender": "male",
        "base_voice": "ko-banyar",
        "fallback_neural": "my-MM-ThihaNeural",
        "semitones": -0.3,
        "tempo": 0.97,
        "eq": "equalizer=f=180:t=q:w=1.2:g=2.5,equalizer=f=7000:t=q:w=1.5:g=-2.0",
    },
    "shoon_lai": {
        "id": "shoon_lai",
        "name": "ရွှန်းလဲ့ (နူးညံ့ချိုသာ - Romance/Drama)",
        "gender": "female",
        "base_voice": "shoon",
        "fallback_neural": "my-MM-NilarNeural",
        "semitones": 0.0,
        "tempo": 0.99,
        "eq": "equalizer=f=220:t=q:w=1.2:g=2.0",
    },
    "thazin_nwe": {
        "id": "thazin_nwe",
        "name": "သဇင်နွယ် (မြူးကြွသွက်လက် - TikTok/Ads)",
        "gender": "female",
        "base_voice": "thazin",
        "fallback_neural": "my-MM-NilarNeural",
        "semitones": 0.9,
        "tempo": 1.07,
        "eq": "equalizer=f=3500:t=q:w=1.4:g=3.0",
    },
    "may_myat": {
        "id": "may_myat",
        "name": "မေမြတ် (တည်ငြိမ်ကျက်သရေရှိ - Documentary)",
        "gender": "female",
        "base_voice": "shoon",
        "fallback_neural": "my-MM-NilarNeural",
        "semitones": -0.9,
        "tempo": 0.97,
        "eq": "equalizer=f=190:t=q:w=1.2:g=3.0,equalizer=f=6500:t=q:w=1.5:g=-1.5",
    },
    "su_myat": {
        "id": "su_myat",
        "name": "ဆုမြတ် (ချစ်စဖွယ်ပေါ့ပါး - Casual Story)",
        "gender": "female",
        "base_voice": "thazin",
        "fallback_neural": "my-MM-NilarNeural",
        "semitones": 0.5,
        "tempo": 1.03,
        "eq": "equalizer=f=2800:t=q:w=1.5:g=2.0",
    },
    "hnin_pwint": {
        "id": "hnin_pwint",
        "name": "နှင်းပွင့် (ဝမ်းနည်းလွမ်းဆွေး - Emotional)",
        "gender": "female",
        "base_voice": "shoon",
        "fallback_neural": "my-MM-NilarNeural",
        "semitones": -0.5,
        "tempo": 0.94,
        "eq": "equalizer=f=170:t=q:w=1.2:g=2.5,equalizer=f=6500:t=q:w=1.5:g=-2.5",
    },
    "khin_thandar": {
        "id": "khin_thandar",
        "name": "ခင်သန္တာ (ကြည်လင်ပြတ်သား - Explainer)",
        "gender": "female",
        "base_voice": "thazin",
        "fallback_neural": "my-MM-NilarNeural",
        "semitones": 0.0,
        "tempo": 1.01,
        "eq": "equalizer=f=3000:t=q:w=1.4:g=2.0",
    },
}

LEGACY_VOICE_MAP: Dict[str, str] = {
    "shoon": "shoon_lai",
    "thazin": "khin_thandar",
    "ko-banyar": "nay_lin",
    "htet-myat": "thiha_zaw",
}
_HAS_RUBBERBAND: Optional[bool] = None


MINGALA_VOICE_MODELS.update({
    "f5_may_thu": {
        "id": "f5_may_thu",
        "name": "✨ မေသူ (F5 Studio - သဘာဝအသံ)",
        "gender": "female",
        "engine": "f5",
        "base_voice": "f5:default",
        "f5_voice": "default",
        "fallback_neural": "my-MM-NilarNeural",
        "semitones": 0.0,
        "tempo": 1.0,
        "eq": "",
        "raw_passthrough": True,
    },
    "f5_ko_lin": {
        "id": "f5_ko_lin",
        "name": "✨ ကိုလင်း (F5 Studio - တည်ငြိမ်လေးနက်)",
        "gender": "male",
        "engine": "f5",
        "base_voice": "f5:ko_lin",
        "f5_voice": "ko_lin",
        "fallback_neural": "my-MM-ThihaNeural",
        "semitones": 0.0,
        "tempo": 1.0,
        "eq": "",
        "raw_passthrough": True,
    },
    "f5_min_khant": {
        "id": "f5_min_khant",
        "name": "✨ မင်းခန့် (F5 Studio - သွက်လက်ကြည်လင်)",
        "gender": "male",
        "engine": "f5",
        "base_voice": "f5:min_khant",
        "f5_voice": "min_khant",
        "fallback_neural": "my-MM-ThihaNeural",
        "semitones": 0.0,
        "tempo": 1.0,
        "eq": "",
        "raw_passthrough": True,
    },
    "f5_su_myat": {
        "id": "f5_su_myat",
        "name": "✨ စုမြတ် (F5 Studio - နူးညံ့သဘာဝ)",
        "gender": "female",
        "engine": "f5",
        "base_voice": "f5:su_myat",
        "f5_voice": "su_myat",
        "fallback_neural": "my-MM-NilarNeural",
        "semitones": 0.0,
        "tempo": 1.0,
        "eq": "",
        "raw_passthrough": True,
    },
    "f5_hnin_wai": {
        "id": "f5_hnin_wai",
        "name": "✨ နှင်းဝေ (F5 Studio - ကြည်လင်ပြတ်သား)",
        "gender": "female",
        "engine": "f5",
        "base_voice": "f5:hnin_wai",
        "f5_voice": "hnin_wai",
        "fallback_neural": "my-MM-NilarNeural",
        "semitones": 0.0,
        "tempo": 1.0,
        "eq": "",
        "raw_passthrough": True,
    },
})
LEGACY_VOICE_MAP.update({
    "may_thu": "f5_may_thu",
    "ko_lin": "f5_ko_lin",
    "hnin_wai": "f5_hnin_wai",
})

def get_public_voice_list() -> List[Dict[str, str]]:
    """User UI တွင် ပြသရန် Voice Model (၁၄) မျိုး စာရင်း (Edge 2 + Nara Mini 12)"""
    return [
        {"id": v["id"], "name": v["name"], "gender": v["gender"]}
        for v in MINGALA_VOICE_MODELS.values()
    ]


def resolve_voice_preset(voice_id: str) -> Dict[str, Any]:
    vid = (voice_id or "").strip()
    if vid in MINGALA_VOICE_MODELS:
        return MINGALA_VOICE_MODELS[vid]
    if vid in LEGACY_VOICE_MAP:
        return MINGALA_VOICE_MODELS[LEGACY_VOICE_MAP[vid]]
    if vid.endswith("Neural") and "-" in vid:
        is_fem = any(n in vid.lower() for n in ("jenny", "nilar", "aria", "sara", "xiaoxiao", "premwadee"))
        return {
            "id": vid,
            "name": vid,
            "gender": "female" if is_fem else "male",
            "base_voice": vid,
            "fallback_neural": vid,
            "semitones": 0.0,
            "tempo": 1.0,
            "eq": "",
            "raw_passthrough": True,
        }
    return MINGALA_VOICE_MODELS["aung_thu"]


async def _run_ffmpeg(cmd: List[str]) -> tuple[int, str, str]:
    proc = await asyncio.create_subprocess_exec(
        *cmd,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
    )
    out, err = await proc.communicate()
    return proc.returncode, out.decode(errors="ignore"), err.decode(errors="ignore")


async def _check_rubberband() -> bool:
    global _HAS_RUBBERBAND
    if _HAS_RUBBERBAND is not None:
        return _HAS_RUBBERBAND
    _, out, _ = await _run_ffmpeg(["ffmpeg", "-hide_banner", "-filters"])
    _HAS_RUBBERBAND = "rubberband" in out
    return _HAS_RUBBERBAND


async def _call_nara_mini_remote_api(text: str, base_voice: str, out_wav: Path) -> bool:
    """Nara Mini Server Pool မှ အားနေသည့် Server ကို ရွေးခေါ်ပြီး Auto-Wake စောင့်နှိုး / Failover လုပ်ပေးခြင်း"""
    tried: set = set()
    timeout_cfg = httpx.Timeout(60.0, connect=20.0)

    async with httpx.AsyncClient(timeout=timeout_cfg, verify=False) as client:
        while True:
            node_url = await NARA_NODE_POOL.acquire(tried)
            if not node_url:
                return False
            tried.add(node_url)
            node_tag = node_url.replace("https://", "").replace("http://", "").split(".")[0]

            node_healthy = True
            try:
                for wake_try in range(1, 4):
                    resp = await client.post(
                        f"{node_url}/tts",
                        json={"text": text, "voice": base_voice},
                        headers={"Content-Type": "application/json"},
                    )
                    if resp.status_code == 200 and len(resp.content) > 500:
                        out_wav.write_bytes(resp.content)
                        print(f"[Nara Mini OK] node={node_tag} base={base_voice} bytes={len(resp.content)}")
                        return True

                    if resp.status_code == 500:
                        print(f"[Nara Mini Text Err 500] node={node_tag}: {resp.text[:100]}")
                        return False

                    body_low = (resp.text or "").lower()
                    # Auto-paused စက် ပြန်နိုးနေဆဲ (waking up) ဖြစ်ပါက Retry-After စောင့်ပြီး ထပ်ခေါ်မည်
                    if resp.status_code == 503 and "waking up" in body_low and wake_try < 3:
                        wait_s = float(resp.headers.get("retry-after", "4") or 4)
                        wait_s = max(2.0, min(12.0, wait_s))
                        print(f"[Nara Mini Waking Up] node={node_tag} ({wake_try}/3) -> {wait_s:.0f}s စောင့်မည်")
                        await asyncio.sleep(wait_s)
                        continue

                    # Manual pause (offline) သို့မဟုတ် Cooldown (409) ဆိုလျှင် ကျန် Server ဆီ ချက်ချင်းလွှဲမည်
                    print(f"[Nara Mini Node Unavailable HTTP {resp.status_code}] node={node_tag} -> ကျန် Server ဆီ လွှဲမည်")
                    node_healthy = False
                    break
            except Exception as exc:
                print(f"[Nara Mini Node Err] node={node_tag} ({type(exc).__name__}) -> ကျန် Server ဆီ လွှဲမည်")
                node_healthy = False
            finally:
                await NARA_NODE_POOL.release(node_url, healthy=node_healthy, cooldown_sec=60.0)


async def _call_f5_tts_remote_api(
    text: str, f5_voice: str, out_wav: Path, speed: float = 1.0, nfe_step: int = 20
) -> bool:
    """F5-Myanmar-TTS Server Pool မှ အသံထုတ်ယူခြင်း"""
    tried: set = set()
    timeout_cfg = httpx.Timeout(120.0, connect=20.0)

    async with httpx.AsyncClient(timeout=timeout_cfg, verify=False) as client:
        while True:
            node_url = await F5_NODE_POOL.acquire(tried)
            if not node_url:
                return False
            tried.add(node_url)
            node_tag = node_url.replace("https://", "").replace("http://", "").split(".")[0]
            node_healthy = True
            try:
                for wake_try in range(1, 4):
                    resp = await client.post(
                        f"{node_url}/tts",
                        json={
                            "text": text,
                            "voice": f5_voice or "default",
                            "speed": float(speed),
                            "steps": int(nfe_step),
                            "nfe_step": int(nfe_step),
                        },
                    )
                    if resp.status_code == 200 and len(resp.content) > 500:
                        out_wav.write_bytes(resp.content)
                        print(f"[F5-TTS OK] node={node_tag} voice={f5_voice} bytes={len(resp.content)}")
                        return True
                    if resp.status_code == 500:
                        print(f"[F5-TTS Err 500] node={node_tag}: {resp.text[:120]}")
                        return False
                    body_low = (resp.text or "").lower()
                    if resp.status_code in (502, 503) and ("waking" in body_low or "retry-after" in [k.lower() for k in resp.headers.keys()]):
                        try:
                            wait_s = float(resp.headers.get("Retry-After", "5"))
                        except Exception:
                            wait_s = 5.0
                        wait_s = max(2.0, min(15.0, wait_s))
                        print(f"[F5-TTS Waking Up] node={node_tag} ({wake_try}/3) -> {wait_s:.0f}s စောင့်မည်")
                        await asyncio.sleep(wait_s)
                        continue
                    print(f"[F5-TTS Node Unavailable HTTP {resp.status_code}] node={node_tag}")
                    node_healthy = False
                    break
            except Exception as exc:
                print(f"[F5-TTS Node Err] node={node_tag} ({type(exc).__name__})")
                node_healthy = False
            finally:
                await F5_NODE_POOL.release(node_url, healthy=node_healthy, cooldown_sec=60.0)


async def _synthesize_base_audio(
    text: str,
    preset: Dict[str, Any],
    raw_out_path: Path,
    direct_speed: float = 1.0,
) -> Path:
    """Base Voice (Nara Mini Server Pool သို့မဟုတ် Edge Neural) မှ အခြေခံအသံ ထုတ်ယူခြင်း"""
    base_voice = preset.get("base_voice", "")

    if preset.get("engine") == "f5" or str(base_voice).startswith("f5:"):
        f5_voice = preset.get("f5_voice") or str(base_voice).split(":", 1)[-1] or "default"
        wav_path = raw_out_path.with_suffix(".wav")
        ok = await _call_f5_tts_remote_api(text, f5_voice, wav_path)
        if ok and wav_path.exists() and wav_path.stat().st_size > 500:
            return wav_path
        print(f"[F5-TTS Fallback -> Edge] voice={preset.get('id')} text={text[:40]}...")

    if base_voice in NARA_BASE_VOICES and not preset.get("raw_passthrough"):
        wav_path = raw_out_path.with_suffix(".wav")
        ok = await _call_nara_mini_remote_api(text, base_voice, wav_path)
        if ok and wav_path.exists() and wav_path.stat().st_size > 500:
            return wav_path
        print(f"[Nara Mini Fallback -> Edge] voice={preset.get('id')} text={text[:40]}...")

    global _EDGE_TTS_SEM
    if _EDGE_TTS_SEM is None:
        _EDGE_TTS_SEM = asyncio.Semaphore(2)  # တစ်ပြိုင်နက် ၂ ခုပဲခေါ်မည် (1006 Rate Limit ကာကွယ်ရန်)

    neural_voice = preset.get("fallback_neural", "my-MM-ThihaNeural")
    if preset.get("raw_passthrough"):
        rate_pct = int(round((max(0.7, min(1.6, float(direct_speed or 1.0))) - 1.0) * 100))
        rate_str = f"{'+' if rate_pct >= 0 else ''}{rate_pct}%"
    else:
        rate_str = "+0%"

    # Edge TTS မဖတ်နိုင်သော XML / Control စာလုံးများ ရှင်းထုတ်ခြင်း
    clean_text = re.sub(r"[<>&\x00-\x1f]+", " ", str(text or "")).strip()
    clean_text = re.sub(r"\s+", " ", clean_text)
    if not clean_text or not re.search(r"[\w\u1000-\u109F]", clean_text):
        await _run_ffmpeg([
            "ffmpeg", "-y", "-f", "lavfi", "-i", "anullsrc=r=24000:cl=mono",
            "-t", "0.35", "-c:a", "libmp3lame", "-b:a", "64k", str(raw_out_path),
        ])
        return raw_out_path

    alt_voice = "my-MM-NilarNeural" if "Thiha" in neural_voice else "my-MM-ThihaNeural"
    attempts = [
        (neural_voice, rate_str),
        (neural_voice, rate_str),
        (neural_voice, "+0%"),
        (neural_voice, "+0%"),
        (neural_voice, "+0%"),
    ]
    last_err: Optional[Exception] = None
    for idx_try, (v_name, v_rate) in enumerate(attempts):
        try:
            async with _EDGE_TTS_SEM:
                if idx_try > 0:
                    await asyncio.sleep(min(5.0, 1.0 * (idx_try + 1)) + random.uniform(0.2, 0.7))
                else:
                    await asyncio.sleep(random.uniform(0.10, 0.25))
                comm = edge_tts.Communicate(clean_text, v_name, rate=v_rate, pitch="+0Hz")
                await asyncio.wait_for(comm.save(str(raw_out_path)), timeout=35.0)
            if raw_out_path.exists() and raw_out_path.stat().st_size > 200:
                return raw_out_path
            raise RuntimeError("Edge TTS returned empty audio")
        except Exception as e:
            last_err = e
            print(f"[Edge TTS Retry {idx_try + 1}/{len(attempts)} | {v_name}]: {e}")

    raise RuntimeError(f"Edge TTS failed after {len(attempts)} retries: {last_err}")


async def apply_human_voice_sculpting(
    raw_in: Path,
    final_mp3: Path,
    preset: Dict[str, Any],
    user_speed: float = 1.0,
):
    """Formant-Preserved Pitch + Voice Color EQ + Broadcast Compressor ဖြင့် အသံ ၁၂ မျိုး ပုံဖော်ခြင်း"""
    semitones = float(preset.get("semitones", 0.0))
    base_tempo = float(preset.get("tempo", 1.0))
    total_tempo = max(0.75, min(1.65, base_tempo * float(user_speed or 1.0)))
    pitch_ratio = 2.0 ** (semitones / 12.0)
    eq_filter = (preset.get("eq") or "").strip()

    has_rb = await _check_rubberband()
    filters = ["aresample=24000"]

    if abs(semitones) > 0.05:
        if has_rb:
            filters.append(
                f"rubberband=pitch={pitch_ratio:.5f}:formant=preserved:tempo={total_tempo:.4f}"
            )
        else:
            safe_ratio = max(0.915, min(1.060, pitch_ratio))
            atempo_val = max(0.65, min(1.75, total_tempo / safe_ratio))
            filters.append(f"asetrate=24000*{safe_ratio:.5f}")
            filters.append("aresample=24000")
            filters.append(f"atempo={atempo_val:.4f}")
            if semitones > 0.2:
                filters.append("equalizer=f=240:t=q:w=1.2:g=2.2")
            elif semitones < -0.2:
                filters.append("equalizer=f=2900:t=q:w=1.4:g=2.0")
    elif abs(total_tempo - 1.0) > 0.01:
        filters.append(f"atempo={total_tempo:.4f}")

    if eq_filter:
        filters.append(eq_filter)

    filters.append("acompressor=threshold=-18dB:ratio=2.5:attack=15:release=120")
    filters.append("alimiter=limit=0.95")

    filter_chain = ",".join(filters)
    code, _, err = await _run_ffmpeg([
        "ffmpeg", "-y", "-threads", "1",
        "-i", str(raw_in),
        "-af", filter_chain,
        "-ar", "24000", "-ac", "1", "-b:a", "128k",
        str(final_mp3),
    ])
    if code != 0 or not final_mp3.exists():
        raise RuntimeError(f"Voice Sculpting Error: {err[-200:]}")


async def synthesize_mingala_voice(
    text: str,
    voice_id: str,
    out_mp3: Path,
    speed_mult: float = 1.0,
):
    """Nara Mini v1 (၁၂) မျိုး နှင့် Edge Neural (သီဟ/နီလာ) ဖြင့် အသံဖိုင်ထုတ်ပေးခြင်း"""
    clean_text = (text or "").strip()
    if not clean_text:
        return
    preset = resolve_voice_preset(voice_id)

    if preset.get("raw_passthrough"):
        actual_raw = await _synthesize_base_audio(clean_text, preset, out_mp3, direct_speed=speed_mult)
        if actual_raw is not None and actual_raw != out_mp3 and actual_raw.exists():
            try:
                spd = max(0.7, min(1.6, float(speed_mult or 1.0)))
                cmd = ["ffmpeg", "-y", "-i", str(actual_raw)]
                if abs(spd - 1.0) > 0.01:
                    cmd += ["-filter:a", f"atempo={spd:.3f}"]
                cmd += ["-c:a", "libmp3lame", "-b:a", "128k", str(out_mp3)]
                await _run_ffmpeg(cmd)
            finally:
                actual_raw.unlink(missing_ok=True)
        return

    tmp_raw = out_mp3.with_suffix(".raw.mp3")
    actual_raw: Optional[Path] = None
    try:
        actual_raw = await _synthesize_base_audio(clean_text, preset, tmp_raw)
        await apply_human_voice_sculpting(actual_raw, out_mp3, preset, user_speed=speed_mult)
    finally:
        tmp_raw.unlink(missing_ok=True)
        if actual_raw is not None and actual_raw != out_mp3:
            actual_raw.unlink(missing_ok=True)


async def synthesize_1min_batch_studio_tts(
    batch_items: List[Dict[str, Any]],
    voice_id: str,
    gemini_keys: List[str],
    chunks_dir: Path,
    speed_mult: float = 1.0,
) -> Dict[int, Path]:
    """F5 Node Pool အရေအတွက်အတိုင်း ပြိုင်တူမျှခိုင်းပြီး Auto-Failover ဖြင့် အသံထုတ်ပေးခြင်း"""
    valid_items = [it for it in batch_items if (it.get("translated_text") or "").strip()]
    if not valid_items:
        return {}

    chunks_dir.mkdir(parents=True, exist_ok=True)
    preset = resolve_voice_preset(voice_id)
    is_f5 = bool(preset.get("engine") == "f5" or str(preset.get("base_voice", "")).startswith("f5:"))

    node_urls = F5_NODE_POOL.get_urls() if is_f5 else []
    worker_cap = max(2, min(12, len(node_urls) * 2)) if is_f5 else 3
    sem = asyncio.Semaphore(worker_cap)
    results: Dict[int, Path] = {}

    async def _run_one(item: Dict[str, Any]):
        idx = int(item["index"])
        txt = (item.get("translated_text") or "").strip()
        out_path = chunks_dir / f"chunk_{idx:04d}.mp3"
        async with sem:
            await synthesize_mingala_voice(txt, voice_id, out_path, speed_mult=speed_mult)
        if out_path.exists() and out_path.stat().st_size > 200:
            results[idx] = out_path

    await asyncio.gather(*(_run_one(it) for it in valid_items))
    return results

async def synthesize_mingala_clone_voice(
    text: str,
    ref_audio_path: Path,
    out_mp3: Path,
    ref_text: str = "",
    speed_mult: float = 1.0,
    fallback_gender: str = "male",
) -> bool:
    """F5 Node Pool 4 လုံးပေါ်မှာ Queue-Safe Voice Clone (Fail ဖြစ်ပါက Edge TTS တိတ်တဆိတ်မပြောင်းဘဲ Error ပြမည်)"""
    clean_text = (text or "").strip()
    if not clean_text or not ref_audio_path.exists():
        raise RuntimeError("VOICE_CLONE_FAIL: reference audio missing")

    audio_bytes = ref_audio_path.read_bytes()
    tmp_wav = out_mp3.with_suffix(".clone.wav")
    ok = False
    last_err = "no healthy F5 nodes"

    async with httpx.AsyncClient(timeout=httpx.Timeout(180.0, connect=25.0), verify=False) as client:
        for _round in range(2):
            tried: set = set()
            while True:
                try:
                    node_url = await F5_NODE_POOL.acquire(tried, wait_timeout=240.0)
                except TypeError:
                    node_url = await F5_NODE_POOL.acquire(tried)
                if not node_url:
                    break
                tried.add(node_url)
                node_tag = node_url.replace("https://", "").replace("http://", "").split(".")[0]
                node_healthy = True
                try:
                    for wake_try in range(1, 4):
                        files = {"audio": ("ref.wav", audio_bytes, "audio/wav")}
                        form_data = {"text": clean_text, "steps": "22", "speed": f"{max(0.85, min(1.30, float(speed_mult or 1.0))):.2f}"}
                        if ref_text and ref_text.strip():
                            form_data["ref_text"] = ref_text.strip()
                        resp = await client.post(f"{node_url}/clone", data=form_data, files=files)
                        if resp.status_code == 200 and len(resp.content) > 500:
                            tmp_wav.write_bytes(resp.content)
                            print(f"[F5-Clone OK] node={node_tag} bytes={len(resp.content)}")
                            ok = True
                            break
                        body_txt = (resp.text or "")[:200]
                        if resp.status_code in (502, 503, 504) and wake_try < 3:
                            await asyncio.sleep(5.0)
                            continue
                        last_err = f"{node_tag} HTTP {resp.status_code}: {body_txt}"
                        print(f"[F5-Clone Err] {last_err}")
                        # 400/422/500 ဆိုရင် Server မပျက်တာမို့ တခြား F5 တွေကို Cooldown မပိတ်ဘဲ ရပ်မည်
                        if resp.status_code in (400, 422):
                            raise RuntimeError(f"VOICE_CLONE_FAIL: {last_err}")
                        node_healthy = False
                        break
                    if ok:
                        break
                except RuntimeError:
                    raise
                except Exception as exc:
                    last_err = f"{node_tag} {type(exc).__name__}: {str(exc)[:100]}"
                    print(f"[F5-Clone NetErr] {last_err}")
                    node_healthy = False
                finally:
                    await F5_NODE_POOL.release(node_url, healthy=node_healthy, cooldown_sec=10.0)
            if ok:
                break
            await asyncio.sleep(2.0)

    if ok and tmp_wav.exists() and tmp_wav.stat().st_size > 500:
        try:
            cmd = [
                "ffmpeg", "-y", "-i", str(tmp_wav),
                "-af", "highpass=f=75,acompressor=threshold=-20dB:ratio=2:attack=15:release=120",
                "-c:a", "libmp3lame", "-b:a", "128k", str(out_mp3),
            ]
            await _run_ffmpeg(cmd)
        finally:
            tmp_wav.unlink(missing_ok=True)
        if out_mp3.exists() and out_mp3.stat().st_size > 200:
            return True

    tmp_wav.unlink(missing_ok=True)
    raise RuntimeError(f"VOICE_CLONE_FAIL: {last_err}")

import asyncio
import hashlib
import os
import random
import re
import time
from pathlib import Path
from typing import Any, Dict, List, Optional
import edge_tts
import httpx

DEFAULT_NARA_TTS_URLS: List[str] = [
    "https://8765-agraiuiwlmcyorqacc75m6wtha.instabox.tech",
]
NARA_BASE_VOICES = ("shoon", "thazin", "ko-banyar", "htet-myat")
MAX_CONCURRENT_PER_NARA_NODE = 3
_EDGE_TTS_SEM: Optional[asyncio.Semaphore] = None


class SmartNaraNodePool:
    """Nara Mini Server များကို အားသည့်စက်အလိုက် မျှဝေသုံးပြီး Failover လုပ်ပေးမည့် Pool"""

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

# Howard 0.6B + Auto-Enhance Voice Clone Server Pool
# နောက်ထပ် Server ထပ်တိုးလိုပါက Env Var `HOWARD_VOICE_URLS` တွင် ကော်မာခံထည့်နိုင်သည်
DEFAULT_HOWARD_VOICE_URLS: List[str] = [
    "https://8091-agrjewnbddx4dlezlcy7ysdwuy.instabox.tech",
    "https://8091-agrjeeq2lk2lcpgjlr57fqsc6u.instabox.tech",
    "https://8091-agq46hnnuknng2whikvzj5v5pa.instabox.tech",
    "https://8091-agrjezt42w6eg27j5jmba6vz3q.instabox.tech",
    "https://8091-agrjnij3ml7d2cozsuq2ratrmi.instabox.tech",
    "https://8091-agraiuiwlmcyorqacc75m6wtha.instabox.tech",
    "https://8091-agretnbubs5gllgni3stcxaoce.instabox.tech",
]


class SmartHowardNodePool(SmartNaraNodePool):
    """Howard 0.6B CPU Server များအတွက် max_per_node=1 Queue-Safe Load Balancer"""

    def __init__(self, max_per_node: int = 1):
        super().__init__(max_per_node=max_per_node)
        self._rr_idx = 0

    def get_urls(self, extra_urls: Optional[List[str]] = None) -> List[str]:
        raw = (os.getenv("HOWARD_VOICE_URLS") or os.getenv("HOWARD_VOICE_URL") or "").strip()
        env_urls = [u.strip().rstrip("/") for u in raw.split(",") if u.strip()]
        merged: List[str] = []
        for u in list(extra_urls or []) + env_urls + DEFAULT_HOWARD_VOICE_URLS:
            clean = str(u or "").strip().rstrip("/")
            if clean and "your-ngrok-url" not in clean and clean not in merged:
                merged.append(clean)
        return merged

    async def acquire(
        self,
        exclude: set,
        wait_timeout: float = 240.0,
        extra_urls: Optional[List[str]] = None,
    ) -> Optional[str]:
        urls = self.get_urls(extra_urls=extra_urls)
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
                        min_act = min(self._active.get(u, 0) for u in under_cap)
                        tied = [u for u in under_cap if self._active.get(u, 0) == min_act]
                        chosen = tied[self._rr_idx % len(tied)]
                        self._rr_idx += 1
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
                        r = await client.get(f"{u}/api/voice/list")
                        if r.status_code == 200:
                            return
                    except Exception:
                        pass
                    await asyncio.sleep(2.0)
            await asyncio.gather(*(_ping(u) for u in urls), return_exceptions=True)


HOWARD_NODE_POOL = SmartHowardNodePool(max_per_node=1)
_HOWARD_REGISTERED: set = set()
_HOWARD_REG_LOCKS: Dict[tuple, asyncio.Lock] = {}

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
    "thiha_recap": {
        "id": "thiha_recap",
        "name": "သီဟ Pro (Movie Recap Studio)",
        "gender": "male",
        "base_voice": "my-MM-ThihaNeural",
        "fallback_neural": "my-MM-ThihaNeural",
        "edge_only": True,
        "edge_rate": "+6%",
        "edge_pitch": "-4Hz",
        "trim_silence": False,
        "semitones": -0.75,
        "tempo": 1.01,
        "eq": "highpass=f=80,equalizer=f=150:t=q:w=1.2:g=3.0,equalizer=f=900:t=q:w=1.2:g=-2.0,equalizer=f=3500:t=q:w=1.4:g=2.0",
        "raw_passthrough": False,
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


def get_public_voice_list() -> List[Dict[str, str]]:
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
    return MINGALA_VOICE_MODELS["my-MM-ThihaNeural"]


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
                for wake_try in range(1, 3):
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
                    if resp.status_code == 503 and "waking up" in body_low and wake_try < 3:
                        wait_s = float(resp.headers.get("retry-after", "4") or 4)
                        wait_s = max(2.0, min(12.0, wait_s))
                        print(f"[Nara Mini Waking Up] node={node_tag} ({wake_try}/3) -> {wait_s:.0f}s စောင့်မည်")
                        await asyncio.sleep(wait_s)
                        continue

                    print(f"[Nara Mini Node Unavailable HTTP {resp.status_code}] node={node_tag}")
                    node_healthy = False
                    break
            except Exception as exc:
                print(f"[Nara Mini Node Err] node={node_tag} ({type(exc).__name__})")
                node_healthy = False
            finally:
                await NARA_NODE_POOL.release(node_url, healthy=node_healthy, cooldown_sec=60.0)


async def _synthesize_base_audio(
    text: str,
    preset: Dict[str, Any],
    raw_out_path: Path,
    direct_speed: float = 1.0,
) -> Path:
    base_voice = preset.get("base_voice", "")

    if base_voice in NARA_BASE_VOICES and not preset.get("raw_passthrough"):
        wav_path = raw_out_path.with_suffix(".wav")
        ok = await _call_nara_mini_remote_api(text, base_voice, wav_path)
        if ok and wav_path.exists() and wav_path.stat().st_size > 500:
            return wav_path
        print(f"[Nara Mini Fallback -> Edge] voice={preset.get('id')} text={text[:40]}...")

    global _EDGE_TTS_SEM
    if _EDGE_TTS_SEM is None:
        _EDGE_TTS_SEM = asyncio.Semaphore(3)

    neural_voice = preset.get("fallback_neural", "my-MM-ThihaNeural")
    if preset.get("raw_passthrough"):
        rate_pct = int(round((max(0.7, min(1.6, float(direct_speed or 1.0))) - 1.0) * 100))
        rate_str = f"{'+' if rate_pct >= 0 else ''}{rate_pct}%"
    else:
        rate_str = str(preset.get("edge_rate", "+0%"))
    pitch_str = str(preset.get("edge_pitch", "+0Hz"))

    clean_text = re.sub(r"[<>&\x00-\x1f]+", " ", str(text or "")).strip()
    clean_text = re.sub(r"\s+", " ", clean_text)
    if not clean_text or not re.search(r"[\w\u1000-\u109F]", clean_text):
        await _run_ffmpeg([
            "ffmpeg", "-y", "-f", "lavfi", "-i", "anullsrc=r=24000:cl=mono",
            "-t", "0.35", "-c:a", "libmp3lame", "-b:a", "64k", str(raw_out_path),
        ])
        return raw_out_path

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
                    await asyncio.sleep(random.uniform(0.02, 0.06))
                comm = edge_tts.Communicate(clean_text, v_name, rate=v_rate, pitch=pitch_str)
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
    semitones = float(preset.get("semitones", 0.0))
    base_tempo = float(preset.get("tempo", 1.0))
    total_tempo = max(0.75, min(1.65, base_tempo * float(user_speed or 1.0)))
    pitch_ratio = 2.0 ** (semitones / 12.0)
    eq_filter = (preset.get("eq") or "").strip()

    has_rb = await _check_rubberband()
    filters = ["aresample=24000"]
    if preset.get("trim_silence"):
        filters.append("silenceremove=start_periods=1:start_duration=0.02:start_threshold=-54dB")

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
    valid_items = [it for it in batch_items if (it.get("translated_text") or "").strip()]
    if not valid_items:
        return {}

    chunks_dir.mkdir(parents=True, exist_ok=True)
    sem = asyncio.Semaphore(3)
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


async def _ensure_howard_voice_registered(
    client: httpx.AsyncClient,
    node_url: str,
    voice_name: str,
    ref_audio_bytes: bytes,
    ref_text: str,
    enhance: bool = False,
    ref_filename: str = "ref.wav",
    force: bool = False,
) -> None:
    cache_key = (node_url, voice_name)
    if not force and cache_key in _HOWARD_REGISTERED:
        return
    lock = _HOWARD_REG_LOCKS.setdefault(cache_key, asyncio.Lock())
    async with lock:
        if not force and cache_key in _HOWARD_REGISTERED:
            return
        files = {"file": (ref_filename or "ref.wav", ref_audio_bytes, "audio/wav")}
        form_data = {
            "name": voice_name,
            "ref_text": (ref_text or "").strip(),
            "enhance": "true" if enhance else "false",
        }
        resp = await client.post(f"{node_url}/api/voice/clone", data=form_data, files=files)
        if resp.status_code != 200:
            raise RuntimeError(f"register HTTP {resp.status_code}: {(resp.text or '')[:180]}")
        _HOWARD_REGISTERED.add(cache_key)
        print(f"[Howard Voice Registered] voice={voice_name} enhance={enhance} node={node_url}")




async def pre_register_howard_voice_all_nodes(
    ref_audio_bytes: bytes,
    ref_text: str = "",
    enhance: bool = False,
    ref_filename: str = "ref.wav",
    custom_urls: Optional[List[str]] = None,
) -> str:
    """Register Seed-VC voice profile across all 5 Instabox nodes in parallel."""
    h = hashlib.sha256()
    h.update(ref_audio_bytes)
    h.update(b"|")
    h.update((ref_text or "").strip().encode("utf-8"))
    h.update(b"|1" if enhance else b"|0")
    voice_name = f"vc_{h.hexdigest()[:12]}"
    urls = HOWARD_NODE_POOL.get_urls(extra_urls=custom_urls)
    if not urls:
        return voice_name
    async with httpx.AsyncClient(timeout=httpx.Timeout(90.0, connect=12.0), verify=False) as client:
        async def _reg_one(u: str):
            try:
                await _ensure_howard_voice_registered(
                    client, u, voice_name, ref_audio_bytes, ref_text,
                    enhance=enhance, ref_filename=ref_filename, force=False,
                )
            except Exception as exc:
                print(f"[Seed-VC Pre-Reg Warn] {u}: {str(exc)[:100]}")
        await asyncio.gather(*(_reg_one(u) for u in urls), return_exceptions=True)
    return voice_name


async def synthesize_howard_clone_wav(
    text: str,
    ref_audio_bytes: bytes,
    ref_text: str = "",
    enhance: bool = False,
    custom_urls: Optional[List[str]] = None,
    ref_filename: str = "ref.wav",
) -> bytes:
    """Howard 0.6B + Auto-Enhance (Port 8091) မှ Voice Clone WAV ထုတ်ယူခြင်း (Voice Cache ပါဝင်သည်)"""
    clean_text = (text or "").strip()
    if not clean_text or not ref_audio_bytes:
        raise RuntimeError("VOICE_CLONE_FAIL: text or reference audio missing")

    h = hashlib.sha256()
    h.update(ref_audio_bytes)
    h.update(b"|")
    h.update((ref_text or "").strip().encode("utf-8"))
    h.update(b"|1" if enhance else b"|0")
    voice_name = f"vc_{h.hexdigest()[:12]}"

    last_err = "no healthy Howard nodes"
    async with httpx.AsyncClient(timeout=httpx.Timeout(240.0, connect=15.0), verify=False) as client:
        for _round in range(1):
            tried: set = set()
            while True:
                node_url = await HOWARD_NODE_POOL.acquire(tried, wait_timeout=240.0, extra_urls=custom_urls)
                if not node_url:
                    break
                tried.add(node_url)
                node_tag = node_url.replace("https://", "").replace("http://", "").split(".")[0]
                node_healthy = True
                try:
                    for wake_try in range(1, 3):
                        await _ensure_howard_voice_registered(
                            client, node_url, voice_name, ref_audio_bytes, ref_text,
                            enhance=enhance, ref_filename=ref_filename, force=False,
                        )
                        resp = await client.post(
                            f"{node_url}/api/tts",
                            json={
                                "text": clean_text,
                                "voice": voice_name,
                                "max_chars": 160,
                                "pause_sec": 0.15,
                                "steps": 7,
                            },
                        )
                        if resp.status_code == 200 and len(resp.content) > 500:
                            print(f"[Howard-Clone OK] node={node_tag} voice={voice_name} bytes={len(resp.content)}")
                            return resp.content

                        # Server Restart ကြောင့် Voice ပျောက်နေလျှင် ၁ ခါပြန် Register လုပ်ပြီး Retry မည်
                        if resp.status_code in (400, 404, 500):
                            _HOWARD_REGISTERED.discard((node_url, voice_name))
                            await _ensure_howard_voice_registered(
                                client, node_url, voice_name, ref_audio_bytes, ref_text,
                                enhance=enhance, ref_filename=ref_filename, force=True,
                            )
                            resp2 = await client.post(
                                f"{node_url}/api/tts",
                                json={
                                    "text": clean_text,
                                    "voice": voice_name,
                                    "max_chars": 160,
                                    "pause_sec": 0.15,
                                    "steps": 7,
                                },
                            )
                            if resp2.status_code == 200 and len(resp2.content) > 500:
                                return resp2.content
                            last_err = f"{node_tag} HTTP {resp2.status_code}: {(resp2.text or '')[:180]}"
                            break

                        if resp.status_code in (502, 503, 504) and wake_try < 3:
                            await asyncio.sleep(5.0)
                            continue

                        last_err = f"{node_tag} HTTP {resp.status_code}: {(resp.text or '')[:180]}"
                        node_healthy = False
                        break
                except Exception as exc:
                    last_err = f"{node_tag} {type(exc).__name__}: {str(exc)[:120]}"
                    print(f"[Howard-Clone Err] {last_err}")
                    node_healthy = False
                finally:
                    await HOWARD_NODE_POOL.release(node_url, healthy=node_healthy, cooldown_sec=10.0)
            await asyncio.sleep(2.0)

    raise RuntimeError(f"VOICE_CLONE_FAIL: {last_err}")


async def synthesize_mingala_clone_voice(
    text: str,
    ref_audio_path: Path,
    out_mp3: Path,
    ref_text: str = "",
    speed_mult: float = 1.0,
    fallback_gender: str = "male",
    enhance: bool = False,
) -> bool:
    """Mingala Recap Engine အတွက် Howard 0.6B + Auto-Enhance Voice Clone -> MP3"""
    clean_text = (text or "").strip()
    if not clean_text or not ref_audio_path.exists():
        raise RuntimeError("VOICE_CLONE_FAIL: reference audio missing")

    audio_bytes = ref_audio_path.read_bytes()
    wav_bytes = await synthesize_howard_clone_wav(
        clean_text,
        audio_bytes,
        ref_text=ref_text,
        enhance=enhance,
        ref_filename=ref_audio_path.name,
    )

    tmp_wav = out_mp3.with_suffix(".clone.wav")
    try:
        tmp_wav.write_bytes(wav_bytes)
        spd = max(0.80, min(1.40, float(speed_mult or 1.0)))
        af_parts = ["highpass=f=75", "acompressor=threshold=-20dB:ratio=2:attack=15:release=120"]
        if abs(spd - 1.0) > 0.01:
            af_parts.insert(0, f"atempo={spd:.3f}")
        cmd = [
            "ffmpeg", "-y", "-i", str(tmp_wav),
            "-af", ",".join(af_parts),
            "-c:a", "libmp3lame", "-b:a", "128k", str(out_mp3),
        ]
        await _run_ffmpeg(cmd)
    finally:
        tmp_wav.unlink(missing_ok=True)

    if out_mp3.exists() and out_mp3.stat().st_size > 200:
        return True
    raise RuntimeError("VOICE_CLONE_FAIL: failed to encode mp3")

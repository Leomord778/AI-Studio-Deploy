import asyncio
import base64
import inspect
import json
import math
import random
import re
import shutil
import time
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional
import httpx

from mingala_voice import synthesize_mingala_voice

APP_DIR = Path(__file__).resolve().parent

BLOCK_DURATION_SEC = 600.0  # ၁၀ မိနစ် (600s) တစ်ပိုင်းစီ ခွဲလုပ်မည်
MAX_TOTAL_SLOTS = 6
MAX_AUDIO_EXTRACT_CONCURRENT = 3  # Altare RAM မပြည့်စေရန် FFmpeg MP3 ခွဲထုတ်မှုကို ၃ ခုကန့်သတ်ထားမည်
MAX_DYNAMIC_KEY_WORKERS = 12      # Admin Panel မှ Key များထပ်ထည့်ပါက ၁၂ ခုအထိ အလိုအလျောက် Parallel ချဲ့မည်
MAX_PARALLEL_TTS = 8              # Timestamp တစ်ခုချင်းစီအတွက် Parallel TTS (Edge / Nara Mini)
TRANSLATION_PAGE_SIZE = 20        # ၁၀ မိနစ် Block အတွင်း Loop မပတ်စေရန် တစ်ခါပို့ ၂၀ ကြောင်း


class SmartAudioKeyPool:
    """Groq Key များကို အားနေသည့် Key အလိုက် အလိုအလျောက် ခွဲဝေသုံးပြီး Error/429 တက်ပါက ကျန် Key များဖြင့် အစားဝင်မည့် Pool"""

    def __init__(self):
        self._lock = asyncio.Lock()
        self._active: Dict[str, int] = {}
        self._cooldown_until: Dict[str, float] = {}
        self._dead_keys: set = set()

    async def acquire_key(self, raw_keys: List[str], exclude: set) -> Optional[str]:
        clean_keys = []
        seen = set()
        for k in raw_keys:
            ks = (k or "").strip()
            if ks and ks not in seen:
                seen.add(ks)
                clean_keys.append(ks)
        if not clean_keys:
            return None

        for _ in range(3):
            async with self._lock:
                now = time.time()
                candidates = [
                    k for k in clean_keys
                    if k not in self._dead_keys
                    and k not in exclude
                    and now >= self._cooldown_until.get(k, 0.0)
                ]
                if candidates:
                    min_load = min(self._active.get(k, 0) for k in candidates)
                    least_loaded = [k for k in candidates if self._active.get(k, 0) == min_load]
                    chosen = random.choice(least_loaded)
                    self._active[chosen] = self._active.get(chosen, 0) + 1
                    return chosen

                cooling = [k for k in clean_keys if k not in self._dead_keys and k not in exclude]
                if not cooling:
                    return None
                soonest = min(self._cooldown_until.get(k, now) for k in cooling)
                wait_sec = max(0.5, min(12.0, soonest - now))
            await asyncio.sleep(wait_sec)
        return None

    async def release_key(self, key: str, status: str = "ok", retry_after: float = 20.0):
        async with self._lock:
            if key in self._active and self._active[key] > 0:
                self._active[key] -= 1
            if status == "dead":
                self._dead_keys.add(key)
            elif status == "cooldown":
                self._cooldown_until[key] = time.time() + max(4.0, min(60.0, retry_after))


AUDIO_KEY_POOL = SmartAudioKeyPool()
_GEMINI_BACKUP_RR = 0


def sanitize_public_error(raw_err: str) -> str:
    low = (raw_err or "").lower()
    if "stt_auth" in low or "401" in low or "invalid api key" in low:
        return "MINGALA Audio Engine Authentication Error (Code: AU-401) — Admin ထံ အကြောင်းကြားပြီးပါပြီ။"
    if "stt_rate" in low or "429" in low:
        return "MINGALA Audio Engine High Traffic (Code: AU-429) — ခေတ္တစောင့်ပြီး ပြန်စမ်းပါ။"
    if "stt_" in low:
        return "MINGALA Audio Transcription Error (Code: AU-502) — Credit ပြန်အမ်းပေးပြီးပါပြီ။"
    if "node_connect" in low or "instabox" in low:
        return "MINGALA Cloud Render Node ချိတ်ဆက်မှု ယာယီပြတ်တောက်နေပါသည် (Code: RN-503)။"
    if "render_seg" in low or "ffmpeg" in low:
        return "MINGALA Video Render Engine Error (Code: VE-500) — Credit ပြန်အမ်းပေးပြီးပါပြီ။"
    return "MINGALA Processing Error (Code: SY-500) — Credit ပြန်အမ်းပေးပြီးပါပြီ။"


async def run_cmd(cmd: List[str]) -> tuple[int, str, str]:
    proc = await asyncio.create_subprocess_exec(
        *cmd,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
    )
    stdout, stderr = await proc.communicate()
    return proc.returncode, stdout.decode(errors="ignore"), stderr.decode(errors="ignore")


async def get_media_info(path: str) -> Dict[str, Any]:
    code, out, _ = await run_cmd([
        "ffprobe", "-v", "quiet", "-print_format", "json",
        "-show_format", "-show_streams", path,
    ])
    if code != 0 or not out:
        return {}
    try:
        return json.loads(out)
    except Exception:
        return {}


async def detect_speech_and_silent_chunks(video_path: str, target_len: float = 10.0) -> List[Dict[str, Any]]:
    info = await get_media_info(video_path)
    total_dur = float(info.get("format", {}).get("duration", 0))
    if total_dur <= 0:
        raise ValueError("Video duration ဖတ်မရပါ (ဖိုင်ပျက်နေနိုင်သည်)")

    _, _, err = await run_cmd([
        "ffmpeg", "-threads", "1", "-i", video_path,
        "-vn", "-af", "silencedetect=noise=-32dB:d=0.65", "-f", "null", "-",
    ])
    silences = []
    cur_start = None
    for line in err.splitlines():
        m_start = re.search(r"silence_start:\s*([\d\.]+)", line)
        m_end = re.search(r"silence_end:\s*([\d\.]+)", line)
        if m_start:
            cur_start = float(m_start.group(1))
        elif m_end and cur_start is not None:
            silences.append((cur_start, float(m_end.group(1))))
            cur_start = None
    if cur_start is not None:
        silences.append((cur_start, total_dur))

    raw_segments = []
    cursor = 0.0
    for s_start, s_end in silences:
        if s_start - cursor >= 0.35:
            raw_segments.append({"type": "speech", "start": cursor, "end": s_start})
        if s_end - s_start >= 0.35:
            raw_segments.append({"type": "silent", "start": max(cursor, s_start), "end": s_end})
        cursor = max(cursor, s_end)
    if total_dur - cursor >= 0.35:
        raw_segments.append({"type": "speech", "start": cursor, "end": total_dur})
    if not raw_segments:
        raw_segments = [{"type": "speech", "start": 0.0, "end": total_dur}]

    final_chunks = []
    idx = 0
    for seg in raw_segments:
        s, e = seg["start"], seg["end"]
        if (e - s) > target_len + 2.0:
            t = s
            while t < e:
                nxt = min(t + target_len, e)
                if nxt - t >= 0.35:
                    final_chunks.append({"index": idx, "type": seg["type"], "start": round(t, 3), "end": round(nxt, 3), "src_text": ""})
                    idx += 1
                t = nxt
        else:
            final_chunks.append({"index": idx, "type": seg["type"], "start": round(s, 3), "end": round(e, 3), "src_text": ""})
            idx += 1
    return final_chunks


async def groq_stt_block_verbose(
    mp3_path: str,
    block_idx: int,
    total_blocks: int,
    block_start: float,
    block_end: float,
    groq_keys: List[str],
    gemini_keys: Optional[List[str]] = None,
) -> List[Dict[str, Any]]:
    """၁၀ မိနစ် Block တစ်ခုကို အားနေသည့် Groq API Key ဖြင့် Timestamp အတိအကျ Transcribe လုပ်ခြင်း (မရပါက ကျန် Key အစားဝင်မည်)"""
    mp3_bytes = Path(mp3_path).read_bytes()
    tried_round = set()
    last_err = "No valid Groq audio keys"
    max_tries = max(3, len(groq_keys) * 3)

    async with httpx.AsyncClient(timeout=180.0) as client:
        for _ in range(max_tries):
            key = await AUDIO_KEY_POOL.acquire_key(groq_keys, tried_round)
            if not key and tried_round:
                tried_round.clear()
                key = await AUDIO_KEY_POOL.acquire_key(groq_keys, tried_round)
            if not key:
                break

            tried_round.add(key)
            ktag = f"...{key[-6:]}" if len(key) >= 6 else key
            try:
                res = await client.post(
                    "https://api.groq.com/openai/v1/audio/transcriptions",
                    headers={"Authorization": f"Bearer {key}"},
                    files={"file": (f"block_{block_idx}.mp3", mp3_bytes, "audio/mpeg")},
                    data={
                        "model": "whisper-large-v3-turbo",
                        "response_format": "verbose_json",
                        "timestamp_granularities[]": "segment",
                    },
                )
                if res.status_code == 200:
                    await AUDIO_KEY_POOL.release_key(key, "ok")
                    payload = res.json()
                    out_segs: List[Dict[str, Any]] = []
                    for seg in (payload.get("segments") or []):
                        txt = (seg.get("text") or "").strip()
                        if not txt:
                            continue
                        s_abs = max(block_start, min(block_end, block_start + float(seg.get("start", 0.0))))
                        e_abs = max(s_abs, min(block_end, block_start + float(seg.get("end", 0.0))))
                        out_segs.append({"start": s_abs, "end": e_abs, "text": txt})
                    if not out_segs:
                        full_txt = (payload.get("text") or "").strip()
                        if full_txt:
                            out_segs.append({"start": block_start, "end": block_end, "text": full_txt})
                    print(
                        f"[Groq 10m-Block STT OK] Block {block_idx + 1}/{total_blocks} "
                        f"({block_start:.1f}s-{block_end:.1f}s) Key {ktag} -> {len(out_segs)} segs"
                    )
                    return out_segs

                if res.status_code in (401, 403):
                    await AUDIO_KEY_POOL.release_key(key, "dead")
                    last_err = f"STT_AUTH HTTP {res.status_code}: {res.text[:120]}"
                    print(f"[Groq Key Dead] Block {block_idx + 1}/{total_blocks} Key {ktag} -> ကျန် Key အစားဝင်မည်")
                elif res.status_code == 429:
                    ra = float(res.headers.get("retry-after", "20") or 20)
                    await AUDIO_KEY_POOL.release_key(key, "cooldown", ra)
                    last_err = f"STT_RATE HTTP 429: {res.text[:120]}"
                    print(f"[Groq 429] Block {block_idx + 1}/{total_blocks} Key {ktag} -> ကျန် Key အစားဝင်မည်")
                else:
                    await AUDIO_KEY_POOL.release_key(key, "cooldown", 6.0)
                    last_err = f"STT_HTTP {res.status_code}: {res.text[:120]}"
                    print(f"[Groq HTTP {res.status_code}] Block {block_idx + 1}/{total_blocks} Key {ktag} -> ကျန် Key အစားဝင်မည်")
            except Exception as e:
                await AUDIO_KEY_POOL.release_key(key, "cooldown", 5.0)
                last_err = f"STT_NET: {type(e).__name__}: {e}"
                print(
                    f"[Groq Net Err] Block {block_idx + 1}/{total_blocks} Key {ktag} "
                    f"({type(e).__name__}: {str(e)[:120]}) -> ကျန် Key အစားဝင်မည်"
                )

        # Groq Key အားလုံးမရမှသာ Backup Gemini Audio ဖြင့် Transcribe လုပ်မည်
        if len(mp3_bytes) <= 15 * 1024 * 1024:
            for gk in (gemini_keys or []):
                g_clean = (gk or "").strip()
                if not g_clean:
                    continue
                try:
                    b64_mp3 = base64.b64encode(mp3_bytes).decode("ascii")
                    g_res = await client.post(
                        f"https://generativelanguage.googleapis.com/v1beta/models/gemini-2.5-flash:generateContent?key={g_clean}",
                        json={
                            "contents": [{
                                "parts": [
                                    {"text": "Transcribe all spoken speech with timestamps. Output ONLY lines: [start_sec-end_sec] text. Empty if silent."},
                                    {"inlineData": {"mimeType": "audio/mpeg", "data": b64_mp3}},
                                ]
                            }],
                            "generationConfig": {"temperature": 0.1},
                        },
                    )
                    if g_res.status_code == 200:
                        raw_txt = g_res.json().get("candidates", [{}])[0].get("content", {}).get("parts", [{}])[0].get("text", "").strip()
                        if not raw_txt:
                            return []
                        g_segs = []
                        for line in raw_txt.splitlines():
                            m = re.match(r"^\s*\[\s*([\d\.]+)\s*[-–]\s*([\d\.]+)\s*\]\s*(.+)$", line)
                            if m:
                                s_abs = max(block_start, min(block_end, block_start + float(m.group(1))))
                                e_abs = max(s_abs, min(block_end, block_start + float(m.group(2))))
                                g_segs.append({"start": s_abs, "end": e_abs, "text": m.group(3).strip()})
                        return g_segs or [{"start": block_start, "end": block_end, "text": raw_txt}]
                except Exception:
                    continue

    raise RuntimeError(last_err)


def build_chunks_for_block(
    raw_segments: List[Dict[str, Any]],
    block_start: float,
    block_end: float,
    target_len: float = 10.0,
) -> List[Dict[str, Any]]:
    """၁၀ မိနစ် Block တစ်ခုအတွင်း Timestamp Segment များကို ~၁၀ စက္ကန့်ဝန်းကျင် Speech/Silent Chunks အတိအကျ ဖွဲ့ခြင်း"""
    cleaned = []
    for seg in raw_segments:
        txt = re.sub(r"\s+", " ", (seg.get("text") or "").strip())
        if not txt:
            continue
        s = max(block_start, min(block_end, float(seg.get("start", block_start))))
        e = max(s, min(block_end, float(seg.get("end", s))))
        cleaned.append({"start": s, "end": e, "text": txt})
    cleaned.sort(key=lambda x: (x["start"], x["end"]))

    merged_speech: List[Dict[str, Any]] = []
    for seg in cleaned:
        if not merged_speech:
            merged_speech.append(dict(seg))
            continue
        prev = merged_speech[-1]
        if (seg["start"] - prev["end"]) <= 0.65 and (seg["end"] - prev["start"]) <= target_len:
            prev["end"] = max(prev["end"], seg["end"])
            prev["text"] = f"{prev['text']} {seg['text']}".strip()
        else:
            if seg["start"] < prev["end"]:
                seg["start"] = prev["end"]
            if seg["end"] - seg["start"] < 0.25:
                prev["end"] = max(prev["end"], seg["end"])
                prev["text"] = f"{prev['text']} {seg['text']}".strip()
            else:
                merged_speech.append(dict(seg))

    chunks: List[Dict[str, Any]] = []
    cursor = block_start

    def _append_silent_span(span_start: float, span_end: float):
        t = span_start
        while t < span_end:
            nxt = min(t + 10.0, span_end)
            if nxt - t >= 0.35:
                chunks.append({
                    "index": 0,
                    "type": "silent",
                    "start": round(t, 3),
                    "end": round(nxt, 3),
                    "src_text": "",
                })
            elif chunks:
                chunks[-1]["end"] = round(nxt, 3)
            t = nxt

    for sp in merged_speech:
        s = max(cursor, sp["start"])
        e = max(s, min(block_end, sp["end"]))
        if s - cursor >= 0.45:
            _append_silent_span(cursor, s)
        else:
            s = cursor
        if e - s < 0.35:
            e = min(block_end, s + 0.35)
        if e - s >= 0.15:
            chunks.append({
                "index": 0,
                "type": "speech",
                "start": round(s, 3),
                "end": round(e, 3),
                "src_text": sp["text"],
            })
            cursor = e

    if block_end - cursor >= 0.35:
        _append_silent_span(cursor, block_end)
    elif chunks and block_end > cursor:
        chunks[-1]["end"] = round(block_end, 3)
    if not chunks:
        _append_silent_span(block_start, block_end)
    return chunks


async def transcribe_video_10min_blocks_groq(
    video_path: Path,
    total_dur: float,
    chunks_dir: Path,
    groq_keys: List[str],
    gemini_keys: Optional[List[str]] = None,
) -> tuple[List[List[Dict[str, Any]]], List[Dict[str, Any]]]:
    """
    Dynamic Key-Scaled Groq STT Worker Pool:
    - ဗီဒီယိုကို ၁၀ မိနစ် (600s) တစ်ပိုင်းစီ ခွဲ၍ Queue ထဲထည့်မည်။
    - Admin Panel ထဲမှ Groq Key အရေအတွက်အတိုင်း Parallel Worker ဖွင့်မည် (3 Keys -> 3 Parallel, 4 Keys -> 4 Parallel...)။
    - 40/50/60 မိနစ် ဗီဒီယိုများတွင် အရင်ပြီးသွားသည့် Key/Worker က နောက်ကျန် Block များကို အလိုအလျောက် ဆက်ဆွဲလုပ်ပေးမည်။
    """
    num_blocks = max(1, math.ceil(total_dur / BLOCK_DURATION_SEC))
    unique_groq = list(dict.fromkeys(k.strip() for k in (groq_keys or []) if (k or "").strip()))
    random.shuffle(unique_groq)
    clean_gemini = list(dict.fromkeys(k.strip() for k in (gemini_keys or []) if (k or "").strip()))

    key_capacity = len(unique_groq) if unique_groq else (len(clean_gemini) or 1)
    num_workers = max(1, min(key_capacity, num_blocks, MAX_DYNAMIC_KEY_WORKERS))
    print(f"[Groq Dynamic STT Pool] {num_blocks} Blocks (10m each) | Groq Keys {len(unique_groq)} ခု -> Worker {num_workers} ခု Parallel စတင်မည်")

    stt_queue: asyncio.Queue = asyncio.Queue()
    for i in range(num_blocks):
        b_start = round(i * BLOCK_DURATION_SEC, 3)
        b_end = round(min(total_dur, (i + 1) * BLOCK_DURATION_SEC), 3)
        await stt_queue.put((i, b_start, b_end))

    extract_sem = asyncio.Semaphore(MAX_AUDIO_EXTRACT_CONCURRENT)
    block_results: Dict[int, List[Dict[str, Any]]] = {}
    abort_err: Optional[Exception] = None

    async def _stt_worker():
        nonlocal abort_err
        while abort_err is None:
            try:
                b_idx, b_start, b_end = stt_queue.get_nowait()
            except asyncio.QueueEmpty:
                break

            dur = max(0.35, round(b_end - b_start, 3))
            mp3_path = chunks_dir / f"stt_block_{b_idx}.mp3"
            try:
                async with extract_sem:
                    code, _, err = await run_cmd([
                        "ffmpeg", "-y", "-threads", "1",
                        "-ss", str(b_start), "-t", str(dur),
                        "-i", str(video_path),
                        "-vn", "-ac", "1", "-ar", "16000", "-b:a", "32k",
                        str(mp3_path),
                    ])
                    if code != 0 or not mp3_path.exists() or mp3_path.stat().st_size < 100:
                        raise RuntimeError(f"STT_EXTRACT Block {b_idx + 1}/{num_blocks}: {err[-160:]}")

                segs = await groq_stt_block_verbose(
                    str(mp3_path), b_idx, num_blocks, b_start, b_end, unique_groq, clean_gemini
                )
                block_results[b_idx] = build_chunks_for_block(segs, b_start, b_end, target_len=10.0)
            except Exception as exc:
                abort_err = exc
                break
            finally:
                mp3_path.unlink(missing_ok=True)
                stt_queue.task_done()

    await asyncio.gather(*(_stt_worker() for _ in range(num_workers)))
    if abort_err is not None:
        raise abort_err

    block_chunks_list: List[List[Dict[str, Any]]] = []
    all_chunks: List[Dict[str, Any]] = []
    global_idx = 0
    for b_idx in range(num_blocks):
        b_chunks = block_results.get(b_idx, [])
        for c in b_chunks:
            c["index"] = global_idx
            c["block_idx"] = b_idx
            all_chunks.append(c)
            global_idx += 1
        block_chunks_list.append(b_chunks)

    return block_chunks_list, all_chunks


def hex_to_ass_color(hex_color: str) -> str:
    c = (hex_color or "#eab308").lstrip("#")
    if len(c) != 6:
        return "&H0008B3EA"
    return f"&H00{c[4:6]}{c[2:4]}{c[0:2]}".upper()


def split_burmese_single_line_phrases(text: str, max_chars: int = 20) -> List[str]:
    clean = re.sub(r"\s+", " ", (text or "").strip())
    if not clean:
        return []
    raw_clauses = [c.strip() for c in re.split(r"(?<=[။၊,.!?])\s*", clean) if c.strip()]
    phrases: List[str] = []

    def is_safe_break(s: str, i: int) -> bool:
        if i <= 0 or i >= len(s):
            return False
        if s[i] == " ":
            return True
        ch = s[i]
        is_base = ("\u1000" <= ch <= "\u1021") or ("\u1023" <= ch <= "\u102A")
        return is_base and (s[i - 1] != "\u1039") and not (i + 1 < len(s) and s[i + 1] in ("\u103A", "\u1039"))

    for clause in raw_clauses:
        rem = clause
        while len(rem) > max_chars:
            cut = rem.rfind(" ", int(max_chars * 0.45), max_chars + 1)
            if cut == -1:
                for idx in range(max_chars, int(max_chars * 0.45), -1):
                    if is_safe_break(rem, idx):
                        cut = idx
                        break
            if cut == -1:
                cut = max_chars
            part = rem[:cut].strip()
            if part:
                phrases.append(part)
            rem = rem[cut:].strip()
        if rem:
            phrases.append(rem)

    if len(phrases) >= 2 and len(phrases[-1]) <= 4 and len(phrases[-2]) + len(phrases[-1]) <= max_chars + 5:
        phrases[-2] = f"{phrases[-2]} {phrases[-1]}".strip()
        phrases.pop()
    return phrases


def write_chunk_ass_subtitle(ass_path: Path, text: str, duration: float, tw: int, th: int, settings: Dict[str, Any]):
    primary_col = hex_to_ass_color(settings.get("caption_color", "#eab308"))
    stroke = settings.get("stroke_color", "#000000")
    outline_col = "&H00000000" if stroke == "none" else hex_to_ass_color(stroke)
    outline_size = 0 if stroke == "none" else 2.6
    sub_scale = float(settings.get("sub_size", 1.0))
    auto_blur = bool(settings.get("auto_blur_caption", False))
    box = settings.get("manual_blur_box") or {}

    if auto_blur and all(k in box for k in ("xMin", "xMax", "yMin", "yMax")):
        bx1, bx2 = max(0, int(tw * float(box["xMin"]))), min(tw, int(tw * float(box["xMax"])))
        by1, by2 = max(0, int(th * float(box["yMin"]))), min(th, int(th * float(box["yMax"])))
        box_w, box_h = max(80, bx2 - bx1), max(36, by2 - by1)
        cx, cy = (bx1 + bx2) // 2, (by1 + by2) // 2
        base_font = max(20, min(int(box_h * 0.62), int(th * 0.036 * sub_scale)))
        max_chars = max(10, min(26, int(box_w / max(14, base_font * 0.62))))
        pos_tag = f"{{\\an5\\pos({cx},{cy})\\clip({bx1},{by1},{bx2},{by2})}}"
    else:
        base_font = max(24, int(th * 0.038 * sub_scale))
        cx = tw // 2
        cy = max(30, min(th - 30, int(th * float(settings.get("sub_position", 88.0)) / 100.0)))
        max_chars = 18 if tw <= 720 else 30
        pos_tag = f"{{\\an5\\pos({cx},{cy})}}"

    def fmt_ass_t(sec: float) -> str:
        sec = max(0.0, sec)
        return f"{int(sec // 3600)}:{int((sec % 3600) // 60):02d}:{sec % 60:05.2f}"

    phrases = split_burmese_single_line_phrases(text, max_chars=max_chars)
    if not phrases:
        return
    total_chars = sum(max(1, len(p)) for p in phrases)
    cur_t = 0.0
    events = []
    for i, phrase in enumerate(phrases):
        end_t = duration if i == len(phrases) - 1 else min(duration, cur_t + duration * (max(1, len(phrase)) / total_chars))
        safe_phrase = phrase.replace("{", "(").replace("}", ")")
        events.append(f"Dialogue: 0,{fmt_ass_t(cur_t)},{fmt_ass_t(end_t)},Default,,0,0,0,,{pos_tag}{safe_phrase}")
        cur_t = end_t

    ass_content = f"""[Script Info]
ScriptType: v4.00+
PlayResX: {tw}
PlayResY: {th}
WrapStyle: 2
ScaledBorderAndShadow: yes

[V4+ Styles]
Format: Name, Fontname, Fontsize, PrimaryColour, SecondaryColour, OutlineColour, BackColour, Bold, Italic, Underline, StrikeOut, ScaleX, ScaleY, Spacing, Angle, BorderStyle, Outline, Shadow, Alignment, MarginL, MarginR, MarginV, Encoding
Style: Default,Noto Sans Myanmar,{base_font},{primary_col},&H000000FF,{outline_col},&H80000000,-1,0,0,0,100,100,0,0,1,{outline_size},1,5,24,24,24,1

[Events]
Format: Layer, Start, End, Style, Name, MarginL, MarginR, MarginV, Effect, Text
""" + "\n".join(events) + "\n"
    ass_path.write_text(ass_content, encoding="utf-8")


async def run_automated_qa(video_path: str, settings: Dict[str, Any]) -> Dict[str, Any]:
    errors, warnings = [], []
    info = await get_media_info(video_path)
    streams = info.get("streams", [])
    v_streams = [s for s in streams if s.get("codec_type") == "video"]
    a_streams = [s for s in streams if s.get("codec_type") == "audio"]
    if not v_streams:
        errors.append("Video stream မပါဝင်ပါ")
    if not a_streams:
        errors.append("Audio stream မပါဝင်ပါ (အသံပျောက်နေသည်)")

    v_dur = 0.0
    if v_streams and a_streams:
        v_dur = float(v_streams[0].get("duration", info.get("format", {}).get("duration", 0)))
        a_dur = float(a_streams[0].get("duration", info.get("format", {}).get("duration", 0)))
        if abs(v_dur - a_dur) > 2.0:
            errors.append(f"Video ({v_dur:.1f}s) နှင့် Audio ({a_dur:.1f}s) အရှည်ကွာဟနေသည်")

    if a_streams:
        _, _, vol_err = await run_cmd(["ffmpeg", "-threads", "1", "-i", video_path, "-vn", "-af", "volumedetect", "-f", "null", "-"])
        m_max = re.search(r"max_volume:\s*(-?\d+(\.\d+)?)\s*dB", vol_err)
        if m_max and float(m_max.group(1)) < -58.0:
            errors.append(f"အသံလုံးဝပျောက်နေ/တိုးလွန်းနေသည် ({m_max.group(1)} dB)")

    if v_streams and v_dur <= 600:
        freeze_interval = float(settings.get("freeze_interval", 0))
        max_freeze = max(25.0, float(settings.get("zoom_duration", 2.0)) + 18.0) if freeze_interval > 0 else 25.0
        _, _, frz_err = await run_cmd(["ffmpeg", "-threads", "1", "-i", video_path, "-an", "-vf", f"freezedetect=n=0.0005:d={max_freeze}", "-f", "null", "-"])
        if "freeze_start:" in frz_err:
            warnings.append(f"Static scene detected (> {max_freeze:.1f}s)")

    return {"passed": len(errors) == 0, "errors": errors, "warnings": warnings}


def _is_burmese_target(target_lang: str) -> bool:
    tl = (target_lang or "").lower()
    return ("မြန်မာ" in (target_lang or "")) or ("myanmar" in tl) or ("burmese" in tl)


def _build_translation_prompts(
    items: List[Dict[str, Any]],
    prev_context: List[str],
    settings: Dict[str, Any],
    for_structured_json: bool = False,
) -> tuple[str, str, float]:
    """Duration-Aware + Few-Shot Natural Spoken Prompt"""
    target_lang = settings.get("target_lang", "မြန်မာ (Myanmar)")
    tool = settings.get("tool", "recap")
    mode = "original" if tool == "subtitle" else settings.get("recap_mode", "original")
    is_mm = _is_burmese_target(target_lang)

    if is_mm:
        style_block = (
            "STRICT SPOKEN MYANMAR RULES:\n"
            "- Write 100% natural, vivid spoken Burmese in Myanmar Unicode script (က-အ) like a real Myanmar YouTuber / voice actor talking out loud.\n"
            "- NEVER use Romanized Burmese (like 'htaw ma-kaun', 'hna') and NEVER translate into English.\n"
            "- NEVER use literary/bookish Burmese words (NO သည်, ၏, ၌, ၍, သော, မှ, မည်, ဖြစ်သည်, လိမ့်မည်, သော်လည်း).\n"
            "- ALWAYS use natural colloquial endings/connectors (တယ်, နေတယ်, တာပါ, ပေါ့, လေ, မယ်, သွားပြီ, လိုက်တယ်, က, မှာ, နဲ့, ဒါပေမဲ့, အဲ့ဒါကြောင့်).\n"
            "- Keep every line concise so it can be spoken comfortably within its given seconds.\n"
            "- NEVER repeat phrases and NEVER output gibberish.\n\n"
            "GOOD EXAMPLES:\n"
            + (
                "[0 | 4.5s] Input: He realized the door was locked from the outside and panicked.\n"
                "Output: တံခါးက အပြင်ကနေ သော့ခတ်ထားမှန်း သိသွားတော့ သူ တော်တော်လေး ခြေမကိုင်မိလက်မကိုင်မိ ဖြစ်သွားတယ်\n"
                "[1 | 3.0s] Input: Nobody believed him at first.\n"
                "Output: အစတုန်းကတော့ သူ့စကားကို ဘယ်သူမှ မယုံကြဘူးပေါ့\n"
                if mode == "own"
                else
                "[0 | 4.0s] Input: Wait a second, why didn't you tell me earlier?\n"
                "Output: ခဏနေဦး၊ ဒီအကြောင်း ဘာလို့ စောစောက မပြောတာလဲ\n"
                "[1 | 3.5s] Input: Because I knew you wouldn't listen to me.\n"
                "Output: ပြောလည်း မင်းက နားထောင်မှာမှ မဟုတ်တာလေ\n"
            )
        )
    else:
        style_block = (
            f"STRICT SPOKEN {target_lang} RULES:\n"
            f"- Sound 100% like a real human speaking naturally out loud in {target_lang} for video dubbing.\n"
            "- Keep each line concise to fit the given duration in seconds. NEVER repeat phrases or add explanations.\n"
        )

    role_line = (
        f"You are a captivating Movie Recap storyteller narrating smoothly in natural 3rd-person spoken {target_lang}."
        if mode == "own"
        else f"You are an expert film dubbing scriptwriter translating dialogue into natural everyday spoken {target_lang}."
    )

    if for_structured_json:
        fmt_block = (
            "Return ONLY a JSON array of objects with exact keys 'id' (integer) and 'text' (string). "
            "Include EVERY input ID exactly once. Do NOT translate the PREVIOUS CONTEXT lines."
        )
    else:
        fmt_block = (
            "OUTPUT FORMAT (STRICT — NO JSON, NO MARKDOWN, NO EXPLANATION):\n"
            "Output ONLY one line per item in this exact format:\n"
            "[ID] translated spoken text\n"
            "Keep EVERY [ID] number identical to input. Do NOT translate the PREVIOUS CONTEXT lines."
        )

    sys_p = f"{role_line}\n\n{style_block}\n{fmt_block}"

    lines = []
    if prev_context:
        lines.append("PREVIOUS CONTEXT (FOR STORY CONTINUITY ONLY — DO NOT TRANSLATE):")
        for pc in prev_context[-2:]:
            lines.append(f"- {pc}")
        lines.append("")
    lines.append("LINES TO TRANSLATE:")
    for it in items:
        dur_s = round(float(it.get("dur", 5.0)), 1)
        lines.append(f"[{it['id']} | {dur_s}s] {it['text']}")

    temp = 0.45 if mode == "own" else 0.25
    return sys_p, "\n".join(lines), temp


def _is_corrupted_translation(src_text: str, trans_text: str, target_lang: str = "မြန်မာ (Myanmar)", dur_sec: float = 10.0) -> bool:
    """Loop ပတ်ခြင်း၊ အဆမတန်ရှည်ထွက်ခြင်း နှင့် Romanized/English ပြန်ထွက်ခြင်းကို စစ်ဆေးပယ်ချခြင်း"""
    t = re.sub(r"\s+", " ", (trans_text or "").strip())
    if not t:
        return True

    src_len = max(12, len((src_text or "").strip()))
    max_allowed = max(240, int(src_len * 4.2), int(max(3.0, dur_sec) * 24))
    if len(t) > max_allowed:
        return True

    compact = re.sub(r"\s+", "", t)
    if re.search(r"(.{4,30}?)\1{3,}", compact) or re.search(r"(.{2,30}?)\1{4,}", compact):
        return True
    if re.search(r"(.{4,35}?)\s+(?:\1\s+){2,}\1", t):
        return True

    if len(compact) >= 100:
        counts: Dict[str, int] = {}
        for i in range(0, len(compact) - 7, 4):
            gram = compact[i:i + 8]
            counts[gram] = counts.get(gram, 0) + 1
            if counts[gram] >= 5:
                return True

    if _is_burmese_target(target_lang) and len(compact) >= 12:
        mm_chars = len(re.findall(r"[\u1000-\u109F]", compact))
        if (mm_chars / len(compact)) < 0.35:
            return True

    return False


def _sanitize_tts_text(src_text: str, trans_text: str, dur_sec: float = 10.0) -> str:
    """TTS မသွင်းမီ နောက်ဆုံးအဆင့် Loop နှင့် အရှည်ထိန်းချုပ်ခြင်း"""
    t = re.sub(r"\s+", " ", (trans_text or "").strip())
    if not t:
        return ""
    t = re.sub(r"(.{4,30}?)\s*(?:\1\s*){2,}", r"\1 ", t).strip()
    max_len = max(240, int(max(12, len((src_text or "").strip())) * 4.2), int(max(3.0, dur_sec) * 24))
    if len(t) > max_len:
        t = t[:max_len].strip()
    return t


def _normalize_chat_endpoint(base_url: str) -> str:
    b = (base_url or "").strip().rstrip("/")
    if not b:
        return ""
    if b.endswith("/chat/completions"):
        return b
    return f"{b}/chat/completions" if b.endswith("/v1") else f"{b}/v1/chat/completions"


async def _call_single_key_openai_api(
    worker_label: str,
    base_url: str,
    model: str,
    api_key: str,
    messages: List[Dict[str, str]],
    temperature: float = 0.3,
) -> str:
    endpoint = _normalize_chat_endpoint(base_url).replace("chat.b.ai", "api.b.ai")
    headers = {
        "Authorization": f"Bearer {api_key}",
        "Content-Type": "application/json",
        "Accept": "application/json",
        "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/129.0.0.0 Safari/537.36",
        "Connection": "close",
    }
    payload = {"model": model, "messages": messages, "temperature": temperature, "max_tokens": 3072}
    async with httpx.AsyncClient(timeout=28.0, http1=True) as client:
        resp = await client.post(endpoint, headers=headers, json=payload)
        if resp.status_code != 200:
            raise RuntimeError(f"{worker_label} HTTP {resp.status_code}: {resp.text[:160]}")
        content = resp.json().get("choices", [{}])[0].get("message", {}).get("content", "")
        if not content or not str(content).strip():
            raise RuntimeError(f"{worker_label} empty response")
        return str(content).strip()


async def _call_direct_gemini_structured_batch(
    items: List[Dict[str, Any]],
    prev_context: List[str],
    settings: Dict[str, Any],
    gemini_keys: List[str],
) -> Dict[int, str]:
    """Direct Google Gemini Backup (Translation Only) — Strict JSON Schema ဖြင့် မြန်မြန်နှင့် အမှန်ကန်ဆုံး ဘာသာပြန်ခြင်း"""
    global _GEMINI_BACKUP_RR
    clean_keys = [k.strip() for k in (gemini_keys or []) if (k or "").strip()]
    if not clean_keys:
        raise RuntimeError("GEMINI_BACKUP_NO_KEYS")

    start_idx = _GEMINI_BACKUP_RR % len(clean_keys)
    _GEMINI_BACKUP_RR += 1
    ordered_keys = [clean_keys[(start_idx + i) % len(clean_keys)] for i in range(len(clean_keys))]

    sys_p, user_msg, temp = _build_translation_prompts(items, prev_context, settings, for_structured_json=True)
    valid_ids = {it["id"] for it in items}
    src_by_id = {it["id"]: it["text"] for it in items}
    dur_by_id = {it["id"]: float(it.get("dur", 10.0)) for it in items}
    target_lang = settings.get("target_lang", "မြန်မာ (Myanmar)")

    payload = {
        "systemInstruction": {"parts": [{"text": sys_p}]},
        "contents": [{"parts": [{"text": user_msg}]}],
        "generationConfig": {
            "temperature": temp,
            "maxOutputTokens": 4096,
            "responseMimeType": "application/json",
            "responseSchema": {
                "type": "ARRAY",
                "items": {
                    "type": "OBJECT",
                    "properties": {
                        "id": {"type": "INTEGER"},
                        "text": {"type": "STRING"},
                    },
                    "required": ["id", "text"],
                },
            },
        },
    }

    models_order = ["gemini-2.5-flash", "gemini-2.5-flash-lite"]
    last_err = "Gemini Backup failed"

    async with httpx.AsyncClient(timeout=35.0) as client:
        for g_key in ordered_keys:
            ktag = f"...{g_key[-6:]}" if len(g_key) >= 6 else g_key
            for model_name in models_order:
                try:
                    url = f"https://generativelanguage.googleapis.com/v1beta/models/{model_name}:generateContent?key={g_key}"
                    resp = await client.post(url, json=payload, headers={"Content-Type": "application/json"})
                    if resp.status_code != 200:
                        last_err = f"Gemini({model_name}) HTTP {resp.status_code}: {resp.text[:140]}"
                        if resp.status_code in (401, 403):
                            break
                        continue

                    raw_txt = resp.json().get("candidates", [{}])[0].get("content", {}).get("parts", [{}])[0].get("text", "").strip()
                    if not raw_txt:
                        last_err = f"Gemini({model_name}) empty text"
                        continue

                    arr = json.loads(raw_txt)
                    out: Dict[int, str] = {}
                    bad_cnt = 0
                    if isinstance(arr, list):
                        for obj in arr:
                            if not isinstance(obj, dict) or "id" not in obj:
                                continue
                            cid = int(obj["id"])
                            txt = str(obj.get("text") or "").strip()
                            if cid in valid_ids:
                                if _is_corrupted_translation(src_by_id.get(cid, ""), txt, target_lang, dur_by_id.get(cid, 10.0)):
                                    bad_cnt += 1
                                else:
                                    out[cid] = txt
                    if out:
                        print(f"[Gemini Backup OK] {model_name} Key {ktag} -> {len(out)}/{len(items)} lines (rejected={bad_cnt})")
                        return out
                    last_err = f"Gemini({model_name}) valid=0, rejected={bad_cnt}"
                except Exception as e:
                    last_err = f"Gemini({model_name}) err: {type(e).__name__}: {str(e)[:120]}"
                    continue

    raise RuntimeError(last_err)


def _parse_id_line_reply(raw_reply: str, valid_ids: set) -> Dict[int, str]:
    no_think = re.sub(r"<think>.*?</think>", "", raw_reply or "", flags=re.DOTALL | re.IGNORECASE)
    clean_reply = re.sub(r"```[a-zA-Z]*\n?", "", no_think).replace("```", "").strip()
    out: Dict[int, str] = {}
    for line in clean_reply.splitlines():
        m = re.match(r"^\s*(?:[-*•]\s*)?(?:\[\s*(\d+)(?:\s*\|[^\]]*)?\s*\]\s*[:\-|)]?|(\d+)\s*[:\-|)])\s*(.+)$", line)
        if m:
            cid = int(m.group(1) or m.group(2))
            txt = m.group(3).strip().strip('"').strip("'").strip()
            if cid in valid_ids and txt:
                out[cid] = txt
    if not out:
        for jm in re.finditer(r'"id"\s*:\s*(\d+)[^}\n]{0,60}?"(?:text|translation)"\s*:\s*"([^"\n]+)', clean_reply):
            cid = int(jm.group(1))
            if cid in valid_ids and jm.group(2).strip():
                out[cid] = jm.group(2).strip()
    return out


async def translate_items_with_openai_caller(
    items: List[Dict[str, Any]],
    prev_context: List[str],
    settings: Dict[str, Any],
    ai_caller: Callable,
    existing_map: Dict[int, str],
) -> Dict[int, str]:
    todo = [it for it in items if it["id"] not in existing_map]
    if not todo:
        return {}

    valid_ids = {it["id"] for it in todo}
    src_by_id = {it["id"]: it["text"] for it in todo}
    dur_by_id = {it["id"]: float(it.get("dur", 10.0)) for it in todo}
    target_lang = settings.get("target_lang", "မြန်မာ (Myanmar)")

    sys_p, user_msg, temp = _build_translation_prompts(todo, prev_context, settings, for_structured_json=False)
    raw_reply = await ai_caller(
        [{"role": "system", "content": sys_p}, {"role": "user", "content": user_msg}],
        temperature=temp,
    )
    raw_parsed = _parse_id_line_reply(raw_reply, valid_ids)
    parsed: Dict[int, str] = {}
    bad_count = 0
    for cid, txt in raw_parsed.items():
        if _is_corrupted_translation(src_by_id.get(cid, ""), txt, target_lang, dur_by_id.get(cid, 10.0)):
            bad_count += 1
            print(f"[Quality Guard Rejected] ID [{cid}]: {txt[:70]}...")
        else:
            parsed[cid] = txt

    if not parsed or (bad_count >= 2 and bad_count >= max(2, len(todo) // 2)):
        raise RuntimeError(f"QUALITY_REJECTED: valid={len(parsed)}, bad={bad_count}")

    return parsed


async def run_10min_block_parallel_translator(
    block_chunks_list: List[List[Dict[str, Any]]],
    settings: Dict[str, Any],
    deps: Dict[str, Any],
    gemini_keys: List[str],
    translated_map: Dict[int, str],
    block_events: List[asyncio.Event],
    on_progress: Optional[Callable[[int, int], None]] = None,
):
    """
    Dynamic Key-Scaled Parallel Translation Pool (10-Minute Blocks):
    - Admin Panel တွင် ထည့်ထားသည့် Primary Key အရေအတွက်အတိုင်း Parallel Workers အလိုအလျောက် ဖွင့်မည်
      (3 Keys -> 3 Parallel, 4 Keys -> 4 Parallel, 6 Keys -> 6 Parallel...)။
    - 40/50/60 မိနစ် (Block 4/5/6+) ဗီဒီယိုများတွင် အရင်ပြီးသွားသော Key သည် အားသွားသည်နှင့်
      Queue ထဲမှ နောက်ကျန် Block များကို ချက်ချင်း ဝင်ဆွဲပြီး ဆက်လုပ်ပေးမည်။
    - Key တစ်ခု Error/Dead ဖြစ်ပါက ကျန်အားနေသော Key များ (သို့) Spare Key က ဝင်ကူမည်။
      Primary Keys အားလုံး မရတော့မှသာ Direct Gemini Backup Pool (Dynamic Parallel) -> Secondary သို့ ဆင်းမည်။
    """
    num_blocks = len(block_chunks_list)
    primary_cfg = deps["get_primary_ai_config"]() if "get_primary_ai_config" in deps else None
    p_base = (primary_cfg or {}).get("base_url", "").strip()
    p_model = (primary_cfg or {}).get("model", "").strip()
    unique_p_keys = list(dict.fromkeys(k.strip() for k in ((primary_cfg or {}).get("keys") or []) if (k or "").strip()))
    clean_gemini = list(dict.fromkeys(k.strip() for k in (gemini_keys or []) if (k or "").strip()))
    fallback_ai = deps["call_universal_ai"]
    fallback_supports_skip = "skip_primary" in inspect.signature(fallback_ai).parameters

    lock = asyncio.Lock()
    done_blocks = 0
    pending_blocks: set = set()
    block_attempts: Dict[int, int] = {}
    block_speech_items: Dict[int, List[Dict[str, Any]]] = {}
    block_initial_ctx: Dict[int, List[str]] = {}
    block_queue: asyncio.Queue = asyncio.Queue()

    for b_idx, b_chunks in enumerate(block_chunks_list):
        speech_items = [
            {
                "id": int(c["index"]),
                "text": c["src_text"].strip(),
                "dur": max(0.5, round(float(c["end"]) - float(c["start"]), 2)),
            }
            for c in b_chunks
            if (c.get("src_text") or "").strip()
        ]
        block_speech_items[b_idx] = speech_items

        prev_ctx: List[str] = []
        if b_idx > 0:
            prev_speech = [
                c["src_text"].strip()
                for c in block_chunks_list[b_idx - 1]
                if (c.get("src_text") or "").strip()
            ]
            prev_ctx = prev_speech[-2:]
        block_initial_ctx[b_idx] = prev_ctx

        if not speech_items:
            block_events[b_idx].set()
            done_blocks += 1
        else:
            pending_blocks.add(b_idx)
            block_attempts[b_idx] = 0
            await block_queue.put(b_idx)

    if not pending_blocks:
        return

    async def _mark_block_done(b_idx: int, source_tag: str):
        nonlocal done_blocks
        async with lock:
            if b_idx in pending_blocks:
                pending_blocks.discard(b_idx)
                done_blocks += 1
                block_events[b_idx].set()
                print(f"[10m-Block Done via {source_tag}] Block {b_idx + 1}/{num_blocks} ({len(block_speech_items[b_idx])} lines)")
                if on_progress:
                    on_progress(done_blocks, num_blocks)

    async def _call_backup_page(b_idx: int, todo_items: List[Dict[str, Any]], prev_ctx: List[str]) -> Dict[int, str]:
        if clean_gemini:
            try:
                return await _call_direct_gemini_structured_batch(todo_items, prev_ctx, settings, clean_gemini)
            except Exception as ge:
                print(f"[Gemini Backup Warn] Block {b_idx + 1}: {type(ge).__name__}: {str(ge)[:120]} -> Universal Fallback")

        async def _safe_univ(msgs: List[Dict[str, str]], temperature: float = 0.3) -> str:
            if fallback_supports_skip:
                return await fallback_ai(msgs, temperature=temperature, skip_primary=True)
            return await fallback_ai(msgs, temperature=temperature)

        return await translate_items_with_openai_caller(todo_items, prev_ctx, settings, _safe_univ, translated_map)

    async def _finish_block_via_backup(b_idx: int):
        """Block တစ်ခုလုံး၏ မပြီးသေးသော Page များကို Direct Gemini Backup -> Secondary ဖြင့် အပြီးသတ်ခြင်း"""
        speech_items = block_speech_items[b_idx]
        prev_ctx = list(block_initial_ctx[b_idx])
        for start_i in range(0, len(speech_items), TRANSLATION_PAGE_SIZE):
            page = speech_items[start_i:start_i + TRANSLATION_PAGE_SIZE]
            todo = [it for it in page if it["id"] not in translated_map]
            if todo:
                res = await _call_backup_page(b_idx, todo, prev_ctx)
                async with lock:
                    translated_map.update(res)
                missing = [it for it in todo if it["id"] not in translated_map]
                if missing:
                    try:
                        res2 = await _call_backup_page(b_idx, missing, prev_ctx)
                        async with lock:
                            translated_map.update(res2)
                    except Exception:
                        pass
                    still_left = [it for it in missing if it["id"] not in translated_map]
                    if still_left:
                        async with lock:
                            for it in still_left:
                                translated_map[it["id"]] = it["text"]
            prev_ctx = [it["text"] for it in page[-2:]]
        await _mark_block_done(b_idx, "Gemini/Backup")

    # ၁။ Admin Panel Primary Keys အရေအတွက်အတိုင်း Dynamic Parallel Workers ဖွင့်မည်
    if p_base and p_model and unique_p_keys:
        num_primary_workers = max(1, min(len(unique_p_keys), len(pending_blocks), MAX_DYNAMIC_KEY_WORKERS))
        spare_keys = list(unique_p_keys[num_primary_workers:])
        print(
            f"[Admin API Dynamic Pool] {len(pending_blocks)} Blocks (10m each) | "
            f"Primary Keys {len(unique_p_keys)} ခု -> Worker {num_primary_workers} ခု Parallel စတင်မည် "
            f"(Backup Gemini Keys: {len(clean_gemini)})"
        )

        async def _primary_key_worker(w_idx: int, initial_key: str):
            cur_key = initial_key
            key_num = w_idx + 1
            consec_fails = 0
            if w_idx > 0:
                await asyncio.sleep(w_idx * 0.35)

            while pending_blocks:
                try:
                    b_idx = await asyncio.wait_for(block_queue.get(), timeout=0.5)
                except asyncio.TimeoutError:
                    continue

                if b_idx not in pending_blocks:
                    block_queue.task_done()
                    continue

                # Primary တွင် ၂ ကြိမ် မအောင်မြင်သော Block ကို Direct Gemini Backup ဆီ ချက်ချင်းလွှဲမည်
                if block_attempts.get(b_idx, 0) >= 2:
                    try:
                        await _finish_block_via_backup(b_idx)
                    finally:
                        block_queue.task_done()
                    continue

                label = f"AdminKey#{key_num}"

                async def _pinned_caller(messages: List[Dict[str, str]], temperature: float = 0.3) -> str:
                    return await _call_single_key_openai_api(label, p_base, p_model, cur_key, messages, temperature)

                try:
                    speech_items = block_speech_items[b_idx]
                    prev_ctx = list(block_initial_ctx[b_idx])
                    for start_i in range(0, len(speech_items), TRANSLATION_PAGE_SIZE):
                        page = speech_items[start_i:start_i + TRANSLATION_PAGE_SIZE]
                        todo = [it for it in page if it["id"] not in translated_map]
                        if todo:
                            res = await translate_items_with_openai_caller(todo, prev_ctx, settings, _pinned_caller, translated_map)
                            async with lock:
                                translated_map.update(res)

                            missing = [it for it in todo if it["id"] not in translated_map]
                            if missing:
                                res2 = await translate_items_with_openai_caller(missing, prev_ctx, settings, _pinned_caller, translated_map)
                                async with lock:
                                    translated_map.update(res2)
                                still_left = [it for it in missing if it["id"] not in translated_map]
                                if still_left:
                                    async with lock:
                                        for it in still_left:
                                            translated_map[it["id"]] = it["text"]
                        prev_ctx = [it["text"] for it in page[-2:]]

                    consec_fails = 0
                    await _mark_block_done(b_idx, label)
                    block_queue.task_done()
                except Exception as exc:
                    consec_fails += 1
                    err_s = f"{type(exc).__name__}: {exc}"
                    low_e = err_s.lower()
                    block_attempts[b_idx] = block_attempts.get(b_idx, 0) + 1
                    # မပြီးသေးသော Block ကို အားနေသည့် ကျန် Key များ ချက်ချင်းဝင်ကူနိုင်ရန် Queue ထဲ ပြန်ထည့်မည်
                    await block_queue.put(b_idx)
                    block_queue.task_done()
                    print(f"[{label} Fail on Block {b_idx + 1}] {err_s[:110]} -> ကျန်အားနေသော Key / Backup ဆီ လွှဲပေးသည်")

                    is_fatal = ("http 401" in low_e) or ("http 403" in low_e) or ("quality_rejected" in low_e) or (consec_fails >= 2)
                    if is_fatal:
                        async with lock:
                            next_spare = spare_keys.pop(0) if spare_keys else None
                        if next_spare:
                            cur_key = next_spare
                            key_num += num_primary_workers
                            consec_fails = 0
                            print(f"[Spare Key Swap] AdminKey#{key_num} အစားဝင် ဆက်လုပ်မည်")
                        else:
                            print(f"[{label} Disabled] ကျန် Workers / Direct Gemini Backup က ဆက်လုပ်မည်")
                            break
                    elif "http 429" in low_e:
                        await asyncio.sleep(8.0)
                    else:
                        await asyncio.sleep(2.0)

        await asyncio.gather(*(_primary_key_worker(i, unique_p_keys[i]) for i in range(num_primary_workers)))

    # ၂။ Primary Keys အားလုံး မရတော့လျှင် / မထည့်ထားလျှင် Direct Gemini Backup Pool (Dynamic Parallel) ဖြင့် အပြီးသတ်မည်
    if pending_blocks:
        num_backup_workers = max(1, min(len(clean_gemini) if clean_gemini else 1, len(pending_blocks), MAX_DYNAMIC_KEY_WORKERS))
        print(f"[Direct Gemini Backup Dynamic Pool] ကျန် {len(pending_blocks)} Blocks -> Worker {num_backup_workers} ခု Parallel စတင်မည်")

        backup_queue: asyncio.Queue = asyncio.Queue()
        for b_idx in sorted(list(pending_blocks)):
            await backup_queue.put(b_idx)

        async def _backup_worker(w_idx: int):
            if w_idx > 0:
                await asyncio.sleep(w_idx * 0.3)
            while True:
                try:
                    b_idx = backup_queue.get_nowait()
                except asyncio.QueueEmpty:
                    break
                try:
                    if b_idx in pending_blocks:
                        await _finish_block_via_backup(b_idx)
                finally:
                    backup_queue.task_done()

        await asyncio.gather(*(_backup_worker(i) for i in range(num_backup_workers)))


async def init_online_instabox_workers(
    job_id: str,
    worker_urls: List[str],
    secret: str,
    base_url: str,
    wake_attempts: int = 3,
    wake_delay: float = 3.5,
) -> tuple[List[str], List[str]]:
    if not worker_urls:
        return [], ["NODE_CONNECT: worker_urls empty"]
    if not base_url:
        return [], ["NODE_CONNECT: public_base_url empty"]

    source_url = f"{base_url}/api/mingala/internal/source/{job_id}?secret={secret}"
    font_url = f"{base_url}/api/mingala/internal/font?secret={secret}"
    headers = {"x-worker-secret": secret}

    async def prepare_one(u: str) -> tuple[Optional[str], Optional[str]]:
        awake = False
        last_health_err = ""
        async with httpx.AsyncClient(timeout=240.0, verify=False) as client:
            for attempt in range(1, wake_attempts + 1):
                try:
                    h = await client.get(f"{u}/health", timeout=10.0)
                    if h.status_code == 200:
                        awake = True
                        print(f"[Instabox Ready] {u} (Wake Attempt {attempt}/{wake_attempts})")
                        break
                    last_health_err = f"HTTP {h.status_code}"
                except Exception as e:
                    last_health_err = str(e)[:100]
                if attempt < wake_attempts:
                    await asyncio.sleep(wake_delay)

            if not awake:
                return None, f"NODE_CONNECT {u} /health failed: {last_health_err}"

            last_init_err = ""
            for init_try in range(2):
                try:
                    r = await client.post(f"{u}/init-job", headers=headers, json={"job_id": job_id, "source_url": source_url, "font_url": font_url})
                    if r.status_code == 200:
                        return u, None
                    last_init_err = f"HTTP {r.status_code}: {r.text[:120]}"
                except Exception as e:
                    last_init_err = str(e)[:120]
                if init_try == 0:
                    await asyncio.sleep(2.0)
            return None, f"NODE_CONNECT {u} /init-job err: {last_init_err}"

    res = await asyncio.gather(*(prepare_one(u) for u in worker_urls))
    ok = [u for u, err in res if u]
    errs = [err for u, err in res if err]
    print(f"[Instabox Cluster Ready] {len(ok)}/{len(worker_urls)} Nodes Online")
    return ok, errs


async def render_chunk_on_instabox(
    workers: List[str],
    secret: str,
    job_id: str,
    idx: int,
    start: float,
    raw_dur: float,
    target_dur: float,
    tw: int,
    th: int,
    audio_mode: str,
    settings: Dict[str, Any],
    tts_path: Optional[Path],
    ass_path: Optional[Path],
    out_mp4: Path,
    logo_path: Optional[Path] = None,
    wm_path: Optional[Path] = None,
    wm_t0: float = 0.0,
):
    headers = {"x-worker-secret": secret}
    data = {
        "job_id": job_id,
        "chunk_index": str(idx),
        "start": str(start),
        "raw_dur": str(raw_dur),
        "target_dur": str(target_dur),
        "tw": str(tw),
        "th": str(th),
        "audio_mode": audio_mode,
        "wm_t0": str(wm_t0),
        "settings_json": json.dumps(settings, ensure_ascii=False),
    }
    last_err = ""
    for attempt in range(len(workers) * 3):
        target_worker = workers[(idx + attempt) % len(workers)]
        files = {}
        try:
            async with httpx.AsyncClient(timeout=12.0, verify=False) as wake_c:
                h_resp = await wake_c.get(f"{target_worker}/health")
                if h_resp.status_code != 200:
                    last_err = f"WAKE_CHECK {target_worker} HTTP {h_resp.status_code}"
                    await asyncio.sleep(2.0)
                    continue

            if audio_mode == "tts" and tts_path and tts_path.exists():
                files["tts_audio"] = ("tts.mp3", tts_path.read_bytes(), "audio/mpeg")
            if ass_path and ass_path.exists():
                files["ass_file"] = ("sub.ass", ass_path.read_bytes(), "text/plain")
            if logo_path and logo_path.exists():
                files["logo_file"] = ("logo.png", logo_path.read_bytes(), "image/png")
            if wm_path and wm_path.exists():
                files["wm_file"] = ("wm.png", wm_path.read_bytes(), "image/png")

            async with httpx.AsyncClient(timeout=90.0, verify=False) as client:
                resp = await client.post(
                    f"{target_worker}/render-chunk",
                    headers=headers,
                    data=data,
                    files=files if files else None,
                )
                if resp.status_code == 200 and len(resp.content) > 1000:
                    out_mp4.write_bytes(resp.content)
                    return
                last_err = f"RENDER_SEG {target_worker} HTTP {resp.status_code}: {resp.text[:200]}"
        except Exception as e:
            last_err = f"RENDER_SEG {target_worker} err: {e}"
            await asyncio.sleep(2.0)
    raise RuntimeError(f"RENDER_SEG #{idx}: {last_err}")


async def process_mingala_server_job(
    job_id: str,
    email: str,
    input_path: Path,
    work_dir: Path,
    settings: Dict[str, Any],
    deps: Dict[str, Any],
):
    video_jobs_col = deps["video_jobs_col"]
    video_history_col = deps["video_history_col"]
    users_col = deps["users_col"]
    ADMIN_EMAIL = deps["ADMIN_EMAIL"]

    online_workers: List[str] = []
    worker_secret = deps["get_worker_secret"]() if "get_worker_secret" in deps else ""
    worker_urls = deps["get_worker_urls"]() if "get_worker_urls" in deps else []
    public_base = deps.get("public_base_url", "")
    workers_init_task: Optional[asyncio.Task] = None
    keepalive_task: Optional[asyncio.Task] = None
    translator_task: Optional[asyncio.Task] = None
    render_tasks: List[asyncio.Task] = []

    def update_job(fields: Dict[str, Any]):
        video_jobs_col.update_one({"job_id": job_id}, {"$set": fields})

    try:
        # ၁။ Instabox စက်များ ကြိုနှိုး + ၂၅ စက္ကန့်တစ်ခါ Keep-Alive
        update_job({"status": "segmenting", "stage_text": "၁၀ မိနစ်အပိုင်းခွဲ Transcribe နှင့် Cloud Nodes နှိုးနေသည်..."})
        workers_init_task = asyncio.create_task(
            init_online_instabox_workers(job_id, worker_urls, worker_secret, public_base, wake_attempts=3, wake_delay=3.5)
        )

        async def _keep_workers_awake():
            while True:
                await asyncio.sleep(25.0)
                if not worker_urls:
                    continue
                try:
                    async with httpx.AsyncClient(timeout=6.0, verify=False) as kc:
                        await asyncio.gather(*(kc.get(f"{u}/health") for u in worker_urls), return_exceptions=True)
                except Exception:
                    pass

        keepalive_task = asyncio.create_task(_keep_workers_awake())

        src_info = await get_media_info(str(input_path))
        total_dur = float(src_info.get("format", {}).get("duration", 0))
        if total_dur <= 0:
            raise ValueError("Video duration ဖတ်မရပါ (ဖိုင်ပျက်နေနိုင်သည်)")
        has_orig_audio = any(s.get("codec_type") == "audio" for s in src_info.get("streams", []))

        chunks_dir = work_dir / "chunks"
        chunks_dir.mkdir(parents=True, exist_ok=True)
        tool = settings.get("tool", "recap")
        needs_transcript = tool in ("recap", "subtitle") and has_orig_audio
        groq_keys = deps["get_groq_keys"]()
        gemini_keys = deps["get_gemini_keys"]() if "get_gemini_keys" in deps else []

        # ၂။ ၁၀ မိနစ်တစ်ပိုင်းစီ Dynamic Key-Scaled Groq STT (Key ရှိသလောက် Parallel + အားတဲ့ Key ဆက်ဆွဲ)
        if needs_transcript:
            est_blocks = max(1, math.ceil(total_dur / BLOCK_DURATION_SEC))
            update_job({"stage_text": f"ဗီဒီယို {est_blocks} ပိုင်း (၁၀ မိနစ်စီ) ခွဲ၍ Groq STT ထုတ်နေသည်..."})
            block_chunks_list, all_chunks = await transcribe_video_10min_blocks_groq(
                input_path, total_dur, chunks_dir, groq_keys, gemini_keys
            )
        else:
            all_chunks = await detect_speech_and_silent_chunks(str(input_path), target_len=10.0)
            block_chunks_list = [all_chunks] if all_chunks else []

        total_chunks = len(all_chunks)
        num_blocks = len(block_chunks_list)

        update_job({
            "status": "processing",
            "total_chunks": total_chunks,
            "completed_chunks": 0,
            "active_slots": 0,
            "stage_text": f"၁၀ မိနစ် Block ({num_blocks} ပိုင်း) ကို Admin Panel API Keys အရေအတွက်အလိုက် Parallel ဘာသာပြန်နေသည်...",
        })

        # Voice Model (Gemini Voiceover ဖြုတ်ပြီး User ရွေးထားသော Edge TTS / Nara Mini သာ သုံးမည်)
        voice_id = settings.get("recap_voice", "aung_thu")
        voice_speed = float(settings.get("voice_speed", 1.0))
        ratio_map = {"9:16": (720, 1280), "16:9": (1280, 720), "1:1": (720, 720), "4:5": (720, 900)}
        tw, th = ratio_map.get(settings.get("aspect_ratio", "9:16"), (720, 1280))

        logo_path: Optional[Path] = None
        if settings.get("logo_enabled") and settings.get("logo_base64"):
            try:
                raw_b64 = str(settings["logo_base64"]).split(",", 1)[-1]
                lp = work_dir / "user_logo.png"
                lp.write_bytes(base64.b64decode(raw_b64))
                if lp.exists() and lp.stat().st_size > 100:
                    logo_path = lp
            except Exception:
                logo_path = None

        wm_path: Optional[Path] = None
        if settings.get("wm_text_enabled") and settings.get("wm_text_base64"):
            try:
                raw_wm = str(settings["wm_text_base64"]).split(",", 1)[-1]
                wp = work_dir / "wm_text.png"
                wp.write_bytes(base64.b64decode(raw_wm))
                if wp.exists() and wp.stat().st_size > 100:
                    wm_path = wp
            except Exception:
                wm_path = None

        worker_settings = {k: v for k, v in settings.items() if k not in ("logo_base64", "wm_text_base64")}
        tts_parallel_sem = asyncio.Semaphore(MAX_PARALLEL_TTS)
        tts_paths_map: Dict[int, Path] = {}

        workers_ready = False
        slot_sem: Optional[asyncio.Semaphore] = None
        render_sem: Optional[asyncio.Semaphore] = None
        completed_count = 0
        active_count = 0
        progress_lock = asyncio.Lock()
        producer_note = ""

        def build_stage_text() -> str:
            node_tag = f"MINGALA Cloud ({len(online_workers)} Nodes)" if online_workers else "MINGALA Cloud"
            return (
                f"{node_tag}: {completed_count}/{total_chunks} Render | {producer_note}"
                if producer_note
                else f"{node_tag}: {completed_count}/{total_chunks} chunks Render နေသည်..."
            )

        async def handle_one_chunk(chunk: Dict[str, Any]) -> Dict[str, Any]:
            nonlocal completed_count, active_count
            idx = chunk["index"]
            dur = max(0.35, round(chunk["end"] - chunk["start"], 3))
            out_mp4 = chunks_dir / f"chunk_{idx:04d}.mp4"
            ass_path = chunks_dir / f"sub_{idx:04d}.ass"

            assert slot_sem is not None and render_sem is not None
            async with slot_sem:
                async with progress_lock:
                    active_count += 1
                    update_job({"active_slots": active_count})
                try:
                    tts_path = tts_paths_map.get(idx)
                    has_tts = tts_path is not None and tts_path.exists() and tts_path.stat().st_size > 100
                    translated_text = (chunk.get("translated_text") or "").strip()

                    if tool == "subtitle":
                        target_dur, audio_mode = dur, ("orig" if has_orig_audio else "mute")
                    elif has_tts:
                        target_dur, audio_mode = float(chunk.get("_target_dur", dur)), "tts"
                    else:
                        target_dur = dur
                        mute_silent = (not bool(settings.get("preserve_original_audio", False))) or (not has_orig_audio)
                        audio_mode = "mute" if mute_silent else "orig"

                    active_ass: Optional[Path] = None
                    if (settings.get("auto_caption") or tool == "subtitle") and translated_text:
                        write_chunk_ass_subtitle(ass_path, translated_text, target_dur, tw, th, settings)
                        if ass_path.exists() and ass_path.stat().st_size > 20:
                            active_ass = ass_path

                    async with render_sem:
                        await render_chunk_on_instabox(
                            workers=online_workers, secret=worker_secret, job_id=job_id,
                            idx=idx, start=chunk["start"], raw_dur=dur, target_dur=target_dur,
                            tw=tw, th=th, audio_mode=audio_mode, settings=worker_settings,
                            tts_path=tts_path if audio_mode == "tts" else None,
                            ass_path=active_ass, out_mp4=out_mp4,
                            logo_path=logo_path, wm_path=wm_path, wm_t0=float(chunk.get("_wm_t0", 0.0)),
                        )

                    if tts_path:
                        tts_path.unlink(missing_ok=True)
                        tts_paths_map.pop(idx, None)
                    ass_path.unlink(missing_ok=True)

                    async with progress_lock:
                        completed_count += 1
                        update_job({"completed_chunks": completed_count, "stage_text": build_stage_text()})
                    return {"index": idx, "path": str(out_mp4), "text": translated_text}
                finally:
                    async with progress_lock:
                        active_count -= 1
                        update_job({"active_slots": active_count})

        # ၃။ Dynamic Key-Scaled 10-Min Block Parallel Translator စတင်လွှတ်မည်
        translated_map: Dict[int, str] = {}
        block_events: List[asyncio.Event] = [asyncio.Event() for _ in range(num_blocks)]
        translator_error: Optional[Exception] = None

        if needs_transcript:
            def _on_trans_progress(done_b: int, tot_b: int):
                nonlocal producer_note
                producer_note = f"ဘာသာပြန် {done_b}/{tot_b} Block ပြီး"
                update_job({"stage_text": build_stage_text()})

            async def _translator_supervisor():
                nonlocal translator_error
                try:
                    await run_10min_block_parallel_translator(
                        block_chunks_list, settings, deps, gemini_keys, translated_map, block_events, on_progress=_on_trans_progress
                    )
                except Exception as exc:
                    translator_error = exc
                finally:
                    for ev in block_events:
                        ev.set()

            translator_task = asyncio.create_task(_translator_supervisor())
        else:
            for ev in block_events:
                ev.set()

        # ၄။ Block 1 -> Block 2 -> ... အစဉ်အတိုင်း Parallel TTS (Edge/Nara) + Exact Timestamp Sync + ~10s Instabox Render
        cum_t = 0.0
        for b_idx, b_chunks in enumerate(block_chunks_list):
            for rt in render_tasks:
                if rt.done() and not rt.cancelled():
                    exc_early = rt.exception()
                    if exc_early is not None:
                        raise exc_early

            if needs_transcript:
                await block_events[b_idx].wait()
                if translator_error is not None:
                    raise translator_error
                for item in b_chunks:
                    dur_i = max(0.5, float(item["end"]) - float(item["start"]))
                    raw_t = translated_map.get(int(item["index"]), "")
                    item["translated_text"] = _sanitize_tts_text(item.get("src_text", ""), raw_t, dur_sec=dur_i)

                if tool == "recap":
                    async with progress_lock:
                        producer_note = f"Block {b_idx + 1}/{num_blocks} Parallel အသံထုတ်နေသည်..."
                        update_job({"stage_text": build_stage_text()})

                    async def _synth_one_timestamp(c: Dict[str, Any]):
                        txt = (c.get("translated_text") or "").strip()
                        if not txt:
                            return
                        c_idx = c["index"]
                        out_p = chunks_dir / f"tts_{c_idx:04d}.mp3"
                        async with tts_parallel_sem:
                            await synthesize_mingala_voice(txt, voice_id, out_p, speed_mult=voice_speed)
                        if out_p.exists() and out_p.stat().st_size > 100:
                            tts_paths_map[c_idx] = out_p

                    await asyncio.gather(*(_synth_one_timestamp(c) for c in b_chunks))

            async def _precalc_dur(c: Dict[str, Any]):
                dur_c = max(0.35, round(c["end"] - c["start"], 3))
                tp = tts_paths_map.get(c["index"])
                if tool == "recap" and tp is not None and tp.exists() and tp.stat().st_size > 100:
                    tinfo = await get_media_info(str(tp))
                    td = float(tinfo.get("format", {}).get("duration", dur_c))
                    c["_target_dur"] = round(max(dur_c, td), 3)
                else:
                    c["_target_dur"] = dur_c

            await asyncio.gather(*(_precalc_dur(c) for c in b_chunks))
            for c in b_chunks:
                c["_wm_t0"] = round(cum_t, 3)
                cum_t += c["_target_dur"]

            if not workers_ready:
                async with progress_lock:
                    producer_note = "Instabox Cloud Nodes စစ်ဆေးနေသည်..."
                    update_job({"stage_text": build_stage_text()})
                online_workers, init_errs = await workers_init_task
                if not online_workers:
                    raise RuntimeError(f"NODE_CONNECT: {' | '.join(init_errs)}")
                node_capacity = min(16, max(MAX_TOTAL_SLOTS, len(online_workers) * 3))
                slot_sem = asyncio.Semaphore(node_capacity)
                render_sem = asyncio.Semaphore(node_capacity)
                workers_ready = True

            for c in b_chunks:
                render_tasks.append(asyncio.create_task(handle_one_chunk(c)))

            async with progress_lock:
                producer_note = f"Block {b_idx + 1}/{num_blocks} Render လွှတ်ပြီး" if b_idx < num_blocks - 1 else ""
                update_job({"stage_text": build_stage_text()})

        try:
            results = await asyncio.gather(*render_tasks)
        except Exception:
            for t in render_tasks:
                if not t.done():
                    t.cancel()
            await asyncio.gather(*render_tasks, return_exceptions=True)
            update_job({"active_slots": 0})
            raise

        results.sort(key=lambda x: x["index"])
        update_job({"status": "merging", "stage_text": "အပိုင်းအားလုံးကို ပြန်လည်ပေါင်းစည်းနေသည်..."})
        concat_txt = work_dir / "concat.txt"
        with open(concat_txt, "w", encoding="utf-8") as f:
            for item in results:
                safe_p = item["path"].replace("\\", "/")
                f.write(f"file '{safe_p}'\n")

        final_mp4 = work_dir / f"MINGALA_{job_id}.mp4"
        code, _, err = await run_cmd([
            "ffmpeg", "-y", "-f", "concat", "-safe", "0",
            "-i", str(concat_txt), "-c", "copy", "-movflags", "+faststart", str(final_mp4),
        ])
        if code != 0:
            raise RuntimeError(f"RENDER_SEG concat: {err[-250:]}")

        update_job({"status": "qa_checking", "stage_text": "အသံနှင့် Video အရည်အသွေး စစ်ဆေးနေသည်..."})
        qa = await run_automated_qa(str(final_mp4), settings)

        if not qa["passed"]:
            err_summary = " | ".join(qa["errors"])
            update_job({"status": "failed_qa", "qa_report": qa, "error": err_summary, "stage_text": "QA Error တွေ့ရှိပါသည်"})
            cost = int(settings.get("_deducted_cost", 0))
            if cost > 0 and email != ADMIN_EMAIL:
                users_col.update_one({"email": email}, {"$inc": {"credits": cost}})
            await deps["send_telegram_notification"](
                f"🚨 <b>[MINGALA VIDEO QA ERROR]</b>\n\n🆔 <b>Job ID:</b> <code>{job_id}</code>\n"
                f"👤 <b>User:</b> <code>{email}</code>\n❌ <b>Errors:</b>\n• " + "\n• ".join(qa["errors"])
            )
            deps["create_notification"](ADMIN_EMAIL, f"QA Error Alert (Job {job_id})", f"User: {email}\nErrors: {err_summary}")
            deps["create_notification"](email, "ဗီဒီယို Error တွေ့ရှိ၍ Credit ပြန်အမ်းပြီးပါပြီ", f"Job {job_id} တွင် Error ({err_summary}) တွေ့ရှိသဖြင့် Credit ပြန်အမ်းပေးလိုက်ပါသည်။")
            return

        update_job({"status": "uploading", "stage_text": "MINGALA 48h Storage သို့ သိမ်းဆည်းနေသည်..."})
        dest_rel = f"rendered_videos/MINGALA_{job_id}.mp4"
        dest_abs = (deps["MEDIA_ROOT"] / dest_rel).resolve()
        dest_abs.parent.mkdir(parents=True, exist_ok=True)
        shutil.move(str(final_mp4), str(dest_abs))

        cutoff_ts = time.time() - (48 * 3600)
        for old_mp4 in dest_abs.parent.glob("*.mp4"):
            try:
                if old_mp4 != dest_abs and old_mp4.stat().st_mtime < cutoff_ts:
                    old_mp4.unlink()
            except Exception:
                pass

        now = deps["current_utc"]()
        expires_at = now + deps["timedelta"](hours=48)
        vid_doc = {
            "email": email,
            "title": f"MINGALA {settings.get('filename', 'Video')} ({now.strftime('%d/%m %H:%M')})",
            "tool": tool,
            "duration": str(settings.get("duration", 0)),
            "cost": int(settings.get("_deducted_cost", 0)),
            "status": "completed",
            "downloaded": False,
            "direct_url": None,
            "pixeldrain_id": None,
            "pixeldrain_key": None,
            "media_key": dest_rel,
            "content_type": "video/mp4",
            "created_at": now,
            "expires_at": expires_at,
        }
        ins = video_history_col.insert_one(vid_doc)
        update_job({
            "status": "completed",
            "qa_report": qa,
            "video_id": str(ins.inserted_id),
            "result_url": f"/media/{dest_rel}",
            "expires_at": expires_at.isoformat(),
            "stage_text": "အောင်မြင်စွာ ပြီးဆုံးပါပြီ (48h Storage Ready)",
        })
        deps["create_notification"](
            email,
            "🎬 MINGALA ဗီဒီယို ပြီးဆုံးပါပြီ!",
            f"သင်တင်ထားသော ဗီဒီယို ({settings.get('filename', job_id)}) ပြီးဆုံးသွားပါပြီ။ ၄၈ နာရီအတွင်း App ထဲမှ Preview ကြည့်ရှုပြီး Download ရယူထားပါ။",
        )

    except Exception as exc:
        if translator_task is not None and not translator_task.done():
            translator_task.cancel()
        for t in render_tasks:
            if not t.done():
                t.cancel()
        if render_tasks:
            await asyncio.gather(*render_tasks, return_exceptions=True)

        raw_err = str(exc)
        safe_err = sanitize_public_error(raw_err)
        update_job({"status": "failed", "active_slots": 0, "error": safe_err, "stage_text": safe_err})
        cost = int(settings.get("_deducted_cost", 0))
        if cost > 0 and email != ADMIN_EMAIL:
            users_col.update_one({"email": email}, {"$inc": {"credits": cost}})
        await deps["send_telegram_notification"](
            f"🔥 <b>[MINGALA PIPELINE CRASH]</b>\nJob: <code>{job_id}</code>\nUser: <code>{email}</code>\nRaw Error: <code>{raw_err[:600]}</code>"
        )
    finally:
        if translator_task is not None and not translator_task.done():
            translator_task.cancel()
        if keepalive_task is not None and not keepalive_task.done():
            keepalive_task.cancel()
        if workers_init_task is not None and not workers_init_task.done():
            workers_init_task.cancel()
            try:
                await workers_init_task
            except Exception:
                pass
        elif workers_init_task is not None and not online_workers:
            try:
                online_workers, _ = workers_init_task.result()
            except Exception:
                pass

        if online_workers:
            try:
                async with httpx.AsyncClient(timeout=10.0, verify=False) as c_clean:
                    await asyncio.gather(
                        *(c_clean.delete(f"{u}/cleanup-job/{job_id}", headers={"x-worker-secret": worker_secret}) for u in online_workers),
                        return_exceptions=True,
                    )
            except Exception:
                pass
        try:
            shutil.rmtree(work_dir, ignore_errors=True)
        except Exception:
            pass
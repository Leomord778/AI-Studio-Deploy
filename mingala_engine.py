import asyncio
import base64
import json
import math
import random
import re
import shutil
import time
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional
import httpx

from mingala_voice import synthesize_mingala_voice, synthesize_1min_batch_studio_tts

APP_DIR = Path(__file__).resolve().parent

MAX_TOTAL_SLOTS = 6
MAX_AUDIO_EXTRACT_CONCURRENT = 3


class SmartAudioKeyPool:
    """Groq Key များကို Random + Least-Loaded ဖြင့် ခွဲဝေသုံးပြီး Error တက်သော Key ကို အလိုအလျောက် ကျော်ပေးမည့် Pool"""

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


async def groq_stt_part_verbose(
    mp3_path: str,
    part_idx: int,
    part_start: float,
    part_end: float,
    groq_keys: List[str],
    gemini_keys: Optional[List[str]] = None,
) -> List[Dict[str, Any]]:
    """တစ်ပုဒ်လုံး၏ ၁/၃ အပိုင်းကို Random Groq Key ဖြင့် Transcribe လုပ်ပြီး မရပါက ကျန် Key / Gemini အစားဝင်ခြင်း"""
    mp3_bytes = Path(mp3_path).read_bytes()
    tried_round = set()
    last_err = "No valid Groq audio keys"
    max_tries = max(3, len(groq_keys) * 3)

    async with httpx.AsyncClient(timeout=150.0) as client:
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
                    files={"file": (f"part_{part_idx}.mp3", mp3_bytes, "audio/mpeg")},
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
                        s_abs = max(part_start, min(part_end, part_start + float(seg.get("start", 0.0))))
                        e_abs = max(s_abs, min(part_end, part_start + float(seg.get("end", 0.0))))
                        out_segs.append({"start": s_abs, "end": e_abs, "text": txt})
                    if not out_segs:
                        full_txt = (payload.get("text") or "").strip()
                        if full_txt:
                            out_segs.append({"start": part_start, "end": part_end, "text": full_txt})
                    print(f"[Groq 3-Part STT OK] Part {part_idx + 1}/3 ({part_start:.1f}s-{part_end:.1f}s) Key {ktag} -> {len(out_segs)} segs")
                    return out_segs

                if res.status_code in (401, 403):
                    await AUDIO_KEY_POOL.release_key(key, "dead")
                    last_err = f"STT_AUTH HTTP {res.status_code}: {res.text[:120]}"
                    print(f"[Groq Key Dead] Part {part_idx + 1}/3 Key {ktag} -> ကျန် Key အစားဝင်မည်")
                elif res.status_code == 429:
                    ra = float(res.headers.get("retry-after", "20") or 20)
                    await AUDIO_KEY_POOL.release_key(key, "cooldown", ra)
                    last_err = f"STT_RATE HTTP 429: {res.text[:120]}"
                    print(f"[Groq 429] Part {part_idx + 1}/3 Key {ktag} -> ကျန် Key အစားဝင်မည်")
                else:
                    await AUDIO_KEY_POOL.release_key(key, "cooldown", 6.0)
                    last_err = f"STT_HTTP {res.status_code}: {res.text[:120]}"
                    print(f"[Groq HTTP {res.status_code}] Part {part_idx + 1}/3 Key {ktag} -> ကျန် Key အစားဝင်မည်")
            except Exception as e:
                await AUDIO_KEY_POOL.release_key(key, "cooldown", 5.0)
                last_err = f"STT_NET: {type(e).__name__}: {e}"
                print(f"[Groq Net Err] Part {part_idx + 1}/3 Key {ktag} ({type(e).__name__}: {str(e)[:120]}) -> ကျန် Key အစားဝင်မည်")

        # Groq Key အားလုံးမရမှသာ Direct Gemini Audio Backup ဖြင့် အစားဝင်မည်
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
                                s_abs = max(part_start, min(part_end, part_start + float(m.group(1))))
                                e_abs = max(s_abs, min(part_end, part_start + float(m.group(2))))
                                g_segs.append({"start": s_abs, "end": e_abs, "text": m.group(3).strip()})
                        return g_segs or [{"start": part_start, "end": part_end, "text": raw_txt}]
                except Exception:
                    continue

    raise RuntimeError(last_err)


def build_chunks_from_transcript_segments(
    raw_segments: List[Dict[str, Any]],
    total_dur: float,
    target_len: float = 10.0,
) -> List[Dict[str, Any]]:
    """Groq 3-Part Timestamp Segment များကို မူရင်းဗီဒီယိုအချိန်အတိုင်း ချိတ်ဆက်၍ Chunks ဖွဲ့ခြင်း"""
    cleaned = []
    for seg in raw_segments:
        txt = re.sub(r"\s+", " ", (seg.get("text") or "").strip())
        if not txt:
            continue
        s = max(0.0, min(total_dur, float(seg.get("start", 0.0))))
        e = max(s, min(total_dur, float(seg.get("end", s))))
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
    cursor = 0.0
    idx = 0

    def _append_silent_span(span_start: float, span_end: float):
        nonlocal idx
        t = span_start
        while t < span_end:
            nxt = min(t + 12.0, span_end)
            if nxt - t >= 0.35:
                chunks.append({"index": idx, "type": "silent", "start": round(t, 3), "end": round(nxt, 3), "src_text": ""})
                idx += 1
            elif chunks:
                chunks[-1]["end"] = round(nxt, 3)
            t = nxt

    for sp in merged_speech:
        s = max(cursor, sp["start"])
        e = max(s, min(total_dur, sp["end"]))
        if s - cursor >= 0.45:
            _append_silent_span(cursor, s)
        else:
            s = cursor
        if e - s < 0.35:
            e = min(total_dur, s + 0.35)
        if e - s >= 0.15:
            chunks.append({"index": idx, "type": "speech", "start": round(s, 3), "end": round(e, 3), "src_text": sp["text"]})
            idx += 1
            cursor = e

    if total_dur - cursor >= 0.35:
        _append_silent_span(cursor, total_dur)
    elif chunks and total_dur > cursor:
        chunks[-1]["end"] = round(total_dur, 3)
    if not chunks:
        _append_silent_span(0.0, total_dur)
    return chunks


async def transcribe_video_3parts_groq(
    video_path: Path,
    total_dur: float,
    chunks_dir: Path,
    groq_keys: List[str],
    gemini_keys: Optional[List[str]] = None,
) -> List[Dict[str, Any]]:
    """ဗီဒီယိုတစ်ပုဒ်လုံးကို ၃ ပိုင်းခွဲပြီး Groq Keys ဖြင့် Random + Failover ပြိုင်တူ Transcribe လုပ်ခြင်း"""
    num_parts = 3 if total_dur >= 1.5 else 1
    part_len = total_dur / num_parts
    parts = [
        (i, round(i * part_len, 3), round(total_dur if i == num_parts - 1 else (i + 1) * part_len, 3))
        for i in range(num_parts)
    ]

    shuffled_groq = [k.strip() for k in (groq_keys or []) if (k or "").strip()]
    random.shuffle(shuffled_groq)
    extract_sem = asyncio.Semaphore(MAX_AUDIO_EXTRACT_CONCURRENT)

    async def _process_part(p_idx: int, p_start: float, p_end: float) -> List[Dict[str, Any]]:
        dur = max(0.35, round(p_end - p_start, 3))
        mp3_path = chunks_dir / f"stt_part_{p_idx}.mp3"
        try:
            async with extract_sem:
                code, _, err = await run_cmd([
                    "ffmpeg", "-y", "-threads", "1",
                    "-ss", str(p_start), "-t", str(dur),
                    "-i", str(video_path),
                    "-vn", "-ac", "1", "-ar", "16000", "-b:a", "32k",
                    str(mp3_path),
                ])
                if code != 0 or not mp3_path.exists() or mp3_path.stat().st_size < 100:
                    raise RuntimeError(f"STT_EXTRACT Part {p_idx + 1}/3: {err[-160:]}")
            return await groq_stt_part_verbose(str(mp3_path), p_idx, p_start, p_end, shuffled_groq, gemini_keys)
        finally:
            mp3_path.unlink(missing_ok=True)

    part_results = await asyncio.gather(*(_process_part(i, s, e) for i, s, e in parts))
    all_segments: List[Dict[str, Any]] = []
    for seg_list in part_results:
        all_segments.extend(seg_list)
    return build_chunks_from_transcript_segments(all_segments, total_dur, target_len=10.0)


def split_chunks_into_fast_batches(chunks: List[Dict[str, Any]], max_speech_per_batch: int = 15) -> List[List[Dict[str, Any]]]:
    """
    မြန်ဆန် + Anti-Loop ဖြစ်စေရန် Adaptive Mini-Batch ခွဲခြင်း-
    - ဗီဒီယိုတိုဆို Key ၃ ခုပြိုင်လုပ်နိုင်အောင် ၃ ပိုင်းခွဲမည်။
    - ဗီဒီယိုရှည်ဆို တစ်ခါပို့ ၁၅ ကြောင်းထက်မကျော်စေဘဲ Mini-Batch ခွဲပြီး Key ၃ ခု ပြိုင်တူဆွဲပြန်မည်။
    """
    if not chunks:
        return []
    speech_total = sum(1 for c in chunks if (c.get("src_text") or "").strip())
    if speech_total <= 3:
        return [chunks]

    target_speech = min(max_speech_per_batch, max(4, math.ceil(speech_total / 3)))
    batches: List[List[Dict[str, Any]]] = []
    cur: List[Dict[str, Any]] = []
    cur_speech = 0

    for c in chunks:
        has_sp = bool((c.get("src_text") or "").strip())
        if cur and has_sp and cur_speech >= target_speech:
            batches.append(cur)
            cur = [c]
            cur_speech = 1
        else:
            cur.append(c)
            if has_sp:
                cur_speech += 1

    if cur:
        batches.append(cur)
    return batches


def group_chunks_by_window(chunks: List[Dict[str, Any]], window_sec: float = 60.0) -> List[List[Dict[str, Any]]]:
    """Gemini Studio TTS အတွက် ၆၀ စက္ကန့်အတွင်း စုပေးခြင်း"""
    groups: List[List[Dict[str, Any]]] = []
    cur: List[Dict[str, Any]] = []
    cur_dur = 0.0
    for c in chunks:
        d = max(0.35, c["end"] - c["start"])
        if cur and cur_dur + d > window_sec:
            groups.append(cur)
            cur = [c]
            cur_dur = d
        else:
            cur.append(c)
            cur_dur += d
    if cur:
        groups.append(cur)
    return groups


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
    """Duration-Aware + Few-Shot Natural Spoken Prompt တည်ဆောက်ခြင်း"""
    target_lang = settings.get("target_lang", "မြန်မာ (Myanmar)")
    tool = settings.get("tool", "recap")
    mode = "original" if tool == "subtitle" else settings.get("recap_mode", "original")
    is_mm = _is_burmese_target(target_lang)

    if is_mm:
        style_block = (
            "STRICT SPOKEN MYANMAR RULES:\n"
            "- Write 100% natural, vivid spoken Burmese like a real Myanmar YouTuber / voice actor talking out loud.\n"
            "- NEVER use literary/bookish Burmese words (NO သည်, ၏, ၌, ၍, သော, မှ, မည်, ဖြစ်သည်, လိမ့်မည်, သော်လည်း).\n"
            "- ALWAYS use natural colloquial endings/connectors (တယ်, နေတယ်, တာပါ, ပေါ့, လေ, မယ်, သွားပြီ, လိုက်တယ်, က, မှာ, နဲ့, ဒါပေမဲ့, အဲ့ဒါကြောင့်).\n"
            "- Keep every line concise so it can be spoken comfortably within its given seconds (e.g., 4s = short natural sentence).\n"
            "- NEVER repeat phrases, NEVER leave untranslated English sentences, and NEVER output broken gibberish.\n\n"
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
    """Loop ပတ်ခြင်း၊ အဆမတန်ရှည်ထွက်ခြင်း နှင့် မြန်မာစာပျက်/အင်္ဂလိပ်စာရောထွေးခြင်းကို စစ်ဆေးပယ်ချခြင်း"""
    t = re.sub(r"\s+", " ", (trans_text or "").strip())
    if not t:
        return True

    src_len = max(12, len((src_text or "").strip()))
    max_allowed = max(240, int(src_len * 4.2), int(max(3.0, dur_sec) * 24))
    if len(t) > max_allowed:
        return True

    compact = re.sub(r"\s+", "", t)
    # စာစုတစ်ခုတည်း ဆက်တိုက်ထပ်နေပါက Loop အဖြစ် ပယ်ချမည်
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

    # မြန်မာဘာသာရွေးထားချိန် မြန်မာစာလုံးအချိုး ၃၅% အောက် ကျနေပါက (ဘာသာမပြန်ဘဲ English ပြန်ထုတ်ခြင်း) ပယ်ချမည်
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
    # Proxy 502 / Hang ဖြစ်နေရင် အချိန်မကုန်စေရန် Timeout 28s ထားပြီး Gemini Backup သို့ မြန်မြန်လွှဲမည်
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
    """
    Direct Google Gemini API (Backup Engine) — Strict JSON Schema ဖြင့် မြန်မြန်နှင့် အမှန်ကန်ဆုံး ဘာသာပြန်ခြင်း
    """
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
                    last_err = f"Gemini({model_name}) err: {str(e)[:120]}"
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
    """Primary Key / Universal AI ဖြင့် Mini-Batch ဘာသာပြန်ပြီး Quality/Loop စစ်ဆေးခြင်း"""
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

    # ထက်ဝက်ကျော် ပျက်နေလျှင် သို့မဟုတ် ၁ ကြောင်းမှမရလျှင် Backup ဆီ လွှဲနိုင်ရန် Error တက်မည်
    if not parsed or (bad_count >= 2 and bad_count >= max(2, len(todo) // 2)):
        raise RuntimeError(f"QUALITY_REJECTED: valid={len(parsed)}, bad={bad_count}")

    return parsed


async def run_fast_parallel_translator(
    batches: List[List[Dict[str, Any]]],
    settings: Dict[str, Any],
    deps: Dict[str, Any],
    gemini_keys: List[str],
    translated_map: Dict[int, str],
    batch_events: List[asyncio.Event],
    on_progress: Optional[Callable[[int, int], None]] = None,
):
    """
    Fast Parallel Translation Engine:
    - Tier 1 (Primary): Admin Panel Primary API Keys ၃ ခုဖြင့် Mini-Batch များကို ပြိုင်တူ ခွဲဝေဘာသာပြန်မည်။
    - Tier 2 (Direct Gemini Backup): Primary Key များ 502/Timeout/Quality-Fail ဖြစ်တာနဲ့
      Direct Google Gemini 2.5 Flash (Structured JSON) က ချက်ချင်း အစားဝင် ဘာသာပြန်ပေးမည်။
    - Tier 3 (Emergency): Secondary / Universal AI Fallback
    """
    num_batches = len(batches)
    work_queue: asyncio.Queue = asyncio.Queue()
    remaining_per_batch: Dict[int, set] = {}
    batch_context_map: Dict[int, List[str]] = {}
    all_items_by_id: Dict[int, tuple[int, Dict[str, Any]]] = {}
    remaining_all_ids: set = set()
    done_batches = 0

    prev_speech_history: List[str] = []
    for b_idx, b_chunks in enumerate(batches):
        speech_items = [
            {
                "id": int(c["index"]),
                "text": c["src_text"].strip(),
                "dur": max(0.5, round(float(c["end"]) - float(c["start"]), 2)),
            }
            for c in b_chunks
            if (c.get("src_text") or "").strip()
        ]
        batch_context_map[b_idx] = list(prev_speech_history[-2:])
        for it in speech_items:
            prev_speech_history.append(it["text"])

        remaining_per_batch[b_idx] = {it["id"] for it in speech_items}
        if not speech_items:
            batch_events[b_idx].set()
            done_batches += 1
        else:
            for it in speech_items:
                all_items_by_id[it["id"]] = (b_idx, it)
                remaining_all_ids.add(it["id"])
            await work_queue.put((b_idx, speech_items, 0))

    if not remaining_all_ids:
        return

    lock = asyncio.Lock()

    async def _record_results(b_idx: int, new_res: Dict[int, str]):
        nonlocal done_batches
        async with lock:
            for cid, txt in new_res.items():
                if txt:
                    translated_map[cid] = txt
                    remaining_all_ids.discard(cid)
                    remaining_per_batch[b_idx].discard(cid)
            if not remaining_per_batch[b_idx] and not batch_events[b_idx].is_set():
                batch_events[b_idx].set()
                done_batches += 1
                if on_progress:
                    on_progress(done_batches, num_batches)

    primary_cfg = deps["get_primary_ai_config"]() if "get_primary_ai_config" in deps else None
    p_base = (primary_cfg or {}).get("base_url", "").strip()
    p_model = (primary_cfg or {}).get("model", "").strip()
    p_keys = [k.strip() for k in ((primary_cfg or {}).get("keys") or []) if (k or "").strip()]
    clean_gemini = [k.strip() for k in (gemini_keys or []) if (k or "").strip()]
    fallback_ai = deps["call_universal_ai"]

    async def _translate_via_backup(b_idx: int, todo_items: List[Dict[str, Any]]) -> Dict[int, str]:
        """Direct Gemini 2.5 Flash Structured JSON ကို Backup အဖြစ် အရင်ခေါ်ပြီး မရမှသာ Universal AI ဆင်းမည်"""
        prev_ctx = batch_context_map.get(b_idx, [])
        if clean_gemini:
            try:
                return await _call_direct_gemini_structured_batch(todo_items, prev_ctx, settings, clean_gemini)
            except Exception as ge:
                print(f"[Gemini Backup Retry Warn] Batch {b_idx + 1}: {str(ge)[:130]} -> Universal AI Fallback")
        return await translate_items_with_openai_caller(todo_items, prev_ctx, settings, fallback_ai, translated_map)

    if p_base and p_model and p_keys:
        active_keys = p_keys[:3] if len(p_keys) >= 3 else p_keys
        alive_workers = len(active_keys)
        print(f"[Fast Parallel Translation] {num_batches} Mini-Batches -> Primary Keys {len(active_keys)} ခု (Backup: Direct Gemini {len(clean_gemini)} Keys)")

        async def _primary_worker(w_idx: int, api_key: str):
            nonlocal alive_workers
            label = f"PrimaryKey#{w_idx + 1}"
            consec_fails = 0
            if w_idx > 0:
                await asyncio.sleep(w_idx * 0.4)

            async def _pinned_caller(messages: List[Dict[str, str]], temperature: float = 0.3) -> str:
                return await _call_single_key_openai_api(label, p_base, p_model, api_key, messages, temperature)

            while remaining_all_ids:
                try:
                    b_idx, items, attempts = await asyncio.wait_for(work_queue.get(), timeout=0.6)
                except asyncio.TimeoutError:
                    continue

                todo_items = [it for it in items if it["id"] in remaining_all_ids]
                if not todo_items:
                    work_queue.task_done()
                    continue

                # Primary ၂ ကြိမ် မရတာနဲ့ အချိန်မဖြုန်းဘဲ Direct Gemini Backup ဆီ ချက်ချင်းလွှဲမည်
                if attempts >= 2:
                    try:
                        res = await _translate_via_backup(b_idx, todo_items)
                        await _record_results(b_idx, res)
                        leftover = [it for it in todo_items if it["id"] in remaining_all_ids]
                        if leftover:
                            # Backup မှာ ID အချို့ကျန်ခဲ့ပါက တစ်ခေါက်ထပ်ဖြည့်ပြီး နောက်ဆုံးကျန်ပါက မူရင်းစာဖြင့် ပိတ်မည်
                            try:
                                res2 = await _translate_via_backup(b_idx, leftover)
                                await _record_results(b_idx, res2)
                            except Exception:
                                pass
                            still_left = [it for it in leftover if it["id"] in remaining_all_ids]
                            if still_left:
                                await _record_results(b_idx, {it["id"]: it["text"] for it in still_left})
                    finally:
                        work_queue.task_done()
                    continue

                try:
                    res = await translate_items_with_openai_caller(
                        todo_items, batch_context_map.get(b_idx, []), settings, _pinned_caller, translated_map
                    )
                    consec_fails = 0
                    await _record_results(b_idx, res)
                    leftover = [it for it in todo_items if it["id"] in remaining_all_ids]
                    if leftover:
                        await work_queue.put((b_idx, leftover, attempts + 1))
                    else:
                        print(f"[{label} OK] Batch {b_idx + 1}/{num_batches} ({len(todo_items)} lines)")
                    work_queue.task_done()
                except Exception as exc:
                    consec_fails += 1
                    err_s = str(exc)
                    low_e = err_s.lower()
                    leftover = [it for it in todo_items if it["id"] in remaining_all_ids]
                    if leftover:
                        await work_queue.put((b_idx, leftover, attempts + 1))
                        print(f"[{label} Fail -> Backup/Other Key] Batch {b_idx + 1}: {err_s[:100]}")
                    work_queue.task_done()

                    if "http 401" in low_e or "http 403" in low_e or consec_fails >= 2:
                        alive_workers = max(0, alive_workers - 1)
                        print(f"[{label} Disabled] ကျန် Primary Workers: {alive_workers} (ကျန်အပိုင်းများ Direct Gemini Backup ဆီ ဆင်းမည်)")
                        break
                    elif "http 429" in low_e:
                        await asyncio.sleep(6.0)
                    else:
                        await asyncio.sleep(1.5)

        await asyncio.gather(*(_primary_worker(i, k) for i, k in enumerate(active_keys)))

    # Primary Key အားလုံး Disable ဖြစ်သွားလျှင် သို့မဟုတ် မထည့်ထားလျှင် Direct Gemini Backup Workers ၃ ခု ပြိုင်တူ အပြီးသတ်ပေးမည်
    if remaining_all_ids:
        backup_workers = min(3, max(1, len(clean_gemini) or 1), num_batches)
        print(f"[Direct Gemini Backup Pool] ကျန် {len(remaining_all_ids)} lines ကို Worker {backup_workers} ခုဖြင့် ပြိုင်တူ ဘာသာပြန်မည်")

        backup_queue: asyncio.Queue = asyncio.Queue()
        by_batch: Dict[int, List[Dict[str, Any]]] = {}
        for cid in sorted(list(remaining_all_ids)):
            b_idx, it = all_items_by_id[cid]
            by_batch.setdefault(b_idx, []).append(it)
        for b_idx in sorted(by_batch.keys()):
            await backup_queue.put((b_idx, by_batch[b_idx]))

        async def _backup_worker(w_idx: int):
            if w_idx > 0:
                await asyncio.sleep(w_idx * 0.3)
            while not backup_queue.empty():
                try:
                    b_idx, rem_items = backup_queue.get_nowait()
                except asyncio.QueueEmpty:
                    break
                try:
                    res = await _translate_via_backup(b_idx, rem_items)
                    await _record_results(b_idx, res)
                    still_left = [it for it in rem_items if it["id"] in remaining_all_ids]
                    if still_left:
                        try:
                            res2 = await _translate_via_backup(b_idx, still_left)
                            await _record_results(b_idx, res2)
                        except Exception:
                            pass
                        final_left = [it for it in still_left if it["id"] in remaining_all_ids]
                        if final_left:
                            await _record_results(b_idx, {it["id"]: it["text"] for it in final_left})
                finally:
                    backup_queue.task_done()

        await asyncio.gather(*(_backup_worker(i) for i in range(backup_workers)))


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
        update_job({"status": "segmenting", "stage_text": "ဗီဒီယို ၃ ပိုင်းခွဲ Transcribe နှင့် Cloud Nodes နှိုးနေသည်..."})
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

        # ၂။ တစ်ပုဒ်လုံး ၃ ပိုင်းခွဲ၍ Groq Random + Failover Transcribe
        if needs_transcript:
            update_job({"stage_text": "တစ်ပုဒ်လုံး ၃ ပိုင်းခွဲပြီး Groq Keys ၃ ခုဖြင့် Transcribe ထုတ်နေသည်..."})
            chunks = await transcribe_video_3parts_groq(input_path, total_dur, chunks_dir, groq_keys, gemini_keys)
        else:
            chunks = await detect_speech_and_silent_chunks(str(input_path), target_len=10.0)

        total_chunks = len(chunks)
        trans_batches = split_chunks_into_fast_batches(chunks, max_speech_per_batch=15)
        num_batches = len(trans_batches)

        update_job({
            "status": "processing",
            "total_chunks": total_chunks,
            "completed_chunks": 0,
            "active_slots": 0,
            "stage_text": f"Mini-Batch {num_batches} တွဲကို ပြိုင်တူဘာသာပြန်နေသည် (Direct Gemini Backup Ready)...",
        })

        voice_id = settings.get("recap_voice", "aung_thu")
        voice_speed = float(settings.get("voice_speed", 1.0))
        recap_engine = settings.get("recap_engine", "edge")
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
        tts_edge_sem = asyncio.Semaphore(4)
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
            return f"{node_tag}: {completed_count}/{total_chunks} Render | {producer_note}" if producer_note else f"{node_tag}: {completed_count}/{total_chunks} chunks Render နေသည်..."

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

        # ၃။ Fast Parallel Translation (Primary 3 Keys -> Direct Gemini 2.5 Flash Structured Backup)
        translated_map: Dict[int, str] = {}
        batch_events: List[asyncio.Event] = [asyncio.Event() for _ in range(num_batches)]
        translator_error: Optional[Exception] = None

        if needs_transcript:
            def _on_trans_progress(done_b: int, tot_b: int):
                nonlocal producer_note
                producer_note = f"ဘာသာပြန် {done_b}/{tot_b} အတွဲ ပြီး"
                update_job({"stage_text": build_stage_text()})

            async def _translator_supervisor():
                nonlocal translator_error
                try:
                    await run_fast_parallel_translator(
                        trans_batches, settings, deps, gemini_keys, translated_map, batch_events, on_progress=_on_trans_progress
                    )
                except Exception as exc:
                    translator_error = exc
                finally:
                    for ev in batch_events:
                        ev.set()

            translator_task = asyncio.create_task(_translator_supervisor())
        else:
            for ev in batch_events:
                ev.set()

        # ၄။ Rolling Consumer: Batch 1 ပြီးတာနဲ့ စက္ကန့်ပိုင်းအတွင်း TTS + wm_t0 တွက်ပြီး Instabox တန်း Render
        cum_t = 0.0
        for b_idx, b_chunks in enumerate(trans_batches):
            for rt in render_tasks:
                if rt.done() and not rt.cancelled():
                    exc_early = rt.exception()
                    if exc_early is not None:
                        raise exc_early

            if needs_transcript:
                await batch_events[b_idx].wait()
                if translator_error is not None:
                    raise translator_error
                for item in b_chunks:
                    dur_i = max(0.5, float(item["end"]) - float(item["start"]))
                    raw_t = translated_map.get(int(item["index"]), "")
                    item["translated_text"] = _sanitize_tts_text(item.get("src_text", ""), raw_t, dur_sec=dur_i)

                if tool == "recap":
                    async with progress_lock:
                        producer_note = f"Batch {b_idx + 1}/{num_batches} အသံသွင်းနေသည်..."
                        update_job({"stage_text": build_stage_text()})

                    if recap_engine == "gemini" and gemini_keys:
                        for sub_g in group_chunks_by_window(b_chunks, window_sec=60.0):
                            part_tts = await synthesize_1min_batch_studio_tts(
                                sub_g, voice_id, gemini_keys, chunks_dir, speed_mult=voice_speed
                            )
                            tts_paths_map.update(part_tts)
                    else:
                        async def single_voice_task(c: Dict[str, Any]):
                            txt = (c.get("translated_text") or "").strip()
                            if not txt:
                                return
                            c_idx = c["index"]
                            out_p = chunks_dir / f"tts_{c_idx:04d}.mp3"
                            async with tts_edge_sem:
                                await synthesize_mingala_voice(txt, voice_id, out_p, speed_mult=voice_speed)
                            if out_p.exists() and out_p.stat().st_size > 100:
                                tts_paths_map[c_idx] = out_p

                        await asyncio.gather(*(single_voice_task(c) for c in b_chunks))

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
                producer_note = f"Batch {b_idx + 1}/{num_batches} Render လွှတ်ပြီး" if b_idx < num_batches - 1 else ""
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
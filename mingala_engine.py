import asyncio
import base64
import json
import os
import re
import shutil
import time
from pathlib import Path
from typing import Any, Dict, List, Optional
import httpx

from mingala_voice import synthesize_mingala_voice, synthesize_1min_batch_studio_tts

APP_DIR = Path(__file__).resolve().parent

# Altare Container RAM မပြည့်စေရန် အခြေခံ Slot နှင့် WAV Extract Limit
MAX_TOTAL_SLOTS = 6
MAX_WAV_EXTRACT_CONCURRENT = 2


class SmartAudioKeyPool:
    """User များရင်များသလို Key အားလုံးဆီ Round-Robin + Least-Loaded ဖြင့် မျှဝေသုံးစွဲပေးမည့် Global Pool"""

    def __init__(self):
        self._lock = asyncio.Lock()
        self._rr_index = 0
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
                    n = len(candidates)
                    ordered = [candidates[(self._rr_index + i) % n] for i in range(n)]
                    self._rr_index = (self._rr_index + 1) % n
                    chosen = min(ordered, key=lambda k: self._active.get(k, 0))
                    self._active[chosen] = self._active.get(chosen, 0) + 1
                    return chosen

                cooling = [
                    k for k in clean_keys
                    if k not in self._dead_keys and k not in exclude
                ]
                if not cooling:
                    return None
                soonest = min(self._cooldown_until.get(k, now) for k in cooling)
                wait_sec = max(0.5, min(12.0, soonest - now))

            await asyncio.sleep(wait_sec)
        return None

    async def release_key(self, key: str, status: str = "ok", retry_after: float = 25.0):
        async with self._lock:
            if key in self._active and self._active[key] > 0:
                self._active[key] -= 1
            if status == "dead":
                self._dead_keys.add(key)
            elif status == "cooldown":
                self._cooldown_until[key] = time.time() + max(5.0, min(60.0, retry_after))


AUDIO_KEY_POOL = SmartAudioKeyPool()


def sanitize_public_error(raw_err: str) -> str:
    """User ဘက်သို့ နည်းပညာအမည်များ လုံးဝမပေါက်ကြားစေရန် MINGALA Error Code ဖြင့်သာ ပြန်ပေးခြင်း"""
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
    """Video ထဲမှ စကားပြော/မပြော အပိုင်းများကို -vn ဖြင့် အမြန်ဆုံး ခွဲထုတ်ခြင်း"""
    info = await get_media_info(video_path)
    total_dur = float(info.get("format", {}).get("duration", 0))
    if total_dur <= 0:
        raise ValueError("Video duration ဖတ်မရပါ (ဖိုင်ပျက်နေနိုင်သည်)")

    _, _, err = await run_cmd([
        "ffmpeg", "-threads", "1", "-i", video_path,
        "-vn", "-af", "silencedetect=noise=-32dB:d=0.65",
        "-f", "null", "-",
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
        if seg["type"] == "speech" and (e - s) > target_len + 2.0:
            t = s
            while t < e:
                nxt = min(t + target_len, e)
                if nxt - t >= 0.35:
                    final_chunks.append({"index": idx, "type": "speech", "start": round(t, 3), "end": round(nxt, 3)})
                    idx += 1
                t = nxt
        else:
            final_chunks.append({"index": idx, "type": seg["type"], "start": round(s, 3), "end": round(e, 3)})
            idx += 1

    return final_chunks


def hex_to_ass_color(hex_color: str) -> str:
    c = (hex_color or "#eab308").lstrip("#")
    if len(c) != 6:
        return "&H0008B3EA"
    r, g, b = c[0:2], c[2:4], c[4:6]
    return f"&H00{b}{g}{r}".upper()


def split_burmese_single_line_phrases(text: str, max_chars: int = 20) -> List[str]:
    """မြန်မာစာလုံး တစ်ဝက်တစ်ပျက် မပြတ်စေဘဲ စကားတစ်ခွန်းစာ (တစ်ကြောင်းတည်း) စီ ခွဲထုတ်ပေးခြင်း"""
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
        prev_virama = s[i - 1] == "\u1039"
        next_coda = i + 1 < len(s) and s[i + 1] in ("\u103A", "\u1039")
        return is_base and (not prev_virama) and (not next_coda)

    for clause in raw_clauses:
        rem = clause
        while len(rem) > max_chars:
            cut = -1
            sp = rem.rfind(" ", int(max_chars * 0.45), max_chars + 1)
            if sp != -1:
                cut = sp
            else:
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
        bx1 = max(0, int(tw * float(box["xMin"])))
        bx2 = min(tw, int(tw * float(box["xMax"])))
        by1 = max(0, int(th * float(box["yMin"])))
        by2 = min(th, int(th * float(box["yMax"])))
        box_w = max(80, bx2 - bx1)
        box_h = max(36, by2 - by1)
        cx = (bx1 + bx2) // 2
        cy = (by1 + by2) // 2

        base_font = max(20, min(int(box_h * 0.62), int(th * 0.036 * sub_scale)))
        max_chars = max(10, min(26, int(box_w / max(14, base_font * 0.62))))
        pos_tag = f"{{\\an5\\pos({cx},{cy})\\clip({bx1},{by1},{bx2},{by2})}}"
    else:
        base_font = max(24, int(th * 0.038 * sub_scale))
        center_pct = float(settings.get("sub_position", 88.0))
        cx = tw // 2
        cy = max(30, min(th - 30, int(th * center_pct / 100.0)))
        max_chars = 18 if tw <= 720 else 30
        pos_tag = f"{{\\an5\\pos({cx},{cy})}}"

    def fmt_ass_t(sec: float) -> str:
        sec = max(0.0, sec)
        h = int(sec // 3600)
        m = int((sec % 3600) // 60)
        s = sec % 60
        return f"{h}:{m:02d}:{s:05.2f}"

    phrases = split_burmese_single_line_phrases(text, max_chars=max_chars)
    if not phrases:
        return

    total_chars = sum(max(1, len(p)) for p in phrases)
    cur_t = 0.0
    events = []
    for i, phrase in enumerate(phrases):
        seg_len = duration * (max(1, len(phrase)) / total_chars)
        end_t = duration if i == len(phrases) - 1 else min(duration, cur_t + seg_len)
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
    errors = []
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
        _, _, vol_err = await run_cmd([
            "ffmpeg", "-threads", "1", "-i", video_path,
            "-vn", "-af", "volumedetect", "-f", "null", "-",
        ])
        m_max = re.search(r"max_volume:\s*(-?\d+(\.\d+)?)\s*dB", vol_err)
        if m_max and float(m_max.group(1)) < -58.0:
            errors.append(f"အသံလုံးဝပျောက်နေ/တိုးလွန်းနေသည် ({m_max.group(1)} dB)")

    warnings = []
    if v_streams and v_dur <= 600:
        freeze_interval = float(settings.get("freeze_interval", 0))
        zoom_dur = float(settings.get("zoom_duration", 2.0))
        max_freeze = max(25.0, zoom_dur + 18.0) if freeze_interval > 0 else 25.0
        _, _, frz_err = await run_cmd([
            "ffmpeg", "-threads", "1", "-i", video_path,
            "-an", "-vf", f"freezedetect=n=0.0005:d={max_freeze}",
            "-f", "null", "-",
        ])
        if "freeze_start:" in frz_err:
            warnings.append(f"Static scene detected (> {max_freeze:.1f}s)")

    return {"passed": len(errors) == 0, "errors": errors, "warnings": warnings}


async def groq_stt_chunk(wav_path: str, groq_keys: List[str], gemini_keys: Optional[List[str]] = None) -> str:
    """Load-Balanced Key Pool ဖြင့် အသံဖိုင်အား စာသားဖတ်ခြင်း (Dead Key Auto-Skip + Cooldown + Backup Fallback)"""
    with open(wav_path, "rb") as f:
        wav_bytes = f.read()

    tried = set()
    last_err = "No valid audio keys"
    max_tries = max(1, len(groq_keys) * 2)

    async with httpx.AsyncClient(timeout=60.0) as client:
        for _ in range(max_tries):
            key = await AUDIO_KEY_POOL.acquire_key(groq_keys, tried)
            if not key:
                break
            tried.add(key)
            try:
                res = await client.post(
                    "https://api.groq.com/openai/v1/audio/transcriptions",
                    headers={"Authorization": f"Bearer {key}"},
                    files={"file": ("chunk.wav", wav_bytes, "audio/wav")},
                    data={"model": "whisper-large-v3-turbo", "response_format": "json"},
                )
                if res.status_code == 200:
                    await AUDIO_KEY_POOL.release_key(key, "ok")
                    return (res.json().get("text") or "").strip()
                if res.status_code in (401, 403):
                    await AUDIO_KEY_POOL.release_key(key, "dead")
                    last_err = f"STT_AUTH HTTP {res.status_code}: {res.text[:120]}"
                elif res.status_code == 429:
                    ra = float(res.headers.get("retry-after", "25") or 25)
                    await AUDIO_KEY_POOL.release_key(key, "cooldown", ra)
                    last_err = f"STT_RATE HTTP 429: {res.text[:120]}"
                else:
                    await AUDIO_KEY_POOL.release_key(key, "cooldown", 6.0)
                    last_err = f"STT_HTTP {res.status_code}: {res.text[:120]}"
            except Exception as e:
                await AUDIO_KEY_POOL.release_key(key, "cooldown", 5.0)
                last_err = f"STT_NET: {e}"

        for gk in (gemini_keys or []):
            g_clean = (gk or "").strip()
            if not g_clean:
                continue
            try:
                b64_wav = base64.b64encode(wav_bytes).decode("ascii")
                g_res = await client.post(
                    f"https://generativelanguage.googleapis.com/v1beta/models/gemini-2.5-flash:generateContent?key={g_clean}",
                    json={
                        "contents": [{
                            "parts": [
                                {"text": "Transcribe the spoken speech in this audio accurately. Return ONLY the spoken transcript text, or empty string if silent."},
                                {"inlineData": {"mimeType": "audio/wav", "data": b64_wav}},
                            ]
                        }],
                        "generationConfig": {"temperature": 0.1},
                    },
                )
                if g_res.status_code == 200:
                    g_data = g_res.json()
                    txt = g_data.get("candidates", [{}])[0].get("content", {}).get("parts", [{}])[0].get("text", "")
                    return (txt or "").strip()
            except Exception:
                continue

    raise RuntimeError(last_err)


def group_chunks_by_minute(chunks: List[Dict[str, Any]], window_sec: float = 60.0) -> List[List[Dict[str, Any]]]:
    """Chunk များကို ၁ မိနစ် (60s) စာ တစ်တွဲစီ စုစည်းပေးခြင်း"""
    groups: List[List[Dict[str, Any]]] = []
    cur_group: List[Dict[str, Any]] = []
    cur_dur = 0.0

    for c in chunks:
        seg_dur = max(0.35, c["end"] - c["start"])
        if cur_group and (cur_dur + seg_dur) > window_sec:
            groups.append(cur_group)
            cur_group = [c]
            cur_dur = seg_dur
        else:
            cur_group.append(c)
            cur_dur += seg_dur

    if cur_group:
        groups.append(cur_group)
    return groups


def _build_strict_spoken_rules(target_lang: str) -> str:
    return (
        f"STRICT SPOKEN-LANGUAGE RULES (APPLY TO {target_lang} ONLY):\n"
        f"1. Sound 100% like a real human talking naturally out loud in {target_lang} — NEVER like reading a textbook, news script, essay, or robotic literal translation.\n"
        f"2. Use authentic everyday colloquial phrasing, natural conversational connectors, contractions, and smooth spoken rhythm suitable for voiceover dubbing.\n"
        f"3. If {target_lang} is Myanmar/Burmese: STRICTLY FORBID bookish/literary written forms (NEVER use သည်, ၏, ၌, ၍, သော, မှ, မည်, ဖြစ်သည်, လိမ့်မည်, သော်လည်း, ကြောင့်ဖြစ်သည်). ALWAYS use natural spoken Burmese endings and connectors (တယ်, နေတယ်, တာပါ, ပေါ့, လေ, မယ်, သွားပြီ, လိုက်တယ်, က, မှာ, နဲ့, ဒါပေမဲ့, အဲ့ဒါကြောင့်).\n"
        f"4. Keep pacing concise so it matches the video timing. Do NOT output explanations, notes, or English unless {target_lang} is English."
    )


async def batch_translate_1min_group(
    group: List[Dict[str, Any]],
    settings: Dict[str, Any],
    call_universal_ai,
) -> Dict[int, str]:
    """၁ မိနစ်စာ စာသားအတွဲတစ်ခုလုံးကို JSON Error လုံးဝမဖြစ်နိုင်သော [ID] Format ဖြင့် API တစ်ကြိမ်တည်း ဘာသာပြန်ခြင်း"""
    speech_items = [
        {"id": int(c["index"]), "text": c["src_text"].strip()}
        for c in group
        if (c.get("src_text") or "").strip()
    ]
    if not speech_items:
        return {}

    valid_ids = {it["id"] for it in speech_items}
    target_lang = settings.get("target_lang", "မြန်မာ (Myanmar)")
    tool = settings.get("tool", "recap")
    mode = "original" if tool == "subtitle" else settings.get("recap_mode", "original")
    spoken_rules = _build_strict_spoken_rules(target_lang)

    format_rules = (
        "OUTPUT FORMAT (STRICT — DO NOT USE JSON OR MARKDOWN):\n"
        "Output ONLY one line per item using the exact format:\n"
        "[ID] translated spoken text\n"
        "Example:\n"
        "[0] ဒီလူကတော့ တောင်ထိပ်မှာ တစ်ယောက်တည်း တွင်းတူးနေတာပေါ့\n"
        "[1] အဲ့ဒီအချိန်မှာပဲ အနောက်ကနေ အသံကြီးတစ်ခု ကြားလိုက်ရတယ်\n"
        "Keep every [ID] number identical to the input. Do NOT skip any ID. No extra explanation."
    )

    if mode == "own":
        sys_p = (
            f"You are a captivating Movie Recap storyteller talking out loud to a friend in {target_lang}.\n"
            "Observe the full 1-minute sequence and narrate each line smoothly in natural 3rd-person storytelling style.\n"
            f"{spoken_rules}\n{format_rules}"
        )
        temp = 0.55
    else:
        sys_p = (
            f"You are an expert film dubbing scriptwriter translating dialogue into natural everyday spoken {target_lang}.\n"
            "Keep story context consistent across the 1-minute scene, and make every line sound like a real person talking.\n"
            f"{spoken_rules}\n{format_rules}"
        )
        temp = 0.3

    user_msg = "\n".join(f"[{it['id']}] {it['text']}" for it in speech_items)
    translated_map: Dict[int, str] = {}

    try:
        raw_reply = await call_universal_ai(
            [{"role": "system", "content": sys_p}, {"role": "user", "content": user_msg}],
            temperature=temp,
        )
        clean_reply = re.sub(r"```[a-zA-Z]*\n?", "", raw_reply).replace("```", "").strip()

        # ၁။ [ID] Text ပုံစံဖြင့် တစ်ကြောင်းချင်း ဆွဲထုတ်ခြင်း (မျက်တောင်ကွင်း/စာသားရှည်လည်း လုံးဝမပျက်)
        for line in clean_reply.splitlines():
            m = re.match(r"^\s*(?:[-*•]\s*)?(?:\[\s*(\d+)\s*\]\s*[:\-|)]?|(\d+)\s*[:\-|)])\s*(.+)$", line)
            if m:
                cid = int(m.group(1) or m.group(2))
                txt = m.group(3).strip().strip('"').strip("'").strip()
                if cid in valid_ids and txt:
                    translated_map[cid] = txt

        # ၂။ အကယ်၍ Model က JSON ပုံစံထုတ်ပေးမိခဲ့ရင်လည်း Regex ဖြင့် အလိုအလျောက် ဆယ်ယူမည်
        if not translated_map:
            for jm in re.finditer(r'"id"\s*:\s*(\d+)[^}\n]{0,60}?"(?:text|translation)"\s*:\s*"([^"\n]+)', clean_reply):
                cid = int(jm.group(1))
                txt = jm.group(2).strip()
                if cid in valid_ids and txt:
                    translated_map[cid] = txt
    except Exception as parse_err:
        print(f"[Batch Translate Parse Warning]: {parse_err}")

    # ကျန်ခဲ့သော ID အနည်းငယ်ရှိမှသာ API ဝန်မပိစေရန် ၁ ခုချင်းစီ ပြန်ဖြည့်မည်
    missing_items = [
        it for it in speech_items
        if it["id"] not in translated_map or not translated_map[it["id"]]
    ]
    if missing_items:
        single_sys = (
            f"Rewrite this scene narration in natural spoken 3rd-person storytelling {target_lang}.\n"
            f"{spoken_rules}\nReturn ONLY the spoken sentence."
            if mode == "own"
            else f"Translate this dialogue into natural everyday spoken {target_lang} for video dubbing.\n"
            f"{spoken_rules}\nReturn ONLY the spoken translated line."
        )
        for item in missing_items:
            res_txt = await call_universal_ai(
                [{"role": "system", "content": single_sys}, {"role": "user", "content": item["text"]}],
                temperature=temp,
            )
            cleaned_single = re.sub(r"^\s*\[\s*\d+\s*\]\s*[:\-|)]?\s*", "", res_txt.strip()).strip('"').strip()
            translated_map[item["id"]] = cleaned_single
            await asyncio.sleep(0.4)

    return translated_map


async def init_online_instabox_workers(
    job_id: str,
    worker_urls: List[str],
    secret: str,
    base_url: str,
    wake_attempts: int = 3,
    wake_delay: float = 3.5,
) -> tuple[List[str], List[str]]:
    """Instabox စက်အားလုံးကို မနိုးမချင်း ၃ ကြိမ်အထိ နှိုးပြီး Source Video ကြိုတင်ချပေးခြင်း"""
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
            # ၁။ စက်မနိုးမချင်း ၃ ကြိမ်အထိ နှိုးမည်
            for attempt in range(1, wake_attempts + 1):
                try:
                    h = await client.get(f"{u}/health", timeout=10.0)
                    if h.status_code == 200:
                        awake = True
                        print(f"[Instabox Ready] {u} (Wake Attempt {attempt}/{wake_attempts})")
                        break
                    last_health_err = f"HTTP {h.status_code}"
                    print(f"[Instabox Waking] {u} -> {last_health_err} ({attempt}/{wake_attempts})")
                except Exception as e:
                    last_health_err = str(e)[:100]
                    print(f"[Instabox Waking] {u} -> {last_health_err} ({attempt}/{wake_attempts})")
                if attempt < wake_attempts:
                    await asyncio.sleep(wake_delay)

            if not awake:
                return None, f"NODE_CONNECT {u} /health failed after {wake_attempts} wake attempts: {last_health_err}"

            # ၂။ နိုးလာသောစက်ပေါ်သို့ Source Video & Font ချပေးမည် (ယာယီငြိရင် ၂ ကြိမ်စမ်းမည်)
            last_init_err = ""
            for init_try in range(2):
                try:
                    r = await client.post(
                        f"{u}/init-job",
                        headers=headers,
                        json={"job_id": job_id, "source_url": source_url, "font_url": font_url},
                    )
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
            # Render ဖိုင်ကြီး မပို့ခင် စက်ပြန်အိပ် (Paused) နေရင် အရင်နှိုးစစ်မည်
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
    render_tasks: List[asyncio.Task] = []

    def update_job(fields: Dict[str, Any]):
        video_jobs_col.update_one({"job_id": job_id}, {"$set": fields})

    try:
        # ၁။ ဗီဒီယိုခွဲနေစဉ်ကတည်းက Instabox စက်အားလုံးကို Background မှ ၃ ကြိမ်အထိ ကြိုနှိုး+Init လုပ်ထားမည်
        update_job({"status": "segmenting", "stage_text": "ဗီဒီယိုအပိုင်းခွဲပြီး Cloud Nodes များကို နှိုးနေသည်..."})
        workers_init_task = asyncio.create_task(
            init_online_instabox_workers(job_id, worker_urls, worker_secret, public_base, wake_attempts=3, wake_delay=3.5)
        )
        async def _keep_workers_awake_during_job():
            while True:
                await asyncio.sleep(25.0)
                if not worker_urls:
                    continue
                try:
                    async with httpx.AsyncClient(timeout=6.0, verify=False) as kc:
                        await asyncio.gather(
                            *(kc.get(f"{u}/health") for u in worker_urls),
                            return_exceptions=True,
                        )
                except Exception:
                    pass

        keepalive_task = asyncio.create_task(_keep_workers_awake_during_job())

        src_info = await get_media_info(str(input_path))
        has_orig_audio = any(s.get("codec_type") == "audio" for s in src_info.get("streams", []))

        chunks = await detect_speech_and_silent_chunks(str(input_path), target_len=10.0)
        total_chunks = len(chunks)
        minute_groups = group_chunks_by_minute(chunks, window_sec=60.0)
        total_minutes = len(minute_groups)

        update_job({
            "status": "processing",
            "total_chunks": total_chunks,
            "completed_chunks": 0,
            "active_slots": 0,
            "stage_text": f"၁ မိနစ်ချင်း Rolling Pipeline စတင်နေသည် ({total_minutes} မိနစ် / {total_chunks} ပိုင်း)...",
        })

        groq_keys = deps["get_groq_keys"]()
        gemini_keys = deps["get_gemini_keys"]() if "get_gemini_keys" in deps else []
        dynamic_stt_limit = max(3, min(12, max(1, len(groq_keys)) * 2))

        chunks_dir = work_dir / "chunks"
        chunks_dir.mkdir(parents=True, exist_ok=True)
        tool = settings.get("tool", "recap")
        needs_transcript = tool in ("recap", "subtitle") and has_orig_audio
        voice_id = settings.get("recap_voice", "aung_thu")
        voice_speed = float(settings.get("voice_speed", 1.0))
        recap_engine = settings.get("recap_engine", "edge")

        ratio_map = {"9:16": (720, 1280), "16:9": (1280, 720), "1:1": (720, 720), "4:5": (720, 900)}
        tw, th = ratio_map.get(settings.get("aspect_ratio", "9:16"), (720, 1280))

        # Logo နှင့် Moving Channel Name PNG ဖိုင်များကို တစ်ကြိမ်တည်း ကြိုထုတ်ထားမည်
        logo_path: Optional[Path] = None
        if settings.get("logo_enabled") and settings.get("logo_base64"):
            try:
                raw_b64 = str(settings["logo_base64"])
                if "," in raw_b64:
                    raw_b64 = raw_b64.split(",", 1)[1]
                lp = work_dir / "user_logo.png"
                lp.write_bytes(base64.b64decode(raw_b64))
                if lp.exists() and lp.stat().st_size > 100:
                    logo_path = lp
            except Exception:
                logo_path = None

        wm_path: Optional[Path] = None
        if settings.get("wm_text_enabled") and settings.get("wm_text_base64"):
            try:
                raw_wm = str(settings["wm_text_base64"])
                if "," in raw_wm:
                    raw_wm = raw_wm.split(",", 1)[1]
                wp = work_dir / "wm_text.png"
                wp.write_bytes(base64.b64decode(raw_wm))
                if wp.exists() and wp.stat().st_size > 100:
                    wm_path = wp
            except Exception:
                wm_path = None

        worker_settings = {k: v for k, v in settings.items() if k not in ("logo_base64", "wm_text_base64")}

        stt_sem = asyncio.Semaphore(dynamic_stt_limit)
        wav_sem = asyncio.Semaphore(MAX_WAV_EXTRACT_CONCURRENT)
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
            if producer_note:
                return f"{node_tag}: {completed_count}/{total_chunks} Render | {producer_note}"
            return f"{node_tag}: {completed_count}/{total_chunks} chunks Render နေသည်..."

        async def extract_stt_one(c: Dict[str, Any]):
            if c["type"] != "speech":
                c["src_text"] = ""
                return
            idx = c["index"]
            dur = max(0.35, round(c["end"] - c["start"], 3))
            wav_path = chunks_dir / f"raw_{idx:04d}.wav"
            async with wav_sem:
                await run_cmd([
                    "ffmpeg", "-y", "-threads", "1",
                    "-ss", str(c["start"]), "-t", str(dur),
                    "-i", str(input_path), "-vn", "-ac", "1", "-ar", "16000", str(wav_path),
                ])
            try:
                async with stt_sem:
                    c["src_text"] = await groq_stt_chunk(str(wav_path), groq_keys, gemini_keys)
            finally:
                wav_path.unlink(missing_ok=True)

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
                        target_dur = dur
                        audio_mode = "orig" if has_orig_audio else "mute"
                    elif has_tts:
                        target_dur = float(chunk.get("_target_dur", dur))
                        audio_mode = "tts"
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
                            workers=online_workers,
                            secret=worker_secret,
                            job_id=job_id,
                            idx=idx,
                            start=chunk["start"],
                            raw_dur=dur,
                            target_dur=target_dur,
                            tw=tw,
                            th=th,
                            audio_mode=audio_mode,
                            settings=worker_settings,
                            tts_path=tts_path if audio_mode == "tts" else None,
                            ass_path=active_ass,
                            out_mp4=out_mp4,
                            logo_path=logo_path,
                            wm_path=wm_path,
                            wm_t0=float(chunk.get("_wm_t0", 0.0)),
                        )

                    if tts_path:
                        tts_path.unlink(missing_ok=True)
                        tts_paths_map.pop(idx, None)
                    ass_path.unlink(missing_ok=True)

                    async with progress_lock:
                        completed_count += 1
                        update_job({
                            "completed_chunks": completed_count,
                            "stage_text": build_stage_text(),
                        })
                    return {"index": idx, "path": str(out_mp4), "text": translated_text}
                finally:
                    async with progress_lock:
                        active_count -= 1
                        update_job({"active_slots": active_count})

        # --- 🚀 1-MINUTE ROLLING PIPELINE (မိနစ်အလိုက် ဘာသာပြန် -> အသံသွင်း -> တန်း Render) ---
        cum_t = 0.0

        for m_idx, grp in enumerate(minute_groups, start=1):
            # ရှေ့မိနစ် Render Task တစ်ခုခု Error တက်နေပြီဆိုရင် ချက်ချင်းရပ်မည် (API Credit မဖြုန်းရန်)
            for rt in render_tasks:
                if rt.done() and not rt.cancelled():
                    exc_early = rt.exception()
                    if exc_early is not None:
                        raise exc_early

            if needs_transcript:
                # (က) ယခု ၁ မိနစ်စာ အသံဖတ်ခြင်း (STT)
                async with progress_lock:
                    producer_note = f"မိနစ် {m_idx}/{total_minutes} အသံဖတ်နေသည်..."
                    update_job({"stage_text": build_stage_text()})
                await asyncio.gather(*(extract_stt_one(c) for c in grp))

                # (ခ) ယခု ၁ မိနစ်စာ လူစကားပြောသလို ဘာသာပြန်ခြင်း (API Keys အလှည့်ကျစနစ်ဖြင့်)
                async with progress_lock:
                    producer_note = f"မိနစ် {m_idx}/{total_minutes} ဘာသာပြန်နေသည်..."
                    update_job({"stage_text": build_stage_text()})
                t_map = await batch_translate_1min_group(grp, settings, deps["call_universal_ai"])
                for item in grp:
                    item["translated_text"] = t_map.get(item["index"], "")

                # (ဂ) Recap ဖြစ်ပါက ယခု ၁ မိနစ်စာ အသံတန်းသွင်းခြင်း (TTS)
                if tool == "recap":
                    async with progress_lock:
                        producer_note = f"မိနစ် {m_idx}/{total_minutes} အသံသွင်းနေသည်..."
                        update_job({"stage_text": build_stage_text()})

                    if recap_engine == "gemini" and gemini_keys:
                        part_map = await synthesize_1min_batch_studio_tts(
                            grp, voice_id, gemini_keys, chunks_dir, speed_mult=voice_speed
                        )
                        tts_paths_map.update(part_map)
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

                        await asyncio.gather(*(single_voice_task(c) for c in grp))

            # (ဃ) ယခု ၁ မိနစ်စာ Chunk အရှည်နှင့် Bouncing Watermark အချိန် (wm_t0) တိကျစွာ တွက်ချက်ခြင်း
            async def _precalc_dur(c: Dict[str, Any]):
                dur_c = max(0.35, round(c["end"] - c["start"], 3))
                tp = tts_paths_map.get(c["index"])
                if tool == "recap" and tp is not None and tp.exists() and tp.stat().st_size > 100:
                    tinfo = await get_media_info(str(tp))
                    td = float(tinfo.get("format", {}).get("duration", dur_c))
                    c["_target_dur"] = round(max(dur_c, td), 3)
                else:
                    c["_target_dur"] = dur_c

            await asyncio.gather(*(_precalc_dur(c) for c in grp))
            for c in grp:
                c["_wm_t0"] = round(cum_t, 3)
                cum_t += c["_target_dur"]

            # (င) ပထမဆုံး Render မလွှတ်ခင် ကြိုနှိုးထားသော Instabox စက်များ အဆင်သင့်ဖြစ်ကြောင်း အတည်ပြုခြင်း
            if not workers_ready:
                async with progress_lock:
                    producer_note = "Instabox Cloud Nodes များ နိုးလာသည်ကို စစ်ဆေးနေသည်..."
                    update_job({"stage_text": build_stage_text()})
                online_workers, init_errs = await workers_init_task
                if not online_workers:
                    raise RuntimeError(f"NODE_CONNECT: {' | '.join(init_errs)}")
                node_capacity = min(16, max(MAX_TOTAL_SLOTS, len(online_workers) * 3))
                slot_sem = asyncio.Semaphore(node_capacity)
                render_sem = asyncio.Semaphore(node_capacity)
                workers_ready = True

            # (စ) ယခု ၁ မိနစ်စာ Chunk များကို Instabox စက်များဆီ တန်းလွှတ် Render မည်
            #     (မစောင့်ဘဲ နောက်တစ်မိနစ် ဘာသာပြန်+အသံသွင်းခြင်းကို ချက်ချင်း ဆက်လုပ်သွားမည်)
            for c in grp:
                render_tasks.append(asyncio.create_task(handle_one_chunk(c)))

            async with progress_lock:
                producer_note = f"မိနစ် {m_idx}/{total_minutes} Render လွှတ်ပြီး" if m_idx < total_minutes else ""
                update_job({"stage_text": build_stage_text()})

        # မိနစ်အားလုံး Render လွှတ်ပြီးနောက် ကျန်နေသော Render Tasks များအားလုံး ပြီးဆုံးသည်အထိ စောင့်မည်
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
                f"🚨 <b>[MINGALA VIDEO QA ERROR]</b>\n\n"
                f"🆔 <b>Job ID:</b> <code>{job_id}</code>\n"
                f"👤 <b>User:</b> <code>{email}</code>\n"
                f"❌ <b>Errors:</b>\n• " + "\n• ".join(qa["errors"])
            )
            deps["create_notification"](ADMIN_EMAIL, f"QA Error Alert (Job {job_id})", f"User: {email}\nErrors: {err_summary}")
            deps["create_notification"](
                email,
                "ဗီဒီယို Error တွေ့ရှိ၍ Credit ပြန်အမ်းပြီးပါပြီ",
                f"Job {job_id} တွင် Error ({err_summary}) တွေ့ရှိသဖြင့် Credit ပြန်အမ်းပေးလိုက်ပါသည်။",
            )
            return

        update_job({"status": "uploading", "stage_text": "MINGALA 48h Storage သို့ သိမ်းဆည်းနေသည်..."})

        dest_rel = f"rendered_videos/MINGALA_{job_id}.mp4"
        dest_abs = (deps["MEDIA_ROOT"] / dest_rel).resolve()
        dest_abs.parent.mkdir(parents=True, exist_ok=True)
        shutil.move(str(final_mp4), str(dest_abs))
        rel_key = dest_rel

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
            "media_key": rel_key,
            "content_type": "video/mp4",
            "created_at": now,
            "expires_at": expires_at,
        }
        ins = video_history_col.insert_one(vid_doc)
        video_id_str = str(ins.inserted_id)
        stream_url = f"/media/{rel_key}"

        update_job({
            "status": "completed",
            "qa_report": qa,
            "video_id": video_id_str,
            "result_url": stream_url,
            "expires_at": expires_at.isoformat(),
            "stage_text": "အောင်မြင်စွာ ပြီးဆုံးပါပြီ (48h Storage Ready)",
        })

        deps["create_notification"](
            email,
            "🎬 MINGALA ဗီဒီယို ပြီးဆုံးပါပြီ!",
            f"သင်တင်ထားသော ဗီဒီယို ({settings.get('filename', job_id)}) ပြီးဆုံးသွားပါပြီ။ ၄၈ နာရီအတွင်း App ထဲမှ Preview ကြည့်ရှုပြီး Download ရယူထားပါ။",
        )

    except Exception as exc:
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
                ok_w, _ = workers_init_task.result()
                online_workers = ok_w
            except Exception:
                pass

        if online_workers:
            try:
                async with httpx.AsyncClient(timeout=10.0, verify=False) as c_clean:
                    await asyncio.gather(
                        *(
                            c_clean.delete(f"{u}/cleanup-job/{job_id}", headers={"x-worker-secret": worker_secret})
                            for u in online_workers
                        ),
                        return_exceptions=True,
                    )
            except Exception:
                pass
        try:
            shutil.rmtree(work_dir, ignore_errors=True)
        except Exception:
            pass
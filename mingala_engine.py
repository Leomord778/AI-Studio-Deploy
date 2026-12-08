import asyncio
import json
import os
import re
import shutil
import time
from pathlib import Path
from typing import Dict, Any, List, Optional
import edge_tts
import httpx

APP_DIR = Path(__file__).resolve().parent

# 20-Slot Sliding Window Limits
MAX_TOTAL_SLOTS = 20          # တစ်ခါလုပ်ရင် အပိုင်း 20 တစ်ပြိုင်နက် Pipeline ထဲ run မည်
MAX_GROQ_CONCURRENT = 10      # Groq API Rate Limit ကာကွယ်ရန်
MAX_WAV_EXTRACT_CONCURRENT = 2  # Altare ပေါ်တွင် အသံဖိုင်ခွဲထုတ်ခြင်းအတွက် Low-RAM ထိန်းရန်


async def run_cmd(cmd: List[str]) -> tuple[int, str, str]:
    proc = await asyncio.create_subprocess_exec(
        *cmd,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE
    )
    stdout, stderr = await proc.communicate()
    return proc.returncode, stdout.decode(errors="ignore"), stderr.decode(errors="ignore")


async def get_media_info(path: str) -> Dict[str, Any]:
    code, out, _ = await run_cmd([
        "ffprobe", "-v", "quiet", "-print_format", "json",
        "-show_format", "-show_streams", path
    ])
    if code != 0 or not out:
        return {}
    try:
        return json.loads(out)
    except Exception:
        return {}


async def detect_speech_and_silent_chunks(video_path: str, target_len: float = 10.0) -> List[Dict[str, Any]]:
    """Video ထဲမှ စကားပြော/မပြော အပိုင်းများကို -vn ဖြင့် အမြန်ဆုံး ခွဲထုတ်ခြင်း (1-2 နာရီ Video များအတွက်)"""
    info = await get_media_info(video_path)
    total_dur = float(info.get("format", {}).get("duration", 0))
    if total_dur <= 0:
        raise ValueError("Video duration ဖတ်မရပါ (ဖိုင်ပျက်နေနိုင်သည်)")

    _, _, err = await run_cmd([
        "ffmpeg", "-threads", "1", "-i", video_path,
        "-vn", "-af", "silencedetect=noise=-32dB:d=0.65",
        "-f", "null", "-"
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
    """#RRGGBB ကို ASS Subtitle format (&H00BBGGRR) သို့ ပြောင်းခြင်း"""
    c = (hex_color or "#eab308").lstrip("#")
    if len(c) != 6:
        return "&H0008B3EA"
    r, g, b = c[0:2], c[2:4], c[4:6]
    return f"&H00{b}{g}{r}".upper()


def wrap_burmese_ass_text(text: str, max_chars: int = 34) -> str:
    """မြန်မာစာတန်း ရှည်လွန်းပါက Screen ဘေးမပြတ်အောင် စာကြောင်းခွဲပေးခြင်း"""
    clean = re.sub(r"\s+", " ", text.strip())
    if len(clean) <= max_chars:
        return clean
    if " " in clean:
        words = clean.split(" ")
        lines, cur = [], ""
        for w in words:
            if cur and len(cur) + 1 + len(w) > max_chars:
                lines.append(cur)
                cur = w
            else:
                cur = f"{cur} {w}".strip()
        if cur:
            lines.append(cur)
        return "\\N".join(lines)
    return "\\N".join([clean[i:i + max_chars] for i in range(0, len(clean), max_chars)])


def write_chunk_ass_subtitle(ass_path: Path, text: str, duration: float, tw: int, th: int, settings: Dict[str, Any]):
    """Noto Sans Myanmar Font ဖြင့် လေးထောင့်တုံးမပေါ်ဘဲ အသံထွက်နှင့်ကွက်တိကိုက်သော .ass ဖိုင်ထုတ်ခြင်း"""
    primary_col = hex_to_ass_color(settings.get("caption_color", "#eab308"))
    stroke = settings.get("stroke_color", "#000000")
    outline_col = "&H00000000" if stroke == "none" else hex_to_ass_color(stroke)
    outline_size = 0 if stroke == "none" else 2.5

    base_font = max(24, int(th * 0.036 * float(settings.get("sub_size", 1.0))))
    auto_blur = bool(settings.get("auto_blur_caption", False))
    box = settings.get("manual_blur_box") or {}

    if auto_blur and "yMin" in box and "yMax" in box:
        center_pct = ((float(box["yMin"]) + float(box["yMax"])) / 2.0) * 100.0
    else:
        center_pct = float(settings.get("sub_position", 88.0))

    margin_v = max(20, int(th * (100.0 - center_pct) / 100.0))
    max_chars = 30 if tw <= 720 else 48

    def fmt_ass_t(sec: float) -> str:
        h = int(sec // 3600)
        m = int((sec % 3600) // 60)
        s = sec % 60
        return f"{h}:{m:02d}:{s:05.2f}"

    clean_text = text.strip()
    events = []
    if len(clean_text) > max_chars * 2:
        mid = len(clean_text) // 2
        split_at = clean_text.find(" ", mid)
        if split_at == -1:
            split_at = mid
        p1 = wrap_burmese_ass_text(clean_text[:split_at], max_chars)
        p2 = wrap_burmese_ass_text(clean_text[split_at:], max_chars)
        half = round(duration * (split_at / max(1, len(clean_text))), 2)
        events.append(f"Dialogue: 0,{fmt_ass_t(0.0)},{fmt_ass_t(half)},Default,,0,0,0,,{p1}")
        events.append(f"Dialogue: 0,{fmt_ass_t(half)},{fmt_ass_t(duration)},Default,,0,0,0,,{p2}")
    else:
        wrapped = wrap_burmese_ass_text(clean_text, max_chars)
        events.append(f"Dialogue: 0,{fmt_ass_t(0.0)},{fmt_ass_t(duration)},Default,,0,0,0,,{wrapped}")

    ass_content = f"""[Script Info]
ScriptType: v4.00+
PlayResX: {tw}
PlayResY: {th}
ScaledBorderAndShadow: yes

[V4+ Styles]
Format: Name, Fontname, Fontsize, PrimaryColour, SecondaryColour, OutlineColour, BackColour, Bold, Italic, Underline, StrikeOut, ScaleX, ScaleY, Spacing, Angle, BorderStyle, Outline, Shadow, Alignment, MarginL, MarginR, MarginV, Encoding
Style: Default,Noto Sans Myanmar,{base_font},{primary_col},&H000000FF,{outline_col},&H80000000,-1,0,0,0,100,100,0,0,1,{outline_size},1,2,36,36,{margin_v},1

[Events]
Format: Layer, Start, End, Style, Name, MarginL, MarginR, MarginV, Effect, Text
""" + "\n".join(events) + "\n"

    ass_path.write_text(ass_content, encoding="utf-8")


async def run_automated_qa(video_path: str, settings: Dict[str, Any]) -> Dict[str, Any]:
    """Final Video တွင် အသံပျောက်ခြင်း၊ A/V လွဲခြင်း၊ Video ရပ်နေခြင်း စစ်ဆေးခြင်း (Low-RAM)"""
    errors = []
    info = await get_media_info(video_path)
    streams = info.get("streams", [])
    v_streams = [s for s in streams if s.get("codec_type") == "video"]
    a_streams = [s for s in streams if s.get("codec_type") == "audio"]

    if not v_streams:
        errors.append("Video stream လုံးဝမပါဝင်ပါ")
    if not a_streams:
        errors.append("Audio stream လုံးဝမပါဝင်ပါ (အသံပျောက်နေသည်)")

    v_dur = 0.0
    if v_streams and a_streams:
        v_dur = float(v_streams[0].get("duration", info.get("format", {}).get("duration", 0)))
        a_dur = float(a_streams[0].get("duration", info.get("format", {}).get("duration", 0)))
        if abs(v_dur - a_dur) > 2.0:
            errors.append(f"Video ({v_dur:.1f}s) နှင့် Audio ({a_dur:.1f}s) အရှည်ကွာဟနေသည်")

    if a_streams:
        _, _, vol_err = await run_cmd([
            "ffmpeg", "-threads", "1", "-i", video_path,
            "-vn", "-af", "volumedetect", "-f", "null", "-"
        ])
        m_max = re.search(r"max_volume:\s*(-?\d+(\.\d+)?)\s*dB", vol_err)
        if m_max and float(m_max.group(1)) < -58.0:
            errors.append(f"အသံလုံးဝပျောက်နေ/တိုးလွန်းနေသည် (max_volume: {m_max.group(1)} dB)")

    # 10 မိနစ်အောက် Video များကိုသာ Altare CPU တွင် full freezedetect စစ်မည် (1-2 နာရီ Video မကြာစေရန်)
    if v_streams and v_dur <= 600:
        freeze_interval = float(settings.get("freeze_interval", 0))
        zoom_dur = float(settings.get("zoom_duration", 2.0))
        max_freeze = (zoom_dur + 4.0) if freeze_interval > 0 else 6.0
        _, _, frz_err = await run_cmd([
            "ffmpeg", "-threads", "1", "-i", video_path,
            "-an", "-vf", f"freezedetect=n=0.002:d={max_freeze}",
            "-f", "null", "-"
        ])
        if "freeze_start:" in frz_err:
            errors.append(f"Video လုံးဝရပ်တန့်နေသော Error တွေ့ရှိသည် (> {max_freeze:.1f}s)")

    return {"passed": len(errors) == 0, "errors": errors}


async def groq_stt_chunk(wav_path: str, groq_keys: List[str]) -> str:
    """Groq Whisper ဖြင့် 10s Chunk အသံဖိုင်အား စာသားဖတ်ခြင်း (Key Rotation ပါဝင်သည်)"""
    if not groq_keys:
        raise RuntimeError("Server တွင် Groq API Key မရှိပါ")
    with open(wav_path, "rb") as f:
        wav_bytes = f.read()

    last_err = ""
    async with httpx.AsyncClient(timeout=60.0) as client:
        for key in groq_keys:
            try:
                res = await client.post(
                    "https://api.groq.com/openai/v1/audio/transcriptions",
                    headers={"Authorization": f"Bearer {key.strip()}"},
                    files={"file": ("chunk.wav", wav_bytes, "audio/wav")},
                    data={"model": "whisper-large-v3-turbo", "response_format": "json"}
                )
                if res.status_code == 200:
                    return (res.json().get("text") or "").strip()
                last_err = f"HTTP {res.status_code}: {res.text[:150]}"
            except Exception as e:
                last_err = str(e)
                continue
    raise RuntimeError(f"Groq STT Error: {last_err}")


async def init_online_instabox_workers(
    job_id: str,
    worker_urls: List[str],
    secret: str,
    base_url: str
) -> tuple[List[str], List[str]]:
    """Online Instabox Workers များကို စစ်ဆေးပြီး Source Video နှင့် Font ကြိုတင်ဆွဲခိုင်းခြင်း"""
    if not worker_urls:
        return [], ["ffmpeg_worker_urls ဗလာဖြစ်နေသည်"]
    if not base_url:
        return [], ["public_base_url မပါရှိပါ"]

    source_url = f"{base_url}/api/mingala/internal/source/{job_id}?secret={secret}"
    font_url = f"{base_url}/api/mingala/internal/font?secret={secret}"
    headers = {"x-worker-secret": secret}

    async def prepare_one(u: str) -> tuple[Optional[str], Optional[str]]:
        try:
            async with httpx.AsyncClient(timeout=240.0, verify=False) as client:
                h = await client.get(f"{u}/health", timeout=8.0)
                if h.status_code != 200:
                    return None, f"{u} /health HTTP {h.status_code}"
                r = await client.post(
                    f"{u}/init-job",
                    headers=headers,
                    json={"job_id": job_id, "source_url": source_url, "font_url": font_url}
                )
                if r.status_code == 200:
                    return u, None
                return None, f"{u} /init-job HTTP {r.status_code}: {r.text[:120]}"
        except Exception as e:
            return None, f"{u} err: {e}"

    res = await asyncio.gather(*(prepare_one(u) for u in worker_urls))
    ok = [u for u, err in res if u]
    errs = [err for u, err in res if err]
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
    out_mp4: Path
):
    """Chunk တစ်ပိုင်းကို Instabox Worker Pool ဆီ ပို့၍ Render ပြီး .mp4 ပြန်ယူခြင်း (Auto-Failover ပါဝင်သည်)"""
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
        "settings_json": json.dumps(settings, ensure_ascii=False)
    }

    last_err = ""
    for attempt in range(len(workers) * 2):
        target_worker = workers[(idx + attempt) % len(workers)]
        files = {}
        try:
            if audio_mode == "tts" and tts_path and tts_path.exists():
                files["tts_audio"] = ("tts.mp3", tts_path.read_bytes(), "audio/mpeg")
            if ass_path and ass_path.exists():
                files["ass_file"] = ("sub.ass", ass_path.read_bytes(), "text/plain")

            async with httpx.AsyncClient(timeout=300.0, verify=False) as client:
                resp = await client.post(
                    f"{target_worker}/render-chunk",
                    headers=headers,
                    data=data,
                    files=files if files else None
                )
                if resp.status_code == 200 and len(resp.content) > 1000:
                    out_mp4.write_bytes(resp.content)
                    return
                last_err = f"{target_worker} HTTP {resp.status_code}: {resp.text[:200]}"
        except Exception as e:
            last_err = f"{target_worker} err: {e}"
            await asyncio.sleep(1.5)
    raise RuntimeError(f"Chunk #{idx} Instabox render failed: {last_err}")


async def process_mingala_server_job(
    job_id: str,
    email: str,
    input_path: Path,
    work_dir: Path,
    settings: Dict[str, Any],
    deps: Dict[str, Any]
):
    video_jobs_col = deps["video_jobs_col"]
    video_history_col = deps["video_history_col"]
    users_col = deps["users_col"]
    ADMIN_EMAIL = deps["ADMIN_EMAIL"]

    online_workers: List[str] = []
    worker_secret = deps["get_worker_secret"]() if "get_worker_secret" in deps else ""

    def update_job(fields: Dict[str, Any]):
        video_jobs_col.update_one({"job_id": job_id}, {"$set": fields})

    try:
        update_job({"status": "segmenting", "stage_text": "စကားပြော/မပြော အပိုင်းများ ခွဲထုတ်နေသည်..."})
        src_info = await get_media_info(str(input_path))
        has_orig_audio = any(s.get("codec_type") == "audio" for s in src_info.get("streams", []))

        chunks = await detect_speech_and_silent_chunks(str(input_path), target_len=10.0)
        total_chunks = len(chunks)

        # Online Instabox Workers များအားလုံးသို့ Source Video ကြိုတင်ချိတ်ဆက်ခြင်း
        update_job({"status": "processing", "total_chunks": total_chunks, "completed_chunks": 0, "active_slots": 0, "stage_text": "Instabox Workers များနှင့် ချိတ်ဆက်နေသည်..."})
        worker_urls = deps["get_worker_urls"]() if "get_worker_urls" in deps else []
        public_base = deps.get("public_base_url", "")

        online_workers, init_errs = await init_online_instabox_workers(job_id, worker_urls, worker_secret, public_base)
        if not online_workers:
            raise RuntimeError(f"Instabox Workers ချိတ်မရပါ: {' | '.join(init_errs)}")

        update_job({
            "stage_text": f"Instabox Workers ({len(online_workers)}) လုံးဖြင့် အပိုင်း ({total_chunks}) ပိုင်း စတင်နေသည်..."
        })

        slot_sem = asyncio.Semaphore(MAX_TOTAL_SLOTS)
        groq_sem = asyncio.Semaphore(MAX_GROQ_CONCURRENT)
        wav_sem = asyncio.Semaphore(MAX_WAV_EXTRACT_CONCURRENT)
        render_sem = asyncio.Semaphore(max(2, len(online_workers) * 4))

        chunks_dir = work_dir / "chunks"
        chunks_dir.mkdir(parents=True, exist_ok=True)
        groq_keys = deps["get_groq_keys"]()
        completed_count = 0
        active_count = 0
        progress_lock = asyncio.Lock()

        ratio_map = {"9:16": (720, 1280), "16:9": (1280, 720), "1:1": (720, 720), "4:5": (720, 900)}
        tw, th = ratio_map.get(settings.get("aspect_ratio", "9:16"), (720, 1280))

        async def handle_one_chunk(chunk: Dict[str, Any]) -> Dict[str, Any]:
            nonlocal completed_count, active_count
            idx = chunk["index"]
            dur = max(0.35, round(chunk["end"] - chunk["start"], 3))
            out_mp4 = chunks_dir / f"chunk_{idx:04d}.mp4"

            async with slot_sem:
                async with progress_lock:
                    active_count += 1
                    update_job({"active_slots": active_count})
                try:
                    is_speech = chunk["type"] == "speech" and settings.get("tool", "recap") == "recap"
                    tts_path = chunks_dir / f"tts_{idx:04d}.mp3"
                    ass_path = chunks_dir / f"sub_{idx:04d}.ass"
                    has_tts = False
                    translated_text = ""

                    if is_speech and has_orig_audio:
                        wav_path = chunks_dir / f"raw_{idx:04d}.wav"
                        async with wav_sem:
                            await run_cmd([
                                "ffmpeg", "-y", "-threads", "1",
                                "-ss", str(chunk["start"]), "-t", str(dur),
                                "-i", str(input_path), "-vn", "-ac", "1", "-ar", "16000", str(wav_path)
                            ])

                        try:
                            async with groq_sem:
                                src_text = await groq_stt_chunk(str(wav_path), groq_keys)
                        finally:
                            wav_path.unlink(missing_ok=True)

                        if src_text:
                            target_lang = settings.get("target_lang", "မြန်မာ (Myanmar)")
                            mode = settings.get("recap_mode", "original")
                            sys_p = (
                                f"Rewrite this scene narration in captivating 3rd-person storytelling {target_lang}. Return ONLY the spoken sentence."
                                if mode == "own"
                                else f"Translate this dialogue naturally into spoken {target_lang} for video dubbing. Return ONLY the translated text."
                            )
                            async with groq_sem:
                                translated_text = (await deps["call_universal_ai"](
                                    [{"role": "system", "content": sys_p}, {"role": "user", "content": src_text}],
                                    temperature=0.4
                                )).strip()

                            if translated_text:
                                voice = settings.get("recap_voice", "my-MM-ThihaNeural")
                                speed = float(settings.get("voice_speed", 1.0))
                                rate_pct = int(round((speed * 1.15 - 1.0) * 100))
                                rate_str = f"{'+' if rate_pct >= 0 else ''}{rate_pct}%"
                                comm = edge_tts.Communicate(translated_text, voice, rate=rate_str)
                                await comm.save(str(tts_path))
                                has_tts = tts_path.exists() and tts_path.stat().st_size > 100

                    if has_tts:
                        tts_info = await get_media_info(str(tts_path))
                        tts_dur = float(tts_info.get("format", {}).get("duration", dur))
                        target_dur = round(max(dur, tts_dur), 3)
                        audio_mode = "tts"
                    else:
                        target_dur = dur
                        mute_silent = (not bool(settings.get("preserve_original_audio", False))) or (not has_orig_audio)
                        audio_mode = "mute" if mute_silent else "orig"

                    active_ass: Optional[Path] = None
                    if settings.get("auto_caption") and translated_text:
                        write_chunk_ass_subtitle(ass_path, translated_text, target_dur, tw, th, settings)
                        active_ass = ass_path

                    # 🚀 Instabox Worker Pool ပေါ်တွင် Parallel Render ခြင်း (Altare CPU/RAM လုံးဝမသုံး)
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
                            settings=settings,
                            tts_path=tts_path if audio_mode == "tts" else None,
                            ass_path=active_ass,
                            out_mp4=out_mp4
                        )

                    tts_path.unlink(missing_ok=True)
                    ass_path.unlink(missing_ok=True)

                    async with progress_lock:
                        completed_count += 1
                        update_job({
                            "completed_chunks": completed_count,
                            "stage_text": f"Instabox ({len(online_workers)}): {completed_count}/{total_chunks} chunks..."
                        })
                    return {"index": idx, "path": str(out_mp4), "text": translated_text}
                finally:
                    async with progress_lock:
                        active_count -= 1
                        update_job({"active_slots": active_count})

        tasks = [asyncio.create_task(handle_one_chunk(c)) for c in chunks]
        try:
            results = await asyncio.gather(*tasks)
        except Exception:
            for t in tasks:
                if not t.done():
                    t.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)
            update_job({"active_slots": 0})
            raise

        results.sort(key=lambda x: x["index"])

        update_job({"status": "merging", "stage_text": "အပိုင်းအားလုံးကို -c copy ဖြင့် ပြန်ပေါင်းနေသည်..."})
        concat_txt = work_dir / "concat.txt"
        with open(concat_txt, "w", encoding="utf-8") as f:
            for item in results:
                safe_p = item["path"].replace("\\", "/")
                f.write(f"file '{safe_p}'\n")

        final_mp4 = work_dir / f"MINGALA_{job_id}.mp4"
        code, _, err = await run_cmd([
            "ffmpeg", "-y", "-f", "concat", "-safe", "0",
            "-i", str(concat_txt), "-c", "copy", "-movflags", "+faststart", str(final_mp4)
        ])
        if code != 0:
            raise RuntimeError(f"Final Concat Error: {err[-250:]}")

        update_job({"status": "qa_checking", "stage_text": "အသံနှင့် Video Error ရှိ/မရှိ စစ်ဆေးနေသည်..."})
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
            deps["create_notification"](email, "ဗီဒီယို Error တွေ့ရှိ၍ Credit ပြန်အမ်းပြီးပါပြီ", f"Job {job_id} တွင် Error ({err_summary}) တွေ့ရှိသဖြင့် Admin ထံ အကြောင်းကြားပြီး Credit ပြန်အမ်းပေးလိုက်ပါသည်။")
            return

        update_job({"status": "uploading", "stage_text": "48h Direct Storage သို့ သိမ်းဆည်းနေသည်..."})

        dest_rel = f"rendered_videos/MINGALA_{job_id}.mp4"
        dest_abs = (deps["MEDIA_ROOT"] / dest_rel).resolve()
        dest_abs.parent.mkdir(parents=True, exist_ok=True)
        shutil.move(str(final_mp4), str(dest_abs))
        rel_key = dest_rel

        # ၄၈ နာရီကျော်သွားသော ဗီဒီယိုအဟောင်းများကို အလိုအလျောက် ဖျက်ပေးခြင်း (Disk မပြည့်စေရန်)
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
            "tool": settings.get("tool", "recap"),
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
            "expires_at": expires_at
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
            "stage_text": "အောင်မြင်စွာ ပြီးဆုံးပါပြီ (48h Storage Ready)"
        })

        deps["create_notification"](
            email,
            "🎬 MINGALA ဗီဒီယို ပြီးဆုံးပါပြီ!",
            f"သင်တင်ထားသော ဗီဒီယို ({settings.get('filename', job_id)}) ပြီးဆုံးသွားပါပြီ။ ၄၈ နာရီအတွင်း App ထဲမှ Download ရယူထားပါ။"
        )

    except Exception as exc:
        update_job({"status": "failed", "error": str(exc), "stage_text": f"Error: {exc}"})
        cost = int(settings.get("_deducted_cost", 0))
        if cost > 0 and email != ADMIN_EMAIL:
            users_col.update_one({"email": email}, {"$inc": {"credits": cost}})
        await deps["send_telegram_notification"](
            f"🔥 <b>[MINGALA PIPELINE CRASH]</b>\nJob: <code>{job_id}</code>\nUser: <code>{email}</code>\nError: {exc}"
        )
    finally:
        if online_workers:
            try:
                async with httpx.AsyncClient(timeout=10.0, verify=False) as c_clean:
                    await asyncio.gather(*(
                        c_clean.delete(f"{u}/cleanup-job/{job_id}", headers={"x-worker-secret": worker_secret})
                        for u in online_workers
                    ), return_exceptions=True)
            except Exception:
                pass
        try:
            shutil.rmtree(work_dir, ignore_errors=True)
        except Exception:
            pass
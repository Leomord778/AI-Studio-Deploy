import asyncio
import json
import os
import re
import tempfile
from pathlib import Path
from typing import Dict, Any, List, Callable, Optional
import edge_tts
import httpx

# 20-Slot Sliding Window Limits
MAX_TOTAL_SLOTS = 20       # တစ်ခါလုပ်ရင် အပိုင်း 20 တစ်ပြိုင်နက် run မည် (၁ ပိုင်းပြီးတာနဲ့ နောက် ၁ ပိုင်း တန်းဝင်မည်)
MAX_GROQ_CONCURRENT = 10   # Groq API Rate Limit ကာကွယ်ရန်
MAX_FFMPEG_CONCURRENT = 6  # Server CPU/RAM မပြည့်အောင် ထိန်းရန်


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
    """
    Video ထဲမှ စကားပြောပါသောအပိုင်း (speech) နှင့် စကားမပြောသောအပိုင်း (silent) များကို
    FFmpeg silencedetect ဖြင့် ခွဲထုတ်ပြီး 10 စက္ကန့်ဝန်းကျင် Chunks များအဖြစ် စီစဉ်ခြင်း
    """
    info = await get_media_info(video_path)
    total_dur = float(info.get("format", {}).get("duration", 0))
    if total_dur <= 0:
        raise ValueError("Video duration ဖတ်မရပါ (ဖိုင်ပျက်နေနိုင်သည်)")

    _, _, err = await run_cmd([
        "ffmpeg", "-i", video_path,
        "-af", "silencedetect=noise=-32dB:d=0.65",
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

    # Speech နှင့် Silent အပိုင်းများ အစဉ်လိုက် ခွဲထုတ်ခြင်း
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

    # Speech အပိုင်းရှည်များကို 10 စက္ကန့်ဝန်းကျင်စီ ခွဲခြင်း (တိုလွန်းတဲ့ speech များကို စုစည်းခြင်း)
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


def calc_local_freeze_points(chunk_start: float, chunk_end: float, interval: float) -> List[float]:
    """Global Timeline Interval အရ ဤ Chunk ၏ ဘယ်နှစက္ကန့်မြောက်မှာ Freeze လုပ်ရမလဲ တွက်ခြင်း"""
    if interval <= 0:
        return []
    points = []
    first_mark = ((int(chunk_start // interval)) + 1) * interval
    t = first_mark
    while t < chunk_end - 0.25:
        points.append(round(t - chunk_start, 3))
        t += interval
    return points


def hex_to_ass_color(hex_color: str) -> str:
    """#RRGGBB ကို ASS Subtitle format (&H00BBGGRR) သို့ ပြောင်းခြင်း"""
    c = (hex_color or "#eab308").lstrip("#")
    if len(c) != 6:
        return "&H0008B3EA"
    r, g, b = c[0:2], c[2:4], c[4:6]
    return f"&H00{b}{g}{r}".upper()


def write_chunk_ass_subtitle(ass_path: Path, text: str, duration: float, settings: Dict[str, Any]):
    """အသံထွက်အရှည် (duration) နှင့် ကွက်တိကိုက်ညီသော Myanmar Unicode .ass စာတန်းထိုးဖိုင် ဖန်တီးခြင်း"""
    primary_col = hex_to_ass_color(settings.get("caption_color", "#eab308"))
    stroke = settings.get("stroke_color", "#000000")
    outline_col = "&H00000000" if stroke == "none" else hex_to_ass_color(stroke)
    outline_size = 0 if stroke == "none" else 2.5
    font_size = int(42 * float(settings.get("sub_size", 1.0)))
    sub_pos = float(settings.get("sub_position", 88.0))
    margin_v = max(20, int((100.0 - sub_pos) * 10))

    def fmt_ass_t(sec: float) -> str:
        h = int(sec // 3600)
        m = int((sec % 3600) // 60)
        s = sec % 60
        return f"{h}:{m:02d}:{s:05.2f}"

    # စာရှည်ပါက စကားစုအလိုက် အချိန်ခွဲပြီး ပြသမည်
    words = text.strip().split()
    lines = []
    if len(words) > 10:
        mid = len(words) // 2
        p1 = " ".join(words[:mid])
        p2 = " ".join(words[mid:])
        half = round(duration * (len(p1) / max(1, len(text))), 2)
        lines.append(f"Dialogue: 0,{fmt_ass_t(0.0)},{fmt_ass_t(half)},Default,,0,0,0,,{p1}")
        lines.append(f"Dialogue: 0,{fmt_ass_t(half)},{fmt_ass_t(duration)},Default,,0,0,0,,{p2}")
    else:
        lines.append(f"Dialogue: 0,{fmt_ass_t(0.0)},{fmt_ass_t(duration)},Default,,0,0,0,,{text.strip()}")

    ass_content = f"""[Script Info]
ScriptType: v4.00+
PlayResX: 720
PlayResY: 1280

[V4+ Styles]
Format: Name, Fontname, Fontsize, PrimaryColour, SecondaryColour, OutlineColour, BackColour, Bold, Italic, Underline, StrikeOut, ScaleX, ScaleY, Spacing, Angle, BorderStyle, Outline, Shadow, Alignment, MarginL, MarginR, MarginV, Encoding
Style: Default,Pyidaungsu,{font_size},{primary_col},&H000000FF,{outline_col},&H80000000,-1,0,0,0,100,100,0,0,1,{outline_size},1,2,30,30,{margin_v},1

[Events]
Format: Layer, Start, End, Style, Name, MarginL, MarginR, MarginV, Effect, Text
""" + "\n".join(lines) + "\n"

    ass_path.write_text(ass_content, encoding="utf-8")


async def run_automated_qa(video_path: str, settings: Dict[str, Any]) -> Dict[str, Any]:
    """Final Video တွင် အသံပျောက်ခြင်း၊ Video ရပ်နေခြင်း၊ A/V လွဲခြင်း စစ်ဆေးခြင်း"""
    errors = []
    info = await get_media_info(video_path)
    streams = info.get("streams", [])
    v_streams = [s for s in streams if s.get("codec_type") == "video"]
    a_streams = [s for s in streams if s.get("codec_type") == "audio"]

    if not v_streams:
        errors.append("Video stream လုံးဝမပါဝင်ပါ")
    if not a_streams:
        errors.append("Audio stream လုံးဝမပါဝင်ပါ (အသံပျောက်နေသည်)")

    if v_streams and a_streams:
        v_dur = float(v_streams[0].get("duration", info.get("format", {}).get("duration", 0)))
        a_dur = float(a_streams[0].get("duration", info.get("format", {}).get("duration", 0)))
        if abs(v_dur - a_dur) > 1.8:
            errors.append(f"Video ({v_dur:.1f}s) နှင့် Audio ({a_dur:.1f}s) အရှည်ကွာဟနေသည်")

    if a_streams:
        _, _, vol_err = await run_cmd([
            "ffmpeg", "-i", video_path, "-af", "volumedetect", "-f", "null", "-"
        ])
        m_max = re.search(r"max_volume:\s*(-?\d+(\.\d+)?)\s*dB", vol_err)
        if m_max and float(m_max.group(1)) < -58.0:
            errors.append(f"အသံလုံးဝပျောက်နေ/တိုးလွန်းနေသည် (max_volume: {m_max.group(1)} dB)")

    freeze_interval = float(settings.get("freeze_interval", 0))
    zoom_dur = float(settings.get("zoom_duration", 2.0))
    max_freeze = (zoom_dur + 4.0) if freeze_interval > 0 else 6.0
    _, _, frz_err = await run_cmd([
        "ffmpeg", "-i", video_path,
        "-vf", f"freezedetect=n=0.002:d={max_freeze}",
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


async def process_mingala_server_job(
    job_id: str,
    email: str,
    input_path: Path,
    work_dir: Path,
    settings: Dict[str, Any],
    deps: Dict[str, Any]
):
    """
    20-Slot Sliding Window Server Pipeline:
    1. Speech/Silent ခွဲခြင်း (10s Chunks)
    2. 20-Slot Parallel: Groq STT -> Translate -> Edge TTS -> Freeze & Frame -> Subtitle Burn-in
    3. Fast Concat (-c copy)
    4. Automated QA Check + Admin Telegram Alert
    5. Pixeldrain Upload (48h Temp Storage) + User Notification
    """
    video_jobs_col = deps["video_jobs_col"]
    video_history_col = deps["video_history_col"]
    users_col = deps["users_col"]
    ADMIN_EMAIL = deps["ADMIN_EMAIL"]

    def update_job(fields: Dict[str, Any]):
        video_jobs_col.update_one({"job_id": job_id}, {"$set": fields})

    try:
        update_job({"status": "segmenting", "stage_text": "စကားပြော/မပြော အပိုင်းများ ခွဲထုတ်နေသည်..."})
        chunks = await detect_speech_and_silent_chunks(str(input_path), target_len=10.0)
        total_chunks = len(chunks)
        update_job({
            "status": "processing",
            "total_chunks": total_chunks,
            "completed_chunks": 0,
            "active_slots": 0,
            "stage_text": f"အပိုင်း ({total_chunks}) ပိုင်းအား 20-Slot Engine ဖြင့် စတင်နေသည်..."
        })

        slot_sem = asyncio.Semaphore(MAX_TOTAL_SLOTS)
        groq_sem = asyncio.Semaphore(MAX_GROQ_CONCURRENT)
        ffmpeg_sem = asyncio.Semaphore(MAX_FFMPEG_CONCURRENT)

        chunks_dir = work_dir / "chunks"
        chunks_dir.mkdir(parents=True, exist_ok=True)
        groq_keys = deps["get_groq_keys"]()
        completed_count = 0
        active_count = 0
        progress_lock = asyncio.Lock()

        # Aspect Ratio Mapping
        ratio_map = {"9:16": (720, 1280), "16:9": (1280, 720), "1:1": (720, 720), "4:5": (720, 900)}
        tw, th = ratio_map.get(settings.get("aspect_ratio", "9:16"), (720, 1280))

        async def handle_one_chunk(chunk: Dict[str, Any]) -> Dict[str, Any]:
            nonlocal completed_count, active_count
            idx = chunk["index"]
            dur = max(0.35, round(chunk["end"] - chunk["start"], 3))
            out_mp4 = chunks_dir / f"chunk_{idx:04d}.mp4"

            async with slot_sem:  # 20-Slot ထဲဝင်မည် (၁ ပိုင်းပြီးတာနဲ့ နောက် ၁ ပိုင်း တန်းအစားထိုးဝင်မည်)
                async with progress_lock:
                    active_count += 1
                    update_job({"active_slots": active_count})
                try:
                    # Visual Base Filters (Canvas, Mirror, Frame On/Off, Blur)
                    v_filters = [
                        f"scale={tw}:{th}:force_original_aspect_ratio=decrease",
                        f"pad={tw}:{th}:(ow-iw)/2:(oh-ih)/2:color=#080F25"
                    ]
                    if settings.get("mirror_video"):
                        v_filters.append("hflip")
                    if settings.get("frame_enabled"):
                        v_filters.append("drawbox=x=10:y=10:w=iw-20:h=ih-20:color=#D9AD55@0.85:t=4")
                    if settings.get("auto_blur_caption"):
                        blur_px = max(2, min(20, int(settings.get("blur_intensity", 10))))
                        v_filters.append(f"boxblur={blur_px}:1")

                    # Freeze & Frame Global-to-Local တွက်ချက်မှု
                    freeze_interval = float(settings.get("freeze_interval", 0))
                    zoom_dur = float(settings.get("zoom_duration", 2.0))
                    local_freezes = calc_local_freeze_points(chunk["start"], chunk["end"], freeze_interval)

                    # Speech Chunk Processing
                    is_speech = chunk["type"] == "speech" and settings.get("tool", "recap") == "recap"
                    tts_path = chunks_dir / f"tts_{idx:04d}.mp3"
                    ass_path = chunks_dir / f"sub_{idx:04d}.ass"
                    has_tts = False
                    translated_text = ""

                    if is_speech:
                        wav_path = chunks_dir / f"raw_{idx:04d}.wav"
                        async with ffmpeg_sem:
                            await run_cmd([
                                "ffmpeg", "-y", "-ss", str(chunk["start"]), "-t", str(dur),
                                "-i", str(input_path), "-vn", "-ac", "1", "-ar", "16000", str(wav_path)
                            ])

                        # 1. Groq Whisper STT
                        async with groq_sem:
                            src_text = await groq_stt_chunk(str(wav_path), groq_keys)

                        if src_text:
                            # 2. Translation (Existing Universal AI / Groq)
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

                            # 3. TTS Generation (Edge TTS)
                            if translated_text:
                                voice = settings.get("recap_voice", "my-MM-ThihaNeural")
                                speed = float(settings.get("voice_speed", 1.0))
                                rate_pct = int(round((speed * 1.15 - 1.0) * 100))
                                rate_str = f"{'+' if rate_pct >= 0 else ''}{rate_pct}%"
                                comm = edge_tts.Communicate(translated_text, voice, rate=rate_str)
                                await comm.save(str(tts_path))
                                has_tts = tts_path.exists() and tts_path.stat().st_size > 100

                    # 4. A/V Sync + Freeze Frame + Subtitle Burn-in
                    if has_tts:
                        tts_info = await get_media_info(str(tts_path))
                        tts_dur = float(tts_info.get("format", {}).get("duration", dur))

                        # Freeze Frame ပါပါက video အရှည်ပေါ် ထည့်တွက်မည်
                        freeze_added = zoom_dur if local_freezes else 0.0
                        if local_freezes:
                            v_filters.append(f"tpad=stop_mode=clone:stop_duration={zoom_dur}")

                        # ရုပ်နဲ့အသံ ကွက်တိညီအောင် Video PTS ညှိခြင်း
                        effective_v_dur = dur + freeze_added
                        if tts_dur > effective_v_dur + 0.15:
                            pts_factor = min(2.2, tts_dur / max(0.3, effective_v_dur))
                            v_filters.append(f"setpts={pts_factor:.4f}*PTS")

                        # Subtitle Burn-in (အသံထွက် duration နဲ့ ကွက်တိ)
                        if settings.get("auto_caption") and translated_text:
                            write_chunk_ass_subtitle(ass_path, translated_text, max(tts_dur, effective_v_dur), settings)
                            safe_ass = str(ass_path).replace("\\", "/").replace(":", "\\:")
                            v_filters.append(f"ass='{safe_ass}'")

                        v_filters.extend(["fps=30", "format=yuv420p"])
                        cmd = [
                            "ffmpeg", "-y", "-threads", "2",
                            "-ss", str(chunk["start"]), "-t", str(dur), "-i", str(input_path),
                            "-i", str(tts_path),
                            "-map", "0:v:0", "-map", "1:a:0",
                            "-vf", ",".join(v_filters),
                            "-af", f"apad=whole_dur={max(tts_dur, effective_v_dur):.3f}",
                            "-c:v", "libx264", "-preset", "veryfast", "-crf", "23",
                            "-c:a", "aac", "-ar", "44100", "-ac", "2", "-b:a", "128k",
                            "-shortest", str(out_mp4)
                        ]
                    else:
                        # စကားပြောမပါတဲ့ Silent Chunk (Recap Mode ဖြစ်ရင် အသံဖျောက်ပြီး Video ပြန်ထည့်မည်)
                        if local_freezes:
                            v_filters.append(f"tpad=stop_mode=clone:stop_duration={zoom_dur}")
                        v_filters.extend(["fps=30", "format=yuv420p"])

                        mute_silent = not bool(settings.get("preserve_original_audio", False))
                        cmd = [
                            "ffmpeg", "-y", "-threads", "2",
                            "-ss", str(chunk["start"]), "-t", str(dur), "-i", str(input_path)
                        ]
                        if mute_silent:
                            cmd += [
                                "-f", "lavfi", "-t", str(dur + (zoom_dur if local_freezes else 0)),
                                "-i", "anullsrc=channel_layout=stereo:sample_rate=44100",
                                "-map", "0:v:0", "-map", "1:a:0"
                            ]
                        else:
                            cmd += ["-map", "0:v:0", "-map", "0:a:0?"]

                        cmd += [
                            "-vf", ",".join(v_filters),
                            "-c:v", "libx264", "-preset", "veryfast", "-crf", "23",
                            "-c:a", "aac", "-ar", "44100", "-ac", "2", "-b:a", "128k",
                            "-shortest", str(out_mp4)
                        ]

                    async with ffmpeg_sem:
                        code, _, err = await run_cmd(cmd)
                        if code != 0:
                            raise RuntimeError(f"Chunk #{idx} FFmpeg error: {err[-250:]}")

                    async with progress_lock:
                        completed_count += 1
                        update_job({
                            "completed_chunks": completed_count,
                            "stage_text": f"Processing {completed_count}/{total_chunks} chunks..."
                        })
                    return {"index": idx, "path": str(out_mp4), "text": translated_text}
                finally:
                    async with progress_lock:
                        active_count -= 1
                        update_job({"active_slots": active_count})

        # 20-Slot Parallel Execution
        results = await asyncio.gather(*(handle_one_chunk(c) for c in chunks))
        results.sort(key=lambda x: x["index"])

        # 5. Fast Concat (-c copy) ဖြင့် အစဉ်လိုက် ပြန်ပေါင်းခြင်း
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

        # 6. Automated Video QA Checker (Error ပါ/မပါ စစ်ဆေးခြင်း)
        update_job({"status": "qa_checking", "stage_text": "အသံနှင့် Video Error ရှိ/မရှိ စစ်ဆေးနေသည်..."})
        qa = await run_automated_qa(str(final_mp4), settings)

        if not qa["passed"]:
            err_summary = " | ".join(qa["errors"])
            update_job({"status": "failed_qa", "qa_report": qa, "error": err_summary, "stage_text": "QA Error တွေ့ရှိပါသည်"})
            # Credit ပြန်အမ်းခြင်း + Admin Telegram Alert ပို့ခြင်း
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

        # 7. Upload to Pixeldrain / Save 48h Video History
        update_job({"status": "uploading", "stage_text": "48h Cloud Storage သို့ သိမ်းဆည်းနေသည်..."})
        pd_url, pd_id, pd_key = await deps["upload_to_pixeldrain_pool"](final_mp4, filename=f"MINGALA_{job_id}.mp4")

        rel_key = None
        if not pd_url:
            dest_rel = f"rendered_videos/MINGALA_{job_id}.mp4"
            dest_abs = (deps["MEDIA_ROOT"] / dest_rel).resolve()
            dest_abs.parent.mkdir(parents=True, exist_ok=True)
            final_mp4.replace(dest_abs)
            rel_key = dest_rel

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
            "direct_url": pd_url,
            "pixeldrain_id": pd_id,
            "pixeldrain_key": pd_key,
            "media_key": rel_key,
            "content_type": "video/mp4",
            "created_at": now,
            "expires_at": expires_at
        }
        ins = video_history_col.insert_one(vid_doc)
        video_id_str = str(ins.inserted_id)
        stream_url = f"/api/video/stream/{video_id_str}" if pd_url else f"/media/{rel_key}"

        update_job({
            "status": "completed",
            "qa_report": qa,
            "video_id": video_id_str,
            "result_url": stream_url,
            "expires_at": expires_at.isoformat(),
            "stage_text": "အောင်မြင်စွာ ပြီးဆုံးပါပြီ (48h Storage Ready)"
        })

        # User ဆီ Notification & Alarm trigger ပို့ခြင်း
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
        # ယာယီ Chunk ဖိုင်များ ရှင်းလင်းခြင်း (Server Disk မပြည့်စေရန်)
        try:
            import shutil
            shutil.rmtree(work_dir, ignore_errors=True)
        except Exception:
            pass
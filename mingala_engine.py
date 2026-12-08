import asyncio
import json
import os
import re
import shutil
from pathlib import Path
from typing import Dict, Any, List, Optional
import edge_tts
import httpx

APP_DIR = Path(__file__).resolve().parent

# 20-Slot Sliding Window Limits
MAX_TOTAL_SLOTS = 20       # တစ်ခါလုပ်ရင် အပိုင်း 20 တစ်ပြိုင်နက် run မည်
MAX_GROQ_CONCURRENT = 10   # Groq API Rate Limit ကာကွယ်ရန်
MAX_FFMPEG_CONCURRENT = 6  # Server CPU/RAM မပြည့်အောင် ထိန်းရန်


def escape_ffmpeg_path(p: Path) -> str:
    """Windows / Linux နှစ်မျိုးလုံးအတွက် FFmpeg filter path escape လုပ်ခြင်း"""
    s = str(p.resolve()).replace("\\", "/")
    return s.replace(":", "\\:").replace("'", "\\'")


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
    """Video ထဲမှ စကားပြောပါသောအပိုင်း (speech) နှင့် စကားမပြောသောအပိုင်း (silent) များကို 10s ဝန်းကျင် ခွဲထုတ်ခြင်း"""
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


def build_freeze_zoom_plan(total_dur: float, freeze_interval: float, zoom_dur: float) -> List[Dict[str, Any]]:
    """
    User ရွေးထားသော freeze_interval (3/4/5/6s) နှင့် zoom_dur (1/2/3/4s) အတိအကျအတိုင်း
    Play နှင့် Freeze+Zoom အပိုင်းများကို အချိန်အတိအကျ တွက်ချက်ခြင်း (Audio အရှည်နှင့် ကွက်တိကိုက်မည်)
    """
    if freeze_interval <= 0 or zoom_dur <= 0 or total_dur <= freeze_interval + 0.3:
        return [{"kind": "play", "dur": round(total_dur, 3)}]

    plan = []
    remaining = total_dur
    while remaining > 0.05:
        if remaining > freeze_interval + 0.35:
            plan.append({"kind": "play", "dur": round(freeze_interval, 3)})
            remaining -= freeze_interval
            fz = min(zoom_dur, remaining)
            if fz >= 0.25:
                plan.append({"kind": "freeze", "dur": round(fz, 3)})
                remaining -= fz
        else:
            plan.append({"kind": "play", "dur": round(remaining, 3)})
            remaining = 0.0
    return plan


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

    # Blur Box ဖွင့်ထားပါက Blur Box အလယ်တည့်တည့်တွင် စာတန်းချပေးမည်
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


def build_chunk_filter_complex(
    raw_dur: float,
    target_dur: float,
    tw: int,
    th: int,
    settings: Dict[str, Any],
    ass_path: Optional[Path],
    audio_mode: str  # "tts" | "mute" | "orig"
) -> str:
    """
    1. Aspect Ratio + Mirror + Selected Subtitle Blur Box (ရွေးထားတဲ့အကွက်တစ်ကွက်တည်း Blur)
    2. Exact Freeze Interval + Smooth Center Zoom-In (Audio လုံးဝမရပ်စေဘဲ)
    3. Royal Gold Frame + Noto Sans Myanmar Subtitles Burn-in
    4. Continuous Audio Stream Sync
    """
    parts = []

    # 1. Base Canvas & Mirror
    base_chain = [
        f"scale={tw}:{th}:force_original_aspect_ratio=decrease",
        f"pad={tw}:{th}:(ow-iw)/2:(oh-ih)/2:color=#080F25"
    ]
    if settings.get("mirror_video"):
        base_chain.append("hflip")
    base_chain.extend(["fps=30", "format=yuv420p", "setsar=1"])
    parts.append(f"[0:v]{','.join(base_chain)}[vbase]")

    # 2. Region-Only Subtitle Blur Box (ရွေးထားတဲ့ နေရာလေးတစ်ကွက်တည်းကိုသာ Blur လုပ်ခြင်း)
    if settings.get("auto_blur_caption"):
        box = settings.get("manual_blur_box") or {"xMin": 0.06, "xMax": 0.94, "yMin": 0.82, "yMax": 0.94}
        x_min = max(0.0, min(0.95, float(box.get("xMin", 0.06))))
        x_max = max(x_min + 0.04, min(1.0, float(box.get("xMax", 0.94))))
        y_min = max(0.0, min(0.95, float(box.get("yMin", 0.82))))
        y_max = max(y_min + 0.04, min(1.0, float(box.get("yMax", 0.94))))

        bx = (int(tw * x_min) // 2) * 2
        by = (int(th * y_min) // 2) * 2
        bw = max(8, (int(tw * (x_max - x_min)) // 2) * 2)
        bh = max(8, (int(th * (y_max - y_min)) // 2) * 2)
        bw = min(bw, tw - bx)
        bh = min(bh, th - by)

        parts.append("[vbase]split=2[vmain][vforblur]")
        parts.append(f"[vforblur]crop={bw}:{bh}:{bx}:{by},gblur=sigma=12[vblurred]")
        parts.append(f"[vmain][vblurred]overlay={bx}:{by}[vclean]")
    else:
        parts.append("[vbase]null[vclean]")

    # 3. Exact Freeze & Smooth Zoom-In (Video branch only -> Audio NEVER pauses!)
    freeze_interval = float(settings.get("freeze_interval", 0))
    zoom_dur = float(settings.get("zoom_duration", 2.0))
    zoom_intensity = max(1.05, min(2.2, float(settings.get("zoom_intensity", 1.25))))

    plan = build_freeze_zoom_plan(target_dur, freeze_interval, zoom_dur)
    total_play_dur = sum(p["dur"] for p in plan if p["kind"] == "play")
    pts_factor = max(0.35, min(2.5, total_play_dur / max(0.2, raw_dur)))

    # Play အပိုင်းအားလုံးအတွက် Source Video ကို ချောချောမွေ့မွေ့ ညှိပြီး 1s safety pad ခံထားမည်
    parts.append(f"[vclean]setpts={pts_factor:.5f}*PTS,tpad=stop_mode=clone:stop_duration=1.0[vprep]")

    if len(plan) == 1:
        parts.append(f"[vprep]trim=start=0:duration={target_dur:.3f},setpts=PTS-STARTPTS,setsar=1[vzoomed]")
    else:
        split_outs = "".join(f"[sp{k}]" for k in range(len(plan)))
        parts.append(f"[vprep]split={len(plan)}{split_outs}")

        src_t = 0.0
        z_diff = round(zoom_intensity - 1.0, 4)
        for k, seg in enumerate(plan):
            if seg["kind"] == "play":
                parts.append(
                    f"[sp{k}]trim=start={src_t:.3f}:duration={seg['dur']:.3f},setpts=PTS-STARTPTS,setsar=1[seg{k}]"
                )
                src_t += seg["dur"]
            else:
                grab_t = max(0.0, src_t - 0.034)
                frames = max(2, int(round(seg["dur"] * 30)))
                max_n = max(1, frames - 1)
                # Freeze ဖြစ်နေတဲ့ 1 Frame ကို Smooth Zoom-In (1.0x -> zoom_intensity) ဆွဲပေးခြင်း
                parts.append(
                    f"[sp{k}]trim=start={grab_t:.3f}:duration=0.12,select='eq(n,0)',setpts=PTS-STARTPTS,"
                    f"loop=loop={frames - 1}:size=1:start=0,setpts=N/30/TB,"
                    f"scale=w='trunc(iw*(1+{z_diff:.4f}*n/{max_n})/2)*2':"
                    f"h='trunc(ih*(1+{z_diff:.4f}*n/{max_n})/2)*2':eval=frame,"
                    f"crop={tw}:{th}:(iw-{tw})/2:(ih-{th})/2,setsar=1[seg{k}]"
                )

        concat_ins = "".join(f"[seg{k}]" for k in range(len(plan)))
        parts.append(f"{concat_ins}concat=n={len(plan)}:v=1:a=0[vzoomed]")

    # 4. Post-Zoom Layer: Royal Gold Frame + Noto Sans Myanmar Subtitles
    post_chain = []
    if settings.get("frame_enabled"):
        post_chain.append("drawbox=x=10:y=10:w=iw-20:h=ih-20:color=#D9AD55@0.85:t=4")
    if ass_path is not None:
        safe_ass = escape_ffmpeg_path(ass_path)
        safe_fonts = escape_ffmpeg_path(APP_DIR)
        post_chain.append(f"ass='{safe_ass}':fontsdir='{safe_fonts}'")
    post_chain.extend(["fps=30", "format=yuv420p", "setsar=1"])
    parts.append(f"[vzoomed]{','.join(post_chain)}[vout]")

    # 5. Continuous Audio Branch (Freeze ဖြစ်နေလည်း အသံလုံးဝမရပ်ဘဲ ဆက်တိုက်ဖွင့်မည်)
    if audio_mode == "tts":
        parts.append(
            f"[1:a]aresample=44100,aformat=channel_layouts=stereo,"
            f"apad=whole_dur={target_dur:.3f},atrim=0:{target_dur:.3f},asetpts=PTS-STARTPTS[aout]"
        )
    elif audio_mode == "mute":
        parts.append(f"[1:a]atrim=0:{target_dur:.3f},asetpts=PTS-STARTPTS[aout]")
    else:
        parts.append(
            f"[0:a]aresample=44100,aformat=channel_layouts=stereo,"
            f"apad=whole_dur={target_dur:.3f},atrim=0:{target_dur:.3f},asetpts=PTS-STARTPTS[aout]"
        )

    return ";".join(parts)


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
    video_jobs_col = deps["video_jobs_col"]
    video_history_col = deps["video_history_col"]
    users_col = deps["users_col"]
    ADMIN_EMAIL = deps["ADMIN_EMAIL"]

    def update_job(fields: Dict[str, Any]):
        video_jobs_col.update_one({"job_id": job_id}, {"$set": fields})

    try:
        update_job({"status": "segmenting", "stage_text": "စကားပြော/မပြော အပိုင်းများ ခွဲထုတ်နေသည်..."})
        src_info = await get_media_info(str(input_path))
        has_orig_audio = any(s.get("codec_type") == "audio" for s in src_info.get("streams", []))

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
                        async with ffmpeg_sem:
                            await run_cmd([
                                "ffmpeg", "-y", "-ss", str(chunk["start"]), "-t", str(dur),
                                "-i", str(input_path), "-vn", "-ac", "1", "-ar", "16000", str(wav_path)
                            ])

                        async with groq_sem:
                            src_text = await groq_stt_chunk(str(wav_path), groq_keys)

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

                    # Output duration & Audio mode သတ်မှတ်ခြင်း (Freeze ဖြစ်လည်း အသံဆက်တိုက်လာမည်)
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

                    fc = build_chunk_filter_complex(
                        raw_dur=dur,
                        target_dur=target_dur,
                        tw=tw,
                        th=th,
                        settings=settings,
                        ass_path=active_ass,
                        audio_mode=audio_mode
                    )

                    cmd = [
                        "ffmpeg", "-y", "-threads", "2",
                        "-ss", str(chunk["start"]), "-t", str(dur), "-i", str(input_path)
                    ]
                    if audio_mode == "tts":
                        cmd += ["-i", str(tts_path)]
                    elif audio_mode == "mute":
                        cmd += ["-f", "lavfi", "-t", str(target_dur), "-i", "anullsrc=channel_layout=stereo:sample_rate=44100"]

                    cmd += [
                        "-filter_complex", fc,
                        "-map", "[vout]", "-map", "[aout]",
                        "-c:v", "libx264", "-preset", "veryfast", "-crf", "23",
                        "-c:a", "aac", "-ar", "44100", "-ac", "2", "-b:a", "128k",
                        "-t", str(target_dur),
                        str(out_mp4)
                    ]

                    async with ffmpeg_sem:
                        code, _, err = await run_cmd(cmd)
                        if code != 0:
                            raise RuntimeError(f"Chunk #{idx} FFmpeg error: {err[-300:]}")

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

        results = await asyncio.gather(*(handle_one_chunk(c) for c in chunks))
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
        try:
            shutil.rmtree(work_dir, ignore_errors=True)
        except Exception:
            pass
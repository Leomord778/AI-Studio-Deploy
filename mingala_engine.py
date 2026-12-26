import array as _array
import asyncio
import base64
import inspect
import json
import math
import random
import re
import shutil
import time
from collections import Counter
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional
import httpx

from mingala_voice import synthesize_mingala_voice, synthesize_mingala_clone_voice, resolve_voice_preset, HOWARD_NODE_POOL, pre_register_howard_voice_all_nodes

APP_DIR = Path(__file__).resolve().parent

BLOCK_DURATION_SEC = 300.0        # ၅ မိနစ် (300s) ဝန်းကျင်တိုင်း ၁ Block
BLOCK_GRACE_SEC = 60.0
MAX_TOTAL_SLOTS = 6
MAX_AUDIO_EXTRACT_CONCURRENT = 3
MAX_DYNAMIC_KEY_WORKERS = 12      # Admin Panel Key အရေအတွက်အတိုင်း ၁၂ ခုအထိ Parallel ချဲ့မည်
MAX_PARALLEL_TTS = 8              # စကားတစ်ကြောင်းချင်းစီအတွက် Streaming Parallel TTS (x8)
TRANSLATION_PAGE_SIZE = 12        # တစ်ခါပို့ ~၁၂ ကြောင်း (Balanced Split ဖြင့် အဆုံးပိုင်းမပြတ်စေရန်)
PRIMARY_PAGE_MAX_TRIES = 3        # Error/Loop တက်သော Page ကို Primary Model ဖြင့် ၃ ကြိမ် အရင်ပြန် Try ပြီး မရမှ Gemini API သွားမည်

# True 1:1 Broadcast Dubbing Speeds (မူရင်း SRT/ရုပ်အသွားအလာနှင့် 95%+ ကွက်တိထပ်တူကျစေရန်)
NORMAL_VOICE_SPEED_MULT = 1.08    # သဘာဝကျပြီး ခပ်သွက်သွက် Dubbing Base Speed
MIN_DUB_AUDIO_SPEED = 0.94        # မြန်မာအသံတိုပါက အလွန်မဆွဲဘဲ 0.94x အထိသာ ညှိမည်
MAX_DUB_AUDIO_SPEED = 1.32        # မြန်မာအသံရှည်ပါက Video မနှေးဘဲ 1.32x အထိ အသံဖြင့် အရင်ကွက်တိထည့်မည်
MAX_VIDEO_SLOWDOWN = 1.15         # 1.32x ထက်ရှည်မှသာ Video ကို အများဆုံး 15% (1.15x) သာ ညင်ညင်သာသာ နှေးမည်
MAX_OVERFLOW_ATEMPO = 1.48        # အလွန်ရှည်သော စာကြောင်းရှားရှားပါးပါးအတွက် အသံအမြန်နှုန်းအမြင့်ဆုံး
RENDER_CHUNK_TARGET_SEC = 15.0    # Chunk ဆက်ကြောင်းနည်းစေပြီး Render မြန်စေရန် ~15s chunks

# Zero-Drift Sample-Locked Master Audio + Size Optimization Settings
MASTER_AUDIO_SR = 44100
MASTER_AUDIO_CH = 2
MASTER_AUDIO_BITRATE = "80k"      # Dubbing အသံကြည်လင်ပြီး File Size သက်သာစေသော Bitrate
WORKER_VIDEO_CRF = 27             # Resolution မကျဘဲ MB Size 60-70% သက်သာစေသော CRF (Instabox Worker အတွက်)
WORKER_VIDEO_PRESET = "veryfast"
WORKER_VIDEO_MAXRATE = "1200k"
WORKER_VIDEO_BUFSIZE = "2400k"

# မူရင်း English စာသားတွင် မပါဘဲ AI က မကြာခဏ မှားယွင်းထည့်တတ်သော မြို့/နေရာ Hallucination များ
_HALLUCINATED_MM_PLACES = (
    ("ရန်ကုန်", ("yangon", "rangoon", "myanmar", "burma")),
    ("မန္တလေး", ("mandalay",)),
    ("နေပြည်တော်", ("naypyidaw", "naypyitaw")),
)

# ပုံမှန်မြန်မာစကားပြောတွင် စာကြောင်းတိုင်းပါလေ့ရှိသော Grammar အဆုံးသတ်များ (Loop ဟု မှားမဖမ်းစေရန်)
_COMMON_MM_GRAMMAR_STEMS = (
    "သွားတယ်", "လိုက်တယ်", "နေတယ်", "ဖြစ်သွား", "ဖြစ်နေ", "ကြတယ်", "ပါတယ်",
    "မဟုတ်ဘူး", "အဲ့ဒါကြောင့်", "ဒါပေမဲ့", "ပြောလိုက်", "လုပ်လိုက်", "တစ်ယောက်",
    "အတွက်", "ကြောင့်", "ပြီးတော့", "တော့တယ်", "လို့ရတယ်", "နိုင်သွား", "ဖြစ်လာ",
    "မရှိတော့", "ပေးလိုက်", "တယ်ပေါ့", "သွားပြီ", "လာတယ်", "နေတာ", "တော့ဘူး",
    "ကျွန်တော်", "ကျွန်တော့်", "ကျွန်မ", "ကျွန်မရဲ့", "ခင်ဗျား",
    "မင်းတို့", "ငါတို့", "နင်တို့", "သူတို့", "မင်းရဲ့", "ငါ့ရဲ့",
    "ဘာဖြစ်", "ဘာလို့", "ဟုတ်တယ်", "ပြောတာ", "လုပ်တာ", "အဲ့ဒီ", "ဒီမှာ", "နေပြီ", "ပါဘူး",
)


def compute_smart_5min_block_count(total_dur: float) -> int:
    if total_dur <= (BLOCK_DURATION_SEC + BLOCK_GRACE_SEC):
        return 1
    return max(1, math.ceil((total_dur - BLOCK_GRACE_SEC) / BLOCK_DURATION_SEC))


def _split_balanced_pages(items: List[Dict[str, Any]], max_size: int = TRANSLATION_PAGE_SIZE) -> List[List[Dict[str, Any]]]:
    n = len(items)
    if n == 0:
        return []
    if n <= max_size + 2:
        return [items]
    num_pages = math.ceil(n / max_size)
    base = n // num_pages
    rem = n % num_pages
    pages: List[List[Dict[str, Any]]] = []
    idx = 0
    for p in range(num_pages):
        sz = base + (1 if p < rem else 0)
        pages.append(items[idx:idx + sz])
        idx += sz
    return pages


class SmartAudioKeyPool:
    """Groq Key များကို အားနေသည့် Key အလိုက် ခွဲဝေသုံးပြီး Error/429 တက်ပါက ကျန် Key များဖြင့် အစားဝင်မည့် Pool"""

    def __init__(self):
        self._lock = asyncio.Lock()
        self._active: Dict[str, int] = {}
        self._cooldown_until: Dict[str, float] = {}
        self._dead_keys: set = set()

    async def acquire_key(self, raw_keys: List[str], exclude: set) -> Optional[str]:
        clean_keys = list(dict.fromkeys((k or "").strip() for k in raw_keys if (k or "").strip()))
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
    if "voice_clone_fail" in low:
        return "Voice Clone အသံထုတ်မရပါ (Reference Audio / Server စစ်ဆေးပါ) — Credit ပြန်အမ်းပေးပြီးပါပြီ။"
    if "stt_auth" in low or "401" in low or "invalid api key" in low:
        return "MINGALA Audio Engine Authentication Error (Code: AU-401) — Admin ထံ အကြောင်းကြားပြီးပါပြီ။"
    if "stt_rate" in low or "429" in low:
        return "MINGALA Audio Engine High Traffic (Code: AU-429) — ခေတ္တစောင့်ပြီး ပြန်စမ်းပါ။"
    if "stt_" in low:
        return "MINGALA Audio Transcription Error (Code: AU-502) — Credit ပြန်အမ်းပေးပြီးပါပြီ။"
    if "node_connect" in low or "instabox" in low:
        return "MINGALA AI Server ချိတ်ဆက်မှု ယာယီပြတ်တောက်နေပါသည် (Code: RN-503)။"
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


async def trim_tts_silence(mp3_path: Path):
    """Edge/Nara TTS ၏ အစ/အဆုံး အသံတိတ်အပိုများကို ဖြတ်ထုတ်ပြီး ပါးစပ်ဖွင့်သည်နှင့် 0.00s တန်းထွက်စေခြင်း"""
    if not mp3_path.exists() or mp3_path.stat().st_size < 200:
        return
    tmp_out = mp3_path.with_suffix(".trim.mp3")
    try:
        af = (
            "silenceremove=start_periods=1:start_duration=0.02:start_threshold=-54dB,"
            "afade=t=in:d=0.010,"
            "areverse,"
            "silenceremove=start_periods=1:start_duration=0.05:start_threshold=-56dB,"
            "afade=t=in:d=0.012,"
            "areverse,"
            "apad=pad_dur=0.06"
        )
        code, _, _ = await run_cmd([
            "ffmpeg", "-y", "-threads", "1",
            "-i", str(mp3_path),
            "-af", af,
            "-c:a", "libmp3lame", "-b:a", "96k",
            str(tmp_out),
        ])
        if code == 0 and tmp_out.exists() and tmp_out.stat().st_size > 250:
            orig_info = await get_media_info(str(mp3_path))
            trim_info = await get_media_info(str(tmp_out))
            orig_d = float(orig_info.get("format", {}).get("duration", 0.0))
            trim_d = float(trim_info.get("format", {}).get("duration", 0.0))
            if trim_d >= 0.14 and (orig_d <= 0.45 or trim_d >= orig_d * 0.35):
                tmp_out.replace(mp3_path)
            else:
                tmp_out.unlink(missing_ok=True)
        else:
            tmp_out.unlink(missing_ok=True)
    except Exception:
        tmp_out.unlink(missing_ok=True)


async def merge_chunks_zero_drift(
    results: List[Dict[str, Any]],
    work_dir: Path,
    final_mp4: Path,
):
    """
    Zero-Drift Sample-Locked Broadcast Merge:
    - Chunk တစ်ခုချင်းစီ၏ Exact Video Stream Duration (V_i) ကို တိတိကျကျ တိုင်းတာပြီး concat_v.txt တွင် duration ထည့်ဆက်မည်။
    - Audio ကို Chunk တိုင်းအတွက် Cumulative Video Time နှင့် 1 Audio Sample (0.00002s) အတွင်း ကွက်တိကိုက်ညီအောင်
      Raw PCM Master Track တစ်ခုတည်းအဖြစ် ပြန်စုပြီးမှ AAC ၁ ကြိမ်တည်း (-b:a 80k) Encode တွဲပေးမည်။
    - ဗီဒီယို ၁၀ မိနစ်ဖြစ်စေ၊ ၂ နာရီဖြစ်စေ အစ-အလယ်-အဆုံး A/V Sync Drift 0.000s အာမခံသည်။
    """
    probe_sem = asyncio.Semaphore(6)

    async def _probe_chunk(item: Dict[str, Any]) -> Dict[str, Any]:
        p = item["path"]
        async with probe_sem:
            info = await get_media_info(p)
        streams = info.get("streams", [])
        v_dur = 0.0
        has_audio = False
        for s in streams:
            ctype = s.get("codec_type")
            if ctype == "video" and v_dur <= 0.01:
                v_dur = float(s.get("duration") or 0.0)
                if v_dur <= 0.01:
                    try:
                        nb_f = int(s.get("nb_frames") or 0)
                        rate_str = str(s.get("avg_frame_rate") or s.get("r_frame_rate") or "30/1")
                        num, den = (float(x) for x in rate_str.split("/")) if "/" in rate_str else (float(rate_str), 1.0)
                        if nb_f > 0 and num > 0 and den > 0:
                            v_dur = nb_f / (num / den)
                    except Exception:
                        pass
            elif ctype == "audio":
                has_audio = True
        if v_dur <= 0.01:
            v_dur = float(info.get("format", {}).get("duration") or 0.0)
        return {"index": item["index"], "path": p, "v_dur": max(0.04, v_dur), "has_audio": has_audio}

    chunk_meta = await asyncio.gather(*(_probe_chunk(it) for it in results))
    chunk_meta.sort(key=lambda x: x["index"])

    # 1. Video-Only Exact Concat (Explicit Video Duration prevents audio-tail gaps & frame jumps)
    concat_v_txt = work_dir / "concat_v.txt"
    with open(concat_v_txt, "w", encoding="utf-8") as f:
        last_i = len(chunk_meta) - 1
        for i, cm in enumerate(chunk_meta):
            safe_p = cm["path"].replace("\\", "/").replace("'", "'\\''")
            f.write(f"file '{safe_p}'\n")
            if i < last_i:
                f.write(f"duration {cm['v_dur']:.6f}\n")

    merged_video = work_dir / "merged_video.mp4"
    code_v, _, err_v = await run_cmd([
        "ffmpeg", "-y", "-threads", "2",
        "-f", "concat", "-safe", "0",
        "-i", str(concat_v_txt),
        "-map", "0:v:0", "-an", "-c:v", "copy",
        str(merged_video),
    ])
    if code_v != 0 or not merged_video.exists() or merged_video.stat().st_size < 1000:
        raise RuntimeError(f"RENDER_SEG video_concat: {err_v[-250:]}")

    # 2. Sample-Exact Cumulative Audio Plan (Zero Cumulative Drift Math)
    cum_video_sec = 0.0
    emitted_samples = 0
    audio_jobs: List[Dict[str, Any]] = []
    for i, cm in enumerate(chunk_meta):
        cum_video_sec += cm["v_dur"]
        target_total_samples = int(round(cum_video_sec * MASTER_AUDIO_SR))
        need_samples = max(1, target_total_samples - emitted_samples)
        emitted_samples += need_samples
        audio_jobs.append({
            "pos": i,
            "path": cm["path"],
            "has_audio": cm["has_audio"],
            "need_samples": need_samples,
            "pcm_path": work_dir / f"a_sync_{i:04d}.pcm",
        })

    # 3. Extract & Sample-Lock Each Chunk's Audio in Parallel
    pcm_sem = asyncio.Semaphore(4)
    bytes_per_sample = MASTER_AUDIO_CH * 2  # s16le stereo = 4 bytes/sample

    async def _extract_locked_pcm(aj: Dict[str, Any]):
        need_s = aj["need_samples"]
        expected_bytes = need_s * bytes_per_sample
        pcm_p: Path = aj["pcm_path"]

        if not aj["has_audio"]:
            pcm_p.write_bytes(b"\x00" * expected_bytes)
            return

        max_t = (need_s / MASTER_AUDIO_SR) + 0.5
        af = (
            f"aresample={MASTER_AUDIO_SR}:async=1:first_pts=0,"
            f"aformat=sample_fmts=s16:channel_layouts=stereo,"
            f"apad,atrim=end_sample={need_s}"
        )
        async with pcm_sem:
            c_a, _, _ = await run_cmd([
                "ffmpeg", "-y", "-threads", "1",
                "-i", aj["path"],
                "-vn", "-af", af,
                "-t", f"{max_t:.3f}",
                "-f", "s16le", "-acodec", "pcm_s16le",
                "-ar", str(MASTER_AUDIO_SR), "-ac", str(MASTER_AUDIO_CH),
                str(pcm_p),
            ])

        if c_a != 0 or not pcm_p.exists():
            pcm_p.write_bytes(b"\x00" * expected_bytes)
            return

        raw = pcm_p.read_bytes()
        if len(raw) > expected_bytes:
            pcm_p.write_bytes(raw[:expected_bytes])
        elif len(raw) < expected_bytes:
            with open(pcm_p, "ab") as fp:
                fp.write(b"\x00" * (expected_bytes - len(raw)))

    await asyncio.gather(*(_extract_locked_pcm(aj) for aj in audio_jobs))

    # 4. Assemble One Continuous Gapless Master PCM Audio Stream
    master_pcm = work_dir / "master_audio.pcm"
    with open(master_pcm, "wb") as out_f:
        for aj in audio_jobs:
            pcm_p: Path = aj["pcm_path"]
            if pcm_p.exists():
                out_f.write(pcm_p.read_bytes())
                pcm_p.unlink(missing_ok=True)

    # 5. Single-Pass Clean AAC Mux (-b:a 80k + faststart + strip bloat metadata)
    code_m, _, err_m = await run_cmd([
        "ffmpeg", "-y", "-threads", "2",
        "-i", str(merged_video),
        "-f", "s16le", "-ar", str(MASTER_AUDIO_SR), "-ac", str(MASTER_AUDIO_CH),
        "-i", str(master_pcm),
        "-map", "0:v:0", "-map", "1:a:0",
        "-c:v", "copy",
        "-c:a", "aac", "-b:a", MASTER_AUDIO_BITRATE,
        "-ar", str(MASTER_AUDIO_SR), "-ac", str(MASTER_AUDIO_CH),
        "-map_metadata", "-1",
        "-movflags", "+faststart",
        "-shortest",
        str(final_mp4),
    ])

    merged_video.unlink(missing_ok=True)
    master_pcm.unlink(missing_ok=True)
    concat_v_txt.unlink(missing_ok=True)

    if code_m != 0 or not final_mp4.exists() or final_mp4.stat().st_size < 1000:
        raise RuntimeError(f"RENDER_SEG zero_drift_mux: {err_m[-250:]}")

    print(
        f"[Zero-Drift Merge OK] {len(chunk_meta)} chunks | "
        f"Exact Video={cum_video_sec:.3f}s | Exact Audio={emitted_samples / MASTER_AUDIO_SR:.3f}s | "
        f"Size={final_mp4.stat().st_size / (1024 * 1024):.1f} MB"
    )


def _filter_stt_hallucinations(utterances: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
    if not utterances:
        return []
    cleaned: List[Dict[str, Any]] = []
    prev_norm = ""
    repeat_run = 0
    for u in utterances:
        norm = re.sub(r"[\s\W_]+", "", (u.get("text") or "").lower())
        if not norm:
            continue
        if norm == prev_norm and len(norm) >= 6:
            repeat_run += 1
            if repeat_run >= 2:
                continue
        else:
            prev_norm = norm
            repeat_run = 0
        cleaned.append(u)
    return cleaned


def _join_whisper_words(words: List[Dict[str, Any]]) -> str:
    pieces = [str(w["word"]).strip() for w in words if str(w["word"]).strip()]
    if not pieces:
        return ""
    joined = pieces[0]
    for p in pieces[1:]:
        prev_cjk = bool(re.search(r"[\u4e00-\u9fff\u3040-\u30ff\uac00-\ud7af]$", joined))
        curr_cjk = bool(re.search(r"^[\u4e00-\u9fff\u3040-\u30ff\uac00-\ud7af။၊。！？，、]", p))
        if prev_cjk and curr_cjk:
            joined += p
        else:
            joined += " " + p
    return re.sub(r"\s+", " ", joined).strip()


def extract_word_timed_utterances(
    payload: Dict[str, Any],
    block_start: float,
    block_end: float,
) -> List[Dict[str, Any]]:
    """True-Dubbing Word-Level Utterance Splitter"""
    raw_words = payload.get("words") or []
    if isinstance(raw_words, list) and raw_words:
        cleaned_words = []
        for w in raw_words:
            txt = str(w.get("word") or "").strip()
            if not txt:
                continue
            s = max(block_start, min(block_end, block_start + float(w.get("start", 0.0))))
            e = max(s + 0.04, min(block_end, block_start + float(w.get("end", s))))
            if (e - s) > 0.85 and len(txt) <= 12:
                s = max(block_start, round(e - 0.45, 3))
            cleaned_words.append({"start": s, "end": e, "word": txt})

        cleaned_words.sort(key=lambda x: (x["start"], x["end"]))

        if cleaned_words:
            utterances: List[Dict[str, Any]] = []
            cur_words = [cleaned_words[0]]
            for w in cleaned_words[1:]:
                prev = cur_words[-1]
                gap = w["start"] - prev["end"]
                cur_dur = prev["end"] - cur_words[0]["start"]
                ends_strong = bool(re.search(r"[.!?။。！？]$", prev["word"]))
                ends_clause = bool(re.search(r"[,，、;；:：]$", prev["word"]))

                should_split = (
                    (gap >= 0.22)
                    or (ends_strong and (gap >= 0.06 or cur_dur >= 1.5))
                    or (ends_clause and cur_dur >= 2.2)
                    or (cur_dur >= 3.8)
                )
                if should_split:
                    u_text = _join_whisper_words(cur_words)
                    u_start = cur_words[0]["start"]
                    u_end = max(u_start + 0.16, cur_words[-1]["end"])
                    if u_text:
                        utterances.append({"start": round(u_start, 3), "end": round(u_end, 3), "text": u_text})
                    cur_words = [w]
                else:
                    cur_words.append(w)

            if cur_words:
                u_text = _join_whisper_words(cur_words)
                u_start = cur_words[0]["start"]
                u_end = max(u_start + 0.16, cur_words[-1]["end"])
                if u_text:
                    utterances.append({"start": round(u_start, 3), "end": round(u_end, 3), "text": u_text})

            if utterances:
                return _filter_stt_hallucinations(utterances)

    out_segs: List[Dict[str, Any]] = []
    for seg in (payload.get("segments") or []):
        if float(seg.get("no_speech_prob", 0.0)) > 0.80:
            continue
        txt = re.sub(r"\s+", " ", (seg.get("text") or "").strip())
        if not txt:
            continue
        s_abs = max(block_start, min(block_end, block_start + float(seg.get("start", 0.0))))
        e_abs = max(s_abs + 0.16, min(block_end, block_start + float(seg.get("end", s_abs))))
        seg_dur = e_abs - s_abs

        if seg_dur > 4.0:
            clauses = [c.strip() for c in re.split(r"(?<=[.!?။。！？,，、])\s*", txt) if c.strip()]
            if len(clauses) >= 2:
                tot_c = sum(max(1, len(c)) for c in clauses)
                cur_t = s_abs
                for k, cl in enumerate(clauses):
                    nxt_t = e_abs if k == len(clauses) - 1 else min(e_abs, cur_t + seg_dur * (max(1, len(cl)) / tot_c))
                    out_segs.append({"start": round(cur_t, 3), "end": round(max(cur_t + 0.16, nxt_t), 3), "text": cl})
                    cur_t = nxt_t
                continue
        out_segs.append({"start": round(s_abs, 3), "end": round(e_abs, 3), "text": txt})

    if not out_segs:
        full_txt = (payload.get("text") or "").strip()
        if full_txt:
            out_segs.append({"start": round(block_start, 3), "end": round(block_end, 3), "text": full_txt})
    return _filter_stt_hallucinations(out_segs)


async def groq_stt_block_verbose(
    mp3_path: str,
    block_idx: int,
    total_blocks: int,
    block_start: float,
    block_end: float,
    groq_keys: List[str],
    gemini_keys: Optional[List[str]] = None,
) -> List[Dict[str, Any]]:
    mp3_bytes = Path(mp3_path).read_bytes()
    tried_round = set()
    last_err = "No valid Groq audio keys"
    max_tries = max(3, len(groq_keys) * 3)

    multipart_fields = [
        ("file", (f"block_{block_idx}.mp3", mp3_bytes, "audio/mpeg")),
        ("model", (None, "whisper-large-v3-turbo")),
        ("response_format", (None, "verbose_json")),
        ("timestamp_granularities[]", (None, "segment")),
        ("timestamp_granularities[]", (None, "word")),
        ("temperature", (None, "0")),
    ]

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
                    files=multipart_fields,
                )
                if res.status_code == 200:
                    await AUDIO_KEY_POOL.release_key(key, "ok")
                    payload = res.json()
                    utts = extract_word_timed_utterances(payload, block_start, block_end)
                    word_cnt = len(payload.get("words") or [])
                    print(
                        f"[Groq Word-STT OK] Block {block_idx + 1}/{total_blocks} "
                        f"({block_start:.1f}s-{block_end:.1f}s) Key {ktag} -> {len(utts)} lines ({word_cnt} words)"
                    )
                    return utts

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
                                    {"text": "Transcribe all spoken speech with exact timestamps. Output ONLY lines: [start_sec-end_sec] text. Empty if silent."},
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
                                e_abs = max(s_abs + 0.16, min(block_end, block_start + float(m.group(2))))
                                g_segs.append({"start": round(s_abs, 3), "end": round(e_abs, 3), "text": m.group(3).strip()})
                        return g_segs or [{"start": round(block_start, 3), "end": round(block_end, 3), "text": raw_txt}]
                except Exception:
                    continue

    raise RuntimeError(last_err)


def _yin_median_f0_from_pcm(pcm_bytes: bytes, sr: int = 4000, rel_s: float = 0.0, rel_e: Optional[float] = None) -> Optional[float]:
    if not pcm_bytes or len(pcm_bytes) < sr // 2:
        return None
    samples = _array.array("h")
    samples.frombytes(pcm_bytes[: len(pcm_bytes) - (len(pcm_bytes) % 2)])
    n_total = len(samples)
    win = 120
    tau_min = 13
    tau_max = 53

    s_idx = max(0, int(rel_s * sr))
    e_idx = n_total if rel_e is None else min(n_total, int(rel_e * sr))
    span = e_idx - s_idx
    if span < win + tau_max + 8:
        return None

    def _f0_at(offset: int) -> Optional[float]:
        if offset < 0 or offset + win + tau_max >= n_total:
            return None
        seg = samples[offset : offset + win + tau_max]
        energy = sum(v * v for v in seg[:win]) / win
        if energy < 6000.0:
            return None
        cmnd = [1.0] * (tau_max + 1)
        running_sum = 0.0
        for tau in range(1, tau_max + 1):
            diff = 0.0
            for j in range(win):
                d = seg[j] - seg[j + tau]
                diff += d * d
            running_sum += diff
            cmnd[tau] = (diff * tau / running_sum) if running_sum > 1e-9 else 1.0
        best_tau = -1
        for tau in range(tau_min, tau_max):
            if cmnd[tau] < 0.16 and cmnd[tau] <= cmnd[tau - 1] and cmnd[tau] <= cmnd[tau + 1]:
                best_tau = tau
                break
        if best_tau < 0:
            min_v = min(cmnd[tau_min : tau_max + 1])
            if min_v < 0.22:
                best_tau = cmnd.index(min_v, tau_min, tau_max + 1)
        if best_tau < tau_min:
            return None
        return sr / float(best_tau)

    num_probes = min(18, max(6, span // 200))
    step = max(1, (span - win - tau_max) // max(1, num_probes))
    f0s = []
    for k in range(num_probes):
        f0 = _f0_at(s_idx + k * step)
        if f0 is not None and 78.0 <= f0 <= 300.0:
            f0s.append(f0)
    if len(f0s) < 4:
        return None
    f0s.sort()
    q1 = f0s[len(f0s) // 4]
    q3 = f0s[(3 * len(f0s)) // 4]
    if (q3 - q1) > 42.0:
        return None
    return f0s[len(f0s) // 2]


async def _extract_bandpass_4k_pcm(audio_path: Path) -> bytes:
    proc = await asyncio.create_subprocess_exec(
        "ffmpeg", "-y", "-threads", "1",
        "-i", str(audio_path),
        "-vn", "-ac", "1", "-ar", "4000",
        "-af", "highpass=f=85,lowpass=f=320",
        "-f", "s16le", "pipe:1",
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.DEVNULL,
    )
    pcm_bytes, _ = await proc.communicate()
    return pcm_bytes if proc.returncode == 0 else b""


async def detect_single_audio_gender(audio_path: Path) -> str:
    try:
        pcm = await _extract_bandpass_4k_pcm(audio_path)
        med = await asyncio.to_thread(_yin_median_f0_from_pcm, pcm, 4000, 0.0, None)
        if med is not None:
            return "female" if med > 175.0 else "male"
    except Exception:
        pass
    return "male"


_GENDER_PRIORITY_URLS: List[str] = [
    "https://8091-agrjezt42w6eg27j5jmba6vz3q.instabox.tech",
    "https://8091-agrjewnbddx4dlezlcy7ysdwuy.instabox.tech",
    "https://8091-agq46hnnuknng2whikvzj5v5pa.instabox.tech",
]
_GENDER_RR_IDX: int = 0
_GENDER_NODE_OK_CACHE: List[str] = []
_GENDER_NODE_404_CACHE: set = set()


async def _detect_gender_via_neural_nodes(
    audio_path: Path,
    utterances: List[Dict[str, Any]],
    block_start: float,
) -> bool:
    global _GENDER_RR_IDX
    import uuid as _gd_uuid, json as _gd_json, httpx as _gd_httpx

    prio = [u.rstrip("/") for u in _GENDER_PRIORITY_URLS if u]
    if prio:
        rot = _GENDER_RR_IDX % len(prio)
        _GENDER_RR_IDX += 1
        ordered = prio[rot:] + prio[:rot]
    else:
        ordered = []

    try:
        from mingala_voice import HOWARD_NODE_POOL
        pool_urls = [u.rstrip("/") for u in (HOWARD_NODE_POOL.get_urls() or []) if u]
    except Exception:
        pool_urls = []

    for u in _GENDER_NODE_OK_CACHE:
        if u not in ordered:
            ordered.append(u)
    for u in pool_urls:
        if u not in ordered and u not in _GENDER_NODE_404_CACHE:
            ordered.append(u)
    if not ordered:
        return False

    segs = []
    for idx, u in enumerate(utterances):
        rs = max(0.0, float(u.get("start", block_start)) - block_start)
        re_t = max(rs + 0.15, float(u.get("end", rs + 0.15)) - block_start)
        segs.append({"id": idx, "start": round(rs, 3), "end": round(re_t, 3)})

    tmp_mp3 = audio_path.parent / f"_gd_{_gd_uuid.uuid4().hex[:8]}.mp3"
    try:
        proc = await asyncio.create_subprocess_exec(
            "ffmpeg", "-y", "-threads", "1",
            "-i", str(audio_path),
            "-vn", "-ac", "1", "-ar", "16000", "-b:a", "32k",
            str(tmp_mp3),
            stdout=asyncio.subprocess.DEVNULL,
            stderr=asyncio.subprocess.DEVNULL,
        )
        await proc.communicate()
        upload_bytes = tmp_mp3.read_bytes() if (proc.returncode == 0 and tmp_mp3.exists() and tmp_mp3.stat().st_size > 200) else audio_path.read_bytes()
        upload_name = "block.mp3" if (tmp_mp3.exists() and proc.returncode == 0) else audio_path.name
    except Exception:
        upload_bytes = audio_path.read_bytes()
        upload_name = audio_path.name
    finally:
        tmp_mp3.unlink(missing_ok=True)

    pcm_4k = b""
    try:
        pcm_4k = await _extract_bandpass_4k_pcm(audio_path)
    except Exception:
        pcm_4k = b""

    seg_payload = _gd_json.dumps(segs)
    for base_url in ordered:
        try:
            async with _gd_httpx.AsyncClient(timeout=_gd_httpx.Timeout(60.0, connect=6.0), verify=False) as client:
                resp = await client.post(
                    f"{base_url}/api/voice/detect-gender",
                    data={"segments_json": seg_payload},
                    files={"file": (upload_name, upload_bytes, "audio/mpeg")},
                )
            if resp.status_code in (404, 405):
                if base_url not in prio:
                    _GENDER_NODE_404_CACHE.add(base_url)
                continue
            if resp.status_code == 200:
                data = resp.json()
                res_list = data.get("results") or []
                if len(res_list) == len(utterances):
                    if base_url not in _GENDER_NODE_OK_CACHE:
                        _GENDER_NODE_OK_CACHE.insert(0, base_url)

                    def _refine_all():
                        counts = {"male": 0, "female": 0, "unknown": 0}
                        clusters_seen = set()
                        for u, r in zip(utterances, res_list):
                            pf = float(r.get("pf", 0.0) or 0.0)
                            pm = float(r.get("pm", 0.0) or 0.0)
                            pc = float(r.get("pc", 0.0) or 0.0)
                            adult = pf + pm
                            fr = (pf / adult) if adult > 1e-6 else 0.5
                            cid = int(r.get("cid", -1) if r.get("cid") is not None else -1)
                            c_size = int(r.get("c_size", 0) or 0)
                            c_score = float(r.get("c_score", 0.0) or 0.0)
                            if cid >= 0:
                                clusters_seen.add(cid)

                            f0 = None
                            if pcm_4k:
                                rs = max(0.0, float(u.get("start", block_start)) - block_start)
                                re_t = max(rs + 0.12, float(u.get("end", rs + 0.12)) - block_start)
                                f0 = _yin_median_f0_from_pcm(pcm_4k, 4000, rs, re_t)
                                if f0 is not None:
                                    u["speaker_f0"] = round(f0, 1)

                            # Decision WITHOUT A-B-A flip:
                            # Multi-line CAMPPlus cluster votes override solo shouting errors.
                            # Borderline solo lines stay soft/unknown so LLM context lock decides cleanly.
                            g = "unknown"
                            strong = ""
                            if c_size >= 2 and c_score >= 0.42:
                                g, strong = "female", "female"
                            elif c_size >= 2 and c_score <= -0.18:
                                g, strong = "male", "male"
                            elif c_size >= 2 and c_score >= 0.25:
                                g, strong = "female", ""
                            elif c_size >= 2 and c_score <= -0.05:
                                g, strong = "male", ""
                            else:
                                utt_dur = max(0.0, float(u.get("end", 0.0)) - float(u.get("start", 0.0)))
                                if utt_dur >= 1.45 and adult >= 0.45 and fr >= 0.92 and (f0 is None or f0 >= 195.0):
                                    g, strong = "female", "female"
                                elif adult >= 0.35 and fr <= 0.32:
                                    g, strong = "male", "male"
                                elif utt_dur >= 1.30 and adult >= 0.35 and fr >= 0.80 and (f0 is None or f0 >= 195.0):
                                    g, strong = "female", ""
                                elif adult >= 0.25 and fr <= 0.46:
                                    g, strong = "male", ""
                                elif f0 is not None and f0 <= 162.0 and fr <= 0.65:
                                    g, strong = "male", ""
                                else:
                                    g, strong = "unknown", ""

                            u["speaker_gender"] = g
                            u["gender_strong"] = strong
                            u["speaker_cluster"] = cid
                            u["cluster_size"] = c_size
                            u["cluster_score"] = round(c_score, 3)
                            u["gender_probs"] = {"pf": round(pf, 3), "pm": round(pm, 3), "pc": round(pc, 3), "fr": round(fr, 3)}
                            counts[g] += 1
                        return counts, len(clusters_seen)

                    counts, n_clus = await asyncio.to_thread(_refine_all)
                    print(f"[Neural Speaker Gender v3 ({base_url[:28]})] male={counts['male']} female={counts['female']} unknown={counts['unknown']} clusters={n_clus}")
                    return True
        except Exception as ne:
            print(f"[Neural Speaker Gender skip {base_url[:28]}]: {type(ne).__name__}: {ne}")
            continue
    return False


async def detect_utterances_speaker_gender(
    audio_path: Path,
    utterances: List[Dict[str, Any]],
    block_start: float,
) -> None:
    if not utterances or not audio_path.exists():
        return
    try:
        if await _detect_gender_via_neural_nodes(audio_path, utterances, block_start):
            return

        pcm = await _extract_bandpass_4k_pcm(audio_path)
        if not pcm:
            return

        def _classify_all():
            counts = {"male": 0, "female": 0, "unknown": 0}
            for u in utterances:
                rel_s = max(0.0, float(u.get("start", block_start)) - block_start)
                rel_e = max(rel_s + 0.12, float(u.get("end", rel_s + 0.12)) - block_start)
                med = _yin_median_f0_from_pcm(pcm, 4000, rel_s, rel_e)
                if med is None:
                    g = "unknown"
                elif med < 155.0:
                    g = "male"
                elif med > 195.0:
                    g = "female"
                else:
                    g = "unknown"
                u["speaker_gender"] = g
                u["gender_strong"] = ""
                if med is not None:
                    u["speaker_f0"] = round(med, 1)
                counts[g] += 1
            return counts

        counts = await asyncio.to_thread(_classify_all)
        print(f"[Acoustic Speaker Gender Fallback] male={counts['male']} female={counts['female']} unknown={counts['unknown']}")
    except Exception as e:
        print(f"[Acoustic Speaker Gender Warn]: {e}")


def enforce_burmese_speaker_pronouns(text: str, speaker_gender: str, settings: Dict[str, Any]) -> str:
    t = (text or "").strip()
    if not t or not _is_burmese_target(settings.get("target_lang", "မြန်မာ (Myanmar)")):
        return t
    tool = settings.get("tool", "recap")
    mode = "original" if tool == "subtitle" else settings.get("recap_mode", "original")
    if mode != "original":
        return t

    g = (speaker_gender or "unknown").lower()
    if g == "male":
        t = t.replace("ကျွန်မရဲ့", "ကျွန်တော့်")
        t = t.replace("ကျွန်မ", "ကျွန်တော်")
        t = t.replace("ကျမရဲ့", "ကျွန်တော့်")
        t = re.sub(r"(?<![က-အ္])ကျမ(?!ယ်|လား|လဲ|ဘူး|သေး|နေ|တော့|မှာ|ပါ|ပေ)", "ကျွန်တော်", t)
        t = re.sub(r"(?<![က-အ္ာါိီုူေဲ])ရှင့်", "မင်းရဲ့", t)
        t = re.sub(r"(?<![က-အ္ာါိီုူေဲ])ရှင်(?=တို့|က|ကို|နဲ့|မှာ|ပဲ|လား)", "ခင်ဗျား", t)
    elif g == "female":
        t = t.replace("ကျွန်တော့်ရဲ့", "ကျွန်မရဲ့")
        t = t.replace("ကျွန်တော့်", "ကျွန်မရဲ့")
        t = t.replace("ကျွန်တော်", "ကျွန်မ")
    return t


def _merge_choppy_utterances(utts: List[Dict[str, Any]], max_span: float = 6.0, max_gap: float = 0.45) -> List[Dict[str, Any]]:
    if not utts:
        return []
    merged: List[Dict[str, Any]] = [dict(utts[0])]
    for u in utts[1:]:
        prev = merged[-1]
        gap = float(u["start"]) - float(prev["end"])
        span = float(u["end"]) - float(prev["start"])
        same_gender = (prev.get("speaker_gender") == u.get("speaker_gender")) or ("unknown" in (prev.get("speaker_gender", "unknown"), u.get("speaker_gender", "unknown")))
        prev_short = (float(prev["end"]) - float(prev["start"])) < 2.8
        if same_gender and gap <= max_gap and span <= max_span and (prev_short or gap <= 0.25):
            prev["end"] = u["end"]
            prev["text"] = (prev["text"].rstrip() + " " + u["text"].lstrip()).strip()
            if prev.get("speaker_gender") == "unknown":
                prev["speaker_gender"] = u.get("speaker_gender", "unknown")
        else:
            merged.append(dict(u))
    return merged


def pack_block_into_render_chunks(
    utterances: List[Dict[str, Any]],
    block_start: float,
    block_end: float,
    target_chunk_sec: float = RENDER_CHUNK_TARGET_SEC,
) -> List[Dict[str, Any]]:
    clean_utts = []
    for u in utterances:
        txt = re.sub(r"\s+", " ", (u.get("text") or "").strip())
        if not txt:
            continue
        s = max(block_start, min(block_end, float(u.get("start", block_start))))
        e = max(s + 0.14, min(block_end, float(u.get("end", s + 0.14))))
        clean_utts.append({"start": s, "end": e, "text": txt, "speaker_gender": u.get("speaker_gender", "unknown")})
    clean_utts.sort(key=lambda x: (x["start"], x["end"]))

    # Pro Dubbing Tail/Lead Pad: မူရင်းစကားအမြီး မပေါက်စေရန် Speech ဘောင်ချဲ့ပေးခြင်း
    for idx_u, u in enumerate(clean_utts):
        prev_e = clean_utts[idx_u - 1]["end"] if idx_u > 0 else block_start
        next_s = clean_utts[idx_u + 1]["start"] if idx_u + 1 < len(clean_utts) else block_end
        new_s = max(prev_e, block_start, u["start"] - 0.08)
        new_e = max(u["end"], min(next_s, block_end, u["end"] + 0.35))
        u["start"] = round(min(new_s, new_e), 3)
        u["end"] = round(min(block_end, max(u["start"] + 0.14, new_e)), 3)

    sub_segments: List[Dict[str, Any]] = []
    cursor = block_start

    def _add_silent_span(s0: float, s1: float):
        t = s0
        while t < s1:
            nxt = min(t + target_chunk_sec, s1)
            if nxt - t >= 0.08:
                sub_segments.append({
                    "type": "silent",
                    "start": round(t, 3),
                    "end": round(nxt, 3),
                    "src_text": "",
                    "utt_id": None,
                })
            elif sub_segments:
                sub_segments[-1]["end"] = round(nxt, 3)
            t = nxt

    for u in clean_utts:
        s = max(cursor, u["start"])
        e = max(s + 0.12, min(block_end, u["end"]))
        if s - cursor >= 0.70:
            _add_silent_span(cursor, s)
        else:
            if sub_segments and s > cursor:
                sub_segments[-1]["end"] = round(s, 3)
            else:
                s = cursor

        if e - s >= 0.12:
            sub_segments.append({
                "type": "speech",
                "start": round(s, 3),
                "end": round(e, 3),
                "src_text": u["text"],
                "speaker_gender": u.get("speaker_gender", "unknown"),
                "utt_id": -1,
            })
            cursor = e

    if block_end - cursor >= 0.10:
        _add_silent_span(cursor, block_end)
    elif sub_segments and block_end > cursor:
        sub_segments[-1]["end"] = round(block_end, 3)

    if not sub_segments:
        _add_silent_span(block_start, block_end)

    render_chunks: List[Dict[str, Any]] = []
    cur_subs: List[Dict[str, Any]] = []
    cur_start = sub_segments[0]["start"]

    for sub in sub_segments:
        sub_end = sub["end"]
        would_dur = sub_end - cur_start
        cur_dur = (cur_subs[-1]["end"] - cur_start) if cur_subs else 0.0
        if cur_subs and ((would_dur > target_chunk_sec + 2.0 and cur_dur >= 4.0) or len(cur_subs) >= 16):
            render_chunks.append({
                "chunk_index": 0,
                "start": round(cur_start, 3),
                "end": round(cur_subs[-1]["end"], 3),
                "sub_segments": cur_subs,
            })
            cur_subs = [sub]
            cur_start = sub["start"]
        else:
            cur_subs.append(sub)

    if cur_subs:
        render_chunks.append({
            "chunk_index": 0,
            "start": round(cur_start, 3),
            "end": round(cur_subs[-1]["end"], 3),
            "sub_segments": cur_subs,
        })

    return render_chunks


def build_silent_render_chunks(total_dur: float, target_chunk_sec: float = RENDER_CHUNK_TARGET_SEC) -> List[Dict[str, Any]]:
    chunks = []
    t = 0.0
    idx = 0
    while t < total_dur:
        nxt = min(t + target_chunk_sec, total_dur)
        if nxt - t >= 0.35 or not chunks:
            chunks.append({
                "chunk_index": idx,
                "start": round(t, 3),
                "end": round(nxt, 3),
                "sub_segments": [{
                    "type": "silent",
                    "start": round(t, 3),
                    "end": round(nxt, 3),
                    "src_text": "",
                    "utt_id": None,
                }],
            })
            idx += 1
        else:
            chunks[-1]["end"] = round(nxt, 3)
            chunks[-1]["sub_segments"][-1]["end"] = round(nxt, 3)
        t = nxt
    return chunks


async def transcribe_video_5min_blocks_groq(
    video_path: Path,
    total_dur: float,
    chunks_dir: Path,
    groq_keys: List[str],
    gemini_keys: Optional[List[str]] = None,
    on_block_done: Optional[Callable[[int, int], None]] = None,
) -> tuple[List[List[Dict[str, Any]]], List[List[Dict[str, Any]]], int]:
    """Smart 5-Minute Parallel Groq Word-Level STT Pool (Millisecond-Accurate Hybrid Seek)"""
    num_blocks = compute_smart_5min_block_count(total_dur)
    block_span = total_dur / num_blocks

    unique_groq = list(dict.fromkeys(k.strip() for k in (groq_keys or []) if (k or "").strip()))
    random.shuffle(unique_groq)
    clean_gemini = list(dict.fromkeys(k.strip() for k in (gemini_keys or []) if (k or "").strip()))

    key_capacity = len(unique_groq) if unique_groq else (len(clean_gemini) or 1)
    num_workers = max(1, min(key_capacity, num_blocks, MAX_DYNAMIC_KEY_WORKERS))
    print(
        f"[Groq Smart-5m Word-STT Pool] {total_dur/60:.1f}m -> {num_blocks} Blocks "
        f"(~{block_span/60:.1f}m each) | Groq Keys {len(unique_groq)} ခု -> Worker {num_workers} ခု Parallel"
    )

    stt_queue: asyncio.Queue = asyncio.Queue()
    for i in range(num_blocks):
        b_start = round(i * block_span, 3)
        b_end = round(total_dur if i == num_blocks - 1 else (i + 1) * block_span, 3)
        await stt_queue.put((i, b_start, b_end))

    extract_sem = asyncio.Semaphore(MAX_AUDIO_EXTRACT_CONCURRENT)
    block_chunk_results: Dict[int, List[Dict[str, Any]]] = {}
    abort_err: Optional[Exception] = None
    stt_done_count = 0
    stt_lock = asyncio.Lock()

    async def _stt_worker():
        nonlocal abort_err, stt_done_count
        while abort_err is None:
            try:
                b_idx, b_start, b_end = stt_queue.get_nowait()
            except asyncio.QueueEmpty:
                break

            dur = max(0.35, round(b_end - b_start, 3))
            mp3_path = chunks_dir / f"stt_block_{b_idx}.mp3"
            try:
                async with extract_sem:
                    # Millisecond-Accurate Hybrid Seek (Block 2, 3, 4... Timestamp လုံးဝမလွဲစေရန်)
                    pre_seek = max(0.0, round(b_start - 2.0, 3))
                    fine_seek = round(b_start - pre_seek, 3)
                    ff_cmd = ["ffmpeg", "-y", "-threads", "1"]
                    if pre_seek > 0.0:
                        ff_cmd += ["-ss", f"{pre_seek:.3f}"]
                    ff_cmd += ["-i", str(video_path)]
                    if fine_seek > 0.0:
                        ff_cmd += ["-ss", f"{fine_seek:.3f}"]
                    ff_cmd += [
                        "-t", f"{dur:.3f}",
                        "-vn", "-ac", "1", "-ar", "16000",
                        "-c:a", "libmp3lame", "-b:a", "48k",
                        str(mp3_path),
                    ]
                    code, _, err = await run_cmd(ff_cmd)
                    if code != 0 or not mp3_path.exists() or mp3_path.stat().st_size < 100:
                        raise RuntimeError(f"STT_EXTRACT Block {b_idx + 1}/{num_blocks}: {err[-160:]}")

                utts = await groq_stt_block_verbose(
                    str(mp3_path), b_idx, num_blocks, b_start, b_end, unique_groq, clean_gemini
                )
                await detect_utterances_speaker_gender(mp3_path, utts, b_start)
                utts = _merge_choppy_utterances(utts)
                block_chunk_results[b_idx] = pack_block_into_render_chunks(
                    utts, b_start, b_end, target_chunk_sec=RENDER_CHUNK_TARGET_SEC
                )
                async with stt_lock:
                    stt_done_count += 1
                    if on_block_done:
                        on_block_done(stt_done_count, num_blocks)
            except Exception as exc:
                abort_err = exc
                break
            finally:
                mp3_path.unlink(missing_ok=True)
                stt_queue.task_done()

    await asyncio.gather(*(_stt_worker() for _ in range(num_workers)))
    if abort_err is not None:
        raise abort_err

    block_render_chunks: List[List[Dict[str, Any]]] = []
    block_utterances: List[List[Dict[str, Any]]] = []
    global_chunk_idx = 0
    global_utt_id = 0

    for b_idx in range(num_blocks):
        r_chunks = block_chunk_results.get(b_idx, [])
        b_utts: List[Dict[str, Any]] = []
        for rc in r_chunks:
            rc["chunk_index"] = global_chunk_idx
            rc["block_idx"] = b_idx
            global_chunk_idx += 1
            for sub in rc["sub_segments"]:
                if sub["type"] == "speech" and (sub.get("src_text") or "").strip():
                    sub["utt_id"] = global_utt_id
                    b_utts.append(sub)
                    global_utt_id += 1
        block_render_chunks.append(r_chunks)
        block_utterances.append(b_utts)

    return block_render_chunks, block_utterances, global_chunk_idx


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


def write_timeline_ass_subtitle(
    ass_path: Path,
    timeline: List[Dict[str, Any]],
    tw: int,
    th: int,
    settings: Dict[str, Any],
) -> bool:
    sub_opacity = max(0.3, min(1.0, float(settings.get("sub_opacity", 1.0))))
    alpha_hex = f"{int(round((1.0 - sub_opacity) * 255)):02X}"
    primary_col = "&H" + alpha_hex + hex_to_ass_color(settings.get("caption_color", "#eab308"))[4:]
    stroke = settings.get("stroke_color", "#000000")
    outline_col = "&H00000000" if stroke == "none" else ("&H" + alpha_hex + hex_to_ass_color(stroke)[4:])
    outline_size = 0 if stroke == "none" else 2.6
    bg_raw = str(settings.get("sub_bg_color", "transparent")).lower()
    if "14,24,56" in bg_raw:
        border_style, back_col = 3, "&H4038180E"
    elif "0,0,0" in bg_raw:
        border_style, back_col = 3, "&H70000000"
    else:
        border_style, back_col = 1, "&H80000000"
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

    events: List[str] = []
    for sub in timeline:
        txt = (sub.get("text") or "").strip()
        if not txt:
            continue
        phrases = split_burmese_single_line_phrases(txt, max_chars=max_chars)
        if not phrases:
            continue
        out_start = float(sub.get("out_start", 0.0))
        sub_dur = max(0.2, float(sub.get("sub_dur", sub.get("target_dur", 1.0))))
        total_chars = sum(max(1, len(p)) for p in phrases)
        cur_t = out_start
        seg_end = out_start + sub_dur
        for i, phrase in enumerate(phrases):
            end_t = seg_end if i == len(phrases) - 1 else min(seg_end, cur_t + sub_dur * (max(1, len(phrase)) / total_chars))
            safe_phrase = phrase.replace("{", "(").replace("}", ")")
            events.append(f"Dialogue: 0,{fmt_ass_t(cur_t)},{fmt_ass_t(end_t)},Default,,0,0,0,,{pos_tag}{safe_phrase}")
            cur_t = end_t

    if not events:
        return False

    ass_content = f"""[Script Info]
ScriptType: v4.00+
PlayResX: {tw}
PlayResY: {th}
WrapStyle: 2
ScaledBorderAndShadow: yes

[V4+ Styles]
Format: Name, Fontname, Fontsize, PrimaryColour, SecondaryColour, OutlineColour, BackColour, Bold, Italic, Underline, StrikeOut, ScaleX, ScaleY, Spacing, Angle, BorderStyle, Outline, Shadow, Alignment, MarginL, MarginR, MarginV, Encoding
Style: Default,Noto Sans Myanmar,{base_font},{primary_col},&H000000FF,{outline_col},{back_col},-1,0,0,0,100,100,0,0,{border_style},{outline_size},1,5,24,24,24,1

[Events]
Format: Layer, Start, End, Style, Name, MarginL, MarginR, MarginV, Effect, Text
""" + "\n".join(events) + "\n"
    ass_path.write_text(ass_content, encoding="utf-8")
    return True


def _is_burmese_target(target_lang: str) -> bool:
    tl = (target_lang or "").lower()
    return ("မြန်မာ" in (target_lang or "")) or ("myanmar" in tl) or ("burmese" in tl)


async def extract_character_glossary(
    block_utterances: List[List[Dict[str, Any]]],
    target_lang: str,
    gemini_keys: List[str],
) -> str:
    clean_keys = [k.strip() for k in (gemini_keys or []) if (k or "").strip()]
    if not clean_keys:
        return ""

    samples: List[str] = []
    for b_utts in block_utterances:
        step = max(1, len(b_utts) // 10)
        for u in b_utts[::step][:10]:
            t = (u.get("src_text") or "").strip()
            if t:
                samples.append(t)
    if not samples:
        return ""

    sample_text = "\n".join(samples[:45])[:3500]
    prompt = (
        f"Extract the recurring character names, places, and key story terms from this video transcript "
        f"and give ONE consistent natural pronunciation/translation in {target_lang} for each.\n"
        "Output ONLY up to 15 lines in format: OriginalName = ConsistentTargetSpelling\n"
        "Do NOT add explanations, headers, or extra text.\n\n"
        f"TRANSCRIPT SAMPLE:\n{sample_text}"
    )

    payload = {
        "contents": [{"parts": [{"text": prompt}]}],
        "generationConfig": {"temperature": 0.1, "maxOutputTokens": 512},
    }
    async with httpx.AsyncClient(timeout=18.0) as client:
        for gk in clean_keys[:3]:
            try:
                url = f"https://generativelanguage.googleapis.com/v1beta/models/gemini-2.5-flash-lite:generateContent?key={gk}"
                resp = await client.post(url, json=payload, headers={"Content-Type": "application/json"})
                if resp.status_code == 200:
                    raw = resp.json().get("candidates", [{}])[0].get("content", {}).get("parts", [{}])[0].get("text", "").strip()
                    lines = [ln.strip() for ln in raw.splitlines() if "=" in ln and len(ln.strip()) <= 80][:15]
                    if lines:
                        glossary = "\n".join(lines)
                        print(f"[Glossary Ready] {len(lines)} terms extracted for consistent names")
                        return glossary
            except Exception:
                continue
    return ""


def _build_translation_prompts(
    items: List[Dict[str, Any]],
    prev_context: List[str],
    settings: Dict[str, Any],
    for_structured_json: bool = False,
    glossary_text: str = "",
    retry_hint: str = "",
) -> tuple[str, str, float]:
    target_lang = settings.get("target_lang", "မြန်မာ (Myanmar)")
    tool = settings.get("tool", "recap")
    mode = "original" if tool == "subtitle" else settings.get("recap_mode", "original")
    is_mm = _is_burmese_target(target_lang)

    if is_mm:
        style_block = (
            "STRICT SPOKEN MYANMAR DUBBING RULES:\n"
            "- Write 100% natural, accurate, vivid spoken Burmese in Myanmar Unicode script (က-အ) like a real Myanmar voice actor dubbing a video.\n"
            "- ACCURATE MEANING FIRST: Translate everyday verbs and idioms faithfully. NEVER invent unrelated words or places like ရန်ကုန် or လက်ယာ.\n"
            "- LIP-SYNC DURATION MATCH: Match the exact duration in seconds shown on each line (~5 to 6 Burmese syllables per second). Keep short lines punchy and concise so dubbed speech matches the video frame-for-frame.\n"
            "- Translate EVERY single line faithfully to its OWN input meaning. NEVER copy or repeat a previous line's translation onto another ID.\n"
            "- STRICT SPEAKER GENDER & NATURAL SPOKEN BURMESE PRONOUNS:\n"
            "  * Use [SPEAKER: MALE] / [SPEAKER: FEMALE] tags and story context for EVERY line.\n"
            "  * MALE speaker: ALWAYS use male/natural spoken pronouns (ကျွန်တော်, ငါ, မင်း, ခင်ဗျား, ကွာ, ဗျာ). NEVER use ကျွန်မ or ရှင် for a male character!\n"
            "  * FEMALE speaker: Use female/natural spoken pronouns (ကျွန်မ, ငါ, နင်, ရှင်). NEVER use ကျွန်တော် or ဗျာ for a female character!\n"
            "  * For friends, arguments, action, or casual scenes, prefer natural ငါ / မင်း / နင် instead of stiff repeated ကျွန်တော် / ကျွန်မ.\n"
            "  * When SPEAKER tag is missing, infer gender from PREVIOUS CONTEXT or use neutral ငါ ? NEVER default blindly to ကျွန်မ.\n"
            "- ABSOLUTELY ZERO ENGLISH / LATIN WORDS: Transliterate ALL character names, places, and titles into Myanmar Unicode script (e.g., Blanca -> ဘလန်ကာ, Fahai -> ဖာဟိုင်း, Xu Xian -> ရှူရှန်, Green Snake -> မြွေစိမ်း, Sheriff Lee -> ရှဲရစ်လီ). NEVER output English sentences or English words.\n"
            "- NEVER use literary/bookish Burmese words (NO သည်, ၏, ၌, ၍, သော, မှ, မည်, ဖြစ်သည်, လိမ့်မည်, သော်လည်း).\n"
            "- ALWAYS use natural colloquial endings/connectors (တယ်, နေတယ်, တာပါ, ပေါ့, လေ, မယ်, သွားပြီ, လိုက်တယ်, က, မှာ, နဲ့, ဒါပေမဲ့, အဲ့ဒါကြောင့်).\n"
            "- NEVER repeat the same phrase twice inside a line or across multiple lines.\n\n"
            "GOOD EXAMPLES:\n"
            + (
                "[0 | 4.5s] Input: He realized the door was locked from the outside and panicked.\n"
                "Output: တံခါးက အပြင်ကနေ သော့ခတ်ထားမှန်း သိသွားတော့ သူ တော်တော်လေး ခြေမကိုင်မိလက်မကိုင်မိ ဖြစ်သွားတယ်\n"
                "[1 | 2.0s] Input: Nobody believed him at first.\n"
                "Output: အစတုန်းကတော့ ဘယ်သူမှ မယုံကြဘူးပေါ့\n"
                if mode == "own"
                else
                "[0 | 2.0s] Input: Wait a second, why didn't you tell me earlier?\n"
                "Output: ခဏနေဦး၊ ဘာလို့ စောစောက မပြောတာလဲ\n"
                "[1 | 1.5s] Input: Stop! You can't touch that.\n"
                "Output: ရပ်လိုက်၊ အဲ့ဒါကို မထိနဲ့\n"
            )
        )
    else:
        style_block = (
            f"STRICT HUMAN-LIKE SPOKEN {target_lang} DUBBING RULES:\n"
            f"- Sound 100% like a native voice actor speaking naturally in everyday {target_lang} — NEVER textbook, stiff, or literal machine translation.\n"
            "- Use natural colloquial phrasing, contractions, everyday particles, and authentic local idioms that match the speaker's emotion and pacing.\n"
            "- LIP-SYNC DURATION MATCH: Match the exact duration in seconds shown on each line so dubbed speech fits tightly with lip movement and scene cuts.\n"
            "- Translate EVERY line faithfully to its own input meaning. NEVER repeat phrases or copy outputs across IDs.\n"
        )

    if is_mm:
        style_block += (
            "\nACOUSTIC SPEAKER TAG RULE (MANDATORY — NEVER VIOLATE):\n"
            "- Every line with [SPEAKER: MALE] is spoken by a MAN -> ALWAYS use ကျွန်တော် / ကျွန်တော့် or ငါ / ငါ့. NEVER write ကျွန်မ or ကျမ.\n"
            "- Every line with [SPEAKER: FEMALE] is spoken by a WOMAN -> ALWAYS use ကျွန်မ / ကျွန်မရဲ့ or ငါ / ငါ့. NEVER write ကျွန်တော်.\n"
            "- If speaker gender is unknown, track character gender from dialogue/glossary; NEVER blindly guess ကျွန်မ — omit pronoun naturally or use ကျွန်တော်/ငါ.\n"
            "- NEVER translate 'Mr. Name' as 'Name ခင်ဗျား' — ALWAYS write 'မစ္စတာ + Name' (e.g., Mr. Chandler -> မစ္စတာချန်ဒလာ).\n"
        )

    if is_mm:
        style_block += (
            "- FLOWING PROSODY RULE: Write each Burmese sentence smoothly with natural phrasing — do NOT put spaces after every single word (only put spaces or ၊ at natural breathing pauses) so TTS speaks smoothly without choppy pauses.\n"
        )

    role_line = (
        f"You are a captivating Movie Recap storyteller narrating smoothly in natural 3rd-person spoken {target_lang}."
        if mode == "own"
        else f"You are an expert film dubbing scriptwriter translating dialogue into lip-sync ready everyday spoken {target_lang}."
    )

    glossary_block = (
        f"\nCHARACTER & TERM GLOSSARY (ALWAYS USE THESE EXACT SPELLINGS):\n{glossary_text}\n"
        if glossary_text
        else ""
    )

    retry_block = (
        f"\nCRITICAL CORRECTION FOR THIS RETRY:\n{retry_hint}\n"
        "Re-translate every listed line fresh from scratch, strictly matching its exact input meaning with ZERO repetition or hallucinated words.\n"
        if retry_hint
        else ""
    )

    is_multi = str(settings.get("voice_mode") or "single").strip().lower() == "multi"
    if for_structured_json:
        if is_multi:
            fmt_block = (
                "Return ONLY a JSON array of objects with exact keys 'id' (integer), 'gender' (string: 'M' for male speaker or 'F' for female speaker), and 'text' (string). "
                "Determine 'gender' using SPEAKER/AUDIO_HINT tags, SPK# voice cluster IDs, and story dialogue continuity "
                "(IMPORTANT: shouting men or 1-word exclamations can have UNCERTAIN or noisy audio hints — keep the same character's M/F consistent across their dialogue). "
                "Include EVERY input ID exactly once. Do NOT translate the PREVIOUS CONTEXT lines."
            )
        else:
            fmt_block = (
                "Return ONLY a JSON array of objects with exact keys 'id' (integer) and 'text' (string). "
                "Include EVERY input ID exactly once. Do NOT translate the PREVIOUS CONTEXT lines."
            )
    else:
        if is_multi:
            fmt_block = (
                "OUTPUT FORMAT (STRICT — NO JSON, NO MARKDOWN, NO EXPLANATION):\n"
                "Output ONLY one line per item in this exact format:\n"
                "[ID|M] translated spoken text   (when spoken by a MALE character)\n"
                "[ID|F] translated spoken text   (when spoken by a FEMALE character)\n"
                "Use SPEAKER/AUDIO_HINT tags, SPK# cluster IDs, and dialogue flow to choose M or F accurately "
                "(IMPORTANT: shouting men or 1-word shouts may show UNCERTAIN — infer their true gender from the ongoing dialogue/character). "
                "Keep EVERY ID number identical to input. Do NOT translate the PREVIOUS CONTEXT lines."
            )
        else:
            fmt_block = (
                "OUTPUT FORMAT (STRICT — NO JSON, NO MARKDOWN, NO EXPLANATION):\n"
                "Output ONLY one line per item in this exact format:\n"
                "[ID] translated spoken text\n"
                "Keep EVERY [ID] number identical to input. Do NOT translate the PREVIOUS CONTEXT lines."
            )

    sys_p = f"{role_line}\n\n{style_block}{glossary_block}{retry_block}\n{fmt_block}"

    lines = []
    if prev_context:
        lines.append("PREVIOUS CONTEXT (FOR STORY CONTINUITY ONLY — DO NOT TRANSLATE):")
        for pc in prev_context[-4:]:
            lines.append(f"- {pc}")
        lines.append("")
    lines.append("LINES TO TRANSLATE:")
    for it in items:
        dur_s = round(float(it.get("dur", 2.5)), 1)
        g_tag = str(it.get("gender", "unknown")).upper()
        strong_g = str(it.get("strong", "")).upper()
        cid = it.get("cid", -1)
        spk_str = f" | SPK#{cid}" if (cid is not None and int(cid) >= 0) else ""
        if strong_g in ("MALE", "FEMALE"):
            g_str = f" | SPEAKER: {strong_g}"
        elif g_tag in ("MALE", "FEMALE"):
            g_str = f" | AUDIO_HINT: {g_tag}" if is_multi else f" | SPEAKER: {g_tag}"
        else:
            g_str = " | SPEAKER: UNCERTAIN" if is_multi else ""
        lines.append(f"[{it['id']} | {dur_s}s{spk_str}{g_str}] {it['text']}")

    temp = 0.25 if mode == "own" else 0.15
    return sys_p, "\n".join(lines), temp


def _normalize_for_dup(text: str) -> str:
    return re.sub(r"[\s။၊,.!?\"'()\[\]—–-]+", "", (text or "").strip().lower())


def _has_unprompted_mm_hallucination(src_text: str, trans_text: str) -> Optional[str]:
    low_src = (src_text or "").lower()
    for bad_mm, allowed_src_words in _HALLUCINATED_MM_PLACES:
        if bad_mm in (trans_text or ""):
            if not any(w in low_src for w in allowed_src_words):
                return bad_mm
    return None


def _is_corrupted_translation(
    src_text: str,
    trans_text: str,
    target_lang: str = "မြန်မာ (Myanmar)",
    dur_sec: float = 10.0,
) -> bool:
    t = re.sub(r"\s+", " ", (trans_text or "").strip())
    if not t:
        return True

    src_len = max(12, len((src_text or "").strip()))
    max_allowed = max(200, int(src_len * 4.2), int(max(3.0, dur_sec) * 26))
    if len(t) > max_allowed:
        return True

    if _is_burmese_target(target_lang) and _has_unprompted_mm_hallucination(src_text, t):
        return True

    compact = _normalize_for_dup(t)
    if re.search(r"(.{14,45}?)\1{2,}", compact):
        return True
    if re.search(r"(.{4,9}?)\1{2,}", compact) or re.search(r"(.{2,30}?)\1{3,}", compact):
        return True
    if len(compact) >= 30:
        counts: Dict[str, int] = {}
        for i in range(0, len(compact) - 9, 3):
            gram = compact[i:i + 10]
            counts[gram] = counts.get(gram, 0) + 1
            if counts[gram] >= 3:
                return True

    if _is_burmese_target(target_lang) and len(compact) >= 6:
        mm_chars = len(re.findall(r"[\u1000-\u109F]", compact))
        latin_words = re.findall(r"[A-Za-z]{2,}", t)
        if len(latin_words) >= 3:
            return True
        if (mm_chars / len(compact)) < 0.45:
            return True

    return False


def _validate_translation_batch(
    raw_parsed: Dict[int, str],
    todo: List[Dict[str, Any]],
    target_lang: str,
    glossary_text: str = "",
) -> tuple[Dict[int, str], int, str]:
    src_by_id = {it["id"]: it["text"] for it in todo}
    dur_by_id = {it["id"]: float(it.get("dur", 10.0)) for it in todo}
    is_mm = _is_burmese_target(target_lang)

    if is_mm:
        for cid, txt in raw_parsed.items():
            bad_place = _has_unprompted_mm_hallucination(src_by_id.get(cid, ""), txt)
            if bad_place:
                print(f"[Poisoned Page Guard Rejected] ID [{cid}] hallucinated '{bad_place}'")
                return {}, len(todo), f"POISONED_HALLUCINATION({bad_place})"

    line_valid: Dict[int, str] = {}
    bad_count = 0

    for cid, txt in raw_parsed.items():
        if _is_corrupted_translation(src_by_id.get(cid, ""), txt, target_lang, dur_by_id.get(cid, 10.0)):
            bad_count += 1
            print(f"[Line Guard Rejected] ID [{cid}]: {txt[:70]}...")
        else:
            line_valid[cid] = txt

    if not line_valid:
        return {}, max(1, bad_count), "EMPTY_OR_ALL_BAD"

    norm_to_ids: Dict[str, List[int]] = {}
    for cid, txt in line_valid.items():
        nv = _normalize_for_dup(txt)
        if len(nv) >= 8:
            norm_to_ids.setdefault(nv, []).append(cid)

    dup_bad_ids: set = set()
    for nv, cids in norm_to_ids.items():
        if len(cids) >= 2:
            distinct_srcs = {_normalize_for_dup(src_by_id.get(c, "")) for c in cids}
            if len(distinct_srcs) >= 2:
                dup_bad_ids.update(cids)

    if is_mm and len(line_valid) >= 3:
        glossary_mm = "".join(re.findall(r"[\u1000-\u109F]+", glossary_text or ""))

        def _is_exempt_stem(stem: str) -> bool:
            if glossary_mm and stem in glossary_mm:
                return True
            return any((g in stem) or (stem in g) for g in _COMMON_MM_GRAMMAR_STEMS)

        gram14_line_hits: Counter = Counter()
        for cid, txt in line_valid.items():
            mm_only = "".join(re.findall(r"[\u1000-\u109F]+", txt))
            if len(mm_only) >= 14:
                seen14 = {mm_only[i:i + 14] for i in range(0, len(mm_only) - 13)}
                for g in seen14:
                    if not _is_exempt_stem(g):
                        gram14_line_hits[g] += 1

        if gram14_line_hits and len(line_valid) >= 5:
            top14, cnt14 = gram14_line_hits.most_common(1)[0]
            if cnt14 >= 4 and cnt14 >= max(4, math.ceil(len(line_valid) * 0.65)):
                print(f"[Batch Stem-14 Loop Rejected] '{top14}' appeared in {cnt14}/{len(line_valid)} lines")
                return {}, len(todo), f"BATCH_STEM14_LOOP({top14}:{cnt14}/{len(line_valid)})"

    if dup_bad_ids:
        print(f"[Cross-Line Dup Guard Rejected] {len(dup_bad_ids)} duplicate lines across different source inputs")
        if len(dup_bad_ids) >= 3 or len(dup_bad_ids) >= max(2, len(line_valid) // 3):
            return {}, len(todo), f"BATCH_LOOP_DUPLICATES({len(dup_bad_ids)})"
        for cid in dup_bad_ids:
            line_valid.pop(cid, None)
            bad_count += 1

    if not line_valid or (bad_count >= 4 and len(line_valid) < max(2, len(todo) // 3)):
        return {}, bad_count, f"HIGH_REJECT_RATE({bad_count}/{len(todo)})"

    return line_valid, bad_count, "OK"


def _sanitize_tts_text(src_text: str, trans_text: str, dur_sec: float = 10.0) -> str:
    t = re.sub(r"\s+", " ", (trans_text or "").strip())
    if not t:
        return ""
    t = re.sub(r"(.{10,45}?)[။၊,.\s]*\1+", r"\1", t).strip()
    t = re.sub(r"(.{4,30}?)\s*(?:\1\s*){2,}", r"\1 ", t).strip()
    max_len = max(200, int(max(12, len((src_text or "").strip())) * 4.2), int(max(3.0, dur_sec) * 26))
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
    temperature: float = 0.20,
) -> str:
    endpoint = _normalize_chat_endpoint(base_url).replace("chat.b.ai", "api.b.ai")
    headers = {
        "Authorization": f"Bearer {api_key}",
        "Content-Type": "application/json",
        "Accept": "application/json",
        "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/129.0.0.0 Safari/537.36",
        "Connection": "close",
    }
    payload = {
        "model": model,
        "messages": messages,
        "temperature": temperature,
        "max_tokens": 2048,
    }
    async with httpx.AsyncClient(timeout=45.0, http1=True) as client:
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
    glossary_text: str = "",
) -> Dict[int, str]:
    global _GEMINI_BACKUP_RR
    clean_keys = [k.strip() for k in (gemini_keys or []) if (k or "").strip()]
    if not clean_keys:
        raise RuntimeError("GEMINI_BACKUP_NO_KEYS")

    start_idx = _GEMINI_BACKUP_RR % len(clean_keys)
    _GEMINI_BACKUP_RR += 1
    ordered_keys = [clean_keys[(start_idx + i) % len(clean_keys)] for i in range(len(clean_keys))]

    sys_p, user_msg, temp = _build_translation_prompts(
        items, prev_context, settings, for_structured_json=True, glossary_text=glossary_text
    )
    valid_ids = {it["id"] for it in items}
    target_lang = settings.get("target_lang", "မြန်မာ (Myanmar)")

    payload = {
        "systemInstruction": {"parts": [{"text": sys_p}]},
        "contents": [{"parts": [{"text": user_msg}]}],
        "generationConfig": {
            "temperature": min(0.20, temp),
            "maxOutputTokens": 4096,
            "responseMimeType": "application/json",
            "responseSchema": {
                "type": "ARRAY",
                "items": {
                    "type": "OBJECT",
                    "properties": (
                        {"id": {"type": "INTEGER"}, "gender": {"type": "STRING"}, "text": {"type": "STRING"}}
                        if str(settings.get("voice_mode") or "single").strip().lower() == "multi"
                        else {"id": {"type": "INTEGER"}, "text": {"type": "STRING"}}
                    ),
                    "required": (
                        ["id", "gender", "text"]
                        if str(settings.get("voice_mode") or "single").strip().lower() == "multi"
                        else ["id", "text"]
                    ),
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
                    raw_parsed: Dict[int, str] = {}
                    _item_by_id = {it["id"]: it for it in items}
                    if isinstance(arr, list):
                        for obj in arr:
                            if not isinstance(obj, dict) or "id" not in obj:
                                continue
                            cid = int(obj["id"])
                            txt = re.sub(r"^\s*(?:\[[MF]\]|(?:MALE|FEMALE)\s*[:|])\s*", "", str(obj.get("text") or "").strip(), flags=re.IGNORECASE).strip()
                            if cid in valid_ids and txt:
                                raw_parsed[cid] = txt
                                g_raw = str(obj.get("gender") or "").strip().upper()
                                if g_raw in ("M", "MALE", "F", "FEMALE"):
                                    u_ref = _item_by_id.get(cid, {}).get("_utt")
                                    if isinstance(u_ref, dict):
                                        u_ref["llm_gender"] = "female" if g_raw.startswith("F") else "male"

                    out, bad_cnt, reason = _validate_translation_batch(raw_parsed, items, target_lang, glossary_text=glossary_text)
                    if out:
                        print(f"[Gemini Backup OK] {model_name} Key {ktag} -> {len(out)}/{len(items)} lines (rejected={bad_cnt})")
                        return out
                    last_err = f"Gemini({model_name}) rejected: {reason}"
                except Exception as e:
                    last_err = f"Gemini({model_name}) err: {type(e).__name__}: {str(e)[:120]}"
                    continue

    raise RuntimeError(last_err)


def _parse_id_line_reply_with_gender(raw_reply: str, valid_ids: set) -> tuple[Dict[int, str], Dict[int, str]]:
    no_think = re.sub(r"<think>.*?</think>", "", raw_reply or "", flags=re.DOTALL | re.IGNORECASE)
    clean_reply = re.sub(r"```[a-zA-Z]*\n?", "", no_think).replace("```", "").strip()
    out: Dict[int, str] = {}
    genders: Dict[int, str] = {}
    for line in clean_reply.splitlines():
        m = re.match(r"^\s*(?:[-*\u2022]\s*)?(?:\[\s*(\d+)(?:\s*\|\s*([^\]]*))?\s*\]\s*[:\-|)]?|(\d+)\s*[:\-|)])\s*(.+)$", line)
        if m:
            cid = int(m.group(1) or m.group(3))
            meta = (m.group(2) or "").strip().upper()
            txt = m.group(4).strip().strip('"').strip("'").strip()
            g_found = ""
            if meta in ("M", "MALE") or re.search(r"\bMALE\b|\bM\b", meta):
                g_found = "male"
            elif meta in ("F", "FEMALE") or re.search(r"\bFEMALE\b|\bF\b", meta):
                g_found = "female"
            # Strip any accidental leading [M] / [F] tag inside text
            m_lead = re.match(r"^\[\s*(M|F|MALE|FEMALE)\s*\]\s*[:\-]?\s*(.+)$", txt, flags=re.IGNORECASE)
            if m_lead:
                if not g_found:
                    g_found = "female" if m_lead.group(1).upper().startswith("F") else "male"
                txt = m_lead.group(2).strip()
            if cid in valid_ids and txt:
                out[cid] = txt
                if g_found:
                    genders[cid] = g_found
    if not out:
        for jm in re.finditer(r'"id"\s*:\s*(\d+)[^}\n]{0,90}?"(?:text|translation)"\s*:\s*"([^"\n]+)', clean_reply):
            cid = int(jm.group(1))
            if cid in valid_ids and jm.group(2).strip():
                out[cid] = jm.group(2).strip()
                gm = re.search(r'"gender"\s*:\s*"(M|F|MALE|FEMALE)"', jm.group(0), flags=re.IGNORECASE)
                if gm:
                    genders[cid] = "female" if gm.group(1).upper().startswith("F") else "male"
    return out, genders


def _parse_id_line_reply(raw_reply: str, valid_ids: set) -> Dict[int, str]:
    out, _ = _parse_id_line_reply_with_gender(raw_reply, valid_ids)
    return out


async def translate_items_with_openai_caller(
    items: List[Dict[str, Any]],
    prev_context: List[str],
    settings: Dict[str, Any],
    ai_caller: Callable,
    existing_map: Dict[int, str],
    glossary_text: str = "",
    retry_hint: str = "",
    temp_override: Optional[float] = None,
) -> Dict[int, str]:
    todo = [it for it in items if it["id"] not in existing_map]
    if not todo:
        return {}

    valid_ids = {it["id"] for it in todo}
    target_lang = settings.get("target_lang", "မြန်မာ (Myanmar)")

    sys_p, user_msg, temp = _build_translation_prompts(
        todo,
        prev_context,
        settings,
        for_structured_json=False,
        glossary_text=glossary_text,
        retry_hint=retry_hint,
    )
    use_temp = temp_override if temp_override is not None else temp
    raw_reply = await ai_caller(
        [{"role": "system", "content": sys_p}, {"role": "user", "content": user_msg}],
        temperature=use_temp,
    )
    raw_parsed, raw_genders = _parse_id_line_reply_with_gender(raw_reply, valid_ids)
    if raw_genders:
        _todo_by_id = {it["id"]: it for it in todo}
        for _gid, _gval in raw_genders.items():
            _uref = _todo_by_id.get(_gid, {}).get("_utt")
            if isinstance(_uref, dict):
                _uref["llm_gender"] = _gval
    parsed, bad_count, reason = _validate_translation_batch(raw_parsed, todo, target_lang, glossary_text=glossary_text)
    if not parsed:
        raise RuntimeError(f"QUALITY_REJECTED: {reason} (bad={bad_count})")
    return parsed


def _is_uncertain_gender_utt(u: Dict[str, Any]) -> bool:
    audio_g = str(u.get("speaker_gender") or "unknown").lower()
    llm_g = str(u.get("llm_gender") or "").lower()
    strong_g = str(u.get("gender_strong") or "").lower()
    probs = u.get("gender_probs") or {}
    fr = float(probs.get("fr", 0.5) or 0.5)
    pc = float(probs.get("pc", 0.0) or 0.0)
    adult = float(probs.get("adult", 1.0) or 1.0)
    c_size = int(u.get("cluster_size", 0) or 0)
    dur = max(0.0, float(u.get("end", 0.0)) - float(u.get("start", 0.0)))
    if audio_g not in ("male", "female"):
        return True
    if llm_g in ("male", "female") and llm_g != audio_g:
        return True
    if dur <= 1.65:
        return True
    if c_size <= 1:
        return True
    if 0.18 < fr < 0.86:
        return True
    if pc >= 0.15 or adult < 0.45:
        return True
    if not strong_g:
        return True
    return False


async def audit_uncertain_speakers_multimodal(
    input_path: Path,
    utterances: List[Dict[str, Any]],
    chunks_dir: Path,
    deps: Dict[str, Any],
    settings: Dict[str, Any],
    user_email: str = "",
) -> Dict[str, Any]:
    call_fn = deps.get("call_gender_audit_gemini")
    if not call_fn or not utterances:
        return {"audited": 0}

    candidates = [u for u in utterances if _is_uncertain_gender_utt(u)]
    if not candidates:
        return {"audited": 0}

    import base64, wave
    audit_dir = chunks_dir / "gender_audit"
    audit_dir.mkdir(parents=True, exist_ok=True)
    user_keys = [str(k).strip() for k in (settings.get("user_gemini_keys") or []) if isinstance(k, str) and str(k).strip()]

    BATCH_SIZE = 8
    total_applied = 0
    need_user_key = False
    last_audit_err = ""
    utt_map = {int(u["utt_id"]): u for u in utterances}

    for b_start in range(0, len(candidates), BATCH_SIZE):
        batch = candidates[b_start:b_start + BATCH_SIZE]
        reel_pcm = bytearray()
        silence_bytes = b"\x00" * (16000 * 2 * 4 // 10)
        cursor_sec = 0.0
        manifest_lines = []
        image_parts = []

        for u in batch:
            uid = int(u["utt_id"])
            st = max(0.0, float(u.get("start", 0.0)))
            en = max(st + 0.25, float(u.get("end", st + 0.5)))
            clip_s = max(0.0, st - 0.20)
            clip_dur = min(6.0, (en - st) + 0.40)
            mid_t = (st + en) / 2.0

            seg_wav = audit_dir / f"seg_{uid}.wav"
            seg_jpg = audit_dir / f"frm_{uid}.jpg"

            proc_a = await asyncio.create_subprocess_exec(
                "ffmpeg", "-y", "-ss", f"{clip_s:.3f}", "-t", f"{clip_dur:.3f}",
                "-i", str(input_path), "-vn", "-ac", "1", "-ar", "16000", "-f", "wav", str(seg_wav),
                stdout=asyncio.subprocess.DEVNULL, stderr=asyncio.subprocess.DEVNULL,
            )
            proc_v = await asyncio.create_subprocess_exec(
                "ffmpeg", "-y", "-ss", f"{mid_t:.3f}", "-i", str(input_path),
                "-frames:v", "1", "-vf", "scale=320:-2", "-q:v", "7", str(seg_jpg),
                stdout=asyncio.subprocess.DEVNULL, stderr=asyncio.subprocess.DEVNULL,
            )
            await asyncio.gather(proc_a.wait(), proc_v.wait())

            seg_start_r = cursor_sec
            seg_dur_r = 0.0
            if seg_wav.exists() and seg_wav.stat().st_size > 100:
                try:
                    with wave.open(str(seg_wav), "rb") as wf:
                        raw = wf.readframes(wf.getnframes())
                    reel_pcm.extend(raw)
                    seg_dur_r = len(raw) / (16000.0 * 2.0)
                    cursor_sec += seg_dur_r
                    reel_pcm.extend(silence_bytes)
                    cursor_sec += 0.40
                except Exception:
                    pass
            seg_wav.unlink(missing_ok=True)

            has_img = False
            if seg_jpg.exists() and seg_jpg.stat().st_size > 500:
                try:
                    img_b64 = base64.b64encode(seg_jpg.read_bytes()).decode("ascii")
                    image_parts.append({"text": f"[Video Frame for ID {uid}]"})
                    image_parts.append({"inlineData": {"mimeType": "image/jpeg", "data": img_b64}})
                    has_img = True
                except Exception:
                    pass
            seg_jpg.unlink(missing_ok=True)

            src_txt = str(u.get("src_text") or "").replace("\n", " ").strip()[:120]
            tr_txt = str(u.get("_raw_mm_preview") or u.get("translated_text") or "").replace("\n", " ").strip()[:120]
            manifest_lines.append(
                f"ID={uid} | AudioReel {seg_start_r:.2f}s-{seg_start_r + seg_dur_r:.2f}s | "
                f"Frame={'YES' if has_img else 'NO'} | Orig: {src_txt} | MM: {tr_txt}"
            )

        if not reel_pcm:
            continue

        reel_wav = audit_dir / f"reel_{b_start}.wav"
        reel_mp3 = audit_dir / f"reel_{b_start}.mp3"
        with wave.open(str(reel_wav), "wb") as wf:
            wf.setnchannels(1)
            wf.setsampwidth(2)
            wf.setframerate(16000)
            wf.writeframes(bytes(reel_pcm))

        proc_mp3 = await asyncio.create_subprocess_exec(
            "ffmpeg", "-y", "-i", str(reel_wav), "-ac", "1", "-ar", "16000", "-b:a", "32k", str(reel_mp3),
            stdout=asyncio.subprocess.DEVNULL, stderr=asyncio.subprocess.DEVNULL,
        )
        await proc_mp3.wait()
        reel_wav.unlink(missing_ok=True)
        if not reel_mp3.exists():
            continue

        reel_b64 = base64.b64encode(reel_mp3.read_bytes()).decode("ascii")
        reel_mp3.unlink(missing_ok=True)

        prompt = (
            "You are a precision movie-dubbing speaker gender auditor.\n"
            "Listen carefully to each timestamped segment in the attached stitched AudioReel AND inspect its matching Video Frame.\n"
            "Determine the gender of the ACTUAL SPEAKING CHARACTER for each ID: 'M' (male) or 'F' (female).\n"
            "Important rules:\n"
            "- Rely primarily on the actual human voice timbre + who is visibly speaking in the video frame.\n"
            "- Do NOT get fooled when a woman shouts or calls a man's name (e.g., 'Mr. Wang', 'Dad') -> speaker is still 'F'.\n"
            "- Do NOT get fooled when a man shouts at high pitch -> speaker is still 'M'.\n"
            "- Return ONLY a valid JSON array: [{\"id\": 12, \"g\": \"F\"}, ...] covering every ID below.\n\n"
            + "\n".join(manifest_lines)
        )

        parts = [
            {"text": prompt},
            {"inlineData": {"mimeType": "audio/mp3", "data": reel_b64}},
        ] + image_parts

        res = await call_fn(parts, user_email=user_email, user_gemini_keys=user_keys)
        if not res.get("ok"):
            last_audit_err = str(res.get("error") or "")
            print(f"[MultimodalGenderAudit] Failed: {last_audit_err}")
            if res.get("need_user_gemini_key"):
                need_user_key = True
            break

        raw_txt = str(res.get("text") or "").strip()
        raw_txt = re.sub(r"^```(?:json)?\s*|\s*```$", "", raw_txt, flags=re.I)
        try:
            parsed = json.loads(raw_txt)
            items = parsed if isinstance(parsed, list) else (parsed.get("results") if isinstance(parsed, dict) else [])
            if isinstance(parsed, dict) and not items:
                items = [{"id": k, "g": v} for k, v in parsed.items()]
            for item in items:
                if not isinstance(item, dict):
                    continue
                try:
                    iid = int(item.get("id"))
                except Exception:
                    continue
                g_val = str(item.get("g") or item.get("gender") or "").strip().upper()
                if iid in utt_map and g_val in ("M", "F", "MALE", "FEMALE"):
                    utt_map[iid]["audited_gender"] = "female" if g_val.startswith("F") else "male"
                    total_applied += 1
            print(f"[MultimodalGenderAudit] Batch {b_start//BATCH_SIZE + 1}: audited {len(batch)} lines via {res.get('source')} (key#{res.get('key_index', '-')})")
        except Exception as exc:
            print(f"[MultimodalGenderAudit] JSON parse error: {exc} | raw={raw_txt[:160]}")

    return {"audited": total_applied, "need_user_gemini_key": need_user_key, "error": last_audit_err}


async def run_5min_block_parallel_translator(
    block_utterances: List[List[Dict[str, Any]]],
    settings: Dict[str, Any],
    deps: Dict[str, Any],
    gemini_keys: List[str],
    translated_map: Dict[int, str],
    block_events: List[asyncio.Event],
    on_progress: Optional[Callable[[int, int], None]] = None,
    on_lines_translated: Optional[Callable[[List[int]], None]] = None,
):
    num_blocks = len(block_utterances)
    key_mode = str(settings.get("key_mode", "server")).strip().lower()
    user_own_keys = list(dict.fromkeys(
        str(k).strip() for k in (settings.get("user_gemini_keys") or []) if isinstance(k, str) and str(k).strip()
    ))
    use_own_only = (key_mode == "own")

    if use_own_only:
        # User ကိုယ်ပိုင် Gemini API Key ဖြင့်သာ သီးသန့်ဘာသာပြန်မည် (Admin Server Key Pool ကို လုံးဝမထိပါ)
        p_base = ""
        p_model = ""
        unique_p_keys = []
        clean_gemini = user_own_keys
        fallback_ai = None
        fallback_supports_skip = False
    else:
        primary_cfg = deps["get_primary_ai_config"]() if "get_primary_ai_config" in deps else None
        p_base = (primary_cfg or {}).get("base_url", "").strip()
        p_model = (primary_cfg or {}).get("model", "").strip()
        unique_p_keys = list(dict.fromkeys(k.strip() for k in ((primary_cfg or {}).get("keys") or []) if (k or "").strip()))
        clean_gemini = list(dict.fromkeys(k.strip() for k in (gemini_keys or []) if (k or "").strip()))
        fallback_ai = deps["call_universal_ai"]
        fallback_supports_skip = "skip_primary" in inspect.signature(fallback_ai).parameters

    target_lang = settings.get("target_lang", "မြန်မာ (Myanmar)")
    glossary_text = await extract_character_glossary(block_utterances, target_lang, clean_gemini)

    lock = asyncio.Lock()
    done_blocks = 0
    pending_blocks: set = set()
    block_attempts: Dict[int, int] = {}
    block_speech_items: Dict[int, List[Dict[str, Any]]] = {}
    block_initial_ctx: Dict[int, List[str]] = {}
    block_queue: asyncio.Queue = asyncio.Queue()

    for b_idx, b_utts in enumerate(block_utterances):
        speech_items = [
            {
                "id": int(u["utt_id"]),
                "text": u["src_text"].strip(),
                "dur": max(0.3, round(float(u["end"]) - float(u["start"]), 2)),
                "gender": str(u.get("speaker_gender", "unknown")),
                "strong": str(u.get("gender_strong", "")),
                "cid": int(u.get("speaker_cluster", -1) if u.get("speaker_cluster") is not None else -1),
                "_utt": u,
            }
            for u in b_utts
            if (u.get("src_text") or "").strip() and u.get("utt_id") is not None
        ]
        block_speech_items[b_idx] = speech_items

        prev_ctx: List[str] = []
        if b_idx > 0:
            prev_speech = [u["src_text"].strip() for u in block_utterances[b_idx - 1] if (u.get("src_text") or "").strip()]
            prev_ctx = prev_speech[-4:]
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

    async def _commit_lines(new_map: Dict[int, str]):
        if not new_map:
            return
        async with lock:
            translated_map.update(new_map)
        if on_lines_translated:
            on_lines_translated(list(new_map.keys()))

    async def _mark_block_done(b_idx: int, source_tag: str):
        nonlocal done_blocks
        async with lock:
            if b_idx in pending_blocks:
                pending_blocks.discard(b_idx)
                done_blocks += 1
                block_events[b_idx].set()
                print(f"[5m-Block Done via {source_tag}] Block {b_idx + 1}/{num_blocks} ({len(block_speech_items[b_idx])} lines)")
                if on_progress:
                    on_progress(done_blocks, num_blocks)

    async def _call_backup_page(b_idx: int, todo_items: List[Dict[str, Any]], prev_ctx: List[str]) -> Dict[int, str]:
        if clean_gemini:
            try:
                return await _call_direct_gemini_structured_batch(
                    todo_items, prev_ctx, settings, clean_gemini, glossary_text=glossary_text
                )
            except Exception as ge:
                if len(todo_items) > 2:
                    try:
                        mid = len(todo_items) // 2
                        r1 = await _call_direct_gemini_structured_batch(
                            todo_items[:mid], prev_ctx, settings, clean_gemini, glossary_text=glossary_text
                        )
                        r2 = await _call_direct_gemini_structured_batch(
                            todo_items[mid:], [it["text"] for it in todo_items[max(0, mid - 2):mid]],
                            settings, clean_gemini, glossary_text=glossary_text
                        )
                        merged = {**r1, **r2}
                        if merged:
                            return merged
                    except Exception:
                        pass
                print(f"[Gemini Backup Warn] Block {b_idx + 1}: {type(ge).__name__}: {str(ge)[:120]}")

        if use_own_only or fallback_ai is None:
            raise RuntimeError("User Gemini API Key ဘာသာပြန်မှု မအောင်မြင်ပါ (Key Quota သို့မဟုတ် Key မှန်/မမှန် စစ်ဆေးပါ)")

        async def _safe_univ(msgs: List[Dict[str, str]], temperature: float = 0.20) -> str:
            if fallback_supports_skip:
                return await fallback_ai(msgs, temperature=temperature, skip_primary=True)
            return await fallback_ai(msgs, temperature=temperature)

        return await translate_items_with_openai_caller(
            todo_items, prev_ctx, settings, _safe_univ, translated_map, glossary_text=glossary_text
        )

    async def _rescue_missing_lines(b_idx: int, missing: List[Dict[str, Any]], prev_ctx: List[str]):
        if not missing:
            return
        try:
            res = await _call_backup_page(b_idx, missing, prev_ctx)
            await _commit_lines(res)
        except Exception as e:
            print(f"[Rescue Batch Err] Block {b_idx + 1}: {str(e)[:100]}")

        # ကျန်နေသေးသော စာကြောင်းများကို ၁ ကြောင်းချင်း သီးသန့် Retry ပြန်ဘာသာပြန်ခြင်း (English Leak 0%)
        still_left = [it for it in missing if it["id"] not in translated_map]
        for item in still_left:
            for _att in range(3):
                try:
                    res_one = await _call_backup_page(b_idx, [item], prev_ctx)
                    if res_one:
                        await _commit_lines(res_one)
                        break
                except Exception:
                    await asyncio.sleep(0.8 * (_att + 1))

        # လုံးဝမရတော့သည့် ရှားပါးစာကြောင်းကို မူရင်း English အသံထွက်မသွားစေရန် အသံတိတ် "" ထားမည်
        final_left = [it for it in missing if it["id"] not in translated_map]
        if final_left:
            is_mm = _is_burmese_target(target_lang)
            print(f"[Rescue Dropped] Block {b_idx + 1}: ids={[it['id'] for it in final_left]}")
            await _commit_lines({it["id"]: ("" if is_mm else it["text"]) for it in final_left})

    async def _finish_block_via_backup(b_idx: int):
        pages = _split_balanced_pages(block_speech_items[b_idx], TRANSLATION_PAGE_SIZE)
        prev_ctx = list(block_initial_ctx[b_idx])
        for page in pages:
            todo = [it for it in page if it["id"] not in translated_map]
            if todo:
                try:
                    res = await _call_backup_page(b_idx, todo, prev_ctx)
                    await _commit_lines(res)
                except Exception:
                    pass
                missing = [it for it in todo if it["id"] not in translated_map]
                if missing:
                    await _rescue_missing_lines(b_idx, missing, prev_ctx)
            prev_ctx = [it["text"] for it in page[-4:]]
        await _mark_block_done(b_idx, "Gemini/Backup")

    if p_base and p_model and unique_p_keys:
        num_primary_workers = max(1, min(len(unique_p_keys), len(pending_blocks), MAX_DYNAMIC_KEY_WORKERS))
        spare_keys = list(unique_p_keys[num_primary_workers:])
        print(
            f"[Admin API Smart-5m Pool] {len(pending_blocks)} Blocks (~5m each) | "
            f"Model={p_model} | Primary Keys {len(unique_p_keys)} ခု -> Worker {num_primary_workers} ခု Parallel "
            f"(Page Retry={PRIMARY_PAGE_MAX_TRIES}x -> Fallback Gemini Keys: {len(clean_gemini)})"
        )

        async def _primary_key_worker(w_idx: int, initial_key: str):
            cur_key = initial_key
            key_num = w_idx + 1
            consec_fails = 0
            if w_idx > 0:
                await asyncio.sleep(w_idx * 0.25)

            while pending_blocks:
                try:
                    b_idx = await asyncio.wait_for(block_queue.get(), timeout=0.4)
                except asyncio.TimeoutError:
                    continue

                if b_idx not in pending_blocks:
                    block_queue.task_done()
                    continue

                if block_attempts.get(b_idx, 0) >= 3:
                    try:
                        await _finish_block_via_backup(b_idx)
                    finally:
                        block_queue.task_done()
                    continue

                label = f"AdminKey#{key_num}"

                async def _pinned_caller(messages: List[Dict[str, str]], temperature: float = 0.20) -> str:
                    return await _call_single_key_openai_api(label, p_base, p_model, cur_key, messages, temperature)

                try:
                    pages = _split_balanced_pages(block_speech_items[b_idx], TRANSLATION_PAGE_SIZE)
                    prev_ctx = list(block_initial_ctx[b_idx])
                    consec_page_hard_fails = 0

                    for p_num, page in enumerate(pages, start=1):
                        rem_todo = [it for it in page if it["id"] not in translated_map]
                        if not rem_todo:
                            prev_ctx = [it["text"] for it in page[-4:]]
                            continue

                        last_reason = ""
                        hard_api_fail_tries = 0

                        for attempt in range(1, PRIMARY_PAGE_MAX_TRIES + 1):
                            rem_todo = [it for it in page if it["id"] not in translated_map]
                            if not rem_todo:
                                break

                            if attempt == 1:
                                retry_hint = ""
                                temp_ov = None
                                sub_batches = [rem_todo]
                            elif attempt == 2:
                                retry_hint = (
                                    f"Previous attempt failed ({last_reason or 'missing/corrupted lines'}). "
                                    "Translate ONLY the listed IDs accurately with zero repetition or unrelated places."
                                )
                                temp_ov = 0.12
                                sub_batches = [rem_todo]
                            else:
                                retry_hint = (
                                    f"Final retry ({last_reason or 'quality issue'}). "
                                    "Keep every single line concise, natural spoken dubbing style, and completely distinct."
                                )
                                temp_ov = 0.08
                                if len(rem_todo) > 4:
                                    mid = len(rem_todo) // 2
                                    sub_batches = [rem_todo[:mid], rem_todo[mid:]]
                                else:
                                    sub_batches = [rem_todo]

                            last_reason = ""
                            for sub_idx, sb in enumerate(sub_batches):
                                sb_todo = [it for it in sb if it["id"] not in translated_map]
                                if not sb_todo:
                                    continue
                                sb_ctx = prev_ctx if sub_idx == 0 else [it["text"] for it in sub_batches[0][-2:]]
                                try:
                                    res = await translate_items_with_openai_caller(
                                        sb_todo,
                                        sb_ctx,
                                        settings,
                                        _pinned_caller,
                                        translated_map,
                                        glossary_text=glossary_text,
                                        retry_hint=retry_hint,
                                        temp_override=temp_ov,
                                    )
                                    await _commit_lines(res)
                                    consec_page_hard_fails = 0
                                except RuntimeError as q_err:
                                    err_s = str(q_err)
                                    low_q = err_s.lower()
                                    if "http 401" in low_q or "http 403" in low_q:
                                        raise
                                    last_reason = err_s[:100]
                                    if "quality_rejected" in low_q:
                                        print(
                                            f"[{label} Quality Retry {attempt}/{PRIMARY_PAGE_MAX_TRIES}] "
                                            f"Block {b_idx + 1} Page {p_num}/{len(pages)}: {last_reason}"
                                        )
                                        if attempt < PRIMARY_PAGE_MAX_TRIES:
                                            await asyncio.sleep(0.6)
                                    else:
                                        hard_api_fail_tries += 1
                                        print(
                                            f"[{label} API Retry {attempt}/{PRIMARY_PAGE_MAX_TRIES}] "
                                            f"Block {b_idx + 1} Page {p_num}/{len(pages)}: {last_reason}"
                                        )
                                        if attempt < PRIMARY_PAGE_MAX_TRIES:
                                            await asyncio.sleep(3.0 if "http 429" in low_q else 1.2)
                                        break
                                except Exception as net_err:
                                    hard_api_fail_tries += 1
                                    last_reason = f"{type(net_err).__name__}: {str(net_err)[:80]}"
                                    print(
                                        f"[{label} Net Retry {attempt}/{PRIMARY_PAGE_MAX_TRIES}] "
                                        f"Block {b_idx + 1} Page {p_num}/{len(pages)}: {last_reason}"
                                    )
                                    if attempt < PRIMARY_PAGE_MAX_TRIES:
                                        await asyncio.sleep(1.2)
                                    break

                            still_missing = [it for it in page if it["id"] not in translated_map]
                            if not still_missing:
                                if attempt > 1:
                                    print(
                                        f"[{label} Fixed on Retry {attempt}/{PRIMARY_PAGE_MAX_TRIES}] "
                                        f"Block {b_idx + 1} Page {p_num}/{len(pages)} OK"
                                    )
                                break
                            if not last_reason:
                                last_reason = f"missing {len(still_missing)} lines"

                        missing = [it for it in page if it["id"] not in translated_map]
                        if missing:
                            if hard_api_fail_tries >= PRIMARY_PAGE_MAX_TRIES and len(missing) == len(page):
                                consec_page_hard_fails += 1
                                if consec_page_hard_fails >= 2:
                                    raise RuntimeError(f"{label} API down on 2 consecutive pages: {last_reason}")
                            print(
                                f"[{label} Primary {PRIMARY_PAGE_MAX_TRIES}x Failed -> Gemini Fallback] "
                                f"Block {b_idx + 1} Page {p_num}/{len(pages)} ({len(missing)} lines)"
                            )
                            await _rescue_missing_lines(b_idx, missing, prev_ctx)

                        prev_ctx = [it["text"] for it in page[-4:]]

                    consec_fails = 0
                    await _mark_block_done(b_idx, label)
                    block_queue.task_done()
                except Exception as exc:
                    consec_fails += 1
                    err_s = f"{type(exc).__name__}: {exc}"
                    low_e = err_s.lower()
                    block_attempts[b_idx] = block_attempts.get(b_idx, 0) + 1
                    await block_queue.put(b_idx)
                    block_queue.task_done()
                    print(f"[{label} Error on Block {b_idx + 1}] {err_s[:110]} -> ကျန် Key / Backup အစားဝင်မည်")

                    is_fatal = ("http 401" in low_e) or ("http 403" in low_e) or (consec_fails >= 2)
                    if is_fatal:
                        async with lock:
                            next_spare = spare_keys.pop(0) if spare_keys else None
                        if next_spare:
                            cur_key = next_spare
                            key_num += num_primary_workers
                            consec_fails = 0
                            print(f"[Spare Key Swap] AdminKey#{key_num} အစားဝင် ဆက်လုပ်မည်")
                        else:
                            print(f"[{label} Disabled] ကျန် Key / Direct Gemini Backup က ဆက်လုပ်မည်")
                            break
                    elif "http 429" in low_e:
                        await asyncio.sleep(6.0)
                    else:
                        await asyncio.sleep(1.5)

        await asyncio.gather(*(_primary_key_worker(i, unique_p_keys[i]) for i in range(num_primary_workers)))

    if pending_blocks:
        num_backup_workers = max(1, min(len(clean_gemini) if clean_gemini else 1, len(pending_blocks), MAX_DYNAMIC_KEY_WORKERS))
        print(f"[Direct Gemini Backup Dynamic Pool] ကျန် {len(pending_blocks)} Blocks -> Worker {num_backup_workers} ခု Parallel")

        backup_queue: asyncio.Queue = asyncio.Queue()
        for b_idx in sorted(list(pending_blocks)):
            await backup_queue.put(b_idx)

        async def _backup_worker(w_idx: int):
            if w_idx > 0:
                await asyncio.sleep(w_idx * 0.25)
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


async def render_timeline_chunk_on_instabox(
    workers: List[str],
    secret: str,
    job_id: str,
    idx: int,
    start: float,
    raw_dur: float,
    target_dur: float,
    tw: int,
    th: int,
    timeline: List[Dict[str, Any]],
    sub_audio_paths: List[Path],
    settings: Dict[str, Any],
    ass_path: Optional[Path],
    out_mp4: Path,
    logo_path: Optional[Path] = None,
    wm_path: Optional[Path] = None,
    wm_t0: float = 0.0,
):
    headers = {"x-worker-secret": secret}
    compact_tl = [
        {
            "rel_start": s["rel_start"],
            "raw_dur": s["raw_dur"],
            "target_dur": s["target_dur"],
            "mode": s["mode"],
            "audio_idx": s.get("audio_idx"),
            "audio_speed": s.get("audio_speed", 1.0),
        }
        for s in timeline
    ]
    data = {
        "job_id": job_id,
        "chunk_index": str(idx),
        "start": str(start),
        "raw_dur": str(raw_dur),
        "target_dur": str(target_dur),
        "tw": str(tw),
        "th": str(th),
        "audio_mode": "timeline",
        "wm_t0": str(wm_t0),
        "timeline_json": json.dumps(compact_tl, ensure_ascii=False),
        "settings_json": json.dumps(settings, ensure_ascii=False),
    }

    last_err = ""
    for attempt in range(len(workers) * 3):
        target_worker = workers[(idx + attempt) % len(workers)]
        files_list = []
        try:
            async with httpx.AsyncClient(timeout=12.0, verify=False) as wake_c:
                h_resp = await wake_c.get(f"{target_worker}/health")
                if h_resp.status_code != 200:
                    last_err = f"WAKE_CHECK {target_worker} HTTP {h_resp.status_code}"
                    await asyncio.sleep(2.0)
                    continue

            for k, sp in enumerate(sub_audio_paths):
                if sp.exists() and sp.stat().st_size > 100:
                    files_list.append(("sub_audios", (f"sub_{k:03d}.mp3", sp.read_bytes(), "audio/mpeg")))
            if ass_path and ass_path.exists():
                files_list.append(("ass_file", ("sub.ass", ass_path.read_bytes(), "text/plain")))
            if logo_path and logo_path.exists():
                files_list.append(("logo_file", ("logo.png", logo_path.read_bytes(), "image/png")))
            if wm_path and wm_path.exists():
                files_list.append(("wm_file", ("wm.png", wm_path.read_bytes(), "image/png")))

            async with httpx.AsyncClient(timeout=150.0, verify=False) as client:
                resp = await client.post(
                    f"{target_worker}/render-chunk",
                    headers=headers,
                    data=data,
                    files=files_list if files_list else None,
                )
                if resp.status_code == 200 and len(resp.content) > 1000:
                    out_mp4.write_bytes(resp.content)
                    return
                last_err = f"RENDER_SEG {target_worker} HTTP {resp.status_code}: {resp.text[:220]}"
        except Exception as e:
            last_err = f"RENDER_SEG {target_worker} err: {type(e).__name__}: {e}"
            await asyncio.sleep(2.0)
    raise RuntimeError(f"RENDER_SEG #{idx}: {last_err}")

def build_video_color_vf(settings: Dict[str, Any]) -> str:
    """Step 4 Filters (Original/Cinematic/Grayscale/Warm/Vintage/Sepia/Contrast/Cool) + B/C/S -> FFmpeg vf"""
    parts: List[str] = []
    fid = str(settings.get("filter_id", "none") or "none").strip().lower()
    b = max(30, min(200, int(settings.get("brightness", 100))))
    c = max(30, min(200, int(settings.get("contrast", 100))))
    s = max(0, min(300, int(settings.get("saturation", 100))))

    if b != 100 or c != 100 or s != 100:
        b_val = round((b - 100) / 200.0, 3)
        c_val = round(c / 100.0, 3)
        s_val = round(s / 100.0, 3)
        parts.append(f"eq=brightness={b_val}:contrast={c_val}:saturation={s_val}")

    if fid == "cinematic":
        parts.append("eq=contrast=1.10:saturation=1.18,colorbalance=rs=0.04:gs=0.01:bs=-0.04")
    elif fid == "grayscale":
        parts.append("hue=s=0")
    elif fid == "sepia":
        parts.append("colorchannelmixer=.393:.769:.189:0:.349:.686:.168:0:.272:.534:.131")
    elif fid == "contrast":
        parts.append("eq=contrast=1.40")
    elif fid == "warm":
        parts.append("eq=saturation=1.22,colorbalance=rs=0.08:gs=0.02:bs=-0.08")
    elif fid == "vintage":
        parts.append("eq=contrast=1.12:brightness=-0.03:saturation=0.80,colorchannelmixer=.393:.769:.189:0:.349:.686:.168:0:.272:.534:.131")
    elif fid == "cool":
        parts.append("eq=saturation=1.10,colorbalance=rs=-0.06:gs=0.02:bs=0.08")
    return ",".join(parts)


async def build_dramatic_hook_chunk(
    block_utterances: List[List[Dict[str, Any]]],
    total_dur: float,
    chunks_dir: Path,
    settings: Dict[str, Any],
    deps: Dict[str, Any],
    voice_id: str,
    effective_voice_speed: float,
    clone_ref_path: Optional[Path] = None,
    clone_ref_text: str = "",
    clone_ref_gender: str = "male",
) -> Optional[Dict[str, Any]]:
    """Step 8 Dramatic Hook — ဗီဒီယို၏ အစိတ်လှုပ်ရှားဆုံး Highlight (3-5s) + အဖွင့်စကား Chunk ဖန်တီးခြင်း"""
    hook_sec = max(2.0, min(6.0, float(settings.get("hook_seconds", 3))))
    if total_dur < hook_sec + 4.0:
        return None

    target_lang = settings.get("target_lang", "မြန်မာ (Myanmar)")
    is_mm = _is_burmese_target(target_lang)
    all_lines = []
    for b_utts in block_utterances:
        for u in b_utts:
            t = (u.get("src_text") or "").strip()
            if t:
                all_lines.append(f"[{u['start']:.1f}-{u['end']:.1f}] {t}")

    hook_start = max(1.0, min(total_dur - hook_sec - 0.5, round(total_dur * 0.42, 2)))
    hook_text = (
        "ဒီဇာတ်လမ်းရဲ့ မယုံနိုင်စရာ အလှည့်အပြောင်းကို ကြည့်လိုက်ပါ"
        if is_mm else "Watch what happens next!"
    )

    if all_lines:
        sample = "\n".join(all_lines[:60])[:3200]
        prompt = (
            f"Analyze this video transcript and pick ONE suspenseful climax timestamp lasting {hook_sec:.0f}s.\n"
            f"Write ONE short curiosity hook line (max 9 words) strictly in natural spoken {target_lang}.\n"
            + ("Use ONLY Myanmar Unicode script (က-အ), ZERO English letters.\n" if is_mm else "")
            + f"Return ONLY valid JSON: {{\"start\": float, \"hook_text\": \"string\"}}\n\n{sample}"
        )
        raw_reply = ""
        key_mode = str(settings.get("key_mode", "server")).lower()
        user_keys = [str(k).strip() for k in (settings.get("user_gemini_keys") or []) if str(k).strip()]
        g_keys = user_keys if key_mode == "own" else (deps["get_gemini_keys"]() if "get_gemini_keys" in deps else [])

        if key_mode != "own" and "call_universal_ai" in deps:
            try:
                raw_reply = await deps["call_universal_ai"](
                    [{"role": "system", "content": "Return ONLY valid JSON."}, {"role": "user", "content": prompt}],
                    temperature=0.3,
                )
            except Exception:
                raw_reply = ""

        if not raw_reply and g_keys:
            async with httpx.AsyncClient(timeout=25.0) as client:
                for gk in g_keys[:3]:
                    try:
                        r = await client.post(
                            f"https://generativelanguage.googleapis.com/v1beta/models/gemini-2.5-flash:generateContent?key={gk}",
                            json={
                                "contents": [{"parts": [{"text": prompt}]}],
                                "generationConfig": {"temperature": 0.3, "responseMimeType": "application/json"},
                            },
                        )
                        if r.status_code == 200:
                            raw_reply = r.json().get("candidates", [{}])[0].get("content", {}).get("parts", [{}])[0].get("text", "")
                            break
                    except Exception:
                        continue

        if raw_reply:
            try:
                clean_j = re.sub(r"^```(?:json)?\n?|\n?```$", "", raw_reply.strip(), flags=re.IGNORECASE)
                parsed = json.loads(clean_j)
                cand_s = float(parsed.get("start", hook_start))
                if 0.5 <= cand_s <= (total_dur - hook_sec - 0.5):
                    hook_start = round(cand_s, 3)
                cand_t = str(parsed.get("hook_text") or "").strip()
                if cand_t and (not is_mm or len(re.findall(r"[\u1000-\u109F]", cand_t)) >= 4):
                    hook_text = cand_t
            except Exception:
                pass

    hook_mp3 = chunks_dir / "hook_tts.mp3"
    if clone_ref_path is not None:
        await synthesize_mingala_clone_voice(
            hook_text, clone_ref_path, hook_mp3,
            ref_text=clone_ref_text, speed_mult=effective_voice_speed, fallback_gender=clone_ref_gender,
        )
    else:
        await synthesize_mingala_voice(hook_text, voice_id, hook_mp3, speed_mult=effective_voice_speed)
    if not hook_mp3.exists() or hook_mp3.stat().st_size < 100:
        return None
    await trim_tts_silence(hook_mp3)
    info_h = await get_media_info(str(hook_mp3))
    tts_d = float(info_h.get("format", {}).get("duration", hook_sec))
    if tts_d <= 0.15:
        return None

    target_d = round(max(hook_sec, min(hook_sec + 1.5, tts_d)), 3)
    audio_speed = round(max(0.95, min(1.35, tts_d / target_d)), 4)
    return {
        "chunk_index": 0,
        "start": hook_start,
        "end": round(hook_start + hook_sec, 3),
        "_timeline": [{
            "rel_start": 0.0,
            "raw_dur": round(hook_sec, 3),
            "target_dur": target_d,
            "mode": "tts",
            "audio_idx": 0,
            "audio_speed": audio_speed,
            "out_start": 0.0,
            "sub_dur": round(min(target_d, tts_d / audio_speed), 3),
            "text": hook_text,
        }],
        "_sub_audio_paths": [hook_mp3],
        "_target_dur": target_d,
        "_wm_t0": 0.0,
    }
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
    tts_tasks_by_uid: Dict[int, asyncio.Task] = {}
    render_tasks: List[asyncio.Task] = []

    def update_job(fields: Dict[str, Any]):
        video_jobs_col.update_one({"job_id": job_id}, {"$set": fields})

    try:
        update_job({"status": "segmenting", "stage_text": "MINGALA AI Engine စတင်ပြင်ဆင်နေပါသည်..."})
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

        if needs_transcript:
            est_blocks = compute_smart_5min_block_count(total_dur)
            update_job({
                "status": "transcribing",
                "active_stage": "transcribing",
                "transcribe_pct": 5,
                "stage_text": "Transcribing Audio... (5%)",
            })

            def _on_stt_block_done(done_b: int, tot_b: int):
                pct = min(100, max(5, round((done_b / max(1, tot_b)) * 100)))
                update_job({
                    "active_stage": "transcribing",
                    "transcribe_pct": pct,
                    "stage_text": f"Transcribing Audio... ({pct}%)",
                })

            block_render_chunks, block_utterances, total_chunks = await transcribe_video_5min_blocks_groq(
                input_path, total_dur, chunks_dir, groq_keys, gemini_keys, on_block_done=_on_stt_block_done
            )
            update_job({"transcribe_pct": 100})
        else:
            silent_chunks = build_silent_render_chunks(total_dur, target_chunk_sec=RENDER_CHUNK_TARGET_SEC)
            block_render_chunks = [silent_chunks]
            block_utterances = [[]]
            total_chunks = len(silent_chunks)
            update_job({"transcribe_pct": 100, "translate_pct": 100, "voice_pct": 100})

        num_blocks = len(block_render_chunks)
        utt_by_id: Dict[int, Dict[str, Any]] = {}
        for b_utts in block_utterances:
            for u in b_utts:
                if u.get("utt_id") is not None:
                    utt_by_id[int(u["utt_id"])] = u
        total_speech_utts = len(utt_by_id)

        update_job({
            "status": "processing",
            "total_chunks": total_chunks,
            "completed_chunks": 0,
            "active_slots": 0,
            "stage_text": "MINGALA Server ဖြင့် ဘာသာပြန်နှင့် အသံထုတ်လုပ်နေပါသည်...",
        })

        voice_id = settings.get("recap_voice", "my-MM-ThihaNeural")
        voice_mode = str(settings.get("voice_mode") or "single").strip().lower()
        male_voice_id = str(settings.get("male_recap_voice") or voice_id or "my-MM-ThihaNeural").strip()
        female_voice_id = str(settings.get("female_recap_voice") or "my-MM-NilarNeural").strip()
        user_voice_speed = float(settings.get("voice_speed", 1.0))
        effective_voice_speed = max(0.75, min(1.55, round(user_voice_speed * NORMAL_VOICE_SPEED_MULT, 3)))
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

        clone_ref_path: Optional[Path] = None
        clone_ref_gender: str = "male"
        clone_ref_text: str = str(settings.get("clone_ref_text") or "").strip()
        if settings.get("recap_engine") == "voice_clone" and settings.get("clone_audio_base64"):
            try:
                raw_cb64 = str(settings["clone_audio_base64"]).split(",", 1)[-1]
                raw_cp = work_dir / "clone_ref_raw"
                norm_cp = work_dir / "clone_ref.wav"
                raw_cp.write_bytes(base64.b64decode(raw_cb64))
                c_norm, _, _ = await run_cmd([
                    "ffmpeg", "-y", "-threads", "1",
                    "-i", str(raw_cp),
                    "-vn", "-ac", "1", "-ar", "24000", "-t", "7",
                    "-c:a", "pcm_s16le", str(norm_cp),
                ])
                raw_cp.unlink(missing_ok=True)
                if c_norm == 0 and norm_cp.exists() and norm_cp.stat().st_size > 1000:
                    clone_ref_path = norm_cp
                    clone_ref_gender = await detect_single_audio_gender(clone_ref_path)
                    asyncio.create_task(pre_register_howard_voice_all_nodes(
                        norm_cp.read_bytes(), ref_text=clone_ref_text, enhance=False, ref_filename=norm_cp.name
                    ))
                    print(f"[Voice Clone Ready] normalized 24kHz WAV ({norm_cp.stat().st_size} bytes) gender={clone_ref_gender}")
            except Exception as ce:
                print(f"[Voice Clone Decode Err]: {ce}")
                clone_ref_path = None

        worker_settings = {k: v for k, v in settings.items() if k not in ("logo_base64", "wm_text_base64", "user_gemini_keys", "clone_audio_base64")}
        color_vf = build_video_color_vf(settings)
        if color_vf:
            worker_settings["color_vf"] = color_vf
        worker_settings.setdefault("video_crf", WORKER_VIDEO_CRF)
        worker_settings.setdefault("video_preset", WORKER_VIDEO_PRESET)
        worker_settings.setdefault("video_maxrate", WORKER_VIDEO_MAXRATE)
        worker_settings.setdefault("video_bufsize", WORKER_VIDEO_BUFSIZE)
        worker_settings.setdefault("audio_bitrate", MASTER_AUDIO_BITRATE)

        tts_parallel_sem = asyncio.Semaphore(max(1, min(12, len(HOWARD_NODE_POOL.get_urls()))) if clone_ref_path is not None else MAX_PARALLEL_TTS)
        tts_paths_map: Dict[int, Path] = {}
        tts_durs_map: Dict[int, float] = {}
        tts_done_count = 0

        workers_ready = False
        slot_sem: Optional[asyncio.Semaphore] = None
        render_sem: Optional[asyncio.Semaphore] = None
        completed_count = 0
        active_count = 0
        progress_lock = asyncio.Lock()
        producer_note = ""

        def build_stage_payload(stage_hint: Optional[str] = None) -> Dict[str, Any]:
            t_pct = 100 if total_speech_utts == 0 else min(100, round((len(translated_map) / total_speech_utts) * 100))
            v_pct = 100 if (tool != "recap" or total_speech_utts == 0) else min(100, round((tts_done_count / total_speech_utts) * 100))
            r_pct = 0 if total_chunks == 0 else min(98, round((completed_count / total_chunks) * 98))

            if stage_hint:
                cur_stage = stage_hint
            elif completed_count > 0 or active_count > 0:
                cur_stage = "rendering"
            elif tool == "recap" and tts_done_count > 0 and v_pct < 100:
                cur_stage = "voicing"
            elif t_pct < 100:
                cur_stage = "translating"
            elif tool == "recap" and v_pct < 100:
                cur_stage = "voicing"
            else:
                cur_stage = "rendering"

            label_map = {
                "translating": f"Translating Script... ({t_pct}%)",
                "voicing": f"Generating Voiceover... ({v_pct}%)",
                "rendering": f"Creating Video... ({r_pct}%)",
            }
            return {
                "active_stage": cur_stage,
                "translate_pct": t_pct,
                "voice_pct": v_pct,
                "video_pct": r_pct,
                "stage_text": label_map.get(cur_stage, f"Creating Video... ({r_pct}%)"),
            }

        async def _synth_and_measure_utt(u: Dict[str, Any]):
            nonlocal tts_done_count
            txt = (u.get("translated_text") or "").strip()
            uid = int(u["utt_id"])
            if not txt:
                return
            out_p = chunks_dir / f"utt_{uid:05d}.mp3"
            async with tts_parallel_sem:
                if clone_ref_path is not None:
                    await synthesize_mingala_clone_voice(txt, clone_ref_path, out_p, ref_text=clone_ref_text, speed_mult=effective_voice_speed, fallback_gender=clone_ref_gender)
                else:
                    utt_voice = voice_id
                    if voice_mode == "multi":
                        audited_g = str(u.get("audited_gender") or "").lower()
                        audio_g = str(u.get("speaker_gender") or "unknown").lower()
                        strong_g = str(u.get("gender_strong") or "").lower()
                        llm_g = str(u.get("llm_gender") or "").lower()
                        probs = u.get("gender_probs") or {}
                        fr = float(probs.get("fr", 0.5) or 0.5)
                        c_score = float(u.get("cluster_score", 0.0) or 0.0)
                        c_size = int(u.get("cluster_size", 0) or 0)
                        utt_dur = max(0.0, float(u.get("end", 0.0)) - float(u.get("start", 0.0)))
                        if audited_g in ("male", "female"):
                            sp_g = audited_g
                        else:
                            audio_female_strong = (
                                (strong_g == "female" and utt_dur >= 0.85)
                                or (c_size >= 2 and c_score >= 0.35 and fr >= 0.70)
                                or (utt_dur >= 1.35 and audio_g == "female" and fr >= 0.80)
                            )
                            audio_male_strong = (
                                (strong_g == "male" and utt_dur >= 0.85)
                                or (c_size >= 2 and c_score <= -0.20 and fr <= 0.42)
                                or (utt_dur >= 1.35 and audio_g == "male" and fr <= 0.35)
                            )
                            if audio_female_strong and llm_g == "male":
                                sp_g = "female"
                            elif audio_male_strong and llm_g == "female":
                                sp_g = "male"
                            elif llm_g in ("male", "female"):
                                sp_g = llm_g
                            elif audio_g in ("male", "female"):
                                sp_g = audio_g
                            elif u.get("speaker_f0") is not None:
                                sp_g = "female" if float(u["speaker_f0"]) >= 195.0 else "male"
                            else:
                                sp_g = "male"
                        u["final_voice_gender"] = sp_g
                        utt_voice = female_voice_id if sp_g == "female" else male_voice_id
                        print(f"[MultiVoice Gender] id={u.get('utt_id')} dur={utt_dur:.2f}s audio={audio_g}({fr:.2f}) cid={u.get('speaker_cluster',-1)}({c_size}/{c_score:.2f}) llm={llm_g or '-'} audit={audited_g or '-'} -> {sp_g}")
                    await synthesize_mingala_voice(txt, utt_voice, out_p, speed_mult=effective_voice_speed)
                if out_p.exists() and out_p.stat().st_size > 100:
                    await trim_tts_silence(out_p)
                    info_a = await get_media_info(str(out_p))
                    td = float(info_a.get("format", {}).get("duration", 0.0))
                    if td > 0.05:
                        tts_paths_map[uid] = out_p
                        tts_durs_map[uid] = round(td, 3)
            tts_done_count += 1
            if tts_done_count % 3 == 0 or tts_done_count == total_speech_utts:
                update_job(build_stage_payload("voicing" if completed_count == 0 else None))

        def _trigger_streaming_parallel_tts(new_ids: List[int], allow_multi: bool = False):
            update_job(build_stage_payload("translating" if completed_count == 0 and tts_done_count == 0 else None))
            if tool != "recap":
                return
            if str(settings.get("voice_mode", "single")).lower() == "multi" and deps.get("call_gender_audit_gemini") and not allow_multi:
                return
            for uid in new_ids:
                if uid in tts_tasks_by_uid or uid not in utt_by_id:
                    continue
                u = utt_by_id[uid]
                dur_u = max(0.3, float(u["end"]) - float(u["start"]))
                raw_t = translated_map.get(uid, "")
                clean_t = enforce_burmese_speaker_pronouns(_sanitize_tts_text(u.get("src_text", ""), raw_t, dur_sec=dur_u), u.get("audited_gender") or u.get("speaker_gender", "unknown"), settings)
                u["translated_text"] = clean_t
                if clean_t:
                    tts_tasks_by_uid[uid] = asyncio.create_task(_synth_and_measure_utt(u))

        async def handle_one_render_chunk(rc: Dict[str, Any]) -> Dict[str, Any]:
            nonlocal completed_count, active_count
            c_idx = rc["chunk_index"]
            raw_dur = max(0.35, round(rc["end"] - rc["start"], 3))
            target_dur = float(rc["_target_dur"])
            timeline = rc["_timeline"]
            sub_audio_paths: List[Path] = rc["_sub_audio_paths"]
            out_mp4 = chunks_dir / f"chunk_{c_idx:04d}.mp4"
            ass_path = chunks_dir / f"sub_{c_idx:04d}.ass"

            assert slot_sem is not None and render_sem is not None
            async with slot_sem:
                async with progress_lock:
                    active_count += 1
                    update_job({"active_slots": active_count})
                try:
                    active_ass: Optional[Path] = None
                    if settings.get("auto_caption") or tool == "subtitle":
                        if write_timeline_ass_subtitle(ass_path, timeline, tw, th, settings):
                            active_ass = ass_path

                    async with render_sem:
                        await render_timeline_chunk_on_instabox(
                            workers=online_workers,
                            secret=worker_secret,
                            job_id=job_id,
                            idx=c_idx,
                            start=rc["start"],
                            raw_dur=raw_dur,
                            target_dur=target_dur,
                            tw=tw,
                            th=th,
                            timeline=timeline,
                            sub_audio_paths=sub_audio_paths,
                            settings=worker_settings,
                            ass_path=active_ass,
                            out_mp4=out_mp4,
                            logo_path=logo_path,
                            wm_path=wm_path,
                            wm_t0=float(rc.get("_wm_t0", 0.0)),
                        )

                    for sp in sub_audio_paths:
                        sp.unlink(missing_ok=True)
                    ass_path.unlink(missing_ok=True)

                    async with progress_lock:
                        completed_count += 1
                        update_job({"completed_chunks": completed_count, **build_stage_payload("rendering")})
                    return {"index": c_idx, "path": str(out_mp4)}
                finally:
                    async with progress_lock:
                        active_count -= 1
                        update_job({"active_slots": active_count})

        translated_map: Dict[int, str] = {}
        block_events: List[asyncio.Event] = [asyncio.Event() for _ in range(num_blocks)]
        translator_error: Optional[Exception] = None

        if needs_transcript:
            def _on_trans_progress(done_b: int, tot_b: int):
                nonlocal producer_note
                producer_note = f"ဘာသာပြန် {done_b}/{tot_b} Block ပြီး"
                update_job(build_stage_payload())

            async def _translator_supervisor():
                nonlocal translator_error
                try:
                    await run_5min_block_parallel_translator(
                        block_utterances,
                        settings,
                        deps,
                        gemini_keys,
                        translated_map,
                        block_events,
                        on_progress=_on_trans_progress,
                        on_lines_translated=_trigger_streaming_parallel_tts,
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

        cum_t = 0.0
        hook_chunk_ready: Optional[Dict[str, Any]] = None
        if settings.get("enable_hook") and tool == "recap":
            hook_chunk_ready = await build_dramatic_hook_chunk(
                block_utterances, total_dur, chunks_dir, settings, deps, voice_id, effective_voice_speed,
                clone_ref_path=clone_ref_path, clone_ref_text=clone_ref_text, clone_ref_gender=clone_ref_gender,
            )
            if hook_chunk_ready is not None:
                for b_list in block_render_chunks:
                    for rc_shift in b_list:
                        rc_shift["chunk_index"] += 1
                total_chunks += 1
                cum_t = float(hook_chunk_ready["_target_dur"])
                update_job({"total_chunks": total_chunks})
        preserve_orig = bool(settings.get("preserve_original_audio", False))

        for b_idx in range(num_blocks):
            for rt in render_tasks:
                if rt.done() and not rt.cancelled():
                    exc_early = rt.exception()
                    if exc_early is not None:
                        raise exc_early

            b_rchunks = block_render_chunks[b_idx]
            b_utts = block_utterances[b_idx]

            if needs_transcript:
                await block_events[b_idx].wait()
                if translator_error is not None:
                    raise translator_error

                if tool == "recap" and str(settings.get("voice_mode", "single")).lower() == "multi" and deps.get("call_gender_audit_gemini") and b_utts:
                    try:
                        for _u_tr in b_utts:
                            _u_tr["_raw_mm_preview"] = translated_map.get(int(_u_tr["utt_id"]), "")
                        producer_note = f"ကျား/မ အသံ+မျက်နှာ Gemini စစ်နေသည် (Block {b_idx + 1}/{num_blocks})"
                        update_job(build_stage_payload())
                        audit_res = await asyncio.wait_for(
                            audit_uncertain_speakers_multimodal(
                                input_path=input_path,
                                utterances=b_utts,
                                chunks_dir=chunks_dir,
                                deps=deps,
                                settings=settings,
                                user_email=email,
                            ),
                            timeout=45.0,
                        )
                        print(f"[MultimodalGenderAudit] Block {b_idx + 1} result: {audit_res}")
                        if isinstance(audit_res, dict) and audit_res.get("need_user_gemini_key"):
                            update_job({"need_user_gemini_key": True, "gender_audit_error": str(audit_res.get("error") or "")[:180]})
                    except asyncio.TimeoutError:
                        print(f"[MultimodalGenderAudit] Block {b_idx + 1} timed out (45s) -> continuing to TTS immediately")
                    except Exception as _aud_err:
                        print(f"[MultimodalGenderAudit] Block {b_idx + 1} skipped: {_aud_err}")

                missing_trigger_ids = []
                for u in b_utts:
                    uid = int(u["utt_id"])
                    dur_u = max(0.3, float(u["end"]) - float(u["start"]))
                    eff_g = u.get("audited_gender") or u.get("speaker_gender", "unknown")
                    raw_line = translated_map.get(uid, "") or u.get("translated_text", "")
                    if raw_line:
                        u["translated_text"] = enforce_burmese_speaker_pronouns(_sanitize_tts_text(u.get("src_text", ""), raw_line, dur_sec=dur_u), eff_g, settings)
                    if tool == "recap" and uid not in tts_tasks_by_uid and u.get("translated_text"):
                        missing_trigger_ids.append(uid)
                if missing_trigger_ids:
                    print(f"[MultiVoice TTS] Block {b_idx + 1}: triggering TTS for {len(missing_trigger_ids)} lines")
                    _trigger_streaming_parallel_tts(missing_trigger_ids, allow_multi=True)

                if tool == "recap" and b_utts:
                    b_tts_tasks = [tts_tasks_by_uid[int(u["utt_id"])] for u in b_utts if int(u["utt_id"]) in tts_tasks_by_uid]
                    if b_tts_tasks:
                        await asyncio.gather(*b_tts_tasks)

            for rc in b_rchunks:
                c_start = rc["start"]
                timeline: List[Dict[str, Any]] = []
                sub_audio_paths: List[Path] = []
                out_cursor = 0.0

                for sub in rc["sub_segments"]:
                    rel_s = max(0.0, round(sub["start"] - c_start, 3))
                    raw_d = max(0.10, round(sub["end"] - sub["start"], 3))
                    uid = sub.get("utt_id")
                    txt = (sub.get("translated_text") or "").strip()

                    if tool == "subtitle":
                        mode = "orig" if has_orig_audio else "mute"
                        target_d = raw_d
                        audio_idx = None
                        audio_speed = 1.0
                        sub_dur = raw_d
                    elif sub["type"] == "speech" and uid is not None and uid in tts_paths_map:
                        tp = tts_paths_map.pop(uid)
                        tts_d = tts_durs_map.pop(uid, raw_d)
                        audio_idx = len(sub_audio_paths)
                        sub_audio_paths.append(tp)
                        mode = "tts"

                        safe_tts_d = tts_d + 0.06
                        if safe_tts_d <= raw_d:
                            target_d = raw_d
                            audio_speed = 1.0
                            sub_dur = round(min(target_d, tts_d), 3)
                        elif safe_tts_d <= raw_d * MAX_DUB_AUDIO_SPEED:
                            target_d = raw_d
                            audio_speed = round(max(1.0, min(MAX_DUB_AUDIO_SPEED, safe_tts_d / max(0.25, raw_d))), 4)
                            sub_dur = round(min(target_d, tts_d / audio_speed), 3)
                        else:
                            max_slow_d = round(raw_d * MAX_VIDEO_SLOWDOWN, 3)
                            needed_d = round(tts_d / MAX_DUB_AUDIO_SPEED, 3)
                            if needed_d <= max_slow_d:
                                target_d = needed_d
                                audio_speed = MAX_DUB_AUDIO_SPEED
                                sub_dur = target_d
                            else:
                                target_d = round(max(max_slow_d, tts_d / MAX_OVERFLOW_ATEMPO), 3)
                                audio_speed = round(max(MAX_DUB_AUDIO_SPEED, min(MAX_OVERFLOW_ATEMPO, tts_d / target_d)), 4)
                                sub_dur = round(min(target_d, tts_d / audio_speed), 3)
                    else:
                        mode = "orig" if (preserve_orig and has_orig_audio) else "mute"
                        target_d = raw_d
                        audio_idx = None
                        audio_speed = 1.0
                        sub_dur = raw_d

                    timeline.append({
                        "rel_start": rel_s,
                        "raw_dur": raw_d,
                        "target_dur": round(target_d, 3),
                        "mode": mode,
                        "audio_idx": audio_idx,
                        "audio_speed": audio_speed,
                        "out_start": round(out_cursor, 3),
                        "sub_dur": round(sub_dur, 3),
                        "text": txt,
                    })
                    out_cursor += target_d

                rc["_timeline"] = timeline
                rc["_sub_audio_paths"] = sub_audio_paths
                rc["_target_dur"] = round(max(0.35, out_cursor), 3)
                rc["_wm_t0"] = round(cum_t, 3)
                cum_t += rc["_target_dur"]

            if not workers_ready:
                async with progress_lock:
                    producer_note = "MINGALA AI Engine ချိတ်ဆက်နေပါသည်..."
                    update_job(build_stage_payload())
                online_workers, init_errs = await workers_init_task
                if not online_workers:
                    raise RuntimeError(f"NODE_CONNECT: {' | '.join(init_errs)}")
                node_capacity = min(16, max(MAX_TOTAL_SLOTS, len(online_workers) * 3))
                slot_sem = asyncio.Semaphore(node_capacity)
                render_sem = asyncio.Semaphore(node_capacity)
                workers_ready = True
                if hook_chunk_ready is not None:
                    render_tasks.append(asyncio.create_task(handle_one_render_chunk(hook_chunk_ready)))
                    hook_chunk_ready = None

            for rc in b_rchunks:
                render_tasks.append(asyncio.create_task(handle_one_render_chunk(rc)))

            async with progress_lock:
                producer_note = f"Block {b_idx + 1}/{num_blocks} Render လွှတ်ပြီး" if b_idx < num_blocks - 1 else ""
                update_job(build_stage_payload())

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
        update_job({"status": "merging", "active_stage": "merging", "video_pct": 99, "stage_text": "Final Video ပေါင်းစည်းနေသည်... (99%)"})

        final_mp4 = work_dir / f"MINGALA_{job_id}.mp4"
        await merge_chunks_zero_drift(results, work_dir, final_mp4)

        if not final_mp4.exists() or final_mp4.stat().st_size < 10000:
            raise RuntimeError("RENDER_SEG final_mp4 empty or missing")

        # QA Check Stage ကို ဖယ်ရှားပြီး တိုက်ရိုက် 48h Storage သို့ သိမ်းဆည်းမည်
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
            "active_stage": "completed",
            "transcribe_pct": 100,
            "translate_pct": 100,
            "voice_pct": 100,
            "video_pct": 100,
            "sound_notified": False,
            "qa_report": {"passed": True, "errors": [], "warnings": [], "skipped": True},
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
        for t in tts_tasks_by_uid.values():
            if not t.done():
                t.cancel()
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
        for t in tts_tasks_by_uid.values():
            if not t.done():
                t.cancel()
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
import asyncio
import base64
import importlib
import json
import re
from pathlib import Path
from typing import Any, Dict, List, Optional
import edge_tts
import httpx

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

LEGACY_VOICE_MAP: Dict[str, str] = {}
_HAS_RUBBERBAND: Optional[bool] = None


def get_public_voice_list() -> List[Dict[str, str]]:
    """User UI တွင် ပြသရန် နည်းပညာအမည် လုံးဝမပါသော Voice Model (၁၄) မျိုး စာရင်း"""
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
    # English / Chinese / Thai Neural Voices (ဥပမာ en-US-ChristopherNeural) ဖြစ်ပါက မူရင်းအတိုင်း တိုက်ရိုက်သုံးမည်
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


async def _synthesize_base_audio(text: str, preset: Dict[str, Any], raw_out_path: Path, direct_speed: float = 1.0):
    """Base Voice (Nara Mini v1 ONNX သို့မဟုတ် Neural Voice) မှ အခြေခံအသံ ထုတ်ယူခြင်း"""
    base_voice = preset.get("base_voice", "")
    nara_onnx_dir = Path(__file__).resolve().parent / "models" / "nara_mini_v1"

    # Nara Mini v1 Local ONNX Model ဖိုင်များ ရှိနေပြီး base_voice ကိုက်ညီပါက တိုက်ရိုက် Run မည်
    if (
        base_voice in ("shoon", "thazin", "ko-banyar", "htet-myat")
        and nara_onnx_dir.exists()
        and (nara_onnx_dir / "model_quantized.onnx").exists()
    ):
        try:
            sf_mod = importlib.import_module("soundfile")
            runner_mod = importlib.import_module("nara_onnx_runner")
            wav_arr, sr = await asyncio.to_thread(
                runner_mod.synthesize_nara_base, text, base_voice, str(nara_onnx_dir)
            )
            sf_mod.write(str(raw_out_path), wav_arr, sr)
            if raw_out_path.exists() and raw_out_path.stat().st_size > 100:
                return
        except Exception:
            pass

    neural_voice = preset.get("fallback_neural", "my-MM-ThihaNeural")
    if preset.get("raw_passthrough"):
        rate_pct = int(round((max(0.7, min(1.5, float(direct_speed or 1.0))) - 1.0) * 100))
        rate_str = f"{'+' if rate_pct >= 0 else ''}{rate_pct}%"
    else:
        rate_str = "+0%"

    comm = edge_tts.Communicate(text, neural_voice, rate=rate_str, pitch="+0Hz")
    await comm.save(str(raw_out_path))


async def apply_human_voice_sculpting(
    raw_in: Path,
    final_mp3: Path,
    preset: Dict[str, Any],
    user_speed: float = 1.0,
):
    """Formant-Preserved Pitch + Voice Color EQ + Broadcast Compressor ဖြင့် သဘာဝကျကျ အသံပုံဖော်ခြင်း"""
    semitones = float(preset.get("semitones", 0.0))
    base_tempo = float(preset.get("tempo", 1.0))
    total_tempo = max(0.75, min(1.45, base_tempo * float(user_speed or 1.0)))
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
            # Formant-Safe Micro-Pitch + Compensation EQ (ကြွက်သံ/ကြောင်သံ လုံးဝမထွက်စေရန်)
            safe_ratio = max(0.915, min(1.060, pitch_ratio))
            atempo_val = max(0.65, min(1.60, total_tempo / safe_ratio))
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

    # Studio Broadcast Polish (အသံအတိုးအကျယ် ညီညာကြည်လင်စေရန်)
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
    """မူရင်း သီဟ/နီလာ နှင့် အသံမော်ဒယ် ၁၂ မျိုးထဲမှ ရွေးချယ်ထားသော အသံဖြင့် အသံဖိုင်ထုတ်ပေးခြင်း"""
    clean_text = (text or "").strip()
    if not clean_text:
        return
    preset = resolve_voice_preset(voice_id)

    # မူရင်း သီဟ/နီလာ နှင့် အခြား Native Neural အသံများကို မူရင်းအသံအစစ်အတိုင်း တိုက်ရိုက်ထုတ်ပေးမည်
    if preset.get("raw_passthrough"):
        await _synthesize_base_audio(clean_text, preset, out_mp3, direct_speed=speed_mult)
        return

    tmp_raw = out_mp3.with_suffix(".raw.mp3")
    try:
        await _synthesize_base_audio(clean_text, preset, tmp_raw)
        await apply_human_voice_sculpting(tmp_raw, out_mp3, preset, user_speed=speed_mult)
    finally:
        tmp_raw.unlink(missing_ok=True)


async def _get_audio_duration(path: Path) -> float:
    code, out, _ = await _run_ffmpeg([
        "ffprobe", "-v", "quiet", "-print_format", "json", "-show_format", str(path)
    ])
    if code != 0 or not out:
        return 0.0
    try:
        return float(json.loads(out).get("format", {}).get("duration", 0.0))
    except Exception:
        return 0.0


async def _detect_silence_midpoints(audio_path: Path) -> List[float]:
    """၁ မိနစ်စာ အသံဖိုင်ထဲမှ စကားရပ် (Silence Pause) အလယ်မှတ်များကို ရှာဖွေခြင်း"""
    _, _, err = await _run_ffmpeg([
        "ffmpeg", "-threads", "1", "-i", str(audio_path),
        "-af", "silencedetect=noise=-34dB:d=0.18",
        "-f", "null", "-",
    ])
    midpoints = []
    cur_s = None
    for line in err.splitlines():
        ms = re.search(r"silence_start:\s*([\d\.]+)", line)
        me = re.search(r"silence_end:\s*([\d\.]+)", line)
        if ms:
            cur_s = float(ms.group(1))
        elif me and cur_s is not None:
            e_val = float(me.group(1))
            midpoints.append(round((cur_s + e_val) / 2.0, 3))
            cur_s = None
    return midpoints


async def synthesize_1min_batch_studio_tts(
    batch_items: List[Dict[str, Any]],
    voice_id: str,
    gemini_keys: List[str],
    chunks_dir: Path,
    speed_mult: float = 1.0,
) -> Dict[int, Path]:
    """
    ၁ မိနစ်စာ စာသားအတွဲ (Batch) ကို API တစ်ကြိမ်တည်းဖြင့် အသံထုတ်ပြီး
    စကားလုံး တစ်ဝက်တစ်ပျက် မပြတ်စေရန် Silence Pause နေရာများမှ တိကျစွာ ပြန်ဖြတ်ထုတ်ပေးခြင်း
    """
    valid_items = [it for it in batch_items if (it.get("translated_text") or "").strip()]
    if not valid_items:
        return {}

    if len(valid_items) == 1:
        idx = valid_items[0]["index"]
        out_p = chunks_dir / f"tts_{idx:04d}.mp3"
        await synthesize_mingala_voice(valid_items[0]["translated_text"], voice_id, out_p, speed_mult=speed_mult)
        return {idx: out_p} if out_p.exists() else {}

    preset = resolve_voice_preset(voice_id)
    studio_speaker = (
        voice_id
        if voice_id not in MINGALA_VOICE_MODELS and not voice_id.endswith("Neural")
        else ("Puck" if preset["gender"] == "male" else "Aoede")
    )

    combined_script = "\n\n".join(it["translated_text"].strip() for it in valid_items)
    batch_tag = f"batch_{valid_items[0]['index']:04d}"
    raw_batch_wav = chunks_dir / f"{batch_tag}_raw.wav"
    sculpted_batch_mp3 = chunks_dir / f"{batch_tag}_full.mp3"

    batch_audio_ok = False
    async with httpx.AsyncClient(timeout=90.0) as client:
        for gk in (gemini_keys or []):
            clean_k = (gk or "").strip()
            if not clean_k:
                continue
            try:
                url = f"https://generativelanguage.googleapis.com/v1beta/models/gemini-2.5-flash-preview-tts:generateContent?key={clean_k}"
                payload = {
                    "contents": [{
                        "parts": [{
                            "text": f"Read this narration naturally with brief pauses between paragraphs:\n\n{combined_script}"
                        }]
                    }],
                    "generationConfig": {
                        "responseModalities": ["AUDIO"],
                        "speechConfig": {
                            "voiceConfig": {
                                "prebuiltVoiceConfig": {"voiceName": studio_speaker}
                            }
                        },
                    },
                }
                res = await client.post(url, json=payload)
                if res.status_code == 200:
                    data = res.json()
                    parts = data.get("candidates", [{}])[0].get("content", {}).get("parts", [])
                    for p in parts:
                        inline = p.get("inlineData") or {}
                        if inline.get("data"):
                            pcm_bytes = base64.b64decode(inline["data"])
                            pcm_tmp = chunks_dir / f"{batch_tag}.pcm"
                            pcm_tmp.write_bytes(pcm_bytes)
                            code, _, _ = await _run_ffmpeg([
                                "ffmpeg", "-y", "-f", "s16le", "-ar", "24000", "-ac", "1",
                                "-i", str(pcm_tmp), str(raw_batch_wav),
                            ])
                            pcm_tmp.unlink(missing_ok=True)
                            if code == 0 and raw_batch_wav.exists():
                                batch_audio_ok = True
                                break
                if batch_audio_ok:
                    break
            except Exception:
                continue

    # Studio API မအောင်မြင်ပါက MINGALA Voice Engine ဖြင့် အလိုအလျောက် တစ်ပိုင်းချင်း ထုတ်ပေးမည်
    if not batch_audio_ok:
        out_map: Dict[int, Path] = {}
        for it in valid_items:
            idx = it["index"]
            out_p = chunks_dir / f"tts_{idx:04d}.mp3"
            await synthesize_mingala_voice(it["translated_text"], voice_id, out_p, speed_mult=speed_mult)
            if out_p.exists():
                out_map[idx] = out_p
        return out_map

    try:
        await apply_human_voice_sculpting(raw_batch_wav, sculpted_batch_mp3, preset, user_speed=speed_mult)
        total_dur = await _get_audio_duration(sculpted_batch_mp3)
        silences = await _detect_silence_midpoints(sculpted_batch_mp3)

        char_lengths = [max(1, len(it["translated_text"].strip())) for it in valid_items]
        total_chars = sum(char_lengths)

        cut_points = [0.0]
        cum_chars = 0
        for c_len in char_lengths[:-1]:
            cum_chars += c_len
            est_t = total_dur * (cum_chars / total_chars)
            prev_cut = cut_points[-1]
            nearby = [s for s in silences if (prev_cut + 0.35) < s < (total_dur - 0.35) and abs(s - est_t) <= 1.6]
            chosen_cut = min(nearby, key=lambda s: abs(s - est_t)) if nearby else round(est_t, 3)
            cut_points.append(max(prev_cut + 0.3, min(total_dur - 0.3, chosen_cut)))
        cut_points.append(total_dur)

        out_map = {}
        for i, it in enumerate(valid_items):
            idx = it["index"]
            s_t = cut_points[i]
            e_t = cut_points[i + 1]
            seg_mp3 = chunks_dir / f"tts_{idx:04d}.mp3"
            code, _, _ = await _run_ffmpeg([
                "ffmpeg", "-y", "-threads", "1",
                "-ss", f"{s_t:.3f}", "-to", f"{e_t:.3f}",
                "-i", str(sculpted_batch_mp3),
                "-c:a", "libmp3lame", "-b:a", "128k",
                str(seg_mp3),
            ])
            if code == 0 and seg_mp3.exists() and seg_mp3.stat().st_size > 100:
                out_map[idx] = seg_mp3
        return out_map
    finally:
        raw_batch_wav.unlink(missing_ok=True)
        sculpted_batch_mp3.unlink(missing_ok=True)
import asyncio
import contextlib
import importlib.util
import itertools
import json
import logging
import os
import re
import shutil
import sys
import tempfile
import time
from asyncio.subprocess import DEVNULL, PIPE
from collections import deque
from pathlib import Path

from pyrogram import Client, enums, filters
from pyrogram.types import InlineKeyboardButton, InlineKeyboardMarkup, Message

try:
    from pyrogram.session import Session
    Session.WAIT_TIMEOUT = 30  # slow mobile uploads: wait longer than the default 15s before a request counts as failed
except Exception:
    pass

logging.basicConfig(level=logging.INFO)
log = logging.getLogger("bot")

BASE = Path(__file__).resolve().parent

# api_id / api_hash are built in, so only BOT_TOKEN has to be set (keep the repo PRIVATE).
cfg = {"api_id": 36763291, "api_hash": "2d76b880ac21ef0a5835ee67da05b264"}
try:
    cfg.update(json.loads((BASE / "memirbot_config.json").read_text()))
except FileNotFoundError:
    pass

TOKEN = os.environ.get("BOT_TOKEN") or cfg.get("bot_token", "")
if not TOKEN or "PUT_BOT_TOKEN" in TOKEN:
    sys.exit("No token. Run with BOT_TOKEN=... python memirbot.py")

MAX_SIZE = 2000 * 1024 * 1024  # ~2GB, MTProto limit
MAX_QUEUE = int(os.environ.get("MAX_QUEUE", "200"))  # files waiting per chat
POS_LIMIT = 30                 # exact queue positions are shown for the first 30 waiting files
BATCH_WAIT = 2.5               # seconds of quiet before asking about renaming
VIDEO_EXTS = {".mp4", ".mkv", ".avi", ".mov", ".webm", ".flv", ".wmv", ".m4v", ".3gp", ".ts"}
OK_PIX = {"yuv420p", "yuvj420p"}  # pixel formats every device can play
STALL_SECONDS = 180               # kill ffmpeg if it shows no activity for this long
HW_STALL_SECONDS = 60             # hardware encoder gets less time before falling back
HW_ENCODE = os.environ.get("HW_ENCODE", "0") == "1"   # HW_ENCODE=1 enables hardware encoding (faster, lower quality)
COPY_HEVC = os.environ.get("COPY_HEVC", "1") != "0"  # HEVC is copied as-is (same size/quality); COPY_HEVC=0 re-encodes it to H.264
MAX_TRANSFERS = int(os.environ.get("MAX_TRANSFERS", "1"))  # parallel Telegram transfers (lower = steadier on weak networks)
FAST_PARTS = int(os.environ.get("FAST_PARTS", "1"))         # parallel connections per download; FAST_PARTS=1 turns it off
UPLOAD_PROFILE = "balanced"  # for the optional fast upload: conservative | balanced | aggressive
PREFETCH = os.environ.get("PREFETCH", "0") != "0"           # PREFETCH=0: never download the next file during an upload
RETRY_DELAYS = (5, 15, 30)  # seconds to wait before each retry after a network error
DEFAULT_TEMPLATE = "{n}"  # name template; {n} = the number found after "פרק" in the original name (just the number by default)
PLAIN = enums.ParseMode.DISABLED  # file names contain _ and * that must not be read as markdown


def parse_target(value):
    value = (value or "").strip()
    if not value:
        return None
    if value.lstrip("-").isdigit():
        return int(value)
    return value if value.startswith("@") else "@" + value


# Every finished file is also copied to this bot/chat (TARGET_BOT=@username or a chat id)
TARGET = parse_target(os.environ.get("TARGET_BOT") or cfg.get("target_bot"))
FORWARD = {"on": TARGET is not None}  # toggled with /forward

# Each chat has its own ordered queue. Different chats run in parallel,
# but only CONVERT_JOBS ffmpeg conversions run at the same time (1 on the phone).
QUEUES: dict[int, deque] = {}
JOBS: dict = {}       # uid -> Job, for the per-file cancel buttons
UIDS = itertools.count(1)
CONTROL: dict = {}    # chat id -> the one "stop everything" message
RESUME: dict = {}     # chat id -> asyncio.Event; cleared while the queue is paused
WORKERS: dict[int, asyncio.Task] = {}
CONVERT_JOBS = max(1, int(os.environ.get("CONVERT_JOBS", "1")))  # parallel ffmpeg jobs (a server with several cores can use more)
FILE_PAUSE = max(0, int(os.environ.get("FILE_PAUSE", "10")))  # seconds to rest between files, so Telegram does not rate-limit the bot
CONVERT_SEM = asyncio.Semaphore(CONVERT_JOBS)
PACE = {"pause": FILE_PAUSE}  # current rest between files: grows after a Telegram flood wait, shrinks again when all is calm

app = Client(
    "vidbot",
    api_id=cfg["api_id"],
    api_hash=cfg["api_hash"],
    bot_token=TOKEN,
    in_memory=True,  # no session file, avoids sqlite problems on shared storage
    max_concurrent_transmissions=max(MAX_TRANSFERS, FAST_PARTS),
)


# ---------- job / queue ----------

class Job:
    def __init__(self, message: Message, name: str):
        self.message = message
        self.name = name          # original file name
        self.mode: str | None = None  # "stream" = direct-view video, "file" = document
        self.fast_upload = False      # chosen per batch with the ⚡ button
        self.manual: str | None = None   # name typed by hand for this file
        self.cancelled = False
        self.requeue = False          # set by a hard pause: the file goes back to the front of the queue
        self.task: asyncio.Task | None = None
        self.uid = next(UIDS)
        JOBS[self.uid] = self
        self.accel_on = False         # True while the accelerator is really in use
        self.out_name: str | None = None  # custom name chosen by the user (with extension)
        self.tmp = tempfile.mkdtemp(prefix="vidbot_")
        suffix = Path(name).suffix or ".bin"
        self.src = str(Path(self.tmp) / ("in" + suffix))
        self.status: Message | None = None
        self.shown = ""  # last status text, so identical edits are skipped
        self.dl: asyncio.Task | None = None
        self.active = False

    def send_name(self) -> str:
        if self.out_name:
            return self.out_name
        return self.name if self.mode == "file" else Path(self.name).stem + ".mp4"


async def say(job: Job, text: str, button: bool = True):
    if job.status is None or text == job.shown:
        return
    job.shown = text
    try:
        await job.status.edit_text(text, parse_mode=PLAIN, reply_markup=cancel_kb(job) if button else None)
    except Exception:
        pass


def fast_tag(job: Job) -> str:
    return " ⚡" if job.fast_upload else ""  # this file was set for the fast upload


def make_progress(job: Job, label: str):
    last = [0.0]
    started = [None]

    async def cb(current: int, total: int):
        now = time.monotonic()
        if started[0] is None:
            started[0] = now
        if now - last[0] < 10 and current < total:
            return
        last[0] = now
        elapsed = max(now - started[0], 0.001)
        speed = f" · {current / elapsed / 1e6:.1f}MB/s" if current and now - started[0] > 1 else ""
        await say(job, f"{label} {current * 100 // max(total, 1)}%{speed}")

    return cb


CHUNK = 1024 * 1024        # Pyrogram's get_file works in 1 MiB chunks
SEG_CHUNKS = 4             # each ranged request fetches 4 MiB
FAST_MIN = 16 * CHUNK      # smaller files are downloaded the normal way
FAST = {"fails": 0}


async def fast_download(client, message: Message, path: str, progress=None):
    # download several ranges of the file at the same time over separate connections
    from pyrogram.file_id import FileId

    media = message.video or message.document
    size = media.file_size or 0
    file_id = FileId.decode(media.file_id)
    total_chunks = (size + CHUNK - 1) // CHUNK
    segments = deque((start, min(SEG_CHUNKS, total_chunks - start)) for start in range(0, total_chunks, SEG_CHUNKS))
    done = [0]

    fd = os.open(path, os.O_RDWR | os.O_CREAT | os.O_TRUNC, 0o644)
    try:
        os.ftruncate(fd, size)

        async def part():
            while segments:
                start, count = segments.popleft()
                pos = start * CHUNK
                got = 0
                async for chunk in client.get_file(file_id, size, count, start):
                    if len(chunk) != min(CHUNK, size - pos):
                        raise RuntimeError("unexpected chunk size, fast download is not compatible")
                    os.pwrite(fd, chunk, pos)
                    pos += len(chunk)
                    got += 1
                    done[0] += len(chunk)
                    if progress:
                        await progress(done[0], size)
                if got != count:
                    raise RuntimeError("short segment")

        tasks = [asyncio.create_task(part()) for _ in range(max(1, FAST_PARTS))]
        try:
            await asyncio.gather(*tasks)
        except BaseException:
            for t in tasks:
                t.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)
            raise
    finally:
        os.close(fd)
    if os.path.getsize(path) != size or done[0] != size:
        raise RuntimeError("size mismatch after fast download")


async def same_dc(message: Message) -> bool:
    # The fast download opens several connections. For a file stored on a different Telegram data
    # center that means several slow handshakes with it, so those files use one normal connection.
    try:
        from pyrogram.file_id import FileId
        media = message.video or message.document
        file_dc = FileId.decode(media.file_id).dc_id
        home_dc = await app.storage.dc_id()
    except Exception:
        return True  # cannot tell: try the fast way, the fallback covers a failure
    if file_dc != home_dc:
        log.info("the file is on DC%s and the bot on DC%s: normal download", file_dc, home_dc)
        return False
    return True


async def download(job: Job):
    progress = make_progress(job, "⬇️ מוריד")
    media = job.message.video or job.message.document
    size = (media.file_size or 0) if media else 0
    if FAST_PARTS > 1 and size >= FAST_MIN and FAST["fails"] < 2 and await same_dc(job.message):
        try:
            await fast_download(app, job.message, job.src, progress)
            log.info("fast download OK (%d parts, %.1f MB)", FAST_PARTS, size / 1e6)
        except Exception as e:
            FAST["fails"] += 1
            log.warning("fast download failed, using the normal one: %s", e)
            try:
                os.remove(job.src)
            except OSError:
                pass
            await job.message.download(file_name=job.src, progress=progress)
    else:
        await job.message.download(file_name=job.src, progress=progress)
    if not job.active:
        q = QUEUES.get(job.message.chat.id)
        if q and job in q:
            await say(job, wait_text(list(q).index(job), job, downloaded=True))


def ensure_download(job: Job):
    if job.dl is None:
        job.dl = asyncio.create_task(download(job))


def wait_text(index: int, job: Job, downloaded=None) -> str:
    # index = place in the queue; 0 is the file being processed
    done = downloaded if downloaded is not None else (job.dl is not None and job.dl.done())
    base = "✅ ירד, ממתין בתור" if done else "⏳ בתור"
    if is_paused(job.message.chat.id):
        base = "⏸ מושהה" + (" · ירד" if done else "")
    text = f"{base} (מקום {index + 1})" if index + 1 <= POS_LIMIT else base
    return text + fast_tag(job)


REFRESHERS: dict[int, asyncio.Task] = {}
DIRTY: set = set()


async def refresh_positions(chat_id: int):
    # re-number the waiting files after one is finished (slowly, to stay under Telegram's edit limits)
    while True:
        DIRTY.discard(chat_id)
        q = QUEUES.get(chat_id)
        if not q:
            return
        for index, job in enumerate(list(q)[:11]):  # only the nearest waiting files, a long queue would mean hundreds of edits
            if index == 0 or job.active or job.status is None:
                continue
            if job.dl is not None and not job.dl.done():
                continue  # its download progress is on screen
            before = job.shown
            await say(job, wait_text(index, job))
            if job.shown != before:
                await asyncio.sleep(2.5)
        if chat_id not in DIRTY:
            return


def schedule_refresh(chat_id: int):
    task = REFRESHERS.get(chat_id)
    if task and not task.done():
        DIRTY.add(chat_id)
        return
    REFRESHERS[chat_id] = asyncio.create_task(refresh_positions(chat_id))


def discard_job(job: Job):
    JOBS.pop(job.uid, None)
    if job.dl and not job.dl.done():
        job.dl.cancel()
    shutil.rmtree(job.tmp, ignore_errors=True)


# ---------- naming ----------

def sanitize(raw: str) -> str:
    name = re.sub(r'[\\/:*?"<>|\x00-\x1f]', "", raw).strip().strip(".").strip()
    return name[:120]


def final_name(raw: str, job: Job):
    # returns the full file name, or None to keep the original name
    ext = (Path(job.name).suffix or ".mp4") if job.mode == "file" else ".mp4"
    name = sanitize(raw)
    if not name or name == "-":
        return None
    suffix = Path(name).suffix.lower()
    if suffix in VIDEO_EXTS or suffix == ext.lower():
        name = name[: -len(suffix)]  # drop an extension the user typed, use the right one
    name = name.strip().strip(".").strip()
    return (name + ext) if name else None


def name_list(jobs, limit: int = 15) -> str:
    lines = [f"{i}. {j.name}" for i, j in enumerate(jobs[:limit], 1)]
    if len(jobs) > limit:
        lines.append(f"... ועוד {len(jobs) - limit}")
    return "\n".join(lines)


# number after the word "פרק" (also פ8 in ע4פ8, Episode / Ep / E05 / S01E05) in the original file name
EP_RE = re.compile(r"(?:פרק|(?<![A-Za-z])(?:episode|ep))\s*[-_.:#]*\s*(\d{1,4})(?!\d)", re.I)
E_RE = re.compile(r"(?<![A-Za-z])e(\d{1,4})(?!\d)", re.I)  # E05, S02E05, Avatar.E5
HEP_RE = re.compile(r"(?<![\u05d0-\u05ea])פ[\s\-_.:#'’\"]*(\d{1,4})(?!\d)")  # ע4פ8 = season 4 episode 8


def extract_number(name: str):
    stem = Path(name).stem
    m = EP_RE.search(stem) or HEP_RE.search(stem) or E_RE.search(stem)
    return str(int(m.group(1))) if m else None  # "05" -> "5"


def short(text: str, limit: int = 38) -> str:
    return text if len(text) <= limit else text[: limit - 1] + "…"


TOKENS = {"{n}": "‹מספר מהשם›", "{i}": "‹מספר רץ›"}


def show_template(t: str) -> str:
    for token, label in TOKENS.items():
        t = t.replace(token, label)
    return t or "(ריקה)"


def result_name(batch, job: Job):
    # the final file name under the current rules, or None to keep the original name
    if job.manual is not None:
        return final_name(job.manual, job)
    template = batch.template
    digits = None
    if "{n}" in template:
        digits = extract_number(job.name)
        if digits is None:
            return None
    index = batch.jobs.index(job) + 1
    return final_name(template.replace("{n}", digits or "").replace("{i}", str(index)), job)


def extraction_preview(batch):
    # returns (message text, how many files got a name)
    found = 0
    seen: set = set()
    dups: set = set()
    lines = []
    for i, job in enumerate(batch.jobs, 1):
        new = result_name(batch, job)
        if new is None:
            shown = "❓ לא נמצא מספר (נשאר השם המקורי)"
        else:
            found += 1
            if new in seen:
                dups.add(new)
            seen.add(new)
            shown = ("✏️ " if job.manual is not None else "") + new
        if i <= 15:
            lines.append(f"{i}. {short(job.name)}\n    ← {shown}")
    if len(batch.jobs) > 15:
        lines.append(f"... ועוד {len(batch.jobs) - 15}")
    text = (
        'המספר נלקח מהשם המקורי: אחרי "פרק", "פ" (כמו ע4פ8) או E.\n\n'
        + "\n".join(lines)
        + f"\n\nתבנית: {show_template(batch.template)}"
    )
    if dups:
        text += "\n⚠️ שמות כפולים: " + ", ".join(sorted(dups))
    text += (
        "\n\n• 🧩 תבנית שם: לבחור איך השם בנוי"
        "\n• ✏️ שנה קובץ בודד: לשינוי ידני של קובץ מיוחד"
        "\n• קובץ בלי מספר נשאר עם השם המקורי"
    )
    return text, found


# ---------- ffmpeg helpers ----------

async def run(*cmd: str) -> bytes:
    proc = await asyncio.create_subprocess_exec(*cmd, stdin=DEVNULL, stdout=PIPE, stderr=PIPE)
    out, err = await proc.communicate()
    if proc.returncode != 0:
        raise RuntimeError(err.decode(errors="ignore")[-500:])
    return out


async def probe(path: str) -> dict:
    out = await run(
        "ffprobe", "-v", "error",
        "-show_entries",
        "stream=codec_type,codec_name,pix_fmt,width,height:format=duration,format_name,bit_rate",
        "-of", "json", path,
    )
    data = json.loads(out)
    video = next((s for s in data["streams"] if s["codec_type"] == "video"), None)
    audio = next((s for s in data["streams"] if s["codec_type"] == "audio"), None)
    if not video:
        raise RuntimeError("no video stream")
    return {
        "vcodec": video["codec_name"],
        "pix_fmt": video.get("pix_fmt"),
        "acodec": audio["codec_name"] if audio else None,
        "width": int(video.get("width") or 0),
        "height": int(video.get("height") or 0),
        "duration": int(float(data["format"].get("duration") or 0)),
        "format": data["format"].get("format_name", ""),
        "bitrate": int(data["format"].get("bit_rate") or 0),
    }


def has_faststart(path: str) -> bool:
    # True if the moov atom comes before the media data (starts streaming instantly)
    try:
        with open(path, "rb") as f:
            while True:
                hdr = f.read(8)
                if len(hdr) < 8:
                    return False
                size = int.from_bytes(hdr[:4], "big")
                kind = hdr[4:8]
                if kind == b"moov":
                    return True
                if kind == b"mdat":
                    return False
                if size == 1:
                    size = int.from_bytes(f.read(8), "big")
                    if size < 16:
                        return False
                    f.seek(size - 16, 1)
                elif size < 8:
                    return False
                else:
                    f.seek(size - 8, 1)
    except Exception:
        return False


def video_ok(info: dict) -> bool:
    return info["vcodec"] == "h264" and info["pix_fmt"] in OK_PIX


def send_as_is(info: dict, src: str) -> bool:
    # already a streamable H.264/AAC mp4: no conversion at all
    return (
        Path(src).suffix.lower() in {".mp4", ".m4v"}
        and "mp4" in info["format"]
        and video_ok(info)
        and info["acodec"] in (None, "aac")
        and has_faststart(src)
    )


def ffmpeg_cmd(src: str, dst: str, vargs: list, aargs: list) -> list:
    return [
        "ffmpeg", "-y", "-nostdin", "-hide_banner", "-loglevel", "error",
        "-progress", "pipe:1", "-nostats",
        "-i", src,
        "-map", "0:v:0", "-map", "0:a:0?", "-sn", "-dn",  # skip subtitles/data that break mp4
        *vargs, *aargs,
        "-movflags", "+faststart", dst,
    ]


async def run_ffmpeg(job: Job, cmd: list, total: int, tag: str, stall: int) -> None:
    log.info("ffmpeg start (%s)", tag)
    started = time.monotonic()
    proc = await asyncio.create_subprocess_exec(*cmd, stdin=DEVNULL, stdout=PIPE, stderr=PIPE)
    err_task = asyncio.create_task(proc.stderr.read())
    done = 0.0
    speed = ""
    last = 0.0
    state = {"alive": time.monotonic(), "stalled": False}

    async def watchdog():
        # kill ffmpeg if it shows no activity at all for too long
        while proc.returncode is None:
            await asyncio.sleep(5)
            if time.monotonic() - state["alive"] > stall:
                state["stalled"] = True
                proc.kill()
                return

    dog = asyncio.create_task(watchdog())
    try:
        while True:
            raw = await proc.stdout.readline()
            if not raw:
                break
            state["alive"] = time.monotonic()
            line = raw.decode(errors="ignore").strip()
            if line.startswith(("out_time_us=", "out_time_ms=")):
                try:
                    done = int(line.split("=", 1)[1]) / 1_000_000
                except ValueError:
                    pass
            elif line.startswith("speed="):
                speed = line.split("=", 1)[1].strip()
            elif line.startswith("progress="):
                now = time.monotonic()
                if now - last >= 4:
                    last = now
                    if total:
                        pct = min(int(done * 100 / total), 100)
                        text = f"⚙️ ממיר {pct}%" if pct < 100 else "⚙️ מסיים..."
                    else:
                        text = "⚙️ ממיר..."
                    if speed and speed != "N/A":
                        text += f" ({speed})"
                    await say(job, f"{text} · {tag}")
        await proc.wait()
        err = (await err_task).decode(errors="ignore")[-500:]
        if state["stalled"]:
            raise RuntimeError("ffmpeg נתקע בלי התקדמות")
        if proc.returncode != 0:
            raise RuntimeError(err)
        log.info("ffmpeg done in %.1fs (%s)", time.monotonic() - started, tag)
    finally:
        dog.cancel()
        if proc.returncode is None:
            proc.kill()


# Hardware H.264 encoder (Android MediaCodec). Opt-in only: HW_ENCODE=1
HW = {"available": None, "fails": 0}


async def hw_available() -> bool:
    if not HW_ENCODE:
        return False
    if HW["available"] is None:
        try:
            out = await run("ffmpeg", "-hide_banner", "-encoders")
            HW["available"] = b"h264_mediacodec" in out
        except Exception:
            HW["available"] = False
        log.info("h264_mediacodec available: %s", HW["available"])
    return bool(HW["available"]) and HW["fails"] < 2


def target_bitrate(src: str, info: dict) -> int:
    # bitrate that keeps an H.264 re-encode visually equal to the source without ballooning the size
    total_bps = info["bitrate"] or (os.path.getsize(src) * 8 // max(info["duration"], 1))
    video_bps = max(total_bps - 192_000, 500_000)
    factor = 1.6 if info["vcodec"] in {"hevc", "vp9", "av1"} else 1.2
    vb = int(min(max(video_bps * factor, 2_000_000), 100_000_000))
    if info["duration"]:
        vb = min(vb, int(1_800_000_000 * 8 / info["duration"]))  # keep the result under 2GB
    return vb


async def to_streamable(job: Job, src: str, dst: str, info: dict) -> None:
    # copy whatever is already compatible; re-encode only what must be
    if info["acodec"] is None:
        aargs = ["-an"]
    elif info["acodec"] == "aac":
        aargs = ["-c:a", "copy"]
    else:
        aargs = ["-c:a", "aac", "-b:a", "192k"]
    total = info["duration"]

    if video_ok(info):
        await run_ffmpeg(job, ffmpeg_cmd(src, dst, ["-c:v", "copy"], aargs),
                         total, "העתקה", STALL_SECONDS)
        return

    if COPY_HEVC and info["vcodec"] == "hevc":
        await run_ffmpeg(job, ffmpeg_cmd(src, dst, ["-c:v", "copy", "-tag:v", "hvc1"], aargs),
                         total, "העתקת HEVC", STALL_SECONDS)
        return

    if await hw_available():
        try:
            vargs = ["-c:v", "h264_mediacodec", "-b:v", str(target_bitrate(src, info))]
            await run_ffmpeg(job, ffmpeg_cmd(src, dst, vargs, aargs),
                             total, f"חומרה {info['vcodec']}→H.264", HW_STALL_SECONDS)
            return
        except Exception as e:
            HW["fails"] += 1
            log.warning("hardware encode failed, falling back to software: %s", e)
            await say(job, "⚙️ עובר לקידוד רגיל...")

    # software: crf 18 keeps the picture clean, maxrate keeps the file size near the source's
    vb = target_bitrate(src, info)
    vargs = [
        "-c:v", "libx264", "-preset", "veryfast", "-crf", "18",
        "-maxrate", str(vb), "-bufsize", str(vb * 2), "-pix_fmt", "yuv420p",
    ]
    await run_ffmpeg(job, ffmpeg_cmd(src, dst, vargs, aargs),
                     total, f"קידוד {info['vcodec']}→H.264", STALL_SECONDS)


async def make_thumb(src: str, dst: str, duration: int):
    try:
        t = "1" if duration > 2 else "0"
        await run("ffmpeg", "-y", "-ss", t, "-i", src, "-frames:v", "1",
                  "-vf", "scale=320:-2", "-q:v", "4", dst)
        return dst
    except Exception:
        return None


# ---------- processing ----------

async def forward_copy(client: Client, job: Job, sent):
    # copy the finished file to the target bot/chat without uploading it again
    if TARGET is None or not FORWARD["on"] or sent is None:
        return
    await say(job, f"📤 שולח ל-{TARGET}...")
    try:
        await sent.copy(TARGET)
    except Exception as e:
        log.warning("forward failed: %s", e)
        await client.send_message(
            job.message.chat.id,
            f"⚠️ לא הצלחתי לשלוח ל-{TARGET}: {str(e).strip()[:150]}",
            parse_mode=PLAIN,
        )


async def process(client: Client, job: Job):
    job.active = True
    chat_id = job.message.chat.id

    # always download and upload again, so the result is a fresh upload with a new file ID
    if not job.dl.done():
        await say(job, "⬇️ מוריד...")
    await job.dl  # raises if the download failed

    if job.mode == "file":
        async with upload_scope(client, job):
            await say(job, f"{upload_label(job)}...")
            log.info("upload start (file mode): %s, fast=%s", job.send_name(), job.accel_on)
            sent = await client.send_document(
                chat_id,
                job.src,
                file_name=job.send_name(),
                force_document=True,
                progress=make_progress(job, upload_label(job)),
            )
    else:
        dst = str(Path(job.tmp) / "out.mp4")
        thumb_path = str(Path(job.tmp) / "thumb.jpg")
        info = await probe(job.src)
        if send_as_is(info, job.src):
            out, final = job.src, info
        else:
            if CONVERT_SEM.locked():
                await say(job, "⏳ ממתין להמרה...")
            async with CONVERT_SEM:
                await say(job, "⚙️ ממיר...")
                await to_streamable(job, job.src, dst, info)
            out, final = dst, await probe(dst)

        thumb = await make_thumb(out, thumb_path, final["duration"])
        async with upload_scope(client, job):
            await say(job, f"{upload_label(job)}...")
            log.info("upload start (direct view): %s, fast=%s", job.send_name(), job.accel_on)
            sent = await client.send_video(
                chat_id,
                out,
                file_name=job.send_name(),
                caption=Path(job.send_name()).stem,  # videos show no file name in the chat, so put it in the caption
                parse_mode=PLAIN,
                width=final["width"],
                height=final["height"],
                duration=final["duration"],
                thumb=thumb,
                supports_streaming=True,
                progress=make_progress(job, upload_label(job)),
            )

    await forward_copy(client, job, sent)

    if job.status is not None:
        try:
            await job.status.delete()
        except Exception:
            pass


SPEED = {"obj": None, "tried": False}


def pyrospeed_installed() -> bool:
    try:
        return importlib.util.find_spec("pyrospeed") is not None
    except (ImportError, ValueError):
        return "pyrospeed" in sys.modules


def fast_available() -> bool:
    # installed, and not switched off after an error
    return pyrospeed_installed() and not (SPEED["tried"] and SPEED["obj"] is None)


def get_upload_accel(client):
    # builds the optional accelerator once; None if the package is missing or unusable
    if SPEED["obj"] is None and not SPEED["tried"]:
        SPEED["tried"] = True
        try:
            from pyrospeed import PyroSpeed, TransferConfig
            SPEED["obj"] = PyroSpeed(client, getattr(TransferConfig, UPLOAD_PROFILE)())
            log.info("pyrospeed ready (profile: %s)", UPLOAD_PROFILE)
        except Exception as e:
            log.warning("pyrospeed is not usable (%s). Using the normal upload.", e)
    return SPEED["obj"]


def disable_upload_accel(reason: str):
    if SPEED["obj"] is not None:
        log.warning("pyrospeed turned off, back to the normal upload: %s", reason)
    SPEED["obj"] = None
    SPEED["tried"] = True


@contextlib.asynccontextmanager
async def upload_scope(client, job: Job):
    # the fast upload applies only to files whose batch asked for it, and only inside this block
    speed = get_upload_accel(client) if job.fast_upload else None
    entered = False
    if speed is not None:
        try:
            await speed.__aenter__()
            entered = True
        except Exception as e:
            disable_upload_accel(f"could not start: {e}")
    job.accel_on = entered
    try:
        yield
    finally:
        job.accel_on = False
        if entered:
            try:
                await speed.__aexit__(None, None, None)
            except Exception as e:
                log.warning("pyrospeed cleanup failed: %s", e)


def upload_label(job: Job) -> str:
    return "⬆️ מעלה ⚡" if job.accel_on else "⬆️ מעלה"


def is_network_error(e: Exception) -> bool:
    text = f"{type(e).__name__} {e}".lower()
    if isinstance(e, (asyncio.TimeoutError, TimeoutError, ConnectionError)):
        return True
    return any(k in text for k in ("failed to invoke", "retries", "timeout", "timed out", "connection", "network"))


def dc_problem(e: Exception):
    # "... Session(dc_id=1, ...) is not started": the data center where the file lives is not reachable
    text = str(e)
    if "is not started" not in text:
        return None
    m = re.search(r"dc_id=(\d+)", text)
    return int(m.group(1)) if m else 0


async def reset_dc_session(client, dc_id: int):
    # drop a cached media session that never started, so the retry builds a fresh one
    sessions = getattr(client, "media_sessions", None)
    if not dc_id or not isinstance(sessions, dict):
        return
    session = sessions.pop(dc_id, None)
    if session is not None:
        log.info("reset the stuck media session for DC%s", dc_id)
        try:
            await session.stop()
        except Exception:
            pass


def friendly_error(e: Exception) -> str:
    dc = dc_problem(e)
    if dc is not None:
        where = f" DC{dc}" if dc else ""
        return (f"לא הצלחתי להתחבר לשרת טלגרם{where} שבו הקובץ נשמר. "
                "נסה רשת אחרת (Wi-Fi או סלולרי), או הורד את הקובץ ושלח אותו מחדש.")
    return str(e).strip()[-150:] or "שגיאה לא ידועה"


def reset_download(job: Job):
    # an upload failure keeps the downloaded file; a failed or partial download starts over
    ok = (
        job.dl is not None and job.dl.done() and not job.dl.cancelled()
        and job.dl.exception() is None and os.path.exists(job.src)
    )
    if ok:
        return
    if job.dl and not job.dl.done():
        job.dl.cancel()
    job.dl = None
    try:
        os.remove(job.src)
    except OSError:
        pass
    ensure_download(job)


def flood_seconds(e: Exception):
    # Telegram's "please wait N seconds" (FloodWait): returns N, or None if this is not a flood wait
    if type(e).__name__ != "FloodWait":
        return None
    v = getattr(e, "value", None)
    if isinstance(v, (int, float)) and v > 0:
        return int(v)
    m = re.search(r"(\d+) seconds", str(e))
    return int(m.group(1)) if m else 60


MAX_FLOOD_RETRIES = 30  # safety net, so a file can never wait forever


async def run_job(client: Client, job: Job):
    # process one file; network errors are retried automatically with growing delays,
    # and a Telegram flood wait is waited out (the file is NOT skipped)
    attempt = 0
    floods = 0
    while True:
        try:
            await process(client, job)
            if floods == 0:
                PACE["pause"] = max(FILE_PAUSE, int(PACE["pause"] * 0.8))
            return
        except Exception as e:
            secs = flood_seconds(e)
            if secs is not None and floods < MAX_FLOOD_RETRIES:
                floods += 1
                wait = secs + 5
                PACE["pause"] = min(max(PACE["pause"] * 2, 30), 600)  # work slower from now on
                log.warning("flood wait %ss, waiting then retrying the same file (%d/%d): %s", secs, floods, MAX_FLOOD_RETRIES, str(e).replace("\n", " ")[:300])
                mins = max(1, (wait + 59) // 60)
                await say(job, f"⏳ טלגרם ביקשה לחכות בערך {mins} דקות. הקובץ לא נזרק, ימשיך לבד...")
                reset_download(job)
                await asyncio.sleep(wait)
                continue
            accel_error = type(e).__module__.startswith("pyrospeed")
            if attempt < len(RETRY_DELAYS) and (is_network_error(e) or accel_error):
                if accel_error:
                    disable_upload_accel(str(e))
                delay = RETRY_DELAYS[attempt]
                log.warning("network error, retry %d/%d in %ss: %s", attempt + 1, len(RETRY_DELAYS), delay, e)
                dc = dc_problem(e)
                if dc is not None:
                    await reset_dc_session(client, dc)
                    reason = f"אין חיבור לשרת טלגרם{f' DC{dc}' if dc else ''}"
                else:
                    reason = "בעיית רשת"
                await say(job, f"🔄 {reason}. מנסה שוב ({attempt + 1}/{len(RETRY_DELAYS)}) בעוד {delay} שניות...")
                reset_download(job)
                await asyncio.sleep(delay)
                attempt += 1
                continue
            log.exception("job failed")
            await say(job, f"❌ ההמרה נכשלה: {friendly_error(e)}", button=False)
            return


async def safe_delete(msg):
    try:
        await msg.delete()
    except Exception:
        pass


def is_paused(chat_id: int) -> bool:
    ev = RESUME.get(chat_id)
    return ev is not None and not ev.is_set()


async def wait_resume(chat_id: int):
    ev = RESUME.get(chat_id)
    if ev is not None and not ev.is_set():
        await ev.wait()


def reset_for_requeue(job: Job):
    # a file stopped by a hard pause goes back to the front of the queue and restarts from scratch
    if job.dl and not job.dl.done():
        job.dl.cancel()
    job.dl = None
    job.active = False
    job.requeue = False
    job.task = None
    shutil.rmtree(job.tmp, ignore_errors=True)
    os.makedirs(job.tmp, exist_ok=True)


async def worker(client: Client, chat_id: int):
    q = QUEUES[chat_id]
    try:
        while q:
            await wait_resume(chat_id)  # blocks while the queue is paused
            job = q[0]
            job.requeue = False
            ensure_download(job)
            if PREFETCH and len(q) > 1:
                ensure_download(q[1])  # download the next file while this one is processed
            job.task = asyncio.create_task(run_job(client, job))
            requeued = False
            try:
                await job.task
            except asyncio.CancelledError:
                if job.requeue:
                    requeued = True
                elif job.cancelled:
                    await say(job, "⛔ בוטל", button=False)  # only this file was cancelled
                else:
                    raise  # the whole worker was cancelled (/stop)
            finally:
                if requeued:
                    reset_for_requeue(job)
                else:
                    discard_job(job)
                    q.popleft()
                schedule_refresh(chat_id)
            if requeued:
                await say(job, "⏸ מושהה · יתחיל מחדש בהמשך")
            elif q and PACE["pause"]:
                await asyncio.sleep(PACE["pause"])  # rest between files
    finally:
        # normal end or /stop: drop whatever is still waiting and unregister
        for j in q:
            discard_job(j)
        q.clear()
        if QUEUES.get(chat_id) is q:
            del QUEUES[chat_id]
        WORKERS.pop(chat_id, None)
        RESUME.pop(chat_id, None)
        control = CONTROL.pop(chat_id, None)
        if control:
            asyncio.create_task(safe_delete(control))


async def safe_delete(msg):
    try:
        await msg.delete()
    except Exception:
        pass


# ---------- batches: collect files, then walk through the setup screens ----------

PAGE_SIZE = 8
SETUP_STATES = ("asking_mode", "asking_rename", "extract", "builder", "picker", "edit1", "naming")


class Batch:
    def __init__(self, chat_id=None):
        self.chat_id = chat_id
        self.jobs: list[Job] = []
        self.state = "collecting"  # collecting -> asking_mode -> asking_rename -> extract/naming ...
        self.mode: str | None = None
        self.names: list[str] = []
        self.parts: list[str] = [DEFAULT_TEMPLATE]  # name template pieces, joined by spaces
        self.fast_upload = False
        self.timer: asyncio.Task | None = None
        self.ask_msg: Message | None = None
        self.page = 0
        self.edit_index = 0

    @property
    def template(self) -> str:
        return " ".join(self.parts)

    @template.setter
    def template(self, value: str):
        self.parts = [value] if value else []


BATCHES: dict[int, Batch] = {}
LAST_FAST: dict[int, bool] = {}  # last ⚡ choice per chat (this run only)


def discard_batch(batch: Batch):
    if batch.timer:
        batch.timer.cancel()
    for job in batch.jobs:
        discard_job(job)


# ----- screens: every one returns (text, keyboard) -----

def nav_row(back: bool = True) -> list:
    row = []
    if back:
        row.append(InlineKeyboardButton("↩️ חזרה", callback_data="nv:back"))
    row.append(InlineKeyboardButton("❌ ביטול", callback_data="nv:cancel"))
    return row


def mode_keyboard(fast: bool) -> InlineKeyboardMarkup:
    label = "⚡ העלאה מהירה (ניסיוני): פעילה ✅" if fast else "⚡ העלאה מהירה (ניסיוני): כבויה"
    return InlineKeyboardMarkup([
        [
            InlineKeyboardButton("🎬 צפייה ישירה", callback_data="md:stream"),
            InlineKeyboardButton("📁 קובץ", callback_data="md:file"),
        ],
        [InlineKeyboardButton(label, callback_data="fu:toggle")],
        nav_row(back=False),
    ])


def render_mode(batch: Batch):
    n = len(batch.jobs)
    head = "קיבלתי קובץ אחד" if n == 1 else f"קיבלתי {n} קבצים"
    return f"{head}:\n{name_list(batch.jobs)}\n\nמה לשלוח בחזרה?", mode_keyboard(batch.fast_upload)


def render_rename(batch: Batch):
    n = len(batch.jobs)
    label = "📁 קובץ" if batch.mode == "file" else "🎬 צפייה ישירה"
    extra = "\nהעלאה: ⚡ מהירה (ניסיוני)" if batch.fast_upload else ""
    question = "לשנות לו שם?" if n == 1 else f"לשנות שמות ל-{n} הקבצים?"
    kb = InlineKeyboardMarkup([
        [
            InlineKeyboardButton("✏️ כן, לשנות שמות", callback_data="rn:yes"),
            InlineKeyboardButton("🔢 מספר מהשם (פרק)", callback_data="rn:num"),
        ],
        [InlineKeyboardButton("▶️ לא, להמשיך", callback_data="rn:no")],
        nav_row(),
    ])
    return f"בחרת: {label}{extra}\n\n{question}", kb


def render_preview(batch: Batch):
    text, _ = extraction_preview(batch)
    kb = InlineKeyboardMarkup([
        [InlineKeyboardButton("✅ אשר והתחל", callback_data="ex:ok")],
        [
            InlineKeyboardButton("🧩 תבנית שם", callback_data="ex:tpl"),
            InlineKeyboardButton("✏️ שנה קובץ בודד", callback_data="ex:edit"),
        ],
        nav_row(),
    ])
    return text, kb


def render_builder(batch: Batch):
    example = next((r for r in (result_name(batch, j) for j in batch.jobs) if r), None)
    text = (
        "🧩 תבנית שם\n\n"
        f"התבנית כרגע: {show_template(batch.template)}\n"
        f"דוגמה: {example or '-'}\n\n"
        "• שלח הודעה כדי להוסיף טקסט לתבנית\n"
        "• הכפתורים מוסיפים את המספר"
    )
    kb = InlineKeyboardMarkup([
        [
            InlineKeyboardButton("➕ מספר מהשם", callback_data="tp:n"),
            InlineKeyboardButton("➕ מספר רץ (1,2,3)", callback_data="tp:i"),
        ],
        [
            InlineKeyboardButton("מספר בלבד", callback_data="tp:p1"),
            InlineKeyboardButton("פרק + מספר", callback_data="tp:p2"),
        ],
        [
            InlineKeyboardButton("⌫ מחק אחרון", callback_data="tp:del"),
            InlineKeyboardButton("🧹 נקה", callback_data="tp:clr"),
        ],
        [InlineKeyboardButton("✅ סיום", callback_data="tp:ok")],
        nav_row(),
    ])
    return text, kb


def render_picker(batch: Batch):
    n = len(batch.jobs)
    pages = max(1, (n + PAGE_SIZE - 1) // PAGE_SIZE)
    batch.page = max(0, min(batch.page, pages - 1))
    start = batch.page * PAGE_SIZE
    rows = []
    for k in range(start, min(start + PAGE_SIZE, n)):
        job = batch.jobs[k]
        current = result_name(batch, job) or job.name
        mark = " ✏️" if job.manual is not None else ""
        rows.append([InlineKeyboardButton(f"{k + 1}. {short(current, 28)}{mark}", callback_data=f"pk:{k}")])
    if pages > 1:
        pager = []
        if batch.page > 0:
            pager.append(InlineKeyboardButton("◀️ הקודם", callback_data=f"pk:pg:{batch.page - 1}"))
        pager.append(InlineKeyboardButton(f"{batch.page + 1}/{pages}", callback_data="pk:noop"))
        if batch.page < pages - 1:
            pager.append(InlineKeyboardButton("הבא ▶️", callback_data=f"pk:pg:{batch.page + 1}"))
        rows.append(pager)
    rows.append(nav_row())
    return "✏️ בחר קובץ לשינוי שם ידני:", InlineKeyboardMarkup(rows)


def render_edit(batch: Batch):
    job = batch.jobs[batch.edit_index]
    text = (
        f"✏️ קובץ {batch.edit_index + 1} מתוך {len(batch.jobs)}\n"
        f"מקורי: {job.name}\n"
        f"כרגע: {result_name(batch, job) or job.name}\n\n"
        "שלח את השם החדש (בלי סיומת, היא תתווסף לבד)."
    )
    kb = InlineKeyboardMarkup([
        [InlineKeyboardButton("↩️ חזור לשם האוטומטי", callback_data="ed:auto")],
        nav_row(),
    ])
    return text, kb


def render_naming(batch: Batch):
    n = len(batch.jobs)
    if n == 1:
        text = f"✏️ שלח את השם החדש.\n\n{name_list(batch.jobs)}"
    else:
        text = (
            f"✏️ שלח {n} שמות, שורה לכל קובץ (אפשר בהודעה אחת או בכמה).\n\n"
            f"{name_list(batch.jobs)}"
        )
    text += "\n\nלדלג על קובץ בלי לשנות לו שם: הכפתור למטה."
    kb = InlineKeyboardMarkup([
        [InlineKeyboardButton("⏭ דלג (השאר שם מקורי)", callback_data="nm:skip")],
        nav_row(),
    ])
    return text, kb


RENDERERS = {
    "asking_mode": render_mode,
    "asking_rename": render_rename,
    "extract": render_preview,
    "builder": render_builder,
    "picker": render_picker,
    "edit1": render_edit,
    "naming": render_naming,
}
BACK = {
    "asking_rename": "asking_mode",
    "extract": "asking_rename",
    "naming": "asking_rename",
    "builder": "extract",
    "picker": "extract",
    "edit1": "picker",
}


async def show(client: Client, batch: Batch, text: str, kb=None):
    # edit the setup message in place; if it is gone, send it again
    try:
        await batch.ask_msg.edit_text(text, reply_markup=kb, parse_mode=PLAIN)
    except Exception:
        batch.ask_msg = await client.send_message(batch.chat_id, text, reply_markup=kb, parse_mode=PLAIN)


async def goto(client: Client, batch: Batch, state: str):
    batch.state = state
    if state == "naming":
        batch.names = []
    text, kb = RENDERERS[state](batch)
    await show(client, batch, text, kb)


async def need_batch(cq, *states):
    batch = BATCHES.get(cq.message.chat.id)
    if not batch or batch.state not in states:
        await cq.answer("הבקשה פגה. שלח את הקבצים שוב.", show_alert=False)
        return None
    return batch


async def ask_mode(client: Client, chat_id: int):
    batch = BATCHES.get(chat_id)
    if not batch or not batch.jobs:
        return
    batch.state = "asking_mode"
    batch.chat_id = chat_id
    batch.fast_upload = LAST_FAST.get(chat_id, False) and fast_available()
    if batch.ask_msg:
        try:
            await batch.ask_msg.delete()
        except Exception:
            pass
    text, kb = render_mode(batch)
    batch.ask_msg = await client.send_message(chat_id, text, reply_markup=kb, parse_mode=PLAIN)


async def batch_timer(client: Client, chat_id: int):
    try:
        await asyncio.sleep(BATCH_WAIT)
    except asyncio.CancelledError:
        return
    await asyncio.shield(ask_mode(client, chat_id))


# ----- starting the work -----

def cancel_kb(job: Job) -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup([[InlineKeyboardButton("❌ בטל קובץ", callback_data=f"cf:{job.uid}")]])


def control_kb(paused: bool) -> InlineKeyboardMarkup:
    if paused:
        return InlineKeyboardMarkup([
            [InlineKeyboardButton("▶️ המשך", callback_data="ps:resume")],
            [InlineKeyboardButton("⛔ עצור הכול", callback_data="stop:all")],
        ])
    return InlineKeyboardMarkup([
        [
            InlineKeyboardButton("⏸ השהה אחרי הקובץ", callback_data="ps:soft"),
            InlineKeyboardButton("⏸ השהה עכשיו", callback_data="ps:hard"),
        ],
        [InlineKeyboardButton("⛔ עצור הכול", callback_data="stop:all")],
    ])


def control_text(paused: bool) -> str:
    return "⏸ התור מושהה" if paused else "🎛 שליטה בתור"


async def ensure_control(client: Client, chat_id: int):
    # one control message per chat (pause / resume / stop everything), always at the bottom of the batch
    old = CONTROL.pop(chat_id, None)
    if old:
        await safe_delete(old)
    paused = is_paused(chat_id)
    try:
        msg = await client.send_message(
            chat_id, control_text(paused), reply_markup=control_kb(paused), parse_mode=PLAIN
        )
    except Exception:
        return
    if chat_id in QUEUES:
        CONTROL[chat_id] = msg
    else:
        await safe_delete(msg)  # the queue already finished


async def update_control(client: Client, chat_id: int):
    msg = CONTROL.get(chat_id)
    if not msg:
        return
    paused = is_paused(chat_id)
    try:
        await msg.edit_text(control_text(paused), reply_markup=control_kb(paused), parse_mode=PLAIN)
    except Exception:
        pass


async def pause_chat(client: Client, chat_id: int, hard: bool = False) -> bool:
    # soft: the running file finishes, then the queue waits. hard: the running file stops now
    # and starts again from the beginning on resume
    q = QUEUES.get(chat_id)
    if not q:
        return False
    ev = RESUME.get(chat_id)
    if ev is None:
        ev = RESUME[chat_id] = asyncio.Event()
    ev.clear()
    for job in list(q)[1:]:  # stop background downloads so the connection is free for other things
        if job.dl and not job.dl.done():
            job.dl.cancel()
            job.dl = None
            try:
                os.remove(job.src)
            except OSError:
                pass
    if hard:
        head = q[0]
        if head.task and not head.task.done():
            head.requeue = True
            head.task.cancel()
    await update_control(client, chat_id)
    schedule_refresh(chat_id)
    return True


async def resume_chat(client: Client, chat_id: int) -> bool:
    ev = RESUME.get(chat_id)
    if ev is None or ev.is_set():
        return False
    ev.set()
    q = QUEUES.get(chat_id)
    if PREFETCH and q and len(q) > 1:
        ensure_download(q[1])
    await update_control(client, chat_id)
    schedule_refresh(chat_id)
    return True


async def start_batch(client: Client, chat_id: int):
    batch = BATCHES.pop(chat_id, None)
    if not batch or not batch.jobs:
        return
    if batch.timer:
        batch.timer.cancel()

    q = QUEUES.get(chat_id)
    new_worker = q is None
    if new_worker:
        q = QUEUES[chat_id] = deque()
    q.extend(batch.jobs)  # no await in between: keeps the exact order
    positions = {id(j): q.index(j) + 1 for j in batch.jobs}
    if new_worker:
        WORKERS[chat_id] = asyncio.create_task(worker(client, chat_id))

    for job in batch.jobs:
        index = positions[id(job)] - 1
        if job.dl is not None and job.dl.done():
            text = ("⚙️ מעבד..." + fast_tag(job)) if index == 0 else wait_text(index, job)
        elif index == 0:
            text = "⬇️ מוריד..." + fast_tag(job)
        elif index == 1 and PREFETCH:
            text = "⬇️ מוריד (הבא בתור)..." + fast_tag(job)
        else:
            text = wait_text(index, job)
        job.status = await job.message.reply_text(text, parse_mode=PLAIN, reply_markup=cancel_kb(job))
        job.shown = text
        if job.uid not in JOBS:  # finished or cancelled while its status was being created
            await safe_delete(job.status)
        if len(batch.jobs) > 5:
            await asyncio.sleep(1.2)  # a long queue: do not flood the chat with new messages
    await ensure_control(client, chat_id)


async def finish_extraction(client: Client, chat_id: int):
    batch = BATCHES.get(chat_id)
    if not batch or not batch.jobs:
        return
    if batch.ask_msg:
        await safe_delete(batch.ask_msg)  # remove the setup screen
    for job in batch.jobs:
        job.out_name = result_name(batch, job)
    summary = "\n".join(f"{i}. {j.send_name()}" for i, j in enumerate(batch.jobs[:15], 1))
    if len(batch.jobs) > 15:
        summary += f"\n... ועוד {len(batch.jobs) - 15}"
    await client.send_message(chat_id, f"✅ השמות נקבעו:\n{summary}", parse_mode=PLAIN)
    await start_batch(client, chat_id)


async def stop_chat(client: Client, chat_id: int) -> int:
    # cancel everything for this chat: files waiting for answers, the queue and the running job
    jobs: list[Job] = []
    batch = BATCHES.pop(chat_id, None)
    if batch:
        jobs += batch.jobs
        discard_batch(batch)
        if batch.ask_msg:
            await safe_delete(batch.ask_msg)
    q = QUEUES.get(chat_id)
    if q:
        jobs += list(q)
    task = WORKERS.get(chat_id)
    if task:
        task.cancel()  # also kills ffmpeg and aborts the running download/upload
        try:
            await task
        except asyncio.CancelledError:
            pass
    RESUME.pop(chat_id, None)
    control = CONTROL.pop(chat_id, None)
    if control:
        await safe_delete(control)
    for job in jobs:
        await say(job, "⛔ בוטל", button=False)
    return len(jobs)


async def cancel_job(client: Client, job: Job):
    # cancel one file: a waiting one is dropped, the running one is aborted and the queue moves on
    chat_id = job.message.chat.id
    job.cancelled = True
    q = QUEUES.get(chat_id)
    if q and job in q and q[0] is not job:
        q.remove(job)
        discard_job(job)
        await say(job, "⛔ בוטל", button=False)
        schedule_refresh(chat_id)
    elif job.task and not job.task.done():
        job.task.cancel()
    elif q and q[0] is job:  # the first file, idle because the queue is paused
        q.popleft()
        discard_job(job)
        await say(job, "⛔ בוטל", button=False)
        schedule_refresh(chat_id)


# ---------- handlers ----------

@app.on_message(filters.private & ~filters.bot & filters.command("start"))
async def start(client: Client, message: Message):
    await message.reply_text(
        "שלום! 👋\n\n"
        "שלח לי קובץ וידאו, או כמה ברצף. אשאל מה לשלוח בחזרה:\n"
        "• **צפייה ישירה** - וידאו שמתנגן בטלגרם\n"
        "• **קובץ** - קובץ להורדה\n"
        "ואחר כך איך לקבוע שמות. בכל מסך יש חזרה וביטול, ומתחת לכל קובץ כפתור ביטול.\n\n"
        "/pause - השהיית התור, /resume - המשך\n"
        "/forward - הפעלה וכיבוי של שליחה לבוט היעד\n"
        "/stop - עצירה וביטול של כל הפעולות\n\n"
        "מגבלה: עד 2GB לקובץ."
    )


@app.on_message(filters.private & ~filters.bot & filters.command("forward"))
async def forward_cmd(client: Client, message: Message):
    if TARGET is None:
        await message.reply_text("לא הוגדר יעד. הפעל עם TARGET_BOT=@username", parse_mode=PLAIN)
        return
    FORWARD["on"] = not FORWARD["on"]
    state = "פעילה ✅" if FORWARD["on"] else "כבויה ⛔"
    await message.reply_text(f"שליחה ל-{TARGET}: {state}", parse_mode=PLAIN)


@app.on_message(filters.private & ~filters.bot & filters.command(["stop", "cancel"]))
async def stop_cmd(client: Client, message: Message):
    n = await stop_chat(client, message.chat.id)
    if n:
        await message.reply_text(f"⛔ עצרתי הכול. בוטלו {n} קבצים.")
    else:
        await message.reply_text("אין מה לעצור.")


@app.on_callback_query(filters.regex(r"^ps:"))
async def on_pause_button(client: Client, cq):
    chat_id = cq.message.chat.id
    action = cq.data[3:]
    if action == "resume":
        ok = await resume_chat(client, chat_id)
        await cq.answer("▶️ ממשיך" if ok else "התור לא מושהה", show_alert=False)
    else:
        ok = await pause_chat(client, chat_id, hard=(action == "hard"))
        if not ok:
            await cq.answer("אין מה להשהות", show_alert=False)
        else:
            await cq.answer("⏸ משהה עכשיו" if action == "hard" else "⏸ יושהה אחרי הקובץ הנוכחי", show_alert=False)


@app.on_message(filters.private & ~filters.bot & filters.command("pause"))
async def pause_cmd(client: Client, message: Message):
    if await pause_chat(client, message.chat.id, hard=False):
        await message.reply_text("⏸ התור יושהה אחרי הקובץ הנוכחי. /resume להמשך.")
    else:
        await message.reply_text("אין מה להשהות.")


@app.on_message(filters.private & ~filters.bot & filters.command("resume"))
async def resume_cmd(client: Client, message: Message):
    if await resume_chat(client, message.chat.id):
        await message.reply_text("▶️ ממשיך.")
    else:
        await message.reply_text("התור לא מושהה.")


@app.on_callback_query(filters.regex(r"^stop:"))
async def on_stop_all(client: Client, cq):
    n = await stop_chat(client, cq.message.chat.id)
    await cq.answer(f"⛔ בוטלו {n} קבצים" if n else "אין מה לעצור", show_alert=False)


@app.on_callback_query(filters.regex(r"^cf:"))
async def on_cancel_file(client: Client, cq):
    try:
        job = JOBS.get(int(cq.data[3:]))
    except ValueError:
        job = None
    if job is None or job.cancelled:
        await cq.answer("הקובץ כבר הסתיים או בוטל", show_alert=False)
        return
    await cq.answer("מבטל את הקובץ...")
    await cancel_job(client, job)


@app.on_message(filters.private & ~filters.bot & (filters.video | filters.document))
async def incoming(client: Client, message: Message):
    if message.video:
        size = message.video.file_size
        name = Path(message.video.file_name or f"video_{message.id}.mp4").name
    else:
        doc = message.document
        name = Path(doc.file_name or "file").name
        is_video = (doc.mime_type or "").startswith("video/") or Path(name).suffix.lower() in VIDEO_EXTS
        if not is_video:
            await message.reply_text("זה לא נראה לי כמו קובץ וידאו 🤔")
            return
        size = doc.file_size
    if size and size > MAX_SIZE:
        await message.reply_text("הקובץ גדול מ-2GB.")
        return

    chat_id = message.chat.id
    batch = BATCHES.get(chat_id)
    if batch and batch.state in ("naming", "extract", "builder", "picker", "edit1"):
        await message.reply_text("אני באמצע קביעת שמות. סיים אותם, חזור אחורה או בטל, ואז שלח את הקובץ שוב.")
        return
    waiting = len(QUEUES.get(chat_id, ())) + (len(batch.jobs) if batch else 0)
    if waiting >= MAX_QUEUE:
        await message.reply_text(f"התור מלא ({MAX_QUEUE} קבצים). נסה שוב בעוד כמה דקות.")
        return

    # No await between here and the end: the order of arrival is kept exactly
    job = Job(message, name)
    if batch is None:
        batch = BATCHES[chat_id] = Batch(chat_id)
    batch.jobs.append(job)
    batch.state = "collecting"
    if len(batch.jobs) <= (2 if PREFETCH else 1) and not QUEUES.get(chat_id):
        ensure_download(job)  # start downloading while the user decides about names
    if batch.timer:
        batch.timer.cancel()
    batch.timer = asyncio.create_task(batch_timer(client, chat_id))


@app.on_callback_query(filters.regex(r"^nv:"))
async def on_nav(client: Client, cq):
    batch = await need_batch(cq, *SETUP_STATES)
    if not batch:
        return
    await cq.answer()
    if cq.data == "nv:cancel":
        BATCHES.pop(cq.message.chat.id, None)
        discard_batch(batch)
        try:
            await cq.message.edit_text("❌ בוטל. הקבצים לא יעובדו.", parse_mode=PLAIN)
        except Exception:
            pass
        return
    target = BACK.get(batch.state)
    if target:
        await goto(client, batch, target)


@app.on_callback_query(filters.regex(r"^fu:"))
async def on_fast_toggle(client: Client, cq):
    chat_id = cq.message.chat.id
    batch = BATCHES.get(chat_id)
    if not batch or batch.state != "asking_mode":
        await cq.answer("הבקשה פגה. שלח את הקבצים שוב.", show_alert=False)
        return
    if not batch.fast_upload and not fast_available():
        if pyrospeed_installed():
            msg = "ההעלאה המהירה כבויה אחרי שגיאה. הפעל מחדש את הבוט כדי לנסות שוב."
        else:
            msg = "ההעלאה המהירה לא מותקנת. התקן ב-Termux: pip install pyrospeed==0.2.1"
        await cq.answer(msg, show_alert=True)
        return
    batch.fast_upload = not batch.fast_upload
    LAST_FAST[chat_id] = batch.fast_upload
    await cq.answer()
    try:
        await cq.message.edit_reply_markup(mode_keyboard(batch.fast_upload))
    except Exception:
        pass


@app.on_callback_query(filters.regex(r"^md:"))
async def on_mode_choice(client: Client, cq):
    batch = await need_batch(cq, "asking_mode")
    if not batch:
        return
    await cq.answer()
    batch.mode = "file" if cq.data == "md:file" else "stream"
    for job in batch.jobs:
        job.mode = batch.mode
        job.fast_upload = batch.fast_upload
    batch.ask_msg = cq.message
    batch.chat_id = cq.message.chat.id
    await goto(client, batch, "asking_rename")


@app.on_callback_query(filters.regex(r"^rn:"))
async def on_rename_choice(client: Client, cq):
    batch = await need_batch(cq, "asking_rename")
    if not batch:
        return
    await cq.answer()
    chat_id = cq.message.chat.id
    if cq.data == "rn:no":
        await safe_delete(cq.message)
        await start_batch(client, chat_id)
    elif cq.data == "rn:num":
        batch.template = DEFAULT_TEMPLATE
        await goto(client, batch, "extract")
    else:
        await goto(client, batch, "naming")


@app.on_callback_query(filters.regex(r"^ex:"))
async def on_extract_ok(client: Client, cq):
    batch = await need_batch(cq, "extract")
    if not batch:
        return
    if cq.data == "ex:tpl":
        await cq.answer()
        await goto(client, batch, "builder")
        return
    if cq.data == "ex:edit":
        await cq.answer()
        batch.page = 0
        await goto(client, batch, "picker")
        return
    _, found = extraction_preview(batch)
    if not found:
        await cq.answer('לא נמצא מספר פרק באף שם', show_alert=True)
        return
    await cq.answer()
    await finish_extraction(client, cq.message.chat.id)


@app.on_callback_query(filters.regex(r"^tp:"))
async def on_template(client: Client, cq):
    batch = await need_batch(cq, "builder")
    if not batch:
        return
    action = cq.data[3:]
    if action == "ok":
        await cq.answer()
        await goto(client, batch, "extract")
        return
    if action == "n":
        batch.parts.append("{n}")
    elif action == "i":
        batch.parts.append("{i}")
    elif action == "p1":
        batch.parts = ["{n}"]
    elif action == "p2":
        batch.parts = ["פרק", "{n}"]
    elif action == "del" and batch.parts:
        batch.parts.pop()
    elif action == "clr":
        batch.parts = []
    await cq.answer()
    await goto(client, batch, "builder")


@app.on_callback_query(filters.regex(r"^pk:"))
async def on_pick(client: Client, cq):
    batch = await need_batch(cq, "picker")
    if not batch:
        return
    await cq.answer()
    parts = cq.data.split(":")
    if parts[1] == "noop":
        return
    if parts[1] == "pg":
        batch.page = int(parts[2])
        await goto(client, batch, "picker")
        return
    batch.edit_index = int(parts[1])
    await goto(client, batch, "edit1")


@app.on_callback_query(filters.regex(r"^ed:"))
async def on_edit_one(client: Client, cq):
    batch = await need_batch(cq, "edit1")
    if not batch:
        return
    await cq.answer()
    batch.jobs[batch.edit_index].manual = None  # back to the automatic name
    await goto(client, batch, "picker")


@app.on_callback_query(filters.regex(r"^nm:"))
async def on_naming_skip(client: Client, cq):
    batch = await need_batch(cq, "naming")
    if not batch:
        return
    await cq.answer()
    chat_id = cq.message.chat.id

    async def reply(text):
        await client.send_message(chat_id, text, parse_mode=PLAIN)

    await add_names(client, chat_id, batch, ["-"], reply)


async def add_names(client: Client, chat_id: int, batch: Batch, lines: list, reply):
    n = len(batch.jobs)
    take = lines[: n - len(batch.names)]
    batch.names.extend(take)
    extra = len(lines) - len(take)
    if len(batch.names) < n:
        k = len(batch.names)
        await reply(f"✅ {k}/{n} שמות. חסרים {n - k}.\nהבא: {batch.jobs[k].name}")
        return
    for job, raw in zip(batch.jobs, batch.names):
        job.out_name = final_name(raw, job)
    summary = "\n".join(f"{i}. {j.send_name()}" for i, j in enumerate(batch.jobs[:15], 1))
    note = f"\n(התעלמתי מ-{extra} שורות עודפות)" if extra else ""
    await reply(f"✅ השמות נקלטו:\n{summary}{note}")
    await start_batch(client, chat_id)


@app.on_message(filters.private & ~filters.bot & filters.text
                & ~filters.command(["start", "stop", "cancel", "forward", "pause", "resume"]))
async def names_input(client: Client, message: Message):
    chat_id = message.chat.id
    batch = BATCHES.get(chat_id)
    if not batch:
        return
    text = message.text.strip()

    if batch.state == "builder":
        batch.parts.append(text)  # the number buttons add the numbers; typed text is added as-is
        await goto(client, batch, "builder")
        return

    if batch.state == "edit1":
        job = batch.jobs[batch.edit_index]
        job.manual = text
        if result_name(batch, job) is None:
            job.manual = None
            await message.reply_text("השם הזה לא תקין, נסה שם אחר.", parse_mode=PLAIN)
            return
        await goto(client, batch, "picker")
        return

    if batch.state == "extract":
        # power users can still type a template with {n} / {i}
        if "{n}" in text or "{i}" in text:
            batch.template = text.splitlines()[0].strip()
            await goto(client, batch, "extract")
        else:
            await message.reply_text("השתמש בכפתורים: 🧩 תבנית שם או ✏️ שנה קובץ בודד.", parse_mode=PLAIN)
        return

    if batch.state != "naming":
        return
    n = len(batch.jobs)
    lines = [ln.strip() for ln in message.text.splitlines() if ln.strip()]
    if not lines:
        return
    # (kept for convenience) one line with {n} numbers all files: "פרק {n}" -> פרק 1, פרק 2, ...
    if len(lines) == 1 and n > 1 and not batch.names and "{n}" in lines[0]:
        lines = [lines[0].replace("{n}", str(i)) for i in range(1, n + 1)]

    async def reply(t):
        await message.reply_text(t, parse_mode=PLAIN)

    await add_names(client, chat_id, batch, lines, reply)


# ---------- keep-alive for Render's free Web Service ----------
# Render needs an open port, and puts a free service to sleep after ~15 min without incoming requests.
# A tiny web server answers on $PORT, and the bot requests its own public URL every 10 minutes.
def start_keepalive():
    port = os.environ.get("PORT")
    if not port:
        return  # not on Render: nothing to do
    import threading
    import urllib.request
    from http.server import BaseHTTPRequestHandler, HTTPServer

    class Ping(BaseHTTPRequestHandler):
        def do_GET(self):
            self.send_response(200)
            self.end_headers()
            self.wfile.write(b"ok")

        do_HEAD = do_GET

        def log_message(self, *a):
            pass

    server = HTTPServer(("0.0.0.0", int(port)), Ping)
    threading.Thread(target=server.serve_forever, daemon=True).start()

    url = os.environ.get("RENDER_EXTERNAL_URL")
    if not url:
        return

    def loop():
        while True:
            time.sleep(600)
            try:
                urllib.request.urlopen(url, timeout=20).read()
            except Exception as e:
                log.warning("keep-alive ping failed: %s", e)

    threading.Thread(target=loop, daemon=True).start()


if __name__ == "__main__":
    try:
        import tgcrypto  # noqa: F401
        log.info("tgcrypto is installed")
    except ImportError:
        log.warning("tgcrypto is NOT installed: downloads and uploads are much slower. Install it: pip install tgcrypto")
    log.info("Bot is running (fast download parts: %d, fast upload available: %s)...", FAST_PARTS, pyrospeed_installed())
    start_keepalive()
    app.run()

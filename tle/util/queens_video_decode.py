"""ffmpeg streaming decode for LinkedIn Queens screen recordings.

Part of the ``;queens time`` pipeline (see ``queens_video_analyze``).  This
module owns everything that talks to ffmpeg/ffprobe: it streams a downscaled
grayscale copy of the video, reduces every consecutive frame pair to a mask of
4x4 blocks that changed, and can additionally crop a full-resolution strip of
the timer row from the same decoder.  Screen recordings are variable-frame-rate,
so exact per-frame timestamps come from ``showinfo`` (integer pts times the
stream time base) rather than an assumed fps.
"""
import json
import os
import queue
import re
import subprocess
import tempfile
import threading
import time
from fractions import Fraction

import numpy as np

SCALE_W = 220           # analysis width in px (880 -> 220 = 4x downscale)
BLOCK = 4               # block size at analysis scale (16 px at full res)
BLOCK_CHANGE = 10.0     # mean abs gray diff for a block to count as "changed"

_PTS_RE = re.compile(rb'\bpts:\s*(-?\d+)')
_MAX_SOURCE_PIXELS = 16 * 1024 * 1024
_MAX_ANALYSIS_PIXELS = SCALE_W * 2048
_MAX_CHUNK_BYTES = 8 * 1024 * 1024
_MAX_STRIP_BYTES = 512 * 1024 * 1024


class VideoDecodeError(RuntimeError):
    """ffmpeg/ffprobe failed or produced something we cannot use."""


class VideoDecodeTimeout(VideoDecodeError):
    """The caller's deadline passed while ffmpeg was still decoding."""


def _remaining(deadline):
    if deadline is None:
        return None
    left = deadline - time.monotonic()
    if left <= 0:
        raise VideoDecodeTimeout('analysis deadline passed')
    return left


def run(cmd, deadline=None):
    try:
        return subprocess.run(cmd, check=True, capture_output=True,
                              timeout=_remaining(deadline)).stdout
    except subprocess.TimeoutExpired as exc:
        raise VideoDecodeTimeout('analysis deadline passed') from exc
    except subprocess.CalledProcessError as exc:
        tail = (exc.stderr or b'')[-400:].decode('utf-8', 'replace').strip()
        raise VideoDecodeError(f'{cmd[0]} failed ({exc.returncode}): {tail}') from exc


def probe_stream(path, deadline=None):
    """(width, height, time_base) of the first video stream."""
    out = run(['ffprobe', '-v', 'error', '-select_streams', 'v:0',
               '-show_entries', 'stream=width,height,time_base', '-of', 'json', path],
              deadline=deadline)
    streams = json.loads(out).get('streams') or []
    if not streams:
        raise VideoDecodeError('no video stream found')
    st = streams[0]
    return int(st['width']), int(st['height']), Fraction(st['time_base'])


class VideoTooLongError(VideoDecodeError):
    """The clip has more frames than the caller allows (see ``probe_frame_count``)."""

    def __init__(self, frames, max_frames):
        super().__init__(f'{frames} frames exceeds the limit of {max_frames}')
        self.frames, self.max_frames = frames, max_frames


def probe_frame_count(path, deadline=None):
    """Best-effort frame count of the first video stream without decoding, or None.

    Peak memory of the analysis scales with the frame count (the full-resolution
    timer strip of every frame is held at once), which the upload-size cap does
    not bound: a 60 fps 1080p recording of a slow solve is several GB of strip.
    Uses the container's ``nb_frames`` when present (MP4/MOV always carry it),
    else ``duration * avg_frame_rate`` (the true average even for variable
    frame rate sources), else the format duration.  Anything unreadable yields
    None so an odd container is not refused outright."""
    out = run(['ffprobe', '-v', 'error', '-select_streams', 'v:0',
               '-show_entries', 'stream=nb_frames,duration,avg_frame_rate:format=duration',
               '-of', 'json', path], deadline=deadline)
    info = json.loads(out)
    streams = info.get('streams') or []
    if not streams:
        return None
    st = streams[0]
    try:
        return int(st['nb_frames'])
    except (KeyError, TypeError, ValueError):
        pass
    duration = st.get('duration') or (info.get('format') or {}).get('duration')
    try:
        fps = float(Fraction(st.get('avg_frame_rate') or '0'))
        duration = float(duration)
    except (TypeError, ValueError, ZeroDivisionError):
        return None
    if fps <= 0 or duration <= 0:
        return None
    return int(round(duration * fps))


def frame_times(path, deadline=None):
    """Per-frame timestamps via ffprobe (fallback when showinfo lines go missing)."""
    out = run(['ffprobe', '-v', 'error', '-select_streams', 'v:0',
               '-show_entries', 'frame=pts_time,pkt_pts_time,best_effort_timestamp_time',
               '-of', 'json', path], deadline=deadline)
    frames = json.loads(out)['frames']
    ts = []
    for f in frames:
        v = f.get('pts_time') or f.get('best_effort_timestamp_time') or f.get('pkt_pts_time')
        ts.append(float(v))
    return np.array(ts)


def block_changes(a, b):
    """Boolean (n, hb, wb) mask of BLOCKxBLOCK blocks whose mean abs difference between
    frames a and b exceeds BLOCK_CHANGE. Exact integer arithmetic; the 4-pixel sums are done
    by re-viewing the uint8 rows as uint16/uint32 words (~3x faster than numpy axis sums)."""
    assert BLOCK == 4
    hb, wb = a.shape[1] // BLOCK, a.shape[2] // BLOCK
    a = a[:, : hb * BLOCK, : wb * BLOCK]
    b = b[:, : hb * BLOCK, : wb * BLOCK]
    d = np.ascontiguousarray(np.maximum(a, b) - np.minimum(a, b))     # |a-b|, uint8
    p = d.view(np.uint16)                                              # lo | hi<<8
    x2 = p & 0xFF
    x2 += p >> 8                                                       # pair sums (n, H, W/2)
    q = x2.view(np.uint32)
    x4 = q & 0xFFFF
    x4 += q >> 16                                                      # 4-pixel sums (n, H, wb)
    y = x4[:, 0::4] + x4[:, 1::4]
    y += x4[:, 2::4]
    y += x4[:, 3::4]                                                   # 4x4 block sums (n, hb, wb)
    return y > BLOCK_CHANGE * BLOCK * BLOCK


def _check_frame_count(frames, max_frames):
    if max_frames is not None and frames > max_frames:
        raise VideoTooLongError(frames, max_frames)


def _check_geometry(width, height, max_pixels, label):
    if width <= 0 or height <= 0 or width * height > max_pixels:
        raise VideoDecodeError(f'{label} exceeds safe decoding dimensions')


def _frame_options(max_frames):
    if max_frames is None:
        return []
    if max_frames < 1:
        raise VideoDecodeError('frame limit must be positive')
    # Decode one extra frame to distinguish an at-limit clip from a longer one.
    return ['-frames:v', str(max_frames + 1)]


def _load_strip(path, width, height, max_frames):
    size = os.path.getsize(path)
    if size > _MAX_STRIP_BYTES:
        raise VideoDecodeError('timer strip exceeds the safe decoding byte limit')
    if size % (width * height):
        raise VideoDecodeError(f'strip decode size mismatch ({size} bytes for {width}x{height})')
    _check_frame_count(size // (width * height), max_frames)
    return np.fromfile(path, np.uint8, count=size).reshape(-1, height, width)


def _decode_command(path, width, h, strip_geo, strip_path, max_frames=None):
    # ``-vsync passthrough`` rather than ``-fps_mode``: the latter only exists from
    # ffmpeg 5.1, and the Docker image (ubuntu:20.04) ships 4.2.  Newer ffmpeg
    # merely prints a deprecation warning, which the pts: regex ignores.
    scaled = f'showinfo=checksum=0,scale={width}:{h}'
    frames = _frame_options(max_frames)
    if strip_geo is None:
        return ['ffmpeg', '-v', 'info', '-nostats', '-i', path, '-vsync', 'passthrough',
                '-vf', scaled, '-pix_fmt', 'gray', *frames, '-f', 'rawvideo', '-']
    x0, y0, sw, sh = strip_geo
    # two outputs fed from one decoder (per-output -vf shares the decoded frames; a
    # filter_complex split would copy every full-resolution frame)
    return ['ffmpeg', '-v', 'info', '-nostats', '-y', '-i', path,
            '-map', '0:v', '-vsync', 'passthrough', '-vf', scaled,
            '-pix_fmt', 'gray', *frames, '-f', 'rawvideo', '-',
            '-map', '0:v', '-vsync', 'passthrough', '-vf', f'crop={sw}:{sh}:{x0}:{y0}',
            '-pix_fmt', 'gray', *frames, '-fs', str(_MAX_STRIP_BYTES + 1),
            '-f', 'rawvideo', strip_path]


def decode(path, width=SCALE_W, chunk_frames=64, on_progress=None, strip_geo=None,
           deadline=None, max_frames=None):
    """One streaming decode pass. Returns (changed, ts, (w0, h0), strip):
    changed[i] = block-change mask between frame i and i+1, ts = exact per-frame timestamps
    (from showinfo pts * time_base). Downscaled frames are never kept in memory.
    `on_progress(changed_so_far, ts_so_far)` is called every ~4 s of video; returning True
    stops the decode early (the partial results are returned).
    `strip_geo=(x0, y0, w, h)` additionally writes a full-resolution gray crop of every frame
    (the timer strip) from the same decode, returned as `strip`.
    `deadline` is a ``time.monotonic()`` value; passing it kills ffmpeg and raises
    ``VideoDecodeTimeout``."""
    w0, h0, tb = probe_stream(path, deadline)
    _check_geometry(w0, h0, _MAX_SOURCE_PIXELS, 'source video')
    h = int(round(h0 * width / w0)) // 2 * 2
    _check_geometry(width, h, _MAX_ANALYSIS_PIXELS, 'scaled video')
    fsize = width * h
    chunk_frames = min(chunk_frames, max(1, _MAX_CHUNK_BYTES // fsize))
    if chunk_frames < 1:
        raise VideoDecodeError('decode chunk size must be positive')
    strip_file = None
    if strip_geo is not None:
        strip_geo = tuple(v // 2 * 2 for v in strip_geo)      # even: yuv420 crops round to even
        x0, y0, sw, sh = strip_geo
        _check_geometry(sw, sh, _MAX_SOURCE_PIXELS, 'timer strip')
        if x0 < 0 or y0 < 0 or x0 + sw > w0 or y0 + sh > h0:
            raise VideoDecodeError('timer strip lies outside the video')
        strip_file = tempfile.NamedTemporaryFile(suffix='.gray', delete=False)
        strip_file.close()
    try:
        return _decode_frames(
            path, width, h, tb, (w0, h0), chunk_frames, on_progress, strip_geo,
            strip_file.name if strip_file else None, deadline, max_frames)
    finally:
        if strip_file:
            os.unlink(strip_file.name)


def _decode_frames(path, width, h, tb, source_size, chunk_frames, on_progress,
                   strip_geo, strip_path, deadline, max_frames):
    fsize = width * h
    cmd = _decode_command(path, width, h, strip_geo, strip_path, max_frames)
    proc = subprocess.Popen(cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
    q = queue.Queue(maxsize=6)
    pts = []

    def reader():                                   # keeps ffmpeg's stdout pipe drained
        while True:
            try:
                buf = proc.stdout.read(fsize * chunk_frames)
            except ValueError:                      # pipe closed after an early stop
                buf = b''
            q.put(buf)
            if not buf:
                return

    def err_reader():                               # showinfo lines -> pts, as they arrive
        for line in proc.stderr:
            m = _PTS_RE.search(line)
            if m:
                pts.append(int(m.group(1)))
    rt = threading.Thread(target=reader, daemon=True)
    rt.start()
    et = threading.Thread(target=err_reader, daemon=True)
    et.start()
    changed, prev, n, since, stopped = [], None, 0, 0, False
    try:
        while True:
            try:
                buf = q.get(timeout=_remaining(deadline))
            except queue.Empty:
                raise VideoDecodeTimeout('analysis deadline passed')
            if not buf:
                break
            k = len(buf) // fsize
            if k == 0:
                break
            _check_frame_count(n + k, max_frames)
            if strip_path and os.path.getsize(strip_path) > _MAX_STRIP_BYTES:
                raise VideoDecodeError('timer strip exceeds the safe decoding byte limit')
            cur = np.frombuffer(buf, np.uint8, count=k * fsize).reshape(k, h, width)
            if prev is not None:
                changed.append(block_changes(prev[None], cur[:1]))
            if k > 1:
                changed.append(block_changes(cur[:-1], cur[1:]))
            prev = cur[-1].copy()
            n += k
            since += k
            if on_progress is not None and since >= 96 and len(pts) >= n:
                since = 0
                ts_part = np.array([float(Fraction(v) * tb) for v in pts[:n]])
                if on_progress(np.concatenate(changed, axis=0), ts_part):
                    stopped = True
                    proc.kill()
                    break
    finally:
        if proc.poll() is None:
            proc.kill()                             # deadline, early stop or an error
        rc = proc.wait()
        while rt.is_alive():                        # unpark a reader blocked on a full
            try:                                    # queue (it would otherwise keep up
                q.get(timeout=0.05)                 # to 7 chunks alive forever)
            except queue.Empty:
                pass
        proc.stdout.close()
        et.join()
    if rc != 0 and not stopped:
        raise VideoDecodeError(f'ffmpeg failed ({rc}) on {os.path.basename(path)}')
    if n < 2:
        raise VideoDecodeError('video too short')
    changed = np.concatenate(changed, axis=0)
    ts = np.array([float(Fraction(v) * tb) for v in pts[:n]])
    if len(ts) != n and not stopped:
        ts = frame_times(path, deadline)[:n]
    strip = None
    if strip_path:
        _, _, sw, sh = strip_geo
        strip = _load_strip(strip_path, sw, sh, max_frames)
        if len(strip) != n:
            raise VideoDecodeError('timer strip ended before the decoded video')
    return changed, ts, source_size, strip


def decode_strip(path, x0, y0, w, h, deadline=None, max_frames=None):
    """Full-resolution grayscale crop of every frame (used for the timer strip)."""
    # yuv420 sources make ffmpeg round odd crop sizes down to even, which would misalign
    # every frame: keep all four values even ourselves
    x0, y0, w, h = (v // 2 * 2 for v in (x0, y0, w, h))
    w0, h0, _ = probe_stream(path, deadline)
    _check_geometry(w0, h0, _MAX_SOURCE_PIXELS, 'source video')
    _check_geometry(w, h, _MAX_SOURCE_PIXELS, 'timer strip')
    if x0 < 0 or y0 < 0 or x0 + w > w0 or y0 + h > h0:
        raise VideoDecodeError('timer strip lies outside the video')
    strip_file = tempfile.NamedTemporaryFile(suffix='.gray', delete=False)
    strip_file.close()
    try:
        run(['ffmpeg', '-v', 'error', '-y', '-i', path, '-vsync', 'passthrough',
             '-vf', f'crop={w}:{h}:{x0}:{y0}', '-pix_fmt', 'gray',
             *_frame_options(max_frames), '-fs', str(_MAX_STRIP_BYTES + 1),
             '-f', 'rawvideo', strip_file.name], deadline=deadline)
        return _load_strip(strip_file.name, w, h, max_frames)
    finally:
        os.unlink(strip_file.name)

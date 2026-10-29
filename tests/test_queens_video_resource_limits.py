"""Decode budgets apply to actual output, independently of video metadata."""
import io
from fractions import Fraction
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from tle.util import queens_video_analyze as analyze
from tle.util import queens_video_decode as decode


@pytest.mark.parametrize('size', [(16, 8192), (8192, 8192), (0, 100), (100, 0)])
def test_unsafe_geometry_is_rejected_before_starting_ffmpeg(monkeypatch, size):
    monkeypatch.setattr(decode, 'probe_stream', lambda *a: (*size, Fraction(1, 1000)))
    spawn = Mock(side_effect=AssertionError('decoder must not start'))
    monkeypatch.setattr(decode.subprocess, 'Popen', spawn)
    with pytest.raises(decode.VideoDecodeError, match='dimensions'):
        decode.decode('unsafe.mp4', max_frames=10_000)
    spawn.assert_not_called()


@pytest.mark.parametrize('source,expected', [((1080, 2400), 64), ((220, 2000), 19)])
def test_read_chunks_are_bounded_without_changing_normal_geometry(monkeypatch, source, expected):
    monkeypatch.setattr(decode, 'probe_stream', lambda *a: (*source, Fraction(1, 1000)))
    worker = Mock(return_value='decoded')
    monkeypatch.setattr(decode, '_decode_frames', worker)
    assert decode.decode('clip.mp4', max_frames=7) == 'decoded'
    assert worker.call_args.args[5] == expected
    assert worker.call_args.args[-1] == 7
    assert worker.call_args.args[1] * worker.call_args.args[2] * expected <= decode._MAX_CHUNK_BYTES


class FakeProcess:
    def __init__(self, payload):
        self.stdout = io.BytesIO(payload)
        self.stderr = io.BytesIO()
        self.killed = False
        self.reaped = False

    def poll(self):
        return -9 if self.killed else None

    def kill(self):
        self.killed = True

    def wait(self):
        self.reaped = True
        return -9 if self.killed else 0


def test_actual_frames_abort_before_numpy_and_cleanup_process_and_strip(monkeypatch, tmp_path):
    monkeypatch.setattr(decode, 'probe_stream', lambda *a: (220, 4, Fraction(1, 1000)))
    process = FakeProcess(bytes(220 * 4 * 2))
    monkeypatch.setattr(decode.subprocess, 'Popen', lambda *a, **k: process)
    allocate = Mock(side_effect=AssertionError('must reject before allocation'))
    monkeypatch.setattr(decode.np, 'frombuffer', allocate, raising=False)
    monkeypatch.setattr(decode.tempfile, 'tempdir', str(tmp_path))

    with pytest.raises(decode.VideoTooLongError) as error:
        decode.decode('underreported.mp4', strip_geo=(0, 0, 4, 4), max_frames=1)

    assert (error.value.frames, error.value.max_frames) == (2, 1)
    assert process.killed and process.reaped and process.stdout.closed
    assert not list(tmp_path.glob('*.gray'))
    allocate.assert_not_called()


@pytest.mark.parametrize('max_bytes,max_frames,message', [(16, 10, 'byte limit'), (64, 1, 'frames')])
def test_strip_is_checked_before_loading_into_ram(monkeypatch, tmp_path, max_bytes, max_frames, message):
    strip = tmp_path / 'strip.gray'
    strip.write_bytes(bytes(32))  # two 4x4 frames; no large allocation is needed.
    monkeypatch.setattr(decode, '_MAX_STRIP_BYTES', max_bytes)
    allocate = Mock(side_effect=AssertionError('must reject before allocation'))
    monkeypatch.setattr(decode.np, 'fromfile', allocate, raising=False)
    with pytest.raises(decode.VideoDecodeError, match=message):
        decode._load_strip(str(strip), 4, 4, max_frames)
    allocate.assert_not_called()


def test_strip_timeout_removes_temporary_output(monkeypatch, tmp_path):
    monkeypatch.setattr(decode, 'probe_stream', lambda *a: (220, 480, Fraction(1, 1000)))
    monkeypatch.setattr(decode.tempfile, 'tempdir', str(tmp_path))
    monkeypatch.setattr(decode, 'run', Mock(side_effect=decode.VideoDecodeTimeout('deadline')))
    with pytest.raises(decode.VideoDecodeTimeout):
        decode.decode_strip('clip.mp4', 0, 0, 100, 20, max_frames=7)
    assert not list(tmp_path.glob('*.gray'))


@pytest.mark.parametrize('metadata', [None, 1])
def test_all_analysis_retries_keep_frame_budget(monkeypatch, metadata):
    monkeypatch.setattr(analyze, 'probe_frame_count', lambda *a: metadata)
    worker = Mock(side_effect=[{'error': 'no timer-like region found'},
                               {'error': 'no timer-like region found'},
                               {'time_s': 2, 'anchor': 'test'}])
    monkeypatch.setattr(analyze, '_analyze', worker)
    assert analyze.analyze('clip.mp4', max_frames=7)['time_s'] == 2
    assert [call.kwargs['max_frames'] for call in worker.call_args_list] == [7, 7, 7]


def test_both_streaming_passes_keep_frame_budget(monkeypatch):
    changed = SimpleNamespace(mean=lambda **kwargs: 0)
    timer = SimpleNamespace(sum=lambda: 1)
    monkeypatch.setattr(analyze, 'find_timer_blocks', lambda *a, **k: timer)
    monkeypatch.setattr(analyze, '_strip_geometry', lambda *a: (None, 1, (0, 0, 100, 20)))
    calls = []

    def worker(*args, **kwargs):
        calls.append(kwargs)
        if 'on_progress' in kwargs:
            assert kwargs['on_progress'](changed, [])
        return changed, [], (220, 480), None

    monkeypatch.setattr(analyze, 'decode', worker)
    analyze._decode_with_timer('clip.mp4', max_frames=7)
    assert [call['max_frames'] for call in calls] == [7, 7]
    assert calls[1]['strip_geo'] == (0, 0, 100, 20)


def test_fallback_strip_decode_keeps_frame_budget(monkeypatch):
    monkeypatch.setattr(analyze, '_strip_geometry', lambda *a: ((0, 0, 100, 20), 1, (0, 0, 100, 20)))
    worker = Mock(side_effect=RuntimeError('stop after verifying budget'))
    monkeypatch.setattr(analyze, 'decode_strip', worker)
    with pytest.raises(RuntimeError, match='verifying budget'):
        analyze._measure('clip.mp4', (None, None, (220, 480), None, None), None,
                         None, False, False, None, True, None, 3, max_frames=7)
    assert worker.call_args.kwargs['max_frames'] == 7


def test_ffmpeg_outputs_are_capped_before_pipe_or_file_growth():
    command = decode._decode_command('clip.mp4', 220, 480, (0, 0, 100, 20), 'strip.gray', 7)
    assert command.count('-frames:v') == 2
    assert [command[i + 1] for i, arg in enumerate(command) if arg == '-frames:v'] == ['8', '8']
    assert command[command.index('-fs') + 1] == str(decode._MAX_STRIP_BYTES + 1)

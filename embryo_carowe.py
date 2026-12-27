#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""Embryo Caro engine wrapper — port từ repo nguyen05566/caro-ws-bot.

Điều khiển nhị phân pbrain-embryo qua giao thức Gomocup:
  RECTSTART 15,19  → khởi tạo bàn 15×19
  BOARD / TURN     → đồng bộ bàn cờ
  INFO timeout_turn 2000  → giới hạn 2s/nước
  INFO ponder 1         → tính toán mentre đối thủ nghĩ

Trả về tọa độ (x, y) cho bot gửi qua WebSocket.

Dùng:  python3 embryo_carowe.py   (test độc lập)
       from embryo_carowe import EmbryoEngine
"""
import os
import re
import resource
import selectors
import shlex
import signal
import subprocess
import sys
import threading
import time
from pathlib import Path

ENGINE_DIR = Path(__file__).resolve().parent / 'embryo-engine'
EMBRYO_BINARY = 'pbrain-embryo'          # aarch64 native (md5 trùng jieqi-core)
EMBRYO_TIMEOUT_TURN = int(os.environ.get('CARO_ENGINE_TIMEOUT_TURN', '2000') or 2000)
EMBRYO_MATCH_TIMEOUT = 1800000
ENGINE_AS_LIMIT_MB = int(os.environ.get('CARO_ENGINE_AS_LIMIT_MB', '0') or 0)


def _engine_limits():
    resource.setrlimit(resource.RLIMIT_CORE, (0, 0))
    if ENGINE_AS_LIMIT_MB > 0:
        limit = ENGINE_AS_LIMIT_MB * 1024 * 1024
        try:
            soft, hard = resource.getrlimit(resource.RLIMIT_AS)
            if hard == resource.RLIM_INFINITY or hard >= limit:
                resource.setrlimit(resource.RLIMIT_AS, (limit, hard))
        except (ValueError, OSError):
            pass


def detect_embryo_binary():
    """Tìm binary pbrain-embryo phù hợp kiến trúc máy."""
    for name in (f'pbrain-embryo.{os.uname().machine}', 'pbrain-embryo'):
        p = ENGINE_DIR / name
        if p.exists() and p.stat().st_size > 1000:
            return str(p)
    return None


class EmbryoEngine:
    def __init__(self, timeout_turn=EMBRYO_TIMEOUT_TURN, board_width=15,
                 board_height=19, match_timeout_ms=EMBRYO_MATCH_TIMEOUT):
        self.binary = detect_embryo_binary()
        self.remote_ssh = os.environ.get('CARO_ENGINE_SSH', '').strip()
        self.cmd_override = os.environ.get('CARO_ENGINE_CMD', '').strip()
        self.remote_cmd = os.environ.get(
            'CARO_ENGINE_REMOTE_CMD',
            'cd ~/caro_bot_embryo && exec ./embryo-engine/pbrain-embryo.x86_64'
        ).strip()
        self.timeout_turn = timeout_turn
        self.match_timeout_ms = match_timeout_ms
        self.time_left_ms = self.match_timeout_ms
        self._match_start_mono = None
        self.board_width = board_width
        self.board_height = board_height
        self.proc = None
        self.lock = threading.Lock()
        self._buffer = bytearray()
        self.my_side = 1
        self._initialized = False
        self._selector = None
        self._synced = False
        self._expected_history_len = -1

    # ------------------------------------------------------------------ #
    #  Quản lý tiến trình engine
    # ------------------------------------------------------------------ #
    def _init_selector(self):
        self._close_selector()
        if self.proc and self.proc.stdout:
            try:
                self._selector = selectors.DefaultSelector()
                self._selector.register(self.proc.stdout, selectors.EVENT_READ)
            except Exception:
                self._selector = None

    def _close_selector(self):
        if self._selector:
            try:
                self._selector.close()
            except Exception:
                pass
            self._selector = None

    def _death_reason(self):
        if not self.proc:
            return ''
        rc = self.proc.poll()
        if rc is None:
            return ''
        if rc < 0:
            try:
                name = signal.Signals(-rc).name
            except ValueError:
                name = str(-rc)
            return f'SIG{name}'
        return f'exit {rc}'

    def _engine_command(self):
        """Lệnh khởi động engine: CARO_ENGINE_CMD, qua SSH, hoặc binary local.

        Android/Termux: binary 'pbrain-embryo' chỉ là launcher gọi
        execv('/usr/bin/qemu-x86_64-static') — không tồn tại trên Android.
        Dùng run_engine_local.sh (qemu-x86_64 -L sysroot-x86_64) nếu có.
        """
        if self.cmd_override:
            return shlex.split(self.cmd_override)
        if self.remote_ssh:
            prefix = shlex.split(self.remote_ssh)
            return prefix + [self.remote_cmd]
        # Máy x86_64 (vd GitHub Actions/Ubuntu): binary .x86_64 chạy native,
        # không cần wrapper qemu của Android.
        if os.uname().machine == 'x86_64' and (ENGINE_DIR / 'pbrain-embryo.x86_64').exists():
            return [str(ENGINE_DIR / 'pbrain-embryo.x86_64')]
        local_sh = ENGINE_DIR / 'run_engine_local.sh'
        if local_sh.exists():
            return ['bash', str(local_sh)]
        return [self.binary]

    def _start_engine_process(self):
        cmd = self._engine_command()
        popen_kwargs = dict(
            stdin=subprocess.PIPE, stdout=subprocess.PIPE,
            stderr=subprocess.DEVNULL, cwd=str(ENGINE_DIR),
        )
        if not self.remote_ssh:
            popen_kwargs['preexec_fn'] = _engine_limits
        self.proc = subprocess.Popen(cmd, **popen_kwargs)
        self._buffer = bytearray()
        self._init_selector()
        return self.proc

    def _send_time_infos(self):
        self._send(f'INFO timeout_turn {self.timeout_turn}')
        self._send(f'INFO timeout_match {self.match_timeout_ms}')
        self._send(f'INFO time_left {self.time_left_ms}')

    def _send(self, cmd):
        if self.proc and self.proc.poll() is None:
            try:
                self.proc.stdin.write((cmd + '\n').encode('utf-8'))
                self.proc.stdin.flush()
            except Exception:
                pass

    def _read_line(self, timeout=10.0):
        if not self.proc or self.proc.poll() is not None:
            return ''
        deadline = time.monotonic() + timeout
        while True:
            idx = self._buffer.find(b'\n')
            if idx >= 0:
                line_bytes = bytes(self._buffer[:idx]).strip()
                del self._buffer[:idx + 1]
                return line_bytes.decode('utf-8', errors='replace')
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                return ''
            try:
                if self._selector:
                    ready = self._selector.select(timeout=min(remaining, 0.1))
                else:
                    sel = selectors.DefaultSelector()
                    sel.register(self.proc.stdout, selectors.EVENT_READ)
                    ready = sel.select(timeout=min(remaining, 0.1))
                    sel.close()
                if ready:
                    chunk = os.read(self.proc.stdout.fileno(), 4096)
                    if not chunk:
                        return ''
                    self._buffer.extend(chunk)
            except Exception:
                return ''

    def _drain_output(self):
        deadline = time.monotonic() + 0.3
        while time.monotonic() < deadline:
            line = self._read_line(timeout=0.05)
            if not line:
                break

    def start_game(self, my_symbol=1):
        """Khởi động (hoặc reset) engine cho ván mới."""
        with self.lock:
            self._match_start_mono = time.monotonic()
            self.time_left_ms = self.match_timeout_ms
            if self.proc and self.proc.poll() is None:
                self._send('RESTART')
                for _ in range(5):
                    if self._read_line(timeout=0.5).upper() == 'OK':
                        break
                self._send('RECTSTART 15,19')
                for _ in range(5):
                    if self._read_line(timeout=0.5).upper() == 'OK':
                        break
                self._synced = False
                self._expected_history_len = -1
                self._send_time_infos()
                self._send('INFO ponder 1')
                self.my_side = my_symbol
                self._initialized = True
                return True

            self._synced = False
            self._expected_history_len = -1
            reason = self._death_reason()
            if reason:
                print(f'[embryo] engine đã chết ({reason}) — khởi động lại', flush=True)
            self._stop_unlocked()
            if not self.binary and not self.remote_ssh and not self.cmd_override:
                return False
            try:
                self._start_engine_process()
                self.my_side = my_symbol
                self._send('RECTSTART 15,19')
                for _ in range(10):
                    if self._read_line(timeout=1.0).upper() == 'OK':
                        break
                self._send_time_infos()
                self._send('INFO ponder 1')
                time.sleep(0.2)
                self._drain_output()
                self._initialized = True
                return True
            except Exception:
                self._stop_unlocked()
                return False

    def get_move(self, board_history, my_side):
        """board_history: [[x, y, sym], ...] sym 0/1 theo gamevh; trả (x, y) hoặc None."""
        with self.lock:
            try:
                if not self._initialized or not self.proc or self.proc.poll() is not None:
                    reason = self._death_reason()
                    if reason:
                        print(f'[embryo] engine chết ({reason}) — mất nước, fallback JS',
                              flush=True)
                    return None
                self.my_side = my_side

                if self._match_start_mono is not None:
                    elapsed_ms = int((time.monotonic() - self._match_start_mono) * 1000)
                    self.time_left_ms = max(self.match_timeout_ms - elapsed_ms,
                                            self.timeout_turn)
                else:
                    self._match_start_mono = time.monotonic()

                self._send_time_infos()
                t0 = time.monotonic()

                can_use_turn = (self._synced and
                                len(board_history) == self._expected_history_len + 1)
                if can_use_turn:
                    last_x, last_y, _ = board_history[-1]
                    self._send(f'TURN {last_x},{last_y}')
                else:
                    self._send('BOARD')
                    for (x, y, sym) in board_history:
                        c = 1 if sym == self.my_side else 2
                        self._send(f'{x},{y},{c}')
                    self._send('DONE')

                deadline = time.monotonic() + (self.timeout_turn / 1000.0) + 2.0
                while time.monotonic() < deadline:
                    line = self._read_line(timeout=0.1)
                    if not line:
                        continue
                    if line.startswith(('MESSAGE', 'ERROR', 'DEBUG')):
                        continue
                    m = re.match(r'^\s*(\d+)\s*,\s*(\d+)\s*$', line)
                    if m:
                        mx, my = int(m.group(1)), int(m.group(2))
                        if not (0 <= mx < self.board_width and
                                0 <= my < self.board_height):
                            continue
                        self._synced = True
                        self._expected_history_len = len(board_history) + 1
                        self.time_left_ms = max(self.time_left_ms -
                                                int((time.monotonic() - t0) * 1000),
                                                self.timeout_turn)
                        return (mx, my)
                self._synced = False
                return None
            except Exception:
                self._synced = False
                return None

    def _stop_unlocked(self):
        if self.proc:
            try:
                self._send('END')
            except Exception:
                pass
            try:
                self.proc.terminate()
                self.proc.wait(3)
            except Exception:
                try:
                    self.proc.kill()
                except Exception:
                    pass
            self.proc = None
            self._initialized = False
        self._close_selector()

    def stop(self):
        with self.lock:
            self._stop_unlocked()

    def reset_match_clock(self):
        """Ván mới = trận mới: reset đồng hồ 30 phút của trận.

        Không reset thì sau 30 phút kể từ lúc engine khởi động, time_left
        gửi cho engine rơi xuống rất thấp → engine tự chơi vội (~180ms/nước)
        và yếu đi rõ rệt dù timeout_turn vẫn 5000ms.
        """
        self._match_start_mono = time.monotonic()
        self.time_left_ms = self.match_timeout_ms


if __name__ == '__main__':
    eng = EmbryoEngine()
    assert eng.binary, 'không tìm thấy binary pbrain-embryo'
    ok = eng.start_game(my_symbol=0)
    print('start_game:', ok)
    mv = eng.get_move([], 0)
    print('bàn trống →', mv)
    hist = [[7, 9, 1]]
    mv = eng.get_move(hist, 0)
    print('sau auto tâm đối thủ →', mv, '(sync F lần đầu)')
    hist.append([mv[0], mv[1], 0]) if mv else None
    if mv:
        hist.append([6, 8, 1])
        mv2 = eng.get_move(hist, 0)
        print('TURN fast-path →', mv2, '(sync T)')
    hist2 = [[7, 9, 1], [5, 7, 0], [6, 8, 1]]
    mv3 = eng.get_move(hist2, 0)
    print('BOARD resync →', mv3)
    eng.stop()
    print('OK')

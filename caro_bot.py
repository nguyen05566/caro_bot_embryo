#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
caro_bot.py — Bot Caro gamevh.net (WebSocket + Engine Embryo + delay 3-5s)

Tính năng:
  • Đăng nhập tài khoản qua HTTP (gamevh.net/login.jsp) — theo cờ úp bot
  • Kết nối WebSocket trực tiếp (wss://gamevh.net/ws/gameServer) với cookie session
  • Tự tạo bàn cờ cược 100xu (betId = 2)
  • Sử dụng engine Embryo (pbrain-embryo, Gomocup protocol) để tính nước đi
  • Delay ngẫu nhiên 3–7 giây trước mỗi nước đi (giả lập con người)
  • Fallback heuristic nếu engine không trả lời kịp

Yêu cầu:
  pip install websockets

  Engine binary: embryos-engine/pbrain-embryo (tải từ repo gốc)

Dùng:
  python3 caro_bot.py
"""

import asyncio
import json
import http.cookiejar
import os
import random
import re
import signal
import sys
import time
import urllib.parse
import urllib.request
from pathlib import Path

import websockets

ROOT = Path(__file__).resolve().parent
sys.path.insert(0, str(ROOT))

from embryo_carowe import EmbryoEngine  # noqa: E402

# ════════════════════════════════════════════════════════════════════
# CẤU HÌNH
# ════════════════════════════════════════════════════════════════════

USERNAME = 'dung012'
PASSWORD = 'dung123456'

BASE_HOST = os.environ.get('CARO_HOST') or 'gamevh.net'
LOGIN_URL = f'https://{BASE_HOST}/login.jsp'
GAME_URL = f'https://{BASE_HOST}/play/caro/0'
WS_URL = f'wss://{BASE_HOST}/ws/gameServer'

# Bàn cờ 100xu → betId = 2 (ladder [20, 40, 100, 200, 400, 1000, 2000])
BET_AMOUNTS = {0: 20, 1: 40, 2: 100, 3: 200, 4: 400, 5: 1000, 6: 2000, 7: 4000, 8: 10000, 9: 20000, 10: 40000, 11: 100000}
BET_ID = int(os.environ.get('CARO_BET_ID', '2'))  # mặc định 100xu (betId=2)
TABLE_NAME = os.environ.get('CARO_TABLE_NAME') or f'Bàn Caro {BET_AMOUNTS.get(BET_ID, BET_ID)}xu'

# Số ván tối đa rồi dừng (0 = chơi vô hạn). CARO_MAX_GAMES=1 → thắng/thua 1 ván là thoát.
MAX_GAMES = int(os.environ.get('CARO_MAX_GAMES', '0') or 0)

# Cứ mỗi N ván thì rời sảnh vào lại (frame ENTER_PLACE) rồi tạo bàn mới —
# tránh đụng lại đối thủ/cùng bàn cũ quá nhiều ván liên tiếp. 0 = tắt.
NEW_TABLE_EVERY = int(os.environ.get('CARO_NEW_TABLE_EVERY', '0') or 0)

# Lưu state.json qua restart để không tính lại ván đã hoàn thành
STATE_FILE = ROOT / 'state.json'


def _load_state():
    try:
        st = json.loads(STATE_FILE.read_text(encoding='utf-8'))
        return [int(st.get('w', 0)), int(st.get('l', 0)), int(st.get('d', 0))]
    except Exception:
        return None


def _save_state(wld):
    try:
        STATE_FILE.write_text(json.dumps({'w': wld[0], 'l': wld[1], 'd': wld[2]}),
                              encoding='utf-8')
    except Exception:
        pass


def _clear_state():
    try:
        STATE_FILE.unlink()
    except Exception:
        pass

# Delay suy nghĩ (giây): random giữa min và max trước mỗi nước đi
DELAY_MIN = 3.0
DELAY_MAX = 5.0

BOARD_W = 15
BOARD_H = 19

ENGINE_TIMEOUT = 20.0

# Proxy tuỳ chọn cho môi trường chặn outbound (vd. http://127.0.0.1:8888).
# Mặc định None = trực tiếp.
PROXY_URL = os.environ.get('CARO_PROXY') or None

# ════════════════════════════════════════════════════════════════════
# LỆNH WEBSOCKET (binary protocol, big-endian u16)
# ════════════════════════════════════════════════════════════════════

CMD = {
    'PONG': 300, 'PING': 301, 'LEAVE_PLACE': 401, 'ENTER_CHILD_PLACE': 402,
    'GET_TABLE_DATA_EX': 433,
    'CREATE_RULE': 405, 'PLAYER_ENTERED': 406, 'PLAYER_EXITED': 407, 'KICK_PLAYER': 410,
    'LIST_TABLE': 412, 'LIST_BET_AMT': 413, 'TABLE_DATA': 415,
    'START_MATCH': 417, 'GAMEOVER': 418, 'ENTER_STATE': 419, 'SET_TURN': 420,
    'SET_PLAYER_STATUS': 421, 'BALANCE_CHANGED': 431, 'SET_READY': 434,
    'PLAY': 502, 'MOVE': 529,
}

EMPTY = -1
CIRCLE = 0
CROSS = 1

SYM_NAME = {EMPTY: '·', CIRCLE: 'O', CROSS: 'X'}


def u16be(v: int) -> bytes:
    return bytes([(v >> 8) & 0xFF, v & 0xFF])


class _Buf:
    """Đọc dữ liệu big-endian theo đúng định dạng InboundMessage của client."""

    def __init__(self, data, pos=0):
        self.data = data
        self.pos = pos

    def take(self, n):
        if n < 0 or self.pos + n > len(self.data):
            raise ValueError(f'thiếu dữ liệu: cần {n} byte tại {self.pos}/{len(self.data)}')
        out = self.data[self.pos:self.pos + n]
        self.pos += n
        return out

    def u8(self):
        return self.take(1)[0]

    def i8(self):
        v = self.u8()
        return v - 256 if v > 127 else v

    def u16(self):
        return int.from_bytes(self.take(2), 'big', signed=False)

    def i16(self):
        return int.from_bytes(self.take(2), 'big', signed=True)

    def i32(self):
        return int.from_bytes(self.take(4), 'big', signed=True)

    def i64(self):
        return int.from_bytes(self.take(8), 'big', signed=True)

    def ascii(self):
        n = self.i8()
        if n < 0:
            n += 256
        return self.take(n).decode('ascii', 'replace')

    def string(self):
        n = self.u16()
        return self.take(n * 2).decode('utf-16-be', 'replace')

    def bytearray(self):
        n = self.u16()
        return self.take(n)


def decode_table_data_ex(data):
    """Giải mã GET_TABLE_DATA_EX (433) đúng theo client game.

    Client đọc lần lượt: status -> fillStateData -> fillTableData (chứa
    mySlotId) -> fillPlayerMatchPoint -> fillBoardData -> autoStart ->
    currency -> tableArgs. Trước đây bot parse nhầm phần state thành slot
    nên thường không biết mình thuộc slot nào.
    """
    r = _Buf(data, 2)
    status = r.u8()
    if status != 0:
        raise ValueError(f'status={status}')

    state_count = r.u8()
    for _ in range(state_count):
        r.u8()              # state.sid
        r.ascii()           # state.code
        r.u8()              # state.mode
        command_count = r.u8()
        for _ in range(command_count):
            r.u8()          # command.position
            r.ascii()       # command.code
            r.string()      # command.name
            r.u8()          # fillBoardState
            r.u8()          # takeConfirmation
    begin_state_id = r.u8()

    my_slot = r.i8()
    playing = r.u8() == 1
    player_count = r.u8()
    players = []
    for _ in range(player_count):
        slot_id = r.i8()
        player_id = r.i64()
        full_name = r.string()
        avatar_id = r.i16()
        avatar = r.ascii()
        tag_id = r.u8()
        r.i64()             # chipBalance
        r.i64()             # starBalance
        score = r.i64()
        level = r.u8()
        owner = r.u8() == 1
        players.append({
            'slot': slot_id, 'player_id': player_id, 'name': full_name,
            'avatar_id': avatar_id, 'avatar': avatar, 'tag_id': tag_id,
            'score': score, 'level': level, 'owner': owner,
        })

    current_turn_slot = r.i8()
    current_turn_timeout = r.i16()
    slot_remain_duration = r.i16()
    current_state = r.u8()

    match_point_count = r.u8()
    for _ in range(match_point_count):
        r.u8()
        r.i32()

    board_w = r.u8()
    board_h = r.u8()
    cursor_pos = r.i16()
    board_data = r.bytearray()
    is_auto_start = r.u8() == 1
    currency = r.u8()
    args_count = r.u8()
    table_args = {}
    for _ in range(args_count):
        key = r.ascii()
        table_args[key] = r.string()

    return {
        'status': status,
        'my_slot': my_slot,
        'playing': playing,
        'players': players,
        'current_turn_slot': current_turn_slot,
        'current_turn_timeout': current_turn_timeout,
        'slot_remain_duration': slot_remain_duration,
        'current_state': current_state,
        'begin_state_id': begin_state_id,
        'board_w': board_w,
        'board_h': board_h,
        'cursor_pos': cursor_pos,
        'board_data': board_data,
        'is_auto_start': is_auto_start,
        'currency': currency,
        'table_args': table_args,
    }


# ════════════════════════════════════════════════════════════════════
# HTTP SESSION (đăng nhập gamevh.net — theo cờ úp bot)
# ════════════════════════════════════════════════════════════════════

class HttpSession:
    """Giữ cookie session như requests.Session nhưng dùng urllib."""

    def __init__(self):
        self.cj = http.cookiejar.CookieJar()
        handlers = [
            urllib.request.HTTPCookieProcessor(self.cj),
            urllib.request.HTTPRedirectHandler(),
        ]
        if PROXY_URL:
            handlers.append(urllib.request.ProxyHandler({
                'http': PROXY_URL,
                'https': PROXY_URL,
            }))
        self.op = urllib.request.build_opener(*handlers)
        self.headers = {
            "User-Agent": "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 "
                           "(KHTML, like Gecko) Chrome/139.0 Safari/537.36",
            "Accept-Language": "vi-VN,vi;q=0.9,en;q=0.7",
        }
        for k, v in self.headers.items():
            self.op.addheaders.append((k, v))

    def get(self, url, timeout=20):
        req = urllib.request.Request(url, headers=dict(self.op.addheaders))
        r = self.op.open(req, timeout=timeout)
        return r.read().decode('utf-8', 'replace'), r.geturl()

    def post(self, url, data=None, timeout=20, headers=None):
        body = urllib.parse.urlencode(data or {}).encode()
        h = dict(self.op.addheaders)
        if headers:
            h.update(headers)
        req = urllib.request.Request(url, data=body, headers=h)
        r = self.op.open(req, timeout=timeout)
        return r.read().decode('utf-8', 'replace'), r.geturl()

    def get_cookies_str(self):
        try:
            parts = [f"{c.name}={c.value}" for c in self.cj]
            return "; ".join(parts)
        except Exception:
            return ""


def fetch_session_info(username, password):
    """Đăng nhập gamevh.net → (cookie_str, token, nickname, player_id, place_path)."""
    session = HttpSession()
    try:
        session.get(LOGIN_URL, timeout=20)
        session.post(
            LOGIN_URL, timeout=20,
            data={"redirect": "/", "USER_NAME": username, "PASSWORD": password,
                  "AUTO_LOGIN": "true", "LOGIN": "Đăng nhập"},
            headers={"Origin": f"https://{BASE_HOST}",
                     "Referer": LOGIN_URL,
                     "Content-Type": "application/x-www-form-urlencoded"},
        )
        page_html, _ = session.get(GAME_URL, timeout=20)

        tm = re.search(r"var\s+token\s*=\s*(-?\d+)", page_html)
        if not tm:
            return None
        token = int(tm.group(1))

        nm = re.search(r'var\s+currentPlayerNickName\s*=\s*["\']([^"\']+)["\']', page_html)
        nickname = nm.group(1).strip() if nm else username

        pid = re.search(r"var\s+currentPlayerId\s*=\s*(\d+)", page_html)
        player_id = int(pid.group(1)) if pid else 0

        pm = re.search(r'var\s+placePath\s*=\s*["\']([^"\']+)["\']', page_html)
        place_path = pm.group(1) if pm else 'Lobby.caro.0'

        cookie_str = session.get_cookies_str()
        print(f"[SESSION] Login OK | Token: {token} | Nick: {nickname} | ID: {player_id}")
        print(f"[SESSION] Place path: {place_path}")
        print(f"[SESSION] Cookies: {cookie_str[:80]}...")
        return cookie_str, token, nickname, player_id, place_path
    except Exception as e:
        print(f"[SESSION] Lỗi đăng nhập: {e}")
        return None


# ════════════════════════════════════════════════════════════════════
# BOT
# ════════════════════════════════════════════════════════════════════

class CaroBot:
    def __init__(self, username, password):
        self.username = username
        self.password = password
        self.ws = None
        self.engine = None
        self.running = True

        self.cookie_str = None
        self.token = None
        self.nickname = None
        self.player_id = 0
        self.place_path = 'Lobby.caro.0'

        self.w = BOARD_W
        self.h = BOARD_H
        self.grid = [[EMPTY] * self.w for _ in range(self.h)]
        self.history = []
        self.my_symbol = None
        self.my_sid = None
        self.turn_sid = None
        self.first_auto_sym = None
        self.playing = False
        self.at_table = False
        self.creating = False
        self.pending_move = False
        self.block_until_move = False
        self.moved_this_turn = False

        self.game_no = 0
        self.balance = 0
        self.balance_at_go = None

        self.wld = [0, 0, 0]
        saved = _load_state()
        if saved:
            self.wld = saved
            self.log(f'✅ Khôi phục tỉ số từ lần trước: w={saved[0]} l={saved[1]} d={saved[2]}')

    def log(self, msg):
        print(f'[{time.strftime("%H:%M:%S")}] {msg}', flush=True)

    # ------------------------------------------------------------------ #
    # Frame helpers
    # ------------------------------------------------------------------ #
    def frame_ping(self):
        return u16be(CMD['PING'])

    def frame_pong(self):
        return u16be(CMD['PONG'])

    def frame_enter_place(self):
        place = self.place_path
        data = list(u16be(CMD['LEAVE_PLACE']))
        data.append(len(place))
        data.extend([c & 0xFF for c in place.encode('ascii')])
        data.extend([0, 0, 1])
        return bytes(data)

    def frame_create_rule(self, bet_id):
        data = list(u16be(CMD['CREATE_RULE']))
        data.append(bet_id & 0xFF)
        data.append(2)
        for key, value in [('formattedName', TABLE_NAME), ('password', '')]:
            kb = key.encode('ascii')
            data.append(len(kb))
            data.extend(kb)
            vb = value.encode('utf-16-be')
            data.append((len(value) >> 8) & 0xFF)
            data.append(len(value) & 0xFF)
            data.extend(vb)
        return bytes(data)

    def frame_set_ready(self):
        return u16be(CMD['SET_READY'])

    def frame_get_table(self):
        return u16be(CMD['GET_TABLE_DATA_EX']) + bytes([0])

    def frame_play(self, pos):
        return u16be(CMD['PLAY']) + bytes([(pos >> 8) & 0xFF, pos & 0xFF])

    # ------------------------------------------------------------------ #
    # WebSocket
    # ------------------------------------------------------------------ #
    def _pack_str_cmd(self, cmd, data=b''):
        """Pack a string command (negative length prefix) like cờ úp bot."""
        cmd_bytes = cmd.encode('ascii')
        result = bytearray()
        result.append((-len(cmd_bytes)) & 0xFF)
        result.extend(cmd_bytes)
        result.extend(data)
        return bytes(result)

    def _pack_int_cmd(self, cmd, data=b''):
        """Pack an int command (2 bytes big-endian)."""
        result = bytearray()
        result.extend((cmd >> 8) & 0xFF, cmd & 0xFF) if False else bytes([(cmd >> 8) & 0xFF, cmd & 0xFF])
        result.extend(data)
        return bytes(result)

    def _pack_ascii(self, value):
        encoded = value.encode('ascii')[:255]
        return bytes([len(encoded)]) + encoded

    def _pack_int(self, value):
        import struct
        return struct.pack('>i', value)

    def _pack_byte(self, value):
        return bytes([value & 0xFF])

    async def _send_login(self):
        """Gửi LOGIN message (theo cờ úp bot) — cmd 302 (string 'LOGIN')."""
        data = bytearray()
        data.extend(self._pack_ascii(self.nickname or self.username))
        data.extend(self._pack_int(self.token or 0))
        data.extend(self._pack_ascii('5.0.2'))
        data.extend(self._pack_ascii(''))
        data.extend(self._pack_ascii('caro'))
        data.extend(self._pack_byte(1))
        msg = self._pack_str_cmd('LOGIN', bytes(data))
        await self.ws.send(msg)
        self.log(f'→ Gửi LOGIN (nick={self.nickname}, token={self.token})')

    async def connect(self):
        self.log(f'Kết nối WebSocket: {WS_URL}')
        if PROXY_URL:
            self.log(f'[proxy] {PROXY_URL}')
        try:
            headers = {}
            if self.cookie_str:
                headers['Cookie'] = self.cookie_str
            self.ws = await websockets.connect(
                WS_URL, max_size=2 ** 23, open_timeout=15,
                additional_headers=headers, proxy=PROXY_URL)
        except Exception as e:
            self.log(f'✗ Kết nối WS thất bại: {e}')
            return False

        self.log('✓ WS đã mở')
        # Gửi LOGIN trước (theo cờ úp bot)
        await self._send_login()
        await asyncio.sleep(1)
        # Sau đó gửi ENTER_PLACE
        await self.ws.send(self.frame_enter_place())
        self.log(f'→ Gửi ENTER_PLACE {self.place_path}')

        asyncio.create_task(self._ping_loop())
        return True

    async def _ping_loop(self):
        while self.running and self.ws and self.ws.state.name == 'OPEN':
            try:
                await self.ws.send(self.frame_ping())
                await asyncio.sleep(15)
            except Exception:
                break

    async def send(self, data, label=''):
        if not self.ws or not self.ws.state.name == 'OPEN':
            self.log('✗ WS chưa mở, không gửi được')
            return
        try:
            await self.ws.send(data)
            if label:
                self.log(f'↑ {label}')
        except Exception as e:
            self.log(f'✗ Gửi WS lỗi: {e}')

    # ------------------------------------------------------------------ #
    # Engine Embryo
    # ------------------------------------------------------------------ #
    def get_engine_move(self):
        if self.engine is None:
            self.engine = EmbryoEngine()
            self.log(f'[embryo] binary={self.engine.binary or "CHƯA TÌM THẤY"}')

        need_start = (not self.engine._initialized or
                      (self.engine.proc and self.engine.proc.poll() is not None))
        if need_start:
            ok = self.engine.start_game(my_symbol=self.my_symbol if self.my_symbol is not None else 1)
            if not ok:
                self.log('[embryo] start_game thất bại')
                return None
            self.log(f'[embryo] ván mới gameNo={self.game_no} sym={self.my_symbol}')

        t0 = time.monotonic()
        mv = self.engine.get_move(self.history, self.my_symbol if self.my_symbol is not None else 1)
        dt = int((time.monotonic() - t0) * 1000)
        if mv:
            self.log(f'[embryo] ({mv[0]},{mv[1]}) trong {dt}ms')
        else:
            self.log(f'[embryo] không tính được ({dt}ms)')
        return mv

    def stop_engine(self):
        if self.engine:
            self.engine.stop()

    def _relogin(self):
        """Đăng nhập lại (cookie/token). Trả True nếu thành công."""
        result = fetch_session_info(self.username, self.password)
        if not result:
            return False
        self.cookie_str, self.token, self.nickname, self.player_id, self.place_path = result
        return True

    def heuristic_move(self):
        cx, cy = self.w // 2, self.h // 2
        best = None
        best_dist = 10 ** 9
        for y in range(self.h):
            for x in range(self.w):
                if self.grid[y][x] == EMPTY:
                    d = abs(x - cx) + abs(y - cy)
                    if d < best_dist:
                        best_dist = d
                        best = (x, y)
        return best

    async def make_move(self, x, y):
        delay = random.uniform(DELAY_MIN, DELAY_MAX)
        self.log(f'⏳ Đợi {delay:.1f}s trước khi đi ...')
        await asyncio.sleep(delay)

        pos = y * self.w + x
        sym = self.my_symbol if self.my_symbol is not None else CIRCLE
        self.grid[y][x] = sym
        self.history.append([x, y, sym])
        self.block_until_move = True
        self.moved_this_turn = True

        await self.send(self.frame_play(pos),
                        f'PLAY ({x},{y}) {SYM_NAME[sym]}')

    async def respond_to_turn(self):
        if (self.pending_move or self.block_until_move or not self.playing
                or self.my_symbol is None or self.my_sid is None):
            return
        if self.turn_sid != self.my_sid:
            return

        self.pending_move = True
        mv = self.get_engine_move()
        if mv is None:
            self.log('[embryo] timeout/lỗi → fallback heuristic')
            mv = self.heuristic_move()

        if mv:
            x, y = mv
            if 0 <= x < self.w and 0 <= y < self.h and self.grid[y][x] == EMPTY:
                await self.make_move(x, y)
            else:
                self.log(f'✗ Nước ({x},{y}) không hợp lệ')
        else:
            self.log('✗ Không tìm được nước đi nào')

        self.pending_move = False

    async def create_table(self):
        if self.creating or self.at_table or not self.ws or not self.ws.state.name == 'OPEN':
            return
        self.creating = True
        self.log(f'🎲 Tạo bàn {TABLE_NAME} (betId={BET_ID} = {BET_AMOUNTS.get(BET_ID, BET_ID)}xu) ...')
        await self.send(self.frame_create_rule(BET_ID), f'CREATE_RULE {BET_AMOUNTS.get(BET_ID, BET_ID)}xu')
        asyncio.create_task(self._create_timeout())

    async def _create_timeout(self):
        await asyncio.sleep(12)
        if self.creating:
            self.creating = False
            self.log('⚠ Tạo bàn quá lâu — thử lại sau 10s')
            await asyncio.sleep(10)
            await self.create_table()

    async def set_ready(self, label=''):
        if not self.at_table or self.playing:
            return
        await self.send(self.frame_set_ready(), f'SET_READY {label}')

    # ------------------------------------------------------------------ #
    # Xử lý frame
    # ------------------------------------------------------------------ #
    async def handle_frame(self, data):
        if len(data) < 2:
            return
        cmd = (data[0] << 8) | data[1]

        if cmd == CMD['PING']:
            await self.send(self.frame_pong(), 'PONG (trả lời ping)')
            return
        if cmd == CMD['PONG']:
            return

        if cmd == CMD['CREATE_RULE']:
            if len(data) >= 3:
                st = data[2]
                if st == 0:
                    self.creating = False
                    self.at_table = True
                    self.log(f'✓ Bàn {TABLE_NAME} đã tạo — chờ đối thủ')
                    await self.set_ready('vào bàn')
                else:
                    self.creating = False
                    self.log(f'✗ Tạo bàn lỗi status={st}')
            return

        if cmd == CMD['SET_READY']:
            return

        if cmd == CMD['START_MATCH']:
            try:
                pos = 2
                pc = data[pos]; pos += 1
                for _ in range(pc):
                    pos += 1
                    pos += 4
                self.w = data[pos]; pos += 1
                self.h = data[pos]; pos += 1
                self.log(f'▶ BẮT ĐẦU VÁN {self.w}x{self.h}')
                self.playing = True
                self.at_table = True
                self.creating = False
                self.grid = [[EMPTY] * self.w for _ in range(self.h)]
                self.history = []
                self.my_symbol = None
                self.my_sid = None
                self.turn_sid = None
                self.first_auto_sym = None
                self.block_until_move = False
                self.moved_this_turn = False
                self.pending_move = False
                self.game_no += 1
                if self.engine is not None:
                    self.engine.reset_match_clock()  # ván mới = đồng hồ 30' mới
                self.balance_at_go = self.balance
                await self.send(self.frame_get_table(), 'GET_TABLE (sau START)')
            except Exception as e:
                self.log(f'✗ Parse START_MATCH lỗi: {e}')
            return

        if cmd == CMD['GET_TABLE_DATA_EX']:
            try:
                info = decode_table_data_ex(data)
                slot = info['my_slot']
                cur = info['current_turn_slot']
                if cur in (0, 1):
                    self.turn_sid = cur

                if slot in (0, 1):
                    # slot 0 = O (CIRCLE), slot 1 = X (CROSS)
                    learned = (self.my_sid != slot or self.my_symbol is None)
                    self.my_sid = slot
                    self.my_symbol = CIRCLE if slot == 0 else CROSS
                    if learned:
                        self.log(f'✓ TABLE_DATA: học được slot={slot} quân '
                                 f'{SYM_NAME[self.my_symbol]} (lượt=slot{cur})')
                else:
                    self.log(f'⚠ TABLE_DATA: mySlotId không hợp lệ ({slot}) | '
                             f'lượt=slot{cur} | playing={info["playing"]}')
                self.log(f'   TABLE_DATA: playing={info["playing"]} | '
                         f'players={len(info["players"])} | lượt=slot{cur}')

                if (self.playing and self.my_sid is not None and
                        self.turn_sid == self.my_sid and
                        not self.pending_move and not self.block_until_move and
                        not self.moved_this_turn):
                    await asyncio.sleep(0.5)
                    await self.respond_to_turn()
            except Exception as e:
                self.log(f'✗ Parse TABLE_DATA lỗi: {e}')
            return

        if cmd == CMD['SET_TURN']:
            if len(data) >= 3:
                self.turn_sid = data[2]
                self.log(f'← SET_TURN lượt=slot{self.turn_sid}')
                if (self.my_sid is not None and self.turn_sid == self.my_sid and
                        not self.pending_move and not self.block_until_move
                        and not self.moved_this_turn):
                    await asyncio.sleep(0.3)
                    await self.respond_to_turn()
            return

        if cmd == CMD['MOVE']:
            if len(data) < 5:
                return
            pos = (data[2] << 8) | data[3]
            sym = data[4]
            x = pos % self.w
            y = pos // self.w
            was_empty_history = (len(self.history) == 0)
            # bool(...) để khi history rỗng không giữ alias tới list history
            # (append phía dưới sẽ làm list đó truthy → tưởng nhầm là echo).
            is_my_echo = bool(self.history and self.history[-1][0] == x and
                              self.history[-1][1] == y and
                              self.history[-1][2] == sym)
            self.log(f'← MOVE ({x},{y}) {SYM_NAME[sym]}'
                     + (' [echo của ta]' if is_my_echo else ''))
            if 0 <= x < self.w and 0 <= y < self.h:
                if self.grid[y][x] == EMPTY:
                    self.grid[y][x] = sym
                    self.history.append([x, y, sym])
                elif self.grid[y][x] != sym:
                    self.grid[y][x] = sym
            if is_my_echo:
                self.moved_this_turn = True
                self.block_until_move = False
                # Học symbol từ echo
                if self.my_symbol is None:
                    self.my_symbol = sym
                    self.my_sid = 0 if sym == CIRCLE else 1
                    self.log(f'✓ Học được: slot={self.my_sid} quân {SYM_NAME[sym]}')
            else:
                self.moved_this_turn = False
                if self.my_symbol is None:
                    if was_empty_history:
                        # Nước đầu tiên do server tự đặt (giữa bàn). Chưa thể
                        # biết đó là quân của ta hay đối thủ → chờ TABLE_DATA
                        # cho biết slot của ta trước khi phản hồi SET_TURN.
                        self.first_auto_sym = sym
                        self.log(f'… Nước đầu server tự đặt: {SYM_NAME[sym]} '
                                 f'— chờ TABLE_DATA xác định phe của ta')
                        asyncio.create_task(
                            self._fallback_first_side(self.game_no, sym))
                    else:
                        # Đối thủ đi khi chưa rõ phe → suy ra symbol của mình
                        self.my_symbol = CROSS if sym == CIRCLE else CIRCLE
                        self.my_sid = 0 if self.my_symbol == CIRCLE else 1
                        self.log(f'✓ Suy ra: slot={self.my_sid} quân {SYM_NAME[self.my_symbol]}')
            self.block_until_move = False
            return

        if cmd == CMD['PLAY']:
            if len(data) >= 3:
                st = data[2]
                if st == 0:
                    self.log('← PLAY status=0 (đã chấp nhận)')
                else:
                    self.log(f'← PLAY status={st} (chờ echo xác nhận)')
            return

        if cmd == CMD['GAMEOVER']:
            try:
                pos = 2
                cnt = data[pos]; pos += 1
                entries = []
                for _ in range(cnt):
                    sid = data[pos]; pos += 1
                    res = data[pos]; pos += 1
                    amt = int.from_bytes(data[pos:pos + 8], 'big', signed=True)
                    pos += 8
                    entries.append({'sid': sid, 'res': res, 'amt': amt})
            except Exception:
                entries = []

            my_sid_at_end = self.my_sid
            self.playing = False
            self.pending_move = False
            self.block_until_move = False
            self.moved_this_turn = False
            self.my_symbol = None
            self.my_sid = None
            self.turn_sid = None
            self.first_auto_sym = None

            mine = None
            if my_sid_at_end is not None:
                mine = next((e for e in entries if e['sid'] == my_sid_at_end), None)
            if not mine and entries:
                mine = entries[0]

            amt = mine['amt'] if mine else 0
            if amt > 0:
                self.wld[0] += 1
                self.log(f'✓✓ THẮNG +{amt:,} xu')
            elif amt < 0:
                self.wld[1] += 1
                self.log(f'✗ THUA {amt:,} xu')
            else:
                self.wld[2] += 1
                self.log('= Hòa / không rõ kết quả')
            self.log(f'   Tỉ số: W={self.wld[0]} L={self.wld[1]} D={self.wld[2]}')
            _save_state(self.wld)

            self.at_table = True
            if MAX_GAMES and (self.wld[0] + self.wld[1] + self.wld[2]) >= MAX_GAMES:
                _clear_state()
                self.log(f'🏁 Đủ {MAX_GAMES} ván (W={self.wld[0]} L={self.wld[1]} '
                         f'D={self.wld[2]}) — dừng bot.')
                self.request_stop()
            else:
                asyncio.create_task(self._new_table_after_delay())
            return

        if cmd == CMD['BALANCE_CHANGED']:
            if len(data) >= 10:
                flag = data[2]
                val = int.from_bytes(data[3:11], 'big', signed=True)
                if flag in (-1, 0, 255):
                    self.balance = val
                    self.log(f'← Balance: {self.balance:,} xu')
            return

        self.log(f'← Frame cmd={cmd} len={len(data)} (chưa xử lý)')

    async def _fallback_first_side(self, game_no, sym):
        """Nếu TABLE_DATA không tới, coi nước đầu server đặt là của ta
        (bot là chủ bàn nên luôn đi trước trong luồng tạo bàn hiện tại)."""
        await asyncio.sleep(2.0)
        if (self.playing and self.game_no == game_no and
                self.my_symbol is None and self.my_sid is None):
            self.my_symbol = sym
            self.my_sid = 0 if sym == CIRCLE else 1
            self.log(f'⚠ Chưa có TABLE_DATA — tạm nhận nước đầu '
                     f'{SYM_NAME[sym]} là của ta (slot={self.my_sid})')
            if (self.turn_sid == self.my_sid and not self.pending_move
                    and not self.block_until_move and not self.moved_this_turn):
                await self.respond_to_turn()

    async def _new_table_after_delay(self):
        await asyncio.sleep(5)
        if not (self.at_table and self.running):
            return
        # Cứ NEW_TABLE_EVERY ván: rời sảnh rồi vào lại để đổi không gian match,
        # tránh gặp lại đối thủ cũ / bàn cũ liên tục.
        if NEW_TABLE_EVERY > 0 and self.game_no > 0 and self.game_no % NEW_TABLE_EVERY == 0:
            self.log(f'🔁 Đủ {NEW_TABLE_EVERY} ván — rời sảnh vào lại rồi tạo bàn mới ...')
            self.at_table = False
            self.playing = False
            await self.send(self.frame_enter_place(),
                            f'ENTER_PLACE {self.place_path} (làm mới sau {NEW_TABLE_EVERY} ván)')
            await asyncio.sleep(8)  # chờ room vào xong trước khi tạo bàn (tránh NotInRoom)
            if self.running:
                self.log('🔄 Tạo bàn mới sau khi vào lại sảnh ...')
                await self.create_table()
            return
        self.log('🔄 Tự động tạo bàn mới ...')
        self.at_table = False
        self.playing = False
        await self.create_table()

    # ------------------------------------------------------------------ #
    # Vòng lặp chính
    # ------------------------------------------------------------------ #
    async def run(self):
        attempt = 0
        while self.running:
            # Đăng nhập tươi trước mỗi lần kết nối (cookie hết hạn khá nhanh)
            if not self._relogin():
                self.log('✗ Login thất bại — thoát')
                return

            if not await self.connect():
                attempt += 1
                if attempt > 10:
                    self.log('✗ Quá nhiều lần lỗi kết nối — thoát')
                    return
                self.log(f'🔄 Thử kết nối lại (lần {attempt}) ...')
                await asyncio.sleep(5)
                continue
            if attempt:
                self.log(f'✅ Kết nối lại OK — tự tạo bàn mới')
            attempt = 0

            await asyncio.sleep(8)  # Chờ room vào xong trước khi tạo bàn (tránh NotInRoom)
            if not self.playing:
                await self.create_table()

            try:
                async for message in self.ws:
                    if not self.running:
                        break
                    if isinstance(message, bytes):
                        self.log(f'← Nhận frame {len(message)} bytes: {message[:20].hex()}')
                        await self.handle_frame(message)
                    elif isinstance(message, str):
                        self.log(f'← Text: {message[:120]}')
            except websockets.exceptions.ConnectionClosed:
                self.log('⚠️ WS đóng kết nối')
            except Exception as e:
                self.log(f'✗ Lỗi vòng lặp WS: {e}')
            finally:
                self.stop_engine()

            if not self.running:
                break
            attempt += 1
            if attempt > 10:
                self.log('✗ Quá nhiều lần rớt kết nối — thoát')
                break
            self.log(f'🔄 Kết nối lại sau 5s (lần {attempt}) ...')
            await asyncio.sleep(5)

        self.stop_engine()
        self.log('Bot đã dừng.')

    def request_stop(self):
        self.running = False


def main():
    bot = CaroBot(USERNAME, PASSWORD)

    def handle_signal(sig, frame):
        bot.request_stop()

    signal.signal(signal.SIGINT, handle_signal)
    signal.signal(signal.SIGTERM, handle_signal)

    try:
        asyncio.run(bot.run())
    except KeyboardInterrupt:
        print('\n⏹ Dừng bởi người dùng.')


if __name__ == '__main__':
    main()

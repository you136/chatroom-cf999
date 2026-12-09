// 实时聊天室 Cloudflare 版：Worker + Durable Objects（SQLite 存储）
// 与 Belmo 版（Node + ws + 内存）协议完全一致，前端 public/ 原样复用。
// 附件（图片/文件/语音/表情）分块存进 Durable Object 的 SQLite，不用 R2，全程免绑卡。

const MAX_HISTORY = 50;      // 每间房保留最近 50 条，新人进来能看到
const MAX_TEXT = 500;        // 单条消息最长 500 字
const MAX_ENC_TEXT = 4096;   // 加密消息密文（base64）上限
const MAX_NAME = 20;         // 昵称最长 20 字
const MAX_ROOM = 20;         // 房间名最长 20 字
const MAX_PASSWORD = 30;     // 房间密码最长 30 字
const MIN_INTERVAL = 500;    // 同一用户两条消息至少间隔 0.5 秒，防刷屏
const MAX_IMG = 500 * 1024;  // 图片 base64 字符串上限约 500KB（前端会先压缩）
const MAX_FILE = 4 * 1024 * 1024; // 文件/视频 base64 字符串上限约 4MB（约 3MB 文件）
const MAX_STICKER = 600 * 1024;   // 自定义表情包 base64 上限约 600KB（含 GIF）
const MAX_ROOM_BYTES = 30 * 1024 * 1024; // 每间房历史附件总占用上限约 30MB，超了删最旧的
const MAX_TOTAL_BYTES = 200 * 1024 * 1024; // 所有房间附件总占用上限约 200MB
const MAX_FILENAME = 80;     // 文件名最长 80 字
const MAX_AVATAR = 40 * 1024; // 自定义头像图片 base64 上限约 40KB（前端压到 96px）
const MAX_VOICE = 3 * 1024 * 1024; // 语音 base64 上限约 3MB
const MAX_DESC = 100;        // 房间简介最长 100 字
const EDIT_WINDOW = 5 * 60 * 1000; // 自己消息 5 分钟内可编辑
const LAZY_DATA = 50 * 1024; // 历史里超过 50KB 的附件进房时不带数据，点开再取（进房更快）
const MAX_ANNOUNCE = 200;    // 公告最长 200 字
const MAX_ANNOUNCEMENTS = 20; // 每间房保留最近 20 条公告
const MAX_ROOMS = 100;       // 房间数上限
const CHUNK_BYTES = 900 * 1000; // 附件分块大小（DO SQLite 单行上限 2MB，留足余量）

const enc = new TextEncoder();
const dec = new TextDecoder();

function now() {
  return new Date().toLocaleTimeString('zh-CN', { hour12: false, timeZone: 'Asia/Shanghai' });
}

function todayStr() {
  return new Date().toLocaleDateString('zh-CN', { timeZone: 'Asia/Shanghai' });
}

function summaryOf(entry) {
  if (entry.type === 'msg') return String(entry.text || '').slice(0, 80);
  if (entry.type === 'img') return '[图片]';
  if (entry.type === 'sticker') return '[表情]';
  if (entry.type === 'file') return '[文件] ' + (entry.fileName || '');
  return '';
}

function defaultSettings() {
  // 默认：可看历史，可发文本/图片/链接/文件，所有人可邀请；房主可逐项关掉
  return { showHistory: true, allowText: true, allowImage: true, allowLink: true, allowFile: true, inviteMode: 'all', desc: '', slowMode: 0, keepDays: 7 };
}

function cleanMentions(msg) {
  if (!Array.isArray(msg.mentions)) return null;
  const list = msg.mentions.map((n) => String(n || '').slice(0, MAX_NAME)).filter(Boolean).slice(0, 5);
  return list.length ? list : null;
}

function cleanReplyTo(msg) {
  if (!msg.replyTo || typeof msg.replyTo !== 'object') return null;
  const r = {
    id: Number(msg.replyTo.id) || 0,
    name: String(msg.replyTo.name || '').slice(0, MAX_NAME),
    text: String(msg.replyTo.text || '').slice(0, 100),
  };
  return (r.name || r.text) ? r : null;
}

function cleanAvatar(v) {
  const s = String(v || '');
  if (s.startsWith('data:image/') && s.length <= MAX_AVATAR) return s;
  if (s && s.length <= 8) return s; // emoji 头像
  return '';
}

function decodeEntities(s) {
  return s.replace(/&amp;/g, '&').replace(/&lt;/g, '<').replace(/&gt;/g, '>').replace(/&quot;/g, '"').replace(/&#0?39;/g, "'");
}

function hexOf(buf) {
  return [...new Uint8Array(buf)].map((b) => b.toString(16).padStart(2, '0')).join('');
}

async function sha256Hex(text) {
  return hexOf(await crypto.subtle.digest('SHA-256', enc.encode(text)));
}

function randomHex(bytes) {
  return hexOf(crypto.getRandomValues(new Uint8Array(bytes)).buffer);
}

function b64ToBytes(b64) {
  const bin = atob(b64);
  const out = new Uint8Array(bin.length);
  for (let i = 0; i < bin.length; i++) out[i] = bin.charCodeAt(i);
  return out;
}

// ================= Worker 入口 =================
export default {
  async fetch(request, env) {
    const url = new URL(request.url);
    if (request.headers.get('Upgrade') === 'websocket' || url.pathname.startsWith('/media/')) {
      const id = env.CHAT.idFromName('global');
      return env.CHAT.get(id).fetch(request);
    }
    if (url.pathname === '/health') {
      return new Response('ok', { headers: { 'Content-Type': 'text/plain' } });
    }
    // 其余路径交给静态资源（public/）：/、/index.html、/manifest.json、/icon-*.png、/bg.jpg、/lame.min.js
    return env.ASSETS.fetch(request);
  },
};

// ================= Durable Object：聊天室主体 =================
export class ChatRoom {
  constructor(ctx, env) {
    this.ctx = ctx;
    this.env = env;
    this.sitePassword = env.SITE_PASSWORD || '';
    this.rooms = new Map(); // 房间名 -> 房间状态（不含连接，连接靠 getWebSockets + attachment）
    this.msgSeq = 0;
    this.previewCache = new Map();
    this.hmacKey = null;
    this.sql = ctx.storage.sql;
    this.sql.exec('CREATE TABLE IF NOT EXISTS chunks (msg_id INTEGER NOT NULL, idx INTEGER NOT NULL, data BLOB NOT NULL, PRIMARY KEY (msg_id, idx))');
    this.ctx.blockConcurrencyWhile(async () => {
      await this.load();
      const alarm = await this.ctx.storage.getAlarm();
      if (!alarm) await this.ctx.storage.setAlarm(Date.now() + 3600000);
    });
  }

  // ---------- 持久化 ----------
  async load() {
    const meta = await this.ctx.storage.get('meta');
    if (!meta) return;
    this.msgSeq = meta.msgSeq || 0;
    const keys = (meta.rooms || []).map((n) => 'room:' + n);
    if (keys.length) {
      const stored = await this.ctx.storage.get(keys);
      for (const name of meta.rooms || []) {
        const room = stored.get('room:' + name);
        if (room) this.rooms.set(name, room);
      }
    }
  }

  async persistMeta() {
    await this.ctx.storage.put('meta', { msgSeq: this.msgSeq, rooms: [...this.rooms.keys()] });
  }

  async persistRoom(name) {
    const room = this.rooms.get(name);
    if (room) await this.ctx.storage.put('room:' + name, room);
  }

  async persistAll(name) {
    if (name) await this.persistRoom(name);
    await this.persistMeta();
  }

  // ---------- 附件分块存取（SQLite） ----------
  storeData(msgId, dataUrl) {
    const bytes = enc.encode(dataUrl);
    this.sql.exec('DELETE FROM chunks WHERE msg_id = ?', msgId);
    for (let i = 0, idx = 0; i < bytes.length; i += CHUNK_BYTES, idx++) {
      this.sql.exec('INSERT INTO chunks (msg_id, idx, data) VALUES (?, ?, ?)', msgId, idx, bytes.subarray(i, i + CHUNK_BYTES));
    }
  }

  readData(msgId) {
    const rows = this.sql.exec('SELECT data FROM chunks WHERE msg_id = ? ORDER BY idx', msgId).toArray();
    if (!rows.length) return null;
    let total = 0;
    const parts = rows.map((r) => {
      const u8 = r.data instanceof ArrayBuffer ? new Uint8Array(r.data) : new Uint8Array(r.data);
      total += u8.length;
      return u8;
    });
    const all = new Uint8Array(total);
    let off = 0;
    for (const p of parts) { all.set(p, off); off += p.length; }
    return dec.decode(all);
  }

  deleteData(msgId) {
    try { this.sql.exec('DELETE FROM chunks WHERE msg_id = ?', msgId); } catch {}
  }

  // ---------- 令牌（与 Belmo 版完全相同的算法） ----------
  async getHmacKey() {
    if (!this.hmacKey) {
      this.hmacKey = await crypto.subtle.importKey('raw', enc.encode(this.sitePassword || 'no-site-password'), { name: 'HMAC', hash: 'SHA-256' }, false, ['sign']);
    }
    return this.hmacKey;
  }

  async hmac16(text) {
    const key = await this.getHmacKey();
    return hexOf(await crypto.subtle.sign('HMAC', key, enc.encode(text))).slice(0, 16);
  }

  inviteToken(room) { return this.hmac16(room); }
  mediaTokenFor(id) { return this.hmac16('media:' + id); }

  // ---------- 连接与成员 ----------
  att(ws) { return ws.deserializeAttachment() || {}; }
  setAtt(ws, patch) { ws.serializeAttachment({ ...this.att(ws), ...patch }); }

  membersOf(roomName) {
    return this.ctx.getWebSockets().filter((s) => this.att(s).room === roomName);
  }

  canInviteOf(room, a) {
    if (a.isOwner || a.isAdmin) return true;
    if (room.settings.inviteMode === 'admins') return false;
    return !room.inviteBanned.includes(a.name);
  }

  memberList(roomName, room) {
    return this.membersOf(roomName).map((s) => {
      const a = this.att(s);
      return { id: a.uid, name: a.name, avatar: a.avatar || '', owner: !!a.isOwner, admin: !!a.isAdmin, canInvite: this.canInviteOf(room, a) };
    });
  }

  send(ws, obj) {
    try { ws.send(JSON.stringify(obj)); } catch {}
  }

  roomBroadcast(roomName, obj) {
    const data = JSON.stringify(obj);
    for (const s of this.membersOf(roomName)) { try { s.send(data); } catch {} }
  }

  sendMembers(roomName, room) {
    this.roomBroadcast(roomName, { type: 'members', list: this.memberList(roomName, room), count: this.membersOf(roomName).length });
  }

  sendBanned(roomName, room) {
    const data = JSON.stringify({ type: 'banned', list: [...room.banned] });
    for (const s of this.membersOf(roomName)) {
      const a = this.att(s);
      if (a.isOwner || a.isAdmin) { try { s.send(data); } catch {} }
    }
  }

  sendRole(room, ws) {
    const a = this.att(ws);
    this.send(ws, { type: 'role', isAdmin: !!a.isAdmin, canInvite: this.canInviteOf(room, a) });
  }

  // 历史条目 -> 发给前端的格式（内部字段 dataLen 不外泄；data 按需从 SQLite 取回）
  wireEntry(entry, withData) {
    const out = { ...entry };
    delete out.dataLen;
    if (entry.dataLen) {
      out.data = withData ? (this.readData(entry.id) || '') : '';
      if (!withData) out.lazy = true;
    }
    return out;
  }

  // ---------- 历史与预算（与 Belmo 版相同的裁剪规则） ----------
  async pushHistory(roomName, room, entry, dataUrl) {
    room.lastActive = Date.now();
    entry.id = ++this.msgSeq;
    if (dataUrl) {
      entry.dataLen = dataUrl.length;
      entry.mediaToken = await this.mediaTokenFor(entry.id);
      this.storeData(entry.id, dataUrl);
    }
    entry.date = todayStr();
    entry.ts = Date.now();
    room.history.push(entry);
    while (room.history.length > MAX_HISTORY) {
      const removed = room.history.shift();
      if (removed.dataLen) this.deleteData(removed.id);
    }
    let bytes = room.history.reduce((s, e) => s + (e.dataLen || 0), 0);
    while (bytes > MAX_ROOM_BYTES && room.history.length > 1) {
      const removed = room.history.shift();
      if (removed.dataLen) this.deleteData(removed.id);
      bytes -= removed.dataLen || 0;
    }
    // 全局附件上限：超了从最旧的消息开始删（跨房间）
    let total = 0;
    for (const r of this.rooms.values()) for (const e of r.history) total += e.dataLen || 0;
    const trimmedRooms = new Set();
    while (total > MAX_TOTAL_BYTES) {
      let oldestRoom = null, oldestName = null, oldestTs = Infinity;
      for (const [n, r] of this.rooms) {
        if (r.history.length > 1 && (r.history[0].ts || 0) < oldestTs) { oldestTs = r.history[0].ts || 0; oldestRoom = r; oldestName = n; }
      }
      if (!oldestRoom) break;
      const removed = oldestRoom.history.shift();
      trimmedRooms.add(oldestName);
      if (removed.dataLen) { this.deleteData(removed.id); total -= removed.dataLen; }
    }
    for (const n of trimmedRooms) if (n !== roomName) await this.persistRoom(n);
    await this.persistAll(roomName);
    return entry;
  }

  // ---------- 链接预览 ----------
  isPrivateHost(host) {
    if (this.env.PREVIEW_ALLOW_PRIVATE === '1') return false;
    return /^(localhost|127\.|10\.|192\.168\.|172\.(1[6-9]|2\d|3[01])\.|\[::1\])/.test(host) || host.endsWith('.local');
  }

  async fetchPreview(url) {
    if (this.previewCache.has(url)) return this.previewCache.get(url);
    let result = null;
    try {
      const u = new URL(url);
      if (!/^https?:$/.test(u.protocol) || this.isPrivateHost(u.hostname)) return null;
      const ctrl = new AbortController();
      const timer = setTimeout(() => ctrl.abort(), 5000);
      const res = await fetch(url, { signal: ctrl.signal, redirect: 'follow', headers: { 'User-Agent': 'Mozilla/5.0 (compatible; ChatPreview/1.0)' } });
      clearTimeout(timer);
      const ct = res.headers.get('content-type') || '';
      if (ct.includes('text/html') && res.body) {
        const reader = res.body.getReader();
        const chunks = [];
        let total = 0;
        while (total < 200 * 1024) {
          const { done, value } = await reader.read();
          if (done) break;
          chunks.push(value);
          total += value.length;
        }
        try { await reader.cancel(); } catch {}
        const all = new Uint8Array(total);
        let off = 0;
        for (const c of chunks) { all.set(c, off); off += c.length; }
        const html = dec.decode(all);
        const get = (prop) => {
          const m = html.match(new RegExp('<meta[^>]+(?:property|name)=["\']' + prop + '["\'][^>]+content=["\']([^"\']*)["\']', 'i'))
            || html.match(new RegExp('<meta[^>]+content=["\']([^"\']*)["\'][^>]+(?:property|name)=["\']' + prop + '["\']', 'i'));
          return m ? decodeEntities(m[1]) : '';
        };
        let title = get('og:title');
        if (!title) {
          const t = html.match(/<title[^>]*>([^<]*)<\/title>/i);
          title = t ? decodeEntities(t[1].trim()) : '';
        }
        let image = get('og:image');
        if (image) { try { image = new URL(image, url).href; } catch { image = ''; } }
        const desc = get('og:description') || get('description');
        if (title || image) {
          result = { url, title: title.slice(0, 120), image, desc: desc.slice(0, 160), domain: u.hostname };
        }
      }
    } catch { result = null; }
    if (this.previewCache.size > 200) this.previewCache.clear();
    this.previewCache.set(url, result);
    return result;
  }

  rateLimited(ws, room) {
    const a = this.att(ws);
    const t = Date.now();
    let interval = MIN_INTERVAL;
    if (room && !a.isOwner && !a.isAdmin && room.settings.slowMode > 0) {
      interval = Math.max(interval, room.settings.slowMode * 1000);
    }
    if (a.lastMsgAt && t - a.lastMsgAt < interval) return true;
    this.setAtt(ws, { lastMsgAt: t });
    return false;
  }

  // 空房过期清理：每小时扫一次（alarm），空房超过保留天数就删除
  async sweepExpiredRooms() {
    const nowMs = Date.now();
    let changed = false;
    for (const [name, r] of this.rooms) {
      if (this.membersOf(name).length === 0 && nowMs - (r.lastActive || 0) > (r.settings.keepDays || 7) * 86400000) {
        for (const e of r.history) if (e.dataLen) this.deleteData(e.id);
        this.rooms.delete(name);
        await this.ctx.storage.delete('room:' + name);
        changed = true;
      }
    }
    if (changed) await this.persistMeta();
  }

  async alarm() {
    await this.sweepExpiredRooms();
    await this.ctx.storage.setAlarm(Date.now() + 3600000);
  }

  // ---------- HTTP：/media 媒体播放 ----------
  async fetch(request) {
    const url = new URL(request.url);
    if (request.headers.get('Upgrade') === 'websocket') {
      const pair = new WebSocketPair();
      const [client, server] = Object.values(pair);
      this.ctx.acceptWebSocket(server);
      server.serializeAttachment({
        uid: crypto.randomUUID(),
        authed: !this.sitePassword,
        authVia: 'none', // 'site'=站点密码登录（站长） 'invite'=邀请链接 'none'=未设站点密码
        inviteRoom: null,
        name: '', avatar: '', room: null, isOwner: false, isAdmin: false, lastMsgAt: 0, kicked: false,
      });
      this.send(server, { type: 'hello', needAuth: !!this.sitePassword });
      return new Response(null, { status: 101, webSocket: client });
    }
    if (url.pathname.startsWith('/media/')) return this.serveMedia(url, request);
    return new Response('404', { status: 404, headers: { 'Content-Type': 'text/plain; charset=utf-8' } });
  }

  async serveMedia(url, request) {
    const id = decodeURIComponent(url.pathname.slice(7));
    const token = url.searchParams.get('t') || '';
    let entry = null;
    for (const room of this.rooms.values()) {
      entry = room.history.find((h) => String(h.id) === id) || null;
      if (entry) break;
    }
    if (entry && token !== (await this.mediaTokenFor(entry.id))) entry = null;
    const dataUrl = entry && entry.dataLen ? this.readData(entry.id) : null;
    const m = dataUrl ? /^data:([^;,]+);base64,(.*)$/s.exec(dataUrl) : null;
    if (!m) {
      return new Response('not found', { status: 404, headers: { 'Content-Type': 'text/plain; charset=utf-8' } });
    }
    let buf;
    try { buf = b64ToBytes(m[2]); } catch { return new Response('not found', { status: 404 }); }
    const range = request.headers.get('range');
    const rm = range ? /bytes=(\d*)-(\d*)/.exec(range) : null;
    if (rm) {
      let start = rm[1] ? parseInt(rm[1], 10) : 0;
      let end = rm[2] ? parseInt(rm[2], 10) : buf.length - 1;
      if (start > end || start >= buf.length) {
        return new Response(null, { status: 416, headers: { 'Content-Range': 'bytes */' + buf.length } });
      }
      end = Math.min(end, buf.length - 1);
      return new Response(buf.subarray(start, end + 1), {
        status: 206,
        headers: { 'Content-Type': m[1], 'Content-Range': 'bytes ' + start + '-' + end + '/' + buf.length, 'Accept-Ranges': 'bytes', 'Content-Length': String(end - start + 1) },
      });
    }
    const headers = { 'Content-Type': m[1], 'Content-Length': String(buf.length), 'Accept-Ranges': 'bytes', 'Cache-Control': 'private, max-age=3600' };
    if (url.search.includes('dl=1')) {
      const ext = m[1] === 'audio/wav' ? 'wav' : m[1] === 'audio/mp4' ? 'm4a' : m[1].startsWith('video/') ? 'mp4' : m[1].startsWith('audio/') ? 'mp3' : 'bin';
      const base = entry.type === 'voice' ? '语音' : 'media';
      const asciiBase = entry.type === 'voice' ? 'voice' : 'media';
      headers['Content-Disposition'] = 'attachment; filename="' + asciiBase + '.' + ext + '"; filename*=UTF-8\'\'' + encodeURIComponent(base + '.' + ext);
    }
    return new Response(buf, { status: 200, headers });
  }

  // ---------- WebSocket 消息处理 ----------
  async webSocketMessage(ws, raw) {
    let msg;
    try { msg = JSON.parse(typeof raw === 'string' ? raw : dec.decode(raw)); } catch { return; }
    const a = this.att(ws);

    if (msg.type === 'auth') {
      if (this.sitePassword && String(msg.password || '') === this.sitePassword) {
        this.setAtt(ws, { authed: true, authVia: 'site', inviteRoom: null }); // 站点密码登录 = 完整权限，可自由切换房间
        this.send(ws, { type: 'auth-ok' });
      } else {
        this.send(ws, { type: 'auth-error', message: '站点密码不对' });
      }
      return;
    }

    if (msg.type === 'auth-invite') {
      const roomName = String(msg.room || '').trim().slice(0, MAX_ROOM);
      if (roomName && String(msg.token || '') === (await this.inviteToken(roomName))) {
        this.setAtt(ws, { authed: true, authVia: 'invite', inviteRoom: roomName }); // 邀请登录只能进这个房间
        this.send(ws, { type: 'auth-ok' });
      } else {
        this.send(ws, { type: 'auth-error', message: '邀请链接无效' });
      }
      return;
    }

    if (msg.type === 'join') {
      if (a.room && a.room === String(msg.room || '').trim().slice(0, MAX_ROOM)) return; // 已在该房间，不重复处理（切到别的房间放行）
      if (!a.authed) {
        this.send(ws, { type: 'error', message: '请先输入站点密码' });
        return;
      }
      const roomName = String(msg.room || '').trim().slice(0, MAX_ROOM);
      const password = String(msg.password || '').trim().slice(0, MAX_PASSWORD);
      const name = String(msg.name || '').trim().slice(0, MAX_NAME) || '访客';
      if (!roomName) {
        this.send(ws, { type: 'error', message: '房间名不能为空' });
        return;
      }
      let room = this.rooms.get(roomName);
      let isOwner = false;
      if (!room) {
        // 房间数上限：满了先淘汰最久没人用的空房间
        if (this.rooms.size >= MAX_ROOMS) {
          let oldestName = null, oldestTs = Infinity;
          for (const [n, r] of this.rooms) {
            if (this.membersOf(n).length === 0 && (r.lastActive || 0) < oldestTs) { oldestTs = r.lastActive || 0; oldestName = n; }
          }
          if (oldestName) {
            const old = this.rooms.get(oldestName);
            for (const e of old.history) if (e.dataLen) this.deleteData(e.id);
            this.rooms.delete(oldestName);
            await this.ctx.storage.delete('room:' + oldestName);
          }
        }
        // 新房间：第一个进来的人是房主，可设密码加锁（留空 = 不加锁）
        room = {
          passwordHash: password ? await sha256Hex(password) : null,
          passwordPlain: password || null, // 仅发给房主本人查看（存在 DO 存储里）
          encrypted: !!msg.encrypted && !!password, // 端到端加密房（仅新建时可设，必须有密码，密钥由密码派生）
          encSalt: (msg.encrypted && password) ? randomHex(16) : null,
          ownerToken: randomHex(16),
          history: [],
          settings: defaultSettings(),
          admins: [],       // 管理员昵称（同昵称重进仍是管理员）
          inviteBanned: [], // 被禁邀请的昵称
          banned: [],       // 拉黑名单（昵称），被拉黑者进不来
          pinned: null,     // 置顶消息 {id, name, text, time}
          announcements: [],
          lastActive: Date.now(),
        };
        this.rooms.set(roomName, room);
        isOwner = true;
      } else {
        if (room.passwordHash && (await sha256Hex(password)) !== room.passwordHash) {
          this.send(ws, { type: 'error', message: password ? '房间密码不对，请重新输入' : '该房间已加锁，请输入房间密码' });
          return;
        }
        // 房主凭令牌认回身份（浏览器本地保存）
        isOwner = !!msg.ownerToken && msg.ownerToken === room.ownerToken;
        if (!isOwner && a.authVia !== 'site' && room.banned.includes(name)) {
          this.send(ws, { type: 'error', message: '你已被该房间拉黑' });
          return;
        }
      }
      // 切换房间：校验通过后先离开旧房间（进不去新房不影响旧房）
      if (a.room && a.room !== roomName) {
        const oldRoom = this.rooms.get(a.room);
        if (oldRoom) {
          const oldName = a.room;
          this.setAtt(ws, { room: null });
          oldRoom.lastActive = Date.now();
          await this.persistRoom(oldName);
          this.roomBroadcast(oldName, { type: 'system', text: `${a.name} 离开了聊天室`, count: this.membersOf(oldName).length });
        }
      }
      const isOwnerEff = isOwner || a.authVia === 'site'; // 站长在任何房间都有管理权（但不发房主令牌，令牌只给真正的房主）
      const isAdmin = isOwnerEff || room.admins.includes(name);
      this.setAtt(ws, { name, avatar: cleanAvatar(msg.avatar), room: roomName, isOwner: isOwnerEff, isAdmin });
      const me = this.att(ws);
      this.send(ws, {
        type: 'welcome',
        room: roomName,
        count: this.membersOf(roomName).length,
        history: room.settings.showHistory ? room.history.map((e) => this.wireEntry(e, !(e.dataLen && e.dataLen > LAZY_DATA))) : [],
        settings: room.settings,
        isOwner: me.isOwner,
        isAdmin: me.isAdmin,
        canInvite: this.canInviteOf(room, me),
        announcements: room.announcements,
        pinned: room.pinned,
        banned: (me.isOwner || me.isAdmin) ? [...room.banned] : undefined,
        ownerToken: isOwner ? room.ownerToken : undefined,
        roomPassword: me.isOwner ? (room.passwordPlain || '') : undefined,
        encrypted: !!room.encrypted,
        encSalt: room.encSalt || undefined,
        inviteToken: await this.inviteToken(roomName),
        selfId: me.uid,
        members: this.memberList(roomName, room),
      });
      await this.persistAll(roomName);
      this.roomBroadcast(roomName, { type: 'system', text: name + ' 进入了聊天室', count: this.membersOf(roomName).length });
      this.sendMembers(roomName, room);
      return;
    }

    if (msg.type === 'rooms') {
      if (!a.authed) return;
      await this.sweepExpiredRooms();
      // 房间列表可见范围：站长看全部；房主凭 ownerToken 看自己建的；客人服务端不给列表，靠前端本地记录合并自己进过的房间
      const siteOwner = a.authVia === 'site';
      const myTokens = new Set(Array.isArray(msg.ownerTokens) ? msg.ownerTokens.slice(0, 100).map(String) : []);
      const list = [...this.rooms.entries()]
        .filter(([, r]) => siteOwner || myTokens.has(r.ownerToken))
        .sort(([na, ra], [nb, rb]) => (this.membersOf(nb).length - this.membersOf(na).length) || ((rb.lastActive || 0) - (ra.lastActive || 0)))
        .map(([n, r]) => ({ name: n, count: this.membersOf(n).length, locked: !!r.passwordHash, encrypted: !!r.encrypted }));
      // 客人本地记录的进过房间：只回还存在的（已删除/过期的前端会清掉不再显示）
      const alive = (Array.isArray(msg.recent) ? msg.recent.slice(0, 20).map(String) : []).filter(n => this.rooms.has(n));
      this.send(ws, { type: 'roomList', rooms: list, siteOwner, alive });
      return;
    }

    if (msg.type === 'resetRoomPassword') {
      // 站长重置任意房间密码（忘了房间密码时用；仅站点密码登录可操作，不需要先进入该房间）
      if (a.authVia !== 'site') return;
      const rn = String(msg.room || '').trim().slice(0, MAX_ROOM);
      const target = this.rooms.get(rn);
      if (!target) { this.send(ws, { type: 'error', message: '房间不存在' }); return; }
      const pw = String(msg.password || '').trim().slice(0, MAX_PASSWORD);
      target.passwordHash = pw ? await sha256Hex(pw) : null;
      target.passwordPlain = pw || null;
      await this.persistRoom(rn);
      this.send(ws, { type: 'roomPasswordReset', room: rn, password: pw });
      this.roomBroadcast(rn, { type: 'system', text: pw ? '站长重置了房间密码' : '站长取消了房间密码（房间已解锁）', count: this.membersOf(rn).length });
      return;
    }

    if (!a.room) return;
    const roomName = a.room;
    const room = this.rooms.get(roomName);
    if (!room) return;

    if (msg.type === 'msg') {
      const isEnc = !!room.encrypted && msg.enc === true && typeof msg.iv === 'string';
      const text = String(msg.text || '').trim().slice(0, isEnc ? MAX_ENC_TEXT : MAX_TEXT);
      if (!text) return;
      if (!a.isOwner) {
        if (!room.settings.allowText) {
          this.send(ws, { type: 'notice', message: '房主已禁止发送文本' });
          return;
        }
        // 加密消息服务端看不到明文，链接禁令无法执行
        if (!isEnc && !room.settings.allowLink && /https?:\/\//i.test(text)) {
          this.send(ws, { type: 'notice', message: '房主已禁止发送链接' });
          return;
        }
      }
      if (this.rateLimited(ws, room)) return;
      const entry = await this.pushHistory(roomName, room, { type: 'msg', name: a.name || '访客', avatar: a.avatar || '', text, ...(isEnc ? { enc: true, iv: String(msg.iv).slice(0, 64) } : {}), time: now(), replyTo: cleanReplyTo(msg), mentions: cleanMentions(msg) }, null);
      this.roomBroadcast(roomName, this.wireEntry(entry, false));
      // 普通网页链接抓预览卡片（视频链接前端已有播放器，跳过；加密消息不抓）
      const urlMatch = isEnc ? null : text.match(/https?:\/\/[^\s<]+/);
      if (urlMatch && !/youtube\.com|youtu\.be|bilibili\.com|\.(mp4|webm)(\?|$)/i.test(urlMatch[0])) {
        const cleanUrl = urlMatch[0].replace(/[.,!?;:，。！？；：、）)\]]+$/, '');
        this.fetchPreview(cleanUrl).then(async (preview) => {
          if (preview) {
            entry.preview = preview;
            await this.persistRoom(roomName);
            this.roomBroadcast(roomName, { type: 'preview', msgId: entry.id, preview });
          }
        }).catch(() => {});
      }
      return;
    }

    if (msg.type === 'img' || msg.type === 'sticker') {
      const data = String(msg.data || '');
      const cap = msg.type === 'img' ? MAX_IMG : MAX_STICKER;
      if (!/^data:image\/(jpeg|png|gif|webp);base64,/.test(data) || data.length > cap) return;
      if (!a.isOwner && !room.settings.allowImage) {
        this.send(ws, { type: 'notice', message: '房主已禁止发送图片' });
        return;
      }
      if (this.rateLimited(ws, room)) return;
      const entry = await this.pushHistory(roomName, room, { type: msg.type, name: a.name || '访客', avatar: a.avatar || '', time: now(), replyTo: cleanReplyTo(msg), mentions: cleanMentions(msg) }, data);
      const wire = this.wireEntry(entry, false);
      wire.data = data; delete wire.lazy; // 刚发的附件直接带数据广播（与 Belmo 版一致）
      this.roomBroadcast(roomName, wire);
      return;
    }

    if (msg.type === 'file') {
      const data = String(msg.data || '');
      const fileName = String(msg.fileName || '文件').slice(0, MAX_FILENAME);
      if (!data.startsWith('data:') || data.length > MAX_FILE) return;
      if (!a.isOwner && !room.settings.allowFile) {
        this.send(ws, { type: 'notice', message: '房主已禁止发送文件' });
        return;
      }
      if (this.rateLimited(ws, room)) return;
      const entry = await this.pushHistory(roomName, room, { type: 'file', name: a.name || '访客', avatar: a.avatar || '', fileName, time: now(), replyTo: cleanReplyTo(msg), mentions: cleanMentions(msg) }, data);
      const wire = this.wireEntry(entry, false);
      wire.data = data; delete wire.lazy;
      this.roomBroadcast(roomName, wire);
      return;
    }

    if (msg.type === 'voice') {
      const data = String(msg.data || '');
      if (!/^data:audio\/[^;,]+(;[^;,]+)*;base64,/i.test(data) || data.length > MAX_VOICE) return;
      if (!a.isOwner && !room.settings.allowFile) {
        this.send(ws, { type: 'notice', message: '房主已禁止发送文件' });
        return;
      }
      if (this.rateLimited(ws, room)) return;
      const duration = Math.min(120, Math.max(1, Math.round(Number(msg.duration) || 1)));
      const entry = await this.pushHistory(roomName, room, { type: 'voice', name: a.name || '访客', avatar: a.avatar || '', duration, time: now(), replyTo: cleanReplyTo(msg), mentions: cleanMentions(msg) }, data);
      const wire = this.wireEntry(entry, false);
      wire.data = data; delete wire.lazy;
      this.roomBroadcast(roomName, wire);
      return;
    }

    if (msg.type === 'edit') {
      const entry = room.history.find((e) => e.id === msg.msgId);
      if (!entry || entry.type !== 'msg' || entry.name !== a.name) return;
      if (Date.now() - (entry.ts || 0) > EDIT_WINDOW) return;
      const isEnc = !!room.encrypted && msg.enc === true && typeof msg.iv === 'string';
      const text = String(msg.text || '').trim().slice(0, isEnc ? MAX_ENC_TEXT : MAX_TEXT);
      if (!text) return;
      entry.text = text;
      if (isEnc) { entry.enc = true; entry.iv = String(msg.iv).slice(0, 64); } else { delete entry.enc; delete entry.iv; }
      entry.edited = true;
      await this.persistRoom(roomName);
      this.roomBroadcast(roomName, { type: 'edited', msgId: entry.id, text, ...(isEnc ? { enc: true, iv: entry.iv } : {}) });
      return;
    }

    if (msg.type === 'poll') {
      const question = String(msg.question || '').trim().slice(0, 100);
      const options = (Array.isArray(msg.options) ? msg.options : []).map((o) => String(o || '').trim().slice(0, 50)).filter(Boolean).slice(0, 6);
      if (!question || options.length < 2) return;
      if (this.rateLimited(ws, room)) return;
      const entry = await this.pushHistory(roomName, room, { type: 'poll', name: a.name || '访客', avatar: a.avatar || '', question, options, votes: {}, time: now() }, null);
      this.roomBroadcast(roomName, this.wireEntry(entry, false));
      return;
    }

    if (msg.type === 'vote') {
      const entry = room.history.find((e) => e.id === msg.msgId);
      if (!entry || entry.type !== 'poll') return;
      const opt = Number(msg.option);
      if (!Number.isInteger(opt) || opt < 0 || opt >= entry.options.length) return;
      entry.votes = entry.votes || {};
      for (const k of Object.keys(entry.votes)) {
        entry.votes[k] = entry.votes[k].filter((n) => n !== a.name);
        if (!entry.votes[k].length) delete entry.votes[k];
      }
      entry.votes[opt] = entry.votes[opt] || [];
      entry.votes[opt].push(a.name);
      await this.persistRoom(roomName);
      this.roomBroadcast(roomName, { type: 'pollUpdate', msgId: entry.id, votes: entry.votes });
      return;
    }

    if (msg.type === 'fetchData') {
      const entry = room.history.find((e) => e.id === msg.msgId);
      if (!entry || !entry.dataLen) return;
      const data = this.readData(entry.id);
      if (data) this.send(ws, { type: 'data', msgId: entry.id, data });
      return;
    }

    if (msg.type === 'typing') {
      this.roomBroadcast(roomName, { type: 'typing', name: a.name || '访客' });
      return;
    }

    if (msg.type === 'react') {
      const emoji = String(msg.emoji || '').slice(0, 8);
      if (!emoji) return;
      const entry = room.history.find((e) => e.id === msg.msgId);
      if (!entry) return;
      entry.reactions = entry.reactions || {};
      const list = entry.reactions[emoji] || [];
      const idx = list.indexOf(a.name);
      if (idx >= 0) list.splice(idx, 1);
      else list.push(a.name);
      if (list.length) entry.reactions[emoji] = list;
      else delete entry.reactions[emoji];
      await this.persistRoom(roomName);
      this.roomBroadcast(roomName, { type: 'reaction', msgId: entry.id, reactions: entry.reactions });
      return;
    }

    // 以下为管理操作：房主和管理员可做（管理员不能动房主和其他管理员）
    if (!a.isOwner && !a.isAdmin) return;

    const findTarget = (targetId) => {
      for (const s of this.membersOf(roomName)) {
        const ta = this.att(s);
        if (ta.uid === targetId && s !== ws) return { sock: s, att: ta };
      }
      return null;
    };

    if (msg.type === 'kick') {
      const t = findTarget(msg.targetId);
      if (!t) return;
      if (!a.isOwner && (t.att.isOwner || t.att.isAdmin)) return;
      this.setAtt(t.sock, { kicked: true, room: null });
      this.send(t.sock, { type: 'kicked' });
      try { t.sock.close(); } catch {}
      this.roomBroadcast(roomName, { type: 'system', text: (t.att.name || '访客') + ' 被移出房间', count: this.membersOf(roomName).length });
      this.sendMembers(roomName, room);
      return;
    }

    if (msg.type === 'delete') {
      const victim = room.history.find((e) => e.id === msg.msgId);
      if (victim && victim.dataLen) this.deleteData(victim.id);
      room.history = room.history.filter((e) => e.id !== msg.msgId);
      await this.persistRoom(roomName);
      this.roomBroadcast(roomName, { type: 'deleted', msgId: msg.msgId });
      return;
    }

    if (msg.type === 'ban') {
      const t = findTarget(msg.targetId);
      if (!t) return;
      if (!a.isOwner && (t.att.isOwner || t.att.isAdmin)) return;
      if (t.att.isOwner) return;
      if (!room.banned.includes(t.att.name)) room.banned.push(t.att.name);
      this.setAtt(t.sock, { kicked: true, room: null });
      this.send(t.sock, { type: 'kicked' });
      try { t.sock.close(); } catch {}
      await this.persistRoom(roomName);
      this.roomBroadcast(roomName, { type: 'system', text: (t.att.name || '访客') + ' 被拉黑移出房间', count: this.membersOf(roomName).length });
      this.sendMembers(roomName, room);
      this.sendBanned(roomName, room);
      return;
    }

    if (msg.type === 'unban') {
      room.banned = room.banned.filter((n) => n !== String(msg.name || ''));
      await this.persistRoom(roomName);
      this.sendBanned(roomName, room);
      return;
    }

    if (msg.type === 'pin') {
      const entry = room.history.find((e) => e.id === msg.msgId);
      if (!entry) return;
      room.pinned = { id: entry.id, name: entry.name, text: summaryOf(entry), time: entry.time };
      await this.persistRoom(roomName);
      this.roomBroadcast(roomName, { type: 'pinned', pinned: room.pinned });
      return;
    }

    if (msg.type === 'unpin') {
      room.pinned = null;
      await this.persistRoom(roomName);
      this.roomBroadcast(roomName, { type: 'pinned', pinned: null });
      return;
    }

    if (msg.type === 'announce') {
      const text = String(msg.text || '').trim().slice(0, MAX_ANNOUNCE);
      if (!text) return;
      const entry = { id: ++this.msgSeq, text, by: a.name || '访客', time: now() };
      room.announcements.push(entry);
      if (room.announcements.length > MAX_ANNOUNCEMENTS) room.announcements.shift();
      await this.persistAll(roomName);
      this.roomBroadcast(roomName, { type: 'announcement', announcement: entry });
      return;
    }

    if (msg.type === 'setInviteBan') {
      const t = findTarget(msg.targetId);
      if (!t) return;
      if (!a.isOwner && (t.att.isOwner || t.att.isAdmin)) return;
      if (t.att.isOwner) return;
      if (msg.banned) { if (!room.inviteBanned.includes(t.att.name)) room.inviteBanned.push(t.att.name); }
      else room.inviteBanned = room.inviteBanned.filter((n) => n !== t.att.name);
      await this.persistRoom(roomName);
      this.sendRole(room, t.sock);
      this.sendMembers(roomName, room);
      return;
    }

    // 以下为房主专属操作
    if (!a.isOwner) return;

    if (msg.type === 'setAdmin') {
      const t = findTarget(msg.targetId);
      if (!t || t.att.isOwner) return;
      if (msg.admin) { if (!room.admins.includes(t.att.name)) room.admins.push(t.att.name); this.setAtt(t.sock, { isAdmin: true }); }
      else { room.admins = room.admins.filter((n) => n !== t.att.name); this.setAtt(t.sock, { isAdmin: false }); }
      await this.persistRoom(roomName);
      this.sendRole(room, t.sock);
      this.sendMembers(roomName, room);
      this.roomBroadcast(roomName, { type: 'system', text: (t.att.name || '访客') + (msg.admin ? ' 被设为管理员' : ' 被取消管理员'), count: this.membersOf(roomName).length });
      return;
    }

    if (msg.type === 'deleteRoom') {
      const deletedName = roomName;
      // 其他成员：通知后断开；删除者本人保持连接，由前端自动跳到下一个房间
      for (const s of this.membersOf(deletedName)) {
        if (s === ws) continue;
        this.send(s, { type: 'roomDeleted' });
        this.setAtt(s, { kicked: true });
        try { s.close(); } catch {}
      }
      for (const e of room.history) if (e.dataLen) this.deleteData(e.id);
      this.setAtt(ws, { room: null, isOwner: false, isAdmin: false });
      this.rooms.delete(deletedName);
      await this.ctx.storage.delete('room:' + deletedName);
      await this.persistMeta();
      this.send(ws, { type: 'roomDeletedByMe', room: deletedName });
      return;
    }

    if (msg.type === 'setRoomPassword') {
      const pw = String(msg.password || '').trim().slice(0, MAX_PASSWORD);
      room.passwordHash = pw ? await sha256Hex(pw) : null;
      room.passwordPlain = pw || null;
      await this.persistRoom(roomName);
      this.send(ws, { type: 'roomPassword', password: pw });
      this.roomBroadcast(roomName, { type: 'system', text: pw ? '房主修改了房间密码' : '房主取消了房间密码（房间已解锁）', count: this.membersOf(roomName).length });
      return;
    }

    if (msg.type === 'settings') {
      const s = msg.settings || {};
      for (const k of ['showHistory', 'allowText', 'allowImage', 'allowLink', 'allowFile']) {
        if (k in s) room.settings[k] = !!s[k];
      }
      if (s.inviteMode === 'all' || s.inviteMode === 'admins') room.settings.inviteMode = s.inviteMode;
      if (typeof s.desc === 'string') room.settings.desc = s.desc.trim().slice(0, MAX_DESC);
      if ([0, 3, 5, 10, 30].includes(Number(s.slowMode))) room.settings.slowMode = Number(s.slowMode);
      const kd = Number(s.keepDays);
      if (kd >= 1 && kd <= 3650) room.settings.keepDays = Math.floor(kd);
      await this.persistRoom(roomName);
      this.roomBroadcast(roomName, { type: 'settings', settings: room.settings });
      for (const s2 of this.membersOf(roomName)) this.sendRole(room, s2);
      this.roomBroadcast(roomName, { type: 'system', text: '房主更新了房间设置', count: this.membersOf(roomName).length });
      return;
    }
  }

  async webSocketClose(ws) {
    const a = this.att(ws);
    if (!a.room || a.kicked) return;
    const room = this.rooms.get(a.room);
    if (!room) return;
    room.lastActive = Date.now();
    await this.persistRoom(a.room);
    const remaining = this.membersOf(a.room).filter((s) => s !== ws);
    if (remaining.length > 0) {
      const data = JSON.stringify({ type: 'system', text: (a.name || '访客') + ' 离开了聊天室', count: remaining.length });
      for (const s of remaining) { try { s.send(data); } catch {} }
      // 成员名单也只发给还在的人
      const list = remaining.map((s) => {
        const x = this.att(s);
        return { id: x.uid, name: x.name, avatar: x.avatar || '', owner: !!x.isOwner, admin: !!x.isAdmin, canInvite: this.canInviteOf(room, x) };
      });
      const mdata = JSON.stringify({ type: 'members', list, count: remaining.length });
      for (const s of remaining) { try { s.send(mdata); } catch {} }
    }
    // 人走光也保留房间（名字/密码/设置/历史都在存储里），方便下次直接进
  }

  async webSocketError(ws) {
    try { ws.close(); } catch {}
  }
}

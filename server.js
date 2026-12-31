/**
 * SKY DOMINANCE — Authoritative WebSocket Multiplayer Relay & Room Server
 * Zero external dependencies (pure Node.js http + crypto RFC 6455 WebSocket).
 * Browser (HTML5/WebGL) compatible over ws:// and wss://.
 */

const http = require("http");
const crypto = require("crypto");
const fs = require("fs");
const path = require("path");

const WEB_ROOT = path.resolve(__dirname, "..", "build", "web");
const MIME_TYPES = {
  ".html": "text/html; charset=utf-8",
  ".js": "application/javascript; charset=utf-8",
  ".wasm": "application/wasm",
  ".pck": "application/octet-stream",
  ".png": "image/png",
  ".svg": "image/svg+xml",
  ".json": "application/json",
  ".css": "text/css; charset=utf-8",
  ".icon.png": "image/png",
};

const PORT = Number(process.env.PORT || 8080);
const HOST = process.env.HOST || "0.0.0.0";
const MAX_PLAYERS_PER_ROOM = 8;
const RECONNECT_GRACE_MS = 45000;

const AIRCRAFT_MAX_HP = {
  mig29_fulcrum: 115,
  f16_falcon: 100,
  f22_apex: 130,
  gripen_strike: 95,
};

const AIRCRAFT_MAX_ARMOR = {
  mig29_fulcrum: 85,
  f16_falcon: 75,
  f22_apex: 105,
  gripen_strike: 65,
};

const PICKUP_COORDS = [
  [0, 125, -450],
  [420, 175, -1100],
  [-520, 150, -900],
  [980, 220, 420],
  [-920, 195, 560],
  [1450, 260, -1650],
  [-1520, 240, -1480],
  [640, 160, 1380],
  [-680, 170, 1450],
  [0, 210, 2100],
  [2100, 290, -350],
  [-2100, 275, -420],
];

const PICKUP_REWARDS = [
  { type: "mg_ammo", amount: 150 },
  { type: "missile_ammo", amount: 2 },
  { type: "rear_defense", amount: 2 },
  { type: "armor", amount: 35 },
];

const SPAWN_POINTS = [
  { pos: [0, 260, 1200], rot: [0, 0, 0] },
  { pos: [0, 260, -1200], rot: [0, Math.PI, 0] },
  { pos: [1200, 300, 0], rot: [0, Math.PI * 0.5, 0] },
  { pos: [-1200, 300, 0], rot: [0, -Math.PI * 0.5, 0] },
  { pos: [900, 340, 900], rot: [0, Math.PI * 0.25, 0] },
  { pos: [-900, 340, -900], rot: [0, -Math.PI * 0.75, 0] },
  { pos: [-900, 340, 900], rot: [0, -Math.PI * 0.25, 0] },
  { pos: [900, 340, -900], rot: [0, Math.PI * 0.75, 0] },
];

const rooms = new Map();
let nextPeerSeq = 1;

function makeRoomCode() {
  const alphabet = "ABCDEFGHJKLMNPQRSTUVWXYZ23456789";
  let code = "";
  do {
    code = "SKY";
    for (let i = 0; i < 3; i++) {
      code += alphabet[Math.floor(Math.random() * alphabet.length)];
    }
  } while (rooms.has(code));
  return code;
}

// ---------------------------------------------------------------------------
// Minimal RFC 6455 WebSocket Frame Codec
// ---------------------------------------------------------------------------
function encodeWsFrame(opcode, payloadBuf) {
  const len = payloadBuf.length;
  let header;
  if (len < 126) {
    header = Buffer.alloc(2);
    header[0] = 0x80 | opcode;
    header[1] = len;
  } else if (len < 65536) {
    header = Buffer.alloc(4);
    header[0] = 0x80 | opcode;
    header[1] = 126;
    header.writeUInt16BE(len, 2);
  } else {
    header = Buffer.alloc(10);
    header[0] = 0x80 | opcode;
    header[1] = 127;
    header.writeBigUInt64BE(BigInt(len), 2);
  }
  return Buffer.concat([header, payloadBuf]);
}

function sendWsText(client, obj) {
  if (!client || client.closed || client.socket.destroyed) return;
  const payload = Buffer.from(JSON.stringify(obj), "utf8");
  client.socket.write(encodeWsFrame(0x1, payload));
}

function attachWebSocket(socket, onMessage, onClose) {
  const client = {
    id: `P${nextPeerSeq++}`,
    socket,
    closed: false,
    buffer: Buffer.alloc(0),
    roomCode: null,
    token: null,
  };

  socket.setNoDelay(true);

  socket.on("data", (chunk) => {
    client.buffer = Buffer.concat([client.buffer, chunk]);
    while (client.buffer.length >= 2) {
      const b0 = client.buffer[0];
      const b1 = client.buffer[1];
      const opcode = b0 & 0x0f;
      const masked = (b1 & 0x80) !== 0;
      let payloadLen = b1 & 0x7f;
      let offset = 2;

      if (payloadLen === 126) {
        if (client.buffer.length < 4) return;
        payloadLen = client.buffer.readUInt16BE(2);
        offset = 4;
      } else if (payloadLen === 127) {
        if (client.buffer.length < 10) return;
        payloadLen = Number(client.buffer.readBigUInt64BE(2));
        offset = 10;
      }

      const maskLen = masked ? 4 : 0;
      if (client.buffer.length < offset + maskLen + payloadLen) return;

      const maskKey = masked ? client.buffer.subarray(offset, offset + 4) : null;
      offset += maskLen;
      const payload = Buffer.from(client.buffer.subarray(offset, offset + payloadLen));
      client.buffer = client.buffer.subarray(offset + payloadLen);

      if (masked && maskKey) {
        for (let i = 0; i < payload.length; i++) {
          payload[i] ^= maskKey[i % 4];
        }
      }

      if (opcode === 0x8) {
        client.closed = true;
        try {
          socket.write(encodeWsFrame(0x8, Buffer.alloc(0)));
        } catch {}
        socket.end();
        onClose(client);
        return;
      } else if (opcode === 0x9) {
        socket.write(encodeWsFrame(0xA, payload));
      } else if (opcode === 0x1 || opcode === 0x2) {
        try {
          const msg = JSON.parse(payload.toString("utf8"));
          onMessage(client, msg);
        } catch {}
      }
    }
  });

  socket.on("close", () => {
    if (!client.closed) {
      client.closed = true;
      onClose(client);
    }
  });
  socket.on("error", () => {
    if (!client.closed) {
      client.closed = true;
      onClose(client);
    }
  });
  return client;
}

// ---------------------------------------------------------------------------
// Room & Authoritative Match Logic
// ---------------------------------------------------------------------------
function serializeRoom(room) {
  const players = [];
  for (const p of room.players.values()) {
    players.push({
      peer_id: p.peerId,
      name: p.name,
      aircraft: p.aircraft,
      device: p.device || "PC",
      team: p.team,
      ready: p.ready,
      connected: p.connected,
      kills: p.kills,
      deaths: p.deaths,
      score: p.score,
      hp: p.hp,
      max_hp: p.maxHp,
      armor: p.armor,
      max_armor: p.maxArmor,
    });
  }
  return {
    code: room.code,
    host_id: room.hostId,
    mode: room.mode,
    duration: room.duration,
    map_id: room.mapId,
    started: room.started,
    time_left: room.timeLeft,
    team_scores: room.teamScores,
    players,
  };
}

function broadcastRoom(room, obj, excludePeerId = null) {
  for (const p of room.players.values()) {
    if (p.connected && p.client && p.peerId !== excludePeerId) {
      sendWsText(p.client, obj);
    }
  }
}

function broadcastRoomState(room) {
  broadcastRoom(room, { type: "room_state", room: serializeRoom(room) });
}

function broadcastScores(room) {
  const scores = {};
  for (const p of room.players.values()) {
    scores[p.peerId] = { kills: p.kills, deaths: p.deaths, score: p.score, name: p.name, team: p.team };
  }
  broadcastRoom(room, { type: "score_update", scores, team_scores: room.teamScores });
}

function getSpawnForIndex(idx, team) {
  if (team === 0) return SPAWN_POINTS[0];
  if (team === 1) return SPAWN_POINTS[1];
  return SPAWN_POINTS[idx % SPAWN_POINTS.length];
}

function handleMessage(client, msg) {
  const type = String(msg.type || "");

  if (type === "ping") {
    sendWsText(client, { type: "pong" });
    return;
  }

  if (type === "create_room") {
    leaveCurrentRoom(client);
    const code = makeRoomCode();
    const aircraft = AIRCRAFT_MAX_HP[msg.aircraft] ? msg.aircraft : "f16_falcon";
    const maxHp = AIRCRAFT_MAX_HP[aircraft];
    const maxArmor = AIRCRAFT_MAX_ARMOR[aircraft];
    const token = String(msg.token || client.id);
    client.token = token;
    client.roomCode = code;

    const room = {
      code,
      hostId: client.id,
      mode: Number(msg.mode ?? 3),
      duration: Math.max(60, Math.min(1800, Number(msg.duration || 300))),
      mapId: String(msg.map_id || "archipelago"),
      started: false,
      timeLeft: Number(msg.duration || 300),
      teamScores: { "0": 0, "1": 0 },
      players: new Map(),
      pickups: [],
      lastRewardType: "",
      timerHandle: null,
    };

    room.players.set(token, {
      token,
      peerId: client.id,
      client,
      name: String(msg.name || "PILOT").slice(0, 18),
      aircraft,
      device: String(msg.device || "PC").slice(0, 10),
      team: 0,
      ready: true,
      connected: true,
      kills: 0,
      deaths: 0,
      score: 0,
      hp: maxHp,
      maxHp,
      armor: maxArmor,
      maxArmor,
      alive: true,
      disconnectedAt: 0,
    });

    rooms.set(code, room);
    broadcastRoomState(room);
    return;
  }

  if (type === "join_room") {
    const code = String(msg.code || "").trim().toUpperCase();
    const room = rooms.get(code);
    if (!room) {
      sendWsText(client, { type: "error", message: `Room '${code}' not found.` });
      return;
    }

    const token = String(msg.token || client.id);
    client.token = token;
    const existing = room.players.get(token);

    if (!existing && room.players.size >= MAX_PLAYERS_PER_ROOM) {
      sendWsText(client, { type: "error", message: "Room is full (max 8 players)." });
      return;
    }

    leaveCurrentRoom(client, true);
    client.roomCode = code;

    const aircraft = AIRCRAFT_MAX_HP[msg.aircraft] ? msg.aircraft : "f16_falcon";
    const maxHp = AIRCRAFT_MAX_HP[aircraft];
    const maxArmor = AIRCRAFT_MAX_ARMOR[aircraft];

    if (existing) {
      existing.peerId = client.id;
      existing.client = client;
      existing.connected = true;
      existing.disconnectedAt = 0;
      if (msg.name) existing.name = String(msg.name).slice(0, 18);
      if (msg.device) existing.device = String(msg.device).slice(0, 10);
      if (room.hostId === existing.token || room.players.size === 1) {
        room.hostId = client.id;
      }
    } else {
      const team = room.players.size % 2;
      room.players.set(token, {
        token,
        peerId: client.id,
        client,
        name: String(msg.name || "PILOT").slice(0, 18),
        aircraft,
        device: String(msg.device || "PC").slice(0, 10),
        team,
        ready: false,
        connected: true,
        kills: 0,
        deaths: 0,
        score: 0,
        hp: maxHp,
        maxHp,
        armor: maxArmor,
        maxArmor,
        alive: true,
        disconnectedAt: 0,
      });
    }

    broadcastRoomState(room);
    if (room.started) {
      const idx = Array.from(room.players.keys()).indexOf(token);
      const pObj = room.players.get(token);
      const sp = getSpawnForIndex(idx, room.mode === 1 ? pObj.team : -1);
      sendWsText(client, {
        type: "match_started",
        room: serializeRoom(room),
        spawn: sp,
        pickups: room.pickups,
      });
    }
    return;
  }

  const room = rooms.get(client.roomCode);
  if (!room) return;
  const player = room.players.get(client.token);
  if (!player) return;

  if (type === "set_ready") {
    player.ready = Boolean(msg.ready);
    if (msg.device) player.device = String(msg.device).slice(0, 10);
    if (typeof msg.team === "number" && (msg.team === 0 || msg.team === 1)) {
      player.team = msg.team;
    }
    if (msg.aircraft && AIRCRAFT_MAX_HP[msg.aircraft]) {
      player.aircraft = msg.aircraft;
      player.maxHp = AIRCRAFT_MAX_HP[msg.aircraft];
      player.hp = player.maxHp;
      player.maxArmor = AIRCRAFT_MAX_ARMOR[msg.aircraft];
      player.armor = player.maxArmor;
    }
    broadcastRoomState(room);
    return;
  }

  if (type === "room_settings" && room.hostId === client.id) {
    room.mode = Number(msg.mode ?? room.mode);
    room.duration = Math.max(60, Math.min(1800, Number(msg.duration || room.duration)));
    room.timeLeft = room.duration;
    room.mapId = String(msg.map_id || room.mapId);
    broadcastRoomState(room);
    return;
  }

  if (type === "start_match" && room.hostId === client.id) {
    room.started = true;
    room.timeLeft = room.duration;
    room.teamScores = { "0": 0, "1": 0 };
    room.pickups = PICKUP_COORDS.map((pos, id) => ({ id, pos: [...pos], active: true }));
    let idx = 0;
    for (const p of room.players.values()) {
      p.kills = 0;
      p.deaths = 0;
      p.score = 0;
      p.hp = p.maxHp;
      p.armor = p.maxArmor;
      p.alive = true;
      const sp = getSpawnForIndex(idx++, room.mode === 1 ? p.team : -1);
      if (p.connected && p.client) {
        sendWsText(p.client, { type: "match_started", room: serializeRoom(room), spawn: sp, pickups: room.pickups });
      }
    }
    if (room.timerHandle) clearInterval(room.timerHandle);
    room.timerHandle = setInterval(() => {
      if (!rooms.has(room.code) || !room.started) return;
      room.timeLeft = Math.max(0, room.timeLeft - 1);
      if (room.timeLeft <= 0) {
        room.started = false;
        clearInterval(room.timerHandle);
        room.timerHandle = null;
        broadcastRoom(room, { type: "match_ended", room: serializeRoom(room) });
      }
    }, 1000);
    return;
  }

  if (type === "state") {
    const out = { ...msg, peer_id: client.id };
    broadcastRoom(room, out, client.id);
    return;
  }

  if (type === "combat_event") {
    const out = { ...msg, peer_id: client.id };
    broadcastRoom(room, out, client.id);
    return;
  }

  if (type === "pickup_collect") {
    if (!room.started || !player.alive) return;
    const pickupId = Number(msg.pickup_id ?? -1);
    const slot = room.pickups.find((s) => s.id === pickupId);
    if (!slot || !slot.active) return;
    slot.active = false;
    const pool = PICKUP_REWARDS.filter((r) => r.type !== room.lastRewardType);
    const reward = pool[Math.floor(Math.random() * pool.length)] || PICKUP_REWARDS[0];
    room.lastRewardType = reward.type;
    if (reward.type === "armor") {
      player.armor = Math.min(player.maxArmor, player.armor + reward.amount);
    }
    broadcastRoom(room, {
      type: "pickup_collected",
      pickup_id: slot.id,
      collector_id: player.peerId,
      reward_type: reward.type,
      amount: reward.amount,
    });
    setTimeout(() => {
      if (!rooms.has(room.code) || !room.started) return;
      const base = PICKUP_COORDS[Math.floor(Math.random() * PICKUP_COORDS.length)];
      slot.pos = [
        base[0] + (Math.random() * 280 - 140),
        Math.max(85, base[1] + (Math.random() * 55 - 20)),
        base[2] + (Math.random() * 280 - 140),
      ];
      slot.active = true;
      broadcastRoom(room, { type: "pickup_spawned", pickup_id: slot.id, pos: slot.pos });
    }, 14000);
    return;
  }

  if (type === "hit_report") {
    if (!room.started) return;
    const targetPeerId = String(msg.target_id || "");
    const weapon = String(msg.weapon || "cannon");
    const isSelfTerrain = weapon === "terrain" && targetPeerId === player.peerId;
    const maxWeaponDmg = isSelfTerrain ? 9999 : (weapon === "missile" ? 65 : (weapon === "rear_defense" ? 48 : 18));
    const dmg = Math.max(0, Math.min(maxWeaponDmg, Number(msg.damage || 0)));
    if (dmg <= 0) return;

    let target = null;
    for (const p of room.players.values()) {
      if (p.peerId === targetPeerId) {
        target = p;
        break;
      }
    }
    if (!target || !target.alive) return;
    if (room.mode === 1 && target.team === player.team && target.peerId !== player.peerId) return;

    const armorLost = Math.min(target.armor, dmg);
    target.armor = Math.max(0, target.armor - armorLost);
    const overflow = Math.max(0, dmg - armorLost);
    target.hp = Math.max(0, target.hp - overflow);
    const killed = target.hp <= 0;
    if (killed) {
      target.alive = false;
      target.deaths += 1;
      if (player.peerId !== target.peerId) {
        player.kills += 1;
        player.score += 100;
        if (room.mode === 1) {
          const tk = String(player.team);
          room.teamScores[tk] = (room.teamScores[tk] || 0) + 1;
        }
      }
    } else if (player.peerId !== target.peerId) {
      player.score += 10;
    }

    broadcastRoom(room, {
      type: "damage",
      target_id: target.peerId,
      attacker_id: player.peerId,
      hp: target.hp,
      armor: target.armor,
      killed,
      weapon,
    });
    broadcastScores(room);

    if (killed) {
      setTimeout(() => {
        if (!rooms.has(room.code) || !room.started) return;
        target.hp = target.maxHp;
        target.armor = target.maxArmor;
        target.alive = true;
        const sp = SPAWN_POINTS[Math.floor(Math.random() * SPAWN_POINTS.length)];
        broadcastRoom(room, {
          type: "respawn",
          peer_id: target.peerId,
          pos: sp.pos,
          rot: sp.rot,
        });
      }, 3000);
    }
  }
}

function leaveCurrentRoom(client, keepIfRejoining = false) {
  if (!client.roomCode) return;
  const room = rooms.get(client.roomCode);
  client.roomCode = null;
  if (!room) return;
  const player = room.players.get(client.token);
  if (!player) return;

  if (keepIfRejoining) return;

  player.connected = false;
  player.client = null;
  player.disconnectedAt = Date.now();

  if (room.hostId === client.id) {
    for (const p of room.players.values()) {
      if (p.connected) {
        room.hostId = p.peerId;
        break;
      }
    }
  }
  broadcastRoomState(room);

  setTimeout(() => {
    const r = rooms.get(room.code);
    if (!r) return;
    const p = r.players.get(player.token);
    if (p && !p.connected && Date.now() - p.disconnectedAt >= RECONNECT_GRACE_MS - 100) {
      r.players.delete(player.token);
      if (r.players.size === 0) {
        if (r.timerHandle) clearInterval(r.timerHandle);
        rooms.delete(r.code);
      } else {
        broadcastRoomState(r);
      }
    }
  }, RECONNECT_GRACE_MS);
}

const server = http.createServer((req, res) => {
  res.setHeader("Access-Control-Allow-Origin", "*");
  const urlPath = (req.url || "/").split("?")[0];
  if (urlPath === "/health") {
    res.writeHead(200, { "Content-Type": "application/json" });
    res.end(JSON.stringify({ ok: true, game: "SKY DOMINANCE", rooms: rooms.size, crossplay: true }));
    return;
  }

  // Serve exported WebGL build from build/web if present (single-port https + wss hosting)
  if (fs.existsSync(WEB_ROOT)) {
    let rel = urlPath === "/" ? "index.html" : urlPath.replace(/^\/+/, "");
    const safePath = path.normalize(path.join(WEB_ROOT, rel));
    if (safePath.startsWith(WEB_ROOT) && fs.existsSync(safePath) && fs.statSync(safePath).isFile()) {
      const ext = path.extname(safePath).toLowerCase();
      const cache = (ext === ".html") ? "no-cache" : "public, max-age=86400";
      res.writeHead(200, {
        "Content-Type": MIME_TYPES[ext] || "application/octet-stream",
        "Cache-Control": cache,
      });
      fs.createReadStream(safePath).pipe(res);
      return;
    }
  }

  if (urlPath === "/") {
    res.writeHead(200, { "Content-Type": "application/json" });
    res.end(JSON.stringify({ ok: true, game: "SKY DOMINANCE", rooms: rooms.size, crossplay: true }));
    return;
  }
  res.writeHead(404);
  res.end("Not Found");
});

server.on("upgrade", (req, socket) => {
  const key = req.headers["sec-websocket-key"];
  if (!key) {
    socket.destroy();
    return;
  }
  const accept = crypto
    .createHash("sha1")
    .update(key + "258EAFA5-E914-47DA-95CA-C5AB0DC85B11")
    .digest("base64");
  socket.write(
    [
      "HTTP/1.1 101 Switching Protocols",
      "Upgrade: websocket",
      "Connection: Upgrade",
      `Sec-WebSocket-Accept: ${accept}`,
      "\r\n",
    ].join("\r\n")
  );
  const client = attachWebSocket(socket, handleMessage, (c) => leaveCurrentRoom(c, false));
  sendWsText(client, { type: "welcome", peer_id: client.id });
});

server.listen(PORT, HOST, () => {
  console.log(`[SKY DOMINANCE] WebSocket multiplayer server listening on ws://${HOST}:${PORT}`);
});

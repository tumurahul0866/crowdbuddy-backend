const express = require('express');
const http = require('http');
const { Server } = require('socket.io');
const sqlite3 = require('sqlite3').verbose();
const path = require('path');

const app = express();
const server = http.createServer(app);
const io = new Server(server, { cors: { origin: '*' } });

app.use(express.json());
app.use(express.static('public'));

const dbFile = process.env.CROWDBUDDY_DB_PATH
  ? path.resolve(process.env.CROWDBUDDY_DB_PATH)
  : path.resolve(__dirname, 'crowdbuddy.sqlite');

const db = new sqlite3.Database(dbFile, (err) => {
  if (err) console.error('SQLite Connection Error:', err);
  else console.log('SQLite Database connected:', dbFile);
});

function dbRun(sql, params = []) {
  return new Promise((resolve, reject) => {
    db.run(sql, params, function onRun(err) {
      if (err) reject(err);
      else resolve(this);
    });
  });
}

function dbGet(sql, params = []) {
  return new Promise((resolve, reject) => {
    db.get(sql, params, (err, row) => {
      if (err) reject(err);
      else resolve(row);
    });
  });
}

function dbAll(sql, params = []) {
  return new Promise((resolve, reject) => {
    db.all(sql, params, (err, rows) => {
      if (err) reject(err);
      else resolve(rows);
    });
  });
}

async function ensureColumn(tableName, columnName, columnDef) {
  const columns = await dbAll(`PRAGMA table_info(${tableName})`);
  const exists = columns.some((c) => c.name === columnName);
  if (!exists) {
    await dbRun(`ALTER TABLE ${tableName} ADD COLUMN ${columnName} ${columnDef}`);
  }
}

async function initDatabase() {
  await dbRun(`CREATE TABLE IF NOT EXISTS rooms (
    room_code TEXT PRIMARY KEY,
    group_name TEXT,
    leader_id TEXT,
    status TEXT DEFAULT 'active',
    stopped_at INTEGER,
    created_at DATETIME DEFAULT CURRENT_TIMESTAMP
  )`);

  await dbRun(`CREATE TABLE IF NOT EXISTS users (
    id TEXT PRIMARY KEY,
    socket_id TEXT,
    room_code TEXT,
    name TEXT,
    role TEXT,
    color TEXT,
    lat REAL,
    lng REAL,
    accuracy REAL,
    seen INTEGER,
    is_online INTEGER DEFAULT 1,
    FOREIGN KEY(room_code) REFERENCES rooms(room_code)
  )`);

  await dbRun(`CREATE TABLE IF NOT EXISTS sos_alerts (
    alert_id TEXT PRIMARY KEY,
    room_code TEXT NOT NULL,
    sender_id TEXT NOT NULL,
    sender_name TEXT NOT NULL,
    lat REAL,
    lng REAL,
    created_at INTEGER NOT NULL,
    ack_count INTEGER DEFAULT 0
  )`);

  await dbRun(`CREATE TABLE IF NOT EXISTS sos_acks (
    alert_id TEXT NOT NULL,
    responder_id TEXT NOT NULL,
    responder_name TEXT,
    acked_at INTEGER NOT NULL,
    PRIMARY KEY (alert_id, responder_id)
  )`);

  await ensureColumn('rooms', 'group_name', 'TEXT');
  await ensureColumn('rooms', 'leader_id', 'TEXT');
  await ensureColumn('rooms', 'status', "TEXT DEFAULT 'active'");
  await ensureColumn('rooms', 'stopped_at', 'INTEGER');
  await ensureColumn('users', 'socket_id', 'TEXT');
  await ensureColumn('users', 'is_online', 'INTEGER DEFAULT 1');
  await ensureColumn('users', 'accuracy', 'REAL');
  await dbRun(`CREATE INDEX IF NOT EXISTS idx_users_room_code ON users(room_code)`);
  await dbRun(`CREATE INDEX IF NOT EXISTS idx_sos_room_code ON sos_alerts(room_code)`);
}

function normalizeRoomCode(raw) {
  return String(raw || '').trim().toUpperCase();
}

function serializeMember(row) {
  return {
    id: row.id,
    memberId: row.id,
    room_code: row.room_code,
    roomCode: row.room_code,
    name: row.name,
    role: row.role,
    color: row.color,
    lat: row.lat,
    lng: row.lng,
    accuracy: row.accuracy ?? null,
    seen: row.seen,
    isOnline: row.is_online === 1 || row.is_online === true,
  };
}

function sendAck(ack, payload) {
  if (typeof ack === 'function') ack(payload);
}

app.get('/api/health', (req, res) => {
  res.json({
    ok: true,
    service: 'crowdbuddy-node',
    timestamp: Date.now(),
  });
});

app.get('/api/rooms/:code', async (req, res) => {
  try {
    const roomCode = normalizeRoomCode(req.params.code);
    if (!roomCode) {
      return res.status(400).json({ exists: false, error: 'Room code required' });
    }
    const room = await dbGet(
      `SELECT room_code, group_name, leader_id, status, stopped_at, created_at FROM rooms WHERE room_code = ?`,
      [roomCode]
    );
    if (!room) {
      return res.status(404).json({ exists: false, error: 'Room not found' });
    }
    const countRow = await dbGet(
      `SELECT COUNT(*) AS count FROM users WHERE room_code = ?`,
      [roomCode]
    );
    return res.json({
      exists: true,
      roomCode: room.room_code,
      groupName: room.group_name || `Group ${room.room_code}`,
      leaderId: room.leader_id || null,
      status: room.status || 'active',
      stoppedAt: room.stopped_at || null,
      memberCount: countRow ? countRow.count : 0,
    });
  } catch (err) {
    console.error('GET /api/rooms error:', err);
    return res.status(500).json({ exists: false, error: 'Internal server error' });
  }
});

async function stopRoomByCode(roomCode, memberId) {
  const room = await dbGet(
    `SELECT room_code, leader_id, status FROM rooms WHERE room_code = ?`,
    [roomCode]
  );
  if (!room) {
    return { ok: false, statusCode: 404, error: `Room ${roomCode} not found` };
  }
  if (room.leader_id && room.leader_id !== memberId) {
    return { ok: false, statusCode: 403, error: 'Only the room owner can stop this room.' };
  }
  if (room.status === 'stopped') {
    return { ok: true, statusCode: 200, roomCode, status: 'stopped', alreadyStopped: true };
  }

  const now = Date.now();
  await dbRun(
    `UPDATE rooms SET status = 'stopped', stopped_at = ? WHERE room_code = ?`,
    [now, roomCode]
  );
  await dbRun(
    `UPDATE users SET is_online = 0, socket_id = NULL WHERE room_code = ?`,
    [roomCode]
  );

  io.to(roomCode).emit('room_stopped', { roomCode, stoppedAt: now, stoppedBy: memberId });
  return { ok: true, statusCode: 200, roomCode, status: 'stopped', stoppedAt: now };
}

async function deleteRoomByCode(roomCode, memberId) {
  const room = await dbGet(
    `SELECT room_code, leader_id FROM rooms WHERE room_code = ?`,
    [roomCode]
  );
  if (!room) {
    return { ok: false, statusCode: 404, error: `Room ${roomCode} not found` };
  }
  if (room.leader_id && room.leader_id !== memberId) {
    return { ok: false, statusCode: 403, error: 'Only the room owner can delete this room.' };
  }

  io.to(roomCode).emit('room_deleted', { roomCode, deletedAt: Date.now(), deletedBy: memberId });

  await dbRun(
    `DELETE FROM sos_acks WHERE alert_id IN (SELECT alert_id FROM sos_alerts WHERE room_code = ?)`,
    [roomCode]
  );
  await dbRun(`DELETE FROM sos_alerts WHERE room_code = ?`, [roomCode]);
  await dbRun(`DELETE FROM users WHERE room_code = ?`, [roomCode]);
  await dbRun(`DELETE FROM rooms WHERE room_code = ?`, [roomCode]);

  return { ok: true, statusCode: 200, roomCode, deleted: true };
}

app.post('/api/rooms/:code/stop', async (req, res) => {
  try {
    const roomCode = normalizeRoomCode(req.params.code);
    const memberId = String(req.body?.memberId || '').trim();
    const result = await stopRoomByCode(roomCode, memberId);
    return res.status(result.statusCode).json(result);
  } catch (err) {
    console.error('POST /api/rooms/:code/stop error:', err);
    return res.status(500).json({ ok: false, error: 'Internal server error' });
  }
});

app.delete('/api/rooms/:code', async (req, res) => {
  try {
    const roomCode = normalizeRoomCode(req.params.code);
    const memberId = String(req.body?.memberId || req.query?.memberId || '').trim();
    const result = await deleteRoomByCode(roomCode, memberId);
    return res.status(result.statusCode).json(result);
  } catch (err) {
    console.error('DELETE /api/rooms/:code error:', err);
    return res.status(500).json({ ok: false, error: 'Internal server error' });
  }
});

async function handleRoomMembership(socket, data, { isCreate }, ack) {
  const roomCode = normalizeRoomCode(data?.roomCode);
  const name = String(data?.name || '').trim();
  const role = String(data?.role || (isCreate ? 'leader' : 'member'));
  const color = String(data?.color || '#22D3EE');
  const memberId = String(data?.memberId || socket.id).trim();
  const groupName = data?.groupName ? String(data.groupName).trim() : null;
  const requireExisting = Boolean(data?.requireExisting);

  if (!roomCode || !name) {
    sendAck(ack, { ok: false, error: 'roomCode and name are required' });
    return;
  }

  try {
    let room = await dbGet(
      `SELECT room_code, group_name, leader_id, status, stopped_at FROM rooms WHERE room_code = ?`,
      [roomCode]
    );

    if (!isCreate && requireExisting && !room) {
      const errPayload = { ok: false, error: `Room ${roomCode} not found` };
      socket.emit('room_error', errPayload);
      sendAck(ack, errPayload);
      return;
    }

    if (room && room.status === 'stopped') {
      const errPayload = {
        ok: false,
        code: 'ROOM_STOPPED',
        roomCode,
        status: 'stopped',
        stoppedAt: room.stopped_at || null,
        error: `Room ${roomCode} has been stopped by its owner.`,
      };
      socket.emit('room_stopped', { roomCode, stoppedAt: room.stopped_at || null });
      sendAck(ack, errPayload);
      return;
    }

    if (isCreate) {
      await dbRun(
        `INSERT INTO rooms (room_code, group_name, leader_id, status)
         VALUES (?, ?, ?, 'active')
         ON CONFLICT(room_code) DO UPDATE SET
           group_name = COALESCE(excluded.group_name, rooms.group_name),
           leader_id = COALESCE(rooms.leader_id, excluded.leader_id)`,
        [roomCode, groupName || `Group ${roomCode}`, memberId]
      );
      room = await dbGet(
        `SELECT room_code, group_name, leader_id, status, stopped_at FROM rooms WHERE room_code = ?`,
        [roomCode]
      );
    } else if (!room) {
      await dbRun(
        `INSERT OR IGNORE INTO rooms (room_code, group_name, status) VALUES (?, ?, 'active')`,
        [roomCode, groupName || `Group ${roomCode}`]
      );
      room = await dbGet(
        `SELECT room_code, group_name, leader_id, status, stopped_at FROM rooms WHERE room_code = ?`,
        [roomCode]
      );
    }

    if (socket.roomCode && socket.roomCode !== roomCode) {
      socket.leave(socket.roomCode);
    }

    socket.join(roomCode);
    socket.roomCode = roomCode;
    socket.userName = name;
    socket.memberId = memberId;

    const now = Date.now();
    await dbRun(
      `INSERT INTO users (id, socket_id, room_code, name, role, color, lat, lng, accuracy, seen, is_online)
       VALUES (?, ?, ?, ?, ?, ?, NULL, NULL, NULL, ?, 1)
       ON CONFLICT(id) DO UPDATE SET
         socket_id = excluded.socket_id,
         room_code = excluded.room_code,
         name = excluded.name,
         role = excluded.role,
         color = excluded.color,
         seen = excluded.seen,
         is_online = 1`,
      [memberId, socket.id, roomCode, name, role, color, now]
    );

    const savedUser = await dbGet(`SELECT * FROM users WHERE id = ?`, [memberId]);
    if (savedUser) {
      socket.to(roomCode).emit('member_joined', serializeMember(savedUser));
    }

    const rows = await dbAll(`SELECT * FROM users WHERE room_code = ?`, [roomCode]);
    const serializedRows = rows.map(serializeMember);
    const resolvedGroupName = room?.group_name || `Group ${roomCode}`;
    const resolvedStatus = room?.status || 'active';

    socket.emit('room_state', serializedRows);
    socket.emit('room_meta', {
      roomCode,
      groupName: resolvedGroupName,
      leaderId: room?.leader_id || null,
      status: resolvedStatus,
    });

    sendAck(ack, {
      ok: true,
      roomCode,
      groupName: resolvedGroupName,
      leaderId: room?.leader_id || null,
      status: resolvedStatus,
      members: serializedRows,
    });
  } catch (err) {
    console.error('Room membership error:', err);
    sendAck(ack, { ok: false, error: 'Database error while joining room' });
  }
}

io.on('connection', (socket) => {
  console.log('User connected:', socket.id);

  socket.on('create_room', (data, ack) => {
    handleRoomMembership(socket, data, { isCreate: true }, ack);
  });

  socket.on('join_room', (data, ack) => {
    handleRoomMembership(socket, data, { isCreate: false }, ack);
  });

  socket.on('request_room_state', async (data, ack) => {
    const roomCode = normalizeRoomCode(data?.roomCode || socket.roomCode);
    if (!roomCode) {
      sendAck(ack, { ok: false, error: 'roomCode required' });
      return;
    }
    try {
      const room = await dbGet(
        `SELECT room_code, group_name, leader_id, status, stopped_at FROM rooms WHERE room_code = ?`,
        [roomCode]
      );
      if (!room) {
        sendAck(ack, { ok: false, code: 'ROOM_NOT_FOUND', error: 'Room not found' });
        return;
      }
      const rows = await dbAll(`SELECT * FROM users WHERE room_code = ?`, [roomCode]);
      const serialized = rows.map(serializeMember);
      socket.emit('room_state', serialized);
      sendAck(ack, {
        ok: true,
        roomCode,
        groupName: room.group_name || `Group ${roomCode}`,
        status: room.status || 'active',
        stoppedAt: room.stopped_at || null,
        members: serialized,
      });
    } catch (err) {
      console.error('request_room_state error:', err);
      sendAck(ack, { ok: false, error: 'Failed to load room state' });
    }
  });

  socket.on('stop_room', async (data, ack) => {
    const roomCode = normalizeRoomCode(data?.roomCode || socket.roomCode);
    const memberId = String(data?.memberId || socket.memberId || '').trim();
    try {
      const result = await stopRoomByCode(roomCode, memberId);
      sendAck(ack, result);
    } catch (err) {
      console.error('stop_room error:', err);
      sendAck(ack, { ok: false, error: 'Failed to stop room' });
    }
  });

  socket.on('delete_room', async (data, ack) => {
    const roomCode = normalizeRoomCode(data?.roomCode || socket.roomCode);
    const memberId = String(data?.memberId || socket.memberId || '').trim();
    try {
      const result = await deleteRoomByCode(roomCode, memberId);
      sendAck(ack, result);
    } catch (err) {
      console.error('delete_room error:', err);
      sendAck(ack, { ok: false, error: 'Failed to delete room' });
    }
  });

  socket.on('position_update', async (data, ack) => {
    if (!socket.roomCode) {
      sendAck(ack, { ok: false, error: 'Not in a room' });
      return;
    }
    const lat = Number(data?.lat);
    const lng = Number(data?.lng);
    const accuracy = data?.accuracy != null ? Number(data.accuracy) : null;
    if (!Number.isFinite(lat) || !Number.isFinite(lng)) {
      sendAck(ack, { ok: false, error: 'Invalid coordinates' });
      return;
    }

    const memberId = socket.memberId || socket.id;
    const now = Date.now();
    try {
      const room = await dbGet(`SELECT status FROM rooms WHERE room_code = ?`, [socket.roomCode]);
      if (!room) {
        sendAck(ack, { ok: false, code: 'ROOM_NOT_FOUND', error: 'Room was deleted' });
        return;
      }
      if (room.status === 'stopped') {
        sendAck(ack, { ok: false, code: 'ROOM_STOPPED', error: 'Room has been stopped' });
        return;
      }

      const existingUser = await dbGet(
        `SELECT lat, lng, seen, is_online FROM users WHERE id = ?`,
        [memberId]
      );
      const isDuplicate =
        existingUser &&
        existingUser.is_online === 1 &&
        existingUser.lat != null &&
        existingUser.lng != null &&
        Math.abs(existingUser.lat - lat) < 0.000018 &&
        Math.abs(existingUser.lng - lng) < 0.000018 &&
        now - (existingUser.seen || 0) < 10000;

      if (!isDuplicate) {
        await dbRun(
          `UPDATE users SET lat = ?, lng = ?, accuracy = ?, seen = ?, is_online = 1 WHERE id = ?`,
          [lat, lng, Number.isFinite(accuracy) ? accuracy : null, now, memberId]
        );
        socket.to(socket.roomCode).emit('member_moved', {
          id: memberId,
          memberId,
          lat,
          lng,
          accuracy: Number.isFinite(accuracy) ? accuracy : null,
          seen: now,
          isOnline: true,
        });
      }
      sendAck(ack, { ok: true, seen: now, skippedWrite: Boolean(isDuplicate) });
    } catch (err) {
      console.error('position_update error:', err);
      sendAck(ack, { ok: false, error: 'Failed to update position' });
    }
  });

  socket.on('sos_alert', async (data, ack) => {
    if (!socket.roomCode) {
      sendAck(ack, { ok: false, error: 'Not in a room' });
      return;
    }
    const memberId = String(data?.memberId || socket.memberId || socket.id);
    const name = String(data?.name || socket.userName || 'Member');
    const alertId = String(data?.alertId || `sos_${Date.now()}_${memberId}`);
    const lat = data?.lat != null ? Number(data.lat) : null;
    const lng = data?.lng != null ? Number(data.lng) : null;
    const timestamp = Number(data?.timestamp) || Date.now();

    try {
      const room = await dbGet(`SELECT status FROM rooms WHERE room_code = ?`, [socket.roomCode]);
      if (!room || room.status === 'stopped') {
        sendAck(ack, { ok: false, error: 'Room is no longer active' });
        return;
      }

      const existing = await dbGet(`SELECT alert_id FROM sos_alerts WHERE alert_id = ?`, [alertId]);
      if (!existing) {
        await dbRun(
          `INSERT INTO sos_alerts (alert_id, room_code, sender_id, sender_name, lat, lng, created_at, ack_count)
           VALUES (?, ?, ?, ?, ?, ?, ?, 0)`,
          [alertId, socket.roomCode, memberId, name, lat, lng, timestamp]
        );
        socket.to(socket.roomCode).emit('sos_received', {
          alertId,
          id: memberId,
          memberId,
          name,
          lat,
          lng,
          timestamp,
        });
      }

      sendAck(ack, {
        ok: true,
        alertId,
        duplicate: Boolean(existing),
        deliveredToServer: true,
        serverTimestamp: Date.now(),
      });
    } catch (err) {
      console.error('sos_alert error:', err);
      sendAck(ack, { ok: false, error: 'Failed to record SOS alert' });
    }
  });

  socket.on('sos_ack', async (data, ack) => {
    if (!socket.roomCode || !data?.alertId) {
      sendAck(ack, { ok: false, error: 'roomCode and alertId required' });
      return;
    }
    const alertId = String(data.alertId);
    const responderId = String(data.memberId || socket.memberId || socket.id);
    const responderName = String(data.name || socket.userName || 'Peer');
    const timestamp = Date.now();

    try {
      await dbRun(
        `INSERT OR IGNORE INTO sos_acks (alert_id, responder_id, responder_name, acked_at)
         VALUES (?, ?, ?, ?)`,
        [alertId, responderId, responderName, timestamp]
      );
      const countRow = await dbGet(
        `SELECT COUNT(*) AS cnt FROM sos_acks WHERE alert_id = ?`,
        [alertId]
      );
      const ackCount = countRow ? countRow.cnt : 0;
      await dbRun(
        `UPDATE sos_alerts SET ack_count = ? WHERE alert_id = ?`,
        [ackCount, alertId]
      );

      io.to(socket.roomCode).emit('sos_acknowledged', {
        alertId,
        ackCount,
        responderId,
        responderName,
        timestamp,
      });
      sendAck(ack, { ok: true, alertId, ackCount });
    } catch (err) {
      console.error('sos_ack error:', err);
      sendAck(ack, { ok: false, error: 'Failed to acknowledge SOS' });
    }
  });

  socket.on('disconnect', async () => {
    console.log('User disconnected:', socket.id);
    if (!socket.roomCode) return;

    const memberId = socket.memberId || socket.id;
    const now = Date.now();
    try {
      await dbRun(
        `UPDATE users SET is_online = 0, socket_id = NULL, seen = COALESCE(seen, ?) WHERE id = ? AND socket_id = ?`,
        [now, memberId, socket.id]
      );
      socket.to(socket.roomCode).emit('member_offline', {
        id: memberId,
        memberId,
        seen: now,
        isOnline: false,
      });
    } catch (err) {
      console.error('disconnect cleanup error:', err);
    }
  });
});

async function startServer() {
  await initDatabase();
  const PORT = process.env.PORT || 3000;
  return new Promise((resolve) => {
    server.listen(PORT, () => {
      console.log(`CrowdBuddy DB Server running on http://localhost:${PORT}`);
      resolve(server);
    });
  });
}

if (require.main === module) {
  startServer().catch((err) => {
    console.error('Failed to start server:', err);
    process.exit(1);
  });
}

module.exports = { app, server, io, db, initDatabase, startServer };

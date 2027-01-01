const express = require("express");
const http = require("http");
const WebSocket = require("ws");

const PORT = process.env.PORT || 3000;
const ROOM_TTL_MS = 2 * 60 * 60 * 1000; // 2 horas de inatividade

const app = express();

// Rota simples para healthcheck (Render, Railway, UptimeRobot)
app.get("/health", (req, res) => {
  res.json({
    status: "ok",
    rooms: Object.keys(rooms).length,
    uptime: Math.floor(process.uptime())
  });
});

app.get("/", (req, res) => {
  res.send("Who Am I? WebSocket Server is running.");
});

const server = http.createServer(app);
const wss = new WebSocket.Server({ server });

// Banco em memória (fonte única da verdade)
const rooms = {}; // { [code]: { code, hostId, status, category, customCategory, activeCategory, roundStartTime, lastActivity, players } }

function generateRoomCode() {
  const chars = "ABCDEFGHJKLMNPQRSTUVWXYZ23456789";
  let code = "";
  do {
    code = "";
    for (let i = 0; i < 5; i++) {
      code += chars[Math.floor(Math.random() * chars.length)];
    }
  } while (rooms[code]);
  return code;
}

function sendJson(ws, data) {
  if (ws && ws.readyState === WebSocket.OPEN) {
    ws.send(JSON.stringify(data));
  }
}

function broadcastRoom(code) {
  const room = rooms[code];
  if (!room) return;
  room.lastActivity = Date.now();
  const payload = JSON.stringify({ type: "room_state", room });
  wss.clients.forEach((client) => {
    if (client.readyState === WebSocket.OPEN && client.roomCode === code) {
      client.send(payload);
    }
  });
}

// Limpeza automática de salas inativas a cada 15 minutos
setInterval(() => {
  const now = Date.now();
  Object.keys(rooms).forEach((code) => {
    if (now - (rooms[code].lastActivity || now) > ROOM_TTL_MS) {
      delete rooms[code];
    }
  });
}, 15 * 60 * 1000);

// Heartbeat do servidor para detectar conexões mortas
const heartbeat = setInterval(() => {
  wss.clients.forEach((ws) => {
    if (ws.isAlive === false) return ws.terminate();
    ws.isAlive = false;
    ws.ping();
  });
}, 25000);

wss.on("close", () => clearInterval(heartbeat));

wss.on("connection", (ws) => {
  ws.isAlive = true;
  ws.on("pong", () => {
    ws.isAlive = true;
  });

  ws.on("message", (raw) => {
    let msg;
    try {
      msg = JSON.parse(raw);
    } catch (e) {
      return sendJson(ws, { type: "error", message: "Mensagem JSON inválida." });
    }

    if (!msg || !msg.type) return;

    // Ping/pong de aplicação (keep-alive para celulares)
    if (msg.type === "ping") {
      return sendJson(ws, { type: "pong" });
    }

    // 1. CRIAR SALA
    if (msg.type === "create_room") {
      const { playerId, name, category } = msg;
      if (!playerId || !name) {
        return sendJson(ws, { type: "error", message: "Nome e ID do jogador são obrigatórios." });
      }

      const code = generateRoomCode();
      rooms[code] = {
        code,
        hostId: playerId,
        status: "lobby",
        category: category || "Fictional Characters",
        customCategory: "",
        activeCategory: "",
        roundStartTime: null,
        lastActivity: Date.now(),
        players: {
          [playerId]: {
            name: String(name).trim().slice(0, 20),
            isHost: true,
            character: "",
            characterLocked: false,
            guessed: false,
            score: 0,
            joinedAt: Date.now()
          }
        }
      };

      ws.roomCode = code;
      ws.playerId = playerId;
      sendJson(ws, { type: "room_state", room: rooms[code] });
      return;
    }

    // 2. ENTRAR / RECONECTAR NA SALA (Idempotente: preserva score e hostId)
    if (msg.type === "join_room") {
      const code = String(msg.code || "").toUpperCase().trim();
      const { playerId, name } = msg;
      const room = rooms[code];

      if (!room) {
        return sendJson(ws, { type: "error", message: `Sala "${code}" não encontrada.` });
      }
      if (!playerId || !name) {
        return sendJson(ws, { type: "error", message: "Informe seu nome para entrar." });
      }

      const cleanName = String(name).trim().slice(0, 20);
      const existingById = room.players[playerId];
      const normalizedName = cleanName.toLowerCase();

      const existingEntryByName = !existingById
        ? Object.entries(room.players).find(
            ([uid, p]) =>
              uid !== room.hostId &&
              String(p.name || "").trim().toLowerCase() === normalizedName
          )
        : null;

      if (existingById) {
        // Reconexão com mesmo playerId
        room.players[playerId] = {
          ...existingById,
          name: cleanName,
          isHost: playerId === room.hostId
        };
      } else if (existingEntryByName) {
        // Reconexão após recarregar a aba (mesmo nome)
        const [oldUid, oldPlayer] = existingEntryByName;
        delete room.players[oldUid];
        room.players[playerId] = {
          ...oldPlayer,
          name: cleanName,
          isHost: false
        };
      } else {
        // Novo jogador
        room.players[playerId] = {
          name: cleanName,
          isHost: false,
          character: "",
          characterLocked: false,
          guessed: false,
          score: 0,
          joinedAt: Date.now()
        };
      }

      ws.roomCode = code;
      ws.playerId = playerId;
      broadcastRoom(code);
      return;
    }

    // As ações abaixo exigem estar em uma sala válida
    const code = ws.roomCode || String(msg.code || "").toUpperCase().trim();
    const room = rooms[code];
    if (!room) return;

    const actorId = ws.playerId || msg.playerId;

    // 3. ATUALIZAR CATEGORIA (Apenas Host)
    if (msg.type === "update_category") {
      if (actorId !== room.hostId) return;
      if (typeof msg.category === "string") room.category = msg.category;
      if (typeof msg.customCategory === "string") room.customCategory = msg.customCategory;
      broadcastRoom(code);
      return;
    }

    // 4. INICIAR / NOVA RODADA (Apenas Host)
    if (msg.type === "start_round") {
      if (actorId !== room.hostId) return;
      const custom = String(msg.customCategory || "").trim();
      room.customCategory = custom;
      room.activeCategory = custom || msg.category || room.category;
      if (msg.category) room.category = msg.category;

      const assignments = msg.assignments || {};
      Object.keys(room.players).forEach((uid) => {
        room.players[uid].character = assignments[uid] || "";
        room.players[uid].guessed = false;
        room.players[uid].characterLocked = false;
      });

      room.status = "playing";
      room.roundStartTime = Date.now();
      broadcastRoom(code);
      return;
    }

    // 5. DEFINIR E TRAVAR PERSONAGEM DE OUTRO JOGADOR
    if (msg.type === "set_character") {
      const { targetUid, character } = msg;
      if (!targetUid || !room.players[targetUid] || targetUid === actorId) return;
      const player = room.players[targetUid];
      if (player.characterLocked) return;

      const newChar = String(character || "").trim();
      if (!newChar) return;

      player.character = newChar;
      player.characterLocked = true;
      broadcastRoom(code);
      return;
    }

    // 6. MARCAR / DESMARCAR COMO "ACERTOU" (Apenas outro jogador)
    if (msg.type === "toggle_guessed") {
      const { targetUid } = msg;
      if (!targetUid || !room.players[targetUid] || targetUid === actorId) return;
      const player = room.players[targetUid];
      player.score = player.score || 0;

      if (!player.guessed) {
        player.guessed = true;
        player.score += 1;
      } else {
        player.guessed = false;
        player.score = Math.max(0, player.score - 1);
      }
      broadcastRoom(code);
      return;
    }

    // 7. VOLTAR AO LOBBY (Apenas Host)
    if (msg.type === "back_to_lobby") {
      if (actorId !== room.hostId) return;
      room.status = "lobby";
      room.roundStartTime = null;
      broadcastRoom(code);
      return;
    }

    // 8. SAIR DA SALA (Intencional)
    if (msg.type === "leave_room") {
      if (actorId && actorId !== room.hostId && room.players[actorId]) {
        delete room.players[actorId];
        broadcastRoom(code);
      }
      ws.roomCode = null;
    }
  });
});

server.listen(PORT, "0.0.0.0", () => {
  console.log(`Who Am I? WebSocket Server rodando na porta ${PORT}`);
});
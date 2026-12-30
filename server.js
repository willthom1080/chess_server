const { WebSocketServer, WebSocket } = require('ws');

// Railway automatically injects the PORT environment variable
const PORT = process.env.PORT || 8080;
// Every message is a small JSON object; anything bigger closes the connection
const wss = new WebSocketServer({ port: PORT, maxPayload: 4096 });
// code -> { host, guest, version }. The room lasts as long as its host is
// connected; the guest can leave and someone else can join in their place.
const rooms = new Map();
// Unsent bytes we'll hold for one player. Messages to a player who has stopped
// reading (dead wifi, suspended game) pile up in memory until they catch up.
const MAX_BUFFERED = 64 * 1024;

function generateRoomCode() {
    const chars = 'ABCDEFGHJKLMNPQRSTUVWXYZ23456789';
    let code = '';
    for (let i = 0; i < 5; i++) code += chars.charAt(Math.floor(Math.random() * chars.length));
    return code;
}

// Helper to safely send JSON messages without throwing errors if the socket closed
function safeSend(ws, data) {
    if (ws && ws.readyState === WebSocket.OPEN) {
        // Too far behind: drop them, which also tells their opponent
        if (ws.bufferedAmount > MAX_BUFFERED) return ws.terminate();
        ws.send(JSON.stringify(data), (err) => {
            if (err) console.error('Failed to send message:', err.message);
        });
    }
}

// `reason` is for the game to translate; `message` is for builds that don't know it
function sendError(ws, reason, message) {
    safeSend(ws, { type: 'error', reason, message });
}

// Takes the player out of their room (if any) and tells the other player.
// `closed` in player_left means the room is gone, because the host left it.
function leaveRoom(ws) {
    const room = rooms.get(ws.roomCode);
    const code = ws.roomCode;
    ws.roomCode = null;
    if (!room) return;

    if (ws === room.host) {
        rooms.delete(code);
        if (room.guest) room.guest.roomCode = null;
        safeSend(room.guest, { type: 'player_left', closed: true });
    } else {
        room.guest = null;
        safeSend(room.host, { type: 'player_left', closed: false });
    }
}

function heartbeat() {
    this.isAlive = true;
}

wss.on('connection', (ws) => {
    ws.roomCode = null;
    ws.isAlive = true;

    // Keep-alive heartbeat listener
    ws.on('pong', heartbeat);

    // CRITICAL: Catches socket-level errors to prevent the entire server from crashing
    ws.on('error', (err) => {
        console.error('Socket error:', err.message);
    });

    ws.on('message', (message) => {
        let data;
        try { 
            data = JSON.parse(message); 
        } catch (e) { 
            return; // Ignore malformed JSON
        }
        if (data === null || typeof data !== 'object') return;

        switch (data.type) {
            case 'create_room': {
                leaveRoom(ws);
                let code = generateRoomCode();
                while (rooms.has(code)) code = generateRoomCode();
                
                rooms.set(code, { host: ws, guest: null, version: data.version ?? 0 });
                ws.roomCode = code;
                safeSend(ws, { type: 'room_created', code });
                break;
            }

            case 'join_room': {
                leaveRoom(ws);
                const code = String(data.code ?? '').toUpperCase();
                const room = rooms.get(code);

                if (!room) {
                    sendError(ws, 'room_not_found', 'Room not found.');
                    return;
                }
                if (room.guest !== null) {
                    sendError(ws, 'room_full', 'Room is full.');
                    return;
                }
                // Builds that speak different protocols can't play each other.
                // Builds from before versions existed send none, and count as 0.
                if (room.version !== (data.version ?? 0)) {
                    sendError(ws, 'version_mismatch', 'Your game versions do not match.');
                    return;
                }

                room.guest = ws;
                ws.roomCode = code;

                safeSend(ws, { type: 'room_joined', code });
                safeSend(room.host, { type: 'opponent_joined' });
                break;
            }

            case 'leave_room':
                leaveRoom(ws);
                break;

            // Everything the two games say to each other goes in `relay`, which is
            // passed on unread, so new features don't need changes here. The other
            // types are what builds without a lobby use.
            case 'relay':
            case 'game_setup':
            case 'move':
            case 'resign': {
                const room = rooms.get(ws.roomCode);
                if (!room) return;

                const recipient = (ws === room.host) ? room.guest : room.host;
                safeSend(recipient, data);
                break;
            }
        }
    });

    ws.on('close', () => leaveRoom(ws));
});

// Server-level error handler
wss.on('error', (err) => {
    console.error('WebSocket Server error:', err.message);
});

// Ping clients every 30 seconds to clean up dead / AFK dropped connections
const interval = setInterval(() => {
    wss.clients.forEach((ws) => {
        if (ws.isAlive === false) {
            // Socket failed to respond to the previous ping; terminate it
            return ws.terminate();
        }

        ws.isAlive = false;
        ws.ping();
    });
}, 30000);

wss.on('close', () => {
    clearInterval(interval);
});

console.log(`Relay server running on port ${PORT}`);
import express from 'express';
import cors from 'cors';
import http from 'http';
import { Server } from 'socket.io';

// Environment
const PORT = process.env.PORT || 4000;
const ALLOWED_ORIGINS = (process.env.ALLOWED_ORIGINS || '*')
  .split(',')
  .map((s) => s.trim())
  .filter(Boolean);

const app = express();

// Basic middleware
app.use(express.json());
app.use(
  cors({
    origin: (origin, callback) => {
      if (!origin) return callback(null, true);
      if (ALLOWED_ORIGINS.includes('*') || ALLOWED_ORIGINS.includes(origin)) {
        return callback(null, true);
      }
      return callback(new Error(`Origin ${origin} not allowed by CORS`));
    },
    credentials: true,
  })
);

// Health check
app.get('/health', (_req, res) => {
  res.json({ ok: true, uptime: process.uptime() });
});

const server = http.createServer(app);

const io = new Server(server, {
  cors: {
    origin: (origin, callback) => {
      if (!origin) return callback(null, true);
      if (ALLOWED_ORIGINS.includes('*') || ALLOWED_ORIGINS.includes(origin)) {
        return callback(null, true);
      }
      return callback(new Error(`Origin ${origin} not allowed by CORS`));
    },
    credentials: true,
  },
  pingInterval: 20000,
  pingTimeout: 25000,
  perMessageDeflate: {
    threshold: 1024,
  },
});

// In-memory per-match state store (authoritative runtime snapshot)
// This can be persisted to Firestore separately if desired.
const stateByMatch = Object.create(null);

// Optional Firestore (firebase-admin) persistence
let adminDb = null;
const initAdminIfPossible = async () => {
  if (adminDb) return adminDb;
  try {
    // Dynamic import to avoid hard dependency if not installed/configured
    const admin = await import('firebase-admin');
    if (!admin.apps.length) {
      admin.initializeApp();
    }
    adminDb = admin.firestore();
    console.log('[server] firebase-admin initialized');
  } catch (err) {
    console.log('[server] firebase-admin not configured, running without server-side persistence');
  }
  return adminDb;
};

const loadStateFromFirestore = async (matchId) => {
  try {
    const db = await initAdminIfPossible();
    if (!db) return null;
    const snap = await db.collection('matchScoring').doc(String(matchId)).get();
    if (!snap.exists) return null;
    return snap.data();
  } catch (e) {
    console.error('[server] loadStateFromFirestore error', e);
    return null;
  }
};

const persistStateToFirestore = async (matchId) => {
  try {
    const db = await initAdminIfPossible();
    if (!db) return;
    const st = stateByMatch[matchId];
    if (!st) return;
    await db.collection('matchScoring').doc(String(matchId)).set({ ...st, matchId: String(matchId) }, { merge: true });
  } catch (e) {
    console.error('[server] persistStateToFirestore error', e);
  }
};

const ensureMatchState = (matchId) => {
  if (!stateByMatch[matchId]) {
    stateByMatch[matchId] = {
      matchId,
      playerNames: { striker: '', nonStriker: '', bowler: '' },
      matchScore: {
        team1Score: 0,
        team1Wickets: 0,
        team2Score: 0,
        team2Wickets: 0,
        currentOver: 0,
        currentBall: 0,
        totalOvers: 0,
        strikerRuns: 0,
        strikerBalls: 0,
        nonStrikerRuns: 0,
        nonStrikerBalls: 0,
        ballRuns: [],
        boundaries4: 0,
        boundaries6: 0,
      },
      bowlerBallsMap: {},
      bowlerRunsMap: {},
      bowlerWicketsMap: {},
      uiFlags: {},
      currentInning: 1,
      firstInningTarget: null,
      lastUpdated: new Date().toISOString(),
    };
  }
  return stateByMatch[matchId];
};

const updateMatchState = (matchId, partial) => {
  const st = ensureMatchState(matchId);
  // Shallow merge top-level, careful merge for nested maps/scores/flags
  if (partial.playerNames) st.playerNames = { ...st.playerNames, ...partial.playerNames };
  if (partial.matchScore) st.matchScore = { ...st.matchScore, ...partial.matchScore };
  if (partial.bowlerBallsMap) st.bowlerBallsMap = { ...st.bowlerBallsMap, ...partial.bowlerBallsMap };
  if (partial.bowlerRunsMap) st.bowlerRunsMap = { ...st.bowlerRunsMap, ...partial.bowlerRunsMap };
  if (partial.bowlerWicketsMap) st.bowlerWicketsMap = { ...st.bowlerWicketsMap, ...partial.bowlerWicketsMap };
  if (partial.uiFlags) st.uiFlags = { ...st.uiFlags, ...partial.uiFlags };
  if (Object.prototype.hasOwnProperty.call(partial, 'currentInning')) st.currentInning = partial.currentInning;
  if (Object.prototype.hasOwnProperty.call(partial, 'firstInningTarget')) st.firstInningTarget = partial.firstInningTarget;
  if (Object.prototype.hasOwnProperty.call(partial, 'teamPlayers')) st.teamPlayers = partial.teamPlayers;
  st.lastUpdated = new Date().toISOString();
  return st;
};

// Utility: room names
const matchRoom = (matchId) => `match_${matchId}`;
const userRoom = (userId) => `user_${userId}`;

io.on('connection', (socket) => {
  console.log(`[socket] connected: ${socket.id}`);

  // Join rooms
  socket.on('joinMatchRoom', ({ matchId }) => {
    if (!matchId) return;
    const room = matchRoom(matchId);
    socket.join(room);
    console.log(`[socket] ${socket.id} joined room ${room}`);
    // Warm state from Firestore if not present
    (async () => {
      if (!stateByMatch[matchId]) {
        const fsState = await loadStateFromFirestore(matchId);
        if (fsState) updateMatchState(matchId, fsState);
      }
    })();
  });

  // State snapshot on demand
  socket.on('state:request', (payload) => {
    try {
      const matchId = payload?.matchId;
      if (!matchId) return;
      const st = ensureMatchState(matchId);
      // Opportunistically warm from Firestore if empty/default
      (async () => {
        const maybe = await loadStateFromFirestore(matchId);
        if (maybe) Object.assign(st, updateMatchState(matchId, maybe));
        socket.emit('state:snapshot', { matchId, state: stateByMatch[matchId] });
      })();
      const room = matchRoom(matchId);
      console.log(`[state] snapshot scheduled for ${socket.id} room=${room}`);
    } catch (err) {
      console.error('[state:error] request', err);
    }
  });

  socket.on('leaveMatchRoom', ({ matchId }) => {
    if (!matchId) return;
    const room = matchRoom(matchId);
    socket.leave(room);
    console.log(`[socket] ${socket.id} left room ${room}`);
  });

  socket.on('joinUserRoom', ({ userId }) => {
    if (!userId) return;
    const room = userRoom(userId);
    socket.join(room);
    console.log(`[socket] ${socket.id} joined room ${room}`);
  });

  // Core real-time events (broadcast within a match room)
  const relayToMatch = (event) => {
    socket.on(event, (payload) => {
      try {
        const { matchId } = payload || {};
        if (!matchId) return;
        // Update in-memory snapshot for primary events
        if (event === 'score:update' || event === 'matchUpdate' || event === 'tossUpdate' || event === 'default:toggle') {
          updateMatchState(matchId, payload);
          // Fire-and-forget persistence
          persistStateToFirestore(matchId);
        }
        const room = matchRoom(matchId);
        socket.to(room).emit(event, payload);
        // Also echo back to sender to keep UI in sync if needed
        socket.emit(event, { ...payload, __echo: true });
        console.log(`[relay] ${event} -> room=${room}`);
      } catch (err) {
        console.error(`[relay:error] ${event}`, err);
      }
    });
  };

  [
    'tossUpdate',
    'score:update',
    'matchUpdate',
    'opening:show',
    'opening:hide',
    'teamVsTeam:show',
    'teamVsTeam:hide',
    'default:toggle',
    'matchSummary:update',
  ].forEach(relayToMatch);

  // Universal scorecard: send to user room only
  socket.on('sendToUserScorecard', (payload) => {
    try {
      const { userId } = payload || {};
      if (!userId) return;
      const room = userRoom(userId);
      io.to(room).emit('userMatchUpdate', payload);
      console.log(`[relay] userMatchUpdate -> room=${room}`);
    } catch (err) {
      console.error('[relay:error] sendToUserScorecard', err);
    }
  });

  socket.on('disconnect', (reason) => {
    console.log(`[socket] disconnected: ${socket.id} reason=${reason}`);
  });
});

server.listen(PORT, () => {
  console.log(`Realtime server listening on :${PORT}`);
  console.log('Allowed origins:', ALLOWED_ORIGINS.join(', '));
});

const express = require('express');
const http = require('http');
const { Server } = require('socket.io');
const cors = require('cors');
const Redis = require('ioredis');
const { createAdapter } = require('@socket.io/redis-adapter');
const admin = require('firebase-admin');

const app = express();
app.set('trust proxy', 1); // Render proxy ke peeche asli client IP lene ke liye
app.use(cors());
app.use(express.json({ limit: '50kb' }));

// ==========================================
// FIREBASE ADMIN (AUTH + APP CHECK + FCM)
// ==========================================
let firebaseReady = false;
if (process.env.FIREBASE_SERVICE_ACCOUNT) {
  try {
    const serviceAccount = JSON.parse(process.env.FIREBASE_SERVICE_ACCOUNT);
    admin.initializeApp({
      credential: admin.credential.cert(serviceAccount)
    });
    firebaseReady = true;
    console.log('🔔 Firebase Admin Ready (Auth, App Check & Push)');
  } catch (e) {
    console.error('Firebase Admin Init Error:', e.message);
  }
} else {
  console.error('❌ FIREBASE_SERVICE_ACCOUNT env variable missing!');
}

const server = http.createServer(app);

// ==========================================
// 1. CONFIG (SUPABASE, REDIS, SECURITY FLAGS)
// ==========================================
const SUPABASE_URL = (process.env.SUPABASE_URL || "https://pxzofsaallaeezqyofin.supabase.co").replace(/\/+$/, '');
const SUPABASE_ANON_KEY = process.env.SUPABASE_ANON_KEY || "eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9.eyJpc3MiOiJzdXBhYmFzZSIsInJlZiI6InB4em9mc2FhbGxhZWV6cXlvZmluIiwicm9sZSI6ImFub24iLCJpYXQiOjE3OTI2Njk0MDYsImV4cCI6MjEwODI0NTQwNn0.yiPaUkq6GRNK8rB-wYqj9hlZTr7Mp4_6fPCk-Vv-Lgw";
const SUPABASE_SERVICE_ROLE_KEY = process.env.SUPABASE_SERVICE_ROLE_KEY || "";

// REDIS_URL ko strictly Render Environment Variables mein rakhein (code mein hardcode mat karein)
const REDIS_URL = process.env.REDIS_URL;
if (!REDIS_URL) {
  console.error('❌ REDIS_URL environment variable is missing! Add it in Render Dashboard.');
  process.exit(1);
}

// Play Store build + Play Integrity test hone ke baad Render Env mein ENFORCE_APP_CHECK=true kar dein
const ENFORCE_APP_CHECK = process.env.ENFORCE_APP_CHECK === 'true';

const MAX_USERS = parseInt(process.env.MAX_USERS || "500", 10);
const QUEUE_KEY = 'appie:queue';

// ==========================================
// 1B. IN-MEMORY LIVE ACTIVE USERS & RATE LIMITER (ZERO DB COST)
// ==========================================
const activeUsersMap = new Map();
const ACTIVE_TIMEOUT_MS = 90 * 1000;
const MAX_ACTIVE_MAP_SIZE = 50000;

const rateLimitStore = new Map();

function cleanupMemory() {
  const now = Date.now();
  for (const [uid, lastSeen] of activeUsersMap.entries()) {
    if (now - lastSeen > ACTIVE_TIMEOUT_MS) {
      activeUsersMap.delete(uid);
    }
  }
  for (const [key, entry] of rateLimitStore.entries()) {
    if (now > entry.resetAt) {
      rateLimitStore.delete(key);
    }
  }
}

setInterval(cleanupMemory, 60 * 1000);

function createRateLimiter(maxRequests, windowMs) {
  return (req, res, next) => {
    const ip = req.ip || req.socket.remoteAddress || 'unknown';
    const key = `${req.path}:${ip}`;
    const now = Date.now();
    const record = rateLimitStore.get(key);

    if (!record || now > record.resetAt) {
      rateLimitStore.set(key, { count: 1, resetAt: now + windowMs });
      return next();
    }

    if (record.count >= maxRequests) {
      return res.status(429).json({ error: 'Too many requests. Please slow down.' });
    }

    record.count += 1;
    return next();
  };
}

// ==========================================
// 1C. FIREBASE ID TOKEN + APP CHECK VERIFICATION (ZERO DB CALL)
// ==========================================
async function verifyTokens(idToken, appCheckToken) {
  if (!firebaseReady) {
    throw new Error('Auth service unavailable');
  }
  if (!idToken) {
    throw new Error('Missing Firebase ID token');
  }

  // 1. Mod APK / Repacked APK check (jab ENFORCE_APP_CHECK=true ho)
  if (ENFORCE_APP_CHECK) {
    if (!appCheckToken) {
      throw new Error('Missing App Check token');
    }
    await admin.appCheck().verifyToken(appCheckToken);
  }

  // 2. Asli logged-in user verify karo
  const decoded = await admin.auth().verifyIdToken(idToken);
  return decoded.uid;
}

async function verifyRequestAuth(req, res, next) {
  try {
    const authHeader = req.header('Authorization') || '';
    const idToken = authHeader.startsWith('Bearer ') ? authHeader.slice(7).trim() : '';
    const appCheckToken = (req.header('X-Firebase-AppCheck') || '').trim();

    const verifiedUid = await verifyTokens(idToken, appCheckToken);
    req.uid = verifiedUid;
    req.idToken = idToken;
    next();
  } catch (err) {
    return res.status(401).json({ error: 'Unauthorized: ' + err.message });
  }
}

// Supabase RLS compatible headers helper
function getSupabaseHeaders(userIdToken) {
  const bearer = SUPABASE_SERVICE_ROLE_KEY || userIdToken || SUPABASE_ANON_KEY;
  return {
    apikey: SUPABASE_SERVICE_ROLE_KEY || SUPABASE_ANON_KEY,
    Authorization: `Bearer ${bearer}`
  };
}

// ==========================================
// REDIS & SOCKET.IO SETUP
// ==========================================
const redisOptions = {
  tls: { rejectUnauthorized: false },
  maxRetriesPerRequest: null,
  retryStrategy: (times) => Math.min(times * 100, 3000)
};

const pubClient = new Redis(REDIS_URL, redisOptions);
const subClient = pubClient.duplicate();
const redisClient = new Redis(REDIS_URL, redisOptions);

pubClient.on('connect', () => console.log('🔥 Redis Connected'));
pubClient.on('error', (err) => console.error('Redis Pub Error:', err.message));
subClient.on('error', (err) => console.error('Redis Sub Error:', err.message));
redisClient.on('error', (err) => console.error('Redis Client Error:', err.message));

const io = new Server(server, {
  cors: { origin: "*", methods: ["GET", "POST"] },
  transports: ["websocket", "polling"],
  pingTimeout: 10000,
  pingInterval: 5000
});

io.adapter(createAdapter(pubClient, subClient));

// SOCKET.IO HANDSHAKE LOCK (Sirf connection par 1 baar verify hoga -> Zero extra load)
io.use(async (socket, next) => {
  try {
    const auth = socket.handshake.auth || {};
    const headerAuth = socket.handshake.headers?.authorization || '';
    const idToken =
      auth.idToken ||
      (headerAuth.startsWith('Bearer ') ? headerAuth.slice(7).trim() : '');
    const appCheckToken =
      auth.appCheckToken ||
      socket.handshake.headers?.['x-firebase-appcheck'] ||
      '';

    const verifiedUid = await verifyTokens(idToken, appCheckToken);
    socket.verifiedUid = verifiedUid;
    next();
  } catch (err) {
    console.warn(`🚫 Blocked Socket (${socket.id}): ${err.message}`);
    next(new Error('Unauthorized'));
  }
});

// ==========================================
// 2. ATOMIC LUA MATCHMAKING (1ms, ZERO LOCK)
// ==========================================
const MATCH_LUA = `
local queueKey = KEYS[1]
local myId = ARGV[1]
local myUid = ARGV[2]
local myMeta = ARGV[3]

redis.call('SET', 'online:' .. myId, '1', 'EX', 1800)
redis.call('SET', 'uid:' .. myId, myUid, 'EX', 1800)
redis.call('SET', 'meta:' .. myId, myMeta, 'EX', 600)
redis.call('LREM', queueKey, 0, myId)

local skipped = {}
local matchedId = nil
local matchedMeta = nil

while true do
  local candId = redis.call('LPOP', queueKey)
  if not candId then
    break
  end
  if candId ~= myId then
    if redis.call('EXISTS', 'online:' .. candId) == 1 then
      local candUid = redis.call('GET', 'uid:' .. candId) or ''
      local candMeta = redis.call('GET', 'meta:' .. candId)
      if candMeta then
        if myUid ~= '' and candUid ~= '' and myUid == candUid then
          table.insert(skipped, candId)
        else
          matchedId = candId
          matchedMeta = candMeta
          break
        end
      end
    end
  end
end

for i = 1, #skipped do
  redis.call('RPUSH', queueKey, skipped[i])
end

if matchedId then
  redis.call('SET', 'partner:' .. myId, matchedId, 'EX', 3600)
  redis.call('SET', 'partner:' .. matchedId, myId, 'EX', 3600)
  return {matchedId, matchedMeta}
else
  redis.call('RPUSH', queueKey, myId)
  redis.call('EXPIRE', queueKey, 300)
  return nil
end
`;

// ==========================================
// 3. REST APIs
// ==========================================
const publicLimiter = createRateLimiter(60, 60 * 1000);
const strictLimiter = createRateLimiter(30, 60 * 1000);

app.get('/', publicLimiter, (req, res) => {
  cleanupMemory();
  res.json({
    status: 'Appie Live',
    appCheckEnforced: ENFORCE_APP_CHECK,
    activeUsers: activeUsersMap.size,
    socketUsers: io.engine.clientsCount,
    maxUsers: MAX_USERS
  });
});

// App se heartbeat ping lene aur live count return karne ke liye
app.get('/ping', publicLimiter, (req, res) => {
  const uid = String(req.query.uid || '').trim().slice(0, 64);
  if (uid && (activeUsersMap.has(uid) || activeUsersMap.size < MAX_ACTIVE_MAP_SIZE)) {
    activeUsersMap.set(uid, Date.now());
  }
  cleanupMemory();
  res.json({ activeUsers: activeUsersMap.size });
});

// Admin Panel ke liye live count endpoint
app.get('/active-users', publicLimiter, (req, res) => {
  cleanupMemory();
  res.json({ activeUsers: activeUsersMap.size });
});

// Push Notification bhejne ka locked route (Verified User + Rate Limit)
app.post('/send-chat-notification', strictLimiter, verifyRequestAuth, async (req, res) => {
  const { receiverUid, senderName, messageText } = req.body;
  const verifiedSenderUid = req.uid; // Body se spoofed senderUid ignore hoga

  if (!receiverUid || !senderName || !messageText) {
    return res.status(400).json({ error: 'Missing fields' });
  }

  try {
    const safeReceiver = encodeURIComponent(String(receiverUid).trim());
    const response = await fetch(
      `${SUPABASE_URL}/rest/v1/public_profiles?uid=eq.${safeReceiver}&select=fcm_token`,
      { headers: getSupabaseHeaders(req.idToken) }
    );
    const data = await response.json();
    const token = Array.isArray(data) && data[0] ? data[0].fcm_token : '';

    if (!token) {
      return res.json({ success: false, reason: 'No FCM token found' });
    }

    await admin.messaging().send({
      token: token,
      notification: {
        title: String(senderName).slice(0, 40),
        body: String(messageText).slice(0, 180)
      },
      data: {
        senderUid: String(verifiedSenderUid),
        senderName: String(senderName).slice(0, 40)
      },
      android: {
        priority: 'high',
        notification: {
          sound: 'default',
          channelId: 'appie_chat_channel'
        }
      }
    });

    res.json({ success: true });
  } catch (err) {
    console.error('FCM Send Error:', err.message);
    res.status(500).json({ error: err.message });
  }
});

// Profile fallback route (Locked)
app.get('/getProfile', strictLimiter, verifyRequestAuth, async (req, res) => {
  const targetUid = String(req.query.uid || req.uid).trim();
  if (!targetUid) return res.status(400).json({ error: "UID missing" });

  try {
    const safeUid = encodeURIComponent(targetUid);
    const response = await fetch(
      `${SUPABASE_URL}/rest/v1/public_profiles?uid=eq.${safeUid}&select=*`,
      { headers: getSupabaseHeaders(req.idToken) }
    );
    const data = await response.json();
    if (Array.isArray(data) && data.length > 0) res.json(data[0]);
    else res.status(404).json({ error: "Profile not found" });
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});

// EXP update route (Locked — user sirf apna hi EXP update kar sakta hai)
app.post('/updateExp', strictLimiter, verifyRequestAuth, async (req, res) => {
  const verifiedUid = req.uid;
  const parsedExp = parseInt(req.body.newExp, 10);

  if (isNaN(parsedExp) || parsedExp < 0 || parsedExp > 10000000) {
    return res.status(400).json({ error: "Invalid EXP value" });
  }

  try {
    const safeUid = encodeURIComponent(verifiedUid);
    const supaRes = await fetch(`${SUPABASE_URL}/rest/v1/public_profiles?uid=eq.${safeUid}`, {
      method: 'PATCH',
      headers: {
        ...getSupabaseHeaders(req.idToken),
        'Content-Type': 'application/json',
        'Prefer': 'return=minimal'
      },
      body: JSON.stringify({ exp: parsedExp })
    });

    if (!supaRes.ok) {
      return res.status(supaRes.status).json({ error: "Database update failed" });
    }
    res.json({ success: true });
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});

// ==========================================
// 4. PARTNER CLEANUP HELPER
// ==========================================
async function leavePartner(socketId) {
  try {
    await redisClient.lrem(QUEUE_KEY, 0, socketId);
    const partnerId = await redisClient.get(`partner:${socketId}`);
    if (partnerId) {
      await redisClient.del(`partner:${socketId}`, `partner:${partnerId}`);
      io.to(partnerId).emit('strangerDisconnected', { from: socketId });
    }
  } catch (err) {
    console.error('Cleanup error:', err.message);
  }
}

// ==========================================
// 5. SOCKET.IO MATCHMAKING & DIRECT SIGNALING
// ==========================================
io.on('connection', (socket) => {
  if (io.engine.clientsCount > MAX_USERS) {
    socket.emit('serverFull');
    socket.disconnect(true);
    return;
  }

  console.log(`✅ Verified Connected: ${socket.id} [uid:${socket.verifiedUid}] (${io.engine.clientsCount}/${MAX_USERS})`);
  redisClient.set(`online:${socket.id}`, '1', 'EX', 1800);

  socket.on('findStranger', async (profile) => {
    try {
      await leavePartner(socket.id);

      const myProfile = (profile && typeof profile === 'object') ? { ...profile } : {};
      // Verified Firebase UID force karo taaki koi fake UID na bhej sake
      const myUid = socket.verifiedUid;
      myProfile.uid = myUid;

      const result = await redisClient.eval(
        MATCH_LUA,
        1,
        QUEUE_KEY,
        socket.id,
        myUid,
        JSON.stringify(myProfile)
      );

      if (result && result.length === 2) {
        const partnerId = result[0];
        let partnerProfile = {};
        try { partnerProfile = JSON.parse(result[1]); } catch (e) {}

        io.to(partnerId).emit('matchFound', {
          partnerId: socket.id,
          role: 'caller',
          profile: myProfile
        });

        io.to(socket.id).emit('matchFound', {
          partnerId: partnerId,
          role: 'callee',
          profile: partnerProfile
        });

        console.log(`⚡ Match: Caller(${partnerId}) <-> Callee(${socket.id})`);
      } else {
        console.log(`⏳ Waiting: ${socket.id}`);
      }
    } catch (err) {
      console.error('findStranger error:', err.message);
    }
  });

  socket.on('calleeReady', (data) => {
    if (data && data.to) {
      console.log(`📡 calleeReady: ${socket.id} -> ${data.to}`);
      io.to(data.to).emit('calleeReady', { from: socket.id });
    }
  });

  socket.on('webrtcOffer', (data) => {
    if (data && data.to && data.sdp) {
      console.log(`📡 Offer: ${socket.id} -> ${data.to}`);
      io.to(data.to).emit('webrtcOffer', { from: socket.id, sdp: data.sdp });
    }
  });

  socket.on('webrtcAnswer', (data) => {
    if (data && data.to && data.sdp) {
      console.log(`📡 Answer: ${socket.id} -> ${data.to}`);
      io.to(data.to).emit('webrtcAnswer', { from: socket.id, sdp: data.sdp });
    }
  });

  socket.on('iceCandidate', (data) => {
    if (data && data.to && data.candidate) {
      io.to(data.to).emit('iceCandidate', { from: socket.id, candidate: data.candidate });
    }
  });

  socket.on('leaveChat', async () => {
    await leavePartner(socket.id);
  });

  socket.on('disconnect', async () => {
    console.log(`❌ Disconnected: ${socket.id}`);
    await redisClient.del(`online:${socket.id}`, `uid:${socket.id}`, `meta:${socket.id}`);
    await leavePartner(socket.id);
  });
});

const PORT = process.env.PORT || 10000;
server.listen(PORT, () => {
  console.log(`🚀 Appie Server running on port ${PORT} (Max: ${MAX_USERS}, AppCheck: ${ENFORCE_APP_CHECK})`);
});

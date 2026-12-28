const dns = require('dns');
dns.setDefaultResultOrder('ipv4first');

const crypto = require('crypto');
const express = require('express');
const http = require('http');
const { Server } = require('socket.io');
const cors = require('cors');
const mongoose = require('mongoose');
const { initializeApp, cert, getApps } = require('firebase-admin/app');
const { getMessaging } = require('firebase-admin/messaging');
let webPush = null;
try { webPush = require('web-push'); } catch (_) { console.warn('[WebPush] ثبّت الحزمة عبر npm install web-push لتفعيل إشعارات المتصفح.'); }
const app = express();
app.disable('x-powered-by');
app.use((req, res, next) => {
  res.setHeader('X-Content-Type-Options', 'nosniff');
  res.setHeader('Referrer-Policy', 'strict-origin-when-cross-origin');
  res.setHeader('X-Frame-Options', 'SAMEORIGIN');
  next();
});
app.use(cors());
const path = require('path');
app.use(express.static(path.join(__dirname, 'www'), { dotfiles: 'deny' }));
app.use(express.json({ limit: '10mb' }));
app.use(express.urlencoded({ limit: '10mb', extended: true }));

app.get('/api/push/vapid-public-key', (_req, res) => {
  if (!vapidPublicKey || !vapidPrivateKey || !webPush) return res.status(503).json({ ok: false, error: 'Web Push is not configured' });
  res.json({ ok: true, publicKey: vapidPublicKey });
});

app.get('/health', (_req, res) => {
  res.status(200).json({
    ok: true,
    database: mongoose.connection.readyState === 1 ? 'connected' : 'connecting'
  });
});

const server = http.createServer(app);
const io = new Server(server, {
  maxHttpBufferSize: 1e7,
  cors: {
    origin: "*",
    methods: ["GET", "POST"]
  }
});

try {
  let serviceAccount;

  if (process.env.FIREBASE_SERVICE_ACCOUNT) {
    serviceAccount = JSON.parse(process.env.FIREBASE_SERVICE_ACCOUNT);
  } else {
    serviceAccount = require('./serviceAccountKey.json');
  }

  if (!getApps().length) {
    initializeApp({
      credential: cert(serviceAccount)
    });
  }

  console.log('[FCM] تم تهيئة Firebase Admin بنجاح.');
} catch (e) {
  console.error('[FCM] فشلت تهيئة Firebase Admin:', e);
}

const MONGO_URI = process.env.MONGO_URI;

mongoose.connect(MONGO_URI || "mongodb://127.0.0.1:27017/rabatghash")
    .then(() => console.log("تم الاتصال بنجاح بقاعدة البيانات MongoDB"))
    .catch(err => console.error("خطأ في الاتصال بقاعدة البيانات:", err));

const messageSchema = new mongoose.Schema({
    type: { type: String, default: "public" },
    text: String,
    image: String,
    gifUrl: { type: String, default: '', maxlength: 2048 },
    gifSlug: { type: String, default: '', maxlength: 180 },
    audio: String,
    sender: String,
    senderId: String,
    replyTo: { id: String, sender: String, text: String },
    reactions: [{ _id: false, user: String, emoji: String }],
    readBy: { type: [String], default: [] },
    editedAt: Date,
    deletedAt: { type: Date, default: null, index: true },
    deletedBy: { type: String, default: '' },
    updatedAt: { type: Date, default: Date.now },
    createdAt: { type: Date, default: Date.now }
});
// مدة حفظ رسائل الشات: أسبوع واحد.
const MESSAGE_TTL_SECONDS = 7 * 24 * 60 * 60;
const MESSAGE_TTL_MS = MESSAGE_TTL_SECONDS * 1000;
const HISTORY_LIMIT = 500;
messageSchema.index({ createdAt: 1 }, { expireAfterSeconds: MESSAGE_TTL_SECONDS });

const Message = mongoose.model("Message", messageSchema);

// Mongoose لا يعدّل فهرس TTL الموجود مسبقاً، لذلك نستبدل الفهرس القديم (48 ساعة) هنا.
mongoose.connection.once('open', async () => {
  try {
    await Message.init().catch(() => {});
    const ttl = (await Message.collection.indexes()).find(i => i.name === 'createdAt_1');
    if (ttl && ttl.expireAfterSeconds !== MESSAGE_TTL_SECONDS) await Message.collection.dropIndex('createdAt_1');
    await Message.collection.createIndex({ createdAt: 1 }, { expireAfterSeconds: MESSAGE_TTL_SECONDS });
    console.log('[Messages] مدة حفظ الرسائل: 7 أيام.');
  } catch (err) { console.error('[Messages] تعذر تحديث فهرس مدة الحفظ:', err); }
});

const citizenProfileSchema = new mongoose.Schema({
  user: { type: String, required: true, unique: true, index: true },
  avatar: { type: String, default: '', maxlength: 850000 },
  updatedAt: { type: Date, default: Date.now }
});
const CitizenProfile = mongoose.model('CitizenProfile', citizenProfileSchema);

// Community feed: citizen-authored posts, comments, likes and Shura-pinned notices.
const communityPostSchema = new mongoose.Schema({
  author: { type: String, required: true, index: true },
  text: { type: String, default: '', maxlength: 1500 },
  image: { type: String, default: '' },
  gifUrl: { type: String, default: '', maxlength: 2048 },
  gifSlug: { type: String, default: '', maxlength: 180 },
  category: { type: String, enum: ['update', 'question', 'achievement', 'announcement'], default: 'update' },
  poll: {
    options: [{ _id: false, text: { type: String, maxlength: 60 }, votes: { type: [String], default: [] } }],
    closesAt: Date
  },
  likes: { type: [String], default: [] },
  comments: [{
    user: { type: String, required: true },
    text: { type: String, required: true, maxlength: 500 },
    createdAt: { type: Date, default: Date.now },
    replies: [{
      user: { type: String, required: true },
      text: { type: String, required: true, maxlength: 500 },
      createdAt: { type: Date, default: Date.now }
    }]
  }],
  pinned: { type: Boolean, default: false },
  pinnedBy: { type: String, default: '' },
  createdAt: { type: Date, default: Date.now },
  updatedAt: { type: Date, default: Date.now }
});
communityPostSchema.index({ pinned: -1, createdAt: -1 });
const CommunityPost = mongoose.model('CommunityPost', communityPostSchema);

// Accept only original HTTPS media URLs served by KLIPY; never proxy, rewrite, or cache them.
function sanitizeKlipyMediaUrl(value) {
  if (typeof value !== 'string' || value.length > 2048) return '';
  try { const parsed = new URL(value); if (parsed.protocol !== 'https:' || !(parsed.hostname === 'klipy.com' || parsed.hostname.endsWith('.klipy.com'))) return ''; return value; } catch { return ''; }
}


// Community services: expiring stories, calendar events, polls, official documents and inbox.
const storySchema = new mongoose.Schema({
  author: { type: String, required: true, index: true },
  text: { type: String, default: '', maxlength: 500 },
  image: { type: String, default: '' },
  createdAt: { type: Date, default: Date.now },
  expiresAt: { type: Date, required: true, index: { expires: 0 } }
});
const Story = mongoose.model('Story', storySchema);

const calendarEventSchema = new mongoose.Schema({
  title: { type: String, required: true, maxlength: 120 },
  description: { type: String, default: '', maxlength: 1000 },
  startsAt: { type: Date, required: true, index: true },
  createdBy: { type: String, required: true },
  createdAt: { type: Date, default: Date.now }
});
const CalendarEvent = mongoose.model('CalendarEvent', calendarEventSchema);

const communityPollSchema = new mongoose.Schema({
  question: { type: String, required: true, maxlength: 240 },
  options: [{ text: { type: String, required: true, maxlength: 100 }, votes: { type: [String], default: [] } }],
  createdBy: { type: String, required: true },
  closesAt: { type: Date, default: null },
  createdAt: { type: Date, default: Date.now }
});
const CommunityPoll = mongoose.model('CommunityPoll', communityPollSchema);

const officialDocumentSchema = new mongoose.Schema({
  title: { type: String, required: true, maxlength: 160 },
  description: { type: String, default: '', maxlength: 1000 },
  category: { type: String, enum: ['constitution','law','decree','other'], default: 'other' },
  url: { type: String, default: '', maxlength: 2000 },
  createdBy: { type: String, required: true },
  createdAt: { type: Date, default: Date.now },
  updatedAt: { type: Date, default: Date.now }
});
const OfficialDocument = mongoose.model('OfficialDocument', officialDocumentSchema);

const inboxNotificationSchema = new mongoose.Schema({
  recipient: { type: String, required: true, index: true },
  actor: { type: String, default: '' },
  type: { type: String, default: 'notice' },
  message: { type: String, required: true, maxlength: 300 },
  targetId: { type: String, default: '' },
  readAt: { type: Date, default: null },
  createdAt: { type: Date, default: Date.now, index: true },
  expiresAt: { type: Date, default: () => new Date(Date.now() + 48 * 60 * 60 * 1000) }
});
inboxNotificationSchema.index({ expiresAt: 1 }, { expireAfterSeconds: 0 });
const InboxNotification = mongoose.model('InboxNotification', inboxNotificationSchema);

async function createInboxNotification(recipient, actor, type, message, targetId = '') {
  const user = String(recipient || '').trim().toLowerCase();
  const by = String(actor || '').trim().toLowerCase();
  if (!validCitizen(user) || user === by) return;
  try {
    const item = await InboxNotification.create({ recipient: user, actor: by, type, message: String(message || '').slice(0,300), targetId: String(targetId || '') });
    io.to('citizen:' + user).emit('inbox_new', item.toObject());
  } catch (err) { console.error('[Inbox] create error:', err); }
}

const gameStateSchema = new mongoose.Schema({
    key: { type: String, unique: true },
    data: mongoose.Schema.Types.Mixed
});
const GameState = mongoose.model("GameState", gameStateSchema);
const citizenSessionSchema = new mongoose.Schema({
  tokenHash: {
    type: String,
    unique: true,
    required: true
  },
  citizen: {
    type: String,
    required: true
  },
  expiresAt: {
    type: Date,
    required: true,
    expires: 0
  }
});

const CitizenSession = mongoose.model(
  'CitizenSession',
  citizenSessionSchema
);

const hashSession = token =>
  crypto.createHash('sha256').update(token).digest('hex');
let pollVotes = { opt1: 0, opt2: 0 };

// Player-based leaderboards. Scores are accepted only from authenticated citizen sockets.
let playerLeaderboard = { games: {}, weekly: {}, daily: {} };
const allowedGameScores = { clicker: 1000, bird: 10000, dino: 10000, memory: 3600, sequence: 1000, math: 1000 };
const scoreSubmitCooldown = new Map();
const weekKey = (date = new Date()) => {
  const d = new Date(Date.UTC(date.getUTCFullYear(), date.getUTCMonth(), date.getUTCDate()));
  const day = d.getUTCDay() || 7; d.setUTCDate(d.getUTCDate() + 4 - day);
  const yearStart = new Date(Date.UTC(d.getUTCFullYear(), 0, 1));
  return `${d.getUTCFullYear()}-W${String(Math.ceil((((d - yearStart) / 86400000) + 1) / 7)).padStart(2, '0')}`;
};
async function savePlayerLeaderboard() {
  try {
    await GameState.findOneAndUpdate(
      { key: 'playerLeaderboardV2' },
      { data: playerLeaderboard },
      { upsert: true, new: true }
    );
    return true;
  } catch (err) {
    console.error('[Leaderboard] تعذر حفظ نتائج اللاعبين:', err);
    return false;
  }
}
function buildLeaderboardSnapshot() {
  const games = {};
  for (const [game, scores] of Object.entries(playerLeaderboard.games || {})) {
    games[game] = [...(Array.isArray(scores) ? scores : [])].sort((a,b) => game === 'memory' ? a.score-b.score : b.score-a.score).slice(0, 50).map(row => ({...row, user:row.name, name:citizensDB[row.name]?.name || row.name}));
  }
  const weekly = Object.entries(playerLeaderboard.weekly?.[weekKey()] || {}).map(([user, games]) => ({ user, name: citizensDB[user]?.name || user, score: Object.values(games || {}).reduce((sum, n) => sum + Number(n || 0), 0) }))
    .sort((a,b) => b.score-a.score).slice(0, 50);
  const daily = Object.entries(playerLeaderboard.daily?.[utcDay()] || {}).map(([user, score]) => ({ user, name: citizensDB[user]?.name || user, score: Number(score || 0) })).sort((a,b) => b.score-a.score).slice(0, 50);
  return { games, weekly, daily, week: weekKey(), day: utcDay() };
}

let streakData = { count: 0, lastActiveDay: null, trackingDay: null, participants: [], todayParticipants: [] };
const utcDay = (date = new Date()) => date.toISOString().slice(0, 10);
const dayBefore = (day) => new Date(Date.parse(day + 'T00:00:00Z') - 86400000).toISOString().slice(0, 10);
function refreshStreakDay() {
  const today = utcDay();
  if (streakData.lastActiveDay && streakData.lastActiveDay !== today && streakData.lastActiveDay !== dayBefore(today)) {
    streakData.count = 0;
    streakData.participants = [];
    streakData.lastActiveDay = null;
  }
  if (streakData.trackingDay !== today) {
    streakData.trackingDay = today;
    streakData.todayParticipants = [];
    streakData.participants = [];
  }
}
async function recordStreakMessage(data) {
  if ((data.type || 'public') !== 'public') return;
  refreshStreakDay();
  const today = utcDay();
  const sender = String(data.sender || '').trim().toLowerCase();
  if (!sender) return;
  if (streakData.trackingDay !== today) {
    streakData.trackingDay = today;
    streakData.todayParticipants = [];
  }
  if (!streakData.todayParticipants.includes(sender)) streakData.todayParticipants.push(sender);
  if (streakData.todayParticipants.length >= 2 && streakData.lastActiveDay !== today) {
    streakData.count = streakData.lastActiveDay === dayBefore(today) ? streakData.count + 1 : 1;
    streakData.lastActiveDay = today;
  }
  streakData.participants = [...streakData.todayParticipants];
  await saveStreakToDB();
  io.emit('update_streak_state', streakData);
}

async function loadPersistentState() {
  try {
    const savedPlayerLb = await GameState.findOne({ key: 'playerLeaderboardV2' });
    if (savedPlayerLb?.data) playerLeaderboard = { games: {}, weekly: {}, daily: {}, ...savedPlayerLb.data };

    const savedStreak = await GameState.findOne({ key: 'streakData' });
    if (savedStreak) streakData = { count: 0, lastActiveDay: null, trackingDay: null, participants: [], todayParticipants: [], ...savedStreak.data };
    refreshStreakDay();
  } catch (e) {
    console.error("خطأ في استرجاع الحالة الثابتة:", e);
  }
}
loadPersistentState();

async function saveStreakToDB() {
  try {
    await GameState.findOneAndUpdate(
      { key: 'streakData' },
      { data: streakData },
      { upsert: true, new: true }
    );
  } catch (e) {
    console.error("خطأ في حفظ الستريك:", e);
  }
}

let citizensDB = {
  "baybars": {
    name: "بيبرس 👑",
    title: "ملك المملكة الربطخشاوية والمؤسس الحديث",
    origin: "سوريا 🇸🇾",
    loc: "سوريا 🇸🇾",
    year: "المؤسس",
    badges: ["👑 المؤسس والملك", "🏛️ قائد الشورى", "⚡ رأس الهرم"],
    bio: "مؤسس المجموعة الحديثة ومديرها العام، القائد الذي أرسى دعائم المملكة الربطخشاوية وقاد تنظيمها وإدارتها.",
    rep: 250
  },
  "marwan": {
    name: "مروان 🛡️",
    title: "وزير الداخلية الربطخشاوي",
    origin: "السودان 🇸🇩",
    loc: "مصر 🇪🇬",
    year: "2023",
    badges: ["🛡️ صخرة الثبات", "⚔️ قاهر الرواشنة", "🏛️ عضو شورى"],
    bio: "أحد أركان المملكة وأكثر الأعضاء ثباتاً وصموداً أمام موجات التقلبات والهجر. صاحب الدور المباشر والحاسم في تحقيق النصر الإستراتيجي ضد مجموعة الرواشنة.",
    rep: 210
  },
  "tareq": {
    name: "طارق 👁️",
    title: "وزير الدفاع وعرّاب الاستخبارات",
    origin: "سوريا 🇸🇾",
    loc: "سوريا 🇸🇾",
    year: "2023 (متخفي)",
    badges: ["👁️ ثعلب الاستخبارات", "⚔️ حاسم الحروب", "🏛️ عضو شورى"],
    bio: "عضو استخباراتي عمل في الخفاء، كشف عن هويته من جديد ليقود الدفاع. يعتبر الورقة الرابحة والعامل الرئيسي المشترك في كسب وحسم جميع حروب المملكة التاريخية.",
    rep: 195
  },
  "abdulrahman": {
    name: "عبدالرحمن ⚔️",
    title: "مشرف في مجلس الشورى",
    origin: "اليمن 🇾🇪",
    loc: "السعودية 🇸🇦",
    year: "2023",
    badges: ["⚔️ بطل الحرب الأولى", "📜 مخضرم الشورى", "🏛️ عضو شورى"],
    bio: "من قدامى الأعضاء ومؤسسي الهيبة. لعب دوراً جوهرياً ومحورياً في انتصار المملكة خلال الحرب الربطخشاوية الأولى.",
    rep: 180
  },
  "mohammed khatteb": {
    name: "محمد خطيب 📜",
    title: "مواطن مخضرم ورمز الذكريات",
    origin: "فلسطين 🇵🇸",
    loc: "فلسطين 🇵🇸",
    year: "2023",
    badges: ["📜 رفيق الذكريات", "🌟 الجيل الذهبي"],
    bio: "عضو قديم وصادق من الرعيل الأول، صنعت معه أجمل ذكريات المملكة التاريخية، والداعي الرسمي لأعضاء من الجيل الجديد.",
    rep: 140
  },
  "shehab": {
    name: "شهاب 🔄",
    title: "المواطن العائد للديار",
    origin: "الجزائر 🇩🇿",
    loc: "الجزائر 🇩🇿",
    year: "عائد حديثاً",
    badges: ["🔄 العائد إلى الديار", "🛡️ وفيّ المملكة"],
    bio: "عضو سابق قديم غادر صفوف المملكة لفترة، ثم عاد من جديد ليكمل مسيرته بين إخوانه المواطنين.",
    rep: 110
  },
  "ziyad": {
    name: "زياد 🤝",
    title: "مواطن ربطخشاوي",
    origin: "السودان 🇸🇩",
    loc: "مصر 🇪🇬",
    year: "2024",
    badges: ["🤝 واسطة ملكية", "🌟 أخ الوزير"],
    bio: "عضو قديم انضم للمملكة عام 2024، شقيق وزير الداخلية مروان. دخل بدعم وواسطة مباشرة من أخيه الوزير!",
    rep: 95
  },
  "mohammed alg": {
    name: "محمد الجرادي ✨",
    title: "مواطن ربطخشاوي جديد",
    origin: "الجزائر 🇩🇿",
    loc: "الجزائر 🇩🇿",
    year: "2026",
    badges: ["✨ العهد الجديد", "📩 سفير خطيب"],
    bio: "أحدث انضمام للمملكة في عام 2026، دخل الديار برعاية ودعوة شخصية من العضو المخضرم محمد خطيب الفلسطيني.",
    rep: 80
  },
        "moaz": {
        name: "معاذ 🦅",
        title: "قائد الرواشنة السابق والعائد التائب",
        origin: "السعودية 🇸🇦",
        loc: "السعودية 🇸🇦",
        year: "2024 (وعاد في 2026)",
        badges: ["🦅 زعيم الرواشنة الأسبق", "🔙 التائب العائد", "⚡ الخصم اللدود سابقاً"],
        bio: "انضم للمملكة عام 2024 ثم انشق لاحقاً وأسس جماعة «الرواشنة» المنافسة وقاد ضدنا أعتى الحروب كأحد أكبر أعداء المملكة، قبل أن يراجع موقفه ويعود تائباً ومستغفراً إلى أسوار المملكة الربطخشاوية في عام 2026.",
        rep: 195
        },
       "abdulaziz": {
        name: "عبدالعزيز دارك 🌑",
        title: "المواطن الصلب وحصن المملكة الحصين",
        origin: "السعودية 🇸🇦",
        loc: "السعودية 🇸🇦",
        year: "2024 (وعاد في 2026)",
        badges: ["🌑 راكون الأسوار", "🛡️ الفخور الصنديد", "⚔️ مواطن المملكة العتيد"],
        bio: "أحد الأعمدة الأساسية والأركان الرصينة في صفوف المملكة سابقا. عُرف بشجاعته الفائقة ودفاعه المستميت وفخره الدائم براية الربطخشاوية. عاد حديثاً في عام 2026 ليأخذ مكانه الطبيعي بين إخوانه كدرع حصين وسند لا يُشق له غبار.",
        rep: 220
        }
};

let citizenCredentials = {};
try { 
  if (process.env.CITIZEN_CREDENTIALS_JSON) {
    citizenCredentials = JSON.parse(process.env.CITIZEN_CREDENTIALS_JSON); 
  } 
} catch (e) { 
  console.error('Invalid CITIZEN_CREDENTIALS_JSON'); 
}
const privateRoom = (a, b) => 'dm:' + [a, b].sort().join(':');
function sanitizeReply(reply) {
  if (!reply || typeof reply !== 'object' || typeof reply.text !== 'string') return undefined;
  return {
    id: String(reply.id || '').slice(0, 64),
    sender: String(reply.sender || '').slice(0, 100),
    text: String(reply.text).slice(0, 500)
  };
}

const validCitizen = (name) => Object.prototype.hasOwnProperty.call(citizenCredentials, name);
const configuredShuraCitizens = String(process.env.SHURA_CITIZENS || '')
  .split(',').map(name => name.trim().toLowerCase()).filter(Boolean);
const canAccessShura = citizen =>
  !!citizen && configuredShuraCitizens.length > 0 && configuredShuraCitizens.includes(String(citizen).toLowerCase());

// Web Push (Safari/iOS Home Screen web apps and supported desktop/mobile browsers).
const vapidPublicKey = String(process.env.VAPID_PUBLIC_KEY || '').trim();
const vapidPrivateKey = String(process.env.VAPID_PRIVATE_KEY || '').trim();
const vapidSubject = String(process.env.VAPID_SUBJECT || 'mailto:admin@example.com').trim();
if (webPush && vapidPublicKey && vapidPrivateKey) {
  try { webPush.setVapidDetails(vapidSubject, vapidPublicKey, vapidPrivateKey); console.log('[WebPush] VAPID configured.'); }
  catch (err) { console.error('[WebPush] VAPID configuration error:', err.message); }
}

const webPushSchema = new mongoose.Schema({
  endpoint: { type: String, unique: true, required: true },
  keys: { p256dh: String, auth: String },
  user: { type: String, required: true, index: true },
  updatedAt: { type: Date, default: Date.now }
});
const WebPushSubscription = mongoose.model('WebPushSubscription', webPushSchema);


const fcmTokenSchema = new mongoose.Schema({
    token: { type: String, unique: true, required: true },
    user: String,
    updatedAt: { type: Date, default: Date.now }
});
const FcmToken = mongoose.model("FcmToken", fcmTokenSchema);

// المحادثات التي أوقف المواطن إشعاراتها (على مستوى الحساب، لكل أجهزته).
const chatMuteSchema = new mongoose.Schema({
  user: { type: String, required: true },
  room: { type: String, required: true },
  updatedAt: { type: Date, default: Date.now }
});
chatMuteSchema.index({ user: 1, room: 1 }, { unique: true });
const ChatMute = mongoose.model('ChatMute', chatMuteSchema);

async function withoutMuted(users, room) {
  try {
    const rows = await ChatMute.find({ room, user: { $in: users } }).select('user').lean();
    const muted = new Set(rows.map(r => r.user));
    return users.filter(user => !muted.has(user));
  } catch (err) {
    console.error('[Mute] lookup error:', err);
    return users; // عند تعذر القراءة نرسل الإشعار بدل أن نضيعه
  }
}

async function sendWebPushToUsers(users, payload) {
  if (!webPush || !vapidPublicKey || !vapidPrivateKey) return;
  const eligible = [...new Set((users || []).map(x => String(x || '').trim().toLowerCase()).filter(x => validCitizen(x)))];
  if (!eligible.length) return;
  const docs = await WebPushSubscription.find({ user: { $in: eligible } }).lean();
  const expired = [];
  await Promise.all(docs.map(async doc => {
    try {
      await webPush.sendNotification({ endpoint: doc.endpoint, keys: doc.keys }, JSON.stringify(payload), { TTL: 60 * 60 });
    } catch (err) {
      if (err.statusCode === 404 || err.statusCode === 410) expired.push(doc.endpoint);
      else console.error('[WebPush] delivery error:', err.statusCode || '', err.message || err);
    }
  }));
  if (expired.length) await WebPushSubscription.deleteMany({ endpoint: { $in: expired } });
}

// صورة المرسل في الإشعار: FCM يحتاج رابط HTTPS وليس بيانات base64.
const PUBLIC_URL = String(process.env.PUBLIC_URL || '').trim().replace(/\/+$/, '');
app.get('/avatar/:user', async (req, res) => {
  try {
    const row = await CitizenProfile.findOne({ user: String(req.params.user).toLowerCase() }).lean();
    const match = /^data:(image\/(?:webp|jpeg));base64,(.+)$/.exec(row?.avatar || '');
    if (!match) return res.sendStatus(404);
    res.set('Cache-Control', 'public, max-age=86400').type(match[1]).send(Buffer.from(match[2], 'base64'));
  } catch (err) { console.error('[Avatar]', err); res.sendStatus(500); }
});
async function senderImageUrl(user) {
  if (!PUBLIC_URL) return '';
  try {
    const row = await CitizenProfile.findOne({ user }).select('avatar updatedAt').lean();
    return row?.avatar ? `${PUBLIC_URL}/avatar/${encodeURIComponent(user)}?v=${new Date(row.updatedAt).getTime()}` : '';
  } catch (_) { return ''; }
}

// FCM + Web Push delivery. Only authenticated citizens can ever be recipients.
async function sendChatPush({ sender, recipient = null, text = '', image = '', chatType = 'public' }) {
  const senderId = String(sender || '').trim().toLowerCase();
  let recipients = [];
  if (chatType === 'private') {
    const target = String(recipient || '').trim().toLowerCase();
    if (validCitizen(target) && target !== senderId) recipients = [target];
  } else if (chatType === 'shura') {
    recipients = configuredShuraCitizens.filter(user => validCitizen(user) && user !== senderId);
  } else if (chatType === 'public') {
    recipients = Object.keys(citizenCredentials).filter(user => user !== senderId);
  }
  if (!recipients.length) return;
  const room = chatType === 'private' ? privateRoom(senderId, recipients[0]) : chatType;
  recipients = await withoutMuted(recipients, room);
  if (!recipients.length) return;

  const title = chatType === 'private' ? `رسالة خاصة من ${sender}` : chatType === 'shura' ? `رسالة في مجلس الشورى من ${sender}` : `رسالة جديدة من ${sender} 👑`;
  const body = image === 'audio' ? '🎙️ أرسل رسالة صوتية' : (image ? '📷 أرسل صورة جديدة' : String(text || 'رسالة جديدة').slice(0, 180));
  const imageUrl = await senderImageUrl(senderId);
  const pushPayload = { title, body, url: '/', chatType, ...(imageUrl && { icon: imageUrl }) };
  sendWebPushToUsers(recipients, pushPayload).catch(err => console.error('[WebPush] send error:', err));

  if (!getApps().length) {
    console.warn('[FCM] Firebase Admin is not initialized; Web Push was still attempted.');
    return;
  }
  const docs = await FcmToken.find({ user: { $in: recipients } }).lean();
  const uniqueTokens = [...new Set(docs.map(d => d.token).filter(Boolean))];
  if (!uniqueTokens.length) return;
  for (let offset = 0; offset < uniqueTokens.length; offset += 500) {
    const tokens = uniqueTokens.slice(offset, offset + 500);
    try {
      const response = await getMessaging().sendEachForMulticast({
        tokens,
        notification: { title, body, ...(imageUrl && { imageUrl }) },
        data: { chatType },
        android: { priority: 'high', notification: { sound: 'default', ...(imageUrl && { imageUrl }) } },
        ...(imageUrl && { apns: { payload: { aps: { 'mutable-content': 1 } }, fcmOptions: { imageUrl } } })
      });
      console.log(`[FCM] ${chatType}: success=${response.successCount} failure=${response.failureCount}`);
      const invalid = [];
      response.responses.forEach((item, i) => {
        if (item.success) return;
        const code = item.error?.code || 'unknown';
        if (['messaging/registration-token-not-registered', 'messaging/invalid-registration-token'].includes(code)) invalid.push(tokens[i]);
        else console.error(`[FCM] token failure: ${code} - ${item.error?.message || ''}`);
      });
      if (invalid.length) await FcmToken.deleteMany({ token: { $in: invalid } });
    } catch (err) { console.error('[FCM] delivery error:', err); }
  }
}

// اسم المواطن المسجل على هذا الاتصال (أو نص فارغ).
const citizenOf = socket => String(socket.data.citizen || '').trim().toLowerCase();

// استعادة الدخول من رمز الجلسة قبل استقبال أي حدث (يمنع "سجّل الدخول" بعد إعادة الاتصال).
io.use(async (socket, next) => {
  const token = String(socket.handshake.auth?.token || '');
  if (token && token.length <= 256) {
    try {
      const session = await CitizenSession.findOne({ tokenHash: hashSession(token), expiresAt: { $gt: new Date() } }).lean();
      if (session && validCitizen(session.citizen)) socket.data.citizen = session.citizen;
    } catch (err) { console.error('[Session] restore error:', err); }
  }
  next();
});

io.on('connection', (socket) => {
  const restored = citizenOf(socket);
  if (restored) {
    socket.join('citizens');
    socket.join('citizen:' + restored);
    if (canAccessShura(restored)) socket.join('shura');
  }
  socket.on('profiles_fetch', async (_payload, ack) => {
    if(typeof ack!=='function')return;
    try { const rows=await CitizenProfile.find({}).select('user avatar -_id').lean(); const profiles={}; rows.forEach(row=>{profiles[row.user]={avatar:row.avatar||''};}); ack({ok:true,profiles}); }
    catch(err){console.error('[Profiles] fetch:',err);ack({ok:false,error:'تعذر تحميل الصور الشخصية'});}
  });
  socket.on('profile_avatar_update', async (payload, ack) => {
    const user=citizenOf(socket);
    if(!user||!validCitizen(user))return typeof ack==='function'&&ack({ok:false,error:'سجّل الدخول كمواطن أولاً'});
    const avatar=typeof payload?.avatar==='string'?payload.avatar:'';
    if(avatar && (!/^data:image\/(webp|jpeg);base64,/.test(avatar)||avatar.length>850000))return typeof ack==='function'&&ack({ok:false,error:'الصورة غير صالحة أو حجمها كبير'});
    try { await CitizenProfile.findOneAndUpdate({user},{user,avatar,updatedAt:new Date()},{upsert:true,new:true}); io.emit('profile_updated',{user,avatar}); if(typeof ack==='function')ack({ok:true}); }
    catch(err){console.error('[Profiles] update:',err);if(typeof ack==='function')ack({ok:false,error:'تعذر حفظ الصورة الشخصية'});}
  });

    // ----- Community feed -----
    socket.on('feed_fetch', async (_payload, ack) => {
      if (typeof ack !== 'function') return;
      try {
        const offset = Number.isInteger(Number(_payload?.offset)) ? Math.max(0, Math.min(5000, Number(_payload.offset))) : 0;
        const since = _payload?.since ? new Date(_payload.since) : null;
        const validSince = since && Number.isFinite(since.getTime()) ? since : null;
        const filter = validSince ? { createdAt: { $gt: validSince } } : {};
        const posts = await CommunityPost.find(filter).sort({ pinned: -1, createdAt: -1 }).skip(validSince ? 0 : offset).limit(20).lean();
        ack({ ok: true, posts, hasMore: posts.length === 20, offset: validSince ? 0 : offset, incremental: !!validSince });
      } catch (err) {
        console.error('[Feed] fetch error:', err);
        ack({ ok: false, error: 'تعذر تحميل منشورات المجتمع' });
      }
    });

    socket.on('feed_create', async (payload, ack) => {
      const user = citizenOf(socket);
      const fail = error => { if (typeof ack === 'function') ack({ ok: false, error }); };
      if (!user || !validCitizen(user)) return fail('سجّل الدخول كمواطن لنشر مشاركة');
      const now = Date.now();
      if (now - Number(socket.data.feedLastPostAt || 0) < 12000) return fail('انتظر قليلاً قبل نشر مشاركة جديدة');
      const text = typeof payload?.text === 'string' ? payload.text.trim().slice(0, 1500) : '';
      const image = typeof payload?.image === 'string' && /^data:image\/(png|jpeg|webp);base64,/.test(payload.image) && payload.image.length <= 850000 ? payload.image : '';
      const gifUrl = sanitizeKlipyMediaUrl(payload?.gifUrl);
      const gifSlug = typeof payload?.gifSlug === 'string' ? payload.gifSlug.slice(0, 180) : '';
      const category = ['update', 'question', 'achievement', 'announcement'].includes(payload?.category) ? payload.category : 'update';
      if (!text && !image && !gifUrl) return fail('اكتب نصاً أو أرفق صورة أو GIF قبل النشر');
      if (payload?.image && !image) return fail('الصورة غير مدعومة أو حجمها كبير');
      if (payload?.gifUrl && !gifUrl) return fail('رابط GIF غير صالح');
      let poll;
      if (payload?.poll) {
        const options = (Array.isArray(payload.poll.options) ? payload.poll.options : []).map(x => String(x || '').trim().slice(0, 60)).filter(Boolean).slice(0, 4);
        const days = [1, 3, 7].includes(payload.poll.days) ? payload.poll.days : 1;
        if (!text || options.length < 2) return fail('اكتب سؤال التصويت وخيارين على الأقل');
        poll = { options: options.map(t => ({ text: t, votes: [] })), closesAt: new Date(now + days * 86400000) };
      }
      try {
        socket.data.feedLastPostAt = now;
        const post = await new CommunityPost({ poll, author: user, text, image, gifUrl, gifSlug, category, createdAt: new Date(), updatedAt: new Date() }).save();
        const data = post.toObject();
        io.emit('feed_post_created', data);
        if (typeof ack === 'function') ack({ ok: true, post: data });
      } catch (err) {
        console.error('[Feed] create error:', err);
        fail('تعذر نشر المشاركة حالياً');
      }
    });

    socket.on('feed_poll_vote', async (payload, ack) => {
      const user = citizenOf(socket);
      const fail = error => { if (typeof ack === 'function') ack({ ok: false, error }); };
      if (!user || !validCitizen(user)) return fail('سجّل الدخول للتصويت');
      const id = String(payload?.postId || ''), index = Number(payload?.optionIndex);
      if (!mongoose.isValidObjectId(id) || !Number.isInteger(index) || index < 0 || index > 3) return fail('الخيار غير صالح');
      try {
        // تحديث ذري: صوت واحد لكل مواطن.
        const post = await CommunityPost.findOneAndUpdate(
          { _id: id, [`poll.options.${index}`]: { $exists: true }, 'poll.closesAt': { $gt: new Date() }, 'poll.options.votes': { $ne: user } },
          { $addToSet: { [`poll.options.${index}.votes`]: user }, $set: { updatedAt: new Date() } },
          { new: true }
        ).lean();
        if (!post) return fail('سبق وصوّت أو انتهى التصويت');
        delete post.image;
        io.emit('feed_post_updated', post);
        if (typeof ack === 'function') ack({ ok: true });
      } catch (err) { console.error('[Feed] poll vote:', err); fail('تعذر تسجيل التصويت'); }
    });

    socket.on('feed_like', async (payload, ack) => {
      const user = citizenOf(socket);
      const fail = error => { if (typeof ack === 'function') ack({ ok: false, error }); };
      if (!user || !validCitizen(user)) return fail('سجّل الدخول كمواطن للتفاعل مع المنشورات');
      if (!mongoose.isValidObjectId(String(payload?.postId || ''))) return fail('المشاركة غير موجودة');
      try {
        const post = await CommunityPost.findById(payload.postId);
        if (!post) return fail('المشاركة غير موجودة');
        const alreadyLiked = (post.likes || []).includes(user);
        post.likes = alreadyLiked ? post.likes.filter(name => name !== user) : [...post.likes, user];
        post.updatedAt = new Date();
        await post.save();
        const data = post.toObject();
        const update = { ...data };
        delete update.image;
        io.emit('feed_post_updated', update);
        await createInboxNotification(post.author, user, 'like', `${user} تفاعل مع منشورك`, String(post._id));
        if (typeof ack === 'function') ack({ ok: true });
      } catch (err) { console.error('[Feed] like error:', err); fail('تعذر تحديث الإعجاب'); }
    });

    socket.on('feed_comment', async (payload, ack) => {
      const user = citizenOf(socket);
      const fail = error => { if (typeof ack === 'function') ack({ ok: false, error }); };
      if (!user || !validCitizen(user)) return fail('سجّل الدخول كمواطن لإضافة تعليق');
      const text = typeof payload?.text === 'string' ? payload.text.trim().slice(0, 500) : '';
      if (!text) return fail('اكتب التعليق أولاً');
      if (!mongoose.isValidObjectId(String(payload?.postId || ''))) return fail('المشاركة غير موجودة');
      const now = Date.now();
      if (now - Number(socket.data.feedLastCommentAt || 0) < 2500) return fail('تمهّل قليلاً قبل إرسال تعليق آخر');
      try {
        const post = await CommunityPost.findById(payload.postId);
        if (!post) return fail('المشاركة غير موجودة');
        if ((post.comments || []).length >= 200) return fail('وصلت هذه المشاركة إلى الحد الأقصى من التعليقات');
        socket.data.feedLastCommentAt = now;
        post.comments.push({ user, text, createdAt: new Date() });
        post.updatedAt = new Date();
        await post.save();
        const data = post.toObject();
        const update = { ...data };
        delete update.image;
        io.emit('feed_post_updated', update);
        await createInboxNotification(post.author, user, 'comment', `${user} علّق على منشورك: ${text.slice(0,120)}`, String(post._id));
        if (typeof ack === 'function') ack({ ok: true });
      } catch (err) { console.error('[Feed] comment error:', err); fail('تعذر إضافة التعليق'); }
    });

    // ----- الردود وحذف التعليقات -----
    const editComments = (event, change) => socket.on(event, async (payload, ack) => {
      const user = citizenOf(socket);
      const fail = error => { if (typeof ack === 'function') ack({ ok: false, error }); };
      if (!user || !validCitizen(user)) return fail('سجّل الدخول أولاً');
      if (!mongoose.isValidObjectId(String(payload?.postId || ''))) return fail('المشاركة غير موجودة');
      try {
        const post = await CommunityPost.findById(payload.postId);
        if (!post) return fail('المشاركة غير موجودة');
        const comment = post.comments.id(String(payload?.commentId || ''));
        if (!comment) return fail('التعليق غير موجود');
        const error = change(comment, payload, user);
        if (error) return fail(error);
        post.updatedAt = new Date();
        await post.save();
        const update = post.toObject();
        delete update.image;
        io.emit('feed_post_updated', update);
        if (typeof ack === 'function') ack({ ok: true });
      } catch (err) { console.error(`[Feed] ${event}:`, err); fail('تعذر تنفيذ العملية'); }
    });
    editComments('feed_comment_reply', (comment, payload, user) => {
      const text = typeof payload?.text === 'string' ? payload.text.trim().slice(0, 500) : '';
      if (!text) return 'اكتب الرد أولاً';
      if (comment.replies.length >= 100) return 'وصلت الردود إلى الحد الأقصى';
      comment.replies.push({ user, text });
    });
    editComments('feed_comment_reply_delete', (comment, payload, user) => {
      const reply = comment.replies.id(String(payload?.replyId || ''));
      if (!reply) return 'الرد غير موجود';
      if (reply.user !== user && !canAccessShura(user)) return 'لا تملك صلاحية حذف هذا الرد';
      reply.deleteOne();
    });
    editComments('feed_comment_delete', (comment, payload, user) => {
      if (comment.user !== user && !canAccessShura(user)) return 'لا تملك صلاحية حذف هذا التعليق';
      comment.deleteOne();
    });

    socket.on('feed_delete', async (payload, ack) => {
      const user = citizenOf(socket);
      const fail = error => { if (typeof ack === 'function') ack({ ok: false, error }); };
      if (!user || !validCitizen(user)) return fail('سجّل الدخول أولاً');
      if (!mongoose.isValidObjectId(String(payload?.postId || ''))) return fail('المشاركة غير موجودة');
      try {
        const post = await CommunityPost.findById(payload.postId);
        if (!post) return fail('المشاركة غير موجودة');
        if (post.author !== user && !canAccessShura(user)) return fail('لا تملك صلاحية حذف هذه المشاركة');
        await post.deleteOne();
        io.emit('feed_post_deleted', { postId: String(post._id) });
        if (typeof ack === 'function') ack({ ok: true });
      } catch (err) { console.error('[Feed] delete error:', err); fail('تعذر حذف المشاركة'); }
    });

    socket.on('feed_pin', async (payload, ack) => {
      const user = citizenOf(socket);
      const fail = error => { if (typeof ack === 'function') ack({ ok: false, error }); };
      if (!user || !validCitizen(user) || !canAccessShura(user)) return fail('تثبيت الإعلانات متاح لأعضاء مجلس الشورى فقط');
      if (!mongoose.isValidObjectId(String(payload?.postId || ''))) return fail('المشاركة غير موجودة');
      try {
        const post = await CommunityPost.findById(payload.postId);
        if (!post) return fail('المشاركة غير موجودة');
        post.pinned = !post.pinned;
        post.pinnedBy = post.pinned ? user : '';
        post.updatedAt = new Date();
        await post.save();
        const data = post.toObject();
        const update = { ...data };
        delete update.image;
        io.emit('feed_post_updated', update);
        if (typeof ack === 'function') ack({ ok: true });
      } catch (err) { console.error('[Feed] pin error:', err); fail('تعذر تحديث تثبيت المشاركة'); }
    });

    // ----- Stories -----
    socket.on('stories_fetch', async (_payload, ack) => {
      if (typeof ack !== 'function') return;
      try {
        const since = _payload?.since ? new Date(_payload.since) : null; const filter = { expiresAt: { $gt: new Date() } }; if (since && Number.isFinite(since.getTime())) filter.createdAt = { $gt: since }; const stories = await Story.find(filter).sort({ createdAt: -1 }).limit(12).lean();
        ack({ ok: true, stories });
      } catch (err) { console.error('[Stories] fetch:', err); ack({ ok: false, error: 'تعذر تحميل اليوميات' }); }
    });
    socket.on('stories_create', async (payload, ack) => {
      const user = citizenOf(socket);
      const fail = error => { if (typeof ack === 'function') ack({ ok:false, error }); };
      if (!user || !validCitizen(user)) return fail('سجّل الدخول كمواطن لإضافة يومية');
      const text = typeof payload?.text === 'string' ? payload.text.trim().slice(0,500) : '';
      const image = typeof payload?.image === 'string' && /^data:image\/(png|jpeg|webp);base64,/.test(payload.image) && payload.image.length <= 900000 ? payload.image : '';
      if (!text && !image) return fail('أضف نصاً أو صورة لليومية');
      if (payload?.image && !image) return fail('الصورة غير مدعومة أو حجمها كبير');
      try {
        const story = await Story.create({ author:user, text, image, expiresAt:new Date(Date.now()+24*60*60*1000) });
        io.emit('story_created', story.toObject());
        if (typeof ack === 'function') ack({ ok:true, story:story.toObject() });
      } catch (err) { console.error('[Stories] create:', err); fail('تعذر نشر اليومية'); }
    });

    // ----- Calendar -----
    socket.on('calendar_fetch', async (_payload, ack) => {
      if (typeof ack !== 'function') return;
      try { const since=_payload?.since?new Date(_payload.since):null; const filter={startsAt:{$gte:new Date(Date.now()-7*86400000)}}; if(since&&Number.isFinite(since.getTime()))filter.createdAt={$gt:since}; const events = await CalendarEvent.find(filter).sort({ startsAt:1 }).limit(150).lean(); ack({ok:true,events}); }
      catch (err) { console.error('[Calendar] fetch:',err); ack({ok:false,error:'تعذر تحميل التقويم'}); }
    });
    socket.on('calendar_create', async (payload, ack) => {
      const user=citizenOf(socket); const fail=error=>{if(typeof ack==='function')ack({ok:false,error});};
      if(!user||!validCitizen(user)||!canAccessShura(user)) return fail('إضافة الفعاليات متاحة لمجلس الشورى فقط');
      const title=String(payload?.title||'').trim().slice(0,120), description=String(payload?.description||'').trim().slice(0,1000), startsAt=new Date(payload?.startsAt);
      if(!title||!Number.isFinite(startsAt.getTime())) return fail('أدخل عنواناً وموعداً صحيحاً');
      if(startsAt.getTime()<Date.now()-60000) return fail('لا يمكن إضافة فعالية بتاريخ مضى');
      try { const event=await CalendarEvent.create({title,description,startsAt,createdBy:user}); io.emit('calendar_changed'); if(typeof ack==='function')ack({ok:true,event:event.toObject()}); }
      catch(err){console.error('[Calendar] create:',err);fail('تعذر حفظ الفعالية');}
    });
    socket.on('calendar_delete', async (payload, ack) => {
      const user=citizenOf(socket);
      if(!user||!validCitizen(user)||!canAccessShura(user)) return typeof ack==='function'&&ack({ok:false,error:'هذه العملية متاحة لمجلس الشورى فقط'});
      if(!mongoose.isValidObjectId(String(payload?.eventId||''))) return typeof ack==='function'&&ack({ok:false,error:'الفعالية غير موجودة'});
      try { await CalendarEvent.findByIdAndDelete(payload.eventId); io.emit('calendar_changed'); if(typeof ack==='function')ack({ok:true}); }
      catch(err){console.error('[Calendar] delete:',err);if(typeof ack==='function')ack({ok:false,error:'تعذر حذف الفعالية'});}
    });

    // ----- Polls -----
    socket.on('polls_fetch', async (_payload, ack) => {
      if(typeof ack!=='function')return;
      try { const since=_payload?.since?new Date(_payload.since):null; const filter={}; if(since&&Number.isFinite(since.getTime()))filter.createdAt={$gt:since}; const polls=await CommunityPoll.find(filter).sort({createdAt:-1}).limit(100).lean(); ack({ok:true,polls}); }
      catch(err){console.error('[Polls] fetch:',err);ack({ok:false,error:'تعذر تحميل الاستفتاءات'});}
    });
    socket.on('poll_create', async (payload, ack) => {
      const user=citizenOf(socket); const fail=error=>{if(typeof ack==='function')ack({ok:false,error});};
      if(!user||!validCitizen(user))return fail('سجّل الدخول كمواطن لإنشاء استفتاء');
      const question=String(payload?.question||'').trim().slice(0,240);
      const options=Array.isArray(payload?.options)?payload.options.map(x=>String(x||'').trim().slice(0,100)).filter(Boolean).slice(0,5):[];
      if(!question||options.length<2)return fail('أدخل السؤال وخيارين على الأقل');
      if(options.length!==new Set(options.map(x=>x.toLowerCase())).size)return fail('لا تكرر خيارات الاستفتاء');
      const closesAt=payload?.closesAt?new Date(payload.closesAt):null;
      if(closesAt&&(!Number.isFinite(closesAt.getTime())||closesAt<=new Date()))return fail('موعد إغلاق الاستفتاء غير صحيح');
      try { const poll=await CommunityPoll.create({question,options:options.map(text=>({text,votes:[]})),createdBy:user,closesAt}); io.emit('poll_changed'); if(typeof ack==='function')ack({ok:true,poll:poll.toObject()}); }
      catch(err){console.error('[Polls] create:',err);fail('تعذر إنشاء الاستفتاء');}
    });
    socket.on('poll_vote', async (payload, ack) => {
      const user=citizenOf(socket); const fail=error=>{if(typeof ack==='function')ack({ok:false,error});};
      if(!user||!validCitizen(user))return fail('سجّل الدخول للتصويت');
      if(!mongoose.isValidObjectId(String(payload?.pollId||'')))return fail('الاستفتاء غير موجود');
      const index=Number(payload?.optionIndex); if(!Number.isInteger(index)||index<0||index>4)return fail('الخيار غير صالح');
      try {
        const poll=await CommunityPoll.findById(payload.pollId); if(!poll)return fail('الاستفتاء غير موجود');
        if(poll.closesAt&&poll.closesAt<=new Date())return fail('انتهى وقت التصويت');
        if(!poll.options[index])return fail('الخيار غير موجود');
        poll.options.forEach(option=>{option.votes=(option.votes||[]).filter(v=>v!==user);});
        poll.options[index].votes.push(user); await poll.save(); io.emit('poll_changed'); if(typeof ack==='function')ack({ok:true});
      } catch(err){console.error('[Polls] vote:',err);fail('تعذر تسجيل التصويت');}
    });

    // ----- Official documents -----
    socket.on('documents_fetch', async (_payload, ack) => {
      if(typeof ack!=='function')return;
      try { const since=_payload?.since?new Date(_payload.since):null; const filter={}; if(since&&Number.isFinite(since.getTime()))filter.updatedAt={$gt:since}; const documents=await OfficialDocument.find(filter).sort({updatedAt:-1}).limit(200).lean(); ack({ok:true,documents}); }
      catch(err){console.error('[Documents] fetch:',err);ack({ok:false,error:'تعذر تحميل الوثائق'});}
    });
    socket.on('document_create', async (payload, ack) => {
      const user=citizenOf(socket); const fail=error=>{if(typeof ack==='function')ack({ok:false,error});};
      if(!user||!validCitizen(user)||!canAccessShura(user))return fail('إدارة الوثائق متاحة لمجلس الشورى فقط');
      const title=String(payload?.title||'').trim().slice(0,160), description=String(payload?.description||'').trim().slice(0,1000), category=['constitution','law','decree','other'].includes(payload?.category)?payload.category:'other', url=String(payload?.url||'').trim().slice(0,2000);
      if(!title)return fail('أدخل عنوان الوثيقة');
      if(url&&!/^https:\/\//i.test(url))return fail('رابط الوثيقة يجب أن يبدأ بـ HTTPS');
      try { const doc=await OfficialDocument.create({title,description,category,url,createdBy:user}); io.emit('documents_changed'); if(typeof ack==='function')ack({ok:true,document:doc.toObject()}); }
      catch(err){console.error('[Documents] create:',err);fail('تعذر حفظ الوثيقة');}
    });
    socket.on('document_delete', async (payload, ack) => {
      const user=citizenOf(socket);
      if(!user||!validCitizen(user)||!canAccessShura(user))return typeof ack==='function'&&ack({ok:false,error:'حذف الوثائق متاح لمجلس الشورى فقط'});
      if(!mongoose.isValidObjectId(String(payload?.documentId||'')))return typeof ack==='function'&&ack({ok:false,error:'الوثيقة غير موجودة'});
      try { await OfficialDocument.findByIdAndDelete(payload.documentId); io.emit('documents_changed'); if(typeof ack==='function')ack({ok:true}); }
      catch(err){console.error('[Documents] delete:',err);if(typeof ack==='function')ack({ok:false,error:'تعذر حذف الوثيقة'});}
    });

    // ----- Personal inbox -----
    socket.on('inbox_fetch', async (_payload, ack) => {
      const user=citizenOf(socket);
      if(typeof ack!=='function')return;
      if(!user||!validCitizen(user))return ack({ok:false,error:'سجّل الدخول لعرض صندوق الوارد'});
      try { const cutoff=new Date(Date.now()-48*60*60*1000); const since=_payload?.since?new Date(_payload.since):null; const createdAt={$gte:cutoff}; if(since&&Number.isFinite(since.getTime()))createdAt.$gt=since; const items=await InboxNotification.find({recipient:user,createdAt,expiresAt:{$gt:new Date()}}).sort({createdAt:-1}).limit(100).lean(); ack({ok:true,items}); }
      catch(err){console.error('[Inbox] fetch:',err);ack({ok:false,error:'تعذر تحميل صندوق الوارد'});}
    });
    socket.on('inbox_read', async (payload, ack) => {
      const user=citizenOf(socket);
      if(!user||!validCitizen(user))return typeof ack==='function'&&ack({ok:false,error:'سجّل الدخول أولاً'});
      try {
        if(payload?.all) await InboxNotification.updateMany({recipient:user,readAt:null},{readAt:new Date()});
        else if(mongoose.isValidObjectId(String(payload?.notificationId||''))) await InboxNotification.updateOne({_id:payload.notificationId,recipient:user},{readAt:new Date()});
        if(typeof ack==='function')ack({ok:true});
      } catch(err){console.error('[Inbox] read:',err);if(typeof ack==='function')ack({ok:false,error:'تعذر تحديث الإشعار'});}
    });

    socket.on('citizen_login', (payload, ack) => {
        try {
            const username = String(payload?.username || '').trim().toLowerCase();
            const password = String(payload?.password || '').trim();

            if (validCitizen(username) && citizenCredentials[username] === password) {
                if (socket.data.citizen && socket.data.citizen !== username) {
                    socket.leave('citizen:' + socket.data.citizen);
                    socket.leave('shura');
                    socket.data.gameSessions = {};
                    socket.data.dailyChallengeStartedAt = 0;
                    socket.data.hasVotedInPoll = false;
                }
                socket.data.citizen = username;
                socket.join('citizens');
                socket.join('citizen:' + username);
                if (canAccessShura(username)) socket.join('shura');
                if (typeof ack === 'function') {
                    ack({ ok: true, user: username, role: 'مواطن' });
                }
            } else {
                if (socket.data.citizen) socket.leave('citizen:' + socket.data.citizen);
                socket.leave('citizens');
                socket.leave('shura');
                socket.data.citizen = null;
                socket.data.gameSessions = {};
                socket.data.dailyChallengeStartedAt = 0;
                socket.data.hasVotedInPoll = false;
                if (typeof ack === 'function') {
                    ack({ ok: false, error: 'اسم المستخدم أو الكود غير صحيح!' });
                }
            }
        } catch (err) {
            console.error('Login error:', err);
            if (typeof ack === 'function') ack({ ok: false, error: 'خطأ في السيرفر' });
        }
    });
    console.log('مستخدم جديد اتصل بالتطبيق:', socket.id);

    socket.emit("update_reputation_state", citizensDB);
    refreshStreakDay();
    socket.emit("update_streak_state", streakData);
    if (socket.data.citizen && validCitizen(socket.data.citizen)) socket.emit("player_leaderboard_state", buildLeaderboardSnapshot());

    socket.on('citizen_auth', async (payload, ack) => {
      try {
        const name = String(payload?.username || '').trim().toLowerCase();
        const password = String(payload?.password || '');
        const token = String(payload?.token || '');

        let citizen = null;
        let issuedToken = null;

        if (token && token.length <= 256) {
          const session = await CitizenSession.findOne({
            tokenHash: hashSession(token),
            expiresAt: { $gt: new Date() }
          });

          if (
            session &&
            validCitizen(session.citizen) &&
            (!name || name === session.citizen)
          ) {
            citizen = session.citizen;
          }
        }

        // إذا كان الرمز منتهياً نجرّب كلمة المرور إن وُجدت.
        if (
          !citizen && password &&
          validCitizen(name) &&
          citizenCredentials[name] === password
        ) {
          citizen = name;
          issuedToken = crypto.randomBytes(32).toString('hex');
          await CitizenSession.create({
            tokenHash: hashSession(issuedToken),
            citizen,
            expiresAt: new Date(Date.now() + 30 * 86400000)
          });
        }

        if (citizen) {
          if (socket.data.citizen && socket.data.citizen !== citizen) {
            socket.leave('citizen:' + socket.data.citizen);
            socket.data.gameSessions = {};
            socket.data.dailyChallengeStartedAt = 0;
            socket.data.hasVotedInPoll = false;
          }
          socket.data.citizen = citizen;
          socket.join('citizens');
          socket.join('citizen:' + citizen);
          if (canAccessShura(citizen)) socket.join('shura');
          else socket.leave('shura');
        } else {
          if (socket.data.citizen) socket.leave('citizen:' + socket.data.citizen);
          socket.leave('citizens');
          socket.leave('shura');
          socket.data.citizen = null;
          socket.data.gameSessions = {};
          socket.data.dailyChallengeStartedAt = 0;
          socket.data.hasVotedInPoll = false;
        }

        if (typeof ack === 'function') {
          ack({
            ok: !!citizen,
            error: citizen ? undefined : 'session expired or invalid',
            user: citizen,
            token: issuedToken
          });
        }
      } catch (err) {
        console.error('Citizen auth error:', err);
        if (typeof ack === 'function') ack({ ok: false });
      }
    });

    socket.on('citizen_logout', async (payload, ack) => {
      const oldCitizen = citizenOf(socket);
      if (oldCitizen && validCitizen(oldCitizen)) {
        try {
          if (payload?.fcmToken) await FcmToken.deleteOne({ token: String(payload.fcmToken), user: oldCitizen });
          if (payload?.webPushEndpoint) await WebPushSubscription.deleteOne({ endpoint: String(payload.webPushEndpoint), user: oldCitizen });
        } catch (e) { console.error('[Push] logout cleanup error:', e); }
      }
      const token = String(payload?.token || '');
      if (token && token.length <= 256) {
        try {
          await CitizenSession.deleteOne({ tokenHash: hashSession(token) });
        } catch (e) { console.error(e); }
      }
      if (socket.data.citizen) socket.leave('citizen:' + socket.data.citizen);
      socket.leave('citizens');
      socket.leave('shura');
      socket.data.citizen = null;
      socket.data.gameSessions = {};
      socket.data.dailyChallengeStartedAt = 0;
      socket.data.hasVotedInPoll = false;
      if (typeof ack === 'function') ack({ ok: true });
    });

    socket.on('private_contacts', (_payload, ack) => {
        if (typeof ack !== 'function') return;
        if (!socket.data.citizen || !validCitizen(socket.data.citizen)) return ack({ ok: false, error: 'يلزم تسجيل الدخول مجدداً' });
        ack({ ok: true, contacts: Object.entries(citizensDB).filter(([key]) => key !== socket.data.citizen).map(([key, val]) => ({ id: key, name: val.name, title: val.title })) });
    });

    socket.on('private_history', async (payload, ack) => {
        if (typeof ack !== 'function') return;
        const me = socket.data.citizen, other = String(payload?.with || '').trim().toLowerCase();
        if (!me || !validCitizen(me) || !validCitizen(other) || other === me) return ack({ ok: false, error: 'محادثة غير مسموحة' });
        try {
            const room = privateRoom(me, other);
            const cutoff = new Date(Date.now() - MESSAGE_TTL_MS);
            const since = payload?.since && !Number.isNaN(Date.parse(payload.since)) ? new Date(payload.since) : null;
            const filter = { type: room, createdAt: { $gte: cutoff }, deletedAt: null };
            if (since) filter.$or = [{ createdAt: { $gt: since } }, { updatedAt: { $gt: since } }];
            const deletedFilter = { type: room, createdAt: { $gte: cutoff }, deletedAt: { $ne: null } };
            if (since) deletedFilter.updatedAt = { $gt: since };
            const [history, deletedDocs] = await Promise.all([
                Message.find(filter).sort({ createdAt: -1 }).limit(HISTORY_LIMIT).lean(),
                Message.find(deletedFilter).select('_id').limit(1000).lean()
            ]);
            history.reverse();
            ack({
                ok: true,
                with: other,
                history,
                deletedMessageIds: deletedDocs.map(doc => String(doc._id)),
                incremental: !!since,
                syncedAt: new Date().toISOString()
            });
        } catch (err) { console.error('Private history error:', err); ack({ ok: false, error: 'تعذر تحميل المحادثة' }); }
    });

    socket.on('private_send', async (payload, ack) => {
        const me = socket.data.citizen, other = String(payload?.to || '').trim().toLowerCase();
        const text = typeof payload?.text === 'string' ? payload.text.trim().slice(0, 4000) : '';
        const image = typeof payload?.image === 'string' && /^data:image\/(png|jpeg|webp|gif);base64,/.test(payload.image) && payload.image.length < 7_000_000 ? payload.image : '';
        const audio = typeof payload?.audio === 'string' && /^data:audio\/(webm|ogg|mp4|mpeg|wav);base64,/.test(payload.audio) && payload.audio.length < 3_500_000 ? payload.audio : '';
        const gifUrl = sanitizeKlipyMediaUrl(payload?.gifUrl);
        const gifSlug = typeof payload?.gifSlug === 'string' ? payload.gifSlug.slice(0, 180) : '';
        if (!me || !validCitizen(me) || !validCitizen(other) || other === me || (!text && !image && !audio && !gifUrl)) {
            if (typeof ack === 'function') ack({ ok: false, error: 'تعذر إرسال الرسالة' });
            return;
        }
        try {
            const saved = await new Message({ type: privateRoom(me, other), sender: me, senderId: me, text, image, gifUrl, gifSlug, audio, replyTo: sanitizeReply(payload?.replyTo), createdAt: new Date(), updatedAt: new Date() }).save();
            const data = saved.toObject();
            io.to('citizen:' + me).to('citizen:' + other).emit('private_receive', { ...data, peer: other });
            sendChatPush({ sender: me, recipient: other, text, image: image || (audio ? 'audio' : (gifUrl ? 'GIF' : '')) , chatType: 'private' }).catch(err => console.error('[FCM] private:', err));
            if (typeof ack === 'function') ack({ ok: true });
        } catch (err) { console.error('Private send error:', err); if (typeof ack === 'function') ack({ ok: false, error: 'فشل حفظ الرسالة' }); }
    });

    async function findAuthorizedChatMessage(payload, forEdit = false) {
        const id = String(payload?.messageId || '');
        if (!mongoose.isValidObjectId(id)) return null;
        const message = await Message.findById(id);
        if (!message || message.deletedAt || Date.now() - new Date(message.createdAt).getTime() > MESSAGE_TTL_MS) return null;
        const type = String(payload?.type || '');
        if (String(message.type).startsWith('dm:')) {
            const me = socket.data.citizen;
            const other = String(payload?.peer || '').trim().toLowerCase();
            if (!me || !validCitizen(me) || !validCitizen(other) || other === me || message.type !== privateRoom(me, other)) return null;
            if (forEdit && message.sender !== me) return null;
            return message;
        }
        if (!['public', 'shura'].includes(type) || message.type !== type) return null;
        if (!socket.data.citizen || !validCitizen(socket.data.citizen)) return null;
        if (type === 'shura' && !canAccessShura(socket.data.citizen)) return null;
        if (forEdit && message.senderId !== socket.id && (!socket.data.citizen || message.sender !== socket.data.citizen)) return null;
        return message;
    }

    function broadcastUpdatedMessage(message) {
        const data = message.toObject ? message.toObject() : message;
        if (String(data.type || '').startsWith('dm:')) {
            const members = String(data.type).slice(3).split(':');
            if (members.length === 2) io.to('citizen:' + members[0]).to('citizen:' + members[1]).emit('message_updated', data);
        } else if (data.type === 'shura') {
            io.to('shura').emit('message_updated', data);
        } else {
            io.to('citizens').emit('message_updated', data);
        }
    }

// مؤشر الكتابة في الشات
    socket.on('typing', (data) => {
        const chatType = String(data?.type || 'public');
        if (!socket.data.citizen || !validCitizen(socket.data.citizen)) return;
        const sender = socket.data.citizen;
        if (chatType.startsWith('dm:')) {
            const peer = String(data?.peer || '').trim().toLowerCase();
            if (!socket.data.citizen || !validCitizen(peer) || peer === socket.data.citizen || chatType !== privateRoom(socket.data.citizen, peer)) return;
            io.to('citizen:' + peer).emit('user_typing', { sender, type: chatType });
        } else if (chatType === 'public') socket.to('citizens').emit('user_typing', { sender, type: chatType });
        else if (chatType === 'shura' && canAccessShura(socket.data.citizen)) socket.to('shura').emit('user_typing', { sender, type: chatType });
    });

    socket.on('stop_typing', (data) => {
        const chatType = String(data?.type || 'public');
        if (!socket.data.citizen || !validCitizen(socket.data.citizen)) return;
        const sender = socket.data.citizen;
        if (chatType.startsWith('dm:')) {
            const peer = String(data?.peer || '').trim().toLowerCase();
            if (!socket.data.citizen || !validCitizen(peer) || peer === socket.data.citizen || chatType !== privateRoom(socket.data.citizen, peer)) return;
            io.to('citizen:' + peer).emit('user_stop_typing', { sender, type: chatType });
        } else if (chatType === 'public') socket.to('citizens').emit('user_stop_typing', { sender, type: chatType });
        else if (chatType === 'shura' && canAccessShura(socket.data.citizen)) socket.to('shura').emit('user_stop_typing', { sender, type: chatType });
    });

    socket.on('mark_chat_read', async (payload) => {
        try {
            const type=String(payload?.type||'');
            const reader=citizenOf(socket);
            const ids=Array.isArray(payload?.messageIds)?payload.messageIds.filter(id=>mongoose.isValidObjectId(String(id))).slice(0,200):[];
            if(!reader || !validCitizen(reader) || !ids.length) return;
            let filter={_id:{$in:ids},type:{$in:['public','shura']}};
            if(type.startsWith('dm:')) {
                const peer=String(payload?.peer||'').trim().toLowerCase();
                if(!socket.data.citizen || !validCitizen(peer) || peer===reader || type!==privateRoom(reader,peer)) return;
                filter={_id:{$in:ids},type};
            } else {
                if(!['public','shura'].includes(type)) return;
                if(type === 'shura' && !canAccessShura(socket.data.citizen)) return;
                filter.type=type;
            }
            filter.deletedAt = null;
            const docs=await Message.find(filter).select('_id readBy').lean();
            for(const doc of docs){
                await Message.updateOne({_id:doc._id},{$addToSet:{readBy:reader}});
                const readBy=[...new Set([...(doc.readBy||[]),reader])];
                const update={type,messageId:String(doc._id),readBy};
                if(type.startsWith('dm:')) { const members=type.slice(3).split(':'); if(members.length===2)io.to('citizen:'+members[0]).to('citizen:'+members[1]).emit('seen_update',update); }
                else if (type === 'shura') io.to('shura').emit('seen_update',update);
                else io.to('citizens').emit('seen_update',update);
            }
        } catch(err){ console.error('Mark chat read error:',err); }
    });
    
    socket.on('message_react', async (payload) => {
        try {
            const emoji = String(payload?.emoji || '');
            if (!['❤️', '😂', '😮', '😢', '👍', '🔥'].includes(emoji)) return;
            const message = await findAuthorizedChatMessage(payload, false);
            if (!message) return;
            const user = String(socket.data.citizen || 'الضيف').slice(0, 100);
            const existing = (message.reactions || []).find(r => r.user === user);
            message.reactions = (message.reactions || []).filter(r => r.user !== user);
            if (!existing || existing.emoji !== emoji) message.reactions.push({ user, emoji });
            message.updatedAt = new Date();
            await message.save();
            broadcastUpdatedMessage(message);
        } catch (err) { console.error('Message reaction error:', err); }
    });

    socket.on('message_delete', async (payload, ack) => {
        const fail = error => { if (typeof ack === 'function') ack({ ok: false, error }); };
        try {
            const message = await findAuthorizedChatMessage(payload, true);
            if (!message) return fail('الرسالة غير موجودة أو لا تملك صلاحية حذفها.');
            const deletedAt = new Date();
            const data = {
                type: message.type,
                messageId: String(message._id),
                deletedAt: deletedAt.toISOString()
            };
            message.deletedAt = deletedAt;
            message.deletedBy = String(socket.data.citizen || '').slice(0, 100);
            message.updatedAt = deletedAt;
            await message.save();
            if (String(data.type).startsWith('dm:')) {
                const members = String(data.type).slice(3).split(':');
                if (members.length === 2) io.to('citizen:' + members[0]).to('citizen:' + members[1]).emit('message_deleted', data);
            } else if (data.type === 'shura') {
                io.to('shura').emit('message_deleted', data);
            } else {
                io.to('citizens').emit('message_deleted', data);
            }
            if (typeof ack === 'function') ack({ ok: true, ...data });
        } catch (err) {
            console.error('Message delete error:', err);
            fail('تعذر حذف الرسالة حالياً. حاول مرة أخرى.');
        }
    });

    socket.on('message_edit', async (payload) => {
        try {
            const text = typeof payload?.text === 'string' ? payload.text.trim().slice(0, 4000) : '';
            if (!text) return;
            const message = await findAuthorizedChatMessage(payload, true);
            if (!message || !message.text) return;
            message.text = text;
            message.editedAt = new Date();
            message.updatedAt = new Date();
            await message.save();
            broadcastUpdatedMessage(message);
        } catch (err) { console.error('Message edit error:', err); }
    });

    socket.on('chat_mutes_fetch', async (_payload, ack) => {
      if (typeof ack !== 'function') return;
      const user = citizenOf(socket);
      if (!user || !validCitizen(user)) return ack({ ok: false });
      try {
        const rows = await ChatMute.find({ user }).select('room').lean();
        ack({ ok: true, rooms: rows.map(r => r.room) });
      } catch (err) { console.error('[Mute] fetch error:', err); ack({ ok: false }); }
    });

    socket.on('chat_mute_set', async (payload, ack) => {
      const reply = result => { if (typeof ack === 'function') ack(result); };
      const user = citizenOf(socket);
      const room = String(payload?.room || '');
      if (!user || !validCitizen(user)) return reply({ ok: false, error: 'يلزم تسجيل الدخول مجدداً' });
      const isDm = Object.keys(citizenCredentials).some(other => other !== user && room === privateRoom(user, other));
      if (!(room === 'public' || (room === 'shura' && canAccessShura(user)) || isDm)) return reply({ ok: false, error: 'محادثة غير مسموحة' });
      try {
        if (payload?.muted) await ChatMute.updateOne({ user, room }, { user, room, updatedAt: new Date() }, { upsert: true });
        else await ChatMute.deleteOne({ user, room });
        // مزامنة باقي أجهزة المواطن
        socket.to('citizen:' + user).emit('chat_mute_changed', { room, muted: !!payload?.muted });
        reply({ ok: true });
      } catch (err) { console.error('[Mute] save error:', err); reply({ ok: false, error: 'تعذر حفظ الإعداد' }); }
    });

    socket.on('register_fcm_token', async (payload, ack) => {
        const token = typeof payload === 'string' ? payload : payload?.token;
        const user = citizenOf(socket);
        if (!user || !validCitizen(user) || typeof token !== 'string' || !token.trim() || token.length > 4096) {
          if (typeof ack === 'function') ack({ ok: false, error: 'يجب تسجيل الدخول كمواطن أولاً' });
          return;
        }
        try {
          await FcmToken.findOneAndUpdate({ token }, { user, updatedAt: new Date() }, { upsert: true, new: true });
          if (typeof ack === 'function') ack({ ok: true });
        } catch (err) {
          console.error('FCM token save error:', err);
          if (typeof ack === 'function') ack({ ok: false });
        }
    });

    socket.on('register_web_push', async (subscription, ack) => {
      const user = citizenOf(socket);
      const endpoint = String(subscription?.endpoint || '');
      const p256dh = String(subscription?.keys?.p256dh || '');
      const auth = String(subscription?.keys?.auth || '');
      let endpointIsValid = false;
      try { endpointIsValid = new URL(endpoint).protocol === 'https:'; } catch (_) {}
      if (!user || !validCitizen(user) || endpoint.length > 2048 || !endpointIsValid ||
          !/^[A-Za-z0-9_-]{40,200}$/.test(p256dh) || !/^[A-Za-z0-9_-]{16,100}$/.test(auth)) {
        if (typeof ack === 'function') ack({ ok: false, error: 'يجب تسجيل الدخول كمواطن أولاً' });
        return;
      }
      try {
        await WebPushSubscription.findOneAndUpdate({ endpoint }, { endpoint, keys: { p256dh, auth }, user, updatedAt: new Date() }, { upsert: true, new: true });
        if (typeof ack === 'function') ack({ ok: true });
      } catch (err) {
        console.error('[WebPush] subscription save error:', err);
        if (typeof ack === 'function') ack({ ok: false, error: 'تعذر حفظ اشتراك الإشعارات' });
      }
    });

    socket.on('unregister_device_push', async (payload, ack) => {
      const user = citizenOf(socket);
      if (!user || !validCitizen(user)) { if (typeof ack === 'function') ack({ ok: false }); return; }
      try {
        const fcmToken = String(payload?.fcmToken || '');
        const endpoint = String(payload?.endpoint || '');
        if (fcmToken) await FcmToken.deleteOne({ token: fcmToken, user });
        if (endpoint) await WebPushSubscription.deleteOne({ endpoint, user });
        if (typeof ack === 'function') ack({ ok: true });
      } catch (err) { console.error('[Push] unregister error:', err); if (typeof ack === 'function') ack({ ok: false }); }
    });

    socket.on("fetch_history", async (request) => {
        try {
            const requestedType = typeof request === 'string' ? request : request?.type;
            const chatType = requestedType === 'shura' ? 'shura' : 'public';
            if (!socket.data.citizen || !validCitizen(socket.data.citizen)) {
              socket.emit('load_history', { type: chatType, history: [], incremental: false, error: 'يلزم تسجيل الدخول كمواطن لعرض الرسائل' });
              return;
            }
            if (chatType === 'shura' && !canAccessShura(socket.data.citizen)) {
              socket.emit('load_history', { type: chatType, history: [], incremental: false, error: 'غير مصرح لك بدخول مجلس الشورى' });
              return;
            }
            const cutoff = new Date(Date.now() - MESSAGE_TTL_MS);
            const sinceValue = typeof request === 'object' && request?.since ? request.since : null;
            const since = sinceValue && !Number.isNaN(Date.parse(sinceValue)) ? new Date(sinceValue) : null;
            const filter = { type: chatType, createdAt: { $gte: cutoff }, deletedAt: null };
            if (since) filter.$or = [{ createdAt: { $gt: since } }, { updatedAt: { $gt: since } }];
            const deletedFilter = { type: chatType, createdAt: { $gte: cutoff }, deletedAt: { $ne: null } };
            if (since) deletedFilter.updatedAt = { $gt: since };
            const [history, deletedDocs] = await Promise.all([
                Message.find(filter).sort({ createdAt: -1 }).limit(HISTORY_LIMIT).lean(),
                Message.find(deletedFilter).select('_id').limit(1000).lean()
            ]);
            history.reverse();
            socket.emit("load_history", {
                type: chatType,
                history,
                deletedMessageIds: deletedDocs.map(doc => String(doc._id)),
                incremental: !!since,
                syncedAt: new Date().toISOString()
            });
        } catch (err) {
            console.error("خطأ في استرجاع السجل:", err);
        }
    });

    socket.on("fetch_poll", () => {
        socket.emit("update_poll_state", pollVotes);
    });

    socket.on("fetch_leaderboard", (_payload, ack) => {
      if (!socket.data.citizen || !validCitizen(socket.data.citizen)) {
        if (typeof ack === 'function') ack({ ok:false, error:'لوحة الصدارة متاحة للمواطنين فقط' });
        return;
      }
      const snapshot = buildLeaderboardSnapshot();
      socket.emit('player_leaderboard_state', snapshot);
      if (typeof ack === 'function') ack({ ok:true, data:snapshot });
    });

    socket.on('game_session_start', (payload, ack) => {
      const user = citizenOf(socket);
      const game = String(payload?.game || '');
      if (!user || !validCitizen(user) || !Object.prototype.hasOwnProperty.call(allowedGameScores, game)) {
        if (typeof ack === 'function') ack({ok:false}); return;
      }
      socket.data.gameSessions ||= {};
      socket.data.gameSessions[game] = { startedAt: Date.now(), used:false };
      if (typeof ack === 'function') ack({ok:true});
    });

    socket.on('submit_game_score', async (payload, ack) => {
      const user = citizenOf(socket);
      const game = String(payload?.game || '');
      const score = Number(payload?.score);
      const max = allowedGameScores[game];
      if (!user || !validCitizen(user)) { if (typeof ack === 'function') ack({ok:false,error:'تسجيل الدخول كمواطن مطلوب'}); return; }
      if (max === undefined || !Number.isInteger(score) || score < 0 || score > max || (game === 'memory' && score < 1)) { if (typeof ack === 'function') ack({ok:false,error:'نتيجة غير صالحة'}); return; }
      const session = socket.data.gameSessions?.[game];
      const minimumDuration = {clicker:14000,bird:2500,dino:2500,memory:2000,sequence:2500,math:5000}[game] || 2000;
      if (!session || session.used || Date.now()-session.startedAt < minimumDuration) { if (typeof ack === 'function') ack({ok:false,error:'جلسة اللعب غير مكتملة'}); return; }
      session.used = true;
      const now = Date.now(), cooldownKey = `${user}:${game}`, last = scoreSubmitCooldown.get(cooldownKey) || 0;
      if (now-last < 1000) { if (typeof ack === 'function') ack({ok:false,error:'انتظر قليلاً قبل إرسال نتيجة جديدة'}); return; }
      scoreSubmitCooldown.set(cooldownKey,now);
      const list = playerLeaderboard.games[game] || [];
      const existing = list.find(x=>x.name===user);
      const better = !existing || (game==='memory' ? score<existing.score : score>existing.score);
      if (better) { const next=list.filter(x=>x.name!==user);next.push({name:user,score,updatedAt:new Date().toISOString()});playerLeaderboard.games[game]=next.sort((a,b)=>game==='memory'?a.score-b.score:b.score-a.score).slice(0,200); }
      const wk=weekKey();playerLeaderboard.weekly[wk] ||= {};playerLeaderboard.weekly[wk][user] ||= {};
      const weeklyPoints = game==='memory' ? Math.max(0,3600-score) : score;
      const old=playerLeaderboard.weekly[wk][user][game];
      if(old===undefined || weeklyPoints>old) playerLeaderboard.weekly[wk][user][game]=weeklyPoints;
      const saved = await savePlayerLeaderboard();
      if (!saved) {
        if (typeof ack === 'function') ack({ ok:false, error:'تعذر حفظ النتيجة. تحقق من اتصال قاعدة البيانات وحاول مجدداً.' });
        return;
      }
      const snapshot=buildLeaderboardSnapshot();socket.emit('player_leaderboard_state',snapshot);
      if(typeof ack==='function')ack({ok:true,improved:better});
    });

    socket.on('daily_challenge_start', (_payload, ack) => {
      const user=citizenOf(socket);
      if(!user||!validCitizen(user)){if(typeof ack==='function')ack({ok:false});return;}
      socket.data.dailyChallengeStartedAt=Date.now();
      if(typeof ack==='function')ack({ok:true});
    });

    socket.on('submit_daily_challenge', async (payload, ack) => {
      const user=citizenOf(socket);const score=Number(payload?.score);const day=utcDay();
      if(!user||!validCitizen(user)){if(typeof ack==='function')ack({ok:false,error:'التحدي اليومي متاح للمواطنين فقط'});return;}
      const started=Number(socket.data.dailyChallengeStartedAt||0);socket.data.dailyChallengeStartedAt=0;
      if(payload?.day!==day||!Number.isInteger(score)||score<0||score>100||!started||Date.now()-started<15000){if(typeof ack==='function')ack({ok:false,error:'نتيجة التحدي غير صالحة أو أُرسلت بسرعة'});return;}
      playerLeaderboard.daily[day] ||= {};const old=playerLeaderboard.daily[day][user] ?? -1;
      if(score>old)playerLeaderboard.daily[day][user]=score;
      const saved = await savePlayerLeaderboard();
      if (!saved) {
        if (typeof ack === 'function') ack({ ok:false, error:'تعذر حفظ نتيجة التحدي اليومي. حاول مجدداً.' });
        return;
      }
      const snapshot=buildLeaderboardSnapshot();socket.emit('player_leaderboard_state',snapshot);
      if(typeof ack==='function')ack({ok:true,improved:score>old});
    });

    socket.on("cast_poll_vote", (data, ack) => {
        const user = citizenOf(socket);
        if (!user || !validCitizen(user)) { if (typeof ack === 'function') ack({ ok: false, error: 'يلزم تسجيل الدخول كمواطن للتصويت' }); return; }
        if (socket.data.hasVotedInPoll) { if (typeof ack === 'function') ack({ ok: false, error: 'تم تسجيل تصويتك في هذه الجلسة' }); return; }
        if (data && (data.option === 'opt1' || data.option === 'opt2')) {
            socket.data.hasVotedInPoll = true;
            pollVotes[data.option] += 1;
            io.emit("update_poll_state", pollVotes);
            if (typeof ack === 'function') ack({ ok: true });
        } else if (typeof ack === 'function') ack({ ok: false, error: 'خيار التصويت غير صالح' });
    });

    // Legacy client-controlled reputation increments are disabled to prevent arbitrary reputation farming.
    socket.on("update_reputation", (_data, ack) => {
        if (typeof ack === 'function') ack({ ok: false, error: 'تحديث السمعة غير متاح عبر هذا الطلب' });
    });

    // Legacy client-controlled leaderboard writes are intentionally disabled.
    socket.on("update_leaderboard", (_data, ack) => {
      if (typeof ack === 'function') ack({ ok:false, error:'استخدم نظام النتائج الموثق الجديد' });
    });

    socket.on('send_message', async (data, ack) => {
        try {
            if (!socket.data.citizen || !validCitizen(socket.data.citizen)) {
              if (typeof ack === 'function') ack({ ok: false, error: 'يلزم تسجيل الدخول كمواطن لإرسال الرسائل' });
              return;
            }
            if (!data || !['public', 'shura'].includes(data.type)) {
              if (typeof ack === 'function') ack({ ok: false, error: 'نوع المحادثة غير صالح' });
              return;
            }
            if (data.type === 'shura' && !canAccessShura(socket.data.citizen)) {
              if (typeof ack === 'function') ack({ ok: false, error: 'غير مصرح لك بإرسال رسائل في مجلس الشورى' });
              return;
            }
            const senderName = socket.data.citizen;
            const text = typeof data.text === 'string' ? data.text.trim().slice(0, 4000) : '';
            const audio = typeof data.audio === 'string' && /^data:audio\/(webm|ogg|mp4|mpeg|wav);base64,/.test(data.audio) && data.audio.length < 3_500_000 ? data.audio : '';
            const image = typeof data.image === 'string' && /^data:image\/(png|jpeg|webp|gif);base64,/.test(data.image) && data.image.length < 7_000_000 ? data.image : '';
            const gifUrl = sanitizeKlipyMediaUrl(data.gifUrl);
            const gifSlug = typeof data.gifSlug === 'string' ? data.gifSlug.slice(0, 180) : '';
            if (!text && !image && !audio && !gifUrl) {
              if (typeof ack === 'function') ack({ ok: false, error: 'الرسالة فارغة أو نوع المرفق غير مدعوم' });
              return;
            }
            if (data.type === 'public') await recordStreakMessage({ type: data.type, sender: senderName });

            const savedMsg = await new Message({
                type: data.type,
                text,
                image,
                gifUrl,
                gifSlug,
                audio,
                sender: senderName,
                senderId: socket.data.citizen || socket.id,
                replyTo: sanitizeReply(data.replyTo),
                createdAt: new Date(),
                updatedAt: new Date()
            }).save();

            if (data.type === 'shura') io.to('shura').emit('receive_message', savedMsg);
            else io.to('citizens').emit('receive_message', savedMsg);

            sendChatPush({ sender: senderName, text, image: image || (audio ? 'audio' : (gifUrl ? 'GIF' : '')), chatType: data.type }).catch(err => console.error('[FCM] chat:', err));
            if (typeof ack === 'function') ack({ ok: true, messageId: String(savedMsg._id) });
        } catch (err) {
            console.error("خطأ في حفظ أو إرسال الرسالة:", err);
            if (typeof ack === 'function') ack({ ok: false, error: 'حدث خطأ أثناء حفظ الرسالة' });
        }
    });

    socket.on('disconnect', () => {
        console.log('مستخدم قطع الاتصال:', socket.id);
    });
});

const PORT = process.env.PORT || 3000;
server.listen(PORT, '0.0.0.0', () => {
    console.log(`الخادم يعمل بنجاح على المنفذ: ${PORT}`);
});

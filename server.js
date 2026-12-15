const http = require('node:http');
const fs = require('node:fs');
const path = require('node:path');
const crypto = require('node:crypto');
const { DatabaseSync } = require('node:sqlite');

const PORT = Number(process.env.PORT) || 3000;
const ROOT_DIR = __dirname;
const PUBLIC_DIR = path.join(ROOT_DIR, 'public');
const DATA_DIR = path.join(ROOT_DIR, 'data');
const UPLOADS_DIR = path.join(ROOT_DIR, 'uploads');

fs.mkdirSync(PUBLIC_DIR, { recursive: true });
fs.mkdirSync(DATA_DIR, { recursive: true });
fs.mkdirSync(UPLOADS_DIR, { recursive: true });

const db = new DatabaseSync(path.join(DATA_DIR, 'saxis.db'));
db.exec('PRAGMA journal_mode = WAL; PRAGMA foreign_keys = ON;');

function initSchema() {
  db.exec(`
    CREATE TABLE IF NOT EXISTS users (
      id INTEGER PRIMARY KEY AUTOINCREMENT,
      username TEXT UNIQUE NOT NULL,
      display_name TEXT NOT NULL,
      password_hash TEXT NOT NULL,
      bio TEXT DEFAULT '',
      location TEXT DEFAULT '',
      website TEXT DEFAULT '',
      avatar_url TEXT DEFAULT '',
      banner_url TEXT DEFAULT '',
      is_nitro INTEGER DEFAULT 1,
      nitro_badge TEXT DEFAULT 'gem',
      avatar_decoration TEXT DEFAULT 'none',
      profile_effect TEXT DEFAULT 'none',
      theme_primary TEXT DEFAULT '#1da1f2',
      theme_accent TEXT DEFAULT '#5865f2',
      name_style TEXT DEFAULT 'default',
      app_theme TEXT DEFAULT 'classic',
      created_at TEXT DEFAULT (datetime('now'))
    );

    CREATE TABLE IF NOT EXISTS sessions (
      token TEXT PRIMARY KEY,
      user_id INTEGER NOT NULL REFERENCES users(id) ON DELETE CASCADE,
      created_at TEXT DEFAULT (datetime('now'))
    );

    CREATE TABLE IF NOT EXISTS posts (
      id INTEGER PRIMARY KEY AUTOINCREMENT,
      user_id INTEGER NOT NULL REFERENCES users(id) ON DELETE CASCADE,
      type TEXT NOT NULL CHECK (type IN ('thought', 'picture', 'video')),
      caption TEXT NOT NULL DEFAULT '',
      media_url TEXT DEFAULT '',
      mood TEXT DEFAULT '',
      created_at TEXT DEFAULT (datetime('now'))
    );

    CREATE TABLE IF NOT EXISTS replies (
      id INTEGER PRIMARY KEY AUTOINCREMENT,
      post_id INTEGER NOT NULL REFERENCES posts(id) ON DELETE CASCADE,
      user_id INTEGER NOT NULL REFERENCES users(id) ON DELETE CASCADE,
      content TEXT NOT NULL,
      sticker TEXT DEFAULT '',
      created_at TEXT DEFAULT (datetime('now'))
    );

    CREATE TABLE IF NOT EXISTS stories (
      id INTEGER PRIMARY KEY AUTOINCREMENT,
      user_id INTEGER NOT NULL REFERENCES users(id) ON DELETE CASCADE,
      media_type TEXT NOT NULL CHECK (media_type IN ('thought', 'picture', 'video')),
      media_url TEXT DEFAULT '',
      caption TEXT NOT NULL DEFAULT '',
      bg_style TEXT DEFAULT 'linear-gradient(135deg, #1da1f2, #5865f2)',
      created_at TEXT DEFAULT (datetime('now')),
      expires_at TEXT NOT NULL
    );

    CREATE TABLE IF NOT EXISTS story_views (
      story_id INTEGER NOT NULL REFERENCES stories(id) ON DELETE CASCADE,
      user_id INTEGER NOT NULL REFERENCES users(id) ON DELETE CASCADE,
      viewed_at TEXT DEFAULT (datetime('now')),
      PRIMARY KEY (story_id, user_id)
    );

    CREATE TABLE IF NOT EXISTS likes (
      user_id INTEGER NOT NULL REFERENCES users(id) ON DELETE CASCADE,
      post_id INTEGER NOT NULL REFERENCES posts(id) ON DELETE CASCADE,
      created_at TEXT DEFAULT (datetime('now')),
      PRIMARY KEY (user_id, post_id)
    );

    CREATE TABLE IF NOT EXISTS reposts (
      user_id INTEGER NOT NULL REFERENCES users(id) ON DELETE CASCADE,
      post_id INTEGER NOT NULL REFERENCES posts(id) ON DELETE CASCADE,
      created_at TEXT DEFAULT (datetime('now')),
      PRIMARY KEY (user_id, post_id)
    );

    CREATE TABLE IF NOT EXISTS bookmarks (
      user_id INTEGER NOT NULL REFERENCES users(id) ON DELETE CASCADE,
      post_id INTEGER NOT NULL REFERENCES posts(id) ON DELETE CASCADE,
      created_at TEXT DEFAULT (datetime('now')),
      PRIMARY KEY (user_id, post_id)
    );

    CREATE TABLE IF NOT EXISTS follows (
      follower_id INTEGER NOT NULL REFERENCES users(id) ON DELETE CASCADE,
      following_id INTEGER NOT NULL REFERENCES users(id) ON DELETE CASCADE,
      created_at TEXT DEFAULT (datetime('now')),
      PRIMARY KEY (follower_id, following_id)
    );

    CREATE TABLE IF NOT EXISTS notifications (
      id INTEGER PRIMARY KEY AUTOINCREMENT,
      user_id INTEGER NOT NULL REFERENCES users(id) ON DELETE CASCADE,
      actor_id INTEGER NOT NULL REFERENCES users(id) ON DELETE CASCADE,
      type TEXT NOT NULL,
      post_id INTEGER DEFAULT NULL,
      is_read INTEGER DEFAULT 0,
      created_at TEXT DEFAULT (datetime('now'))
    );

    CREATE TABLE IF NOT EXISTS dm_messages (
      id INTEGER PRIMARY KEY AUTOINCREMENT,
      sender_id INTEGER NOT NULL REFERENCES users(id) ON DELETE CASCADE,
      recipient_id INTEGER NOT NULL REFERENCES users(id) ON DELETE CASCADE,
      content TEXT NOT NULL DEFAULT '',
      media_url TEXT DEFAULT '',
      is_read INTEGER DEFAULT 0,
      created_at TEXT DEFAULT (datetime('now'))
    );

    CREATE TABLE IF NOT EXISTS servers (
      id INTEGER PRIMARY KEY AUTOINCREMENT,
      name TEXT NOT NULL,
      description TEXT DEFAULT '',
      icon_color TEXT DEFAULT '#5865f2',
      invite_code TEXT UNIQUE NOT NULL,
      owner_id INTEGER NOT NULL REFERENCES users(id) ON DELETE CASCADE,
      created_at TEXT DEFAULT (datetime('now'))
    );

    CREATE TABLE IF NOT EXISTS server_members (
      server_id INTEGER NOT NULL REFERENCES servers(id) ON DELETE CASCADE,
      user_id INTEGER NOT NULL REFERENCES users(id) ON DELETE CASCADE,
      role TEXT DEFAULT 'member',
      joined_at TEXT DEFAULT (datetime('now')),
      PRIMARY KEY (server_id, user_id)
    );

    CREATE TABLE IF NOT EXISTS server_channels (
      id INTEGER PRIMARY KEY AUTOINCREMENT,
      server_id INTEGER NOT NULL REFERENCES servers(id) ON DELETE CASCADE,
      name TEXT NOT NULL,
      topic TEXT DEFAULT '',
      created_at TEXT DEFAULT (datetime('now'))
    );

    CREATE TABLE IF NOT EXISTS channel_messages (
      id INTEGER PRIMARY KEY AUTOINCREMENT,
      channel_id INTEGER NOT NULL REFERENCES server_channels(id) ON DELETE CASCADE,
      user_id INTEGER NOT NULL REFERENCES users(id) ON DELETE CASCADE,
      content TEXT NOT NULL DEFAULT '',
      media_url TEXT DEFAULT '',
      created_at TEXT DEFAULT (datetime('now'))
    );

    CREATE TABLE IF NOT EXISTS streams (
      id INTEGER PRIMARY KEY AUTOINCREMENT,
      user_id INTEGER NOT NULL REFERENCES users(id) ON DELETE CASCADE,
      title TEXT NOT NULL,
      category TEXT DEFAULT 'Gaming',
      source_type TEXT DEFAULT 'screen',
      is_live INTEGER DEFAULT 1,
      viewer_count INTEGER DEFAULT 0,
      created_at TEXT DEFAULT (datetime('now'))
    );

    CREATE TABLE IF NOT EXISTS stream_messages (
      id INTEGER PRIMARY KEY AUTOINCREMENT,
      stream_id INTEGER NOT NULL REFERENCES streams(id) ON DELETE CASCADE,
      user_id INTEGER NOT NULL REFERENCES users(id) ON DELETE CASCADE,
      content TEXT NOT NULL,
      created_at TEXT DEFAULT (datetime('now'))
    );
  `);
}

// In-memory WebRTC signaling queues: userId -> Array<signal>
const rtcQueues = new Map();
function pushRtcSignal(targetUserId, signal) {
  const uid = Number(targetUserId);
  if (!rtcQueues.has(uid)) rtcQueues.set(uid, []);
  const q = rtcQueues.get(uid);
  q.push(signal);
  if (q.length > 100) q.shift();
}

function hashPassword(password) {
  const salt = crypto.randomBytes(16).toString('hex');
  const hash = crypto.scryptSync(password, salt, 64).toString('hex');
  return `${salt}:${hash}`;
}

function verifyPassword(password, stored) {
  const [salt, hash] = String(stored).split(':');
  if (!salt || !hash) return false;
  const candidate = crypto.scryptSync(password, salt, 64).toString('hex');
  return crypto.timingSafeEqual(Buffer.from(hash, 'hex'), Buffer.from(candidate, 'hex'));
}

initSchema();

const MIME_TYPES = {
  '.html': 'text/html; charset=utf-8',
  '.css': 'text/css; charset=utf-8',
  '.js': 'application/javascript; charset=utf-8',
  '.json': 'application/json; charset=utf-8',
  '.svg': 'image/svg+xml',
  '.png': 'image/png',
  '.jpg': 'image/jpeg',
  '.jpeg': 'image/jpeg',
  '.gif': 'image/gif',
  '.webp': 'image/webp',
  '.mp4': 'video/mp4',
  '.webm': 'video/webm',
  '.mov': 'video/quicktime',
  '.ogg': 'video/ogg',
};

function parseCookies(req) {
  const header = req.headers.cookie || '';
  const cookies = {};
  for (const part of header.split(';')) {
    const idx = part.indexOf('=');
    if (idx > -1) {
      const key = part.slice(0, idx).trim();
      const val = decodeURIComponent(part.slice(idx + 1).trim());
      cookies[key] = val;
    }
  }
  return cookies;
}

function getAuthUser(req) {
  const cookies = parseCookies(req);
  const token = cookies.saxis_session;
  if (!token) return null;
  const row = db.prepare(`
    SELECT u.* FROM sessions s
    JOIN users u ON u.id = s.user_id
    WHERE s.token = ?
  `).get(token);
  return row ? sanitizeUser(row) : null;
}

function sanitizeUser(u) {
  if (!u) return null;
  const { password_hash, ...safe } = u;
  return safe;
}

function sendJson(res, status, data, extraHeaders = {}) {
  const body = JSON.stringify(data);
  res.writeHead(status, {
    'Content-Type': 'application/json; charset=utf-8',
    'Content-Length': Buffer.byteLength(body),
    ...extraHeaders,
  });
  res.end(body);
}

function readBody(req, maxBytes = 30 * 1024 * 1024) {
  return new Promise((resolve, reject) => {
    const chunks = [];
    let total = 0;
    req.on('data', (chunk) => {
      total += chunk.length;
      if (total > maxBytes) {
        reject(new Error('Payload too large'));
        req.destroy();
        return;
      }
      chunks.push(chunk);
    });
    req.on('end', () => resolve(Buffer.concat(chunks)));
    req.on('error', reject);
  });
}

async function readJsonBody(req) {
  const buf = await readBody(req, 5 * 1024 * 1024);
  if (!buf.length) return {};
  return JSON.parse(buf.toString('utf8'));
}

function enrichPosts(rows, viewerId) {
  const replyStmt = db.prepare(`
    SELECT r.*, u.username, u.display_name, u.avatar_url, u.avatar_decoration, u.nitro_badge, u.name_style, u.theme_primary
    FROM replies r
    JOIN users u ON u.id = r.user_id
    WHERE r.post_id = ?
    ORDER BY r.id ASC
  `);
  const likeCountStmt = db.prepare('SELECT COUNT(*) AS c FROM likes WHERE post_id = ?');
  const repostCountStmt = db.prepare('SELECT COUNT(*) AS c FROM reposts WHERE post_id = ?');
  const isLikedStmt = db.prepare('SELECT 1 FROM likes WHERE user_id = ? AND post_id = ?');
  const isRepostedStmt = db.prepare('SELECT 1 FROM reposts WHERE user_id = ? AND post_id = ?');
  const isBookmarkedStmt = db.prepare('SELECT 1 FROM bookmarks WHERE user_id = ? AND post_id = ?');

  return rows.map((row) => ({
    ...row,
    like_count: likeCountStmt.get(row.id).c,
    repost_count: repostCountStmt.get(row.id).c,
    liked: viewerId ? Boolean(isLikedStmt.get(viewerId, row.id)) : false,
    reposted: viewerId ? Boolean(isRepostedStmt.get(viewerId, row.id)) : false,
    bookmarked: viewerId ? Boolean(isBookmarkedStmt.get(viewerId, row.id)) : false,
    replies: replyStmt.all(row.id),
  }));
}

function getUserStats(userId, viewerId) {
  const postsCount = db.prepare('SELECT COUNT(*) AS c FROM posts WHERE user_id = ?').get(userId).c;
  const followersCount = db.prepare('SELECT COUNT(*) AS c FROM follows WHERE following_id = ?').get(userId).c;
  const followingCount = db.prepare('SELECT COUNT(*) AS c FROM follows WHERE follower_id = ?').get(userId).c;
  const isFollowing = viewerId ? Boolean(db.prepare('SELECT 1 FROM follows WHERE follower_id = ? AND following_id = ?').get(viewerId, userId)) : false;
  return {
    posts_count: postsCount,
    followers_count: followersCount,
    following_count: followingCount,
    is_following: isFollowing,
  };
}

function createNotification(userId, actorId, type, postId = null) {
  if (!userId || !actorId || userId === actorId) return;
  db.prepare('INSERT INTO notifications (user_id, actor_id, type, post_id) VALUES (?, ?, ?, ?)').run(userId, actorId, type, postId);
}

async function handleApi(req, res, urlObj) {
  const pathname = urlObj.pathname;
  const method = req.method;
  const currentUser = getAuthUser(req);

  // Auth: Register
  if (pathname === '/api/auth/register' && method === 'POST') {
    const body = await readJsonBody(req);
    const username = String(body.username || '').trim().toLowerCase().replace(/[^a-z0-9_]/g, '');
    const displayName = String(body.display_name || username).trim();
    const password = String(body.password || '');

    if (username.length < 2 || username.length > 24) {
      return sendJson(res, 400, { error: 'Username must be 2–24 characters (letters, numbers, underscore).' });
    }
    if (password.length < 4) {
      return sendJson(res, 400, { error: 'Password must be at least 4 characters.' });
    }
    const existing = db.prepare('SELECT id FROM users WHERE username = ?').get(username);
    if (existing) {
      return sendJson(res, 409, { error: 'That @username is already taken.' });
    }

    const result = db.prepare(`
      INSERT INTO users (username, display_name, password_hash, bio)
      VALUES (?, ?, ?, ?)
    `).run(username, displayName || username, hashPassword(password), 'New to Shaqarigram!');

    const userId = result.lastInsertRowid;

    const token = crypto.randomBytes(32).toString('hex');
    db.prepare('INSERT INTO sessions (token, user_id) VALUES (?, ?)').run(token, userId);
    const user = sanitizeUser(db.prepare('SELECT * FROM users WHERE id = ?').get(userId));
    return sendJson(res, 201, { user }, {
      'Set-Cookie': `saxis_session=${token}; HttpOnly; Path=/; SameSite=Lax; Max-Age=2592000`,
    });
  }

  // Auth: Login
  if (pathname === '/api/auth/login' && method === 'POST') {
    const body = await readJsonBody(req);
    const username = String(body.username || '').trim().toLowerCase();
    const password = String(body.password || '');
    const row = db.prepare('SELECT * FROM users WHERE username = ?').get(username);
    if (!row || !verifyPassword(password, row.password_hash)) {
      return sendJson(res, 401, { error: 'Invalid @username or password.' });
    }
    const token = crypto.randomBytes(32).toString('hex');
    db.prepare('INSERT INTO sessions (token, user_id) VALUES (?, ?)').run(token, row.id);
    return sendJson(res, 200, { user: sanitizeUser(row) }, {
      'Set-Cookie': `saxis_session=${token}; HttpOnly; Path=/; SameSite=Lax; Max-Age=2592000`,
    });
  }

  // Auth: Logout
  if (pathname === '/api/auth/logout' && method === 'POST') {
    const cookies = parseCookies(req);
    if (cookies.saxis_session) {
      db.prepare('DELETE FROM sessions WHERE token = ?').run(cookies.saxis_session);
    }
    return sendJson(res, 200, { ok: true }, {
      'Set-Cookie': 'saxis_session=; HttpOnly; Path=/; SameSite=Lax; Max-Age=0',
    });
  }

  // Auth: Me
  if (pathname === '/api/auth/me' && method === 'GET') {
    if (!currentUser) return sendJson(res, 200, { user: null });
    return sendJson(res, 200, {
      user: { ...currentUser, ...getUserStats(currentUser.id, currentUser.id) },
    });
  }

  // Upload media (raw binary with X-Filename header, or base64 JSON)
  if (pathname === '/api/upload' && method === 'POST') {
    if (!currentUser) return sendJson(res, 401, { error: 'Please sign in to upload media.' });
    const contentType = req.headers['content-type'] || '';
    let buffer;
    let ext = '.bin';

    if (contentType.includes('application/json')) {
      const body = await readJsonBody(req);
      const dataUrl = String(body.dataUrl || '');
      const match = dataUrl.match(/^data:([^;]+);base64,(.+)$/);
      if (!match) return sendJson(res, 400, { error: 'Invalid media payload.' });
      const mime = match[1].toLowerCase();
      buffer = Buffer.from(match[2], 'base64');
      const mimeToExt = {
        'image/png': '.png',
        'image/jpeg': '.jpg',
        'image/gif': '.gif',
        'image/webp': '.webp',
        'image/svg+xml': '.svg',
        'video/mp4': '.mp4',
        'video/webm': '.webm',
        'video/quicktime': '.mov',
        'video/ogg': '.ogg',
      };
      ext = mimeToExt[mime] || '.bin';
    } else {
      buffer = await readBody(req, 100 * 1024 * 1024);
      const origName = String(req.headers['x-filename'] || 'upload.bin');
      const parsedExt = path.extname(origName).toLowerCase();
      if (['.png', '.jpg', '.jpeg', '.gif', '.webp', '.svg', '.mp4', '.webm', '.mov', '.ogg'].includes(parsedExt)) {
        ext = parsedExt;
      }
    }

    if (!buffer || buffer.length === 0) {
      return sendJson(res, 400, { error: 'Empty file upload.' });
    }

    const filename = `${Date.now()}-${crypto.randomBytes(6).toString('hex')}${ext}`;
    fs.writeFileSync(path.join(UPLOADS_DIR, filename), buffer);
    return sendJson(res, 201, { url: `/uploads/${filename}` });
  }

  // Feed / Posts
  if (pathname === '/api/posts' && method === 'GET') {
    const filter = urlObj.searchParams.get('filter') || 'all';
    const q = (urlObj.searchParams.get('q') || '').trim().toLowerCase();
    const username = (urlObj.searchParams.get('username') || '').trim().toLowerCase();

    let sql = `
      SELECT p.*, u.username, u.display_name, u.avatar_url, u.banner_url,
             u.is_nitro, u.nitro_badge, u.avatar_decoration, u.profile_effect,
             u.theme_primary, u.theme_accent, u.name_style
      FROM posts p
      JOIN users u ON u.id = p.user_id
    `;
    const conditions = [];
    const params = [];

    if (filter === 'thought' || filter === 'picture' || filter === 'video') {
      conditions.push('p.type = ?');
      params.push(filter);
    } else if (filter === 'following' && currentUser) {
      conditions.push('(p.user_id = ? OR p.user_id IN (SELECT following_id FROM follows WHERE follower_id = ?))');
      params.push(currentUser.id, currentUser.id);
    } else if (filter === 'bookmarks' && currentUser) {
      conditions.push('p.id IN (SELECT post_id FROM bookmarks WHERE user_id = ?)');
      params.push(currentUser.id);
    }

    if (username) {
      conditions.push('u.username = ?');
      params.push(username);
    }

    if (q) {
      conditions.push('(LOWER(p.caption) LIKE ? OR LOWER(u.username) LIKE ? OR LOWER(u.display_name) LIKE ?)');
      const likeQ = `%${q}%`;
      params.push(likeQ, likeQ, likeQ);
    }

    if (conditions.length > 0) {
      sql += ' WHERE ' + conditions.join(' AND ');
    }
    sql += ' ORDER BY p.id DESC LIMIT 100';

    const rows = db.prepare(sql).all(...params);
    return sendJson(res, 200, { posts: enrichPosts(rows, currentUser?.id || null) });
  }

  // Create post
  if (pathname === '/api/posts' && method === 'POST') {
    if (!currentUser) return sendJson(res, 401, { error: 'Please sign in to post.' });
    const body = await readJsonBody(req);
    const type = ['thought', 'picture', 'video'].includes(body.type) ? body.type : 'thought';
    const caption = String(body.caption || '').trim();
    const mediaUrl = String(body.media_url || '').trim();
    const mood = String(body.mood || '').trim().slice(0, 32);

    if (type === 'thought' && !caption) {
      return sendJson(res, 400, { error: 'Write a thought before posting!' });
    }
    if ((type === 'picture' || type === 'video') && !mediaUrl) {
      return sendJson(res, 400, { error: `Please upload or attach a ${type}.` });
    }
    if (caption.length > 600) {
      return sendJson(res, 400, { error: 'Caption must be 600 characters or fewer.' });
    }

    const result = db.prepare(`
      INSERT INTO posts (user_id, type, caption, media_url, mood, created_at)
      VALUES (?, ?, ?, ?, ?, ?)
    `).run(currentUser.id, type, caption, mediaUrl, mood, new Date().toISOString());

    const row = db.prepare(`
      SELECT p.*, u.username, u.display_name, u.avatar_url, u.banner_url,
             u.is_nitro, u.nitro_badge, u.avatar_decoration, u.profile_effect,
             u.theme_primary, u.theme_accent, u.name_style
      FROM posts p JOIN users u ON u.id = p.user_id
      WHERE p.id = ?
    `).get(result.lastInsertRowid);

    return sendJson(res, 201, { post: enrichPosts([row], currentUser.id)[0] });
  }

  // Delete post
  const postDeleteMatch = pathname.match(/^\/api\/posts\/(\d+)$/);
  if (postDeleteMatch && method === 'DELETE') {
    if (!currentUser) return sendJson(res, 401, { error: 'Unauthorized' });
    const postId = Number(postDeleteMatch[1]);
    const post = db.prepare('SELECT * FROM posts WHERE id = ?').get(postId);
    if (!post) return sendJson(res, 404, { error: 'Post not found' });
    if (post.user_id !== currentUser.id) return sendJson(res, 403, { error: 'You can only delete your own posts.' });
    db.prepare('DELETE FROM posts WHERE id = ?').run(postId);
    return sendJson(res, 200, { ok: true });
  }

  // Toggle Like
  const postLikeMatch = pathname.match(/^\/api\/posts\/(\d+)\/like$/);
  if (postLikeMatch && method === 'POST') {
    if (!currentUser) return sendJson(res, 401, { error: 'Please sign in to like posts.' });
    const postId = Number(postLikeMatch[1]);
    const post = db.prepare('SELECT id, user_id FROM posts WHERE id = ?').get(postId);
    if (!post) return sendJson(res, 404, { error: 'Post not found' });

    const exists = db.prepare('SELECT 1 FROM likes WHERE user_id = ? AND post_id = ?').get(currentUser.id, postId);
    if (exists) {
      db.prepare('DELETE FROM likes WHERE user_id = ? AND post_id = ?').run(currentUser.id, postId);
    } else {
      db.prepare('INSERT INTO likes (user_id, post_id) VALUES (?, ?)').run(currentUser.id, postId);
      createNotification(post.user_id, currentUser.id, 'like', postId);
    }
    const count = db.prepare('SELECT COUNT(*) AS c FROM likes WHERE post_id = ?').get(postId).c;
    return sendJson(res, 200, { liked: !exists, like_count: count });
  }

  // Toggle Repost
  const postRepostMatch = pathname.match(/^\/api\/posts\/(\d+)\/repost$/);
  if (postRepostMatch && method === 'POST') {
    if (!currentUser) return sendJson(res, 401, { error: 'Please sign in to repost.' });
    const postId = Number(postRepostMatch[1]);
    const post = db.prepare('SELECT id, user_id FROM posts WHERE id = ?').get(postId);
    if (!post) return sendJson(res, 404, { error: 'Post not found' });

    const exists = db.prepare('SELECT 1 FROM reposts WHERE user_id = ? AND post_id = ?').get(currentUser.id, postId);
    if (exists) {
      db.prepare('DELETE FROM reposts WHERE user_id = ? AND post_id = ?').run(currentUser.id, postId);
    } else {
      db.prepare('INSERT INTO reposts (user_id, post_id) VALUES (?, ?)').run(currentUser.id, postId);
      createNotification(post.user_id, currentUser.id, 'repost', postId);
    }
    const count = db.prepare('SELECT COUNT(*) AS c FROM reposts WHERE post_id = ?').get(postId).c;
    return sendJson(res, 200, { reposted: !exists, repost_count: count });
  }

  // Toggle Bookmark
  const postBookmarkMatch = pathname.match(/^\/api\/posts\/(\d+)\/bookmark$/);
  if (postBookmarkMatch && method === 'POST') {
    if (!currentUser) return sendJson(res, 401, { error: 'Please sign in to bookmark.' });
    const postId = Number(postBookmarkMatch[1]);
    const exists = db.prepare('SELECT 1 FROM bookmarks WHERE user_id = ? AND post_id = ?').get(currentUser.id, postId);
    if (exists) {
      db.prepare('DELETE FROM bookmarks WHERE user_id = ? AND post_id = ?').run(currentUser.id, postId);
    } else {
      db.prepare('INSERT INTO bookmarks (user_id, post_id) VALUES (?, ?)').run(currentUser.id, postId);
    }
    return sendJson(res, 200, { bookmarked: !exists });
  }

  // Add Reply
  const postReplyMatch = pathname.match(/^\/api\/posts\/(\d+)\/replies$/);
  if (postReplyMatch && method === 'POST') {
    if (!currentUser) return sendJson(res, 401, { error: 'Please sign in to reply.' });
    const postId = Number(postReplyMatch[1]);
    const post = db.prepare('SELECT id, user_id FROM posts WHERE id = ?').get(postId);
    if (!post) return sendJson(res, 404, { error: 'Post not found' });

    const body = await readJsonBody(req);
    const content = String(body.content || '').trim();
    const sticker = String(body.sticker || '').trim().slice(0, 12);
    if (!content && !sticker) {
      return sendJson(res, 400, { error: 'Reply cannot be empty.' });
    }

    const result = db.prepare('INSERT INTO replies (post_id, user_id, content, sticker, created_at) VALUES (?, ?, ?, ?, ?)')
      .run(postId, currentUser.id, content, sticker, new Date().toISOString());

    createNotification(post.user_id, currentUser.id, 'reply', postId);

    const reply = db.prepare(`
      SELECT r.*, u.username, u.display_name, u.avatar_url, u.avatar_decoration, u.nitro_badge, u.name_style, u.theme_primary
      FROM replies r JOIN users u ON u.id = r.user_id
      WHERE r.id = ?
    `).get(result.lastInsertRowid);

    return sendJson(res, 201, { reply });
  }

  // Stories: list active
  if (pathname === '/api/stories' && method === 'GET') {
    const nowIso = new Date().toISOString();
    const rows = db.prepare(`
      SELECT s.*, u.username, u.display_name, u.avatar_url, u.avatar_decoration, u.nitro_badge, u.theme_primary, u.theme_accent
      FROM stories s
      JOIN users u ON u.id = s.user_id
      WHERE s.expires_at > ?
      ORDER BY s.id DESC
    `).all(nowIso);

    const viewCountStmt = db.prepare('SELECT COUNT(*) AS c FROM story_views WHERE story_id = ?');
    const viewedStmt = db.prepare('SELECT 1 FROM story_views WHERE story_id = ? AND user_id = ?');

    const stories = rows.map((s) => ({
      ...s,
      views_count: viewCountStmt.get(s.id).c,
      viewed: currentUser ? Boolean(viewedStmt.get(s.id, currentUser.id)) : false,
    }));
    return sendJson(res, 200, { stories });
  }

  // Stories: create
  if (pathname === '/api/stories' && method === 'POST') {
    if (!currentUser) return sendJson(res, 401, { error: 'Please sign in to post a story.' });
    const body = await readJsonBody(req);
    const mediaType = ['thought', 'picture', 'video'].includes(body.media_type) ? body.media_type : 'thought';
    const caption = String(body.caption || '').trim();
    const mediaUrl = String(body.media_url || '').trim();
    const bgStyle = String(body.bg_style || 'linear-gradient(135deg, #1da1f2, #5865f2)');

    if (!caption && !mediaUrl) {
      return sendJson(res, 400, { error: 'Story needs a caption or media.' });
    }
    const expiresAt = new Date(Date.now() + 24 * 60 * 60 * 1000).toISOString();
    const result = db.prepare(`
      INSERT INTO stories (user_id, media_type, media_url, caption, bg_style, created_at, expires_at)
      VALUES (?, ?, ?, ?, ?, ?, ?)
    `).run(currentUser.id, mediaType, mediaUrl, caption, bgStyle, new Date().toISOString(), expiresAt);

    const story = db.prepare(`
      SELECT s.*, u.username, u.display_name, u.avatar_url, u.avatar_decoration, u.nitro_badge, u.theme_primary, u.theme_accent
      FROM stories s JOIN users u ON u.id = s.user_id
      WHERE s.id = ?
    `).get(result.lastInsertRowid);

    return sendJson(res, 201, { story: { ...story, views_count: 0, viewed: true } });
  }

  // Story: mark viewed
  const storyViewMatch = pathname.match(/^\/api\/stories\/(\d+)\/view$/);
  if (storyViewMatch && method === 'POST') {
    const storyId = Number(storyViewMatch[1]);
    if (currentUser) {
      db.prepare('INSERT OR IGNORE INTO story_views (story_id, user_id) VALUES (?, ?)').run(storyId, currentUser.id);
    }
    const count = db.prepare('SELECT COUNT(*) AS c FROM story_views WHERE story_id = ?').get(storyId).c;
    return sendJson(res, 200, { views_count: count });
  }

  // Story: delete
  const storyDeleteMatch = pathname.match(/^\/api\/stories\/(\d+)$/);
  if (storyDeleteMatch && method === 'DELETE') {
    if (!currentUser) return sendJson(res, 401, { error: 'Unauthorized' });
    const storyId = Number(storyDeleteMatch[1]);
    const story = db.prepare('SELECT * FROM stories WHERE id = ?').get(storyId);
    if (!story) return sendJson(res, 404, { error: 'Story not found' });
    if (story.user_id !== currentUser.id) return sendJson(res, 403, { error: 'Forbidden' });
    db.prepare('DELETE FROM stories WHERE id = ?').run(storyId);
    return sendJson(res, 200, { ok: true });
  }

  // Who to follow / Users list
  if (pathname === '/api/users' && method === 'GET') {
    const q = (urlObj.searchParams.get('q') || '').trim().toLowerCase();
    let rows;
    if (q) {
      const likeQ = `%${q}%`;
      rows = db.prepare('SELECT * FROM users WHERE LOWER(username) LIKE ? OR LOWER(display_name) LIKE ? ORDER BY id ASC LIMIT 25').all(likeQ, likeQ);
    } else {
      rows = db.prepare('SELECT * FROM users ORDER BY id ASC LIMIT 25').all();
    }
    const users = rows.map((u) => ({
      ...sanitizeUser(u),
      ...getUserStats(u.id, currentUser?.id || null),
    }));
    return sendJson(res, 200, { users });
  }

  // Single user profile
  const userMatch = pathname.match(/^\/api\/users\/([a-zA-Z0-9_]+)$/);
  if (userMatch && method === 'GET') {
    const username = userMatch[1].toLowerCase();
    const row = db.prepare('SELECT * FROM users WHERE username = ?').get(username);
    if (!row) return sendJson(res, 404, { error: 'User not found' });
    return sendJson(res, 200, {
      user: { ...sanitizeUser(row), ...getUserStats(row.id, currentUser?.id || null) },
    });
  }

  // Update own profile & Nitro customizations
  if (pathname === '/api/users/me/customize' && method === 'PATCH') {
    if (!currentUser) return sendJson(res, 401, { error: 'Please sign in to customize your profile.' });
    const body = await readJsonBody(req);
    const allowedBadges = ['gem', 'verified', 'bird', 'crown', 'flame', 'none'];
    const allowedDecorations = ['none', 'neon-pulse', 'sakura', 'cyber-grid', 'golden-crown', 'starlight', 'retro-pixel', 'rainbow-ring'];
    const allowedEffects = ['none', 'sparkles', 'sakura', 'confetti', 'aurora', 'matrix'];
    const allowedNameStyles = ['default', 'gradient', 'neon', 'retro', 'gold'];
    const allowedAppThemes = ['classic', 'dim', 'lights-out', 'retro-aqua', 'midnight'];

    const displayName = String(body.display_name ?? currentUser.display_name).trim().slice(0, 40) || currentUser.display_name;
    const bio = String(body.bio ?? currentUser.bio).trim().slice(0, 200);
    const location = String(body.location ?? currentUser.location).trim().slice(0, 50);
    const website = String(body.website ?? currentUser.website).trim().slice(0, 100);
    const avatarUrl = String(body.avatar_url ?? currentUser.avatar_url).trim();
    const bannerUrl = String(body.banner_url ?? currentUser.banner_url).trim();
    const nitroBadge = allowedBadges.includes(body.nitro_badge) ? body.nitro_badge : currentUser.nitro_badge;
    const avatarDecoration = allowedDecorations.includes(body.avatar_decoration) ? body.avatar_decoration : currentUser.avatar_decoration;
    const profileEffect = allowedEffects.includes(body.profile_effect) ? body.profile_effect : currentUser.profile_effect;
    const themePrimary = /^#[0-9a-fA-F]{6}$/.test(body.theme_primary || '') ? body.theme_primary : currentUser.theme_primary;
    const themeAccent = /^#[0-9a-fA-F]{6}$/.test(body.theme_accent || '') ? body.theme_accent : currentUser.theme_accent;
    const nameStyle = allowedNameStyles.includes(body.name_style) ? body.name_style : currentUser.name_style;
    const appTheme = allowedAppThemes.includes(body.app_theme) ? body.app_theme : currentUser.app_theme;

    db.prepare(`
      UPDATE users SET
        display_name = ?, bio = ?, location = ?, website = ?,
        avatar_url = ?, banner_url = ?, nitro_badge = ?,
        avatar_decoration = ?, profile_effect = ?,
        theme_primary = ?, theme_accent = ?, name_style = ?, app_theme = ?
      WHERE id = ?
    `).run(
      displayName, bio, location, website,
      avatarUrl, bannerUrl, nitroBadge,
      avatarDecoration, profileEffect,
      themePrimary, themeAccent, nameStyle, appTheme,
      currentUser.id
    );

    const updated = sanitizeUser(db.prepare('SELECT * FROM users WHERE id = ?').get(currentUser.id));
    return sendJson(res, 200, { user: { ...updated, ...getUserStats(currentUser.id, currentUser.id) } });
  }

  // Follow / Unfollow
  const followMatch = pathname.match(/^\/api\/users\/(\d+)\/follow$/);
  if (followMatch && method === 'POST') {
    if (!currentUser) return sendJson(res, 401, { error: 'Please sign in to follow users.' });
    const targetId = Number(followMatch[1]);
    if (targetId === currentUser.id) return sendJson(res, 400, { error: 'You cannot follow yourself.' });
    const target = db.prepare('SELECT id FROM users WHERE id = ?').get(targetId);
    if (!target) return sendJson(res, 404, { error: 'User not found' });

    const exists = db.prepare('SELECT 1 FROM follows WHERE follower_id = ? AND following_id = ?').get(currentUser.id, targetId);
    if (exists) {
      db.prepare('DELETE FROM follows WHERE follower_id = ? AND following_id = ?').run(currentUser.id, targetId);
    } else {
      db.prepare('INSERT INTO follows (follower_id, following_id) VALUES (?, ?)').run(currentUser.id, targetId);
      createNotification(targetId, currentUser.id, 'follow', null);
    }
    return sendJson(res, 200, { following: !exists });
  }

  // Trends (extracted hashtags from posts)
  if (pathname === '/api/trends' && method === 'GET') {
    const posts = db.prepare('SELECT caption FROM posts ORDER BY id DESC LIMIT 200').all();
    const counts = new Map();
    for (const p of posts) {
      const matches = String(p.caption || '').match(/#[a-zA-Z0-9_]+/g) || [];
      for (const tag of matches) {
        const key = tag;
        counts.set(key, (counts.get(key) || 0) + 1);
      }
    }
    const trends = Array.from(counts.entries())
      .sort((a, b) => b[1] - a[1])
      .slice(0, 8)
      .map(([tag, count]) => ({ tag, count }));
    return sendJson(res, 200, { trends });
  }

  // Notifications
  if (pathname === '/api/notifications' && method === 'GET') {
    if (!currentUser) return sendJson(res, 200, { notifications: [], unread_count: 0 });
    const notifications = db.prepare(`
      SELECT n.*, u.username AS actor_username, u.display_name AS actor_display_name, u.avatar_url AS actor_avatar_url
      FROM notifications n
      JOIN users u ON u.id = n.actor_id
      WHERE n.user_id = ?
      ORDER BY n.id DESC
      LIMIT 40
    `).all(currentUser.id);
    const unread = notifications.filter((n) => !n.is_read).length;
    return sendJson(res, 200, { notifications, unread_count: unread });
  }

  if (pathname === '/api/notifications/read' && method === 'POST') {
    if (!currentUser) return sendJson(res, 401, { error: 'Unauthorized' });
    db.prepare('UPDATE notifications SET is_read = 1 WHERE user_id = ?').run(currentUser.id);
    return sendJson(res, 200, { ok: true });
  }

  // ---------- Direct Messages (DMs) ----------
  if (pathname === '/api/dms/conversations' && method === 'GET') {
    if (!currentUser) return sendJson(res, 200, { conversations: [], unread_total: 0 });
    const otherUsers = db.prepare('SELECT * FROM users WHERE id != ? ORDER BY id DESC').all(currentUser.id);
    const lastMsgStmt = db.prepare(`
      SELECT * FROM dm_messages
      WHERE (sender_id = ? AND recipient_id = ?) OR (sender_id = ? AND recipient_id = ?)
      ORDER BY id DESC LIMIT 1
    `);
    const unreadStmt = db.prepare(`
      SELECT COUNT(*) AS c FROM dm_messages
      WHERE sender_id = ? AND recipient_id = ? AND is_read = 0
    `);

    let unreadTotal = 0;
    const conversations = otherUsers.map((u) => {
      const last = lastMsgStmt.get(currentUser.id, u.id, u.id, currentUser.id) || null;
      const unread = unreadStmt.get(u.id, currentUser.id).c;
      unreadTotal += unread;
      return {
        user: sanitizeUser(u),
        last_message: last,
        unread_count: unread,
      };
    });

    conversations.sort((a, b) => {
      if (a.last_message && !b.last_message) return -1;
      if (!a.last_message && b.last_message) return 1;
      if (a.last_message && b.last_message) return b.last_message.id - a.last_message.id;
      return b.user.id - a.user.id;
    });

    return sendJson(res, 200, { conversations, unread_total: unreadTotal });
  }

  const dmUserMatch = pathname.match(/^\/api\/dms\/(\d+)$/);
  if (dmUserMatch && method === 'GET') {
    if (!currentUser) return sendJson(res, 401, { error: 'Please sign in to view messages.' });
    const peerId = Number(dmUserMatch[1]);
    const peer = db.prepare('SELECT * FROM users WHERE id = ?').get(peerId);
    if (!peer) return sendJson(res, 404, { error: 'User not found' });

    db.prepare('UPDATE dm_messages SET is_read = 1 WHERE sender_id = ? AND recipient_id = ? AND is_read = 0').run(peerId, currentUser.id);

    const messages = db.prepare(`
      SELECT m.*, u.username, u.display_name, u.avatar_url, u.avatar_decoration, u.nitro_badge, u.name_style, u.theme_primary
      FROM dm_messages m
      JOIN users u ON u.id = m.sender_id
      WHERE (m.sender_id = ? AND m.recipient_id = ?) OR (m.sender_id = ? AND m.recipient_id = ?)
      ORDER BY m.id ASC
      LIMIT 200
    `).all(currentUser.id, peerId, peerId, currentUser.id);

    return sendJson(res, 200, { peer: sanitizeUser(peer), messages });
  }

  if (dmUserMatch && method === 'POST') {
    if (!currentUser) return sendJson(res, 401, { error: 'Please sign in to send messages.' });
    const peerId = Number(dmUserMatch[1]);
    if (peerId === currentUser.id) return sendJson(res, 400, { error: 'Cannot DM yourself.' });
    const peer = db.prepare('SELECT id FROM users WHERE id = ?').get(peerId);
    if (!peer) return sendJson(res, 404, { error: 'User not found' });

    const body = await readJsonBody(req);
    const content = String(body.content || '').trim().slice(0, 2000);
    const mediaUrl = String(body.media_url || '').trim();
    if (!content && !mediaUrl) return sendJson(res, 400, { error: 'Message cannot be empty.' });

    const result = db.prepare(`
      INSERT INTO dm_messages (sender_id, recipient_id, content, media_url, created_at)
      VALUES (?, ?, ?, ?, ?)
    `).run(currentUser.id, peerId, content, mediaUrl, new Date().toISOString());

    const msg = db.prepare(`
      SELECT m.*, u.username, u.display_name, u.avatar_url, u.avatar_decoration, u.nitro_badge, u.name_style, u.theme_primary
      FROM dm_messages m JOIN users u ON u.id = m.sender_id WHERE m.id = ?
    `).get(result.lastInsertRowid);

    return sendJson(res, 201, { message: msg });
  }

  // ---------- Discord-style Servers & Channels ----------
  if (pathname === '/api/servers' && method === 'GET') {
    const rows = db.prepare(`
      SELECT s.*,
        (SELECT COUNT(*) FROM server_members sm WHERE sm.server_id = s.id) AS member_count,
        (SELECT COUNT(*) FROM server_members sm2 WHERE sm2.server_id = s.id AND sm2.user_id = ?) AS is_member
      FROM servers s
      ORDER BY is_member DESC, s.id DESC
    `).all(currentUser?.id || -1);
    return sendJson(res, 200, { servers: rows });
  }

  if (pathname === '/api/servers' && method === 'POST') {
    if (!currentUser) return sendJson(res, 401, { error: 'Please sign in to create a server.' });
    const body = await readJsonBody(req);
    const name = String(body.name || '').trim().slice(0, 50);
    const description = String(body.description || '').trim().slice(0, 200);
    const iconColor = /^#[0-9a-fA-F]{6}$/.test(body.icon_color || '') ? body.icon_color : '#5865f2';
    if (name.length < 2) return sendJson(res, 400, { error: 'Server name must be at least 2 characters.' });

    const inviteCode = crypto.randomBytes(4).toString('hex').toUpperCase();
    const result = db.prepare(`
      INSERT INTO servers (name, description, icon_color, invite_code, owner_id, created_at)
      VALUES (?, ?, ?, ?, ?, ?)
    `).run(name, description, iconColor, inviteCode, currentUser.id, new Date().toISOString());

    const serverId = result.lastInsertRowid;
    db.prepare('INSERT INTO server_members (server_id, user_id, role) VALUES (?, ?, ?)').run(serverId, currentUser.id, 'owner');
    const insertChan = db.prepare('INSERT INTO server_channels (server_id, name, topic) VALUES (?, ?, ?)');
    insertChan.run(serverId, 'general', 'General chat for everyone');
    insertChan.run(serverId, 'media', 'Share pictures and videos');

    const serverRow = db.prepare('SELECT * FROM servers WHERE id = ?').get(serverId);
    return sendJson(res, 201, { server: serverRow });
  }

  if (pathname === '/api/servers/join' && method === 'POST') {
    if (!currentUser) return sendJson(res, 401, { error: 'Please sign in to join a server.' });
    const body = await readJsonBody(req);
    let serverRow = null;
    if (body.invite_code) {
      serverRow = db.prepare('SELECT * FROM servers WHERE UPPER(invite_code) = ?').get(String(body.invite_code).trim().toUpperCase());
    } else if (body.server_id) {
      serverRow = db.prepare('SELECT * FROM servers WHERE id = ?').get(Number(body.server_id));
    }
    if (!serverRow) return sendJson(res, 404, { error: 'Server or invite code not found.' });

    db.prepare('INSERT OR IGNORE INTO server_members (server_id, user_id, role) VALUES (?, ?, ?)').run(serverRow.id, currentUser.id, 'member');
    return sendJson(res, 200, { server: serverRow });
  }

  const serverLeaveMatch = pathname.match(/^\/api\/servers\/(\d+)\/leave$/);
  if (serverLeaveMatch && method === 'POST') {
    if (!currentUser) return sendJson(res, 401, { error: 'Unauthorized' });
    const serverId = Number(serverLeaveMatch[1]);
    const srv = db.prepare('SELECT * FROM servers WHERE id = ?').get(serverId);
    if (!srv) return sendJson(res, 404, { error: 'Server not found' });
    if (srv.owner_id === currentUser.id) {
      db.prepare('DELETE FROM servers WHERE id = ?').run(serverId);
      return sendJson(res, 200, { deleted: true });
    }
    db.prepare('DELETE FROM server_members WHERE server_id = ? AND user_id = ?').run(serverId, currentUser.id);
    return sendJson(res, 200, { left: true });
  }

  const serverDetailMatch = pathname.match(/^\/api\/servers\/(\d+)$/);
  if (serverDetailMatch && method === 'GET') {
    const serverId = Number(serverDetailMatch[1]);
    const srv = db.prepare('SELECT * FROM servers WHERE id = ?').get(serverId);
    if (!srv) return sendJson(res, 404, { error: 'Server not found' });

    const channels = db.prepare('SELECT * FROM server_channels WHERE server_id = ? ORDER BY id ASC').all(serverId);
    const members = db.prepare(`
      SELECT sm.role, u.id, u.username, u.display_name, u.avatar_url, u.avatar_decoration, u.nitro_badge, u.name_style, u.theme_primary
      FROM server_members sm
      JOIN users u ON u.id = sm.user_id
      WHERE sm.server_id = ?
      ORDER BY CASE WHEN sm.role = 'owner' THEN 0 ELSE 1 END, u.id ASC
    `).all(serverId);

    const isMember = currentUser ? members.some((m) => m.id === currentUser.id) : false;
    return sendJson(res, 200, { server: srv, channels, members, is_member: isMember });
  }

  const serverChannelMatch = pathname.match(/^\/api\/servers\/(\d+)\/channels$/);
  if (serverChannelMatch && method === 'POST') {
    if (!currentUser) return sendJson(res, 401, { error: 'Please sign in.' });
    const serverId = Number(serverChannelMatch[1]);
    const member = db.prepare('SELECT 1 FROM server_members WHERE server_id = ? AND user_id = ?').get(serverId, currentUser.id);
    if (!member) return sendJson(res, 403, { error: 'Join the server first to create channels.' });

    const body = await readJsonBody(req);
    const rawName = String(body.name || '').trim().toLowerCase().replace(/[^a-z0-9-_]/g, '-').replace(/-+/g, '-').slice(0, 32);
    const topic = String(body.topic || '').trim().slice(0, 120);
    if (!rawName) return sendJson(res, 400, { error: 'Channel name is required.' });

    const resChan = db.prepare('INSERT INTO server_channels (server_id, name, topic) VALUES (?, ?, ?)').run(serverId, rawName, topic);
    const channel = db.prepare('SELECT * FROM server_channels WHERE id = ?').get(resChan.lastInsertRowid);
    return sendJson(res, 201, { channel });
  }

  const channelMsgMatch = pathname.match(/^\/api\/channels\/(\d+)\/messages$/);
  if (channelMsgMatch && method === 'GET') {
    const channelId = Number(channelMsgMatch[1]);
    const messages = db.prepare(`
      SELECT cm.*, u.username, u.display_name, u.avatar_url, u.avatar_decoration, u.nitro_badge, u.name_style, u.theme_primary
      FROM channel_messages cm
      JOIN users u ON u.id = cm.user_id
      WHERE cm.channel_id = ?
      ORDER BY cm.id ASC
      LIMIT 200
    `).all(channelId);
    return sendJson(res, 200, { messages });
  }

  if (channelMsgMatch && method === 'POST') {
    if (!currentUser) return sendJson(res, 401, { error: 'Please sign in to chat.' });
    const channelId = Number(channelMsgMatch[1]);
    const chan = db.prepare('SELECT * FROM server_channels WHERE id = ?').get(channelId);
    if (!chan) return sendJson(res, 404, { error: 'Channel not found' });

    const member = db.prepare('SELECT 1 FROM server_members WHERE server_id = ? AND user_id = ?').get(chan.server_id, currentUser.id);
    if (!member) return sendJson(res, 403, { error: 'Join the server to send messages.' });

    const body = await readJsonBody(req);
    const content = String(body.content || '').trim().slice(0, 2000);
    const mediaUrl = String(body.media_url || '').trim();
    if (!content && !mediaUrl) return sendJson(res, 400, { error: 'Message cannot be empty.' });

    const result = db.prepare(`
      INSERT INTO channel_messages (channel_id, user_id, content, media_url, created_at)
      VALUES (?, ?, ?, ?, ?)
    `).run(channelId, currentUser.id, content, mediaUrl, new Date().toISOString());

    const msg = db.prepare(`
      SELECT cm.*, u.username, u.display_name, u.avatar_url, u.avatar_decoration, u.nitro_badge, u.name_style, u.theme_primary
      FROM channel_messages cm JOIN users u ON u.id = cm.user_id WHERE cm.id = ?
    `).get(result.lastInsertRowid);

    return sendJson(res, 201, { message: msg });
  }

  // ---------- Live Streams (Twitch / TikTok style) ----------
  if (pathname === '/api/streams' && method === 'GET') {
    const rows = db.prepare(`
      SELECT st.*, u.username, u.display_name, u.avatar_url, u.avatar_decoration, u.nitro_badge, u.name_style, u.theme_primary
      FROM streams st
      JOIN users u ON u.id = st.user_id
      WHERE st.is_live = 1
      ORDER BY st.id DESC
    `).all();
    return sendJson(res, 200, { streams: rows });
  }

  if (pathname === '/api/streams' && method === 'POST') {
    if (!currentUser) return sendJson(res, 401, { error: 'Please sign in to go live.' });
    const body = await readJsonBody(req);
    const title = String(body.title || '').trim().slice(0, 100);
    const category = String(body.category || 'Gaming').trim().slice(0, 32);
    const sourceType = ['camera', 'screen'].includes(body.source_type) ? body.source_type : 'screen';
    if (!title) return sendJson(res, 400, { error: 'Stream title is required.' });

    // End any previous live streams by this user
    db.prepare('UPDATE streams SET is_live = 0 WHERE user_id = ?').run(currentUser.id);
    const result = db.prepare(`
      INSERT INTO streams (user_id, title, category, source_type, is_live, viewer_count, created_at)
      VALUES (?, ?, ?, ?, 1, 1, ?)
    `).run(currentUser.id, title, category, sourceType, new Date().toISOString());

    const stream = db.prepare(`
      SELECT st.*, u.username, u.display_name, u.avatar_url, u.avatar_decoration, u.nitro_badge, u.name_style, u.theme_primary
      FROM streams st JOIN users u ON u.id = st.user_id WHERE st.id = ?
    `).get(result.lastInsertRowid);
    return sendJson(res, 201, { stream });
  }

  const streamEndMatch = pathname.match(/^\/api\/streams\/(\d+)\/end$/);
  if (streamEndMatch && method === 'POST') {
    if (!currentUser) return sendJson(res, 401, { error: 'Unauthorized' });
    const streamId = Number(streamEndMatch[1]);
    db.prepare('UPDATE streams SET is_live = 0 WHERE id = ? AND user_id = ?').run(streamId, currentUser.id);
    return sendJson(res, 200, { ok: true });
  }

  const streamMsgMatch = pathname.match(/^\/api\/streams\/(\d+)\/messages$/);
  if (streamMsgMatch && method === 'GET') {
    const streamId = Number(streamMsgMatch[1]);
    const messages = db.prepare(`
      SELECT sm.*, u.username, u.display_name, u.nitro_badge, u.name_style, u.theme_primary
      FROM stream_messages sm
      JOIN users u ON u.id = sm.user_id
      WHERE sm.stream_id = ?
      ORDER BY sm.id DESC
      LIMIT 80
    `).all(streamId).reverse();
    return sendJson(res, 200, { messages });
  }

  if (streamMsgMatch && method === 'POST') {
    if (!currentUser) return sendJson(res, 401, { error: 'Please sign in to chat.' });
    const streamId = Number(streamMsgMatch[1]);
    const body = await readJsonBody(req);
    const content = String(body.content || '').trim().slice(0, 300);
    if (!content) return sendJson(res, 400, { error: 'Message cannot be empty.' });
    const resMsg = db.prepare(`
      INSERT INTO stream_messages (stream_id, user_id, content, created_at)
      VALUES (?, ?, ?, ?)
    `).run(streamId, currentUser.id, content, new Date().toISOString());
    const msg = db.prepare(`
      SELECT sm.*, u.username, u.display_name, u.nitro_badge, u.name_style, u.theme_primary
      FROM stream_messages sm JOIN users u ON u.id = sm.user_id WHERE sm.id = ?
    `).get(resMsg.lastInsertRowid);
    return sendJson(res, 201, { message: msg });
  }

  // ---------- WebRTC Signaling (DM Calls, Screenshare, Live Streams) ----------
  if (pathname === '/api/rtc/signal' && method === 'POST') {
    if (!currentUser) return sendJson(res, 401, { error: 'Unauthorized' });
    const body = await readJsonBody(req);
    const to = Number(body.to);
    if (!to) return sendJson(res, 400, { error: 'Recipient user ID required.' });
    pushRtcSignal(to, {
      from: currentUser.id,
      from_username: currentUser.username,
      from_display_name: currentUser.display_name,
      kind: body.kind, // 'call_offer' | 'call_answer' | 'call_ice' | 'call_hangup' | 'stream_join' | 'stream_offer' | 'stream_answer' | 'stream_ice' | 'stream_end'
      stream_id: body.stream_id || null,
      call_mode: body.call_mode || null,
      payload: body.payload || null,
      ts: Date.now(),
    });
    return sendJson(res, 200, { ok: true });
  }

  if (pathname === '/api/rtc/poll' && method === 'GET') {
    if (!currentUser) return sendJson(res, 200, { signals: [] });
    const signals = rtcQueues.get(currentUser.id) || [];
    rtcQueues.set(currentUser.id, []);
    return sendJson(res, 200, { signals });
  }

  return sendJson(res, 404, { error: 'Not found' });
}

function serveStatic(req, res, pathname) {
  let filePath;
  if (pathname.startsWith('/uploads/')) {
    const safeName = path.basename(pathname);
    filePath = path.join(UPLOADS_DIR, safeName);
  } else {
    const rel = pathname === '/' ? 'index.html' : pathname.replace(/^\/+/, '');
    filePath = path.join(PUBLIC_DIR, rel);
    if (!filePath.startsWith(PUBLIC_DIR)) {
      res.writeHead(403);
      return res.end('Forbidden');
    }
  }

  if (!fs.existsSync(filePath) || fs.statSync(filePath).isDirectory()) {
    filePath = path.join(PUBLIC_DIR, 'index.html');
  }

  const ext = path.extname(filePath).toLowerCase();
  const mime = MIME_TYPES[ext] || 'application/octet-stream';
  const stat = fs.statSync(filePath);

  // Support Range requests for smooth HTML5 video seeking!
  const range = req.headers.range;
  if (range && (ext === '.mp4' || ext === '.webm' || ext === '.mov' || ext === '.ogg')) {
    const parts = range.replace(/bytes=/, '').split('-');
    const start = parseInt(parts[0], 10);
    const end = parts[1] ? parseInt(parts[1], 10) : stat.size - 1;
    const chunksize = end - start + 1;
    res.writeHead(206, {
      'Content-Range': `bytes ${start}-${end}/${stat.size}`,
      'Accept-Ranges': 'bytes',
      'Content-Length': chunksize,
      'Content-Type': mime,
    });
    fs.createReadStream(filePath, { start, end }).pipe(res);
    return;
  }

  res.writeHead(200, {
    'Content-Type': mime,
    'Content-Length': stat.size,
  });
  fs.createReadStream(filePath).pipe(res);
}

const server = http.createServer(async (req, res) => {
  try {
    const urlObj = new URL(req.url, `http://${req.headers.host || 'localhost'}`);
    if (urlObj.pathname.startsWith('/api/')) {
      await handleApi(req, res, urlObj);
    } else {
      serveStatic(req, res, urlObj.pathname);
    }
  } catch (err) {
    console.error('Server error:', err);
    if (!res.headersSent) {
      sendJson(res, 500, { error: err.message || 'Internal server error' });
    }
  }
});

server.listen(PORT, () => {
  console.log(`Shaqarigram running at http://localhost:${PORT}`);
});

// Start: node server.js   (Tank_Game.html muss im selben Ordner liegen)
const http = require('http'), fs = require('fs'), path = require('path'), crypto = require('crypto');
const PORT = process.env.PORT || 3000, WAIT = Number(process.env.LOBBY_SECONDS || 30);
const DB = path.join(__dirname, 'users.json');
// Dauerhafter Speicher: Upstash Redis, wenn beide Variablen gesetzt sind, sonst users.json
const REDIS_URL = process.env.UPSTASH_REDIS_REST_URL, REDIS_TOKEN = process.env.UPSTASH_REDIS_REST_TOKEN;
const users = new Map();
async function redis(command) {
    const r = await fetch(REDIS_URL, { method: 'POST', headers: { Authorization: 'Bearer ' + REDIS_TOKEN }, body: JSON.stringify(command), signal: AbortSignal.timeout(10000) });
    const data = await r.json();
    if (!r.ok || data.error) throw new Error('Datenbank: ' + (data.error || r.status));
    return data.result;
}
async function load() {
    let saved = {};
    if (REDIS_URL && REDIS_TOKEN) saved = JSON.parse(await redis(['GET', 'tank-users']) || '{}');
    else try { saved = JSON.parse(fs.readFileSync(DB)); }
    catch (e) { if (fs.existsSync(DB)) { console.error('users.json ist beschädigt, sichere Kopie als users.json.kaputt'); fs.renameSync(DB, DB + '.kaputt'); } }
    Object.entries(saved).forEach(([k, v]) => users.set(k, v));
    console.log(users.size + ' Konten geladen (' + (REDIS_URL && REDIS_TOKEN ? 'Datenbank' : 'users.json, auf Render nicht dauerhaft') + ')');
}
// Schreibvorgänge nacheinander, mehrere Änderungen werden zusammengefasst
let dirty = false, writing = Promise.resolve();
function flush() {
    writing = writing.then(async () => {
        if (!dirty) return;
        dirty = false;
        try { await redis(['SET', 'tank-users', JSON.stringify(Object.fromEntries(users))]); }
        catch (e) { dirty = true; console.error(e.message); setTimeout(flush, 5000); }
    });
    return writing;
}
function save() {
    if (REDIS_URL && REDIS_TOKEN) { dirty = true; setTimeout(flush, 1000); return; }
    fs.writeFileSync(DB + '.tmp', JSON.stringify(Object.fromEntries(users)));
    fs.renameSync(DB + '.tmp', DB); // nie halb geschriebene Datei
}
// Render schickt SIGTERM vor dem Abschalten: noch schnell speichern
process.on('SIGTERM', () => flush().then(() => process.exit(0)));

// Ein unerwarteter Fehler soll nicht den ganzen Server beenden
process.on('uncaughtException', e => console.error(e));
const sessions = new Map(), streams = new Map(); // token -> name, name -> SSE-Antwort
let lobby = null;
const matches = new Map(); // name -> Match

const SKINS = ['mammut', 'falke', 'ufo', 'spinne', 'igel', 'blitz'], PRICE = 25;
const userOf = name => users.get(name.toLowerCase());
function sendProfile(name, got) {
    const u = userOf(name);
    send(name, { type: 'profile', gold: u.gold || 0, skins: (u.skins || []).filter(k => SKINS.includes(k)), equipped: SKINS.includes(u.equipped) ? u.equipped : null, got });
}
function addGold(name, amount) {
    const u = userOf(name);
    u.gold = (u.gold || 0) + amount;
    save(); sendProfile(name);
}
function buy(name) {
    const u = userOf(name), open = SKINS.filter(k => !(u.skins || []).includes(k));
    if ((u.gold || 0) < PRICE || !open.length) return sendProfile(name);
    const got = open[crypto.randomInt(open.length)];
    u.gold -= PRICE; u.skins = [...(u.skins || []), got];
    save(); sendProfile(name, got);
}
function equip(name, skin) {
    const u = userOf(name);
    if (skin === null || (u.skins || []).includes(skin)) { u.equipped = skin; save(); }
    sendProfile(name);
}
// 5 Gold pro Kill, 25 für den Sieg. Die Panzer 0..n-1 gehören den Spielern in roster.
function reward(m, state) {
    m.roster.forEach((n, i) => {
        const kills = state.tanks[i][8];
        if (kills > m.paid[i]) { addGold(n, 5 * (kills - m.paid[i])); m.paid[i] = kills; }
    });
    if (!state.over || m.over) return;
    const alive = state.tanks.map((t, i) => i).filter(i => !state.tanks[i][5]);
    if (alive.length === 1 && alive[0] < m.roster.length) addGold(m.roster[alive[0]], 25);
}

const send = (name, msg) => streams.get(name)?.write(`data: ${JSON.stringify(msg)}\n\n`);
const hash = (pw, salt) => crypto.scryptSync(pw, salt, 32).toString('hex');

function auth({ type, name, pw }) {
    if (!/^[A-Za-z0-9_]{3,16}$/.test(name)) return { error: 'Name: 3 bis 16 Buchstaben oder Zahlen' };
    if (typeof pw !== 'string' || pw.length < 4) return { error: 'Passwort: mindestens 4 Zeichen' };
    const key = name.toLowerCase(), u = users.get(key);
    if (type === 'register') {
        if (u) return { error: 'Name ist schon vergeben' };
        const salt = crypto.randomBytes(16).toString('hex');
        users.set(key, { name, salt, hash: hash(pw, salt) });
        save();
    } else if (!u || hash(pw, u.salt) !== u.hash) return { error: 'Name oder Passwort falsch' };
    const token = crypto.randomBytes(24).toString('hex');
    sessions.set(token, users.get(key).name);
    return { token, name: users.get(key).name };
}

function updateLobby() {
    lobby.players.forEach(n => send(n, { type: 'lobby', players: lobby.players, seconds: Math.ceil((lobby.end - Date.now()) / 1000) }));
}
function startMatch() {
    const match = { players: lobby.players, roster: [...lobby.players], paid: lobby.players.map(() => 0), host: lobby.players[0], over: false };
    clearTimeout(lobby.timer); lobby = null;
    match.players.forEach(n => { matches.set(n, match); send(n, { type: 'start', host: match.host, players: match.players, skins: match.roster.map(p => SKINS.includes(userOf(p).equipped) ? userOf(p).equipped : null) }); });
}
function join(name) {
    if (matches.has(name) || lobby?.players.includes(name)) return;
    if (!lobby) lobby = { players: [], end: Date.now() + WAIT * 1000, timer: setTimeout(startMatch, WAIT * 1000) };
    lobby.players.push(name);
    updateLobby();
    if (lobby.players.length === 20) startMatch();
}
function leave(name) {
    if (lobby?.players.includes(name)) {
        lobby.players = lobby.players.filter(n => n !== name);
        if (lobby.players.length) updateLobby(); else { clearTimeout(lobby.timer); lobby = null; }
    }
    const m = matches.get(name);
    if (!m) return;
    matches.delete(name);
    if (m.over) return;
    if (name !== m.host) return send(m.host, { type: 'left', name });
    // Host ist weg: der nächste Spieler übernimmt die Berechnung
    m.players = m.players.filter(n => matches.get(n) === m);
    if (!m.players.length) return;
    m.host = m.players[0];
    m.players.forEach(n => send(n, { type: 'host', host: m.host, players: m.players }));
}
function handle(name, msg) {
    if (msg.type === 'join') return join(name);
    if (msg.type === 'leave') return leave(name);
    if (msg.type === 'buy') return buy(name);
    if (msg.type === 'equip') return equip(name, msg.skin);
    const m = matches.get(name);
    if (!m) return;
    if (name === m.host) { // Spielstand vom Host an alle anderen
        if (msg.type === 'state') reward(m, msg);
        if (msg.over) m.over = true;
        m.players.forEach(n => { if (n !== name && matches.get(n) === m) send(n, msg); });
    } else if (msg.type === 'input') send(m.host, { ...msg, name });
}

// Lebenszeichen, damit Router und Tunnel die Verbindung nicht trennen
setInterval(() => streams.forEach(res => res.write(': ping\n\n')), 15000);

const server = http.createServer((req, res) => {
    const url = new URL(req.url, 'http://x');
    if (req.method === 'GET' && url.pathname === '/') {
        res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8' });
        return fs.createReadStream(path.join(__dirname, 'Tank_Game.html')).on('error', () => res.end('Tank_Game.html fehlt neben server.js')).pipe(res);
    }
    if (req.method === 'GET' && url.pathname === '/events') {
        const name = sessions.get(url.searchParams.get('token'));
        if (!name) return res.writeHead(401).end();
        streams.get(name)?.end();
        res.writeHead(200, { 'Content-Type': 'text/event-stream', 'Cache-Control': 'no-cache' });
        res.write(': ok\n\n');
        streams.set(name, res);
        sendProfile(name);
        return req.on('close', () => { if (streams.get(name) === res) { streams.delete(name); leave(name); } });
    }
    let body = '';
    req.on('data', d => { body += d; if (body.length > 1e5) req.destroy(); });
    req.on('end', () => {
        let out = {};
        try {
            const data = JSON.parse(body);
            if (url.pathname === '/auth') out = auth(data);
            else if (url.pathname === '/msg' && sessions.has(data.token)) handle(sessions.get(data.token), data.msg);
            else out = { error: 'Bitte neu anmelden' };
        } catch { out = { error: 'Ungültige Anfrage' }; }
        res.writeHead(200, { 'Content-Type': 'application/json' });
        res.end(JSON.stringify(out));
    });
});
// Port belegt o. Ä.: beenden, damit start.bat es erneut versucht
server.on('error', e => { console.error(e.message); process.exit(1); });
// Erst laden, dann starten: sonst würden vorhandene Konten überschrieben
load().then(() => server.listen(PORT, () => console.log(`Spiel läuft auf http://localhost:${PORT}`))).catch(e => { console.error(e.message); process.exit(1); });

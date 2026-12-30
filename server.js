// Start: node server.js   (Tank_Game.html muss im selben Ordner liegen)
const http = require('http'), fs = require('fs'), path = require('path'), crypto = require('crypto');
const PORT = process.env.PORT || 3000, WAIT = Number(process.env.LOBBY_SECONDS || 30);
const DB = path.join(__dirname, 'users.json');
let saved = {};
try { saved = JSON.parse(fs.readFileSync(DB)); }
catch (e) { if (fs.existsSync(DB)) { console.error('users.json ist beschädigt, sichere Kopie als users.json.kaputt'); fs.renameSync(DB, DB + '.kaputt'); } }
const users = new Map(Object.entries(saved));
// Ein unerwarteter Fehler soll nicht den ganzen Server beenden
process.on('uncaughtException', e => console.error(e));
const sessions = new Map(), streams = new Map(); // token -> name, name -> SSE-Antwort
let lobby = null;
const matches = new Map(); // name -> Match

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
        fs.writeFileSync(DB + '.tmp', JSON.stringify(Object.fromEntries(users)));
        fs.renameSync(DB + '.tmp', DB); // nie halb geschriebene Datei
    } else if (!u || hash(pw, u.salt) !== u.hash) return { error: 'Name oder Passwort falsch' };
    const token = crypto.randomBytes(24).toString('hex');
    sessions.set(token, users.get(key).name);
    return { token, name: users.get(key).name };
}

function updateLobby() {
    lobby.players.forEach(n => send(n, { type: 'lobby', players: lobby.players, seconds: Math.ceil((lobby.end - Date.now()) / 1000) }));
}
function startMatch() {
    const match = { players: lobby.players, host: lobby.players[0], over: false };
    clearTimeout(lobby.timer); lobby = null;
    match.players.forEach(n => { matches.set(n, match); send(n, { type: 'start', host: match.host, players: match.players }); });
}
function join(name) {
    if (matches.has(name) || lobby?.players.includes(name)) return;
    if (!lobby) lobby = { players: [], end: Date.now() + WAIT * 1000, timer: setTimeout(startMatch, WAIT * 1000) };
    lobby.players.push(name);
    updateLobby();
    if (lobby.players.length === 10) startMatch();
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
    const m = matches.get(name);
    if (!m) return;
    if (name === m.host) { // Spielstand vom Host an alle anderen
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
server.listen(PORT, () => console.log(`Spiel läuft auf http://localhost:${PORT}`));

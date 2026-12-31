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
const matches = new Map(); // name -> Match

// Skin -> Chance in Prozent (zusammen 100)
const CHANCE = { mammut: 30, falke: 30, spinne: 15, igel: 15, ufo: 7, blitz: 3 };
const SKINS = Object.keys(CHANCE), PRICE = 25;
function roll() {
    let n = crypto.randomInt(100);
    return SKINS.find(k => (n -= CHANCE[k]) < 0);
}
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
    const u = userOf(name);
    if ((u.gold || 0) < PRICE) return sendProfile(name);
    const got = roll();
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
    m.roster.forEach((n, i) => { if (m.teams[i] === state.winnerTeam) addGold(n, 25); });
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

// Modus -> Teamgröße und Panzer pro Runde
const MODES = { solo: { size: 1, total: 20 }, duo: { size: 2, total: 20 }, trio: { size: 3, total: 21 }, team: { size: 4, total: 20 } };
const lobbies = new Map(); // Modus -> Lobby
const parties = new Map(); // Name -> Gruppe { leader, members }
const invites = new Map(); // Name -> Set der Einladenden

function social(name) {
    const u = userOf(name), p = parties.get(name);
    send(name, { type: 'social', friends: (u.friends || []).map(n => ({ name: n, online: streams.has(n) })), requests: u.requests || [],
        invites: [...(invites.get(name) || [])], party: p ? { leader: p.leader, members: p.members } : null });
}
const notice = (name, text) => send(name, { type: 'notice', text });
function leaveParty(name) {
    const p = parties.get(name);
    if (!p) return;
    parties.delete(name);
    p.members = p.members.filter(n => n !== name);
    if (p.leader === name) p.leader = p.members[0];
    if (p.members.length === 1) parties.delete(p.members[0]);
    [name, ...p.members].forEach(social);
}
function friendAction(name, msg) {
    const me = userOf(name), other = typeof msg.name === 'string' && userOf(msg.name.trim());
    if (msg.type === 'party-leave') return leaveParty(name);
    if (!other || other === me) return notice(name, 'Diesen Spieler gibt es nicht');
    const o = other.name, friends = (me.friends || []).includes(o);
    if (msg.type === 'friend-add') {
        if (friends) return notice(name, o + ' ist schon dein Freund');
        if ((me.requests || []).includes(o)) return friendAction(name, { type: 'friend-accept', name: o });
        other.requests = [...new Set([...(other.requests || []), name])];
        notice(name, 'Anfrage an ' + o + ' geschickt'); notice(o, name + ' will dein Freund sein (siehe Freunde)');
    } else if (msg.type === 'friend-accept') {
        if (!(me.requests || []).includes(o)) return;
        me.requests = me.requests.filter(n => n !== o);
        me.friends = [...new Set([...(me.friends || []), o])];
        other.friends = [...new Set([...(other.friends || []), name])];
    } else if (msg.type === 'friend-remove') {
        me.friends = (me.friends || []).filter(n => n !== o); me.requests = (me.requests || []).filter(n => n !== o);
        other.friends = (other.friends || []).filter(n => n !== name);
    } else if (msg.type === 'invite') {
        if (!friends || !streams.has(o)) return notice(name, o + ' ist nicht online');
        const p = parties.get(name);
        if (p && p.leader !== name) return notice(name, 'Nur der Gruppenleiter kann einladen');
        if (p && p.members.length >= 4) return notice(name, 'Die Gruppe ist voll (4)');
        if (!invites.has(o)) invites.set(o, new Set());
        invites.get(o).add(name);
        notice(name, o + ' eingeladen'); notice(o, name + ' lädt dich in eine Gruppe ein (siehe Freunde)');
        return social(o);
    } else if (msg.type === 'party-join') {
        if (!invites.get(name)?.delete(o) || !streams.has(o)) return social(name);
        leaveParty(name);
        let p = parties.get(o);
        if (!p) { p = { leader: o, members: [o] }; parties.set(o, p); }
        if (p.leader !== o || p.members.length >= 4) return notice(name, 'Die Gruppe ist voll oder nicht mehr offen');
        p.members.push(name); parties.set(name, p);
        return p.members.forEach(social);
    }
    save(); social(name); social(o);
}

// Gruppen auf Teams verteilen: große zuerst, Einzelne füllen Lücken auf
function makeTeams(groups, size) {
    const teams = [];
    [...groups].sort((a, b) => b.length - a.length).forEach(g => {
        const team = teams.find(x => x.length + g.length <= size);
        if (team) team.push(...g); else teams.push([...g]);
    });
    return teams;
}
const inLobby = name => [...lobbies.values()].find(l => l.groups.some(g => g.includes(name)));
function updateLobby(l) {
    const players = l.groups.flat();
    players.forEach(n => send(n, { type: 'lobby', players, seconds: Math.ceil((l.end - Date.now()) / 1000) }));
}
function startMatch(mode) {
    const l = lobbies.get(mode);
    clearTimeout(l.timer); lobbies.delete(mode);
    const { size, total } = MODES[mode], packed = makeTeams(l.groups, size);
    const roster = packed.flat(), teams = packed.flatMap((team, i) => team.map(() => i));
    const match = { players: roster, roster: [...roster], teams, paid: roster.map(() => 0), host: roster[0], over: false };
    roster.forEach(n => {
        matches.set(n, match);
        send(n, { type: 'start', host: match.host, players: roster, teams, size, total, skins: roster.map(p => SKINS.includes(userOf(p).equipped) ? userOf(p).equipped : null) });
    });
}
function join(name, mode) {
    const config = MODES[mode];
    const p = parties.get(name), group = p ? [...p.members] : [name];
    if (!config) return;
    if (p && p.leader !== name) return notice(name, 'Nur der Gruppenleiter kann starten');
    if (group.length > config.size) return send(name, { type: 'refused', text: 'Deine Gruppe ist zu groß für diesen Modus' });
    const busy = group.find(n => matches.has(n) || inLobby(n));
    if (busy) return send(name, { type: 'refused', text: busy + ' ist noch in einer Runde' });
    let l = lobbies.get(mode);
    if (l && (l.groups.flat().length + group.length > config.total || makeTeams([...l.groups, group], config.size).length > config.total / config.size)) { startMatch(mode); l = null; }
    if (!l) { l = { groups: [], end: Date.now() + WAIT * 1000, timer: setTimeout(() => startMatch(mode), WAIT * 1000) }; lobbies.set(mode, l); }
    l.groups.push(group);
    updateLobby(l);
    if (l.groups.flat().length === config.total) startMatch(mode);
}
function leave(name) {
    for (const [mode, l] of lobbies) {
        if (!l.groups.some(g => g.includes(name))) continue;
        l.groups = l.groups.map(g => g.filter(n => n !== name)).filter(g => g.length);
        if (l.groups.length) updateLobby(l); else { clearTimeout(l.timer); lobbies.delete(mode); }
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
    if (msg.type === 'join') return join(name, msg.mode);
    if (/^(friend-(add|accept|remove)|invite|party-(join|leave))$/.test(msg.type)) return friendAction(name, msg);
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
        social(name); (userOf(name).friends || []).forEach(social);
        return req.on('close', () => { if (streams.get(name) === res) { streams.delete(name); leave(name); leaveParty(name); (userOf(name).friends || []).forEach(social); } });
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

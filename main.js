'use strict';

const { app, BrowserWindow, ipcMain, dialog, shell, Menu } = require('electron');
const path = require('path');
const fs = require('fs');
const fsp = fs.promises;
const crypto = require('crypto');
const { spawn } = require('child_process');
const { Readable } = require('stream');
const { pipeline } = require('stream/promises');
const { pathToFileURL } = require('url');
const extractZip = require('extract-zip');
const config = require('./config');

const PLATFORM = { win32: 'windows', darwin: 'mac', linux: 'linux' }[process.platform] || process.platform;

let win = null;
const jobs = new Map();     // id -> AbortController (instalaciones en curso)
const running = new Map();  // id -> { child, startedAt }

/* ------------------------------------------------------------------ */
/* Almacenamiento local                                                */
/* ------------------------------------------------------------------ */

const userData = () => app.getPath('userData');
const settingsFile = () => path.join(userData(), 'settings.json');
const installedFile = () => path.join(userData(), 'installed.json');
const cacheFile = () => path.join(userData(), 'catalog-cache.json');

async function readJson(file, fallback) {
    try { return JSON.parse(await fsp.readFile(file, 'utf8')); } catch { return fallback; }
}
async function writeJson(file, data) {
    await fsp.mkdir(path.dirname(file), { recursive: true });
    const tmp = file + '.tmp';
    await fsp.writeFile(tmp, JSON.stringify(data, null, 2));
    await fsp.rename(tmp, file);
}

async function getSettings() {
    const s = await readJson(settingsFile(), {});
    return {
        catalogUrl: typeof s.catalogUrl === 'string' ? s.catalogUrl : config.catalogUrl,
        gamesDir: s.gamesDir || path.join(userData(), 'games')
    };
}
async function setSettings(patch) {
    const current = await getSettings();
    const next = { ...current };
    if (typeof patch.catalogUrl === 'string') next.catalogUrl = patch.catalogUrl.trim();
    if (typeof patch.gamesDir === 'string' && patch.gamesDir) next.gamesDir = patch.gamesDir;
    await writeJson(settingsFile(), next);
    return next;
}

const getInstalledDb = () => readJson(installedFile(), {});
const saveInstalledDb = (db) => writeJson(installedFile(), db);

/* ------------------------------------------------------------------ */
/* Catálogo                                                            */
/* ------------------------------------------------------------------ */

const isAbsoluteUrl = (v) => /^[a-z][a-z0-9+.-]*:/i.test(v);

function resolveAssets(catalog, base) {
    const fix = (v) => (typeof v === 'string' && v && !isAbsoluteUrl(v) ? new URL(v, base).href : v);
    for (const g of catalog.games) {
        g.cover = fix(g.cover);
        g.hero = fix(g.hero);
        if (Array.isArray(g.screenshots)) g.screenshots = g.screenshots.map(fix);
        if (g.downloads) for (const k of Object.keys(g.downloads)) g.downloads[k].url = fix(g.downloads[k].url);
    }
    return catalog;
}

function validateCatalog(data) {
    if (!data || !Array.isArray(data.games)) throw new Error('El catálogo no tiene la lista "games".');
    const seen = new Set();
    data.games = data.games.filter((g) => {
        const ok = g && typeof g.id === 'string' && /^[a-z0-9][a-z0-9-_]*$/i.test(g.id) && typeof g.title === 'string' && !seen.has(g.id);
        if (ok) seen.add(g.id);
        return ok;
    });
    return data;
}

async function loadCatalog() {
    const { catalogUrl } = await getSettings();
    let error = null;

    if (catalogUrl) {
        try {
            const res = await fetch(catalogUrl, { signal: AbortSignal.timeout(8000), headers: { accept: 'application/json' } });
            if (!res.ok) throw new Error(`El servidor respondió ${res.status}`);
            const data = validateCatalog(await res.json());
            await writeJson(cacheFile(), { url: catalogUrl, data });
            return { catalog: resolveAssets(data, catalogUrl), source: 'remote', error: null };
        } catch (e) {
            error = e.message || String(e);
        }
        const cached = await readJson(cacheFile(), null);
        if (cached && cached.url === catalogUrl && cached.data) {
            return { catalog: resolveAssets(validateCatalog(cached.data), catalogUrl), source: 'cache', error };
        }
    }

    const bundledPath = path.join(__dirname, 'catalog.json');
    const bundled = validateCatalog(JSON.parse(await fsp.readFile(bundledPath, 'utf8')));
    return { catalog: resolveAssets(bundled, pathToFileURL(bundledPath).href), source: 'bundled', error };
}

async function findGame(id) {
    const { catalog } = await loadCatalog();
    return catalog.games.find((g) => g.id === id) || null;
}

/* ------------------------------------------------------------------ */
/* Utilidades de ruta                                                  */
/* ------------------------------------------------------------------ */

function isInside(parent, child) {
    const rel = path.relative(parent, child);
    return rel !== '' && !rel.startsWith('..') && !path.isAbsolute(rel);
}

function assertDownloadUrl(u) {
    let url;
    try { url = new URL(u); } catch { throw new Error('La dirección de descarga no es válida.'); }
    const local = ['localhost', '127.0.0.1'].includes(url.hostname);
    if (url.protocol !== 'https:' && !(url.protocol === 'http:' && local)) {
        throw new Error('Solo se permiten descargas por HTTPS.');
    }
    return url.href;
}

async function dirSize(dir) {
    let total = 0;
    for (const entry of await fsp.readdir(dir, { withFileTypes: true })) {
        const p = path.join(dir, entry.name);
        if (entry.isDirectory()) total += await dirSize(p);
        else if (entry.isFile()) total += (await fsp.stat(p)).size;
    }
    return total;
}

/* ------------------------------------------------------------------ */
/* Instalación                                                         */
/* ------------------------------------------------------------------ */

function send(channel, payload) {
    if (win && !win.isDestroyed()) win.webContents.send(channel, payload);
}

async function downloadTo(url, dest, onProgress, signal) {
    const res = await fetch(url, { signal, redirect: 'follow' });
    if (!res.ok || !res.body) throw new Error(`No se pudo descargar (error ${res.status}).`);
    const total = Number(res.headers.get('content-length')) || 0;
    const hash = crypto.createHash('sha256');
    let received = 0;
    let last = 0;
    const body = Readable.fromWeb(res.body);
    body.on('data', (chunk) => {
        received += chunk.length;
        hash.update(chunk);
        const now = Date.now();
        if (now - last > 100) { last = now; onProgress(received, total); }
    });
    await pipeline(body, fs.createWriteStream(dest), { signal });
    onProgress(received, total);
    return hash.digest('hex');
}

async function installGame(id) {
    if (jobs.has(id)) throw new Error('Este juego ya se está instalando.');
    if (running.has(id)) throw new Error('Cierra el juego antes de actualizarlo.');

    const game = await findGame(id);
    if (!game) throw new Error('Ese juego ya no está en el catálogo.');
    const dl = game.downloads && game.downloads[PLATFORM];
    if (!dl || !dl.url || !dl.exe) throw new Error('Este juego todavía no está disponible para tu sistema.');
    const url = assertDownloadUrl(dl.url);

    const { gamesDir } = await getSettings();
    await fsp.mkdir(gamesDir, { recursive: true });
    const finalDir = path.join(gamesDir, id);
    const stageDir = finalDir + '.partial';
    const zipPath = path.join(app.getPath('temp'), `a10-${id}-${Date.now()}.zip`);

    const ctrl = new AbortController();
    jobs.set(id, ctrl);
    const emit = (phase, received = 0, total = 0) => send('install:progress', { id, phase, received, total });

    try {
        emit('download');
        const digest = await downloadTo(url, zipPath, (r, t) => emit('download', r, t), ctrl.signal);

        if (dl.sha256) {
            emit('verify');
            if (digest.toLowerCase() !== String(dl.sha256).toLowerCase()) {
                throw new Error('La descarga no coincide con su firma SHA-256. Puede estar dañada o alterada, así que no se instaló.');
            }
        }

        emit('extract');
        await fsp.rm(stageDir, { recursive: true, force: true });
        await fsp.mkdir(stageDir, { recursive: true });
        await extractZip(zipPath, { dir: stageDir });

        const exeAbs = path.resolve(stageDir, dl.exe);
        if (!isInside(stageDir, exeAbs)) throw new Error('El catálogo apunta a un ejecutable fuera de la carpeta del juego.');
        try { await fsp.access(exeAbs); } catch { throw new Error(`No se encontró "${dl.exe}" dentro del archivo descargado.`); }
        if (process.platform !== 'win32') await fsp.chmod(exeAbs, 0o755).catch(() => {});

        const db = await getInstalledDb();
        const previous = db[id];
        await fsp.rm(finalDir, { recursive: true, force: true });
        await fsp.rename(stageDir, finalDir);

        db[id] = {
            version: game.version || '0.0.0',
            exe: dl.exe,
            args: Array.isArray(dl.args) ? dl.args.map(String) : [],
            installedAt: new Date().toISOString(),
            sizeBytes: await dirSize(finalDir),
            playSeconds: previous ? previous.playSeconds || 0 : 0
        };
        await saveInstalledDb(db);
        emit('done');
        return db[id];
    } catch (err) {
        await fsp.rm(stageDir, { recursive: true, force: true }).catch(() => {});
        if (ctrl.signal.aborted) {
            emit('cancelled');
            throw new Error('Instalación cancelada.');
        }
        emit('error');
        throw err;
    } finally {
        jobs.delete(id);
        fsp.rm(zipPath, { force: true }).catch(() => {});
    }
}

async function uninstallGame(id) {
    if (running.has(id)) throw new Error('Cierra el juego antes de desinstalarlo.');
    const { gamesDir } = await getSettings();
    const dir = path.join(gamesDir, id);
    if (!isInside(gamesDir, dir)) throw new Error('Ruta no válida.');
    await fsp.rm(dir, { recursive: true, force: true });
    const db = await getInstalledDb();
    delete db[id];
    await saveInstalledDb(db);
}

async function playGame(id) {
    if (running.has(id)) return;
    const db = await getInstalledDb();
    const rec = db[id];
    if (!rec) throw new Error('El juego no está instalado.');
    const { gamesDir } = await getSettings();
    const dir = path.join(gamesDir, id);
    const exeAbs = path.resolve(dir, rec.exe);
    if (!isInside(dir, exeAbs)) throw new Error('Ejecutable no válido.');
    try { await fsp.access(exeAbs); } catch { throw new Error('No se encontró el ejecutable. Prueba reinstalando el juego.'); }

    const child = spawn(exeAbs, rec.args || [], { cwd: path.dirname(exeAbs), stdio: 'ignore' });
    const startedAt = Date.now();
    running.set(id, { child, startedAt });
    send('game:state', { id, running: true });

    const finish = async () => {
        if (!running.has(id)) return;
        running.delete(id);
        const seconds = Math.round((Date.now() - startedAt) / 1000);
        const current = await getInstalledDb();
        if (current[id]) {
            current[id].playSeconds = (current[id].playSeconds || 0) + seconds;
            current[id].lastPlayed = new Date().toISOString();
            await saveInstalledDb(current);
        }
        send('game:state', { id, running: false });
    };
    child.on('exit', finish);
    child.on('error', (e) => { send('game:error', { id, message: 'No se pudo abrir el juego: ' + e.message }); finish(); });
}

/* ------------------------------------------------------------------ */
/* IPC                                                                 */
/* ------------------------------------------------------------------ */

function handle(channel, fn) {
    ipcMain.handle(channel, async (_e, ...args) => {
        try { return { ok: true, data: await fn(...args) }; }
        catch (err) { return { ok: false, error: err.message || String(err) }; }
    });
}

handle('catalog:get', async () => ({ ...(await loadCatalog()), platform: PLATFORM }));
handle('installed:list', async () => {
    const db = await getInstalledDb();
    return { installed: db, running: [...running.keys()], installing: [...jobs.keys()] };
});
handle('game:install', (id) => installGame(String(id)));
handle('game:cancel', (id) => { const j = jobs.get(String(id)); if (j) j.abort(); });
handle('game:play', (id) => playGame(String(id)));
handle('game:uninstall', (id) => uninstallGame(String(id)));
handle('settings:get', async () => ({ ...(await getSettings()), defaultCatalogUrl: config.catalogUrl, version: app.getVersion() }));
handle('settings:set', (patch) => setSettings(patch || {}));
handle('settings:chooseFolder', async () => {
    const r = await dialog.showOpenDialog(win, { properties: ['openDirectory', 'createDirectory'], title: 'Carpeta de instalación de juegos' });
    return r.canceled ? null : r.filePaths[0];
});
handle('shell:openExternal', async (url) => {
    const u = new URL(String(url));
    if (u.protocol !== 'https:') throw new Error('Solo se pueden abrir enlaces HTTPS.');
    await shell.openExternal(u.href);
});
handle('shell:openGamesFolder', async () => {
    const { gamesDir } = await getSettings();
    await fsp.mkdir(gamesDir, { recursive: true });
    await shell.openPath(gamesDir);
});

/* ------------------------------------------------------------------ */
/* Ventana                                                             */
/* ------------------------------------------------------------------ */

function createWindow() {
    win = new BrowserWindow({
        width: 1280,
        height: 800,
        minWidth: 960,
        minHeight: 600,
        backgroundColor: '#12082b',
        title: config.storeName,
        icon: path.join(__dirname, 'build', 'icon.png'),
        autoHideMenuBar: true,
        show: false,
        webPreferences: {
            preload: path.join(__dirname, 'preload.js'),
            contextIsolation: true,
            nodeIntegration: false,
            sandbox: true
        }
    });
    Menu.setApplicationMenu(null);
    win.loadFile(path.join(__dirname, 'src', 'index.html'));
    win.once('ready-to-show', () => win.show());

    // La interfaz nunca navega fuera de sí misma: los enlaces se abren en el navegador.
    win.webContents.setWindowOpenHandler(({ url }) => {
        if (url.startsWith('https://')) shell.openExternal(url);
        return { action: 'deny' };
    });
    win.webContents.on('will-navigate', (e) => e.preventDefault());
    win.on('closed', () => { win = null; });
}

if (!app.requestSingleInstanceLock()) {
    app.quit();
} else {
    app.on('second-instance', () => {
        if (win) { if (win.isMinimized()) win.restore(); win.focus(); }
    });
    app.whenReady().then(createWindow);
    app.on('window-all-closed', () => app.quit());
}

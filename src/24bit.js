/**
 * 24bit 无损音乐网 × MusicFree 插件
 *
 * 适用：Android MusicFree（1.x）/ Windows MusicFreeDesktop（1.x）
 * 能力：搜索 / 播放 / 下载 / 歌词
 * 音质：super = 24bit 192kHz（超高音质），high = 24bit 96kHz（高音质）
 *
 * 设计约束：
 * - 站点响应慢且易断流：全局单并发 + 最小间隔 + 重试 + 缓存
 * - 直链带签名、有时效：maxAge 600 秒，失效后重新解析详情页
 * - 不接站内曲库（抽检为模拟数据），只用在线音源（网易镜像）
 */

const axios = require('axios');

const PLATFORM = '24bit';
const BASE = 'https://www.24bit.net';
const UA =
    'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36';

/** 两次站点请求之间的最小间隔（毫秒） */
const MIN_GAP = 800;
/** 滑动窗口：10 分钟内最多 30 次请求 */
const WINDOW_MS = 10 * 60 * 1000;
const WINDOW_MAX = 30;
/** 请求超时：站点后端要回源镜像站，慢的时候 30 秒以上，只能靠上限兜住 */
const API_TIMEOUT = 40000;
const PAGE_TIMEOUT = 40000;
/** 缓存时长 */
const CACHE_SEARCH_TTL = 5 * 60 * 1000;
const CACHE_PAGE_TTL = 10 * 60 * 1000;
/** 直链给 App 的复用时长（秒） */
const SOURCE_MAX_AGE = 600;

let lastRequestAt = 0;
let queue = Promise.resolve();
let windowStamps = [];
let cooldownUntil = 0;

const searchCache = {};
const pageCache = {};
const inflight = {};

const PLACEHOLDER_COVER = /image-static\.segmentfault\.com\//i;

/* ------------------------------------------------------------------ *
 * 基础设施：节流队列 / 缓存 / 请求
 * ------------------------------------------------------------------ */

function sleep(ms) {
    return new Promise(function (resolve) {
        setTimeout(resolve, ms);
    });
}

function pruneWindow() {
    const now = Date.now();
    while (windowStamps.length && now - windowStamps[0] > WINDOW_MS) {
        windowStamps.shift();
    }
}

function makeCooldownError(status) {
    const err = new Error(
        '24bit：站点限流（HTTP ' +
            status +
            '），已暂停请求 5 分钟，请稍后再试',
    );
    err.__noRetry = true;
    return err;
}

/** 所有站点请求都进这个队列：单并发 + 最小间隔 + 窗口上限 */
function enqueue(task) {
    const run = queue.then(function () {
        const now = Date.now();
        if (now < cooldownUntil) {
            return Promise.reject(
                new Error(
                    '24bit：站点限流冷却中，请 ' +
                        Math.ceil((cooldownUntil - now) / 1000) +
                        ' 秒后再试',
                ),
            );
        }
        pruneWindow();
        if (windowStamps.length >= WINDOW_MAX) {
            const err = new Error(
                '24bit：本插件 10 分钟内请求已达上限，请稍后再试',
            );
            err.__noRetry = true;
            return Promise.reject(err);
        }
        const wait = MIN_GAP - (now - lastRequestAt);
        const gate = wait > 0 ? sleep(wait) : Promise.resolve();
        return gate.then(function () {
            lastRequestAt = Date.now();
            windowStamps.push(lastRequestAt);
            return task();
        });
    });
    queue = run.catch(function () {});
    return run;
}

function cacheGet(store, key) {
    const entry = store[key];
    if (!entry) {
        return null;
    }
    if (entry.expire <= Date.now()) {
        delete store[key];
        return null;
    }
    return entry.value;
}

function cacheSet(store, key, value, ttl) {
    const keys = Object.keys(store);
    if (keys.length >= 60) {
        for (let i = 0; i < keys.length; i++) {
            if (Object.keys(store).length <= 30) {
                break;
            }
            if (keys[i] !== key) {
                delete store[keys[i]];
            }
        }
    }
    store[key] = { value: value, expire: Date.now() + ttl };
}

function getToken() {
    try {
        const vars =
            typeof env !== 'undefined' && env.getUserVariables
                ? env.getUserVariables() || {}
                : {};
        const cookie = String(vars.cookie || '');
        const matched = /(?:^|;\s*)token=([^;]+)/.exec(cookie);
        return matched ? matched[1] : '';
    } catch (e) {
        return '';
    }
}

function normalizeError(e) {
    const status = e && e.response ? e.response.status : 0;
    if (status === 429 || status === 403) {
        cooldownUntil = Math.max(cooldownUntil, Date.now() + 5 * 60 * 1000);
        return makeCooldownError(status);
    }
    if (status === 404) {
        const notFound = new Error('24bit：页面不存在');
        notFound.__noRetry = true;
        notFound.__notFound = true;
        return notFound;
    }
    if (status === 502 || status === 503 || status === 504) {
        return new Error('24bit：站点暂时不可用（HTTP ' + status + '）');
    }
    let reason = '网络请求失败';
    let noRetry = !!(e && e.__noRetry);
    if (e && (e.code === 'ECONNABORTED' || /timeout/i.test(e.message || ''))) {
        reason = '请求超时（站点响应过慢）';
        noRetry = true; // 超时重试只会把等待翻倍，还会加重站点负担
    } else if (e && e.message) {
        reason = e.message;
    }
    const err = new Error('24bit：' + reason);
    err.__noRetry = noRetry;
    return err;
}

async function retry(fn, times) {
    let lastError;
    for (let i = 0; i < times; i++) {
        try {
            return await fn();
        } catch (e) {
            lastError = e;
            if (e && e.__noRetry) {
                throw e;
            }
            if (i < times - 1) {
                await sleep(1000 * (i + 1));
            }
        }
    }
    throw lastError;
}

async function apiPost(path, body) {
    return enqueue(async function () {
        const headers = {
            'Content-Type': 'application/json',
            'User-Agent': UA,
            Referer: BASE + '/',
            Origin: BASE,
        };
        // 说明：接口(POST)保持默认压缩 negotiate 即可，实测 3 秒左右返回；
        // 强制 identity 反而会把这个接口拖到超时（页面 GET 则相反，见 getHtml）。
        // 注意：Token 头必须“要么不带、要么带真实值”。
        // 实测带一个空的 Token 头会让服务端一直挂到超时，不带则几秒返回。
        const token = getToken();
        if (token) {
            headers.Token = token;
        }
        try {
            const res = await axios.post(BASE + '/api' + path, body, {
                timeout: API_TIMEOUT,
                headers: headers,
                validateStatus: function (status) {
                    return status === 200;
                },
            });
            return res.data;
        } catch (e) {
            throw normalizeError(e);
        }
    });
}

async function getHtml(path) {
    return enqueue(async function () {
        try {
            const res = await axios.get(BASE + path, {
                timeout: PAGE_TIMEOUT,
                responseType: 'text',
                headers: {
                    'User-Agent': UA,
                    Accept: 'text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8',
                    'Accept-Language': 'zh-CN,zh;q=0.9',
                    Referer: BASE + '/',
                    // 关键：不要压缩。带 gzip/br 时页面经常只传一部分就卡住，
                    // 服务端不发 chunked 结束块，axios 只能等到超时；identity 实测 2 秒收全。
                    'Accept-Encoding': 'identity',
                },
                validateStatus: function (status) {
                    return status === 200;
                },
            });
            return typeof res.data === 'string' ? res.data : String(res.data);
        } catch (e) {
            throw normalizeError(e);
        }
    });
}

/* ------------------------------------------------------------------ *
 * 解析
 * ------------------------------------------------------------------ */

/** 从详情页 RSC 载荷中取出 itemMusic（字段被转义了一层） */
function parseItemMusic(html) {
    if (!html) {
        return null;
    }
    const marker = 'itemMusic\\":';
    let from = html.indexOf(marker);
    if (from < 0) {
        from = html.indexOf('itemMusic":');
    }
    if (from < 0) {
        return null;
    }
    const start = html.indexOf('{', from);
    if (start < 0) {
        return null;
    }
    let depth = 0;
    let inStr = false;
    let end = -1;
    for (let i = start; i < html.length; i++) {
        const ch = html.charAt(i);
        if (inStr) {
            if (ch === '"') {
                inStr = false;
            }
            continue;
        }
        if (ch === '"') {
            inStr = true;
        } else if (ch === '{') {
            depth++;
        } else if (ch === '}') {
            depth--;
            if (depth === 0) {
                end = i;
                break;
            }
        }
    }
    if (end < 0) {
        return null;
    }
    const raw = html.slice(start, end + 1);
    const parsed = tryParseEscapedJson(raw);
    if (parsed) {
        return parsed;
    }
    // 兜底：直接抓字段
    const url = pickField(raw, 'url');
    if (!url) {
        return null;
    }
    return {
        id: pickField(raw, 'id'),
        url: url,
        size: pickField(raw, 'size'),
        quality: pickField(raw, 'quality'),
        format: pickField(raw, 'format'),
        cover: pickField(raw, 'cover'),
        name: pickField(raw, 'name'),
        player: pickField(raw, 'player'),
        album: pickField(raw, 'album'),
    };
}

function tryParseEscapedJson(raw) {
    const candidates = [raw.replace(/\\"/g, '"'), raw];
    for (let i = 0; i < candidates.length; i++) {
        try {
            const obj = JSON.parse(candidates[i]);
            if (obj && typeof obj === 'object' && obj.url) {
                return obj;
            }
        } catch (e) {
            /* 换下一种形态 */
        }
    }
    return null;
}

function pickField(raw, name) {
    const re = new RegExp('\\\\"' + name + '\\\\":\\\\"([^"\\\\]*)');
    const matched = re.exec(raw);
    if (matched) {
        return matched[1];
    }
    const plain = new RegExp('"' + name + '":"([^"]*)"');
    const m2 = plain.exec(raw);
    return m2 ? m2[1] : '';
}

/** 把页面里所有 __next_f 数据块解码成纯文本（React 会把长文本拆成多段） */
function decodeNextStream(html) {
    const chunks = [];
    const re = /self\.__next_f\.push\(\[1,("(?:[^"\\]|\\.)*")\]\)/g;
    let matched;
    while ((matched = re.exec(html))) {
        try {
            chunks.push(JSON.parse(matched[1]));
        } catch (e) {
            /* 跳过坏块 */
        }
    }
    return chunks.join('');
}

/** 从详情页里提取 LRC 原文 */
function extractLrc(html) {
    if (!html) {
        return '';
    }
    const stream = decodeNextStream(html);
    const first = stream.search(/\[\d{2}:\d{2}\.\d{3}\]/);
    if (first < 0) {
        return '';
    }
    const lines = stream.slice(first).split('\n');
    const out = [];
    for (let i = 0; i < lines.length; i++) {
        const line = lines[i].replace(/\r$/, '');
        if (/^\[\d{2}:\d{2}(?:[.:]\d{1,3})?\]/.test(line)) {
            out.push(line);
        } else {
            break;
        }
    }
    return out.join('\n');
}

function toBytes(size) {
    if (typeof size === 'number' && isFinite(size)) {
        return size;
    }
    if (!size) {
        return undefined;
    }
    const matched = /([\d.]+)\s*(TB|GB|MB|KB|B)/i.exec(String(size));
    if (!matched) {
        return undefined;
    }
    const n = parseFloat(matched[1]);
    const unit = matched[2].toUpperCase();
    const base = { B: 1, KB: 1024, MB: 1024 * 1024, GB: 1024 * 1024 * 1024, TB: 1024 * 1024 * 1024 * 1024 };
    return Math.round(n * (base[unit] || 1));
}

/* ------------------------------------------------------------------ *
 * 业务
 * ------------------------------------------------------------------ */

async function fetchDetailHtml(tier, id) {
    const key = 'page|' + tier + '|' + id;
    const hit = cacheGet(pageCache, key);
    if (hit) {
        return hit;
    }
    if (inflight[key]) {
        return inflight[key];
    }
    const task = (async function () {
        const html = await retry(function () {
            return getHtml('/music/' + tier + '/' + encodeURIComponent(id));
        }, 2);
        cacheSet(pageCache, key, html, CACHE_PAGE_TTL);
        return html;
    })();
    inflight[key] = task;
    try {
        return await task;
    } finally {
        delete inflight[key];
    }
}

async function search(query, page, type) {
    if (type && type !== 'music') {
        return { isEnd: true, data: [] };
    }
    const keyword = String(query == null ? '' : query).trim();
    if (!keyword) {
        return { isEnd: true, data: [] };
    }
    const pageNo = page && page > 0 ? page : 1;
    const key = 'search|' + keyword + '|' + pageNo;
    const hit = cacheGet(searchCache, key);
    if (hit) {
        return hit;
    }
    if (inflight[key]) {
        return inflight[key];
    }
    const task = (async function () {
        const payload = await retry(function () {
            return apiPost('/player/searchOnlineMusicOne', {
                keyword: encodeURIComponent(keyword),
                page: pageNo,
            });
        }, 2);
        const list = readSearchList(payload);
        const result = {
            isEnd: list.length < 30,
            data: list,
        };
        cacheSet(searchCache, key, result, CACHE_SEARCH_TTL);
        return result;
    })();
    inflight[key] = task;
    try {
        return await task;
    } finally {
        delete inflight[key];
    }
}

function readSearchList(payload) {
    if (!payload || typeof payload !== 'object') {
        throw new Error('24bit：搜索返回格式异常');
    }
    if (payload.status !== true) {
        const message =
            payload.result && payload.result.message
                ? payload.result.message
                : '未知错误';
        throw new Error('24bit：' + message);
    }
    const rows = Array.isArray(payload.result) ? payload.result : [];
    const out = [];
    const seen = {};
    for (let i = 0; i < rows.length; i++) {
        const row = rows[i] || {};
        const id = String(row.id || '');
        if (!id || seen[id]) {
            continue;
        }
        seen[id] = true;
        const cover = String(row.cover || '');
        out.push({
            id: id,
            platform: PLATFORM,
            title: row.name || '未知歌曲',
            artist: row.player || '未知歌手',
            album: row.album || '',
            artwork: PLACEHOLDER_COVER.test(cover) ? '' : cover,
            duration: 0,
        });
    }
    return out;
}

async function getMediaSource(musicItem, quality) {
    const tier = quality === 'super' ? 'a' : quality === 'high' ? 'c' : '';
    if (!tier) {
        return null; // 标准/低音质：站点没有对应真档位，交给 App 回退到高/超高
    }
    const id = musicItem && musicItem.id ? String(musicItem.id) : '';
    if (!id) {
        return null;
    }
    let html;
    try {
        html = await fetchDetailHtml(tier, id);
    } catch (e) {
        if (e && e.__notFound) {
            return null; // 这一档没有这首歌，交给 App 回退到另一档
        }
        throw e;
    }
    const info = parseItemMusic(html);
    if (!info || !info.url) {
        return null;
    }
    return {
        url: String(info.url).replace(/\\u0026/gi, '&'),
        quality: quality,
        size: toBytes(info.size),
        maxAge: SOURCE_MAX_AGE,
        userAgent: UA,
        // 桌面端只从 headers['user-agent'] 取 UA，这里一并给出；
        // 移动端已有 User-Agent 头时不会再重复设置
        headers: { 'User-Agent': UA },
    };
}

async function getLyric(musicItem) {
    const id = musicItem && musicItem.id ? String(musicItem.id) : '';
    if (!id) {
        return null;
    }
    // 只有 192k 详情页带歌词；96k 页面不带（实测），所以不做第二档兜底，省一次站点请求
    let html;
    try {
        html = await fetchDetailHtml('a', id);
    } catch (e) {
        if (e && e.__notFound) {
            return null;
        }
        throw e;
    }
    const lrc = extractLrc(html);
    return lrc ? { rawLrc: lrc } : null;
}

module.exports = {
    platform: PLATFORM,
    version: '1.0.0',
    author: 'tankaiha',
    srcUrl: 'https://raw.githubusercontent.com/tankaiha/musicfree-plugin-24bit/main/src/24bit.js',
    description:
        '24bit 无损音乐网在线音源：超高音质=24bit 192kHz，高音质=24bit 96kHz（直链下载，支持歌词）。',
    primaryKey: ['id'],
    defaultSearchType: 'music',
    supportedSearchType: ['music'],
    userVariables: [
        {
            key: 'cookie',
            name: '登录 Cookie（可留空）',
            hint: '留空即匿名访问；若站点以后要求登录，可粘贴浏览器里 www.24bit.net 的整段 Cookie',
        },
    ],
    search: search,
    getMediaSource: getMediaSource,
    getLyric: getLyric,
};

const express = require('express');
const mongoose = require('mongoose');
const multer = require('multer');
const pino = require('pino');
const path = require('path');
const os = require('os');
const {
    default: makeWASocket,
    DisconnectReason,
    fetchLatestBaileysVersion,
    makeCacheableSignalKeyStore,
    initAuthCreds,
    BufferJSON,
    proto
} = require('@whiskeysockets/baileys');

// --- Crash Protection ---
process.on('uncaughtException', (err) => {
    console.error('⚠️ Uncaught Exception:', err.message);
});
process.on('unhandledRejection', (err) => {
    console.error('⚠️ Unhandled Rejection:', err?.message || err);
});

const app = express();
const upload = multer({ storage: multer.memoryStorage() });
const PORT = process.env.PORT || 3000;
const MONGO_URI = process.env.MONGO_URI || '';
const SERVER_START_TIME = Date.now();

app.use(express.json());
app.use(express.urlencoded({ extended: true }));
app.use(express.static(path.join(__dirname, 'public')));

// --- MongoDB Schemas ---
const SessionSchema = new mongoose.Schema({
    sessionId: { type: String, unique: true },
    phoneNumber: String,
    status: { type: String, default: 'disconnected' },
    createdAt: { type: Date, default: Date.now }
});

// Permanent WhatsApp Auth Keys Storage in MongoDB (Survives Render Restarts!)
const AuthDataSchema = new mongoose.Schema({
    _id: String,
    sessionId: { type: String, index: true },
    data: String
});

const TaskSchema = new mongoose.Schema({
    taskId: { type: String, unique: true },
    sessionId: String,
    type: String, // 'broadcast' | 'group_name' | 'group_icon' | 'group_desc'
    targetType: String,
    targetId: String,
    targetName: String,
    fileName: String,
    lines: [String],
    haterName: String,
    lastHaterName: String,
    mentions: [String],
    delaySeconds: { type: Number, default: 5 },
    imageBase64: String,
    imagesBase64: [String],
    sentCount: { type: Number, default: 0 },
    currentIndex: { type: Number, default: 0 },
    startedAt: { type: Number, default: Date.now },
    status: { type: String, default: 'running' }
});

const StatsSchema = new mongoose.Schema({
    key: { type: String, unique: true },
    msgSent: { type: Number, default: 0 },
    imgSent: { type: Number, default: 0 }
});

const SessionModel = mongoose.models.Session || mongoose.model('Session', SessionSchema);
const AuthDataModel = mongoose.models.AuthData || mongoose.model('AuthData', AuthDataSchema);
const TaskModel = mongoose.models.Task || mongoose.model('Task', TaskSchema);
const StatsModel = mongoose.models.Stats || mongoose.model('Stats', StatsSchema);

// --- Custom MongoDB Auth State (No Local Disk Needed) ---
async function useMongoDBAuthState(sessionId) {
    const writeData = async (key, data) => {
        const docId = `${sessionId}:${key}`;
        const serialized = JSON.stringify(data, BufferJSON.replacer);
        await AuthDataModel.findByIdAndUpdate(
            docId,
            { _id: docId, sessionId, data: serialized },
            { upsert: true }
        );
    };

    const readData = async (key) => {
        const docId = `${sessionId}:${key}`;
        const doc = await AuthDataModel.findById(docId).lean();
        if (!doc || !doc.data) return null;
        return JSON.parse(doc.data, BufferJSON.reviver);
    };

    const removeData = async (key) => {
        const docId = `${sessionId}:${key}`;
        await AuthDataModel.findByIdAndDelete(docId);
    };

    const creds = (await readData('creds')) || initAuthCreds();

    return {
        state: {
            creds,
            keys: {
                get: async (type, ids) => {
                    const data = {};
                    await Promise.all(
                        ids.map(async (id) => {
                            let value = await readData(`${type}-${id}`);
                            if (type === 'app-state-sync-key' && value) {
                                value = proto.Message.AppStateSyncKeyData.fromObject(value);
                            }
                            data[id] = value;
                        })
                    );
                    return data;
                },
                set: async (data) => {
                    const tasks = [];
                    for (const category in data) {
                        for (const id in data[category]) {
                            const value = data[category][id];
                            const key = `${category}-${id}`;
                            if (value) {
                                tasks.push(writeData(key, value));
                            } else {
                                tasks.push(removeData(key));
                            }
                        }
                    }
                    await Promise.all(tasks);
                }
            }
        },
        saveCreds: async () => {
            await writeData('creds', creds);
        }
    };
}

// --- Runtime State ---
const activeSockets = new Map();
const runningTimers = new Map();
let memoryStats = { msgSent: 0, imgSent: 0 };

async function connectDB() {
    if (!MONGO_URI) {
        console.log('⚠️ MONGO_URI not set!');
        return;
    }
    try {
        await mongoose.connect(MONGO_URI);
        console.log('✅ MongoDB Connected (Permanent Auth Enabled)');
        const st = await StatsModel.findOne({ key: 'global' });
        if (st) {
            memoryStats.msgSent = st.msgSent;
            memoryStats.imgSent = st.imgSent;
        }
    } catch (err) {
        console.error('❌ MongoDB Error:', err.message);
    }
}

async function incrementStat(field) {
    memoryStats[field] = (memoryStats[field] || 0) + 1;
    if (mongoose.connection.readyState === 1) {
        StatsModel.findOneAndUpdate(
            { key: 'global' },
            { $inc: { [field]: 1 } },
            { upsert: true }
        ).catch(() => {});
    }
}

// --- WhatsApp Connection Manager ---
async function startWhatsAppSession(sessionId, phoneNumber = '', resForPairing = null) {
    try {
        const existing = activeSockets.get(sessionId);
        if (existing && existing.sock) {
            try { existing.sock.end(undefined); } catch (e) {}
        }

        const { state, saveCreds } = await useMongoDBAuthState(sessionId);
        const { version } = await fetchLatestBaileysVersion();

        const sock = makeWASocket({
            version,
            logger: pino({ level: 'silent' }),
            printQRInTerminal: false,
            auth: {
                creds: state.creds,
                keys: makeCacheableSignalKeyStore(state.keys, pino({ level: 'silent' }))
            },
            browser: ['Mac OS', 'Chrome', '121.0.6167.184'],
            syncFullHistory: false,
            markOnlineOnConnect: true,
            shouldIgnoreJid: (jid) => jid === 'status@broadcast'
        });

        activeSockets.set(sessionId, { sock, status: 'connecting', phoneNumber });

        if (!sock.authState.creds.registered && phoneNumber && resForPairing) {
            setTimeout(async () => {
                try {
                    const cleanNum = phoneNumber.replace(/[^0-9]/g, '');
                    const code = await sock.requestPairingCode(cleanNum);
                    if (!resForPairing.headersSent) {
                        resForPairing.json({ success: true, pairingCode: code, sessionId });
                    }
                } catch (err) {
                    console.error('Pairing Code Error:', err.message);
                    if (!resForPairing.headersSent) {
                        resForPairing.status(200).json({ success: false, error: err.message });
                    }
                }
            }, 3500);
        } else if (resForPairing && !resForPairing.headersSent) {
            resForPairing.json({ success: true, message: 'Session reconnecting from MongoDB', sessionId });
        }

        sock.ev.on('creds.update', saveCreds);

        sock.ev.on('connection.update', async (update) => {
            const { connection, lastDisconnect } = update;
            if (connection === 'open') {
                const connectedNum = sock.user?.id?.split(':')[0] || phoneNumber;
                activeSockets.set(sessionId, { sock, status: 'connected', phoneNumber: connectedNum });
                if (mongoose.connection.readyState === 1) {
                    await SessionModel.findOneAndUpdate(
                        { sessionId },
                        { sessionId, phoneNumber: connectedNum, status: 'connected' },
                        { upsert: true }
                    );
                }
                console.log(`✅ Session [${sessionId}] Connected (${connectedNum})`);
            } else if (connection === 'close') {
                const statusCode = lastDisconnect?.error?.output?.statusCode;
                const isLoggedOut = statusCode === DisconnectReason.loggedOut;

                if (!isLoggedOut) {
                    activeSockets.set(sessionId, { sock, status: 'reconnecting', phoneNumber });
                    console.log(`🔄 Auto-Reconnecting [${sessionId}] in 4s...`);
                    setTimeout(() => startWhatsAppSession(sessionId, phoneNumber), 4000);
                } else {
                    console.log(`❌ Session [${sessionId}] Logged Out from Phone.`);
                    activeSockets.delete(sessionId);
                    await AuthDataModel.deleteMany({ sessionId });
                    await SessionModel.deleteOne({ sessionId });
                }
            }
        });

        return sock;
    } catch (err) {
        console.error(`Session Init Error [${sessionId}]:`, err.message);
        if (resForPairing && !resForPairing.headersSent) {
            resForPairing.status(200).json({ success: false, error: err.message });
        }
    }
}

// --- Non-Stop Task Loop Runner (Memory Safe) ---
function runTaskLoop(task) {
    if (runningTimers.has(task.taskId)) {
        clearInterval(runningTimers.get(task.taskId).timer);
    }

    let isBusy = false; // Prevents overlapping execution & RAM spike

    const executeStep = async () => {
        if (isBusy) return;
        const sessionObj = activeSockets.get(task.sessionId);
        if (!sessionObj || sessionObj.status !== 'connected') return;

        isBusy = true;
        try {
            let jid = task.targetId.trim();
            if (!jid.includes('@')) {
                jid = task.targetType === 'group' ? `${jid}@g.us` : `${jid.replace(/[^0-9]/g, '')}@s.whatsapp.net`;
            }

            if (task.type === 'broadcast') {
                const lines = task.lines && task.lines.length ? task.lines : ['Hello from ASHU SINGH Server'];
                const rawLine = lines[task.currentIndex % lines.length];
                const prefix = task.haterName ? `${task.haterName} ` : '';
                const suffix = task.lastHaterName ? ` ${task.lastHaterName}` : '';
                const mentionTags = (task.mentions || []).map(m => `@${m.replace(/[^0-9]/g, '')}`).join(' ');
                const finalMsg = `${prefix}${rawLine}${suffix}${mentionTags ? ' ' + mentionTags : ''}`.trim();

                const mentionJids = (task.mentions || []).map(m => `${m.replace(/[^0-9]/g, '')}@s.whatsapp.net`);

                await sessionObj.sock.sendMessage(jid, {
                    text: finalMsg,
                    mentions: mentionJids
                });

                task.currentIndex += 1;
                task.sentCount += 1;
                incrementStat('msgSent');
            } else if (task.type === 'group_name') {
                const names = task.lines && task.lines.length ? task.lines : ['ASHU SINGH GROUP'];
                const nextName = names[task.currentIndex % names.length];
                await sessionObj.sock.groupUpdateSubject(jid, nextName);
                task.currentIndex += 1;
                task.sentCount += 1;
            } else if (task.type === 'group_icon') {
                const imgList = (task.imagesBase64 && task.imagesBase64.length)
                    ? task.imagesBase64
                    : (task.imageBase64 ? [task.imageBase64] : []);
                if (imgList.length > 0) {
                    const selectedBase64 = imgList[task.currentIndex % imgList.length];
                    const imgBuffer = Buffer.from(selectedBase64, 'base64');
                    await sessionObj.sock.updateProfilePicture(jid, imgBuffer);
                    task.currentIndex += 1;
                    task.sentCount += 1;
                    incrementStat('imgSent');
                }
            } else if (task.type === 'group_desc') {
                const descs = task.lines && task.lines.length ? task.lines : ['ASHU SINGH SERVER'];
                const nextDesc = descs[task.currentIndex % descs.length];
                await sessionObj.sock.groupUpdateDescription(jid, nextDesc);
                task.currentIndex += 1;
                task.sentCount += 1;
            }

            if (mongoose.connection.readyState === 1 && task.sentCount % 3 === 0) {
                TaskModel.updateOne(
                    { taskId: task.taskId },
                    { sentCount: task.sentCount, currentIndex: task.currentIndex }
                ).catch(() => {});
            }
        } catch (err) {
            console.error(`Task [${task.taskId}] error:`, err.message);
        } finally {
            isBusy = false;
        }
    };

    executeStep();
    const safeDelay = Math.max(2, Number(task.delaySeconds || 5));
    const timer = setInterval(executeStep, safeDelay * 1000);
    runningTimers.set(task.taskId, { timer, task });
}

// --- API Routes ---

app.get('/ping', (req, res) => {
    res.status(200).json({ status: 'ALIVE', server: 'ASHUSINGH', uptime: Date.now() - SERVER_START_TIME });
});

app.get('/api/stats', async (req, res) => {
    const usedMemMB = Math.round(process.memoryUsage().rss / (1024 * 1024));
    const cpuLoad = Math.min(99, Math.round((os.loadavg()[0] / os.cpus().length) * 100) || 4);

    const sessions = [];
    activeSockets.forEach((val, key) => {
        sessions.push({ sessionId: key, phoneNumber: val.phoneNumber, status: val.status });
    });

    const tasks = [];
    runningTimers.forEach((val) => {
        const t = val.task;
        tasks.push({
            taskId: t.taskId,
            sessionId: t.sessionId,
            type: t.type,
            targetId: t.targetId,
            targetName: t.targetName || t.targetId,
            fileName: t.fileName || 'Direct Input',
            delaySeconds: t.delaySeconds,
            sentCount: t.sentCount,
            startedAt: t.startedAt,
            status: 'RUNNING'
        });
    });

    res.json({
        cpu: cpuLoad,
        ramMB: usedMemMB,
        msgSent: memoryStats.msgSent,
        imgSent: memoryStats.imgSent,
        serverUptimeMs: Date.now() - SERVER_START_TIME,
        sessions,
        tasks
    });
});

app.post('/api/pair', async (req, res) => {
    try {
        const { sessionName, phoneNumber } = req.body;
        if (!sessionName || !phoneNumber) {
            return res.status(400).json({ success: false, error: 'Session Name aur Phone Number zaroori hai' });
        }
        const cleanSessionId = sessionName.trim().replace(/[^a-zA-Z0-9_-]/g, '_');
        await AuthDataModel.deleteMany({ sessionId: cleanSessionId });
        await startWhatsAppSession(cleanSessionId, phoneNumber.trim(), res);
    } catch (err) {
        if (!res.headersSent) {
            res.status(200).json({ success: false, error: err.message });
        }
    }
});

app.post('/api/session/delete', async (req, res) => {
    const { sessionId } = req.body;
    const s = activeSockets.get(sessionId);
    if (s && s.sock) {
        try { await s.sock.logout(); } catch (e) {}
    }
    activeSockets.delete(sessionId);
    if (mongoose.connection.readyState === 1) {
        await AuthDataModel.deleteMany({ sessionId });
        await SessionModel.deleteOne({ sessionId });
    }
    res.json({ success: true });
});

app.get('/api/groups/:sessionId', async (req, res) => {
    const sessionObj = activeSockets.get(req.params.sessionId);
    if (!sessionObj || sessionObj.status !== 'connected') {
        return res.status(400).json({ success: false, error: 'Session connected nahi hai' });
    }
    try {
        const groupsMap = await sessionObj.sock.groupFetchAllParticipating();
        const groups = Object.values(groupsMap).map(g => ({
            id: g.id,
            subject: g.subject,
            size: g.participants?.length || 0
        }));
        res.json({ success: true, groups });
    } catch (err) {
        res.status(500).json({ success: false, error: err.message });
    }
});

app.post('/api/start-broadcast', upload.single('txtFile'), async (req, res) => {
    try {
        const {
            sessionId,
            targetType,
            targetId,
            targetName,
            haterName,
            lastHaterName,
            delaySeconds,
            mentions,
            manualText
        } = req.body;

        let lines = [];
        let fileName = 'Manual Text';
        if (req.file) {
            fileName = req.file.originalname;
            lines = req.file.buffer.toString('utf-8').split(/\r?\n/).map(l => l.trim()).filter(Boolean);
        } else if (manualText) {
            lines = manualText.split(/\r?\n/).map(l => l.trim()).filter(Boolean);
        }

        if (!lines.length) {
            return res.status(400).json({ success: false, error: 'TXT file ya message text empty hai' });
        }

        const mentionList = mentions
            ? mentions.split(',').map(m => m.trim()).filter(Boolean)
            : [];

        const taskId = `TASK_${Date.now()}`;
        const taskData = {
            taskId,
            sessionId,
            type: 'broadcast',
            targetType,
            targetId,
            targetName: targetName || targetId,
            fileName,
            lines,
            haterName: haterName || '',
            lastHaterName: lastHaterName || '',
            mentions: mentionList,
            delaySeconds: Math.max(2, Number(delaySeconds) || 5),
            sentCount: 0,
            currentIndex: 0,
            startedAt: Date.now(),
            status: 'running'
        };

        if (mongoose.connection.readyState === 1) {
            await TaskModel.create(taskData);
        }
        runTaskLoop(taskData);
        res.json({ success: true, taskId });
    } catch (err) {
        res.status(500).json({ success: false, error: err.message });
    }
});

app.post('/api/group-action', upload.fields([
    { name: 'iconFiles', maxCount: 25 },
    { name: 'descFile', maxCount: 1 }
]), async (req, res) => {
    try {
        const { sessionId, groupId, groupName, actionType, mode, delaySeconds, groupNamesText, groupDescText } = req.body;
        const sessionObj = activeSockets.get(sessionId);
        if (!sessionObj || sessionObj.status !== 'connected') {
            return res.status(400).json({ success: false, error: 'Session connected nahi hai' });
        }

        const jid = groupId.includes('@') ? groupId.trim() : `${groupId.trim()}@g.us`;
        const iconFiles = req.files?.iconFiles || [];
        const descFile = req.files?.descFile?.[0];

        if (actionType === 'name') {
            const names = (groupNamesText || '').split(/\r?\n/).map(n => n.trim()).filter(Boolean);
            if (!names.length) return res.status(400).json({ success: false, error: 'Group name enter karein' });

            if (mode === 'instant') {
                await sessionObj.sock.groupUpdateSubject(jid, names[0]);
                return res.json({ success: true, message: 'Group Name instantly updated!' });
            } else {
                const taskId = `GRP_NAME_${Date.now()}`;
                const taskData = {
                    taskId,
                    sessionId,
                    type: 'group_name',
                    targetType: 'group',
                    targetId: jid,
                    targetName: groupName || jid,
                    fileName: 'Group Name Loop',
                    lines: names,
                    delaySeconds: Math.max(3, Number(delaySeconds) || 5),
                    sentCount: 0,
                    currentIndex: 0,
                    startedAt: Date.now(),
                    status: 'running'
                };
                if (mongoose.connection.readyState === 1) await TaskModel.create(taskData);
                runTaskLoop(taskData);
                return res.json({ success: true, message: 'Group Name Non-Stop Loop started!', taskId });
            }
        } else if (actionType === 'icon') {
            if (!iconFiles.length) return res.status(400).json({ success: false, error: 'Kam se kam 1 Image select karein' });

            if (mode === 'instant') {
                await sessionObj.sock.updateProfilePicture(jid, iconFiles[0].buffer);
                incrementStat('imgSent');
                return res.json({ success: true, message: 'Group Icon instantly updated!' });
            } else {
                const imagesBase64 = iconFiles.map(f => f.buffer.toString('base64'));
                const label = iconFiles.length > 1
                    ? `${iconFiles.length} Photos Loop`
                    : iconFiles[0].originalname;

                const taskId = `GRP_ICON_${Date.now()}`;
                const taskData = {
                    taskId,
                    sessionId,
                    type: 'group_icon',
                    targetType: 'group',
                    targetId: jid,
                    targetName: groupName || jid,
                    fileName: label,
                    imageBase64: imagesBase64[0],
                    imagesBase64: imagesBase64,
                    delaySeconds: Math.max(5, Number(delaySeconds) || 10),
                    sentCount: 0,
                    currentIndex: 0,
                    startedAt: Date.now(),
                    status: 'running'
                };
                if (mongoose.connection.readyState === 1) await TaskModel.create(taskData);
                runTaskLoop(taskData);
                return res.json({
                    success: true,
                    message: `${iconFiles.length} Photo(s) Group Icon Loop started!`,
                    taskId
                });
            }
        } else if (actionType === 'description') {
            let descs = [];
            let fileLabel = 'Description Text';
            if (descFile) {
                fileLabel = descFile.originalname;
                descs = descFile.buffer.toString('utf-8').split(/\r?\n/).map(d => d.trim()).filter(Boolean);
            } else if (groupDescText) {
                descs = groupDescText.split(/\r?\n/).map(d => d.trim()).filter(Boolean);
            }
            if (!descs.length) return res.status(400).json({ success: false, error: 'Description text likhein ya .TXT file select karein!' });

            if (mode === 'instant') {
                await sessionObj.sock.groupUpdateDescription(jid, descs[0]);
                return res.json({ success: true, message: 'Group Description instantly updated!' });
            } else {
                const taskId = `GRP_DESC_${Date.now()}`;
                const taskData = {
                    taskId,
                    sessionId,
                    type: 'group_desc',
                    targetType: 'group',
                    targetId: jid,
                    targetName: groupName || jid,
                    fileName: fileLabel,
                    lines: descs,
                    delaySeconds: Math.max(3, Number(delaySeconds) || 5),
                    sentCount: 0,
                    currentIndex: 0,
                    startedAt: Date.now(),
                    status: 'running'
                };
                if (mongoose.connection.readyState === 1) await TaskModel.create(taskData);
                runTaskLoop(taskData);
                return res.json({ success: true, message: 'Group Description Non-Stop Loop started!', taskId });
            }
        }
    } catch (err) {
        res.status(500).json({ success: false, error: err.message });
    }
});

app.post('/api/task/update', async (req, res) => {
    const { taskId, delaySeconds } = req.body;
    const entry = runningTimers.get(taskId);
    if (entry) {
        entry.task.delaySeconds = Math.max(2, Number(delaySeconds) || 5);
        if (mongoose.connection.readyState === 1) {
            await TaskModel.updateOne({ taskId }, { delaySeconds: entry.task.delaySeconds });
        }
        runTaskLoop(entry.task);
        return res.json({ success: true });
    }
    res.status(404).json({ success: false, error: 'Task not found' });
});

app.post('/api/task/remove', async (req, res) => {
    const { taskId } = req.body;
    const entry = runningTimers.get(taskId);
    if (entry) {
        clearInterval(entry.timer);
        runningTimers.delete(taskId);
    }
    if (mongoose.connection.readyState === 1) {
        await TaskModel.deleteOne({ taskId });
    }
    res.json({ success: true });
});

// --- Boot Server & Restore Permanent Sessions + Tasks ---
async function bootServer() {
    await connectDB();

    if (mongoose.connection.readyState === 1) {
        const savedSessions = await SessionModel.find({});
        for (const s of savedSessions) {
            console.log(`♻️ Auto-Restoring Permanent Session: ${s.sessionId}`);
            await startWhatsAppSession(s.sessionId, s.phoneNumber);
        }

        const savedTasks = await TaskModel.find({ status: 'running' });
        for (const t of savedTasks) {
            console.log(`♻️ Auto-Restoring Task: ${t.taskId}`);
            runTaskLoop(t.toObject());
        }
    }

    app.listen(PORT, () => {
        console.log(`🚀 ASHU SINGH Permanent Server running on port ${PORT}`);
    });
}

bootServer();

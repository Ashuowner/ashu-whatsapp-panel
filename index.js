const express = require('express');
const mongoose = require('mongoose');
const multer = require('multer');
const pino = require('pino');
const fs = require('fs');
const path = require('path');
const os = require('os');
const {
    default: makeWASocket,
    useMultiFileAuthState,
    DisconnectReason,
    fetchLatestBaileysVersion,
    makeCacheableSignalKeyStore
} = require('@whiskeysockets/baileys');

// --- Crash Protection (Prevents 500 Server Error) ---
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
    creds: Object,
    keys: Object,
    status: { type: String, default: 'active' }
});

const TaskSchema = new mongoose.Schema({
    taskId: { type: String, unique: true },
    sessionId: String,
    type: { type: String, default: 'message' },
    targetType: String,
    targetId: String,
    targetName: String,
    lines: [String],
    haterName: String,
    lastHaterName: String,
    mentions: [String],
    delaySeconds: { type: Number, default: 5 },
    imageBufferBase64: String,
    status: { type: String, default: 'running' },
    startedAt: { type: Number, default: Date.now },
    sentCount: { type: Number, default: 0 },
    currentIndex: { type: Number, default: 0 }
});

const SessionModel = mongoose.model('Session', SessionSchema);
const TaskModel = mongoose.model('Task', TaskSchema);

// --- In-Memory Active Sockets & Timers ---
const activeSockets = new Map();
const runningTimers = new Map();
let totalMessagesSent = 0;
let totalImagesSent = 0;

// --- Helper: Connect MongoDB ---
async function connectDB() {
    if (!MONGO_URI) {
        console.log('⚠️ MONGO_URI not set! Running in local temp mode.');
        return;
    }
    try {
        await mongoose.connect(MONGO_URI);
        console.log('✅ MongoDB Connected Successfully');
    } catch (err) {
        console.error('❌ MongoDB Connection Error:', err.message);
    }
}

// --- Helper: Custom Mongo Auth State ---
async function useMongoAuthState(sessionId, forceFresh = false) {
    const authDir = path.join(__dirname, 'sessions', sessionId);

    if (forceFresh && fs.existsSync(authDir)) {
        fs.rmSync(authDir, { recursive: true, force: true });
    }
    if (!fs.existsSync(authDir)) fs.mkdirSync(authDir, { recursive: true });

    if (!forceFresh && mongoose.connection.readyState === 1) {
        const saved = await SessionModel.findOne({ sessionId });
        if (saved && saved.creds) {
            fs.writeFileSync(path.join(authDir, 'creds.json'), JSON.stringify(saved.creds));
        }
    }

    const { state, saveCreds } = await useMultiFileAuthState(authDir);

    const syncCredsToDB = async () => {
        await saveCreds();
        if (mongoose.connection.readyState === 1) {
            try {
                const credsPath = path.join(authDir, 'creds.json');
                if (fs.existsSync(credsPath)) {
                    const credsData = JSON.parse(fs.readFileSync(credsPath, 'utf-8'));
                    await SessionModel.findOneAndUpdate(
                        { sessionId },
                        { creds: credsData, status: 'active' },
                        { upsert: true }
                    );
                }
            } catch (e) {}
        }
    };

    return { state, saveCreds: syncCredsToDB };
}

// --- Start WhatsApp Session ---
async function startWhatsAppSession(sessionId, phoneNumber = null, resForPairing = null, forceFresh = false) {
    try {
        // Close existing socket if re-pairing same sessionId
        const existing = activeSockets.get(sessionId);
        if (existing && existing.sock) {
            try { existing.sock.end(); } catch (e) {}
            activeSockets.delete(sessionId);
        }

        const { state, saveCreds } = await useMongoAuthState(sessionId, forceFresh);
        const { version } = await fetchLatestBaileysVersion();

        const sock = makeWASocket({
            version,
            logger: pino({ level: 'silent' }),
            printQRInTerminal: false,
            auth: {
                creds: state.creds,
                keys: makeCacheableSignalKeyStore(state.keys, pino({ level: 'silent' }))
            },
            browser: ['Ubuntu', 'Chrome', '20.0.04'],
            syncFullHistory: false,
            markOnlineOnConnect: false,
            connectTimeoutMs: 60000,
            defaultQueryTimeoutMs: 60000,
            keepAliveIntervalMs: 25000
        });

        activeSockets.set(sessionId, { sock, phoneNumber, status: 'connecting' });

        if (phoneNumber && !sock.authState.creds.registered) {
            setTimeout(async () => {
                try {
                    const cleanNum = phoneNumber.replace(/[^0-9]/g, '');
                    const code = await sock.requestPairingCode(cleanNum);
                    if (resForPairing && !resForPairing.headersSent) {
                        resForPairing.json({ success: true, pairingCode: code, sessionId });
                    }
                } catch (err) {
                    console.error(`Pairing Code Error [${sessionId}]:`, err.message);
                    if (resForPairing && !resForPairing.headersSent) {
                        resForPairing.status(200).json({ success: false, error: 'Pairing failed: ' + err.message });
                    }
                }
            }, 4000);
        } else if (resForPairing && !resForPairing.headersSent) {
            resForPairing.json({ success: true, message: 'Session already registered', sessionId });
        }

        sock.ev.on('creds.update', saveCreds);

        sock.ev.on('connection.update', async (update) => {
            const { connection, lastDisconnect } = update;
            if (connection === 'open') {
                const userJid = sock.user?.id || '';
                const connectedPhone = userJid.split(':')[0] || phoneNumber || 'Connected';
                activeSockets.set(sessionId, { sock, phoneNumber: connectedPhone, status: 'connected' });
                if (mongoose.connection.readyState === 1) {
                    await SessionModel.findOneAndUpdate(
                        { sessionId },
                        { phoneNumber: connectedPhone, status: 'connected' },
                        { upsert: true }
                    );
                }
                console.log(`✅ Session [${sessionId}] Connected (${connectedPhone})`);
            } else if (connection === 'close') {
                const statusCode = lastDisconnect?.error?.output?.statusCode;
                const isLoggedOut = statusCode === DisconnectReason.loggedOut || statusCode === 401;

                if (!isLoggedOut) {
                    console.log(`🔄 Reconnecting Session [${sessionId}] (Code: ${statusCode})...`);
                    setTimeout(() => startWhatsAppSession(sessionId, phoneNumber, null, false), 4000);
                } else {
                    console.log(`❌ Session [${sessionId}] Logged Out. Cleaning session files.`);
                    activeSockets.delete(sessionId);
                    const authDir = path.join(__dirname, 'sessions', sessionId);
                    if (fs.existsSync(authDir)) {
                        fs.rmSync(authDir, { recursive: true, force: true });
                    }
                    if (mongoose.connection.readyState === 1) {
                        await SessionModel.deleteOne({ sessionId });
                    }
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

// --- Non-Stop Task Loop Runner ---
function runTaskLoop(task) {
    if (runningTimers.has(task.taskId)) {
        clearInterval(runningTimers.get(task.taskId).timer);
    }

    const executeStep = async () => {
        const sessionObj = activeSockets.get(task.sessionId);
        if (!sessionObj || !sessionObj.sock || sessionObj.status !== 'connected') return;

        const sock = sessionObj.sock;
        let jid = task.targetId.trim();
        if (!jid.includes('@')) {
            jid = task.targetType === 'group' ? `${jid}@g.us` : `${jid.replace(/[^0-9]/g, '')}@s.whatsapp.net`;
        }

        try {
            if (task.type === 'message' && task.lines && task.lines.length > 0) {
                const rawLine = task.lines[task.currentIndex % task.lines.length];
                task.currentIndex++;

                let finalMsg = '';
                if (task.haterName) finalMsg += `${task.haterName} `;
                finalMsg += rawLine;
                if (task.lastHaterName) finalMsg += ` ${task.lastHaterName}`;

                const mentionJids = (task.mentions || [])
                    .map(m => m.replace(/[^0-9]/g, ''))
                    .filter(Boolean)
                    .map(num => `${num}@s.whatsapp.net`);

                if (mentionJids.length > 0) {
                    finalMsg += '\n' + mentionJids.map(m => `@${m.split('@')[0]}`).join(' ');
                }

                await sock.sendMessage(jid, {
                    text: finalMsg,
                    mentions: mentionJids
                });

                totalMessagesSent++;
                task.sentCount++;
            } else if (task.type === 'group_name' && task.lines && task.lines.length > 0) {
                const nextSubject = task.lines[task.currentIndex % task.lines.length];
                task.currentIndex++;
                await sock.groupUpdateSubject(jid, nextSubject);
                task.sentCount++;
            } else if (task.type === 'group_icon' && task.imageBufferBase64) {
                const imgBuf = Buffer.from(task.imageBufferBase64, 'base64');
                await sock.updateProfilePicture(jid, imgBuf);
                totalImagesSent++;
                task.sentCount++;
            }
        } catch (err) {
            console.error(`Task [${task.taskId}] step error:`, err.message);
        }
    };

    const intervalMs = Math.max(1, Number(task.delaySeconds) || 5) * 1000;
    executeStep();
    const timer = setInterval(executeStep, intervalMs);
    runningTimers.set(task.taskId, { timer, task });
}

// --- API Routes ---

// 1. Keep-Alive Ping Endpoint (For UptimeRobot)
app.get('/ping', (req, res) => {
    res.status(200).json({ status: 'ALIVE', uptime: Date.now() - SERVER_START_TIME });
});

// 2. Dashboard Live Stats
app.get('/api/stats', (req, res) => {
    const usedMemMB = Math.round(process.memoryUsage().rss / 1024 / 1024);
    const loadAvg = os.loadavg()[0] || 0.2;
    const cpuPercent = Math.min(99.9, Math.max(1.2, (loadAvg * 15) + 4.5)).toFixed(1);

    const sessionsList = [];
    activeSockets.forEach((val, key) => {
        sessionsList.push({
            sessionId: key,
            phoneNumber: val.phoneNumber || 'Pairing...',
            status: val.status
        });
    });

    const tasksList = [];
    runningTimers.forEach(({ task }) => {
        tasksList.push({
            taskId: task.taskId,
            sessionId: task.sessionId,
            type: task.type,
            targetType: task.targetType,
            targetId: task.targetId,
            targetName: task.targetName || task.targetId,
            fileName: task.fileName || 'custom_list.txt',
            haterName: task.haterName || '-',
            lastHaterName: task.lastHaterName || '-',
            mentionsCount: (task.mentions || []).length,
            delaySeconds: task.delaySeconds,
            startedAt: task.startedAt,
            sentCount: task.sentCount,
            status: 'RUNNING'
        });
    });

    res.json({
        cpu: cpuPercent,
        ramMB: usedMemMB,
        msgSent: totalMessagesSent,
        imgSent: totalImagesSent,
        serverUptimeMs: Date.now() - SERVER_START_TIME,
        sessions: sessionsList,
        tasks: tasksList
    });
});

// 3. Create New Session (Pairing Code)
app.post('/api/pair', async (req, res) => {
    const { sessionName, phoneNumber } = req.body;
    if (!sessionName || !phoneNumber) {
        return res.status(400).json({ success: false, error: 'Session name and phone number required' });
    }
    const cleanSession = sessionName.trim().replace(/[^a-zA-Z0-9_-]/g, '_');
    if (mongoose.connection.readyState === 1) {
        await SessionModel.deleteOne({ sessionId: cleanSession });
    }
    await startWhatsAppSession(cleanSession, phoneNumber, res, true);
});

// 4. Fetch Connected Groups for a Session
app.get('/api/groups/:sessionId', async (req, res) => {
    const sessionObj = activeSockets.get(req.params.sessionId);
    if (!sessionObj || sessionObj.status !== 'connected') {
        return res.status(400).json({ success: false, error: 'Session not connected' });
    }
    try {
        const groupsData = await sessionObj.sock.groupFetchAllParticipating();
        const groups = Object.values(groupsData).map(g => ({
            id: g.id,
            subject: g.subject
        }));
        res.json({ success: true, groups });
    } catch (err) {
        res.status(500).json({ success: false, error: err.message });
    }
});

// 5. Start Non-Stop Broadcast / Message Task
app.post('/api/start-broadcast', upload.single('txtFile'), async (req, res) => {
    const { sessionId, targetType, targetId, targetName, haterName, lastHaterName, delaySeconds, mentions, manualText } = req.body;
    if (!sessionId || !targetId) {
        return res.status(400).json({ success: false, error: 'Session and Target required' });
    }

    let lines = [];
    let fileName = 'DIRECT_TEXT.TXT';
    if (req.file) {
        fileName = req.file.originalname;
        lines = req.file.buffer.toString('utf-8').split(/\r?\n/).map(l => l.trim()).filter(Boolean);
    } else if (manualText) {
        lines = manualText.split(/\r?\n/).map(l => l.trim()).filter(Boolean);
    }

    if (lines.length === 0) {
        return res.status(400).json({ success: false, error: 'TXT file or message text is empty' });
    }

    const taskId = 'TASK_' + Date.now();
    const mentionsArr = mentions ? mentions.split(',').map(s => s.trim()).filter(Boolean) : [];

    const taskData = {
        taskId,
        sessionId,
        type: 'message',
        targetType: targetType || 'number',
        targetId,
        targetName: targetName || targetId,
        fileName,
        lines,
        haterName: haterName || '',
        lastHaterName: lastHaterName || '',
        mentions: mentionsArr,
        delaySeconds: Number(delaySeconds) || 5,
        startedAt: Date.now(),
        sentCount: 0,
        currentIndex: 0
    };

    if (mongoose.connection.readyState === 1) {
        await TaskModel.create(taskData);
    }
    runTaskLoop(taskData);

    res.json({ success: true, taskId });
});

// 6. Group Name & Icon Changer (Instant or Non-Stop Loop)
app.post('/api/group-action', upload.single('iconFile'), async (req, res) => {
    const { sessionId, groupId, actionType, groupNamesText, mode, delaySeconds } = req.body;
    const sessionObj = activeSockets.get(sessionId);
    if (!sessionObj || sessionObj.status !== 'connected') {
        return res.status(400).json({ success: false, error: 'Session not connected' });
    }

    const jid = groupId.includes('@') ? groupId : `${groupId}@g.us`;

    try {
        if (actionType === 'name') {
            const names = (groupNamesText || '').split(/\r?\n/).map(n => n.trim()).filter(Boolean);
            if (names.length === 0) return res.status(400).json({ success: false, error: 'Enter at least one group name' });

            if (mode === 'instant') {
                await sessionObj.sock.groupUpdateSubject(jid, names[0]);
                return res.json({ success: true, message: 'Group Name Updated Instantly!' });
            } else {
                const taskId = 'GRP_NAME_' + Date.now();
                const taskData = {
                    taskId,
                    sessionId,
                    type: 'group_name',
                    targetType: 'group',
                    targetId: jid,
                    targetName: names[0],
                    fileName: 'GROUP_NAMES_LOOP',
                    lines: names,
                    delaySeconds: Number(delaySeconds) || 10,
                    startedAt: Date.now(),
                    sentCount: 0,
                    currentIndex: 0
                };
                if (mongoose.connection.readyState === 1) await TaskModel.create(taskData);
                runTaskLoop(taskData);
                return res.json({ success: true, message: 'Non-Stop Group Name Loop Started!', taskId });
            }
        } else if (actionType === 'icon') {
            if (!req.file) return res.status(400).json({ success: false, error: 'Please select an image file' });

            if (mode === 'instant') {
                await sessionObj.sock.updateProfilePicture(jid, req.file.buffer);
                totalImagesSent++;
                return res.json({ success: true, message: 'Group Icon Updated Instantly!' });
            } else {
                const taskId = 'GRP_ICON_' + Date.now();
                const taskData = {
                    taskId,
                    sessionId,
                    type: 'group_icon',
                    targetType: 'group',
                    targetId: jid,
                    targetName: jid,
                    fileName: req.file.originalname,
                    imageBufferBase64: req.file.buffer.toString('base64'),
                    delaySeconds: Number(delaySeconds) || 15,
                    startedAt: Date.now(),
                    sentCount: 0,
                    currentIndex: 0
                };
                if (mongoose.connection.readyState === 1) await TaskModel.create(taskData);
                runTaskLoop(taskData);
                return res.json({ success: true, message: 'Non-Stop Group Icon Loop Started!', taskId });
            }
        }
    } catch (err) {
        res.status(500).json({ success: false, error: err.message });
    }
});

// 7. Update Task Speed
app.post('/api/task/update', async (req, res) => {
    const { taskId, delaySeconds } = req.body;
    const entry = runningTimers.get(taskId);
    if (!entry) return res.status(404).json({ success: false, error: 'Task not found' });

    entry.task.delaySeconds = Math.max(1, Number(delaySeconds) || 5);
    if (mongoose.connection.readyState === 1) {
        await TaskModel.updateOne({ taskId }, { delaySeconds: entry.task.delaySeconds });
    }
    runTaskLoop(entry.task);
    res.json({ success: true });
});

// 8. Remove / Stop Task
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

// --- Boot Server & Restore Saved Sessions/Tasks ---
async function bootServer() {
    await connectDB();

    if (mongoose.connection.readyState === 1) {
        const savedSessions = await SessionModel.find({ status: 'connected' });
        for (const s of savedSessions) {
            console.log(`♻️ Restoring Session: ${s.sessionId}`);
            await startWhatsAppSession(s.sessionId, s.phoneNumber, null, false);
        }

        const savedTasks = await TaskModel.find({ status: 'running' });
        for (const t of savedTasks) {
            console.log(`♻️ Restoring Task: ${t.taskId}`);
            runTaskLoop(t.toObject());
        }
    }

    app.listen(PORT, () => {
        console.log(`🚀 ASHU SINGH Server running on port ${PORT}`);
    });
}

bootServer();

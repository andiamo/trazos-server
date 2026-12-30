import './load-env.js'
import express from 'express'
import { createServer } from 'http'
import { Server } from 'socket.io'
import { handler } from '../build/handler.js'
import console from 'console'
import uap from 'ua-parser-js'
import path from 'node:path'
import { readFile } from 'node:fs/promises'
import { MongoClient } from 'mongodb'
import { randomBytes, scrypt as scryptCallback, timingSafeEqual } from 'node:crypto'
import { promisify } from 'node:util'
import { cleanupOldGifFiles, saveGifDataUrl } from './gif-utils.js'
import { validateBrushCodeStatic } from '../src/lib/andiamo2/customBrushes.js'
import { createRoomBroadcastBatcher } from './broadcast-batcher.js'
import { createBoardReplayManager } from './board-replay.js'
import { createMongoLinesStore } from './mongo-lines-store.js'
import { createPresenceScheduler } from './presence-scheduler.js'
import {
    createEmptyStats,
    mergeSeededBoardStats,
    popStaleCompletedStrokes,
    recordDrawStats,
    recordLayerDeleteStats,
    recordResetStats,
    recordUserDeleteStats
} from './board-stats.js'
import {
    cloneVirtualCanvasConfig,
    DEFAULT_VIRTUAL_CANVAS,
    normalizeRoomName,
    normalizeVirtualCanvasConfig
} from './canvas-config.js'

const scrypt = promisify(scryptCallback)

const memoryEnabled = parseBoolean(process.env.TRAZOS_MEMORY_ENABLED, true)
const port = Number(process.env.PORT || 3000)
const mongoUrl = process.env.MONGO_URL || 'mongodb://127.0.0.1:27017'
const dbName = process.env.MONGO_DB_NAME || 'mongo_trazos'
const linesCollectionName = process.env.MONGO_LINES_COLLECTION || 'lines'
const brushesCollectionName = process.env.MONGO_BRUSHES_COLLECTION || 'brushes'
const memoryTtlSeconds = Math.max(1, parseNumber(process.env.TRAZOS_MEMORY_TTL_SECONDS, 3 * 60 * 60))
const replayLimit = Math.max(0, parseNumber(process.env.TRAZOS_MEMORY_REPLAY_LIMIT, 2000))
const roomMaxClients = Math.max(0, parseNumber(process.env.TRAZOS_ROOM_MAX_CLIENTS, 250))
const mongoFlushMs = Math.max(0, parseNumber(process.env.TRAZOS_MONGO_FLUSH_MS, 250))
const mongoBatchMax = Math.max(1, parseNumber(process.env.TRAZOS_MONGO_BATCH_MAX, 200))
const adminStateIntervalMs = Math.max(100, parseNumber(process.env.TRAZOS_ADMIN_STATE_INTERVAL_MS, 500))
const presenceDebounceMs = Math.max(0, parseNumber(process.env.TRAZOS_PRESENCE_DEBOUNCE_MS, 150))
const presenceMaxWaitMs = Math.max(0, parseNumber(process.env.TRAZOS_PRESENCE_MAX_WAIT_MS, 400))
const activeBoardsCacheTtlMs = Math.max(0, parseNumber(process.env.TRAZOS_ACTIVE_BOARDS_CACHE_MS, 1000))
const globalConnectionsBroadcast = parseBoolean(process.env.TRAZOS_GLOBAL_CONNECTIONS_BROADCAST, false)
const replayBufferMaxEvents = Math.max(0, parseNumber(process.env.TRAZOS_REPLAY_BUFFER_MAX, 2000))
const disconnectEraseGraceMs = Math.max(0, parseNumber(process.env.TRAZOS_DISCONNECT_ERASE_GRACE_MS, 15000))
const broadcastBatchMs = Math.max(0, parseNumber(process.env.TRAZOS_BROADCAST_BATCH_MS, 25))
const broadcastBatchMaxSize = Math.max(1, parseNumber(process.env.TRAZOS_BROADCAST_BATCH_MAX, 200))
const adminSessionTtlSeconds = Number(process.env.ADMIN_SESSION_TTL_SECONDS || 86400)
const adminCookieName = 'trazos_admin_session'
const autoEraseDefaultMaxTrazos = 500
const autoEraseMaxTrazosLimit = 10000
const boardLayerCount = 4
const gifUrlPrefix = '/user-img'
const gifTempDir = path.resolve(process.env.GIF_TEMP_DIR || 'static/user-img')
const gifMaxBytes = Math.max(1, parseNumber(process.env.GIF_MAX_BYTES, 12 * 1024 * 1024))
const gifTempTtlMs = Math.max(1, parseNumber(process.env.GIF_TEMP_TTL_SECONDS, 30 * 60)) * 1000
const gifCleanupIntervalMs = Math.max(1, parseNumber(process.env.GIF_CLEANUP_INTERVAL_SECONDS, 5 * 60)) * 1000
const giphyApiKey = process.env.GIPHY_API_KEY || ''
const giphyUsername = process.env.GIPHY_USERNAME || 'trazosclub'
const giphyTags = process.env.GIPHY_TAGS || 'trazos,trazosclub,processing,collaborative,drawing,draw'
const debugTrazosSocket = parseBoolean(process.env.DEBUG_TRAZOS_SOCKET, false)

const app = express()
const server = createServer(app)
const io = new Server(server)
const broadcastBatcher = createRoomBroadcastBatcher({
    io,
    intervalMs: broadcastBatchMs,
    maxBatchSize: broadcastBatchMaxSize
})
const boardReplay = createBoardReplayManager({
    maxEventsPerBoard: replayBufferMaxEvents
})
const presenceScheduler = createPresenceScheduler({
    io,
    debounceMs: presenceDebounceMs,
    maxWaitMs: presenceMaxWaitMs,
    getUsernames: getBoardUsernames
})

let db = null
let mongoClient = null
const boards = new Map()
const preconfiguredBoards = new Map()
const adminSockets = new Set()
let adminStateTimer = null
let activeBoardsCache = { json: null, expiresAt: 0 }
const linesStore = createMongoLinesStore({
    getCollection: () => (memoryReady() ? db.collection(linesCollectionName) : null),
    flushIntervalMs: mongoFlushMs,
    maxBatchSize: mongoBatchMax,
    defaultReplayLimit: replayLimit
})
let globalCanvasConfig = cloneVirtualCanvasConfig({
    width: parseNumber(process.env.DEFAULT_CANVAS_WIDTH, DEFAULT_VIRTUAL_CANVAS.width),
    height: parseNumber(process.env.DEFAULT_CANVAS_HEIGHT, DEFAULT_VIRTUAL_CANVAS.height)
}, DEFAULT_VIRTUAL_CANVAS)

app.use(express.json())
app.use(express.urlencoded({ extended: false }))
app.use(gifUrlPrefix, express.static(gifTempDir, {
    fallthrough: false,
    immutable: true,
    maxAge: '30m'
}))

app.post('/files', express.text({ type: '*/*', limit: gifMaxBytes }), async function(req, res) {
    try {
        const saved = await saveTemporaryGif(req.body)
        res.json({ filename: saved.urlPath.replace(/^\//, ''), url: saved.urlPath })
        console.log('Saved GIF: ' + saved.urlPath)
    } catch (error) {
        sendGifError(res, error)
    }
})

app.post('/api/gifs/giphy', express.text({ type: '*/*', limit: gifMaxBytes }), async function(req, res) {
    if (!giphyApiKey) {
        res.status(503).json({ error: 'giphy_not_configured' })
        return
    }

    try {
        const saved = await saveTemporaryGif(req.body)
        const gifFile = await readFile(saved.path)
        const formData = new FormData()
        formData.append('api_key', giphyApiKey)
        formData.append('username', giphyUsername)
        formData.append('file', new Blob([gifFile], { type: 'image/gif' }), saved.filename)
        formData.append('tags', giphyTags)

        const response = await fetch('https://upload.giphy.com/v1/gifs', {
            method: 'POST',
            body: formData
        })

        const payload = await response.json().catch(() => null)
        if (!response.ok || !payload?.data?.id) {
            console.error('GIPHY upload failed:', payload)
            res.status(502).json({ error: 'giphy_upload_failed' })
            return
        }

        const id = payload.data.id
        res.json({
            id,
            gifUrl: `https://media.giphy.com/media/${id}/giphy.gif`,
            mp4Url: `https://media.giphy.com/media/${id}/giphy.mp4`
        })
    } catch (error) {
        sendGifError(res, error)
    }
})

app.get('/api/boards/active', function(req, res) {
    res.setHeader('Content-Type', 'application/json')
    const now = Date.now()
    if (activeBoardsCacheTtlMs > 0 && activeBoardsCache.json && now < activeBoardsCache.expiresAt) {
        res.send(activeBoardsCache.json)
        return
    }
    const payload = JSON.stringify({
        boards: getActiveBoards(),
        updatedAt: new Date(now).toISOString()
    })
    if (activeBoardsCacheTtlMs > 0) {
        activeBoardsCache = {
            json: payload,
            expiresAt: now + activeBoardsCacheTtlMs
        }
    }
    res.send(payload)
})

app.get('/api/brushes', async function(req, res) {
    if (!memoryReady()) {
        res.json({ memoryEnabled: false, brushes: [] })
        return
    }

    try {
        const brushes = await db.collection(brushesCollectionName)
            .find({ status: 'approved' })
            .project({
                _id: 0,
                id: 1,
                nombre: 1,
                descripcion: 1,
                author: 1,
                code: 1,
                approvedAt: 1,
                createdAt: 1
            })
            .sort({ approvedAt: -1, createdAt: -1 })
            .toArray()

        res.json({ memoryEnabled: true, brushes })
    } catch (error) {
        console.error('Failed to load community brushes:', error)
        res.status(500).json({ error: 'brushes_load_failed' })
    }
})

app.post('/api/brushes/submit', async function(req, res) {
    if (!memoryReady()) {
        res.status(503).json({ error: 'community_brushes_disabled' })
        return
    }

    const nombre = String(req.body?.nombre || '').trim().slice(0, 24)
    const descripcion = String(req.body?.descripcion || '').trim().slice(0, 120)
    const author = String(req.body?.author || '').trim().slice(0, 40)
    const code = String(req.body?.code || '')

    if (nombre.length < 2) {
        res.status(400).json({ error: 'El nombre debe tener al menos 2 caracteres.' })
        return
    }
    if (descripcion.length < 4) {
        res.status(400).json({ error: 'La descripción debe tener al menos 4 caracteres.' })
        return
    }

    const staticCheck = validateBrushCodeStatic(code)
    if (!staticCheck.ok) {
        res.status(400).json({ error: staticCheck.error })
        return
    }

    const slug = nombre
        .toLowerCase()
        .normalize('NFD')
        .replace(/[\u0300-\u036f]/g, '')
        .replace(/[^a-z0-9]+/g, '-')
        .replace(/^-|-$/g, '') || 'pincel'

    const now = new Date()
    const doc = {
        id: `comm-${slug}-${randomBytes(3).toString('hex')}`,
        nombre,
        descripcion,
        author,
        code,
        status: 'pending',
        createdAt: now,
        reviewedAt: null,
        reviewedBy: null,
        approvedAt: null
    }

    try {
        await db.collection(brushesCollectionName).insertOne(doc)
        emitAdminBrushesUpdated()
        res.status(201).json({
            ok: true,
            brush: {
                id: doc.id,
                nombre: doc.nombre,
                descripcion: doc.descripcion,
                author: doc.author,
                status: doc.status,
                createdAt: doc.createdAt
            }
        })
    } catch (error) {
        console.error('Failed to submit community brush:', error)
        res.status(500).json({ error: 'brush_submit_failed' })
    }
})

app.get('/admin/api/brushes', async function(req, res) {
    const admin = await getAdminFromRequest(req)
    if (!admin) {
        res.status(401).json({ error: 'unauthorized' })
        return
    }
    if (!db) {
        res.status(503).json({ error: 'mongo_unavailable' })
        return
    }

    try {
        const brushes = await db.collection(brushesCollectionName)
            .find({})
            .project({ _id: 0 })
            .sort({ createdAt: -1 })
            .toArray()
        res.json({ brushes })
    } catch (error) {
        console.error('Failed to list admin brushes:', error)
        res.status(500).json({ error: 'admin_brushes_load_failed' })
    }
})

app.post('/admin/api/brushes/:id/moderate', async function(req, res) {
    const admin = await getAdminFromRequest(req)
    if (!admin) {
        res.status(401).json({ error: 'unauthorized' })
        return
    }
    if (!db) {
        res.status(503).json({ error: 'mongo_unavailable' })
        return
    }

    const id = String(req.params.id || '').trim()
    const action = String(req.body?.action || '').trim()
    if (!id || !['approve', 'reject', 'disable'].includes(action)) {
        res.status(400).json({ error: 'invalid_moderation_request' })
        return
    }

    const now = new Date()
    const nextStatus = action === 'approve' ? 'approved' : 'rejected'

    try {
        const result = await db.collection(brushesCollectionName).findOneAndUpdate(
            { id },
            {
                $set: {
                    status: nextStatus,
                    reviewedAt: now,
                    reviewedBy: admin.username,
                    approvedAt: action === 'approve' ? now : null
                }
            },
            { returnDocument: 'after', projection: { _id: 0 } }
        )

        if (!result) {
            res.status(404).json({ error: 'brush_not_found' })
            return
        }

        io.emit('brushesUpdated')
        emitAdminBrushesUpdated()
        res.json({ ok: true, brush: result })
    } catch (error) {
        console.error('Failed to moderate brush:', error)
        res.status(500).json({ error: 'brush_moderate_failed' })
    }
})

app.get('/admin/api/session', async function(req, res) {
    const admin = await getAdminFromRequest(req)
    res.json({ authenticated: Boolean(admin), username: admin?.username || null })
})

app.post('/admin/api/login', async function(req, res) {
    if (!db) {
        res.status(503).json({ error: 'mongo_unavailable' })
        return
    }

    const username = String(req.body?.username || '').trim()
    const password = String(req.body?.password || '')
    if (!username || !password) {
        res.status(400).json({ error: 'missing_credentials' })
        return
    }

    const admin = await db.collection('admin_users').findOne({ username })
    if (!admin || !(await verifyPassword(password, admin.passwordHash))) {
        res.status(401).json({ error: 'invalid_credentials' })
        return
    }

    const token = randomBytes(32).toString('hex')
    const now = new Date()
    const expiresAt = new Date(now.getTime() + adminSessionTtlSeconds * 1000)
    await db.collection('admin_sessions').insertOne({
        token,
        username,
        createdAt: now,
        expiresAt
    })

    setAdminCookie(res, token, expiresAt)
    res.json({ authenticated: true, username })
})

app.post('/admin/api/logout', async function(req, res) {
    const token = getCookie(req.headers.cookie, adminCookieName)
    if (token && db) {
        await db.collection('admin_sessions').deleteOne({ token })
    }
    clearAdminCookie(res)
    res.json({ authenticated: false })
})

app.use(handler)

io.on('connection', async function(socket) {
    if (socket.handshake.query?.admin === '1') {
        await handleAdminConnection(socket)
        return
    }

    handleBoardConnection(socket)
})

async function handleAdminConnection(socket) {
    const admin = await getAdminFromCookieHeader(socket.handshake.headers.cookie)
    if (!admin) {
        socket.emit('admin:error', { error: 'unauthorized' })
        socket.disconnect(true)
        return
    }

    socket.data.admin = admin
    adminSockets.add(socket)
    emitAdminStateTo(socket)

    socket.on('admin:erase-board', async function(data, callback) {
        const board = String(data?.board || '').trim()
        if (!board) {
            callback?.({ ok: false, error: 'missing_board' })
            return
        }

        try {
            const deleted = await eraseBoard(board)
            callback?.({ ok: true, deleted })
        } catch (err) {
            console.error(err)
            callback?.({ ok: false, error: 'erase_failed' })
        }
    })

    socket.on('admin:erase-user', async function(data, callback) {
        const board = String(data?.board || '').trim()
        const trazosId = String(data?.trazosId || '').trim()
        if (!board || !trazosId) {
            callback?.({ ok: false, error: 'missing_user' })
            return
        }

        try {
            const deleted = await eraseUser(board, trazosId)
            callback?.({ ok: true, deleted })
        } catch (err) {
            console.error(err)
            callback?.({ ok: false, error: 'erase_failed' })
        }
    })

    socket.on('admin:update-board-features', async function(data, callback) {
        const boardId = String(data?.board || '').trim()
        const board = boards.get(boardId)
        if (!board) {
            callback?.({ ok: false, error: 'board_not_found' })
            return
        }

        if (data?.features?.autoEraseOldTrazos !== undefined) {
            const normalized = normalizeAutoEraseFeature(data.features.autoEraseOldTrazos)
            if (!normalized) {
                callback?.({ ok: false, error: 'invalid_auto_erase' })
                return
            }
            board.features.autoEraseOldTrazos = normalized
        }

        if (data?.features?.virtualCanvas !== undefined) {
            const normalizedCanvas = normalizeVirtualCanvasConfig(data.features.virtualCanvas)
            if (!normalizedCanvas) {
                callback?.({ ok: false, error: 'invalid_virtual_canvas' })
                return
            }
            board.features.virtualCanvas = normalizedCanvas
            preconfiguredBoards.set(boardId, normalizedCanvas)
            if (db) {
                await db.collection('board_settings').updateOne(
                    { _id: `room:${boardId}` },
                    { $set: { type: 'room', boardId, virtualCanvas: normalizedCanvas, updatedAt: new Date() } },
                    { upsert: true }
                ).catch((err) => console.error('Failed to persist room canvas setting:', err))
            }
        }

        try {
            const pruned = await pruneBoardIfNeeded(board)
            const features = cloneBoardFeatures(board.features)
            io.to(board.id).emit('boardFeaturesUpdated', {
                roomId: board.id,
                features
            })
            scheduleAdminState()
            callback?.({ ok: true, pruned, features })
        } catch (err) {
            console.error(err)
            callback?.({ ok: false, error: 'feature_update_failed' })
        }
    })

    socket.on('admin:update-global-canvas', async function(data, callback) {
        const normalized = normalizeVirtualCanvasConfig(data?.virtualCanvas)
        if (!normalized) {
            callback?.({ ok: false, error: 'invalid_virtual_canvas' })
            return
        }

        globalCanvasConfig = normalized
        try {
            if (db) {
                await db.collection('board_settings').updateOne(
                    { _id: 'global' },
                    { $set: { type: 'global', virtualCanvas: normalized, updatedAt: new Date() } },
                    { upsert: true }
                )
            }
            scheduleAdminState()
            callback?.({ ok: true, globalCanvas: cloneVirtualCanvasConfig(globalCanvasConfig) })
        } catch (err) {
            console.error(err)
            callback?.({ ok: false, error: 'global_canvas_update_failed' })
        }
    })

    socket.on('admin:set-room-canvas', async function(data, callback) {
        const boardId = normalizeRoomName(data?.board)
        if (!boardId) {
            callback?.({ ok: false, error: 'missing_board' })
            return
        }
        const normalized = normalizeVirtualCanvasConfig(data?.virtualCanvas)
        if (!normalized) {
            callback?.({ ok: false, error: 'invalid_virtual_canvas' })
            return
        }

        preconfiguredBoards.set(boardId, normalized)
        try {
            if (db) {
                await db.collection('board_settings').updateOne(
                    { _id: `room:${boardId}` },
                    { $set: { type: 'room', boardId, virtualCanvas: normalized, updatedAt: new Date() } },
                    { upsert: true }
                )
            }

            const liveBoard = boards.get(boardId)
            if (liveBoard) {
                liveBoard.features.virtualCanvas = cloneVirtualCanvasConfig(normalized)
                io.to(liveBoard.id).emit('boardFeaturesUpdated', {
                    roomId: liveBoard.id,
                    features: cloneBoardFeatures(liveBoard.features)
                })
            }

            scheduleAdminState()
            callback?.({ ok: true, board: boardId, virtualCanvas: cloneVirtualCanvasConfig(normalized) })
        } catch (err) {
            console.error(err)
            callback?.({ ok: false, error: 'room_canvas_update_failed' })
        }
    })

    socket.on('admin:delete-room-canvas', async function(data, callback) {
        const boardId = normalizeRoomName(data?.board)
        if (!boardId) {
            callback?.({ ok: false, error: 'missing_board' })
            return
        }

        preconfiguredBoards.delete(boardId)
        try {
            if (db) {
                await db.collection('board_settings').deleteOne({ _id: `room:${boardId}` })
            }
            scheduleAdminState()
            callback?.({ ok: true, board: boardId })
        } catch (err) {
            console.error(err)
            callback?.({ ok: false, error: 'room_canvas_delete_failed' })
        }
    })

    socket.on('disconnect', function() {
        adminSockets.delete(socket)
    })
}

function handleBoardConnection(socket) {
    let chatUser = false
    const roomId = String(socket.handshake.query?.room_id || 'default')
    const requestedPrivateBoard = parseBoolean(socket.handshake.query?.private, false)
    const clientId = socket.id
    const existingBoard = boards.get(roomId)

    if (roomMaxClients > 0 && existingBoard && existingBoard.sockets.size >= roomMaxClients) {
        socket.emit('boardFull', {
            roomId,
            maxClients: roomMaxClients,
            onlineUsers: existingBoard.sockets.size
        })
        const disconnectTimer = setTimeout(() => {
            socket.disconnect(true)
        }, 50)
        if (typeof disconnectTimer.unref === 'function') {
            disconnectTimer.unref()
        }
        return
    }

    const boardExisted = Boolean(existingBoard)
    const board = ensureBoard(roomId, requestedPrivateBoard)
    const parsedUa = uap(socket.request.headers['user-agent'])
    const user = {
        socketId: clientId,
        trazosId: null,
        board: roomId,
        username: null,
        rawEvents: 0,
        ua: parsedUa.os?.name ? `${parsedUa.os.name} ${parsedUa.os.version || ''}`.trim() : 'Unknown',
        connected: true,
        createdAt: new Date(),
        lastEventAt: null,
        time: new Date().toTimeString().split(' ')[0]
    }

    socket.join(roomId)
    board.sockets.set(clientId, user)
    board.lastActiveAt = new Date()
    socket.joinAnnouncementSent = false
    emitBoardSessionInfo(socket, board, boardExisted)
    emitBoardPresence(board)
    scheduleAdminState()

    if (globalConnectionsBroadcast) {
        io.emit('connections', {
            connections: getOnlineUserCount()
        })
    }

    function setCanvasUsername(rawUsername) {
        const normalizedUsername = normalizeUsername(rawUsername)
        if (!normalizedUsername) return ''
        socket.canvasUsername = normalizedUsername
        user.username = normalizedUsername
        return normalizedUsername
    }

    function announceBoardJoinIfNeeded(username) {
        if (!username || socket.joinAnnouncementSent) return
        socket.joinAnnouncementSent = true
        socket.broadcast.to(roomId).emit('boardUserJoined', {
            username,
            onlineUsers: board.sockets.size
        })
    }

    socket.on('clientConnectionEvent', async function(data) {
        user.trazosId = data?.id == null ? null : String(data.id)
        if (user.trazosId) {
            cancelPendingDisconnectErase(board, user.trazosId)
        }
        const normalizedUsername = setCanvasUsername(data?.username)
        emitBoardPresence(board)
        announceBoardJoinIfNeeded(normalizedUsername)
        scheduleAdminState()

        const replay = boardReplay.getReplayForClient(board, data?.sinceSeq)
        if (replay.mode === 'delta') {
            if (replay.lines.length > 0) {
                socket.emit('previousLines', replay)
            }
            return
        }

        if (memoryReady()) {
            const boardLines = await linesStore.loadBoardSnapshot(roomId, replayLimit)
            if (boardLines.length || data?.sinceSeq != null) {
                socket.emit('previousLines', {
                    mode: 'snapshot',
                    lines: boardLines,
                    currentSeq: board.seq || 0
                })
            }
            return
        }

        if (replay.lines.length > 0 || data?.sinceSeq != null) {
            socket.emit('previousLines', replay)
        }
    })

    socket.on('setCanvasUsername', function(data) {
        const normalizedUsername = setCanvasUsername(data?.username)
        emitBoardPresence(board)
        announceBoardJoinIfNeeded(normalizedUsername)
        scheduleAdminState()
    })

    socket.on('new message', function (data) {
        socket.broadcast.to(roomId).emit('new message', {
            username: socket.username,
            text: data
        })
    })

    socket.on('add user', function (username) {
        if (chatUser) return
        socket.username = normalizeUsername(username)
        if (!socket.username) return
        const normalizedUsername = setCanvasUsername(socket.username)
        chatUser = true
        board.chatUsernames.push(socket.username)
        emitBoardPresence(board)
        announceBoardJoinIfNeeded(normalizedUsername)

        socket.emit('chat login', {
            username: socket.username,
            numUsers: board.chatUsernames.length,
            usernames: board.chatUsernames
        })
        socket.broadcast.to(roomId).emit('user joined', {
            username: socket.username,
            numUsers: board.chatUsernames.length,
            usernames: board.chatUsernames
        })
        scheduleAdminState()
    })

    socket.on('typing', function () {
        socket.broadcast.to(roomId).emit('typing', {
            username: socket.username
        })
    })

    socket.on('stop typing', function () {
        socket.broadcast.to(roomId).emit('stop typing', {
            username: socket.username
        })
    })

    socket.on('externalMouseEvent', async function(data) {
        const now = new Date()
        const event = data?.e
        const layer = Number(data?.layer || 0)
        const trazosId = data?.id == null ? user.trazosId : String(data.id)
        if (trazosId && !user.trazosId) user.trazosId = trazosId
        debugSocketEvent('receive', roomId, clientId, data)

        trackActiveStroke(board, event, trazosId, layer, clientId)
        board.lastActiveAt = now
        board.lastEventAt = now
        user.lastEventAt = now

        const seq = boardReplay.recordDraw(board, data, now)
        const outboundEvent = { ...data, seq }
        const broadcastQueued = broadcastBatcher.enqueue(socket, board, outboundEvent)
        if (broadcastQueued) {
            debugSocketEvent('broadcast', roomId, clientId, outboundEvent)
        }

        const pointCount = event === 'DRAGGED_BATCH' && Array.isArray(data?.points)
            ? data.points.length
            : 1
        user.rawEvents += pointCount
        recordDrawStats(board, {
            event,
            layer,
            trazosId,
            pointCount,
            gestureId: data?.gesture_id,
            timestamp: now
        })

        if (memoryReady()) {
            linesStore.enqueueInsert({
                board: roomId,
                id: data?.gesture_id,
                data,
                event,
                layer,
                trazosId,
                socketId: clientId,
                user: trazosId || clientId,
                timestamp: now
            })
            if (event === 'RELEASED') {
                pruneBoardIfNeeded(board).catch((err) => {
                    console.error('Failed to prune board trazos:', err)
                })
            }
        }

        scheduleAdminState()
    })

    socket.on('deleteEvent', async function(data) {
        broadcastBatcher.flush(board)
        const seq = boardReplay.recordDelete(board, data, new Date())
        socket.broadcast.to(roomId).emit('deleteEvent', { ...data, seq })

        const layer = Number(data?.layer || 0)
        const strokeOwnerId = data?.id == null ? user.trazosId : String(data.id)
        recordLayerDeleteStats(board, strokeOwnerId, layer)

        if (memoryReady() && strokeOwnerId) {
            await linesStore.deleteUserLayer(roomId, strokeOwnerId, layer)
        }
        scheduleAdminState()
    })

    socket.on('disconnect', function(reason) {
        if (chatUser) {
            board.chatUsernames = board.chatUsernames.filter((name) => name !== socket.username)
            socket.broadcast.to(roomId).emit('chat logout', {
                numUsers: board.chatUsernames.length,
                usernames: board.chatUsernames
            })
        }

        const disconnectedTrazosId = user.trazosId
        if (board.sockets.size > 1) {
            broadcastBatcher.flush(board)
        } else {
            broadcastBatcher.clear(board)
        }
        clearSocketActiveStrokes(board, clientId)
        board.sockets.delete(clientId)
        board.lastActiveAt = new Date()
        emitBoardPresence(board)

        if (board.sockets.size < 1) {
            clearPendingDisconnectErases(board)
            presenceScheduler.clear(board)
            broadcastBatcher.clear(board)
            if (memoryReady()) {
                linesStore.deleteBoard(roomId).catch((error) => {
                    console.error('Failed to delete empty board lines:', error)
                })
            }
            boards.delete(roomId)
            activeBoardsCache.expiresAt = 0
        } else if (disconnectedTrazosId && !boardHasTrazosId(board, disconnectedTrazosId)) {
            const isCleanDisconnect = reason === 'client namespace disconnect'
            if (isCleanDisconnect || disconnectEraseGraceMs <= 0) {
                eraseDisconnectedUserTrazos(board, disconnectedTrazosId).catch((error) => {
                    console.error('Failed to erase disconnected user trazos:', error)
                })
            } else {
                scheduleDisconnectErase(board, disconnectedTrazosId)
            }
        }

        if (globalConnectionsBroadcast) {
            io.emit('user_disconnected', {
                connections: getOnlineUserCount()
            })
        }
        scheduleAdminState()
    })
}

function ensureBoard(boardId, isPrivate = false) {
    if (!boards.has(boardId)) {
        activeBoardsCache.expiresAt = 0
        const now = new Date()
        boards.set(boardId, {
            id: boardId,
            isPrivate,
            createdAt: now,
            lastActiveAt: now,
            lastEventAt: null,
            sockets: new Map(),
            activeStrokes: new Map(),
            activeStrokesBySocket: new Map(),
            pendingBroadcasts: [],
            broadcastTimer: null,
            presenceTimer: null,
            presenceFirstScheduledAt: null,
            pendingDisconnectErases: new Map(),
            seq: 0,
            evictedBeforeSeq: 0,
            lastResetSeq: 0,
            replayBuffer: [],
            stats: createEmptyStats(),
            userStatsByTrazosId: new Map(),
            completedStrokesFifo: [],
            statsSeeded: !memoryReady(),
            fifoSeeded: !memoryReady(),
            chatUsernames: [],
            features: defaultBoardFeatures(boardId)
        })
    }
    return boards.get(boardId)
}

function defaultBoardFeatures(boardId = '') {
    const presetCanvas = boardId ? preconfiguredBoards.get(boardId) : null
    return {
        autoEraseOldTrazos: {
            enabled: false,
            maxTrazos: autoEraseDefaultMaxTrazos
        },
        virtualCanvas: cloneVirtualCanvasConfig(presetCanvas || globalCanvasConfig, globalCanvasConfig)
    }
}

function cloneBoardFeatures(features) {
    return {
        autoEraseOldTrazos: {
            enabled: Boolean(features?.autoEraseOldTrazos?.enabled),
            maxTrazos: Number(features?.autoEraseOldTrazos?.maxTrazos || autoEraseDefaultMaxTrazos)
        },
        virtualCanvas: cloneVirtualCanvasConfig(features?.virtualCanvas, globalCanvasConfig)
    }
}

function normalizeAutoEraseFeature(feature) {
    if (!feature || typeof feature !== 'object') return null
    const maxTrazos = Number(feature.maxTrazos)
    if (!Number.isInteger(maxTrazos) || maxTrazos < 1 || maxTrazos > autoEraseMaxTrazosLimit) {
        return null
    }

    return {
        enabled: Boolean(feature.enabled),
        maxTrazos
    }
}

function getActiveBoards() {
    return Array.from(boards.values())
        .filter((board) => board && !board.isPrivate && board.sockets.size > 0)
        .sort((a, b) => {
            if (b.sockets.size !== a.sockets.size) return b.sockets.size - a.sockets.size
            return String(b.lastActiveAt || '').localeCompare(String(a.lastActiveAt || ''))
        })
        .map((board) => ({
            id: board.id,
            connections: board.sockets.size
        }))
}

function getOnlineUserCount() {
    let count = 0
    for (const board of boards.values()) {
        count += board.sockets.size
    }
    return count
}

function getBoardUsernames(board) {
    return Array.from(board.sockets.values())
        .map((user) => user.username)
        .filter(Boolean)
}

function emitBoardPresence(board) {
    presenceScheduler.schedule(board)
}

function emitBoardSessionInfo(socket, board, boardExisted) {
    socket.emit('boardSessionInfo', {
        roomId: board.id,
        onlineUsers: board.sockets.size,
        joinedExistingBoard: boardExisted,
        isPrivate: board.isPrivate,
        users: getBoardUsernames(board),
        currentSeq: board.seq || 0,
        features: cloneBoardFeatures(board.features)
    })
}

function boardHasTrazosId(board, trazosId) {
    if (!board || !trazosId) return false
    for (const user of board.sockets.values()) {
        if (user.trazosId === trazosId) return true
    }
    return false
}

function cancelPendingDisconnectErase(board, trazosId) {
    if (!board?.pendingDisconnectErases || !trazosId) return
    const timer = board.pendingDisconnectErases.get(trazosId)
    if (timer) {
        clearTimeout(timer)
        board.pendingDisconnectErases.delete(trazosId)
    }
}

function clearPendingDisconnectErases(board) {
    if (!board?.pendingDisconnectErases) return
    for (const timer of board.pendingDisconnectErases.values()) {
        clearTimeout(timer)
    }
    board.pendingDisconnectErases.clear()
}

function scheduleDisconnectErase(board, trazosId) {
    cancelPendingDisconnectErase(board, trazosId)
    const timer = setTimeout(() => {
        board.pendingDisconnectErases.delete(trazosId)
        if (boards.get(board.id) !== board) return
        if (boardHasTrazosId(board, trazosId)) return
        eraseDisconnectedUserTrazos(board, trazosId).catch((error) => {
            console.error('Failed to erase disconnected user trazos:', error)
        })
    }, disconnectEraseGraceMs)
    if (typeof timer.unref === 'function') {
        timer.unref()
    }
    board.pendingDisconnectErases.set(trazosId, timer)
}

function trackActiveStroke(board, event, trazosId, layer, socketId) {
    if (!trazosId) return
    const key = `${socketId}:${trazosId}:${layer}`
    if (event === 'PRESS') {
        if (!board.activeStrokes.has(key)) {
            board.activeStrokes.set(key, { socketId, trazosId, layer })
            board.activeStrokesBySocket.set(socketId, (board.activeStrokesBySocket.get(socketId) || 0) + 1)
        }
    }
    if (event === 'RELEASED') {
        if (board.activeStrokes.delete(key)) {
            const nextCount = (board.activeStrokesBySocket.get(socketId) || 1) - 1
            if (nextCount > 0) board.activeStrokesBySocket.set(socketId, nextCount)
            else board.activeStrokesBySocket.delete(socketId)
        }
    }
}

function clearSocketActiveStrokes(board, socketId) {
    board.activeStrokesBySocket?.delete(socketId)
    for (const [key, stroke] of board.activeStrokes.entries()) {
        if (stroke.socketId === socketId) {
            board.activeStrokes.delete(key)
        }
    }
}

async function eraseDisconnectedUserTrazos(board, trazosId) {
    if (!board || !trazosId) return 0

    emitDeleteForUser(board, trazosId)
    recordUserDeleteStats(board, trazosId)

    for (const [key, stroke] of board.activeStrokes.entries()) {
        if (stroke.trazosId === trazosId) {
            board.activeStrokes.delete(key)
            const nextCount = (board.activeStrokesBySocket.get(stroke.socketId) || 1) - 1
            if (nextCount > 0) board.activeStrokesBySocket.set(stroke.socketId, nextCount)
            else board.activeStrokesBySocket.delete(stroke.socketId)
        }
    }

    if (!memoryReady()) return 0

    return linesStore.deleteUser(board.id, trazosId)
}

async function seedUnseededBoardStats(onlineBoards) {
    if (!memoryReady()) return
    const unseeded = onlineBoards.filter((board) => !board.statsSeeded)
    if (unseeded.length === 0) return

    const oldestCreatedAt = unseeded.reduce(
        (min, b) => (b.createdAt < min ? b.createdAt : min),
        unseeded[0].createdAt
    )
    const boardIds = unseeded.map((b) => b.id)
    const seeded = await loadLineStats(boardIds, oldestCreatedAt)

    for (const board of unseeded) {
        const boardSeed = seeded.boards.get(board.id) || null
        const userSeeds = []
        const prefix = `${board.id}:`
        for (const [key, userStats] of seeded.users.entries()) {
            if (key.startsWith(prefix)) {
                userSeeds.push({ trazosId: key.slice(prefix.length), stats: userStats })
            }
        }
        mergeSeededBoardStats(board, boardSeed, userSeeds)
        board.statsSeeded = true
    }
}

async function buildAdminState() {
    const onlineBoards = Array.from(boards.values()).filter((board) => board.sockets.size > 0)
    await seedUnseededBoardStats(onlineBoards)

    const boardStates = onlineBoards.map((board) => {
        const boardStats = board.stats || createEmptyStats()
        const users = Array.from(board.sockets.values()).map((user) => {
            const trazosId = user.trazosId || ''
            const userStats = (trazosId && board.userStatsByTrazosId?.get(trazosId)) || createEmptyStats()
            const activeStroke = (board.activeStrokesBySocket?.get(user.socketId) || 0) > 0

            return {
                displayName: user.username || user.trazosId || user.socketId,
                trazosId: user.trazosId,
                socketId: user.socketId,
                ua: user.ua,
                connected: user.connected,
                activeStroke,
                createdAt: user.createdAt.toISOString(),
                lastEventAt: user.lastEventAt?.toISOString() || userStats.lastEventAt?.toISOString() || null,
                completedStrokes: userStats.completed,
                rawEvents: userStats.raw,
                layers: userStats.layers
            }
        })

        return {
            id: board.id,
            onlineUsers: users.length,
            activeStrokes: board.activeStrokes.size,
            createdAt: board.createdAt.toISOString(),
            lastEventAt: board.lastEventAt?.toISOString() || boardStats.lastEventAt?.toISOString() || null,
            completedStrokes: boardStats.completed,
            rawEvents: boardStats.raw,
            layers: boardStats.layers,
            features: cloneBoardFeatures(board.features),
            users
        }
    }).sort((a, b) => b.onlineUsers - a.onlineUsers || a.id.localeCompare(b.id))

    const totals = boardStates.reduce((acc, board) => {
        acc.onlineBoards++
        acc.onlineUsers += board.onlineUsers
        acc.activeStrokes += board.activeStrokes
        acc.completedStrokes += board.completedStrokes
        acc.rawEvents += board.rawEvents
        return acc
    }, {
        onlineBoards: 0,
        onlineUsers: 0,
        activeStrokes: 0,
        completedStrokes: 0,
        rawEvents: 0
    })

    return {
        generatedAt: new Date().toISOString(),
        globalCanvas: cloneVirtualCanvasConfig(globalCanvasConfig),
        preconfiguredBoards: Array.from(preconfiguredBoards.entries())
            .sort(([a], [b]) => a.localeCompare(b))
            .map(([id, virtualCanvas]) => ({
                id,
                online: boards.has(id),
                virtualCanvas: cloneVirtualCanvasConfig(virtualCanvas)
            })),
        totals,
        boards: boardStates
    }
}

async function loadLineStats(boardIds, beforeDate = null) {
    const result = {
        boards: new Map(),
        users: new Map()
    }
    if (!db || boardIds.length < 1) return result

    const matchStage = { board: { $in: boardIds } }
    if (beforeDate) {
        matchStage.timestamp = { $lt: beforeDate }
    }

    const rows = await db.collection(linesCollectionName).aggregate([
        { $match: matchStage },
        {
            $project: {
                board: 1,
                event: { $ifNull: ['$event', '$data.e'] },
                layer: { $ifNull: ['$layer', '$data.layer'] },
                trazosId: { $ifNull: ['$trazosId', '$data.id'] },
                timestamp: 1
            }
        },
        {
            $facet: {
                boards: [
                    {
                        $group: {
                            _id: { board: '$board', layer: '$layer' },
                            raw: { $sum: 1 },
                            lastEventAt: { $max: '$timestamp' },
                            completed: {
                                $sum: { $cond: [{ $eq: ['$event', 'RELEASED'] }, 1, 0] }
                            }
                        }
                    }
                ],
                users: [
                    {
                        $group: {
                            _id: { board: '$board', trazosId: '$trazosId', layer: '$layer' },
                            raw: { $sum: 1 },
                            lastEventAt: { $max: '$timestamp' },
                            completed: {
                                $sum: { $cond: [{ $eq: ['$event', 'RELEASED'] }, 1, 0] }
                            }
                        }
                    }
                ]
            }
        }
    ]).toArray()

    const facets = rows[0] || { boards: [], users: [] }
    for (const row of facets.boards) {
        const stats = ensureStats(result.boards, row._id.board)
        addLayerStats(stats, row._id.layer, row.raw, row.completed, row.lastEventAt)
    }
    for (const row of facets.users) {
        if (!row._id.trazosId) continue
        const stats = ensureStats(result.users, `${row._id.board}:${row._id.trazosId}`)
        addLayerStats(stats, row._id.layer, row.raw, row.completed, row.lastEventAt)
    }

    return result
}

function emptyStats() {
    return {
        raw: 0,
        completed: 0,
        lastEventAt: null,
        layers: [0, 0, 0, 0]
    }
}

function ensureStats(map, key) {
    if (!map.has(key)) map.set(key, emptyStats())
    return map.get(key)
}

function addLayerStats(stats, layer, raw, completed, lastEventAt) {
    const layerIndex = Number(layer || 0)
    stats.raw += raw
    stats.completed += completed
    if (lastEventAt && (!stats.lastEventAt || lastEventAt > stats.lastEventAt)) {
        stats.lastEventAt = lastEventAt
    }
    if (layerIndex >= 0 && layerIndex < stats.layers.length) {
        stats.layers[layerIndex] += completed
    }
}

function scheduleAdminState() {
    if (adminSockets.size < 1 || adminStateTimer) return
    adminStateTimer = setTimeout(async () => {
        adminStateTimer = null
        await emitAdminState()
    }, adminStateIntervalMs)
    if (typeof adminStateTimer.unref === 'function') {
        adminStateTimer.unref()
    }
}

async function emitAdminState() {
    if (adminSockets.size < 1) return
    const state = await buildAdminState()
    for (const socket of adminSockets) {
        socket.emit('admin:state', state)
    }
}

async function emitAdminStateTo(socket) {
    socket.emit('admin:state', await buildAdminState())
}

function emitAdminBrushesUpdated() {
    for (const socket of adminSockets) {
        socket.emit('admin:brushes-updated')
    }
}

async function eraseBoard(board) {
    if (!db) throw new Error('mongo_unavailable')
    await linesStore.flush()
    const boardState = boards.get(board)
    let resetSeq = null
    if (boardState) {
        broadcastBatcher.clear(boardState)
        resetSeq = boardReplay.recordBoardReset(boardState)
        recordResetStats(boardState)
        boardState.activeStrokes.clear()
        boardState.activeStrokesBySocket?.clear()
    }
    const pairs = await getAffectedPairs({ board })
    const deleted = await linesStore.deleteBoard(board)
    emitDeletePairs(board, pairs, resetSeq)
    scheduleAdminState()
    return deleted
}

async function eraseUser(board, trazosId) {
    if (!db) throw new Error('mongo_unavailable')
    await linesStore.flush()
    const pairs = await getAffectedPairs({ board }, trazosId)
    const deleted = await linesStore.deleteUser(board, trazosId)
    const boardState = boards.get(board)
    const seq = boardState ? boardReplay.recordDelete(boardState, { id: trazosId }) : null
    emitDeletePairs(board, pairs, seq)

    if (boardState) {
        recordUserDeleteStats(boardState, trazosId)
        for (const [key, stroke] of boardState.activeStrokes.entries()) {
            if (stroke.trazosId === trazosId) {
                boardState.activeStrokes.delete(key)
                const nextCount = (boardState.activeStrokesBySocket.get(stroke.socketId) || 1) - 1
                if (nextCount > 0) boardState.activeStrokesBySocket.set(stroke.socketId, nextCount)
                else boardState.activeStrokesBySocket.delete(stroke.socketId)
            }
        }
    }
    scheduleAdminState()
    return deleted
}

async function seedCompletedStrokesFifo(board) {
    if (!memoryReady() || board.fifoSeeded) return
    await linesStore.flush()
    const historicalRows = await db.collection(linesCollectionName)
        .find({
            board: board.id,
            event: 'RELEASED',
            timestamp: { $lt: board.createdAt }
        })
        .project({
            _id: 0,
            id: 1,
            layer: 1,
            trazosId: 1,
            'data.gesture_id': 1,
            'data.layer': 1,
            'data.id': 1
        })
        .sort({ timestamp: 1 })
        .toArray()

    const preExisting = []
    for (const row of historicalRows) {
        const gestureId = row.id || row.data?.gesture_id
        if (!gestureId) continue
        preExisting.push({
            gestureId: String(gestureId),
            layer: Number(row.layer ?? row.data?.layer ?? 0),
            ownerId: String(row.trazosId ?? row.data?.id ?? '')
        })
    }
    board.completedStrokesFifo = [...preExisting, ...board.completedStrokesFifo]
    board.fifoSeeded = true
}

async function pruneBoardIfNeeded(board) {
    if (!memoryReady() || !board?.features?.autoEraseOldTrazos?.enabled) return 0

    const maxTrazos = Number(board.features.autoEraseOldTrazos.maxTrazos)
    if (!Number.isInteger(maxTrazos) || maxTrazos < 1) return 0

    await seedCompletedStrokesFifo(board)
    const stale = popStaleCompletedStrokes(board, maxTrazos)
    if (stale.length < 1) return 0

    const staleGestureIds = stale.map((row) => row.gestureId)
    const deleted = await linesStore.deleteByGestureIds(board.id, staleGestureIds)

    for (const row of stale) {
        const deletePayload = {
            layer: Number(row.layer || 0),
            id: String(row.ownerId || ''),
            gesture_id: String(row.gestureId)
        }
        const seq = boardReplay.recordDelete(board, deletePayload)
        io.to(board.id).emit('deleteEvent', { ...deletePayload, seq })
    }

    return deleted
}

async function getAffectedPairs(match, trazosId = null) {
    const pipeline = [
        { $match: match },
        {
            $project: {
                layer: { $ifNull: ['$layer', '$data.layer'] },
                trazosId: { $ifNull: ['$trazosId', '$data.id'] }
            }
        }
    ]
    if (trazosId) pipeline.push({ $match: { trazosId } })
    pipeline.push({
        $group: {
            _id: {
                layer: '$layer',
                trazosId: '$trazosId'
            }
        }
    })

    const rows = await db.collection(linesCollectionName).aggregate(pipeline).toArray()
    return rows
        .filter((row) => row._id.trazosId != null && row._id.layer != null)
        .map((row) => ({
            layer: Number(row._id.layer),
            id: String(row._id.trazosId)
        }))
}

function emitDeletePairs(board, pairs, seq = null) {
    for (const pair of pairs) {
        io.to(board).emit('deleteEvent', seq == null ? pair : { ...pair, seq })
    }
}

function emitDeleteForUser(board, trazosId) {
    const seq = boardReplay.recordDelete(board, { id: trazosId })
    for (let layer = 0; layer < boardLayerCount; layer++) {
        io.to(board.id).emit('deleteEvent', {
            layer,
            id: trazosId,
            seq
        })
    }
}

function memoryReady() {
    return memoryEnabled && db !== null
}

function parseBoolean(value, defaultValue) {
    if (value == null) return defaultValue
    return ['1', 'true', 'yes', 'on'].includes(String(value).toLowerCase())
}

function parseNumber(value, defaultValue) {
    const parsed = Number(value)
    return Number.isFinite(parsed) ? parsed : defaultValue
}

function normalizeUsername(value) {
    if (typeof value !== 'string') return ''
    return value.trim().slice(0, 40)
}

function debugSocketEvent(action, roomId, socketId, data) {
    if (!debugTrazosSocket) return
    console.log('[trazos-socket]', action, {
        roomId,
        socketId,
        event: data?.e,
        id: data?.id,
        gestureId: data?.gesture_id,
        layer: data?.layer,
        x: data?.x,
        y: data?.y
    })
}

function parseCookies(header = '') {
    return header.split(';').reduce((cookies, item) => {
        const index = item.indexOf('=')
        if (index < 0) return cookies
        const key = item.slice(0, index).trim()
        const value = item.slice(index + 1).trim()
        cookies[key] = decodeURIComponent(value)
        return cookies
    }, {})
}

function getCookie(header, name) {
    return parseCookies(header || '')[name]
}

async function getAdminFromRequest(req) {
    return getAdminFromCookieHeader(req.headers.cookie)
}

async function getAdminFromCookieHeader(cookieHeader) {
    if (!db) return null
    const token = getCookie(cookieHeader, adminCookieName)
    if (!token) return null

    const session = await db.collection('admin_sessions').findOne({
        token,
        expiresAt: { $gt: new Date() }
    })
    if (!session) return null
    return { username: session.username }
}

function setAdminCookie(res, token, expiresAt) {
    const maxAge = Math.max(0, Math.floor((expiresAt.getTime() - Date.now()) / 1000))
    res.setHeader('Set-Cookie', `${adminCookieName}=${encodeURIComponent(token)}; Path=/; Max-Age=${maxAge}; HttpOnly; SameSite=Lax`)
}

function clearAdminCookie(res) {
    res.setHeader('Set-Cookie', `${adminCookieName}=; Path=/; Max-Age=0; HttpOnly; SameSite=Lax`)
}

async function verifyPassword(password, passwordHash) {
    const [salt, storedHash] = String(passwordHash || '').split(':')
    if (!salt || !storedHash) return false
    const derived = await scrypt(password, salt, 64)
    const stored = Buffer.from(storedHash, 'hex')
    if (stored.length !== derived.length) return false
    return timingSafeEqual(stored, derived)
}

async function saveTemporaryGif(rawData) {
    return saveGifDataUrl(rawData, {
        directory: gifTempDir,
        urlPrefix: gifUrlPrefix,
        maxBytes: gifMaxBytes
    })
}

function sendGifError(res, error) {
    const status = Number(error?.statusCode || error?.status || 500)
    const safeStatus = status >= 400 && status < 600 ? status : 500
    const message = safeStatus === 500 ? 'gif_processing_failed' : error.message
    if (safeStatus === 500) console.error(error)
    res.status(safeStatus).json({ error: message })
}

function scheduleGifCleanup() {
    const runCleanup = async () => {
        try {
            await cleanupOldGifFiles(gifTempDir, gifTempTtlMs)
        } catch (error) {
            console.error('Failed to clean up temporary GIF files:', error)
        }
    }

    runCleanup()
    setInterval(runCleanup, gifCleanupIntervalMs).unref()
}

async function initDB() {
    if (!memoryEnabled) return
    mongoClient = new MongoClient(mongoUrl)
    await mongoClient.connect()
    db = mongoClient.db(dbName)
    await ensureIndex(db.collection('admin_sessions'), { expiresAt: 1 }, {
        expireAfterSeconds: 0,
        name: 'admin_sessions_expires_at_idx'
    })
    await ensureIndex(db.collection('admin_users'), { username: 1 }, {
        unique: true,
        name: 'admin_users_username_idx'
    })
    await ensureIndex(db.collection(linesCollectionName), { board: 1, timestamp: 1 }, {
        name: 'board_timestamp_idx'
    })
    await ensureIndex(db.collection(linesCollectionName), { board: 1, id: 1 }, {
        name: 'board_id_idx'
    })
    await ensureIndex(db.collection(linesCollectionName), { board: 1, event: 1, timestamp: -1 }, {
        name: 'board_event_timestamp_idx'
    })
    await ensureIndex(db.collection(linesCollectionName), { board: 1, user: 1, layer: 1 }, {
        name: 'board_user_layer_idx'
    })
    await ensureIndex(db.collection(linesCollectionName), { board: 1, trazosId: 1, layer: 1 }, {
        name: 'board_trazos_layer_idx'
    })
    await ensureIndex(db.collection(linesCollectionName), { timestamp: 1 }, {
        name: 'timestamp_ttl_idx',
        expireAfterSeconds: memoryTtlSeconds
    })
    await ensureIndex(db.collection(brushesCollectionName), { id: 1 }, {
        unique: true,
        name: 'brushes_id_idx'
    })
    await ensureIndex(db.collection(brushesCollectionName), { status: 1, createdAt: -1 }, {
        name: 'brushes_status_created_idx'
    })
    await loadBoardSettings()
    console.log('Connected successfully to Mongo')
    console.log('Mongo running on: ' + mongoUrl)
}

async function loadBoardSettings() {
    if (!db) return
    const docs = await db.collection('board_settings').find({}).toArray()
    for (const doc of docs) {
        if (doc._id === 'global') {
            const normalized = normalizeVirtualCanvasConfig(doc.virtualCanvas)
            if (normalized) globalCanvasConfig = normalized
        } else if (doc.type === 'room' && doc.boardId) {
            const normalized = normalizeVirtualCanvasConfig(doc.virtualCanvas)
            if (normalized) preconfiguredBoards.set(String(doc.boardId), normalized)
        }
    }
}

async function ensureIndex(collection, keys, options) {
    try {
        await collection.createIndex(keys, options)
    } catch (err) {
        if (err?.code !== 85) throw err

        const existingIndexes = await collection.indexes()
        const matchingIndex = existingIndexes.find((index) => {
            return JSON.stringify(index.key) === JSON.stringify(keys)
        })
        if (!matchingIndex) throw err
    }
}

async function startServer() {
    scheduleGifCleanup()

    if (memoryEnabled) {
        try {
            await initDB()
        } catch (error) {
            console.error('Failed to initialize Mongo memory:', error)
            process.exit(1)
        }
    } else {
        console.log('Board memory disabled (TRAZOS_MEMORY_ENABLED=false)')
    }

    server.listen(port, () => {
        console.log('Running on *:' + port)
    })
}

startServer()

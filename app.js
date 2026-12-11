
/* =========================================================
   CROSSDROP v1.7 - PHASE 1
   WebRTC File Transfer + Automatic Reconnection
   PeerJS + Windowed ACK + Buffer Management
   ========================================================= */

"use strict";
const $ = (id) => document.getElementById(id);
// PERFORMANCE SETTINGS

// PERFORMANCE SETTINGS - CROSSDROP v1.6

// PERFORMANCE SETTINGS - CROSSDROP v1.6
const CHUNK_SIZE = 128 * 1024; // 128 KB
const START_WINDOW_SIZE = 12;
const MIN_WINDOW_SIZE = 4;
const MAX_WINDOW_SIZE = 40;

const ACK_TIMEOUT = 30000;
const MAX_RETRIES = 4;

const BUFFER_LIMIT = 6 * 1024 * 1024;
const BUFFER_CHECK_INTERVAL = 25;

let currentWindowSize = START_WINDOW_SIZE;
let ackLatencyEwmaMs = 0;
let connectionDiagnosticsTimer = null;

let peer = null;
let connection = null;

let remotePeerId = null;
let reconnectEnabled = false;
let reconnectTimer = null;
let reconnectAttempts = 0;
const RECONNECT_BASE_DELAY = 2000;
const RECONNECT_MAX_DELAY = 15000;

let selectedFiles = [];
let receiverBuffer = new Map();

let transfer = {
    sending: false,
    cancelled: false,
    currentFileId: null,
    fileName: "",
    fileSize: 0,
    mimeType: "application/octet-stream",
    totalChunks: 0,
    receivedBytes: 0
};

const pendingAcks = new Map();
const pendingControls = new Map();
const cancelledTransferIds = new Set();

// Keeps the active sender file available while this page remains open.
let outgoingTransfer = null;
let receivedFileSavedId = null;
let restoreCandidate = null;
let restoreResumeRequested = false;
let restoredReceiverActive = false;
let persistentReceiverAvailable = true;
let receiverChunksSinceMetaSave = 0;
const RECEIVER_META_SAVE_BATCH = 8;
let peerIdFallbackAttempted = false;
const PEER_ID_STORAGE_KEY = "crossdrop-peer-id-v18";
const REMOTE_PEER_STORAGE_KEY = "crossdrop-remote-peer-id-v18";

async function saveSenderRecord() {
    if (!outgoingTransfer || !window.CrossDropStore) return false;
    try {
        if (!outgoingTransfer.fileStored) {
            await CrossDropStore.putFile(outgoingTransfer.id, outgoingTransfer.file);
            outgoingTransfer.fileStored = true;
        }
        await CrossDropStore.putMeta({
            id: outgoingTransfer.id,
            role: "sender",
            status: "active",
            fileName: outgoingTransfer.file.name,
            fileSize: outgoingTransfer.file.size,
            mimeType: outgoingTransfer.file.type || "application/octet-stream",
            lastModified: outgoingTransfer.file.lastModified || Date.now(),
            totalChunks: outgoingTransfer.totalChunks,
            acknowledged: Array.from(outgoingTransfer.acknowledged),
            started: outgoingTransfer.started,
            startTime: outgoingTransfer.startTime,
            remotePeerId: remotePeerId || localStorage.getItem(REMOTE_PEER_STORAGE_KEY) || "",
            updatedAt: Date.now()
        });
        return true;
    } catch (error) {
        console.warn("Could not persist sender transfer:", error);
        setMessage("Local resume storage unavailable. Transfer can continue, but refresh recovery may not work.");
        return false;
    }
}

async function saveReceiverRecord(status = "active") {
    if (!transfer.currentFileId || !window.CrossDropStore) return false;
    try {
        await CrossDropStore.putMeta({
            id: transfer.currentFileId,
            role: "receiver",
            status,
            fileName: transfer.fileName,
            fileSize: transfer.fileSize,
            mimeType: transfer.mimeType,
            totalChunks: transfer.totalChunks,
            receivedBytes: transfer.receivedBytes,
            updatedAt: Date.now()
        });
        return true;
    } catch (error) {
        persistentReceiverAvailable = false;
        console.warn("Receiver persistence unavailable; continuing in memory:", error);
        setMessage("Local storage is unavailable. This transfer can continue, but receiver-side refresh recovery is disabled.");
        return false;
    }
}


/* =========================================================
   TRANSFER HISTORY (v2.0)
   ========================================================= */

async function recordTransferHistory(details) {
    if (!window.CrossDropStore || !details || !details.id) return;
    try {
        const historyId = details.role + ":" + details.id;
        const existing = await CrossDropStore.getHistory();
        const previous = existing.find(item => item.id === historyId);
        await CrossDropStore.putHistory({
            id: historyId,
            transferId: details.id,
            role: details.role,
            fileName: details.fileName || "Unknown file",
            fileSize: Number(details.fileSize) || 0,
            status: details.status || "active",
            createdAt: previous?.createdAt || details.createdAt || Date.now(),
            updatedAt: Date.now()
        });
        renderTransferHistory();
    } catch (error) {
        console.warn("Could not save transfer history:", error);
    }
}

async function renderTransferHistory() {
    const list = $("historyList");
    const count = $("historyCount");
    if (!list || !window.CrossDropStore) return;

    try {
        const records = (await CrossDropStore.getHistory())
            .sort((a, b) => b.updatedAt - a.updatedAt);
        if (count) count.textContent = records.length + (records.length === 1 ? " transfer" : " transfers");
        list.replaceChildren();

        if (!records.length) {
            const empty = document.createElement("p");
            empty.className = "history-empty";
            empty.textContent = "Your transfers will appear here.";
            list.appendChild(empty);
            return;
        }

        for (const record of records) {
            const item = document.createElement("article");
            item.className = "history-item";

            const details = document.createElement("div");
            details.className = "history-details";

            const name = document.createElement("strong");
            name.className = "history-name";
            name.textContent = record.fileName || "Unknown file";

            const meta = document.createElement("span");
            meta.className = "history-meta";
            const size = (Number(record.fileSize || 0) / 1048576).toFixed(2) + " MB";
            const date = new Date(record.updatedAt || Date.now()).toLocaleString();
            meta.textContent = size + " · " + (record.role === "sender" ? "Sent" : "Received") + " · " + date;

            details.append(name, meta);

            const status = document.createElement("span");
            const isCurrentTransfer = record.status === "active" && (
                (record.role === "sender" && outgoingTransfer?.id === record.transferId && transfer.sending) ||
                (record.role === "receiver" && transfer.currentFileId === record.transferId && connection?.open)
            );
            const statusText = record.status === "active"
                ? (isCurrentTransfer ? "In progress" : "Interrupted")
                : record.status.charAt(0).toUpperCase() + record.status.slice(1);
            status.className = "history-status status-" + record.status;
            status.textContent = statusText;

            item.append(details, status);
            list.appendChild(item);
        }
    } catch (error) {
        console.warn("Could not load transfer history:", error);
        list.textContent = "Transfer history is unavailable in this browser.";
    }
}

function addRestoreButton(record) {
    const actions = document.querySelector(".actions");
    if (!actions || document.getElementById("restoreTransferBtn")) return;

    const button = document.createElement("button");
    button.id = "restoreTransferBtn";
    button.type = "button";
    button.className = "secondary-button restore-button";
    button.textContent = "Resume Transfer";
    button.setAttribute("aria-label", "Resume transfer: " + record.fileName);

    const details = document.createElement("span");
    details.className = "restore-transfer-info";
    details.textContent = record.fileName + " · " +
        (record.fileSize / 1048576).toFixed(1) + " MB";

    button.addEventListener("click", async () => {
        try {
            const storedFile = record.file;
            const file = storedFile instanceof File
                ? storedFile
                : new File([storedFile], record.fileName, {
                    type: record.mimeType || "application/octet-stream",
                    lastModified: record.lastModified || Date.now()
                });

            outgoingTransfer = {
                id: record.id,
                file,
                totalChunks: record.totalChunks,
                acknowledged: new Set(record.acknowledged || []),
                started: !!record.started,
                fileStored: true,
                startTime: record.startTime || Date.now()
            };
            selectedFiles = [file];
            transfer.currentFileId = record.id;
            transfer.cancelled = false;
            restoreResumeRequested = true;
            remotePeerId = record.remotePeerId ||
                localStorage.getItem(REMOTE_PEER_STORAGE_KEY) || null;
            reconnectEnabled = !!remotePeerId;

            showSelectedFiles();
            updateButtons();
            button.remove();

            setMessage("Previous transfer restored. Reconnecting to the other device...");
            connectForRestoredTransfer();
        } catch (error) {
            console.error("Could not restore transfer:", error);
            setMessage("Could not restore saved transfer: " + error.message);
        }
    });

    actions.appendChild(button);
    actions.appendChild(details);
}

async function restorePersistentState() {
    if (!window.CrossDropStore) return;

    try {
        await CrossDropStore.open();
        if (navigator.storage && navigator.storage.persist) {
            try { await navigator.storage.persist(); } catch (_) {}
        }

        const records = await CrossDropStore.getAllMeta();
        const activeSender = records
            .filter(item => item.role === "sender" && item.status === "active")
            .sort((a, b) => b.updatedAt - a.updatedAt)[0];

        const activeReceiver = records
            .filter(item => item.role === "receiver" && item.status === "active")
            .sort((a, b) => b.updatedAt - a.updatedAt)[0];

        const completedReceiver = records
            .filter(item => item.role === "receiver" && item.status === "completed")
            .sort((a, b) => b.updatedAt - a.updatedAt)[0];

        if (activeReceiver) {
            restoredReceiverActive = true;
            transfer.currentFileId = activeReceiver.id;
            transfer.fileName = activeReceiver.fileName;
            transfer.fileSize = activeReceiver.fileSize;
            transfer.mimeType = activeReceiver.mimeType;
            transfer.totalChunks = activeReceiver.totalChunks;
            transfer.receivedBytes = activeReceiver.receivedBytes || 0;
            transfer.startedAt = Date.now();

            const indexes = await CrossDropStore.getChunkIndexes(activeReceiver.id);
            receiverBuffer.clear();
            for (const index of indexes) receiverBuffer.set(index, true);
            transfer.receivedBytes = calculateReceivedBytes(indexes, transfer.fileSize);
            receiverChunksSinceMetaSave = indexes.length % RECEIVER_META_SAVE_BATCH;

            const percent = transfer.fileSize
                ? transfer.receivedBytes / transfer.fileSize * 100
                : 0;
            setProgress(percent);
            setTransferStats(transfer.receivedBytes, transfer.fileSize, transfer.startedAt);
            setTransferLabel("Restored " + transfer.fileName);
            setMessage("Interrupted incoming transfer restored. Keep this page open while the sender reconnects.");
        } else if (completedReceiver) {
            receivedFileSavedId = completedReceiver.id;
        }

        if (activeSender) {
            const storedFile = await CrossDropStore.getFile(activeSender.id);
            if (storedFile) {
                restoreCandidate = activeSender;
                addRestoreButton({ ...activeSender, file: storedFile });
            } else {
                await CrossDropStore.deleteTransfer(activeSender.id);
            }
        }
    } catch (error) {
        console.warn("Persistent transfer restore unavailable:", error);
        setMessage("Persistent resume is unavailable in this browser session. Normal transfers can still work.");
    }
}

function connectForRestoredTransfer() {
    if (!restoreResumeRequested || !outgoingTransfer) return;

    if (connection && connection.open) {
        restoreResumeRequested = false;
        sendFiles();
        return;
    }

    if (!peer || !peer.open) {
        setMessage("Restored file is ready. Waiting for the pairing service...");
        return;
    }

    if (!remotePeerId) {
        setMessage("Restored file is ready. Enter the other device's code and connect to resume.");
        return;
    }

    try {
        const conn = peer.connect(remotePeerId, {
            reliable: true,
            serialization: "binary"
        });
        setupConnection(conn, true);
    } catch (error) {
        console.warn("Could not reconnect restored transfer:", error);
        setMessage("Could not reconnect yet. Try connecting to the same device again.");
    }
}




/* =========================================================
   UI HELPERS
   ========================================================= */

function setMessage(message) {
    const el = $("message");
    if (el) el.textContent = message;
}

function setStatus(message) {
    const el = $("connectionStatus");
    if (el) el.textContent = message;
}

function setProgress(percent) {
    const value = Math.max(0, Math.min(100, percent));

    const bar = $("progressBar");
    const label = $("progressPercent");

    if (bar) bar.style.width = value + "%";
    if (label) label.textContent = Math.round(value) + "%";
}

function setTransferLabel(message) {
    const el = $("transferLabel");
    if (el) el.textContent = message;
}

function calculateReceivedBytes(indexes, fileSize) {
    let total = 0;
    for (const index of indexes) {
        const start = index * CHUNK_SIZE;
        if (start < fileSize) {
            total += Math.max(0, Math.min(CHUNK_SIZE, fileSize - start));
        }
    }
    return total;
}

function formatDuration(seconds) {
    const safeSeconds = Math.max(0, Math.floor(seconds));
    const minutes = Math.floor(safeSeconds / 60);
    const remainingSeconds = safeSeconds % 60;
    return minutes + ":" + String(remainingSeconds).padStart(2, "0");
}

function setTransferStats(bytesTransferred, totalBytes, startedAt) {
    const speedEl = $("transferSpeed");
    const elapsedEl = $("transferElapsed");
    const etaEl = $("transferEta");
    if (!speedEl || !elapsedEl || !etaEl) return;

    const elapsedSeconds = Math.max(0, (Date.now() - (startedAt || Date.now())) / 1000);
    const averageSpeed = elapsedSeconds > 0 ? (bytesTransferred / 1048576) / elapsedSeconds : 0;
    const remainingBytes = Math.max(0, (totalBytes || 0) - (bytesTransferred || 0));

    speedEl.textContent = averageSpeed > 0 ? averageSpeed.toFixed(2) + " MB/s" : "—";
    elapsedEl.textContent = formatDuration(elapsedSeconds);
    etaEl.textContent = remainingBytes <= 0
        ? "—"
        : averageSpeed > 0
            ? formatDuration(remainingBytes / 1048576 / averageSpeed)
            : "Calculating…";
}

function updateButtons() {
    const sendButton = $("sendBtn");
    const cancelButton = $("cancelBtn");

    if (sendButton) {
        sendButton.disabled =
            !connection ||
            !connection.open ||
            selectedFiles.length === 0 ||
            transfer.sending;
    }

    if (cancelButton) {
        cancelButton.disabled = !transfer.sending;
    }
}

function showSelectedFiles() {
    const el = $("selectedFiles");

    if (!el) return;

    if (!selectedFiles.length) {
        el.textContent = "No files selected";
        return;
    }

    const total = selectedFiles.reduce(
        (sum, file) => sum + file.size,
        0
    );

    el.textContent =
        selectedFiles.length +
        " file(s) · " +
        (total / 1048576).toFixed(2) +
        " MB";
}


/* =========================================================
   CONNECTION DIAGNOSTICS (v2.3)
   ========================================================= */

function getUnderlyingPeerConnection() {
    if (!connection) return null;
    return connection.peerConnection ||
        connection._peerConnection ||
        connection._negotiator?._pc ||
        null;
}

async function refreshConnectionDiagnostics() {
    const routeEl = $("connectionRoute");
    const rttEl = $("connectionRtt");
    if (!routeEl || !rttEl) return;

    const pc = getUnderlyingPeerConnection();
    if (!pc || typeof pc.getStats !== "function") {
        routeEl.textContent = "Not exposed by browser";
        rttEl.textContent = "—";
        return;
    }

    try {
        const stats = await pc.getStats();
        let pair = null;

        for (const report of stats.values()) {
            if (report.type === "transport" && report.selectedCandidatePairId) {
                pair = stats.get(report.selectedCandidatePairId) || null;
                if (pair) break;
            }
        }

        if (!pair) {
            for (const report of stats.values()) {
                if (report.type === "candidate-pair" &&
                    report.state === "succeeded" &&
                    (report.selected || report.nominated)) {
                    if (!pair ||
                        (report.bytesSent || 0) + (report.bytesReceived || 0) >
                        (pair.bytesSent || 0) + (pair.bytesReceived || 0)) {
                        pair = report;
                    }
                }
            }
        }

        if (!pair) {
            routeEl.textContent = "Checking route…";
            rttEl.textContent = "—";
            return;
        }

        const local = stats.get(pair.localCandidateId);
        const remote = stats.get(pair.remoteCandidateId);
        const routeKnown = !!(local?.candidateType || remote?.candidateType);
        const relay = local?.candidateType === "relay" ||
            remote?.candidateType === "relay";

        routeEl.textContent = !routeKnown
            ? "Route unknown"
            : relay ? "TURN Relay" : "Direct P2P";
        rttEl.textContent = Number.isFinite(pair.currentRoundTripTime)
            ? Math.round(pair.currentRoundTripTime * 1000) + " ms"
            : "—";
    } catch (error) {
        console.debug("WebRTC diagnostics unavailable:", error);
        routeEl.textContent = "Diagnostics unavailable";
        rttEl.textContent = "—";
    }
}

function startConnectionDiagnostics() {
    stopConnectionDiagnostics();
    refreshConnectionDiagnostics();
    connectionDiagnosticsTimer = setInterval(refreshConnectionDiagnostics, 2000);
}

function stopConnectionDiagnostics() {
    if (connectionDiagnosticsTimer) {
        clearInterval(connectionDiagnosticsTimer);
        connectionDiagnosticsTimer = null;
    }
    const routeEl = $("connectionRoute");
    const rttEl = $("connectionRtt");
    if (routeEl) routeEl.textContent = "Not connected";
    if (rttEl) rttEl.textContent = "—";
}

function recordAckLatency(milliseconds) {
    if (!Number.isFinite(milliseconds) || milliseconds < 0) return;
    ackLatencyEwmaMs = ackLatencyEwmaMs === 0
        ? milliseconds
        : ackLatencyEwmaMs * 0.8 + milliseconds * 0.2;
}

/* =========================================================
   CONNECTION HELPERS
   ========================================================= */

function sendMessage(data) {
    if (!connection || !connection.open) {
        throw new Error("Connection is not open");
    }

    connection.send(data);
}

function rejectPending(error) {
    for (const item of pendingAcks.values()) {
        item.reject(error);
    }

    for (const item of pendingControls.values()) {
        item.reject(error);
    }

    pendingAcks.clear();
    pendingControls.clear();
}

function waitForAck(id) {
    return new Promise((resolve, reject) => {
        const timer = setTimeout(() => {
            pendingAcks.delete(id);
            reject(new Error("ACK_TIMEOUT"));
        }, ACK_TIMEOUT);

        pendingAcks.set(id, {
            resolve: () => {
                clearTimeout(timer);
                pendingAcks.delete(id);
                resolve();
            },

            reject: (error) => {
                clearTimeout(timer);
                pendingAcks.delete(id);
                reject(error);
            }
        });
    });
}

function waitForControl(type, id) {
    const key = type + ":" + id;

    return new Promise((resolve, reject) => {
        const timer = setTimeout(() => {
            pendingControls.delete(key);
            reject(new Error(type + " timeout"));
        }, ACK_TIMEOUT);

        pendingControls.set(key, {
            resolve: (message) => {
                clearTimeout(timer);
                pendingControls.delete(key);
                resolve(message);
            },

            reject: (error) => {
                clearTimeout(timer);
                pendingControls.delete(key);
                reject(error);
            }
        });
    });
}

/* =========================================================
   WEBRTC BUFFER MANAGEMENT
   ========================================================= */

async function waitForBuffer() {
    while (true) {
        if (!connection || !connection.open) {
            throw new Error("Connection lost");
        }

        const channel = connection.dataChannel;

        // PeerJS exposes the underlying RTCDataChannel.
        if (!channel) return;

        if (channel.readyState !== "open") {
            throw new Error("Data channel closed");
        }

        if (channel.bufferedAmount <= BUFFER_LIMIT) {
            return;
        }

        await sleep(BUFFER_CHECK_INTERVAL);
    }
}

/* =========================================================
   PEER MESSAGE HANDLER
   ========================================================= */

async function handleMessage(message) {
    if (!message || typeof message !== "object") return;

    if (message.type === "ack") {
        const item = pendingAcks.get(message.id);
        if (item) item.resolve();
        return;
    }

    if (
        message.type === "file-ready" ||
        message.type === "file-saved" ||
        message.type === "resume-state"
    ) {
        const key = message.type + ":" + message.id;
        const item = pendingControls.get(key);

        if (item) item.resolve(message);
        return;
    }

    if (message.type === "file-start") {
        cancelledTransferIds.delete(message.id);
        receiverBuffer.clear();
        receivedFileSavedId = null;

        transfer.currentFileId = message.id;
        transfer.startedAt = Date.now();
        transfer.fileName = message.name;
        transfer.fileSize = message.size;
        transfer.mimeType =
            message.mimeType || "application/octet-stream";

        transfer.totalChunks = message.totalChunks;
        transfer.receivedBytes = 0;

        if (
            !Number.isSafeInteger(transfer.fileSize) ||
            transfer.fileSize < 0 ||
            !Number.isInteger(transfer.totalChunks) ||
            transfer.totalChunks < 0
        ) {
            setMessage("Invalid file information");
            return;
        }

        setProgress(0);
        setTransferStats(0, transfer.fileSize, transfer.startedAt);
        setTransferLabel("Receiving " + transfer.fileName);
        setMessage("Preparing to receive file...");

        await saveReceiverRecord("active");
        receiverChunksSinceMetaSave = 0;
        await recordTransferHistory({
            id: message.id,
            role: "receiver",
            fileName: transfer.fileName,
            fileSize: transfer.fileSize,
            status: "active",
            createdAt: transfer.startedAt
        });
        if (cancelledTransferIds.has(message.id) || transfer.currentFileId !== message.id) {
            CrossDropStore.deleteTransfer(message.id).catch(console.warn);
            return;
        }

        sendMessage({
            type: "file-ready",
            id: message.id
        });

        return;
    }

    if (message.type === "resume-request") {
        let stored = null;
        try { stored = await CrossDropStore.getMeta(message.id); } catch (_) {}

        if (receivedFileSavedId === message.id ||
            (stored && stored.role === "receiver" && stored.status === "completed")) {
            sendMessage({
                type: "resume-state",
                id: message.id,
                status: "saved",
                ranges: []
            });
            return;
        }

        if (stored && stored.role === "receiver" && stored.status === "active") {
            transfer.currentFileId = stored.id;
            transfer.fileName = stored.fileName;
            transfer.fileSize = stored.fileSize;
            transfer.mimeType = stored.mimeType;
            transfer.totalChunks = stored.totalChunks;
            transfer.receivedBytes = stored.receivedBytes || 0;

            const indexes = await CrossDropStore.getChunkIndexes(message.id);
            receiverBuffer.clear();
            for (const index of indexes) receiverBuffer.set(index, true);
            transfer.receivedBytes = calculateReceivedBytes(indexes, transfer.fileSize);
            receiverChunksSinceMetaSave = indexes.length % RECEIVER_META_SAVE_BATCH;
        }

        const sameTransfer =
            transfer.currentFileId === message.id &&
            transfer.fileSize === message.size &&
            transfer.totalChunks === message.totalChunks;

        if (sameTransfer) {
            sendMessage({
                type: "resume-state",
                id: message.id,
                status: "resume",
                ranges: compressChunkRanges(receiverBuffer.keys())
            });
        } else {
            sendMessage({
                type: "resume-state",
                id: message.id,
                status: "restart",
                ranges: []
            });
        }

        return;
    }

    if (message.type === "chunk") {
        await receiveChunk(message);
        return;
    }

    if (message.type === "file-end") {
        await finishReceiving(message);
        return;
    }

    if (message.type === "cancel") {
        const cancelledId = message.id || transfer.currentFileId;
        if (!cancelledId) return;
        cancelledTransferIds.add(cancelledId);
        if (transfer.currentFileId === cancelledId) {
            recordTransferHistory({
                id: cancelledId,
                role: "receiver",
                fileName: transfer.fileName,
                fileSize: transfer.fileSize,
                status: "cancelled",
                createdAt: transfer.startedAt
            });
            receiverBuffer.clear();
            transfer.currentFileId = null;
            transfer.receivedBytes = 0;
            transfer.fileName = "";
            transfer.fileSize = 0;
            transfer.totalChunks = 0;
            receivedFileSavedId = null;
            setProgress(0);
            setTransferLabel("Transfer cancelled");
            setMessage("Sender cancelled transfer");
        }
        CrossDropStore.deleteTransfer(cancelledId).catch(console.warn);
        return;
    }

    if (message.type === "error") {
        setMessage("Transfer error: " + message.message);
    }
}

/* =========================================================
   RECEIVE CHUNK
   ========================================================= */

async function receiveChunk(message) {
    const { id, index, data } = message;
    const fileId = message.fileId || transfer.currentFileId;
    if (!fileId || cancelledTransferIds.has(fileId)) return;

    if (
        message.fileId !== undefined &&
        message.fileId !== transfer.currentFileId
    ) {
        return;
    }

    if (
        !Number.isInteger(index) ||
        index < 0 ||
        index >= transfer.totalChunks
    ) {
        console.error("Invalid chunk index", index);
        return;
    }

    try {
        let buffer;

        if (data instanceof ArrayBuffer) {
            buffer = data;

        } else if (data instanceof Blob) {
            buffer = await data.arrayBuffer();

        } else if (ArrayBuffer.isView(data)) {
            buffer = data.buffer.slice(
                data.byteOffset,
                data.byteOffset + data.byteLength
            );

        } else {
            console.error("Invalid binary data", data);
            setMessage("Unsupported received data format");
            return;
        }

        // Persist the chunk before ACK so the sender can safely skip it after a reload.
        if (cancelledTransferIds.has(fileId) || transfer.currentFileId !== fileId) return;

        if (!receiverBuffer.has(index)) {
            if (persistentReceiverAvailable) {
                try {
                    await CrossDropStore.putChunk(fileId, index, buffer);
                } catch (storageError) {
                    persistentReceiverAvailable = false;
                    console.warn("Chunk persistence unavailable; continuing in memory:", storageError);
                    setMessage("Local storage is full or unavailable. Continuing without refresh recovery.");
                }
            }
            if (cancelledTransferIds.has(fileId) || transfer.currentFileId !== fileId) {
                CrossDropStore.deleteTransfer(fileId).catch(console.warn);
                return;
            }
            receiverBuffer.set(index, buffer);
            transfer.receivedBytes += buffer.byteLength;
            receiverChunksSinceMetaSave++;
        }

        if (cancelledTransferIds.has(fileId) || transfer.currentFileId !== fileId) return;
        // The chunk itself is already durable before ACK. Save aggregate metadata
        // less frequently; resume state is rebuilt from the durable chunk index.
        if (persistentReceiverAvailable &&
            receiverChunksSinceMetaSave >= RECEIVER_META_SAVE_BATCH) {
            await saveReceiverRecord("active");
            receiverChunksSinceMetaSave = 0;
        }
        if (cancelledTransferIds.has(fileId) || transfer.currentFileId !== fileId) {
            CrossDropStore.deleteTransfer(fileId).catch(console.warn);
            return;
        }

        // ACK only after the chunk is stored in memory and, when available, IndexedDB.
        sendMessage({
            type: "ack",
            id: id
        });

        const percent = transfer.fileSize
            ? (transfer.receivedBytes / transfer.fileSize) * 100
            : 100;

        setProgress(percent);
        setTransferStats(transfer.receivedBytes, transfer.fileSize, transfer.startedAt);

        setMessage(
            "Receiving " +
            Math.round(percent) +
            "%"
        );

    } catch (error) {
        console.error("Receive error:", error);
        setMessage("Receive error: " + error.message);
    }
}

/* =========================================================
   FINISH RECEIVING
   ========================================================= */

async function finishReceiving(message) {
    if (cancelledTransferIds.has(message.id)) return;
    if (message.id !== transfer.currentFileId) {
        setMessage("File transfer ID mismatch");
        return;
    }

    if (receiverBuffer.size !== transfer.totalChunks) {
        setMessage("Transfer incomplete: missing chunks");
        return;
    }

    const parts = [];

    for (let i = 0; i < transfer.totalChunks; i++) {
        if (cancelledTransferIds.has(message.id) || transfer.currentFileId !== message.id) return;
        let chunk = receiverBuffer.get(i);

        if (chunk === true) {
            chunk = await CrossDropStore.getChunk(message.id, i);
        }

        if (!chunk) {
            setMessage("Missing chunk " + i);
            return;
        }

        parts.push(chunk);
    }

    const blob = new Blob(parts, {
        type: transfer.mimeType
    });

    if (cancelledTransferIds.has(message.id) || transfer.currentFileId !== message.id) return;

    if (blob.size !== transfer.fileSize) {
        setMessage("File size verification failed");
        return;
    }

    const url = URL.createObjectURL(blob);

    const link = document.createElement("a");
    link.href = url;
    link.download = transfer.fileName;

    document.body.appendChild(link);
    link.click();
    link.remove();

    setTimeout(() => {
        URL.revokeObjectURL(url);
    }, 60000);

    setProgress(100);
    setTransferLabel("Transfer completed");
    setMessage("File received successfully!");

    receivedFileSavedId = message.id;
    await saveReceiverRecord("completed");
    await recordTransferHistory({
        id: message.id,
        role: "receiver",
        fileName: transfer.fileName,
        fileSize: transfer.fileSize,
        status: "completed",
        createdAt: transfer.startedAt
    });
    receiverBuffer.clear();
    try { await CrossDropStore.deleteChunks(message.id); } catch (error) { console.warn(error); }

    sendMessage({
        type: "file-saved",
        id: message.id
    });
}

/* =========================================================
   CONNECTION SETUP
   ========================================================= */

function scheduleReconnect() {
    if (
        !reconnectEnabled ||
        !remotePeerId ||
        !peer ||
        peer.destroyed ||
        reconnectTimer
    ) {
        return;
    }

    const delay = Math.min(
        RECONNECT_MAX_DELAY,
        RECONNECT_BASE_DELAY * Math.pow(2, Math.min(reconnectAttempts, 3))
    );

    reconnectAttempts++;

    setStatus("Reconnecting...");
    setMessage("Connection lost. Retrying automatically...");

    reconnectTimer = setTimeout(() => {
        reconnectTimer = null;

        if (
            !reconnectEnabled ||
            !remotePeerId ||
            !peer ||
            peer.destroyed
        ) {
            return;
        }

        if (connection && connection.open) return;

        if (!peer.open) {
            scheduleReconnect();
            return;
        }

        try {
            const nextConnection = peer.connect(remotePeerId, {
                reliable: true,
                serialization: "binary"
            });

            setupConnection(nextConnection, true);
        } catch (error) {
            console.warn("Reconnect attempt failed:", error);
            scheduleReconnect();
        }
    }, delay);
}

function setupConnection(conn, initiatedByUs = false) {
    connection = conn;

    if (initiatedByUs && conn.peer) {
        remotePeerId = conn.peer;
        reconnectEnabled = true;
        try { localStorage.setItem(REMOTE_PEER_STORAGE_KEY, remotePeerId); } catch (_) {}
    }

    conn.on("open", () => {
        if (reconnectTimer) {
            clearTimeout(reconnectTimer);
            reconnectTimer = null;
        }

        reconnectAttempts = 0;
        setStatus("Connected");
        startConnectionDiagnostics();
        setMessage("Device connected successfully");
        updateButtons();

        if (restoreResumeRequested && outgoingTransfer) {
            restoreResumeRequested = false;
            setTimeout(() => sendFiles(), 0);
        }
    });

    conn.on("data", (data) => {
        handleMessage(data).catch(error => {
            console.error("Message handler error:", error);
        });
    });

    conn.on("close", () => {
        if (connection !== conn) return;

        stopConnectionDiagnostics();
        setStatus("Disconnected");
        setMessage("Connection closed");

        rejectPending(new Error("Connection closed"));

        connection = null;
        updateButtons();
        scheduleReconnect();
    });

    conn.on("error", error => {
        console.error("Connection error:", error);

        if (connection !== conn) return;

        stopConnectionDiagnostics();
        setMessage("Connection error");
        rejectPending(new Error("Connection error"));
        connection = null;
        updateButtons();
        scheduleReconnect();
    });

    if (conn.open) {
        if (reconnectTimer) {
            clearTimeout(reconnectTimer);
            reconnectTimer = null;
        }

        reconnectAttempts = 0;
        setStatus("Connected");
        startConnectionDiagnostics();
        updateButtons();

        if (restoreResumeRequested && outgoingTransfer) {
            restoreResumeRequested = false;
            setTimeout(() => sendFiles(), 0);
        }
    }
}

/* =========================================================
   INITIALIZE PEER
   ========================================================= */




function initializePeer() {
    setStatus("Starting...");
    setMessage("Connecting to pairing service...");

    if (typeof Peer === "undefined") {
        setStatus("PeerJS unavailable");
        setMessage("PeerJS failed to load");
        return;
    }

    try {
        let savedPeerId = null;
        try { savedPeerId = localStorage.getItem(PEER_ID_STORAGE_KEY); } catch (_) {}
        peer = savedPeerId ? new Peer(savedPeerId) : new Peer();

        peer.on("open", id => {
            try { localStorage.setItem(PEER_ID_STORAGE_KEY, id); } catch (_) {}

            const code = $("myCode");

            if (code) code.textContent = id;

            setStatus("Ready");
            setMessage(restoredReceiverActive
                ? "Interrupted incoming transfer restored. Waiting for the sender to reconnect."
                : "Your device is ready");

            const qr = $("qrCode");

            if (qr && typeof QRCode !== "undefined") {
                qr.innerHTML = "";

                new QRCode(qr, {
                    text: id,
                    width: 180,
                    height: 180
                });
            }

            updateButtons();
            if (restoreResumeRequested) connectForRestoredTransfer();
        });

        peer.on("connection", conn => {
            if (conn.peer) {
                try { localStorage.setItem(REMOTE_PEER_STORAGE_KEY, conn.peer); } catch (_) {}
            }
            setupConnection(conn, false);
            setMessage("Device connected");
        });

        peer.on("disconnected", () => {
            setStatus("Signaling disconnected");

            if (peer && !peer.destroyed) {
                peer.reconnect();
            }

            if (reconnectEnabled) {
                scheduleReconnect();
            }
        });

        peer.on("error", error => {
            console.error("Peer error:", error);

            if (
                error.type === "unavailable-id" &&
                !peerIdFallbackAttempted &&
                localStorage.getItem(PEER_ID_STORAGE_KEY)
            ) {
                peerIdFallbackAttempted = true;
                try { localStorage.removeItem(PEER_ID_STORAGE_KEY); } catch (_) {}
                setMessage("Refreshing the saved device identity...");
                try { peer.destroy(); } catch (_) {}
                peer = null;
                setTimeout(initializePeer, 300);
                return;
            }

            setStatus("Connection error");
            setMessage("PeerJS error: " + error.type);
        });

    } catch (error) {
        console.error(error);

        setStatus("Startup failed");
        setMessage(error.message);
    }
}


/* =========================================================
   CONNECT TO DEVICE
   ========================================================= */

function connectToDevice() {
    const input = $("peerCode");
    const remoteId = input ? input.value.trim() : "";

    if (!remoteId) {
        setMessage("Enter receiver device code");
        return;
    }

    if (!peer || !peer.open) {
        setMessage("Your device is not ready");
        return;
    }

    if (remoteId === peer.id) {
        setMessage("Cannot connect to your own device");
        return;
    }

    if (reconnectTimer) {
        clearTimeout(reconnectTimer);
        reconnectTimer = null;
    }

    remotePeerId = remoteId;
    reconnectEnabled = true;
    try { localStorage.setItem(REMOTE_PEER_STORAGE_KEY, remoteId); } catch (_) {}
    reconnectAttempts = 0;

    setMessage("Connecting...");
    setStatus("Connecting...");

    const conn = peer.connect(remoteId, {
        reliable: true,
        serialization: "binary"
    });

    setupConnection(conn, true);
}

/* =========================================================
   SEND ONE CHUNK WITH RETRIES
   ========================================================= */


async function sendChunkWithRetry(index, buffer, fileId) {
    const id = fileId + "-" + index;

    for (let attempt = 1; attempt <= MAX_RETRIES; attempt++) {
        if (transfer.cancelled) {
            throw new Error("Transfer cancelled");
        }

        if (!connection || !connection.open) {
            throw new Error("Connection lost");
        }

        try {
            await waitForBuffer();

            const ackStartedAt = Date.now();
            const ackPromise = waitForAck(id);

            sendMessage({
                type: "chunk",
                id: id,
                fileId: fileId,
                index: index,
                data: buffer
            });

            await ackPromise;
            recordAckLatency(Date.now() - ackStartedAt);

            if (
                outgoingTransfer &&
                outgoingTransfer.id === fileId
            ) {
                outgoingTransfer.acknowledged.add(index);
            }

            return attempt;

        } catch (error) {
            if (error.message !== "ACK_TIMEOUT") {
                const pending = pendingAcks.get(id);
                if (pending) pending.reject(error);
                throw error;
            }

            console.warn("Retry chunk", index, "attempt", attempt);

            if (attempt === MAX_RETRIES) {
                throw new Error("ACK timeout at chunk " + index);
            }
        }
    }
}

/* =========================================================
   RESUME HELPERS
   ========================================================= */

function compressChunkRanges(indexes) {
    const sorted = Array.from(indexes).sort((a, b) => a - b);
    const ranges = [];

    for (const index of sorted) {
        const last = ranges[ranges.length - 1];

        if (!last || index > last[1] + 1) {
            ranges.push([index, index]);
        } else {
            last[1] = index;
        }
    }

    return ranges;
}

async function waitForConnection(timeoutMs = 10 * 60 * 1000) {
    const deadline = Date.now() + timeoutMs;

    while (Date.now() < deadline) {
        if (transfer.cancelled) {
            throw new Error("Transfer cancelled");
        }

        if (connection && connection.open) {
            return;
        }

        await new Promise(resolve => setTimeout(resolve, 500));
    }

    throw new Error("Reconnect timed out. Keep both devices open and try again.");
}

async function announceFileStart(file, fileId, totalChunks) {
    await waitForConnection();

    const readyPromise = waitForControl("file-ready", fileId);

    sendMessage({
        type: "file-start",
        id: fileId,
        name: file.name,
        size: file.size,
        mimeType: file.type || "application/octet-stream",
        totalChunks: totalChunks
    });

    await readyPromise;
}

async function requestResumeState(fileId, file, totalChunks) {
    await waitForConnection();

    const statePromise = waitForControl("resume-state", fileId);

    sendMessage({
        type: "resume-request",
        id: fileId,
        size: file.size,
        totalChunks: totalChunks
    });

    return await statePromise;
}

function restoreAcknowledgedChunks(ranges, totalChunks) {
    const acknowledged = new Set();

    for (const range of (Array.isArray(ranges) ? ranges : [])) {
        if (!Array.isArray(range) || range.length !== 2) continue;

        const start = Math.max(0, Math.floor(range[0]));
        const end = Math.min(totalChunks - 1, Math.floor(range[1]));

        for (let i = start; i <= end; i++) {
            acknowledged.add(i);
        }
    }

    return acknowledged;
}

async function recoverOutgoingTransfer(file) {
    const state = await requestResumeState(
        outgoingTransfer.id,
        file,
        outgoingTransfer.totalChunks
    );

    if (state.status === "saved") {
        return "saved";
    }

    if (state.status === "resume") {
        outgoingTransfer.acknowledged = restoreAcknowledgedChunks(
            state.ranges,
            outgoingTransfer.totalChunks
        );
        outgoingTransfer.started = true;
        await saveSenderRecord();

        return "resume";
    }

    outgoingTransfer.acknowledged.clear();

    await announceFileStart(
        file,
        outgoingTransfer.id,
        outgoingTransfer.totalChunks
    );
    outgoingTransfer.started = true;

    return "restart";
}

/* =========================================================
   SEND FILE USING WINDOWED TRANSFER
   ========================================================= */


async function sendOneFile(file) {
    const totalChunks = Math.ceil(file.size / CHUNK_SIZE);

    if (!outgoingTransfer || outgoingTransfer.file !== file) {
        const fileId = Date.now() + "-" +
            Math.random().toString(36).slice(2);

        outgoingTransfer = {
            id: fileId,
            file: file,
            totalChunks: totalChunks,
            acknowledged: new Set(),
            started: false,
            fileStored: false,
            startTime: Date.now()
        };
        await saveSenderRecord();
        await recordTransferHistory({
            id: outgoingTransfer.id,
            role: "sender",
            fileName: file.name,
            fileSize: file.size,
            status: "active",
            createdAt: outgoingTransfer.startTime
        });
    }

    const fileId = outgoingTransfer.id;
    transfer.currentFileId = fileId;
    currentWindowSize = START_WINDOW_SIZE;
    ackLatencyEwmaMs = 0;

    setProgress(0);
    setTransferStats(0, file.size, outgoingTransfer.startTime);
    setTransferLabel("Preparing " + file.name);
    setMessage("Waiting for receiver...");

    // Start a new transfer, or recover the existing one after a previous interruption.
    if (outgoingTransfer.started) {
        const recovery = await recoverOutgoingTransfer(file);

        if (recovery === "saved") {
            setMessage(file.name + " was already received successfully.");
            await recordTransferHistory({
                id: outgoingTransfer.id, role: "sender", fileName: file.name,
                fileSize: file.size, status: "completed", createdAt: outgoingTransfer.startTime
            });
            await CrossDropStore.deleteTransfer(outgoingTransfer.id).catch(console.warn);
            outgoingTransfer = null;
            return;
        }
    } else {
        try {
            await announceFileStart(file, fileId, totalChunks);
            outgoingTransfer.started = true;
        } catch (error) {
            if (transfer.cancelled) throw error;
            if (connection && connection.open) throw error;

            setMessage("Connection lost. Waiting to resume...");
            const recovery = await recoverOutgoingTransfer(file);

            if (recovery === "saved") {
                setMessage(file.name + " was already received successfully.");
                await recordTransferHistory({
                    id: outgoingTransfer.id, role: "sender", fileName: file.name,
                    fileSize: file.size, status: "completed", createdAt: outgoingTransfer.startTime
                });
                await CrossDropStore.deleteTransfer(outgoingTransfer.id).catch(console.warn);
                outgoingTransfer = null;
                return;
            }
        }
    }

    while (outgoingTransfer.acknowledged.size < totalChunks) {
        if (transfer.cancelled) {
            throw new Error("Transfer cancelled");
        }

        if (!connection || !connection.open) {
            setMessage("Connection lost. Waiting to resume...");
            const recovery = await recoverOutgoingTransfer(file);

            if (recovery === "saved") {
                await recordTransferHistory({
                    id: fileId, role: "sender", fileName: file.name,
                    fileSize: file.size, status: "completed", createdAt: outgoingTransfer.startTime
                });
                await CrossDropStore.deleteTransfer(fileId).catch(console.warn);
                outgoingTransfer = null;
                return;
            }

            continue;
        }

        let firstMissing = 0;
        while (
            firstMissing < totalChunks &&
            outgoingTransfer.acknowledged.has(firstMissing)
        ) {
            firstMissing++;
        }

        if (firstMissing >= totalChunks) break;

        const windowIndices = [];
        for (
            let i = firstMissing;
            i < totalChunks && windowIndices.length < currentWindowSize;
            i++
        ) {
            if (!outgoingTransfer.acknowledged.has(i)) {
                windowIndices.push(i);
            }
        }

        const windowStart = Date.now();
        const tasks = [];

        for (const index of windowIndices) {
            const start = index * CHUNK_SIZE;
            const finish = Math.min(start + CHUNK_SIZE, file.size);
            const buffer = await file.slice(start, finish).arrayBuffer();

            tasks.push(sendChunkWithRetry(index, buffer, fileId));
        }

        const results = await Promise.allSettled(tasks);
        const failed = results.find(result => result.status === "rejected");

        if (failed) {
            if (
                !connection ||
                !connection.open ||
                /connection|closed|channel/i.test(
                    failed.reason?.message || ""
                )
            ) {
                setMessage("Connection interrupted. Resuming received chunks...");
                const recovery = await recoverOutgoingTransfer(file);

                if (recovery === "saved") {
                    await recordTransferHistory({
                        id: outgoingTransfer.id, role: "sender", fileName: file.name,
                        fileSize: file.size, status: "completed", createdAt: outgoingTransfer.startTime
                    });
                    await CrossDropStore.deleteTransfer(outgoingTransfer.id).catch(console.warn);
                    outgoingTransfer = null;
                    return;
                }

                continue;
            }

            throw failed.reason;
        }

        // Persist sender resume metadata once per completed window, not once per chunk.
        await saveSenderRecord();

        const elapsed = Date.now() - windowStart;
        const hadRetry = results.some(
            result => result.status === "fulfilled" && result.value > 1
        );
        const channel = connection && connection.dataChannel;
        const queueIsHigh = !!channel &&
            channel.bufferedAmount > BUFFER_LIMIT * 0.75;
        const ackIsSlow = ackLatencyEwmaMs > 1800;

        // Additive increase / multiplicative decrease: grow carefully when ACKs
        // are healthy, back off quickly when retries, queueing, or RTT rise.
        if (hadRetry || queueIsHigh || ackIsSlow || elapsed > 20000) {
            currentWindowSize = Math.max(
                MIN_WINDOW_SIZE,
                Math.floor(currentWindowSize * 0.7)
            );
        } else if (ackLatencyEwmaMs > 0 && ackLatencyEwmaMs < 900 && !queueIsHigh) {
            currentWindowSize = Math.min(MAX_WINDOW_SIZE, currentWindowSize + 4);
        } else if (elapsed < 10000 && !queueIsHigh) {
            currentWindowSize = Math.min(MAX_WINDOW_SIZE, currentWindowSize + 2);
        }

        let acknowledgedBytes = 0;
        for (const index of outgoingTransfer.acknowledged) {
            const start = index * CHUNK_SIZE;
            acknowledgedBytes += Math.max(
                0,
                Math.min(CHUNK_SIZE, file.size - start)
            );
        }

        const percent = file.size
            ? (acknowledgedBytes / file.size) * 100
            : 100;

        setProgress(percent);
        setTransferStats(acknowledgedBytes, file.size, outgoingTransfer.startTime);
        setMessage(
            "Sending " + file.name +
            " · " + Math.round(percent) + "%"
        );
    }

    // If the final confirmation is lost, reconnect and ask whether the receiver
    // already saved the file before sending file-end again.
    while (true) {
        if (transfer.cancelled) {
            throw new Error("Transfer cancelled");
        }

        try {
            await waitForConnection();

            const savedPromise = waitForControl("file-saved", fileId);

            sendMessage({
                type: "file-end",
                id: fileId
            });

            await savedPromise;
            break;

        } catch (error) {
            if (transfer.cancelled) throw error;
            if (connection && connection.open) throw error;

            setMessage("Reconnected. Checking final save status...");
            const recovery = await recoverOutgoingTransfer(file);

            if (recovery === "saved") {
                await CrossDropStore.deleteTransfer(fileId).catch(console.warn);
                break;
            }
        }
    }

    const seconds = (
        (Date.now() - outgoingTransfer.startTime) / 1000
    ).toFixed(1);

    const speed = (
        file.size / 1048576 / Math.max(0.1, Number(seconds))
    ).toFixed(2);

    setProgress(100);
    setTransferStats(file.size, file.size, outgoingTransfer.startTime);
    setTransferLabel("Transfer completed");

    setMessage(
        file.name + " completed · " +
        seconds + " seconds · " +
        speed + " MB/s"
    );

    await recordTransferHistory({
        id: fileId,
        role: "sender",
        fileName: file.name,
        fileSize: file.size,
        status: "completed",
        createdAt: outgoingTransfer.startTime
    });
    await CrossDropStore.deleteTransfer(fileId).catch(console.warn);
    outgoingTransfer = null;
}

/* =========================================================
   SEND SELECTED FILES
   ========================================================= */

async function sendFiles() {
    if (!connection || !connection.open) {
        setMessage("Connect to another device first");
        return;
    }

    if (!selectedFiles.length) {
        setMessage("Select a file first");
        return;
    }

    if (transfer.sending) return;

    transfer.sending = true;
    transfer.cancelled = false;

    updateButtons();

    try {
        for (const file of selectedFiles) {
            if (transfer.cancelled) {
                throw new Error("Transfer cancelled");
            }

            await sendOneFile(file);
        }

        setProgress(100);
        setTransferLabel("All files completed");
        setMessage("All files transferred successfully!");

    } catch (error) {
        console.error(error);

        setMessage(
            error.message || "Transfer failed"
        );

        if (!transfer.cancelled && connection && connection.open) {
            try {
                sendMessage({
                    type: "error",
                    message: error.message
                });
            } catch (_) {}
        }

    } finally {
        transfer.sending = false;
        updateButtons();
    }
}

/* =========================================================
   CANCEL TRANSFER
   ========================================================= */

function cancelTransfer() {
    transfer.cancelled = true;
    const cancelledId = (outgoingTransfer && outgoingTransfer.id) || transfer.currentFileId;

    if (connection && connection.open) {
        try {
            sendMessage({
                type: "cancel",
                id: cancelledId
            });
        } catch (_) {}
    }

    if (cancelledId) {
        if (outgoingTransfer) {
            recordTransferHistory({
                id: cancelledId,
                role: "sender",
                fileName: outgoingTransfer.file.name,
                fileSize: outgoingTransfer.file.size,
                status: "cancelled",
                createdAt: outgoingTransfer.startTime
            });
        }
        CrossDropStore.deleteTransfer(cancelledId).catch(console.warn);
    }
    outgoingTransfer = null;

    rejectPending(new Error("Transfer cancelled"));

    setMessage("Transfer cancelled");
    setProgress(0);
    setTransferStats(0, 0, Date.now());
    updateButtons();
}

/* =========================================================
   COPY DEVICE CODE
   ========================================================= */

async function copyDeviceCode() {
    const code = $("myCode");

    if (!code || !code.textContent ||
        code.textContent === "------") {
        setMessage("Device code not ready");
        return;
    }

    try {
        await navigator.clipboard.writeText(
            code.textContent
        );

        setMessage("Device code copied!");

    } catch (error) {
        setMessage("Could not copy device code");
    }
}

/* =========================================================
   APP START
   ========================================================= */

document.addEventListener("DOMContentLoaded", async () => {
    const connectBtn = $("connectBtn");
    const sendBtn = $("sendBtn");
    const cancelBtn = $("cancelBtn");
    const fileInput = $("fileInput");
    const copyBtn = $("copyCode");

    if (connectBtn) {
        connectBtn.addEventListener(
            "click",
            connectToDevice
        );
    }

    if (sendBtn) {
        sendBtn.addEventListener(
            "click",
            sendFiles
        );
    }

    if (cancelBtn) {
        cancelBtn.addEventListener(
            "click",
            cancelTransfer
        );
    }

    if (copyBtn) {
        copyBtn.addEventListener(
            "click",
            copyDeviceCode
        );
    }

    if (fileInput) {
        fileInput.addEventListener("change", () => {
            selectedFiles = Array.from(
                fileInput.files || []
            );

            showSelectedFiles();
            updateButtons();
        });
    }

    await restorePersistentState();
    await renderTransferHistory();
    const clearHistoryBtn = $("clearHistoryBtn");
    if (clearHistoryBtn) {
        clearHistoryBtn.addEventListener("click", async () => {
            if (!window.confirm("Clear all transfer history on this device?")) return;
            await CrossDropStore.clearHistory();
            await renderTransferHistory();
        });
    }
    initializePeer();
    updateButtons();
});

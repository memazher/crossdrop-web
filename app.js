
/* =====================================================
   CROSSDROP v1.3
   Peer-to-peer file transfer using PeerJS
   ===================================================== */

const CHUNK_SIZE = 48 * 1024;
const ACK_TIMEOUT = 15000;
const MAX_RETRIES = 5;

let peer = null;
let connection = null;
let incomingConnection = null;

let transferState = {
    sending: false,
    paused: false,
    cancelled: false,
    receivedChunks: [],
    receivedBytes: 0,
    totalChunks: 0,
    fileName: "",
    fileSize: 0,
    mimeType: "application/octet-stream"
};

let pendingAcks = new Map();
let receiverBuffer = new Map();

const $ = (id) => document.getElementById(id);

function updateStatus(message) {
    const el = $("status");
    if (el) el.textContent = message;
}

function updateProgress(percent) {
    const bar = $("progressBar");
    const text = $("progressText");

    if (bar) bar.style.width = `${percent}%`;
    if (text) text.textContent = `${Math.round(percent)}%`;
}

function setDeviceCode(code) {
    const el = $("deviceCode");
    if (el) el.textContent = code;
}

function sendMessage(data) {
    if (!connection || !connection.open) {
        throw new Error("Connection is not open");
    }

    connection.send(data);
}

function waitForAck(id) {
    return new Promise((resolve, reject) => {
        const timeout = setTimeout(() => {
            pendingAcks.delete(id);
            reject(new Error("ACK_TIMEOUT"));
        }, ACK_TIMEOUT);

        pendingAcks.set(id, {
            resolve: () => {
                clearTimeout(timeout);
                pendingAcks.delete(id);
                resolve();
            },
            reject: (error) => {
                clearTimeout(timeout);
                pendingAcks.delete(id);
                reject(error);
            }
        });
    });
}

function handleMessage(message) {
    if (!message || typeof message !== "object") return;

    if (message.type === "ack") {
        const pending = pendingAcks.get(message.id);

        if (pending) {
            pending.resolve();
        }
        return;
    }

    if (message.type === "file-start") {
        transferState.receivedChunks = [];
        receiverBuffer.clear();

        transferState.fileName = message.name;
        transferState.fileSize = message.size;
        transferState.mimeType = message.mimeType;
        transferState.totalChunks = message.totalChunks;
        transferState.receivedBytes = 0;

        updateProgress(0);
        updateStatus("Receiving: " + message.name);

        sendMessage({
            type: "file-ready"
        });

        return;
    }

    if (message.type === "chunk") {
        const { id, index, data } = message;

        if (!Number.isInteger(index) || index < 0 ||
            index >= transferState.totalChunks) {
            return;
        }

        if (!receiverBuffer.has(index)) {
            receiverBuffer.set(index, data);
            transferState.receivedBytes += data.byteLength;
        }

        sendMessage({
            type: "ack",
            id
        });

        const percent =
            transferState.fileSize > 0
                ? (transferState.receivedBytes /
                    transferState.fileSize) * 100
                : 0;

        updateProgress(percent);
        return;
    }

    if (message.type === "file-end") {
        finishReceiving();
        return;
    }

    if (message.type === "cancel") {
        updateStatus("Sender cancelled transfer");
        return;
    }

    if (message.type === "error") {
        updateStatus("Transfer error: " + message.message);
    }
}

function setupConnection(conn) {
    connection = conn;

    conn.on("open", () => {
        updateStatus("Connected successfully");
    });

    conn.on("data", handleMessage);

    conn.on("close", () => {
        updateStatus("Connection closed");

        for (const pending of pendingAcks.values()) {
            pending.reject(new Error("Connection closed"));
        }

        pendingAcks.clear();
    });

    conn.on("error", (error) => {
        console.error("Connection error:", error);
        updateStatus("Connection error");
    });
}

/* =====================================================
   INITIALIZE PEER
   ===================================================== */

function initializePeer() {
    if (typeof Peer === "undefined") {
        updateStatus("PeerJS library not loaded");
        return;
    }

    peer = new Peer();

    peer.on("open", (id) => {
        setDeviceCode(id);
        updateStatus("Ready to connect");

        if (typeof QRCode !== "undefined" && $("qrcode")) {
            $("qrcode").innerHTML = "";

            new QRCode($("qrcode"), {
                text: id,
                width: 180,
                height: 180
            });
        }
    });

    peer.on("connection", (conn) => {
        incomingConnection = conn;
        setupConnection(conn);
        updateStatus("Incoming device connection");
    });

    peer.on("disconnected", () => {
        updateStatus("Disconnected from signaling server");
    });

    peer.on("error", (error) => {
        console.error(error);
        updateStatus("Peer error: " + error.type);
    });
}

/* =====================================================
   CONNECT TO ANOTHER DEVICE
   ===================================================== */

function connectToDevice() {
    const input = $("remoteCode");
    const remoteId = input ? input.value.trim() : "";

    if (!remoteId) {
        alert("Enter receiver device code");
        return;
    }

    if (!peer || !peer.open) {
        updateStatus("Device is not ready yet");
        return;
    }

    updateStatus("Connecting...");

    const conn = peer.connect(remoteId, {
        reliable: true,
        serialization: "binary"
    });

    setupConnection(conn);
}

/* =====================================================
   ACK WITH RETRIES
   ===================================================== */

async function sendChunkWithRetry(index, buffer) {
    const id =
        `${Date.now()}-${index}-${Math.random()
            .toString(36).slice(2)}`;

    for (let attempt = 1; attempt <= MAX_RETRIES; attempt++) {
        if (transferState.cancelled) {
            throw new Error("Transfer cancelled");
        }

        while (transferState.paused) {
            await new Promise(resolve =>
                setTimeout(resolve, 300)
            );
        }

        try {
            const ackPromise = waitForAck(id);

            sendMessage({
                type: "chunk",
                id,
                index,
                data: buffer
            });

            await ackPromise;
            return;

        } catch (error) {
            if (error.message !== "ACK_TIMEOUT") {
                throw error;
            }

            console.warn(
                `Chunk ${index}: retry ${attempt}/${MAX_RETRIES}`
            );

            if (attempt === MAX_RETRIES) {
                throw new Error(
                    `Receiver did not acknowledge chunk ${index}`
                );
            }
        }
    }
}

/* =====================================================
   SEND FILE
   ===================================================== */

async function sendFile(file) {
    if (!connection || !connection.open) {
        alert("Connect to another device first");
        return;
    }

    if (!file) {
        alert("Select a file first");
        return;
    }

    transferState.sending = true;
    transferState.paused = false;
    transferState.cancelled = false;

    const totalChunks = Math.ceil(file.size / CHUNK_SIZE);

    updateProgress(0);
    updateStatus("Preparing file...");

    try {
        sendMessage({
            type: "file-start",
            name: file.name,
            size: file.size,
            mimeType: file.type || "application/octet-stream",
            totalChunks
        });

        const startTime = Date.now();

        for (let i = 0; i < totalChunks; i++) {
            if (transferState.cancelled) {
                throw new Error("Transfer cancelled");
            }

            while (transferState.paused) {
                await new Promise(resolve =>
                    setTimeout(resolve, 300)
                );
            }

            const start = i * CHUNK_SIZE;
            const end = Math.min(
                start + CHUNK_SIZE,
                file.size
            );

            const buffer = await file
                .slice(start, end)
                .arrayBuffer();

            await sendChunkWithRetry(i, buffer);

            const percent = ((i + 1) / totalChunks) * 100;

            updateProgress(percent);

            updateStatus(
                `Sending ${file.name}: ${Math.round(percent)}%`
            );
        }

        sendMessage({
            type: "file-end"
        });

        const elapsed =
            ((Date.now() - startTime) / 1000).toFixed(1);

        updateProgress(100);
        updateStatus(`Transfer sent in ${elapsed} seconds`);

    } catch (error) {
        console.error(error);
        updateStatus(error.message || "Transfer failed");

        if (connection && connection.open) {
            try {
                sendMessage({
                    type: "error",
                    message: error.message
                });
            } catch (_) {}
        }

    } finally {
        transferState.sending = false;
    }
}

/* =====================================================
   RECEIVE AND SAVE FILE
   ===================================================== */

function finishReceiving() {
    if (
        receiverBuffer.size !== transferState.totalChunks
    ) {
        updateStatus("Some chunks are missing. Transfer incomplete.");
        return;
    }

    const parts = [];

    for (let i = 0; i < transferState.totalChunks; i++) {
        if (!receiverBuffer.has(i)) {
            updateStatus(`Missing chunk ${i}`);
            return;
        }

        parts.push(receiverBuffer.get(i));
    }

    const blob = new Blob(parts, {
        type: transferState.mimeType
    });

    if (blob.size !== transferState.fileSize) {
        updateStatus("File size verification failed");
        return;
    }

    const url = URL.createObjectURL(blob);
    const link = document.createElement("a");

    link.href = url;
    link.download = transferState.fileName;

    document.body.appendChild(link);
    link.click();
    link.remove();

    setTimeout(() => URL.revokeObjectURL(url), 60000);

    updateProgress(100);
    updateStatus("File received successfully!");

    receiverBuffer.clear();
}

/* =====================================================
   PAUSE / RESUME / CANCEL
   ===================================================== */

function pauseTransfer() {
    transferState.paused = true;
    updateStatus("Transfer paused");
}

function resumeTransfer() {
    transferState.paused = false;
    updateStatus("Resuming transfer...");
}

function cancelTransfer() {
    transferState.cancelled = true;
    transferState.paused = false;

    if (connection && connection.open) {
        try {
            sendMessage({
                type: "cancel"
            });
        } catch (_) {}
    }

    for (const pending of pendingAcks.values()) {
        pending.reject(new Error("Transfer cancelled"));
    }

    pendingAcks.clear();
    updateProgress(0);
    updateStatus("Transfer cancelled");
}

/* =====================================================
   BUTTON EVENTS
   ===================================================== */

document.addEventListener("DOMContentLoaded", () => {
    initializePeer();

    const connectButton = $("connectBtn");
    const sendButton = $("sendBtn");
    const fileInput = $("fileInput");
    const pauseButton = $("pauseBtn");
    const resumeButton = $("resumeBtn");
    const cancelButton = $("cancelBtn");

    if (connectButton) {
        connectButton.addEventListener(
            "click",
            connectToDevice
        );
    }

    if (sendButton) {
        sendButton.addEventListener("click", () => {
            if (fileInput && fileInput.files.length > 0) {
                sendFile(fileInput.files[0]);
            } else {
                alert("Please select a file");
            }
        });
    }

    if (pauseButton) {
        pauseButton.addEventListener(
            "click",
            pauseTransfer
        );
    }

    if (resumeButton) {
        resumeButton.addEventListener(
            "click",
            resumeTransfer
        );
    }

    if (cancelButton) {
        cancelButton.addEventListener(
            "click",
            cancelTransfer
        );
    }
});

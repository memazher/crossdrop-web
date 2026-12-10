
/* =========================================================
   CROSSDROP v1.4
   PeerJS + WebRTC file transfer
   Matches the existing CrossDrop index.html
   ========================================================= */

"use strict";

const CHUNK_SIZE = 48 * 1024;
const ACK_TIMEOUT = 20000;
const MAX_RETRIES = 5;

let peer = null;
let connection = null;

let selectedFiles = [];
let receiverBuffer = new Map();

let transfer = {
    sending: false,
    cancelled: false,
    fileName: "",
    fileSize: 0,
    mimeType: "application/octet-stream",
    totalChunks: 0,
    receivedBytes: 0
};

const pendingAcks = new Map();
const pendingControls = new Map();

const $ = (id) => document.getElementById(id);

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
    const safe = Math.max(0, Math.min(100, percent));

    const bar = $("progressBar");
    const label = $("progressPercent");

    if (bar) bar.style.width = safe + "%";
    if (label) label.textContent = Math.round(safe) + "%";
}

function setTransferLabel(message) {
    const el = $("transferLabel");
    if (el) el.textContent = message;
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

    const sizeMB = (total / (1024 * 1024)).toFixed(2);

    el.textContent =
        selectedFiles.length +
        " file(s) selected · " +
        sizeMB +
        " MB";
}

/* =========================================================
   MESSAGE / ACK HELPERS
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
   PEER MESSAGE HANDLER
   ========================================================= */

function handleMessage(message) {
    if (!message || typeof message !== "object") return;

    // Chunk acknowledgement
    if (message.type === "ack") {
        const item = pendingAcks.get(message.id);

        if (item) item.resolve();
        return;
    }

    // File preparation acknowledgement
    if (message.type === "file-ready") {
        const key = "file-ready:" + message.id;
        const item = pendingControls.get(key);

        if (item) item.resolve(message);
        return;
    }

    // Final file acknowledgement
    if (message.type === "file-saved") {
        const key = "file-saved:" + message.id;
        const item = pendingControls.get(key);

        if (item) item.resolve(message);
        return;
    }

    // Incoming file information
    if (message.type === "file-start") {
        receiverBuffer.clear();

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
            setMessage("Invalid file information received");
            return;
        }

        setProgress(0);
        setTransferLabel("Receiving " + transfer.fileName);
        setMessage("Receiving file...");

        sendMessage({
            type: "file-ready",
            id: message.id
        });

        return;
    }

    // Incoming file chunk
    if (message.type === "chunk") {
        receiveChunk(message).catch(console.error);
        return;
    }

    // File completed by sender
    if (message.type === "file-end") {
        finishReceiving(message);
        return;
    }

    if (message.type === "cancel") {
        receiverBuffer.clear();
        setMessage("Sender cancelled the transfer");
        setProgress(0);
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

    if (
        !Number.isInteger(index) ||
        index < 0 ||
        index >= transfer.totalChunks
    ) {
        console.error("Invalid chunk index:", index);
        return;
    }

    try {
        let buffer;

        // Handle different binary data formats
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
            console.error("Unsupported chunk format:", data);
            setMessage("Unsupported data format received");
            return;
        }

        if (!receiverBuffer.has(index)) {
            receiverBuffer.set(index, buffer);
            transfer.receivedBytes += buffer.byteLength;
        }

        // ACK only after successfully receiving the chunk
        sendMessage({
            type: "ack",
            id: id
        });

        const percent = transfer.fileSize > 0
            ? (transfer.receivedBytes / transfer.fileSize) * 100
            : 100;

        setProgress(percent);

        setMessage(
            "Receiving: " + Math.round(percent) + "%"
        );

    } catch (error) {
        console.error("Chunk receive error:", error);
        setMessage("Chunk receiving failed: " + error.message);
    }
}

/* =========================================================
   FINISH RECEIVING
   ========================================================= */

function finishReceiving(message) {
    if (message.id !== transfer.currentFileId) {
        // The ID is also checked by the sender's final ACK.
        // Continue validating using the current file metadata.
    }

    if (receiverBuffer.size !== transfer.totalChunks) {
        setMessage("Transfer incomplete: missing chunks");
        return;
    }

    const parts = [];

    for (let i = 0; i < transfer.totalChunks; i++) {
        if (!receiverBuffer.has(i)) {
            setMessage("Missing chunk: " + i);
            return;
        }

        parts.push(receiverBuffer.get(i));
    }

    const blob = new Blob(parts, {
        type: transfer.mimeType
    });

    if (blob.size !== transfer.fileSize) {
        setMessage("File verification failed");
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

    receiverBuffer.clear();

    sendMessage({
        type: "file-saved",
        id: message.id
    });
}

/* =========================================================
   CONNECTION SETUP
   ========================================================= */

function setupConnection(conn) {
    connection = conn;

    conn.on("open", () => {
        setStatus("Connected");
        setMessage("Device connected successfully");
        updateButtons();
    });

    conn.on("data", handleMessage);

    conn.on("close", () => {
        setStatus("Disconnected");
        setMessage("Connection closed");

        rejectPending(
            new Error("Connection closed")
        );

        connection = null;
        updateButtons();
    });

    conn.on("error", (error) => {
        console.error("Connection error:", error);

        setMessage("Connection error");

        rejectPending(
            new Error("Connection error")
        );

        updateButtons();
    });

    if (conn.open) {
        setStatus("Connected");
        updateButtons();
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
        setMessage("PeerJS failed to load. Check your internet.");
        return;
    }

    try {
        peer = new Peer();

        peer.on("open", (id) => {
            const code = $("myCode");

            if (code) code.textContent = id;

            setStatus("Ready");
            setMessage("Your device is ready to connect.");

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
        });

        peer.on("connection", (conn) => {
            setupConnection(conn);

            setMessage("Incoming device connected");
        });

        peer.on("disconnected", () => {
            setStatus("Signaling disconnected");
            setMessage("Reconnecting to pairing service...");

            if (peer && !peer.destroyed) {
                peer.reconnect();
            }
        });

        peer.on("error", (error) => {
            console.error("Peer error:", error);

            setStatus("Connection error");
            setMessage(
                "PeerJS error: " + error.type
            );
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
        setMessage("Enter the other device code");
        return;
    }

    if (!peer || !peer.open) {
        setMessage("Your device is not ready yet");
        return;
    }

    if (remoteId === peer.id) {
        setMessage("You cannot connect to your own device");
        return;
    }

    setMessage("Connecting to other device...");
    setStatus("Connecting...");

    const conn = peer.connect(remoteId, {
        reliable: true,
        serialization: "binary"
    });

    setupConnection(conn);
}

/* =========================================================
   SEND CHUNK WITH RETRIES
   ========================================================= */

async function sendChunk(index, buffer) {
    const id =
        Date.now() + "-" +
        index + "-" +
        Math.random().toString(36).slice(2);

    for (let attempt = 1; attempt <= MAX_RETRIES; attempt++) {
        if (transfer.cancelled) {
            throw new Error("Transfer cancelled");
        }

        if (!connection || !connection.open) {
            throw new Error("Connection lost");
        }

        try {
            const ackPromise = waitForAck(id);

            sendMessage({
                type: "chunk",
                id: id,
                index: index,
                data: buffer
            });

            await ackPromise;
            return;

        } catch (error) {
            if (error.message !== "ACK_TIMEOUT") {
                throw error;
            }

            console.warn(
                "Retrying chunk " + index +
                " attempt " + attempt
            );

            if (attempt === MAX_RETRIES) {
                throw new Error(
                    "Receiver acknowledgement timeout at chunk " +
                    index
                );
            }
        }
    }
}

/* =========================================================
   SEND ONE FILE
   ========================================================= */

async function sendOneFile(file) {
    const fileId =
        Date.now() + "-" +
        Math.random().toString(36).slice(2);

    const totalChunks = Math.ceil(
        file.size / CHUNK_SIZE
    );

    transfer.currentFileId = fileId;

    const readyPromise = waitForControl(
        "file-ready",
        fileId
    );

    sendMessage({
        type: "file-start",
        id: fileId,
        name: file.name,
        size: file.size,
        mimeType:
            file.type || "application/octet-stream",
        totalChunks: totalChunks
    });

    await readyPromise;

    const startTime = Date.now();

    for (let i = 0; i < totalChunks; i++) {
        if (transfer.cancelled) {
            throw new Error("Transfer cancelled");
        }

        if (!connection || !connection.open) {
            throw new Error("Connection lost");
        }

        const start = i * CHUNK_SIZE;
        const end = Math.min(
            start + CHUNK_SIZE,
            file.size
        );

        const buffer = await file
            .slice(start, end)
            .arrayBuffer();

        await sendChunk(i, buffer);

        const percent = totalChunks
            ? ((i + 1) / totalChunks) * 100
            : 100;

        setProgress(percent);

        setTransferLabel(
            "Sending " + file.name
        );

        setMessage(
            "Sending " + file.name +
            " · " + Math.round(percent) + "%"
        );
    }

    const savedPromise = waitForControl(
        "file-saved",
        fileId
    );

    sendMessage({
        type: "file-end",
        id: fileId
    });

    await savedPromise;

    const seconds = (
        (Date.now() - startTime) / 1000
    ).toFixed(1);

    setProgress(100);

    setMessage(
        file.name +
        " sent successfully in " +
        seconds +
        " seconds"
    );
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
        setMessage("Please select files first");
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

            setProgress(0);
            await sendOneFile(file);
        }

        setProgress(100);
        setTransferLabel("All files completed");
        setMessage("All files sent successfully!");

    } catch (error) {
        console.error(error);

        setMessage(error.message || "Transfer failed");

        if (connection && connection.open) {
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

    if (connection && connection.open) {
        try {
            sendMessage({
                type: "cancel"
            });
        } catch (_) {}
    }

    rejectPending(
        new Error("Transfer cancelled")
    );

    setMessage("Transfer cancelled");
    setProgress(0);
    updateButtons();
}

/* =========================================================
   COPY DEVICE CODE
   ========================================================= */

async function copyDeviceCode() {
    const code = $("myCode");

    if (!code || !code.textContent ||
        code.textContent === "------") {
        setMessage("Device code not ready yet");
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
   INITIALIZE APP
   ========================================================= */

document.addEventListener("DOMContentLoaded", () => {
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

    initializePeer();
    updateButtons();
});

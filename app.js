(() => {
  'use strict';

  const $ = (id) => document.getElementById(id);
  const els = {
    status: $('connectionStatus'), myCode: $('myCode'), qr: $('qrCode'),
    peerCode: $('peerCode'), connect: $('connectBtn'), copy: $('copyCode'),
    fileInput: $('fileInput'), selected: $('selectedFiles'), send: $('sendBtn'),
    cancel: $('cancelBtn'), label: $('transferLabel'), percent: $('progressPercent'),
    bar: $('progressBar'), message: $('message')
  };

  const CHUNK_SIZE = 48 * 1024;
  let peer = null;
  let connection = null;
  let selectedFiles = [];
  let cancelRequested = false;
  let sending = false;
  let incoming = null;
  let incomingChunks = [];

  function setMessage(message) { els.message.textContent = message; }
  function setProgress(done, total) {
    const percent = total ? Math.min(100, Math.round(done / total * 100)) : 0;
    els.percent.textContent = `${percent}%`;
    els.bar.style.width = `${percent}%`;
  }
  function setConnected(connected) {
    els.status.classList.toggle('connected', connected);
    els.status.innerHTML = connected ? '<i></i> Connected' : '<i></i> Not connected';
    els.send.disabled = !connected || !selectedFiles.length || sending;
    els.connect.disabled = connected;
  }
  function randomCode() {
    const chars = 'ABCDEFGHJKLMNPQRSTUVWXYZ23456789';
    let result = '';
    for (let i = 0; i < 6; i++) result += chars[Math.floor(Math.random() * chars.length)];
    return result;
  }
  function makePeerId() { return `crossdrop-${randomCode().toLowerCase()}-${Math.random().toString(36).slice(2, 7)}`; }

  function initialisePeer() {
    if (!window.Peer) {
      els.status.textContent = 'PeerJS failed to load';
      setMessage('Could not load the connection library. Check your internet connection and refresh.');
      return;
    }
    const id = makePeerId();
    peer = new Peer(id, { debug: 0 });
    peer.on('open', () => {
      els.myCode.textContent = id;
      els.qr.innerHTML = '';
      if (window.QRCode) new QRCode(els.qr, { text: id, width: 106, height: 106, correctLevel: QRCode.CorrectLevel.M });
      els.status.innerHTML = '<i></i> Ready to connect';
      setMessage('Share your device code or QR with the other device.');
    });
    peer.on('connection', (conn) => {
      if (connection && connection.open) { conn.close(); return; }
      attachConnection(conn);
    });
    peer.on('error', (err) => {
      console.error(err);
      setMessage(`Connection service error: ${err.type || err.message || 'unknown error'}. Refresh and try again.`);
    });
  }

  function attachConnection(conn) {
    connection = conn;
    conn.on('open', () => {
      setConnected(true);
      setMessage('Connected! Select files and press Send files.');
    });
    conn.on('data', handleIncomingData);
    conn.on('close', () => {
      connection = null;
      setConnected(false);
      sending = false;
      els.cancel.disabled = true;
      els.label.textContent = 'Connection closed';
      setMessage('The connection closed. Reconnect to continue. This prototype cannot resume an interrupted transfer.');
    });
    conn.on('error', (err) => {
      console.error(err);
      setMessage('A connection error occurred. Try reconnecting.');
    });
  }

  function connectToPeer() {
    const code = els.peerCode.value.trim();
    if (!code) { setMessage('Enter the other device code first.'); return; }
    if (!peer || !peer.open) { setMessage('Your device is still starting. Please wait a moment.'); return; }
    if (code === els.myCode.textContent) { setMessage('That is your own device code. Enter the other device code.'); return; }
    els.connect.disabled = true;
    setMessage('Connecting…');
    attachConnection(peer.connect(code, { reliable: true, serialization: 'binary' }));
  }

  function updateSelectedFiles() {
    selectedFiles = Array.from(els.fileInput.files || []);
    if (!selectedFiles.length) {
      els.selected.textContent = 'No files selected';
    } else {
      const total = selectedFiles.reduce((sum, file) => sum + file.size, 0);
      els.selected.textContent = `${selectedFiles.length} file(s) · ${formatBytes(total)} · ${selectedFiles.map(f => f.name).join(', ')}`;
    }
    els.send.disabled = !(connection && connection.open && selectedFiles.length) || sending;
  }

  function formatBytes(bytes) {
    if (bytes < 1024) return `${bytes} B`;
    const units = ['KB', 'MB', 'GB', 'TB'];
    let value = bytes / 1024, index = 0;
    while (value >= 1024 && index < units.length - 1) { value /= 1024; index++; }
    return `${value.toFixed(1)} ${units[index]}`;
  }

  function waitForAck(timeoutMs = 30000) {
    return new Promise((resolve, reject) => {
      const timeout = setTimeout(() => {
        cleanup(); reject(new Error('Receiver acknowledgement timed out.'));
      }, timeoutMs);
      const onAck = (event) => {
        if (event.data && event.data.type === 'ack') { cleanup(); resolve(); }
      };
      const onClose = () => { cleanup(); reject(new Error('Connection closed during transfer.')); };
      function cleanup() {
        clearTimeout(timeout);
        if (connection && connection.dataChannel) {
          connection.dataChannel.removeEventListener('message', onAck);
          connection.dataChannel.removeEventListener('close', onClose);
        }
      }
      if (!connection || !connection.dataChannel) { cleanup(); reject(new Error('No active data channel.')); return; }
      connection.dataChannel.addEventListener('message', onAck);
      connection.dataChannel.addEventListener('close', onClose);
    });
  }

  async function sendFiles() {
    if (!connection || !connection.open || !selectedFiles.length || sending) return;
    sending = true;
    cancelRequested = false;
    els.send.disabled = true;
    els.cancel.disabled = false;
    const allBytes = selectedFiles.reduce((sum, file) => sum + file.size, 0);
    let transferred = 0;
    try {
      for (const file of selectedFiles) {
        if (cancelRequested) throw new Error('Transfer cancelled.');
        connection.send({ type: 'file-start', name: file.name, size: file.size, mime: file.type || 'application/octet-stream' });
        for (let offset = 0; offset < file.size; offset += CHUNK_SIZE) {
          if (cancelRequested) throw new Error('Transfer cancelled.');
          const chunk = file.slice(offset, Math.min(offset + CHUNK_SIZE, file.size));
          const buffer = await chunk.arrayBuffer();
          connection.send(buffer);
          await waitForAck();
          transferred += buffer.byteLength;
          setProgress(transferred, allBytes);
          els.label.textContent = `Sending ${file.name}`;
        }
        connection.send({ type: 'file-end' });
        await waitForAck();
      }
      connection.send({ type: 'batch-end' });
      els.label.textContent = 'Transfer complete';
      setProgress(allBytes, allBytes);
      setMessage('Files sent. Check the receiving device for downloaded files.');
    } catch (error) {
      els.label.textContent = 'Transfer stopped';
      setMessage(error.message || 'Transfer failed. Reconnect and try again.');
    } finally {
      sending = false;
      els.cancel.disabled = true;
      els.send.disabled = !(connection && connection.open && selectedFiles.length);
    }
  }

  function handleIncomingData(data) {
    if (data && typeof data === 'object' && !ArrayBuffer.isView(data) && !(data instanceof ArrayBuffer)) {
      if (data.type === 'file-start') {
        incoming = { name: data.name, size: data.size, mime: data.mime };
        incomingChunks = [];
        setMessage(`Receiving ${incoming.name}…`);
        return;
      }
      if (data.type === 'file-end') {
        if (incoming) {
          const blob = new Blob(incomingChunks, { type: incoming.mime });
          const url = URL.createObjectURL(blob);
          const a = document.createElement('a');
          a.href = url; a.download = incoming.name; a.textContent = `Download ${incoming.name}`;
          a.style.cssText = 'display:block;margin-top:8px;color:#b9b0ff';
          els.message.appendChild(a);
          setMessage(`Received ${incoming.name}. Use the download link below the message.`);
          incoming = null; incomingChunks = [];
        }
        if (connection && connection.open) connection.send({ type: 'ack' });
        return;
      }
      if (data.type === 'batch-end') return;
    }
    if (incoming) {
      incomingChunks.push(data);
      if (connection && connection.open) connection.send({ type: 'ack' });
    }
  }

  els.copy.addEventListener('click', async () => {
    const code = els.myCode.textContent;
    if (!code || code === '------') return;
    try { await navigator.clipboard.writeText(code); setMessage('Device code copied.'); }
    catch { setMessage(`Copy this device code: ${code}`); }
  });
  els.connect.addEventListener('click', connectToPeer);
  els.peerCode.addEventListener('keydown', (event) => { if (event.key === 'Enter') connectToPeer(); });
  els.fileInput.addEventListener('change', updateSelectedFiles);
  els.send.addEventListener('click', sendFiles);
  els.cancel.addEventListener('click', () => { cancelRequested = true; els.cancel.disabled = true; });
  setConnected(false);
  initialisePeer();
})();

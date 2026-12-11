/* CrossDrop v1.8 persistent transfer storage.
   Data stays on this device in IndexedDB and is removed after completion/cancel. */
(function () {
  "use strict";

  const DB_NAME = "crossdrop-transfer-store";
  const DB_VERSION = 3;
  let dbPromise = null;

  function open() {
    if (!("indexedDB" in window)) {
      return Promise.reject(new Error("IndexedDB is not supported in this browser."));
    }
    if (dbPromise) return dbPromise;

    dbPromise = new Promise((resolve, reject) => {
      const request = indexedDB.open(DB_NAME, DB_VERSION);
      request.onupgradeneeded = () => {
        const db = request.result;
        if (!db.objectStoreNames.contains("transfers")) {
          db.createObjectStore("transfers", { keyPath: "id" });
        }
        if (!db.objectStoreNames.contains("chunks")) {
          db.createObjectStore("chunks", { keyPath: "key" });
        }
        if (!db.objectStoreNames.contains("files")) {
          db.createObjectStore("files", { keyPath: "id" });
        }
        if (!db.objectStoreNames.contains("history")) {
          db.createObjectStore("history", { keyPath: "id" });
        }
      };
      request.onsuccess = () => resolve(request.result);
      request.onerror = () => reject(request.error || new Error("Could not open local transfer storage."));
      request.onblocked = () => reject(new Error("Transfer storage is busy in another tab. Close duplicate CrossDrop tabs and retry."));
    });
    return dbPromise;
  }

  async function request(storeName, mode, operation) {
    const db = await open();
    return new Promise((resolve, reject) => {
      const tx = db.transaction(storeName, mode);
      const store = tx.objectStore(storeName);
      let result;
      let requestResult;
      try {
        requestResult = operation(store);
      } catch (error) {
        reject(error);
        return;
      }
      if (requestResult) {
        requestResult.onsuccess = () => { result = requestResult.result; };
        requestResult.onerror = () => reject(requestResult.error);
      }
      tx.oncomplete = () => resolve(result);
      tx.onerror = () => reject(tx.error || new Error("Local storage transaction failed."));
      tx.onabort = () => reject(tx.error || new Error("Local storage transaction was aborted."));
    });
  }

  async function putMeta(record) {
    return request("transfers", "readwrite", store => store.put(record));
  }

  async function getMeta(id) {
    return request("transfers", "readonly", store => store.get(id));
  }

  async function getAllMeta() {
    return request("transfers", "readonly", store => store.getAll());
  }

  async function putFile(id, file) {
    return request("files", "readwrite", store => store.put({ id, file }));
  }

  async function getFile(id) {
    const record = await request("files", "readonly", store => store.get(id));
    return record ? record.file : null;
  }

  async function putChunk(fileId, index, data) {
    const key = fileId + ":" + index;
    return request("chunks", "readwrite", store => store.put({ key, fileId, index, data }));
  }

  async function getChunk(fileId, index) {
    const key = fileId + ":" + index;
    const record = await request("chunks", "readonly", store => store.get(key));
    return record ? record.data : null;
  }

  async function getChunkIndexes(fileId) {
    const records = await request("chunks", "readonly", store => store.getAll());
    return records.filter(item => item.fileId === fileId).map(item => item.index);
  }

  async function deleteChunks(fileId) {
    const db = await open();
    return new Promise((resolve, reject) => {
      const tx = db.transaction("chunks", "readwrite");
      const store = tx.objectStore("chunks");
      const cursorRequest = store.openCursor();
      cursorRequest.onsuccess = () => {
        const cursor = cursorRequest.result;
        if (!cursor) return;
        if (cursor.value.fileId === fileId) cursor.delete();
        cursor.continue();
      };
      tx.oncomplete = resolve;
      tx.onerror = () => reject(tx.error || new Error("Could not clear saved file chunks."));
      tx.onabort = () => reject(tx.error || new Error("Could not clear saved file chunks."));
    });
  }

  async function putHistory(record) {
    return request("history", "readwrite", store => store.put(record));
  }

  async function getHistory() {
    return request("history", "readonly", store => store.getAll());
  }

  async function clearHistory() {
    return request("history", "readwrite", store => store.clear());
  }

  async function deleteTransfer(fileId) {
    await deleteChunks(fileId);
    await request("files", "readwrite", store => store.delete(fileId));
    return request("transfers", "readwrite", store => store.delete(fileId));
  }

  window.CrossDropStore = {
    open,
    putMeta,
    getMeta,
    getAllMeta,
    putFile,
    getFile,
    putChunk,
    getChunk,
    getChunkIndexes,
    deleteChunks,
    deleteTransfer,
    putHistory,
    getHistory,
    clearHistory
  };
})();

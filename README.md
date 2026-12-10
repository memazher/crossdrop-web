# CrossDrop — Web prototype

A small experimental browser-based file-sharing prototype for testing device pairing and WebRTC data transfer.

## Run locally

Because the page loads PeerJS and QRCode.js from CDNs, an internet connection is required to load the libraries and establish initial pairing.

1. Put `index.html`, `styles.css`, and `app.js` in the same folder.
2. Open the folder with a local static web server (recommended) or publish it using GitHub Pages.
3. Open the published URL on both devices.
4. Share the device code (or scan the QR code) and connect.
5. Select files and press **Send files**.

## Publish with GitHub Pages

1. Create a GitHub repository, for example `crossdrop`.
2. Upload the three website files and this README.
3. Open **Settings → Pages** in the repository.
4. Under the build/deployment section, choose **Deploy from a branch**.
5. Select the `main` branch and `/ (root)`, then save.
6. Wait for GitHub Pages to publish the site and open the URL on both devices.

## Important limitations

- This is an early demonstration, not a production-ready file-transfer app.
- PeerJS's hosted signaling service is used for connection setup. Both devices need internet for initial pairing.
- File data is sent through a WebRTC data channel. A direct peer-to-peer route is not guaranteed; network restrictions can require a TURN relay.
- This prototype does **not** implement durable resume/restart, transfer integrity hashes, receiver approval, authentication, or robust recovery after a connection drop.
- The receiver currently assembles each incoming file in browser memory before offering a download. Very large files may exhaust memory.
- Keep the page open and active during transfers. Browsers—especially iOS Safari—may suspend background tabs; background or locked-screen transfers are not guaranteed.
- Do not use this prototype for sensitive or confidential files.

## Next engineering steps

For a reliable release, add authenticated pairing, receiver-side approval, per-chunk IDs and acknowledgements, persisted chunk state, checksums, missing-chunk requests, bounded buffering, and platform-specific background transfer support. A native mobile app will be needed for dependable background transfers.

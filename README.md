# Saxis Gatyaveba

Classic Twitter-style social media with Discord Nitro-inspired profile customization, thoughts, stories, pictures, and videos with captions.

## Project Files
- `server.js` — Node.js HTTP server, REST API, `node:sqlite` database, and media upload handler
- `public/index.html` — Main web app shell
- `public/styles.css` — Classic Twitter layout, themes, and Nitro animations
- `public/app.js` — Frontend application logic
- `package.json` — App manifest and start script
- `render.yaml` & `.node-version` — Render deployment configuration

## Run Locally
```bash
node server.js
```
Open `http://localhost:3000`.

## Deploy to Render
1. Push this folder (`c:\saxis gatyaveba`) to a GitHub repository.
2. On [Render](https://render.com), click **New +** -> **Web Service** (or **Blueprint** to use `render.yaml` automatically).
3. Connect your GitHub repo and use:
   - **Runtime**: Node
   - **Build Command**: `npm install --omit=dev` (or leave empty)
   - **Start Command**: `node server.js`
   - **Environment Variable**: `NODE_VERSION` = `24.0.0` (required for built-in `node:sqlite`)
4. Click **Deploy Web Service**.

> Note: On Render's free tier, the filesystem is ephemeral (restarts clear `data/saxis.db` and `uploads/`). Attach a Render Persistent Disk mounted at `/opt/render/project/src/data` and `/opt/render/project/src/uploads` if you want permanent storage across redeploys.

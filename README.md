# VPHUC CODE APP
Mobile-first web code editor and process manager for Python and Node.js.

Install `pip install -r requirements.txt`, configure `ADMIN_TOKEN` and persistent `DATA_DIR`, then run:
`uvicorn app:app --host 0.0.0.0 --port $PORT`

The hosting must provide Python 3, Node.js (for Node projects), persistent storage, and permission for long-running child processes. Each project has a Health URL and an authenticated Restart URL. The Agent Token is returned once when a project is created; save it securely.

## Important security notes
This is a single-admin personal mini-hosting prototype, not a hardened public multi-tenant sandbox. It executes arbitrary code with the same OS permissions as the app. Deploy only on a private/trusted host, protect it with HTTPS and a strong ADMIN_TOKEN, and never allow untrusted users to create projects. Use container/OS isolation, resource limits, filesystem quotas, and network restrictions before exposing it to multiple users.
The web editor currently supports creating/saving files and basic Run/Stop/Restart/logs. Startup checks detect processes that exit immediately. It does not include ZIP upload, package installation UI, terminal shell, or live WebSocket console yet.


The file editor includes safe file renaming (the configured entry file cannot be renamed). Project creation cleans up partial database/filesystem state if initialization fails.


## Android APK
This ZIP now includes an Android WebView wrapper in `android/` and a GitHub Actions workflow at `.github/workflows/build.yml`.
The APK opens the deployed VPHUC CODE APP web address. On first launch, enter the public HTTPS URL of the deployed FastAPI app and tap **MỞ**. The URL is saved on the device.
The Python backend remains a separate server deployment; the Android APK does not run Python or Node.js locally.
To build, push this repository to GitHub and open Actions. The workflow uploads `app-debug.apk` as the `VPHUC-CODE-APP-APK` artifact.

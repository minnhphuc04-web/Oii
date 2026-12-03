import os, re, json, time, uuid, sqlite3, secrets, asyncio, signal
from pathlib import Path
from datetime import datetime, timezone
from contextlib import asynccontextmanager, contextmanager
from typing import Optional
from fastapi import FastAPI, HTTPException, Header, Request
from fastapi.responses import HTMLResponse, JSONResponse
from pydantic import BaseModel, Field

BASE = Path(os.getenv("DATA_DIR", "./data")).resolve()
PROJECTS = BASE / "projects"
PROJECTS.mkdir(parents=True, exist_ok=True)
DB_PATH = os.getenv("DB_PATH", str(BASE / "code_app.db"))
Path(DB_PATH).expanduser().resolve().parent.mkdir(parents=True, exist_ok=True)
ADMIN_TOKEN = os.getenv("ADMIN_TOKEN", "")
PORT = int(os.getenv("PORT", "8000"))
MAX_SOURCE = int(os.getenv("MAX_SOURCE_BYTES", str(256 * 1024)))
MAX_LOG = 20000
processes = {}
log_buffers = {}
locks = {}

def utc():
    return datetime.now(timezone.utc).isoformat()

@contextmanager
def conn():
    c = sqlite3.connect(DB_PATH, timeout=15)
    c.row_factory = sqlite3.Row
    c.execute("PRAGMA busy_timeout=15000")
    try:
        with c:
            yield c
    finally:
        c.close()

def init_db():
    with conn() as c:
        c.execute("PRAGMA journal_mode=WAL")
        c.execute("""CREATE TABLE IF NOT EXISTS apps(
          id TEXT PRIMARY KEY, name TEXT NOT NULL, runtime TEXT NOT NULL,
          entry TEXT NOT NULL, agent_token TEXT NOT NULL,
          created_at TEXT NOT NULL, updated_at TEXT NOT NULL)""")
        c.execute("""CREATE TABLE IF NOT EXISTS files(
          app_id TEXT NOT NULL, path TEXT NOT NULL, content TEXT NOT NULL,
          updated_at TEXT NOT NULL, PRIMARY KEY(app_id,path))""")

def admin(token):
    if not ADMIN_TOKEN:
        raise HTTPException(503, "ADMIN_TOKEN chưa được cấu hình.")
    if not token or not secrets.compare_digest(token, ADMIN_TOKEN):
        raise HTTPException(401, "Admin token không hợp lệ.")

def project_dir(app_id):
    return (PROJECTS / app_id).resolve()

def get_app(app_id):
    with conn() as c:
        r = c.execute("SELECT * FROM apps WHERE id=?", (app_id,)).fetchone()
    if not r:
        raise HTTPException(404, "Project không tồn tại.")
    return dict(r)

def valid_path(name):
    if not name or len(name) > 120 or name.startswith("/") or "\\" in name:
        raise HTTPException(400, "Đường dẫn file không hợp lệ.")
    parts = Path(name).parts
    if any(p in ("..", ".", "") for p in parts):
        raise HTTPException(400, "Đường dẫn file không hợp lệ.")
    if not re.fullmatch(r"[A-Za-z0-9_.\-/ ]+", name):
        raise HTTPException(400, "Tên file chỉ được dùng chữ, số, dấu chấm, gạch ngang, gạch dưới và /.")
    return name

def write_file(app_id, path, content):
    path = valid_path(path)
    if len(content.encode("utf-8")) > MAX_SOURCE:
        raise HTTPException(413, "File vượt quá giới hạn dung lượng.")
    target = (project_dir(app_id) / path).resolve()
    if project_dir(app_id) not in target.parents:
        raise HTTPException(400, "Đường dẫn không hợp lệ.")
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_text(content, encoding="utf-8")
    with conn() as c:
        c.execute("""INSERT INTO files(app_id,path,content,updated_at) VALUES(?,?,?,?)
          ON CONFLICT(app_id,path) DO UPDATE SET content=excluded.content,updated_at=excluded.updated_at""",
          (app_id, path, content, utc()))
        c.execute("UPDATE apps SET updated_at=? WHERE id=?", (utc(), app_id))

def append_log(app_id, line):
    buf = log_buffers.setdefault(app_id, [])
    buf.append(line.rstrip()[:2000])
    if len(buf) > 300:
        del buf[:-300]

async def stream_output(app_id, proc):
    try:
        while True:
            line = await proc.stdout.readline()
            if not line:
                break
            append_log(app_id, line.decode("utf-8", "replace"))
    except Exception as e:
        append_log(app_id, f"[log reader] {e}")

async def start_process(app_id):
    app = get_app(app_id)
    async with locks.setdefault(app_id, asyncio.Lock()):
        old = processes.get(app_id)
        if old and old.returncode is None:
            return {"running": True, "pid": old.pid, "message": "Đang chạy"}
        folder = project_dir(app_id)
        entry_path = (folder / app["entry"]).resolve()
        if folder not in entry_path.parents or not entry_path.is_file():
            raise HTTPException(400, "Không tìm thấy file chạy chính.")
        if app["runtime"] == "python":
            cmd = [os.getenv("PYTHON_BIN", "python3"), "-u", str(entry_path)]
        elif app["runtime"] == "node":
            cmd = [os.getenv("NODE_BIN", "node"), str(entry_path)]
        else:
            raise HTTPException(400, "Runtime không hợp lệ.")
        env = os.environ.copy()
        env.update({"VPHUC_APP_ID": app_id, "PYTHONUNBUFFERED": "1"})
        try:
            proc = await asyncio.create_subprocess_exec(
                *cmd, cwd=str(folder), env=env,
                stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.STDOUT,
                start_new_session=True
            )
        except FileNotFoundError:
            raise HTTPException(500, f"Không tìm thấy runtime: {cmd[0]}")
        processes[app_id] = proc
        log_buffers.setdefault(app_id, []).clear()
        append_log(app_id, f"[VPHUC] Started PID {proc.pid} at {utc()}")
        asyncio.create_task(stream_output(app_id, proc))
        # Catch syntax errors / missing entry dependencies that make the process exit immediately.
        await asyncio.sleep(0.25)
        if proc.returncode is not None:
            append_log(app_id, f"[VPHUC] Process finished during startup check (exit code {proc.returncode})")
            if proc.returncode != 0:
                raise HTTPException(400, f"Ứng dụng thoát với lỗi (exit code {proc.returncode}). Xem Console.")
            return {"running": False, "pid": proc.pid, "message": "Ứng dụng đã kết thúc bình thường."}
        return {"running": True, "pid": proc.pid, "message": "Đã khởi chạy"}

async def stop_process(app_id):
    async with locks.setdefault(app_id, asyncio.Lock()):
        proc = processes.get(app_id)
        if not proc or proc.returncode is not None:
            return {"running": False, "message": "Đã dừng"}
        try:
            os.killpg(proc.pid, signal.SIGTERM)
            await asyncio.wait_for(proc.wait(), timeout=8)
        except asyncio.TimeoutError:
            try: os.killpg(proc.pid, signal.SIGKILL)
            except ProcessLookupError: pass
            await proc.wait()
        except ProcessLookupError:
            pass
        append_log(app_id, f"[VPHUC] Stopped at {utc()}")
        return {"running": False, "message": "Đã dừng"}

def status(app_id):
    proc = processes.get(app_id)
    alive = bool(proc and proc.returncode is None)
    return {"id": app_id, "running": alive, "pid": proc.pid if alive else None,
            "exit_code": None if alive or not proc else proc.returncode}

class CreateApp(BaseModel):
    name: str = Field(min_length=1, max_length=60)
    runtime: str
    entry: str = Field(min_length=1, max_length=120)
    initial_code: str = ""

class SaveFile(BaseModel):
    path: str
    content: str

class RenameFile(BaseModel):
    old_path: str
    new_path: str

@asynccontextmanager
async def lifespan(app):
    init_db()
    yield
    for aid in list(processes):
        try: await stop_process(aid)
        except Exception: pass

app = FastAPI(title="VPHUC CODE APP", version="1.0.0", lifespan=lifespan)

@app.get("/", response_class=HTMLResponse)
async def home():
    return HTML

@app.get("/health")
async def health():
    return {"ok": True, "service": "VPHUC CODE APP", "time": utc()}

@app.get("/api/apps")
async def list_apps(x_admin_token: str = Header(default="")):
    admin(x_admin_token)
    with conn() as c:
        rows = [dict(r) for r in c.execute("SELECT id,name,runtime,entry,created_at,updated_at FROM apps ORDER BY created_at DESC")]
    return [{**r, **status(r["id"])} for r in rows]

@app.post("/api/apps")
async def create_app(data: CreateApp, x_admin_token: str = Header(default="")):
    admin(x_admin_token)
    if data.runtime not in ("python", "node"):
        raise HTTPException(400, "Runtime phải là python hoặc node.")
    if not data.name.strip():
        raise HTTPException(400, "Tên project không được để trống.")
    entry = valid_path(data.entry)
    if not data.initial_code:
        starter = "print('VPHUC bot started')" if data.runtime == "python" else "console.log('VPHUC bot started');"
        content = starter
    else:
        content = data.initial_code
    aid = uuid.uuid4().hex[:12]
    token = secrets.token_urlsafe(32)
    folder = project_dir(aid)
    folder.mkdir(parents=True)
    try:
        with conn() as c:
            c.execute("INSERT INTO apps VALUES(?,?,?,?,?,?,?)",
                      (aid, data.name.strip(), data.runtime, entry, token, utc(), utc()))
        write_file(aid, entry, content)
    except Exception:
        with conn() as c:
            c.execute("DELETE FROM files WHERE app_id=?", (aid,))
            c.execute("DELETE FROM apps WHERE id=?", (aid,))
        import shutil
        shutil.rmtree(folder, ignore_errors=True)
        raise
    return {"id": aid, "name": data.name.strip(), "runtime": data.runtime, "entry": entry,
            "agent_token": token,
            "health_url": f"/agent/{aid}/health",
            "restart_url": f"/agent/{aid}/restart",
            "message": "Lưu Agent Token an toàn; chỉ hiển thị khi tạo project."}

@app.get("/api/apps/{app_id}/files")
async def get_files(app_id: str, x_admin_token: str = Header(default="")):
    admin(x_admin_token); get_app(app_id)
    with conn() as c:
        return [dict(r) for r in c.execute("SELECT path,content,updated_at FROM files WHERE app_id=? ORDER BY path", (app_id,))]

@app.put("/api/apps/{app_id}/files")
async def save_file(app_id: str, data: SaveFile, x_admin_token: str = Header(default="")):
    admin(x_admin_token); get_app(app_id)
    write_file(app_id, data.path, data.content)
    return {"message": "Saved"}

@app.post("/api/apps/{app_id}/files/rename")
async def rename_file(app_id: str, data: RenameFile, x_admin_token: str = Header(default="")):
    admin(x_admin_token); record = get_app(app_id)
    old_path = valid_path(data.old_path); new_path = valid_path(data.new_path)
    if old_path == record["entry"]:
        raise HTTPException(400, "Không thể đổi tên file chạy chính. Hãy tạo file mới và cấu hình lại project.")
    folder = project_dir(app_id)
    source = (folder / old_path).resolve()
    target = (folder / new_path).resolve()
    if folder not in source.parents or folder not in target.parents:
        raise HTTPException(400, "Đường dẫn không hợp lệ.")
    if not source.is_file():
        raise HTTPException(404, "File cần đổi tên không tồn tại.")
    if target.exists():
        raise HTTPException(409, "Tên file đích đã tồn tại.")
    target.parent.mkdir(parents=True, exist_ok=True)
    source.rename(target)
    try:
        with conn() as c:
            cur = c.execute("UPDATE files SET path=?,updated_at=? WHERE app_id=? AND path=?",
                            (new_path, utc(), app_id, old_path))
            if cur.rowcount == 0:
                raise HTTPException(404, "Không tìm thấy dữ liệu file trong cơ sở dữ liệu.")
            c.execute("UPDATE apps SET updated_at=? WHERE id=?", (utc(), app_id))
    except Exception:
        target.rename(source)
        raise
    return {"message": "Đã đổi tên file.", "path": new_path}

@app.delete("/api/apps/{app_id}/files")
async def delete_file(app_id: str, path: str, x_admin_token: str = Header(default="")):
    admin(x_admin_token); get_app(app_id); path = valid_path(path)
    if path == get_app(app_id)["entry"]:
        raise HTTPException(400, "Không thể xóa file entry.")
    target = (project_dir(app_id) / path).resolve()
    if project_dir(app_id) not in target.parents:
        raise HTTPException(400, "Invalid path")
    if target.exists() and target.is_file(): target.unlink()
    with conn() as c: c.execute("DELETE FROM files WHERE app_id=? AND path=?", (app_id,path))
    return {"message":"Deleted"}

@app.post("/api/apps/{app_id}/run")
async def run_app(app_id: str, x_admin_token: str = Header(default="")):
    admin(x_admin_token); return await start_process(app_id)

@app.post("/api/apps/{app_id}/stop")
async def stop_app(app_id: str, x_admin_token: str = Header(default="")):
    admin(x_admin_token); return await stop_process(app_id)

@app.post("/api/apps/{app_id}/restart")
async def restart_app(app_id: str, x_admin_token: str = Header(default="")):
    admin(x_admin_token); await stop_process(app_id); return await start_process(app_id)

@app.get("/api/apps/{app_id}/status")
async def app_status(app_id: str, x_admin_token: str = Header(default="")):
    admin(x_admin_token); get_app(app_id); return status(app_id)

@app.get("/api/apps/{app_id}/logs")
async def logs(app_id: str, x_admin_token: str = Header(default="")):
    admin(x_admin_token); get_app(app_id)
    return {"logs": log_buffers.get(app_id, [])[-200:]}

@app.delete("/api/apps/{app_id}")
async def delete_app(app_id: str, x_admin_token: str = Header(default="")):
    admin(x_admin_token); get_app(app_id); await stop_process(app_id)
    with conn() as c:
        c.execute("DELETE FROM files WHERE app_id=?", (app_id,))
        c.execute("DELETE FROM apps WHERE id=?", (app_id,))
    import shutil
    shutil.rmtree(project_dir(app_id), ignore_errors=True)
    processes.pop(app_id, None); log_buffers.pop(app_id, None)
    return {"message":"Deleted"}

@app.get("/agent/{app_id}/health")
async def agent_health(app_id: str):
    get_app(app_id)
    s = status(app_id)
    return JSONResponse(s, status_code=200 if s["running"] else 503)

@app.post("/agent/{app_id}/restart")
async def agent_restart(app_id: str, authorization: str = Header(default="")):
    record = get_app(app_id)
    supplied = authorization.removeprefix("Bearer ").strip()
    if not secrets.compare_digest(supplied, record["agent_token"]):
        raise HTTPException(401, "Agent token không hợp lệ.")
    await stop_process(app_id)
    result = await start_process(app_id)
    return {"ok": True, **result}

HTML = r"""<!doctype html><html lang="vi"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1,viewport-fit=cover"><meta name="theme-color" content="#0b1220"><title>VPHUC CODE APP</title>
<style>
:root{color-scheme:dark;--bg:#050806;--panel:#0c120e;--panel2:#101a13;--line:#1e3525;--muted:#91a596;--green:#39e878;--green2:#16b957;--red:#ff667a;--text:#effff3;--glow:0 0 28px rgba(57,232,120,.09)}
*{box-sizing:border-box}body{margin:0;background:radial-gradient(ellipse at 50% -18%,#12331e 0%,#07100a 43%,var(--bg) 76%);color:var(--text);font:14px/1.55 system-ui,-apple-system,Segoe UI,Arial;min-height:100vh}
header{position:sticky;top:0;z-index:5;background:rgba(5,10,7,.9);backdrop-filter:blur(16px);border-bottom:1px solid #1b3825;padding:15px max(16px,calc((100vw - 1040px)/2));display:flex;justify-content:space-between;align-items:center;box-shadow:0 8px 30px #0005}h1{font-size:20px;margin:0;letter-spacing:.7px;font-weight:850}h1:before{content:'';display:inline-block;width:9px;height:9px;border-radius:50%;background:var(--green);box-shadow:0 0 14px var(--green);margin:0 10px 2px 0}
main{max-width:1040px;margin:auto;padding:18px 15px 80px}.card{background:linear-gradient(145deg,rgba(16,27,19,.98),rgba(9,15,11,.98));border:1px solid var(--line);border-radius:18px;padding:17px;margin:13px 0;box-shadow:var(--glow),0 14px 35px #0003}.card h3{font-size:15px;margin:0 0 13px}.muted{color:var(--muted);font-size:12px}
input,select,textarea{width:100%;background:#070d09;border:1px solid #294332;border-radius:11px;padding:12px 13px;color:var(--text);font:14px system-ui;outline:none;transition:.2s}input:focus,select:focus,textarea:focus{border-color:var(--green);box-shadow:0 0 0 3px #39e87818}textarea{min-height:260px;font:13px ui-monospace,monospace;resize:vertical;line-height:1.65;color:#d9ffe3}
button{border:1px solid #2a7545;border-radius:10px;background:linear-gradient(135deg,#39e878,#16b957);color:#041008;padding:11px 14px;font-weight:800;cursor:pointer;transition:transform .16s,filter .16s;box-shadow:0 5px 16px #16b95720}button:hover{filter:brightness(1.08);transform:translateY(-1px)}button:active{transform:scale(.98)}button.gray{background:#17231a;border-color:#304a37;color:#d8f5df;box-shadow:none}button.red{background:#421b20;border-color:#74313b;color:#ffb7c0;box-shadow:none}button.green{background:linear-gradient(135deg,#39e878,#16b957);color:#041008}
.grid{display:grid;grid-template-columns:1fr 1fr;gap:9px}.muted{color:var(--muted);font-size:12px}.row{display:flex;gap:9px;align-items:center;flex-wrap:wrap}.row>*{flex:1}.status{font-weight:850;letter-spacing:.6px}.up{color:var(--green);text-shadow:0 0 12px #39e87844}.down{color:var(--red)}
#logs{white-space:pre-wrap;overflow:auto;background:#030704;border:1px solid #1d3022;border-radius:12px;padding:14px;min-height:150px;max-height:330px;font:12px/1.6 ui-monospace,monospace;color:#a9e8ba}.project{padding:14px;border:1px solid #203b29;background:#0a120c;border-radius:13px;margin:9px 0;transition:.2s}.project:hover{border-color:#347849;background:#0e1911}.hidden{display:none}.token{word-break:break-all;background:#050a07;border:1px dashed #31533a;padding:12px;border-radius:10px;font:12px/1.5 monospace;color:#b9f4c7}
nav{display:flex;gap:8px;overflow:auto}nav button{white-space:nowrap}.section-title{font-weight:800;margin:0 0 12px;letter-spacing:.2px}#login{max-width:480px;margin:8vh auto 0}#login h3{font-size:18px}#appui>.card:first-child .row{align-items:center}#projects{margin-top:12px}
@media(min-width:700px){main{padding-top:25px}.layout{display:grid;grid-template-columns:300px 1fr;gap:12px;align-items:start}.layout>.card{margin-top:0}}
@media(max-width:520px){main{padding:12px 11px 60px}.card{padding:14px;border-radius:15px}.row{gap:7px}.row>*{min-width:0}header{padding:13px 14px}h1{font-size:18px}header .muted{font-size:10px}.grid button{padding:12px 7px;font-size:12px}textarea{min-height:230px}}
</style></head><body>
<header><div><h1>VPHUC CODE APP</h1><div class="muted">Python · Node.js · Mini Hosting</div></div><span class="muted">MOBILE</span></header>
<main>
<div id="login" class="card"><h3>Đăng nhập quản trị</h3><input id="admin" type="password" placeholder="ADMIN_TOKEN"><button style="width:100%;margin-top:9px" onclick="login()">Vào ứng dụng</button><p class="muted">Token được lưu trong bộ nhớ trình duyệt của thiết bị này.</p></div>
<div id="appui" class="hidden">
<div class="card"><div class="row"><div><b>Projects</b><div class="muted">Tạo và quản lý bot</div></div><button onclick="newProject()">＋ Tạo project</button></div><div id="projects"></div></div>
<div id="editor" class="hidden">
<div class="card"><div class="row"><div><b id="projectName">Project</b><div id="projectMeta" class="muted"></div></div><span id="state" class="status down">STOPPED</span></div>
<div class="grid" style="margin-top:12px"><button class="green" onclick="action('run')">▶ Run</button><button class="red" onclick="action('stop')">■ Stop</button><button class="gray" onclick="action('restart')">↻ Restart</button><button class="gray" onclick="refresh()">Refresh</button></div></div>
<div class="card"><p class="section-title">File editor</p><div class="row"><select id="fileSelect" onchange="selectFile()"></select><button class="gray" onclick="newFile()">＋ File</button><button class="gray" onclick="renameCurrentFile()">Đổi tên</button></div><textarea id="source" spellcheck="false" placeholder="Viết code tại đây..."></textarea><button style="width:100%;margin-top:9px" onclick="save()">Lưu file</button></div>
<div class="card"><div class="row"><b>Console</b><button class="gray" onclick="refreshLogs()">Làm mới log</button></div><div id="logs">Chưa có log.</div></div>
<div class="card"><b>Uptime connection</b><p class="muted">Dùng các URL này để thêm monitor trên VPHUC UPTIME PRO.</p><div class="muted">Health URL</div><div class="token" id="health"></div><button class="gray" style="margin-top:7px" onclick="copy('health')">Copy Health URL</button><div class="muted" style="margin-top:10px">Restart URL</div><div class="token" id="restart"></div><button class="gray" style="margin-top:7px" onclick="copy('restart')">Copy Restart URL</button><div class="muted" style="margin-top:10px">Agent Token (bí mật)</div><div class="token" id="agentToken">Chỉ hiển thị khi tạo project</div><button class="gray" style="margin-top:7px" onclick="copy('agentToken')">Copy Agent Token</button></div>
</div></div></main>
<script>
let token=sessionStorage.getItem('vcode_token')||'', selected=null, files=[], currentFile='';
const $=id=>document.getElementById(id);
async function api(path,opt={}){opt.headers={...(opt.headers||{}),'X-Admin-Token':token,'Content-Type':'application/json'};let r=await fetch(path,opt);let j=await r.json().catch(()=>({detail:r.statusText}));if(!r.ok)throw Error(j.detail||'Request failed');return j}
function login(){token=$('admin').value;sessionStorage.setItem('vcode_token',token);boot()}
async function boot(){try{await api('/api/apps');$('login').classList.add('hidden');$('appui').classList.remove('hidden');await loadProjects()}catch(e){alert(e.message)}}
function newProject(){let name=prompt('Tên project:');if(!name)return;let runtime=prompt('Runtime: python hoặc node','python');if(!['python','node'].includes(runtime))return alert('Runtime không hợp lệ');let entry=prompt('File chạy chính:',runtime==='python'?'main.py':'index.js');if(!entry)return;create(name,runtime,entry)}
async function create(name,runtime,entry){try{let p=await api('/api/apps',{method:'POST',body:JSON.stringify({name,runtime,entry})});alert('Project tạo thành công. Hãy lưu Agent Token: '+p.agent_token);await loadProjects();await openProject(p.id,p.agent_token)}catch(e){alert(e.message)}}
async function loadProjects(){let ps=await api('/api/apps');$('projects').innerHTML=ps.map(p=>`<div class="project"><div class="row"><div><b>${esc(p.name)}</b><div class="muted">${p.runtime} · ${p.entry} · ${p.running?'RUNNING':'STOPPED'}</div></div><button onclick="openProject('${p.id}')">Mở</button></div></div>`).join('')||'<p class="muted">Chưa có project.</p>'}
async function openProject(id,newToken){selected=id;$('agentToken').textContent=newToken||'Không thể xem lại token cũ. Token chỉ hiển thị khi tạo project.';$('editor').classList.remove('hidden');let ps=await api('/api/apps');let p=ps.find(x=>x.id===id);$('projectName').textContent=p.name;$('projectMeta').textContent=p.runtime+' · '+p.entry;$('health').textContent=location.origin+'/agent/'+id+'/health';$('restart').textContent=location.origin+'/agent/'+id+'/restart';if(newToken)$('agentToken').textContent=newToken;files=await api('/api/apps/'+id+'/files');$('fileSelect').innerHTML=files.map(f=>`<option>${esc(f.path)}</option>`).join('');currentFile=files[0]?.path||'';if(currentFile)$('fileSelect').value=currentFile;selectFile();await refresh();await refreshLogs()}
function selectFile(){currentFile=$('fileSelect').value;let f=files.find(x=>x.path===currentFile);$('source').value=f?.content||''}
async function save(){if(!selected)return;try{await api('/api/apps/'+selected+'/files',{method:'PUT',body:JSON.stringify({path:currentFile,content:$('source').value})});alert('Đã lưu');files=await api('/api/apps/'+selected+'/files')}catch(e){alert(e.message)}}
async function newFile(){let path=prompt('Tên file mới:');if(!path)return;try{await api('/api/apps/'+selected+'/files',{method:'PUT',body:JSON.stringify({path,content:''})});files=await api('/api/apps/'+selected+'/files');$('fileSelect').innerHTML=files.map(f=>`<option>${esc(f.path)}</option>`).join('');$('fileSelect').value=path;selectFile()}catch(e){alert(e.message)}}
async function renameCurrentFile(){if(!currentFile)return;let path=prompt('Tên mới cho file:',currentFile);if(!path||path===currentFile)return;try{await api('/api/apps/'+selected+'/files/rename',{method:'POST',body:JSON.stringify({old_path:currentFile,new_path:path})});files=await api('/api/apps/'+selected+'/files');$('fileSelect').innerHTML=files.map(f=>`<option>${esc(f.path)}</option>`).join('');$('fileSelect').value=path;currentFile=path;selectFile()}catch(e){alert(e.message)}}
async function action(a){try{await api('/api/apps/'+selected+'/'+a,{method:'POST'});await refresh();await refreshLogs();await loadProjects()}catch(e){alert(e.message)}}
async function refresh(){let s=await api('/api/apps/'+selected+'/status');$('state').textContent=s.running?'RUNNING':'STOPPED';$('state').className='status '+(s.running?'up':'down')}
async function refreshLogs(){let l=await api('/api/apps/'+selected+'/logs');$('logs').textContent=l.logs.join('\n')||'Chưa có log.';$('logs').scrollTop=$('logs').scrollHeight}
function copy(id){if(id==='agentToken'&&$('agentToken').textContent.startsWith('Không thể xem lại')){alert('Agent Token chỉ được hiển thị lúc tạo project.');return}navigator.clipboard.writeText($(id).textContent).then(()=>alert('Đã copy')).catch(()=>alert('Không copy được'))}
function esc(s){return String(s??'').replace(/[&<>"']/g,c=>({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]))}
if(token)boot();
setInterval(()=>{if(selected&&!$('editor').classList.contains('hidden')){refresh().catch(()=>{});refreshLogs().catch(()=>{})}},8000);
</script></body></html>"""

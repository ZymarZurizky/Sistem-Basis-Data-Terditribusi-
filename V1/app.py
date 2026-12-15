from concurrent.futures import ThreadPoolExecutor
from datetime import datetime
import json
import os
import threading
import time

from bson.objectid import ObjectId
from flask import (
    Flask,
    abort,
    flash,
    g,
    jsonify,
    redirect,
    render_template,
    request,
    session,
    url_for,
)
from pymongo import MongoClient
from pymongo.errors import PyMongoError

import config

app = Flask(__name__)
app.secret_key = config.SECRET_KEY

# Cache koneksi MongoClient per URI agar koneksi antar-node efisien
_MONGO_CLIENTS = {}

# Lock & cache untuk penyimpanan role perangkat (roles.json)
_ROLES_LOCK = threading.Lock()

# Cache & monitor background untuk status koneksi 7 node (diperbarui tiap 1 detik)
_STATUS_LOCK = threading.Lock()
_STATUS_CACHE = {
    "nodes": [],
    "connected_count": 0,
    "disconnected_count": len(config.NODES),
    "updated_at": "-",
}
_MONITOR_STARTED = False

# Collection internal MongoDB yang tidak ditampilkan di aplikasi
SYSTEM_COLLECTIONS = {"startup_log", "oplog.rs"}


def _default_roles():
    """Menyusun role awal: Tangerang (Zymar) = administrator, node lain = user."""
    roles = {}
    for name in config.NODES:
        roles[name] = (
            "administrator" if name == config.PRIMARY_ADMIN_NODE else "user"
        )
    return roles


def load_roles():
    """Membaca konfigurasi role setiap perangkat dari roles.json (membuat otomatis jika belum ada)."""
    defaults = _default_roles()
    with _ROLES_LOCK:
        if not os.path.exists(config.ROLES_FILE):
            _save_roles_unlocked(defaults)
            return dict(defaults)

        try:
            with open(config.ROLES_FILE, "r", encoding="utf-8") as f:
                saved = json.load(f)
        except (OSError, json.JSONDecodeError):
            saved = {}

        merged = dict(defaults)
        for name in config.NODES:
            role_val = saved.get(name)
            if role_val in config.ROLES:
                merged[name] = role_val

        # Pastikan Administrator utama (laptop Zymar) selalu berstatus administrator
        merged[config.PRIMARY_ADMIN_NODE] = "administrator"
        return merged


def _save_roles_unlocked(roles_map):
    """Menyimpan peta role ke roles.json secara atomic."""
    tmp_path = f"{config.ROLES_FILE}.tmp"
    with open(tmp_path, "w", encoding="utf-8") as f:
        json.dump(roles_map, f, indent=2, ensure_ascii=False)
    os.replace(tmp_path, config.ROLES_FILE)


def update_node_role(node_name, new_role):
    """Mengubah role suatu perangkat node dan menyimpannya secara permanen."""
    if node_name not in config.NODES:
        return False, "Node cabang tidak ditemukan."
    if new_role not in config.ROLES:
        return False, "Role tidak valid."
    if node_name == config.PRIMARY_ADMIN_NODE and new_role != "administrator":
        return (
            False,
            f"Perangkat {node_name} ({config.NODES[node_name]['pemilik']}) adalah Administrator utama dan tidak dapat diturunkan rolenya.",
        )

    roles = load_roles()
    with _ROLES_LOCK:
        roles[node_name] = new_role
        _save_roles_unlocked(roles)
    return True, ""


def get_permissions(role, is_own_node):
    """
    Menghitung hak akses (CRUD + Konektor) berdasarkan role dan kepemilikan database:
    - administrator : CRUD penuh di semua DB + halaman Konektor
    - admin         : CRUD penuh di DB sendiri; di DB lain hanya Read, Create, Update (tanpa Delete)
    - user          : CRUD penuh di DB sendiri; di DB lain hanya Read-Only
    - guest         : Read-Only di semua DB (sendiri maupun node lain)
    """
    if role == "administrator":
        return {
            "can_read": True,
            "can_create": True,
            "can_update": True,
            "can_delete": True,
            "can_manage_roles": True,
            "mode_label": "Akses Penuh (CRUD)",
        }

    if role == "admin":
        if is_own_node:
            return {
                "can_read": True,
                "can_create": True,
                "can_update": True,
                "can_delete": True,
                "can_manage_roles": False,
                "mode_label": "Akses Penuh (Database Sendiri)",
            }
        return {
            "can_read": True,
            "can_create": True,
            "can_update": True,
            "can_delete": False,
            "can_manage_roles": False,
            "mode_label": "Tambah, Ubah & Lihat (Tanpa Hapus)",
        }

    if role == "user":
        if is_own_node:
            return {
                "can_read": True,
                "can_create": True,
                "can_update": True,
                "can_delete": True,
                "can_manage_roles": False,
                "mode_label": "Akses Penuh (Database Sendiri)",
            }
        return {
            "can_read": True,
            "can_create": False,
            "can_update": False,
            "can_delete": False,
            "can_manage_roles": False,
            "mode_label": "Hanya Baca (Read-Only)",
        }

    # Guest: hanya bisa membaca seluruh database
    return {
        "can_read": True,
        "can_create": False,
        "can_update": False,
        "can_delete": False,
        "can_manage_roles": False,
        "mode_label": "Hanya Baca (Guest Read-Only)",
    }


def get_mongo_client(mongo_uri):
    """Mengambil atau membuat MongoClient dari cache berdasarkan URI node."""
    if mongo_uri not in _MONGO_CLIENTS:
        _MONGO_CLIENTS[mongo_uri] = MongoClient(
            mongo_uri,
            serverSelectionTimeoutMS=3000,
            connectTimeoutMS=3000,
        )
    return _MONGO_CLIENTS[mongo_uri]


def normalize_ip(raw_ip):
    """Menormalisasi alamat IP klien (termasuk IPv4-mapped IPv6 ::ffff:x.x.x.x)."""
    ip = (raw_ip or "").strip()
    if ip.startswith("::ffff:"):
        ip = ip[len("::ffff:") :]
    return ip


def normalize_col_key(name):
    """Menormalisasi nama collection agar pencocokan tidak peka huruf besar/kecil."""
    return str(name).lower().replace("_", "").replace(" ", "")


def is_system_collection(name):
    """Memeriksa apakah sebuah collection merupakan collection internal MongoDB."""
    return (
        name in SYSTEM_COLLECTIONS
        or name.startswith("system.")
        or name.startswith("replset.")
    )


def build_node_info(node_name):
    """Membangun dictionary informasi lengkap untuk satu node cabang."""
    node_cfg = config.NODES[node_name]
    return {
        "name": node_name,
        "pemilik": node_cfg["pemilik"],
        "nim": node_cfg["nim"],
        "kategori": node_cfg["kategori"],
        "host": node_cfg["host"],
        "db_name": node_cfg["db_name"],
        "mongo_uri": config.get_mongo_uri_for_host(node_cfg["host"]),
        "unique_collections": list(node_cfg["unique_collections"]),
    }


def resolve_client_node():
    """Mengidentifikasi perangkat pengunjung berdasarkan IP Address."""
    client_ip = normalize_ip(request.remote_addr)

    if client_ip in ("127.0.0.1", "::1"):
        node_name = config.NODE_NAME
    else:
        node_name = config.IP_TO_NODE.get(client_ip)

    if not node_name:
        return None, client_ip

    return build_node_info(node_name), client_ip


@app.before_request
def attach_node_connection():
    """Menyiapkan identitas klien, role, target database cabang, dan hak aksesnya."""
    if request.endpoint == "static":
        return

    client_node, client_ip = resolve_client_node()
    g.client_ip = client_ip
    g.client_node = client_node
    g.node = None  # Target database cabang yang sedang dibuka
    g.role = None
    g.is_own_node = False
    g.perms = get_permissions("guest", False)
    g.client = None
    g.db = None
    g.existing_collections = []
    g.col_map = {}
    g.core_collections = []
    g.unique_collections = []
    g.extra_collections = []
    g.allowed_collections = []
    g.db_error = None

    if not client_node:
        return

    # Baca role perangkat pengunjung dari roles.json
    roles_map = load_roles()
    g.role = roles_map.get(client_node["name"], "user")

    # Pilih target database cabang (default: cabang milik sendiri, bisa pindah via ?node=...)
    requested_node = request.args.get("node", "").strip()
    if requested_node == "self":
        session["target_node"] = client_node["name"]
    elif requested_node in config.NODES:
        session["target_node"] = requested_node

    target_name = session.get("target_node", client_node["name"])
    if target_name not in config.NODES:
        target_name = client_node["name"]
        session["target_node"] = target_name

    target_node = build_node_info(target_name)
    g.node = target_node
    g.is_own_node = target_node["name"] == client_node["name"]
    g.perms = get_permissions(g.role, g.is_own_node)

    # Endpoint API status & halaman Konektor tidak perlu ping database target lagi
    if request.endpoint in ("api_nodes_status", "konektor"):
        return

    g.client = get_mongo_client(target_node["mongo_uri"])
    g.db = g.client[target_node["db_name"]]

    base_collections = config.CORE_COLLECTIONS + target_node["unique_collections"]
    base_norm_set = {normalize_col_key(c) for c in base_collections}

    try:
        g.client.admin.command("ping")
        existing = [
            c for c in g.db.list_collection_names() if not is_system_collection(c)
        ]
        g.existing_collections = existing

        # Peta nama ternormalisasi -> nama asli collection di MongoDB (mis. anggota -> Anggota)
        for real_name in existing:
            g.col_map[normalize_col_key(real_name)] = real_name
            if normalize_col_key(real_name) not in base_norm_set:
                g.extra_collections.append(real_name)

        # Hanya tampilkan koleksi yang benar-benar ada di MongoDB (real-time)
        g.core_collections = [
            c for c in config.CORE_COLLECTIONS if normalize_col_key(c) in g.col_map
        ]
        g.unique_collections = [
            c
            for c in target_node["unique_collections"]
            if normalize_col_key(c) in g.col_map
        ]
        g.extra_collections.sort()
    except PyMongoError as err:
        g.db_error = (
            f"Gagal terhubung ke MongoDB Node {target_node['name']} ({target_node['host']}:{config.MONGO_PORT}). "
            f"Pastikan layanan MongoDB di komputer {target_node['pemilik']} aktif dengan bindIp 0.0.0.0. "
            f"Detail: {err}"
        )

    g.allowed_collections = (
        g.core_collections + g.unique_collections + g.extra_collections
    )


def resolve_real_collection(slug):
    """Memetakan nama route collection ke nama asli di MongoDB."""
    return g.col_map.get(normalize_col_key(slug), slug)


def find_document_by_id(col, raw_id):
    """Mencari dokumen berdasarkan _id baik bertipe ObjectId maupun string (seperti AG001/BK001)."""
    if not raw_id:
        return None, None

    if ObjectId.is_valid(raw_id):
        oid = ObjectId(raw_id)
        doc = col.find_one({"_id": oid})
        if doc:
            return doc, oid

    doc = col.find_one({"_id": raw_id})
    if doc:
        return doc, raw_id

    return None, None


@app.template_filter("label")
def format_label(text):
    """Mengubah nama field/collection snake_case menjadi teks rapi."""
    if text == "_id":
        return "ID"
    return str(text).replace("_", " ").title()


@app.template_filter("format_val")
def format_value(value):
    """Memformat nilai dokumen agar tipe datetime tampil rapi sebagai YYYY-MM-DD."""
    if isinstance(value, datetime):
        return value.strftime("%Y-%m-%d")
    if value in (None, ""):
        return ""
    return str(value)


@app.context_processor
def inject_node_context():
    """Menyediakan informasi node target, identitas perangkat klien, dan hak akses ke semua template."""
    client_node = getattr(g, "client_node", None)
    target_node = getattr(g, "node", None)
    if not client_node or not target_node:
        return {
            "node_name": "Tidak Terdaftar",
            "node_category": "-",
            "node_host": getattr(g, "client_ip", "-"),
            "node_owner": "-",
            "node_nim": "-",
            "db_name": "-",
            "my_node_name": "-",
            "my_owner": "-",
            "my_host": getattr(g, "client_ip", "-"),
            "my_role": "",
            "my_role_label": "-",
            "is_own_node": False,
            "perms": get_permissions("guest", False),
            "all_nodes": config.NODES,
            "sidebar_nodes": [],
            "core_collections": [],
            "unique_collections": [],
            "extra_collections": [],
            "is_authorized": False,
        }

    role = getattr(g, "role", "user")
    sidebar_nodes = get_all_nodes_status()["nodes"]
    return {
        "node_name": target_node["name"],
        "node_category": target_node["kategori"],
        "node_host": target_node["host"],
        "node_owner": target_node["pemilik"],
        "node_nim": target_node["nim"],
        "db_name": target_node["db_name"],
        "my_node_name": client_node["name"],
        "my_owner": client_node["pemilik"],
        "my_host": client_node["host"],
        "my_role": role,
        "my_role_label": config.ROLES[role]["label"],
        "is_own_node": getattr(g, "is_own_node", False),
        "perms": getattr(g, "perms", get_permissions(role, False)),
        "all_nodes": config.NODES,
        "sidebar_nodes": sidebar_nodes,
        "core_collections": getattr(g, "core_collections", []),
        "unique_collections": getattr(g, "unique_collections", []),
        "extra_collections": getattr(g, "extra_collections", []),
        "is_authorized": True,
    }


def get_enum_fields(collection_name):
    """Mengembalikan definisi ENUM field (jika ada) untuk suatu collection."""
    return config.ENUM_FIELDS.get(normalize_col_key(collection_name), {})


def resolve_enum_selection(options, current_value):
    """Mencocokkan nilai lama (mis. 'aktif' / 'nonaktif') ke opsi ENUM yang sesuai."""
    val = str(current_value or "").strip().lower()
    for opt in options:
        if val == opt.lower():
            return opt
    if val in ("nonaktif", "non-aktif", "non aktif", "diblokir", "blocked", "inactive"):
        for opt in options:
            if opt.lower() == "tidak aktif":
                return opt
    return options[0] if options else ""


def validate_enum_payload(collection_name, payload):
    """Memvalidasi agar field bertipe ENUM hanya menerima nilai yang diperbolehkan."""
    enum_map = get_enum_fields(collection_name)
    if not enum_map:
        return True, ""

    for field_name, value in list(payload.items()):
        field_key = field_name.lower()
        if field_key in enum_map:
            allowed = enum_map[field_key]
            if value not in allowed:
                daftar = "' atau '".join(allowed)
                return (
                    False,
                    f"Nilai '{format_label(field_name)}' pada koleksi {format_label(collection_name)} harus '{daftar}'.",
                )
    return True, ""


def get_collection_fields(real_col_name, slug, current_doc=None):
    """
    Mengambil daftar field secara otomatis dari dokumen yang ada di MongoDB.
    Jika collection masih kosong, menggunakan daftar field bawaan dari config.py.
    """
    fields = []
    try:
        if real_col_name in g.existing_collections:
            for doc in g.db[real_col_name].find().limit(100):
                for key in doc.keys():
                    if key != "_id" and key not in fields:
                        fields.append(key)
    except PyMongoError:
        pass

    if not fields:
        fields = list(
            config.DEFAULT_FIELDS.get(slug.lower(), ["nama", "keterangan"])
        )

    if current_doc:
        for key in current_doc.keys():
            if key != "_id" and key not in fields:
                fields.append(key)

    # Pastikan field ENUM (mis. status pada anggota) selalu muncul di form
    existing_lower = {f.lower() for f in fields}
    for enum_key in get_enum_fields(slug):
        if enum_key not in existing_lower:
            fields.append(enum_key)

    return fields


def parse_field_value(field_name, raw_value, existing_value=None):
    """Menjaga tipe data tanggal (datetime) dan angka (int) agar tetap konsisten di MongoDB."""
    val = raw_value.strip()
    if val == "":
        return ""

    if isinstance(existing_value, datetime) or "tanggal" in field_name.lower():
        try:
            return datetime.strptime(val, "%Y-%m-%d")
        except ValueError:
            pass

    if isinstance(existing_value, int) and not isinstance(existing_value, bool):
        try:
            return int(val)
        except ValueError:
            pass

    return val


def extract_form_payload(form_data, existing_doc=None):
    """Mengambil pasangan field dan nilai dari form HTML."""
    payload = {}
    existing_doc = existing_doc or {}

    for key, value in form_data.items():
        if key.startswith("field__"):
            field_name = key[len("field__") :].strip()
            if field_name and field_name != "_id":
                payload[field_name] = parse_field_value(
                    field_name, value, existing_doc.get(field_name)
                )

    extra_key = (
        form_data.get("extra_key", "")
        .strip()
        .lower()
        .replace(" ", "_")
        .replace(".", "_")
        .lstrip("$")
    )
    extra_value = form_data.get("extra_value", "").strip()
    if extra_key and extra_key != "_id":
        payload[extra_key] = parse_field_value(extra_key, extra_value)

    return payload


def render_unauthorized_ip():
    """Menampilkan halaman penolakan akses (403) untuk IP yang belum terdaftar."""
    return (
        render_template(
            "dashboard.html",
            active_menu="dashboard",
            unauthorized_ip=g.client_ip,
            access_denied_message=None,
            stats=[],
            total_dokumen=0,
            node_statuses=[],
            connected_count=0,
            disconnected_count=0,
            nodes_updated_at="-",
            db_error=None,
        ),
        403,
    )


def render_forbidden(message):
    """Menampilkan halaman 403 Forbidden saat role tidak memiliki izin pada aksi/halaman."""
    return (
        render_template(
            "dashboard.html",
            active_menu="dashboard",
            unauthorized_ip=None,
            access_denied_message=message,
            stats=[],
            total_dokumen=0,
            node_statuses=[],
            connected_count=0,
            disconnected_count=0,
            nodes_updated_at="-",
            db_error=None,
        ),
        403,
    )


def check_single_node_status(item):
    """Mengecek status koneksi, nama laptop (hostname), dan koleksi pada satu node."""
    node_name, info = item
    uri = config.get_mongo_uri_for_host(info["host"])
    status_client = None
    try:
        status_client = MongoClient(
            uri,
            serverSelectionTimeoutMS=800,
            connectTimeoutMS=800,
            socketTimeoutMS=800,
        )
        status_client.admin.command("ping")

        laptop = "-"
        try:
            host_info = status_client.admin.command("hostInfo")
            laptop = host_info.get("system", {}).get("hostname") or "-"
        except PyMongoError:
            laptop = "-"

        cols = [
            c
            for c in status_client[info["db_name"]].list_collection_names()
            if not is_system_collection(c)
        ]
        cols.sort()

        return {
            "name": node_name,
            "kategori": info["kategori"],
            "pemilik": info["pemilik"],
            "nim": info["nim"],
            "host": info["host"],
            "laptop": laptop,
            "collections": cols,
            "connected": True,
        }
    except PyMongoError:
        return {
            "name": node_name,
            "kategori": info["kategori"],
            "pemilik": info["pemilik"],
            "nim": info["nim"],
            "host": info["host"],
            "laptop": "-",
            "collections": list(info["unique_collections"]),
            "connected": False,
        }
    finally:
        if status_client is not None:
            status_client.close()


def refresh_nodes_status_once():
    """Memperbarui cache status seluruh 7 node cabang secara paralel."""
    with ThreadPoolExecutor(max_workers=len(config.NODES)) as executor:
        results = list(executor.map(check_single_node_status, config.NODES.items()))

    results.sort(key=lambda item: (not item["connected"], item["name"]))
    connected_count = sum(1 for n in results if n["connected"])
    disconnected_count = len(results) - connected_count

    with _STATUS_LOCK:
        _STATUS_CACHE["nodes"] = results
        _STATUS_CACHE["connected_count"] = connected_count
        _STATUS_CACHE["disconnected_count"] = disconnected_count
        _STATUS_CACHE["updated_at"] = datetime.now().strftime("%H:%M:%S")


def _status_monitor_loop():
    """Loop background daemon untuk memeriksa status 7 node tepat setiap 1 detik."""
    while True:
        started = time.monotonic()
        try:
            refresh_nodes_status_once()
        except Exception:
            pass
        sisa = 1.0 - (time.monotonic() - started)
        time.sleep(sisa if sisa > 0.1 else 0.1)


def get_all_nodes_status():
    """Mengembalikan snapshot status 7 node terbaru lengkap dengan role terkini."""
    global _MONITOR_STARTED
    need_init = False

    with _STATUS_LOCK:
        if not _MONITOR_STARTED:
            _MONITOR_STARTED = True
            need_init = True

    if need_init:
        refresh_nodes_status_once()
        monitor_thread = threading.Thread(target=_status_monitor_loop, daemon=True)
        monitor_thread.start()

    roles_map = load_roles()
    with _STATUS_LOCK:
        nodes_copy = []
        for item in _STATUS_CACHE["nodes"]:
            node_copy = dict(item)
            role_key = roles_map.get(item["name"], "user")
            node_copy["role"] = role_key
            node_copy["role_label"] = config.ROLES[role_key]["label"]
            nodes_copy.append(node_copy)

        return {
            "nodes": nodes_copy,
            "connected_count": _STATUS_CACHE["connected_count"],
            "disconnected_count": _STATUS_CACHE["disconnected_count"],
            "updated_at": _STATUS_CACHE["updated_at"],
        }


@app.route("/api/nodes-status")
def api_nodes_status():
    """Endpoint JSON realtime untuk auto-refresh tabel Status Koneksi Node Cabang tiap detik."""
    if not g.client_node:
        return jsonify({"error": "IP belum terdaftar"}), 403

    snapshot = get_all_nodes_status()
    snapshot["my_node"] = g.client_node["name"]
    snapshot["viewing_node"] = g.node["name"]
    snapshot["my_role"] = g.role
    snapshot["my_role_label"] = config.ROLES[g.role]["label"]
    return jsonify(snapshot)


@app.route("/konektor", methods=["GET", "POST"])
def konektor():
    """Halaman khusus Administrator (Zymar) untuk mengatur role setiap perangkat node."""
    if not g.client_node:
        return render_unauthorized_ip()

    if not g.perms["can_manage_roles"]:
        return render_forbidden(
            "Halaman Konektor hanya dapat diakses oleh Administrator."
        )

    if request.method == "POST":
        target_node_name = request.form.get("node_name", "").strip()
        new_role = request.form.get("role", "").strip()
        ok, err_msg = update_node_role(target_node_name, new_role)
        if ok:
            pemilik = config.NODES[target_node_name]["pemilik"]
            role_label = config.ROLES[new_role]["label"]
            flash(
                f"Role perangkat {target_node_name} ({pemilik}) berhasil diubah menjadi {role_label}.",
                "success",
            )
        else:
            flash(err_msg, "error")
        return redirect(url_for("konektor"))

    status_snapshot = get_all_nodes_status()
    status_by_name = {n["name"]: n for n in status_snapshot["nodes"]}
    roles_map = load_roles()

    devices = []
    for name, info in config.NODES.items():
        live = status_by_name.get(name, {})
        role_key = roles_map.get(name, "user")
        devices.append(
            {
                "name": name,
                "kategori": info["kategori"],
                "pemilik": info["pemilik"],
                "nim": info["nim"],
                "host": info["host"],
                "laptop": live.get("laptop", "-"),
                "connected": live.get("connected", False),
                "role": role_key,
                "role_label": config.ROLES[role_key]["label"],
                "is_primary_admin": name == config.PRIMARY_ADMIN_NODE,
            }
        )

    return render_template(
        "konektor.html",
        active_menu="konektor",
        devices=devices,
        roles_config=config.ROLES,
    )


@app.route("/")
def dashboard():
    """Halaman dashboard: menampilkan informasi node target, jumlah dokumen, dan status seluruh node."""
    if not g.client_node:
        return render_unauthorized_ip()

    stats = []
    total_dokumen = 0
    db_error = g.db_error

    for col_slug in g.allowed_collections:
        real_name = resolve_real_collection(col_slug)
        if col_slug in config.CORE_COLLECTIONS:
            jenis = "Inti"
        elif col_slug in g.node["unique_collections"]:
            jenis = "Khusus Node"
        else:
            jenis = "Tambahan DB"

        jumlah = 0
        if not db_error and real_name in g.existing_collections:
            try:
                jumlah = g.db[real_name].count_documents({})
            except PyMongoError as err:
                db_error = f"Gagal membaca jumlah dokumen: {err}"

        total_dokumen += jumlah
        stats.append(
            {
                "slug": col_slug,
                "real_name": real_name,
                "jenis": jenis,
                "count": jumlah,
            }
        )

    status_snapshot = get_all_nodes_status()

    return render_template(
        "dashboard.html",
        active_menu="dashboard",
        unauthorized_ip=None,
        access_denied_message=None,
        stats=stats,
        total_dokumen=total_dokumen,
        node_statuses=status_snapshot["nodes"],
        connected_count=status_snapshot["connected_count"],
        disconnected_count=status_snapshot["disconnected_count"],
        nodes_updated_at=status_snapshot["updated_at"],
        db_error=db_error,
    )


@app.route("/<collection>", methods=["GET", "POST"])
def manage_collection(collection):
    """
    Satu route generik untuk seluruh operasi CRUD (Lihat, Tambah, Edit, Hapus)
    pada setiap collection, dengan penegakan hak akses per role & kepemilikan node.
    """
    if not g.client_node:
        return render_unauthorized_ip()

    if collection not in g.allowed_collections:
        abort(404)

    real_name = resolve_real_collection(collection)
    col = g.db[real_name]

    if collection in config.CORE_COLLECTIONS:
        jenis_koleksi = "Inti"
    elif collection in g.node["unique_collections"]:
        jenis_koleksi = "Khusus Node"
    else:
        jenis_koleksi = "Tambahan DB"

    # --- PROSES AKSI POST (TAMBAH, EDIT, HAPUS) DENGAN CEK HAK AKSES ---
    if request.method == "POST":
        action = request.form.get("action", "")
        doc_id = request.form.get("id", "")

        if action == "tambah" and not g.perms["can_create"]:
            return render_forbidden(
                f"Role {config.ROLES[g.role]['label']} tidak memiliki izin menambah data pada database Node {g.node['name']}."
            )
        if action == "edit" and not g.perms["can_update"]:
            return render_forbidden(
                f"Role {config.ROLES[g.role]['label']} tidak memiliki izin mengubah data pada database Node {g.node['name']}."
            )
        if action == "hapus" and not g.perms["can_delete"]:
            return render_forbidden(
                f"Role {config.ROLES[g.role]['label']} tidak memiliki izin menghapus data pada database Node {g.node['name']}."
            )

        try:
            if action == "tambah":
                payload = extract_form_payload(request.form)
                if not any(v != "" for v in payload.values()):
                    flash("Minimal satu field harus diisi.", "error")
                    return redirect(
                        url_for("manage_collection", collection=collection, action="tambah")
                    )
                enum_ok, enum_err = validate_enum_payload(collection, payload)
                if not enum_ok:
                    flash(enum_err, "error")
                    return redirect(
                        url_for("manage_collection", collection=collection, action="tambah")
                    )
                col.insert_one(payload)
                flash(
                    f"Data baru berhasil ditambahkan ke koleksi {format_label(real_name)} (Node {g.node['name']}).",
                    "success",
                )

            elif action == "edit":
                existing_doc, resolved_id = find_document_by_id(col, doc_id)
                if not existing_doc:
                    flash("Dokumen tidak ditemukan atau ID tidak valid.", "error")
                    return redirect(url_for("manage_collection", collection=collection))

                payload = extract_form_payload(request.form, existing_doc=existing_doc)
                if not any(v != "" for v in payload.values()):
                    flash("Minimal satu field harus diisi.", "error")
                    return redirect(
                        url_for(
                            "manage_collection",
                            collection=collection,
                            action="edit",
                            id=doc_id,
                        )
                    )
                enum_ok, enum_err = validate_enum_payload(collection, payload)
                if not enum_ok:
                    flash(enum_err, "error")
                    return redirect(
                        url_for(
                            "manage_collection",
                            collection=collection,
                            action="edit",
                            id=doc_id,
                        )
                    )
                col.replace_one({"_id": resolved_id}, payload)
                flash(
                    f"Data pada koleksi {format_label(real_name)} (Node {g.node['name']}) berhasil diperbarui.",
                    "success",
                )

            elif action == "hapus":
                existing_doc, resolved_id = find_document_by_id(col, doc_id)
                if not existing_doc:
                    flash("Dokumen tidak ditemukan atau ID tidak valid.", "error")
                    return redirect(url_for("manage_collection", collection=collection))

                col.delete_one({"_id": resolved_id})
                flash(
                    f"Data pada koleksi {format_label(real_name)} (Node {g.node['name']}) berhasil dihapus.",
                    "success",
                )

            else:
                flash("Aksi tidak dikenali.", "error")

        except PyMongoError as err:
            flash(f"Terjadi kesalahan database: {err}", "error")

        return redirect(url_for("manage_collection", collection=collection))

    # --- PROSES TAMPILAN GET (LIHAT, FORM TAMBAH, FORM EDIT) ---
    action = request.args.get("action", "lihat")

    if action == "tambah":
        if not g.perms["can_create"]:
            return render_forbidden(
                f"Role {config.ROLES[g.role]['label']} tidak memiliki izin menambah data pada database Node {g.node['name']}."
            )
        fields = get_collection_fields(real_name, collection)
        enum_fields = get_enum_fields(collection)
        enum_selected = {
            f: resolve_enum_selection(enum_fields[f.lower()], "")
            for f in fields
            if f.lower() in enum_fields
        }
        return render_template(
            "form.html",
            active_menu=collection,
            collection=collection,
            real_name=real_name,
            jenis_koleksi=jenis_koleksi,
            mode="tambah",
            fields=fields,
            enum_fields=enum_fields,
            enum_selected=enum_selected,
            doc={},
            doc_id="",
        )

    if action == "edit":
        if not g.perms["can_update"]:
            return render_forbidden(
                f"Role {config.ROLES[g.role]['label']} tidak memiliki izin mengubah data pada database Node {g.node['name']}."
            )
        doc_id = request.args.get("id", "")
        try:
            doc, _ = find_document_by_id(col, doc_id)
        except PyMongoError as err:
            flash(f"Gagal membaca dokumen dari database: {err}", "error")
            return redirect(url_for("manage_collection", collection=collection))

        if not doc:
            flash("Dokumen tidak ditemukan.", "error")
            return redirect(url_for("manage_collection", collection=collection))

        fields = get_collection_fields(real_name, collection, current_doc=doc)
        enum_fields = get_enum_fields(collection)
        enum_selected = {
            f: resolve_enum_selection(enum_fields[f.lower()], doc.get(f, ""))
            for f in fields
            if f.lower() in enum_fields
        }
        return render_template(
            "form.html",
            active_menu=collection,
            collection=collection,
            real_name=real_name,
            jenis_koleksi=jenis_koleksi,
            mode="edit",
            fields=fields,
            enum_fields=enum_fields,
            enum_selected=enum_selected,
            doc=doc,
            doc_id=str(doc["_id"]),
        )

    # Tampilan default: daftar dokumen pada collection
    documents = []
    columns = []
    db_error = g.db_error

    if not db_error and real_name in g.existing_collections:
        try:
            documents = list(col.find().sort("_id", -1))
            has_custom_id = any(
                not isinstance(doc.get("_id"), ObjectId) for doc in documents
            )
            if has_custom_id:
                columns.append("_id")

            for doc in documents:
                for key in doc.keys():
                    if key != "_id" and key not in columns:
                        columns.append(key)
        except PyMongoError as err:
            db_error = f"Gagal memuat data dari MongoDB: {err}"

    return render_template(
        "list.html",
        active_menu=collection,
        collection=collection,
        real_name=real_name,
        jenis_koleksi=jenis_koleksi,
        documents=documents,
        columns=columns,
        db_error=db_error,
    )


if __name__ == "__main__":
    app.run(host=config.HOST, port=config.PORT, debug=True, threaded=True)

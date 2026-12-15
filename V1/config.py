import os

# ============================================================================
# KONFIGURASI 7 NODE CABANG PERPUSTAKAANQTA
# Setiap IP klien yang mengakses web ini otomatis diarahkan ke Node Cabang
# dan database MongoDB pada laptop/IP mereka masing-masing.
# ============================================================================

# Node default saat diakses langsung dari localhost (127.0.0.1 / ::1)
NODE_NAME = os.getenv("NODE_NAME", "Tangerang")
PRIMARY_ADMIN_NODE = "Tangerang"  # Laptop Zymar adalah Administrator utama
ROLES_FILE = os.path.join(os.path.dirname(os.path.abspath(__file__)), "roles.json")
MONGO_PORT = int(os.getenv("MONGO_PORT", "27017"))
MONGO_URI_OPTIONS = "directConnection=true&tls=false"

# Daftar role dan deskripsi hak aksesnya
ROLES = {
    "administrator": {
        "label": "Administrator",
        "deskripsi": "Akses penuh CRUD ke semua database cabang serta dapat mengelola role di halaman Konektor.",
    },
    "admin": {
        "label": "Admin",
        "deskripsi": "CRUD penuh di database sendiri; di database cabang lain dapat melihat, menambah, dan mengubah (tanpa hapus).",
    },
    "user": {
        "label": "User (Cabang)",
        "deskripsi": "CRUD penuh di database sendiri; di database cabang lain hanya dapat melihat (Read-Only).",
    },
    "guest": {
        "label": "Guest",
        "deskripsi": "Hanya dapat melihat (Read-Only) seluruh database cabang tanpa izin tambah, ubah, atau hapus.",
    },
}

# 5 collection inti yang tersedia di seluruh node cabang
CORE_COLLECTIONS = [
    "anggota",
    "petugas",
    "peminjaman",
    "pengembalian",
    "denda",
]

# Pemetaan 7 node cabang sesuai tabel IP LAN (kabel RJ45 ke Switch)
NODES = {
    "Bekasi": {
        "pemilik": "Zacky Innova",
        "nim": "20230801246",
        "kategori": "Katalog",
        "host": "192.168.10.10",
        "db_name": "local",
        "unique_collections": ["penulis", "penerbit"],
    },
    "Tangerang": {
        "pemilik": "Zymar Zurizky",
        "nim": "20230801398",
        "kategori": "Keanggotaan",
        "host": "192.168.10.80",
        "db_name": "local",
        "unique_collections": ["kartu_anggota", "blacklist"],
    },
    "Semarang": {
        "pemilik": "Irfan Zidny Maulana",
        "nim": "20230801335",
        "kategori": "Keuangan dan Reservasi",
        "host": "192.168.10.70",
        "db_name": "local",
        "unique_collections": ["pembayaran", "reservasi"],
    },
    "Jakarta": {
        "pemilik": "Ridwan Ramadhan",
        "nim": "20230801210",
        "kategori": "Sirkulasi",
        "host": "192.168.10.60",
        "db_name": "local",
        "unique_collections": ["perpanjangan", "jatuh_tempo"],
    },
    "Surabaya": {
        "pemilik": "Valentino Wijaya",
        "nim": "20230801142",
        "kategori": "Operasional & Log",
        "host": "192.168.10.20",
        "db_name": "local",
        "unique_collections": ["log_aktivitas", "jadwal_petugas"],
    },
    "Sukabumi": {
        "pemilik": "Hania Ayu Karin",
        "nim": "20230801311",
        "kategori": "Pengadaan",
        "host": "192.168.10.40",
        "db_name": "local",
        "unique_collections": ["supplier", "purchase_order"],
    },
    "Bandung": {
        "pemilik": "Ragil Raditya",
        "nim": "20230801253",
        "kategori": "Digital Interaksi",
        "host": "192.168.10.30",
        "db_name": "local",
        "unique_collections": ["jurnal", "skripsi"],
    },
}

# Pilihan tetap (ENUM) untuk field tertentu per collection (berlaku di seluruh cabang)
ENUM_FIELDS = {
    "anggota": {
        "status": ["Aktif", "Tidak Aktif"],
    },
}

# Field bawaan (cadangan hanya jika collection belum punya dokumen sama sekali)
DEFAULT_FIELDS = {
    # Collection inti
    "anggota": ["nama", "email", "telepon", "alamat", "status"],
    "petugas": ["nama", "nip", "jabatan", "shift"],
    "peminjaman": ["nama_anggota", "judul_buku", "tanggal_pinjam", "tanggal_kembali", "status"],
    "pengembalian": ["id_peminjaman", "tanggal_dikembalikan", "kondisi_buku", "petugas"],
    "denda": ["nama_anggota", "jumlah", "alasan", "status_bayar"],
    # Collection unik per node
    "penulis": ["nama", "negara", "biografi_singkat"],
    "penerbit": ["nama_penerbit", "kota", "telepon", "email"],
    "kartu_anggota": ["id_kartu", "id_anggota", "nomor_kartu", "tanggal_terbit", "tanggal_kadaluarsa", "status"],
    "blacklist": ["id_blacklist", "id_anggota", "alasan", "tanggal_mulai", "tanggal_selesai", "id_petugas"],
    "pembayaran": ["nama_anggota", "jenis_pembayaran", "nominal", "tanggal_bayar", "metode"],
    "reservasi": ["nama_anggota", "judul_buku", "tanggal_reservasi", "status"],
    "perpanjangan": ["id_peminjaman", "nama_anggota", "tanggal_baru", "status"],
    "jatuh_tempo": ["id_peminjaman", "nama_anggota", "judul_buku", "tanggal_jatuh_tempo", "status"],
    "log_aktivitas": ["petugas", "aktivitas", "waktu", "keterangan"],
    "jadwal_petugas": ["nama_petugas", "hari", "shift", "lokasi_tugas"],
    "supplier": ["nama_supplier", "kontak", "alamat", "kategori_buku"],
    "purchase_order": ["nomor_po", "nama_supplier", "judul_buku", "jumlah", "total_harga", "status"],
    "jurnal": ["id_jurnal", "judul", "penulis", "penerbit", "issn", "tahun", "url_file"],
    "skripsi": ["id_skripsi", "judul", "penulis", "nim", "program_studi", "dosen_pembimbing", "tahun", "url_file"],
}

# Validasi node default
if NODE_NAME not in NODES:
    daftar_node = ", ".join(NODES.keys())
    raise ValueError(f"NODE_NAME '{NODE_NAME}' tidak valid. Pilihan: {daftar_node}")

# Peta balik IP -> nama node untuk routing otomatis per IP klien
IP_TO_NODE = {info["host"]: name for name, info in NODES.items()}

# Nilai default untuk kompatibilitas konfigurasi node lokal
ACTIVE_NODE = NODES[NODE_NAME]
NODE_CATEGORY = ACTIVE_NODE["kategori"]
MONGO_URI = os.getenv(
    "MONGO_URI",
    f"mongodb://{ACTIVE_NODE['host']}:{MONGO_PORT}/?{MONGO_URI_OPTIONS}",
)
DB_NAME = os.getenv("DB_NAME", ACTIVE_NODE["db_name"])


def get_mongo_uri_for_host(host):
    """Membangun URI koneksi MongoDB untuk IP node tertentu."""
    return f"mongodb://{host}:{MONGO_PORT}/?{MONGO_URI_OPTIONS}"


# Konfigurasi server Flask (0.0.0.0 agar dapat diakses 7 komputer via Switch/RJ45)
SECRET_KEY = os.getenv("SECRET_KEY", "perpustakaanqta-rahasia-lokal")
HOST = os.getenv("HOST", "0.0.0.0")
PORT = int(os.getenv("PORT", "5001"))

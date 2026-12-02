# Informasi Dataset Mentah

File dataset mentah (`2019-Oct.csv`, `2019-Nov.csv`) dan subset streaming (`event_cosmetics.jsonl`) tidak ikut disimpan di repositori Git karena ukurannya besar (diabaikan melalui `.gitignore`). Sementara itu, hasil agregasi berukuran kecil di `data/output/*.csv` tetap disertakan di repositori agar grafik dapat direproduksi langsung.

## Identitas & Atribusi Dataset

| Atribut | Keterangan |
|---|---|
| Nama Dataset | eCommerce Events History in Cosmetics Shop |
| Sumber Kaggle | https://www.kaggle.com/datasets/mkechinov/ecommerce-events-history-in-cosmetics-shop |
| Atribusi | Open CDP Project / [REES46 Marketing Platform](https://rees46.com/) (Michael Kechinov) |
| Lisensi | `Data files © Original Authors` — gratis digunakan untuk edukasi & penelitian dengan syarat mencantumkan tautan halaman Kaggle dan REES46 Marketing Platform |
| Tanggal Unduh | 30 November 2026 |
| Periode Data | 1 Oktober 2019 – 30 November 2019 (UTC) |

## Volume Resmi & Struktur File

| File | Ukuran | Jumlah Baris (tanpa header) |
|---|---|---|
| `data/2019-Oct.csv` | ~482,54 MB | 4.102.283 |
| `data/2019-Nov.csv` | ~545,84 MB | 4.635.837 |
| **Total** | **~1,03 GB** | **8.738.120** |

### Skema 9 Kolom

| Kolom | Tipe | Deskripsi |
|---|---|---|
| `event_time` | String (`UTC`) | Waktu terjadinya event (format `yyyy-MM-dd HH:mm:ss UTC`) |
| `event_type` | String | Jenis interaksi: `view`, `cart`, `remove_from_cart`, atau `purchase` |
| `product_id` | Long | ID numerik unik produk |
| `category_id` | Long | ID kategori produk (19 digit, 0% null) |
| `category_code` | String | Taksonomi kategori bertingkat (opsional, banyak kosong) |
| `brand` | String | Nama merek produk (opsional) |
| `price` | Double | Harga produk dalam USD |
| `user_id` | Long | ID pengguna anonim |
| `user_session` | String | UUID sesi belanja anonim |

## Privasi & Anonimitas

Dataset ini sudah dianonimkan oleh penyedia data (REES46 / Open CDP). Identitas pengguna hanya direpresentasikan oleh `user_id` numerik dan `user_session` berupa UUID acak, tanpa memuat informasi identitas pribadi (PII) seperti nama, alamat email, nomor telepon, maupun alamat rumah.

## Cara Menyiapkan Data

1. Unduh file `2019-Oct.csv` dan `2019-Nov.csv` dari tautan Kaggle di atas.
2. Letakkan kedua file langsung di dalam folder `data/`:
   - `data/2019-Oct.csv`
   - `data/2019-Nov.csv`
3. File `data/event_cosmetics.jsonl` akan dibuat otomatis oleh `jobs/producer_kafka.py` dari `data/2019-Nov.csv` saat jalur streaming dijalankan.

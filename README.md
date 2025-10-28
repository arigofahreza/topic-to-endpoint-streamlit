# Kafka Topic to File Streamlit App

[![Python](https://img.shields.io/badge/Python-3.10+-blue.svg)](https://www.python.org/downloads/)
[![Streamlit](https://img.shields.io/badge/Streamlit-1.39.0-red.svg)](https://streamlit.io/)
[![License](https://img.shields.io/badge/License-MIT-green.svg)](LICENSE)

Aplikasi Streamlit interaktif untuk mengambil data dari **Kafka Confluent topics** dan menyimpannya ke **MinIO** dalam format **CSV atau Parquet**, serta menyediakan interface untuk melakukan query terhadap data yang telah disimpan.

![App Screenshot](docs/images/app-overview.png)

## 🚀 Fitur Utama

### 🧩 Configuration Page
- **Koneksi Kafka**: Konfigurasi koneksi ke Kafka Confluent dengan support untuk SASL authentication
- **Test Connection**: Validasi koneksi Kafka dan MinIO
- **Topic Selection**: Pilih topic yang akan diproses dari daftar topic yang tersedia
- **Consumption Options**: 
  - Berdasarkan jumlah message
  - Berdasarkan rentang tanggal
  - Consume semua message (dengan safety limit)
- **Output Configuration**: Pilih format output (CSV/Parquet) dan custom filename

### 🔍 Query & Explore Page  
- **File Browser**: Jelajahi file yang tersimpan di MinIO
- **SQL Interface**: Execute SQL queries terhadap data Parquet menggunakan DuckDB
- **Data Analysis**: Analisis distribusi data, statistik dasar
- **Export Results**: Export hasil query dalam format CSV, JSON, atau Excel
- **Query History**: Simpan dan gunakan kembali query sebelumnya

## 📋 Prasyarat

- Python 3.10 atau lebih tinggi
- Akses ke Kafka Confluent cluster
- MinIO server (atau S3-compatible storage)

## 🛠️ Instalasi

### 1. Clone Repository

```bash
git clone <repository-url>
cd topic-to-file-streamlit
```

### 2. Buat Virtual Environment

```bash
python -m venv venv

# Windows
venv\Scripts\activate

# macOS/Linux
source venv/bin/activate
```

### 3. Install Dependencies

```bash
pip install -r requirements.txt
```

### 4. Konfigurasi Environment

Copy file `.env.template` menjadi `.env` dan isi dengan konfigurasi Anda:

```bash
cp .env.template .env
```

Edit file `.env`:

```env
# Kafka Configuration
KAFKA_BOOTSTRAP_SERVERS=your-kafka-server:9092
KAFKA_SECURITY_PROTOCOL=SASL_SSL
KAFKA_SASL_MECHANISM=PLAIN
KAFKA_SASL_USERNAME=your-username
KAFKA_SASL_PASSWORD=your-password

# MinIO Configuration
MINIO_ENDPOINT=localhost:9000
MINIO_ACCESS_KEY=minioadmin
MINIO_SECRET_KEY=minioadmin
MINIO_BUCKET_NAME=kafka-data
MINIO_SECURE=False

# App Configuration
TEMP_DIR=./temp
DEFAULT_OUTPUT_FORMAT=parquet
```

## 🚀 Menjalankan Aplikasi

```bash
streamlit run main.py
```

Aplikasi akan terbuka di browser pada `http://localhost:8501`

## 📖 Cara Penggunaan

### Configuration Page

1. **Setup Kafka Connection**:
   - Masukkan bootstrap servers
   - Pilih security protocol (PLAINTEXT, SASL_SSL, dll.)
   - Isi credentials jika menggunakan SASL
   - Klik "Test Kafka Connection"

2. **Setup MinIO Connection**:
   - Masukkan endpoint MinIO
   - Isi access key dan secret key
   - Tentukan bucket name
   - Klik "Test MinIO Connection"

3. **Process Data**:
   - Pilih topic dari dropdown
   - Pilih metode consumption
   - Tentukan format output
   - Klik "Start Processing"

### Query & Explore Page

1. **Load File**:
   - Pilih file dari daftar yang tersedia
   - Klik "Load File for Querying"

2. **Execute Queries**:
   - Gunakan quick queries atau tulis custom SQL
   - Klik "Execute Query"
   - View dan export results

3. **Analyze Data**:
   - Lihat table overview
   - Gunakan "Analyze Data" untuk insights
   - Export hasil dalam berbagai format

## 🏗️ Struktur Project

```
topic-to-file-streamlit/
├── main.py                    # Entry point aplikasi
├── requirements.txt           # Python dependencies
├── .env.template             # Template konfigurasi
├── README.md                 # Dokumentasi
├── config/
│   ├── __init__.py
│   └── config.py             # Konfigurasi aplikasi
├── src/
│   ├── __init__.py
│   ├── pages/
│   │   ├── __init__.py
│   │   ├── configuration.py  # Halaman konfigurasi
│   │   └── query.py          # Halaman query
│   └── utils/
│       ├── __init__.py
│       ├── kafka_utils.py    # Utility Kafka
│       ├── minio_utils.py    # Utility MinIO
│       ├── data_processor.py # Processing data
│       └── query_engine.py   # Query engine DuckDB
└── temp/                     # Direktori temporary
```

## 🔧 Konfigurasi

### Kafka Configuration

| Parameter | Deskripsi | Default |
|-----------|-----------|---------|
| `KAFKA_BOOTSTRAP_SERVERS` | Alamat Kafka brokers | `localhost:9092` |
| `KAFKA_SECURITY_PROTOCOL` | Protocol keamanan | `PLAINTEXT` |
| `KAFKA_SASL_MECHANISM` | Mekanisme SASL | `PLAIN` |
| `KAFKA_SASL_USERNAME` | Username SASL | - |
| `KAFKA_SASL_PASSWORD` | Password SASL | - |

### MinIO Configuration

| Parameter | Deskripsi | Default |
|-----------|-----------|---------|
| `MINIO_ENDPOINT` | Endpoint MinIO server | `localhost:9000` |
| `MINIO_ACCESS_KEY` | Access key | `minioadmin` |
| `MINIO_SECRET_KEY` | Secret key | `minioadmin` |
| `MINIO_BUCKET_NAME` | Nama bucket | `kafka-data` |
| `MINIO_SECURE` | Gunakan HTTPS | `False` |

## 📊 Format Data Output

### CSV Format
- UTF-8 encoding
- Comma-separated values
- Header row included
- Timestamp formatted as ISO string

### Parquet Format  
- Compressed dengan Snappy (default)
- Schema preservation
- Optimized untuk analytics
- Compatible dengan tools seperti Pandas, DuckDB, Spark

## 🔍 SQL Query Examples

```sql
-- Basic data exploration
SELECT * FROM data LIMIT 10;

-- Count messages by topic
SELECT topic, COUNT(*) as message_count 
FROM data 
GROUP BY topic;

-- Messages within date range
SELECT * FROM data 
WHERE timestamp_formatted BETWEEN '2024-01-01' AND '2024-01-31'
ORDER BY timestamp_formatted DESC;

-- Analyze message distribution by partition
SELECT partition, COUNT(*) as count, 
       AVG(CAST(offset AS FLOAT)) as avg_offset
FROM data 
GROUP BY partition;

-- Search for specific content in messages
SELECT * FROM data 
WHERE value LIKE '%error%' 
   OR value LIKE '%exception%';
```

## 🛡️ Security & Best Practices

### Keamanan Kredensial
- Jangan commit file `.env` ke repository
- Gunakan environment variables di production
- Rotate credentials secara berkala

### Performance Tips
- Gunakan LIMIT pada query besar
- Index partisi untuk query yang sering digunakan
- Monitor resource usage saat processing data besar

### Data Management
- Regular cleanup file temporary
- Set retention policy untuk data lama
- Backup konfigurasi penting

## 🔧 Troubleshooting

### Common Issues

**1. Kafka Connection Failed**
```
Error: Connection failed: Unable to connect to broker
```
**Solution**: 
- Periksa network connectivity
- Validasi credentials
- Cek firewall settings

**2. MinIO Upload Failed**
```
Error: Upload failed: Access denied
```
**Solution**:
- Periksa access key/secret key
- Validasi bucket permissions
- Ensure bucket exists

**3. Query Execution Error**
```
Error: Query execution error: table not found
```
**Solution**:
- Load file terlebih dahulu
- Periksa format file (harus Parquet)
- Restart query engine

### Performance Issues

**Large File Processing**:
- Reduce message count per batch
- Increase memory allocation
- Use streaming processing

**Slow Queries**:
- Add WHERE clauses untuk filter data
- Use LIMIT untuk hasil besar
- Optimize query structure

## 🤝 Contributing

1. Fork repository
2. Create feature branch (`git checkout -b feature/AmazingFeature`)
3. Commit changes (`git commit -m 'Add some AmazingFeature'`)
4. Push to branch (`git push origin feature/AmazingFeature`)
5. Open Pull Request

## 📄 License

Project ini dilisensikan di bawah MIT License - lihat file [LICENSE](LICENSE) untuk detail.

## 🙏 Acknowledgments

- [Streamlit](https://streamlit.io/) untuk framework UI yang powerful
- [Confluent Kafka](https://github.com/confluentinc/confluent-kafka-python) untuk Kafka client
- [DuckDB](https://duckdb.org/) untuk SQL analytics engine
- [MinIO](https://min.io/) untuk object storage
- [Apache Parquet](https://parquet.apache.org/) untuk format data analytics

## 📞 Support

Jika Anda memiliki pertanyaan atau memerlukan bantuan:
- Buat issue di GitHub repository
- Check documentation di wiki
- Contact maintainer

---

**Made with ❤️ using Streamlit**
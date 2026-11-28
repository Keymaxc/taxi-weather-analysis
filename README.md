# NYC Taxi dan Cuaca: Pipeline Data dan Dashboard

Proyek ini menggabungkan data perjalanan taksi New York City dengan data cuaca per jam, lalu menganalisis apakah hujan dan suhu berpengaruh ke jumlah trip dan pendapatan. Pengolahan data dilakukan di Databricks (PySpark + Delta Lake) dan hasilnya divisualisasikan di Power BI.

Periode data yang dianalisis: 1 sampai 31 Maret 2020.

## Sumber Data

- **Data taksi**: NYC Taxi Trip Data dari Kaggle (`neilclack/nyc-taxi-trip-data-google-public-data`).
- **Data cuaca**: [Open-Meteo Archive API](https://open-meteo.com/en/docs/historical-weather-api) untuk koordinat New York City (40.7128, -74.0060), dengan variabel suhu 2 meter, curah hujan, dan kecepatan angin per jam.

## Alur Pengolahan

1. Data taksi diunduh dari Kaggle dan disimpan sebagai tabel `raw_taxi`.
2. Data taksi dibersihkan: kolom diganti nama, hanya kolom yang dipakai yang disimpan, dan baris difilter ke bulan Maret 2020. Perjalanan dengan durasi negatif atau lebih dari 6 jam dibuang, begitu juga jarak, tarif, dan total bayar yang negatif. Hasilnya disimpan di `clean_taxi`.
3. Data cuaca diambil dari Open-Meteo, disimpan mentah dalam bentuk JSON (`raw_api_json_table`), lalu diparsing menjadi tabel per jam `clean_api_weather`.
4. Kedua tabel di-join berdasarkan jam (`LEFT JOIN` pada `date_trunc('hour', ...)`) dan diagregasi menjadi satu baris per jam di tabel `summary_taxi_weather_hourly`. Isinya jumlah trip, rata-rata jarak, rata-rata total bayar, total pendapatan, suhu, curah hujan, dan kecepatan angin.
5. Tabel ringkasan dianalisis di notebook (top 10 jam tersibuk, perbandingan hujan vs tidak hujan, korelasi, grafik Plotly) dan dipakai sebagai sumber dashboard Power BI.

Semua tabel disimpan sebagai Delta table di `workspace.data`.

## Simulasi Log Streaming

Selain pipeline di atas ada bagian terpisah yang mensimulasikan aliran data (velocity):

- `velocity_log_stream.py` membuat log sintetis (`user`, `action`, `amount`) sebanyak 300 baris setiap 5 detik, sebanyak 50 batch, lalu menambahkannya ke tabel Delta `log_landing`.
- `log.py` memantau jumlah baris di `log_landing` dan `stream_logs` setiap 3 detik, lengkap dengan laju penambahan baris per detik.

## Struktur Repository

```
.
├── taxi_weather/
│   ├── kaggle_ingestion.py        # setup kredensial Kaggle
│   ├── download_kaggle.py         # unduh dataset taksi
│   ├── clean_data_taxi.py         # cleaning data taksi
│   ├── weather_api_json.py        # ambil dan parsing data cuaca
│   ├── join_taxi_weather.py       # join dan agregasi per jam
│   ├── analisis_visualisasi.py    # analisis dan grafik Plotly
│   ├── velocity_log_stream.py     # generator log sintetis
│   └── log.py                     # monitoring tabel log
├── dashboard/
│   └── visualisasi.pdf            # ekspor dashboard Power BI
├── images/
│   ├── dashboard_1.png
│   └── dashboard_2.png
├── LICENSE
└── README.md
```

Semua file `.py` adalah notebook Databricks (format source dengan penanda `# COMMAND ----------`).

## Dashboard Power BI

Dashboard dibuat dari tabel `summary_taxi_weather_hourly`, dengan filter rentang waktu di bagian atas.

![Dashboard halaman 1](images/dashboard_1.png)

![Dashboard halaman 2](images/dashboard_2.png)

Ringkasan angka untuk 1 sampai 31 Maret 2020:

| Metrik | Nilai |
|---|---|
| Total trip | sekitar 3 juta |
| Total pendapatan | 56,70 juta USD |
| Rata-rata trip per jam | sekitar 4 ribu |
| Rata-rata total bayar per trip | 18,60 USD |
| Rata-rata trip per jam, tidak hujan | 4,18 ribu (608 jam) |
| Rata-rata trip per jam, hujan | 3,83 ribu (86 jam) |

## Temuan

- Jumlah trip turun tajam mulai pertengahan Maret 2020, dari puncak sekitar 17 ribu trip per jam di awal bulan menjadi di bawah 2 ribu di akhir bulan. Penurunan ini kemungkinan besar terkait pandemi COVID-19, bukan cuaca.
- Jam-jam tersibuk semuanya jatuh pada 4 sampai 6 Maret 2020.
- Rata-rata trip per jam saat hujan (3,83 ribu) sedikit lebih rendah daripada saat tidak hujan (4,18 ribu). Namun sebagian besar jam hujan terjadi di paruh kedua Maret, saat jumlah trip sudah anjlok, sehingga selisih ini tidak bisa langsung dianggap sebagai efek hujan.
- Pada grafik pendapatan per jam ada dua lonjakan sekitar 1 juta USD yang tidak diikuti lonjakan jumlah trip. Ini kemungkinan outlier pada kolom `total_amount` dan layak dicek lebih lanjut.

## Cara Menjalankan

1. Import file `.py` di folder `taxi_weather/` sebagai notebook di Databricks.
2. Set kredensial Kaggle lewat Databricks Secrets atau environment variable `KAGGLE_USERNAME` dan `KAGGLE_KEY`. Jangan menulis kredensial langsung di dalam notebook.
3. Jalankan berurutan: `download_kaggle` → `clean_data_taxi` → `weather_api_json` → `join_taxi_weather` → `analisis_visualisasi`.
4. Untuk dashboard, hubungkan Power BI Desktop ke tabel `summary_taxi_weather_hourly`.
5. Bagian log streaming (`velocity_log_stream`, lalu `log`) bisa dijalankan terpisah.

Library yang dipakai: `kagglehub`, `requests`, `pandas`, `plotly`, dan PySpark (sudah tersedia di Databricks).

## Teknologi

Databricks, PySpark, Delta Lake, Spark SQL, Open-Meteo API, Plotly, Power BI

## Penulis

**Muahammad Raikhan Shidik** — [GitHub](https://https://github.com/Keymaxc) · [LinkedIn](www.linkedin.com/in/muhammad-raikhan-shidik-822b90251)


## Lisensi

Kode dalam repository ini dilisensikan di bawah [MIT License](LICENSE). Data taksi dan cuaca mengikuti ketentuan masing-masing sumbernya dan tidak termasuk dalam lisensi ini.

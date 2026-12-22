# 03 — Kod Rehberi, Sonuçların Yorumu ve Eleştirel Notlar

> Bu dosya projenin kodunu açıp okumak, yeniden çalıştırmak ya da sunumda sorulara cevap vermek isteyenler için yazıldı. Kavramlar [02_KAVRAMLAR_VE_YONTEMLER.md](02_KAVRAMLAR_VE_YONTEMLER.md) dosyasında anlatılıyor. Burada onların **kodda nerede ve nasıl** kullanıldığını gösteriyoruz.
>
> Önceki dosyalar: [01_PROJE_GENEL_BAKIS.md](01_PROJE_GENEL_BAKIS.md) · [02_KAVRAMLAR_VE_YONTEMLER.md](02_KAVRAMLAR_VE_YONTEMLER.md)

## İçindekiler
1. [Çalıştırma: kurulumdan rapora](#1-çalıştırma-kurulumdan-rapora)
2. [Script script kod rehberi](#2-script-script-kod-rehberi)
3. [Hangi script hangi çıktıyı üretiyor?](#3-hangi-script-hangi-çıktıyı-üretiyor)
4. [Sonuçların yorumu](#4-sonuçların-yorumu)
5. [Eleştirel notlar: ne düzeltildi, ne açık kaldı?](#5-eleştirel-notlar-ne-düzeltildi-ne-açık-kaldı)
6. [Sunumda gelebilecek sorular ve cevapları](#6-sunumda-gelebilecek-sorular-ve-cevapları)

---

## 1. Çalıştırma: kurulumdan rapora

Proje Python bağımlılıklarını **uv** ile yönetiyor ([pyproject.toml](../pyproject.toml)). uv, pip'e benzeyen ama çok daha hızlı çalışan bir paket ve sanal ortam yöneticisi. **Virtual environment** (sanal ortam), projeye özel ve sistemden yalıtılmış bir Python kurulumu; burada `.venv/`. Spark Java üzerinde çalıştığı için proje klasörüne taşınabilir bir **JDK** (*Java Development Kit*, `.jdk/` içinde OpenJDK 17) de kuruluyor. Root yetkisi gerekmiyor.

### 1.1 Yardımcı scriptler

| Script | Görevi |
|---|---|
| [scripts/00_setup.sh](../scripts/00_setup.sh) | `uv sync` ile `.venv`'i kurar. `.jdk/` yoksa Adoptium'dan işletim sistemine ve işlemciye uygun JDK 17'yi indirir |
| [scripts/00_download_data.sh](../scripts/00_download_data.sh) | Instacart'ı **Kaggle CLI** ile indirir (Kaggle hesabı ve yarışma kurallarının kabulü gerekir). Amazon CSV'sini `AMAZON_CSV_URL`'den indirir ya da elle konmasını bekler. Sonunda gerekli 7 dosyanın varlığını kontrol eder |
| [scripts/cluster.sh](../scripts/cluster.sh) | `start N C M`: 1 Master ve her biri C core, M RAM'li N Worker başlatır, hepsi kayıt olana kadar `http://127.0.0.1:8080/json/` adresini yoklar. `stop` / `status` |
| [scripts/run_spark.sh](../scripts/run_spark.sh) | `JAVA_HOME`, `SPARK_MASTER`, `PYSPARK_PYTHON` gibi ortam değişkenlerini ayarlar ve scripti `.venv` Python'u ile çalıştırır |
| [scripts/04_run_benchmarks.sh](../scripts/04_run_benchmarks.sh) | 1/2/4 worker benchmark'larını tekrarlı ve karışık sırayla çalıştırır, sonunda event log'ları analiz eder |
| [scripts/settings.py](../scripts/settings.py) | **Bütün ayarlar tek yerde**: çalışma modu, bellek, yollar, seed, örneklem oranı, FP-Growth eşikleri, ALS ızgaraları, benchmark tekrarları. Recitation notebook'larındaki "SETTINGS" hücresinin karşılığı |
| [scripts/common.py](../scripts/common.py) | Bütün Spark scriptlerinin ortak yardımcıları: Java kontrolü (`preflight_java`), `get_spark()` + açılış banner'ı, checkpoint klasörü, yerel ve `gs://` yollar için dosya yardımcıları, `save_plan()` / `plan_facts()` (explain çıktısı), tekrarlı zamanlama (`timed_repeats`), `finish()` |
| [scripts/plot_style.py](../scripts/plot_style.py) | Tüm grafiklerin ortak renk paleti (recitation'lardaki C0/C1 mavi-turuncu ile başlıyor) ve stil ayarları |
| [scripts/bench_stats.py](../scripts/bench_stats.py) | Benchmark istatistikleri: ortam bazında ortalama/std, speedup, efficiency, Karp–Flatt |
| [scripts/dataproc/](../scripts/dataproc/) | `config.sh` (proje, bucket, bölge, makine tipi), `create_cluster.sh`, `upload_data.sh`, `submit.sh`, `run_benchmarks.sh`, `delete_cluster.sh`, `job_entry.py` |
| [scripts/dev/](../scripts/dev/) | `make_synthetic_data.py` (gerçek veriyle aynı dosya ve sütunlar, küçük boyut) ve `smoke_test.sh` (tüm Spark adımlarını Docker'da küçük ızgaralarla çalıştırır) |

> **Environment variable** (ortam değişkeni): Programa dışarıdan verilen ayar. `settings.py`'deki her ayar aynı adlı bir değişkenle değiştirilebiliyor (`RUN_MODE`, `DATA_DIR`, `OUTPUT_DIR`, `SAMPLE_FRACTION`, `ALS_RANK_GRID`, `SPARK_EVENT_LOG_DIR`, ...). Böylece aynı kod yerel kümede, Docker'da ve Dataproc'ta değiştirilmeden çalışabiliyor.

### 1.2 Tam çalıştırma sırası

```mermaid
flowchart TD
    A["00_setup.sh<br/>.venv + JDK"] --> B["00_download_data.sh<br/>data/raw/"]
    B --> C["cluster.sh start 2 2 2g"]
    B --> SM["dev/smoke_test.sh<br/>(isteğe bağlı, önce sentetik veriyle)"]
    C --> D["01 ETL"] --> E["02 FP-Growth"] --> F["03 ALS"] --> G["07 Ranking"] --> T["10 Spark ayarları"]
    T --> H["cluster.sh stop"]
    H --> I["04_run_benchmarks.sh<br/>(kendi kümelerini kurar)"]
    H --> J["08 pandas vs Spark local"]
    H -.-> DP["dataproc/run_benchmarks.sh<br/>(isteğe bağlı, bulutta)"]
    DP -.-> K
    I & J --> K["05 Grafikler"]
    K --> L["09 Rapor verisi<br/>generated/*.tex + figures"]
    L --> M["06 PowerPoint"]
    L --> N["pdflatex ×2<br/>rapor + Beamer"]
```

```bash
./scripts/00_setup.sh
AMAZON_CSV_URL=<link> ./scripts/00_download_data.sh

./scripts/cluster.sh start 2 2 2g          # 2 worker, her biri 2 core, 2 GB
./scripts/run_spark.sh scripts/01_etl_parquet.py
./scripts/run_spark.sh scripts/02_fpgrowth.py
./scripts/run_spark.sh scripts/03_als.py
./scripts/run_spark.sh scripts/07_als_implicit_ranking.py
./scripts/run_spark.sh scripts/10_spark_tuning_experiments.py
./scripts/cluster.sh stop

./scripts/04_run_benchmarks.sh             # REPEATS=3 varsayılan
./scripts/run_spark.sh scripts/08_single_node_baseline.py
.venv/bin/python scripts/05_plot_results.py
.venv/bin/python scripts/09_export_report_data.py
.venv/bin/python scripts/06_build_pptx.py
cd report && pdflatex yzv411_final_report.tex && pdflatex yzv411_final_report.tex
```

Spark Master Web UI: `http://127.0.0.1:8080`.

Hızlı bir deneme için: `SAMPLE_FRACTION=0.05` kullanıcıların %5'iyle (deterministik, her seferinde aynı kullanıcılar) bütün pipeline'ı çalıştırır. Hiç veri yoksa `./scripts/dev/smoke_test.sh` sentetik veri üretip bütün Spark adımlarını Docker'da çalıştırır (yaklaşık 25 dakika, sonuçlar `.spark-work/smoke/` altında).

**Docker ile:** [Dockerfile](../Dockerfile), resmi `apache/spark:3.5.5-python3` imajına pandas, numpy ve pyarrow ekliyor ve derleme sırasında hepsinin import edilebildiğini kontrol ediyor. `docker compose build && docker compose up -d --scale spark-worker=2` ile küme kalkıyor (portlar yalnızca `127.0.0.1`'de). Scriptler README'deki `docker exec ... spark-submit --driver-memory 3g` döngüsüyle çalıştırılıyor.

**Dataproc ile:** `scripts/dataproc/create_cluster.sh` → `upload_data.sh` → `submit.sh 01_etl_parquet.py` (ve diğer adımlar) → `run_benchmarks.sh` → **`delete_cluster.sh`**. `submit.sh` `scripts/*.py`'yi bir zip olarak gönderiyor; `job_entry.py` `RUN_MODE=dataproc` ve `gs://` yollarını ayarlayıp adımı çalıştırıyor.

### 1.3 Benchmark döngüsü

```mermaid
sequenceDiagram
    autonumber
    participant SH as 04_run_benchmarks.sh
    participant CL as cluster.sh
    participant PY as 04_benchmark_job.py
    participant EL as outputs/eventlogs/
    participant CSV as worker_benchmarks.csv

    loop rep = 1..REPEATS (3)
        SH->>SH: worker sırasını karıştır (shuf), örn. 4,1,2
        loop W bu sırayla
            SH->>CL: start W 2 2g
            SH->>PY: W, rep, run_order (SPARK_EVENT_LOG_DIR ayarlı)
            PY->>PY: Master UI anlık görüntüsü (uygulama çalışırken)
            PY->>PY: job group "fpgrowth": FP-Growth (minSup 0.01)
            PY->>PY: job group "als": ALS (maxIter 5)
            PY-->>EL: Spark event log
            PY->>CSV: workers, rep, run_order, app_id, süreler, RMSE
            SH->>CL: stop
        end
    end
    SH->>SH: 04b_parse_eventlogs.py → benchmark_stage_metrics.csv
```

İki küçük ama önemli düzeltme:
- **Karışık sıra:** Hep 1 → 2 → 4 sırasıyla çalışılırsa sonraki ölçümler işletim sisteminin dosya önbelleğinden (*page cache*) faydalanabilir ve bu da worker etkisiyle karışır. Sırayı her turda karıştırmak bu sistematik hatayı dağıtıyor.
- **Master UI anlık görüntüsü:** Eskiden iş başlamadan önce alınıyordu ve aktif uygulama listesi boş görünüyordu. Artık iş çalışırken Python içinden alınıyor.

---

## 2. Script script kod rehberi

### 2.1 `01_etl_parquet.py`: Temizlik, birleştirme, Parquet ve ölçüm

```mermaid
flowchart TD
    subgraph READ["Oku: elle tanımlı DDL şema, mode=PERMISSIVE"]
        o["orders.csv"]
        pr["order_products__prior.csv"]
        tr["order_products__train.csv"]
        p["products / aisles / departments"]
        az["amazon_grocery_reviews.csv<br/>(sütunlar İSİMLE bulunur)"]
    end
    pr & tr -->|"unionByName"| op["order_products"]
    op -->|"JOIN orders on order_id<br/>(user_id ve eval_set eklenir)"| bk["instacart_order_products<br/>eval_set KORUNUR"]
    o --> bk
    bk -->|"write.partitionBy(eval_set)"| PQB[("instacart_order_products/<br/>eval_set=prior · eval_set=train")]
    bk -->|"groupBy(user, product)<br/>c = count"| ii["instacart_interactions<br/>skor = min(5, 1+ln(2c))<br/>+ r = c−1 kontrolü"]
    az -->|"exact_index(): zipWithIndex<br/>user ve item için ayrı ayrı<br/>+ eski xxhash çakışma sayımı"| ax["amazon (sayı ID)"]
    ax -->|"groupBy(user, item)<br/>avg(rating)"| ai["amazon_interactions<br/>tekrarlı çiftler birleşir"]
    ii & ai -->|"unionByName<br/>repartition(16, user_id)<br/>persist"| un["unified"]
    un --> SK1["① Hash partition sayımı<br/>YAZMADAN ÖNCE<br/>→ partition_distribution.csv"]
    un --> KS["② Key skew<br/>top-%1 kullanıcı payı"]
    un --> W[("unified_interactions<br/>partitionBy(source)")]
    W --> SK2["③ Read split sayımı<br/>(sadece bilgi için)<br/>→ read_split_distribution.csv"]
    pr & o & az --> RAW[("data/parquet_raw/<br/>1:1 Parquet kopyaları")]
    RAW --> BM["④ CSV vs Parquet<br/>aynı tablo, aynı sorgu<br/>warm-up + 5 tekrar"]
    SK1 & KS & SK2 & BM --> J["etl_summary.json<br/>csv_vs_parquet_benchmark.csv"]
```

Önemli parçalar:

- **Elle tanımlanmış şema (DDL)**: `SCHEMAS = {"orders": "order_id INT, user_id INT, eval_set STRING, ..."}`. Spark'a "tipleri kendin tahmin et" (`inferSchema=True`) demek dosyayı fazladan bir kez okutur ve yanlış tahmin edebilir (Lecture 7, s.16-17). Script bu farkı `orders.csv` üzerinde ölçüyor (`schema_inference_sec` vs `declared_schema_sec`).
- **Bozuk satırlar** (s.23): `mode=PERMISSIVE` ile şemaya uymayan alanlar `null` oluyor. `clean()` her tablo için okunan satırı ve anahtarı `null` olan satırı **tek geçişte** sayıp `etl_summary.json`'daki `data_quality` alanına yazıyor, sonra bu satırları atıyor. Yani veri kaybı sessiz değil, raporlanıyor.
- **Örneklem**: `SAMPLE_FRACTION < 1` ise `pmod(xxhash64(user_id, SEED), 10000)` ile kullanıcıların sabit bir alt kümesi seçiliyor; bir kullanıcının ya bütün siparişleri ya hiçbiri alınıyor.
- **`partitionBy`** (s.80): Sipariş satırları `eval_set`, birleşik tablo `source` klasörlerine bölünerek yazılıyor. 02 ve 07'deki `eval_set` filtreleri planda `PartitionFilters` olarak görünüyor; `outputs/plans/01_eval_set_partition_filter.txt` bunun kanıtı.
- **`eval_set` korunuyor:** Eski kod bu sütunu atıyordu, yani "geçmiş siparişler" ile "son sipariş" ayrımı kayboluyordu. Artık FP-Growth'un holdout doğrulaması ve 07'nin next-basket testi bu sütuna dayanıyor.
- **Amazon sütunları isimle:** Eski kod `_c0, _c1...` gibi **konuma göre** okuyordu. CSV'nin sütun sırası değişirse puan ile zaman damgası sessizce yer değiştirebilirdi. Artık `user_id`, `parent_asin`, `rating` isimleri aranıyor, bulunamazsa açık bir hata veriliyor.
- **`exact_index()`**: Farklı ID'leri `distinct()` ile bulup `zipWithIndex()` ile 0, 1, 2, ... diye numaralandırıyor ve 10,000,000 ekliyor (Instacart ID'leri ~206 bin'i geçmiyor, yani çakışma yok). Hash'in aksine **bire bir** eşleme, yani iki farklı kullanıcı asla aynı numarayı almaz. Karşılaştırma için eski `xxhash64 % 50M` yönteminin kaç çakışma üreteceği de sayılıp raporlanıyor.
- **Amazon tekrar çiftleri:** Aynı kullanıcı aynı ürüne birden fazla puan vermiş olabilir (ürün varyantları ortak `parent_asin` altında toplandığı için). ALS'ye aynı hücre için çelişkili hedefler gitmesin diye ortalaması alınıyor.
- **Skor formülü:** `F.least(F.lit(5.0), 1 + F.log(2 * c))`. Kod ayrıca `sum(reordered) != c − 1` olan satırları sayıyor (`instacart_reorder_identity_violations`). Beklenen değer 0 ([02, bölüm 5](02_KAVRAMLAR_VE_YONTEMLER.md#5-alım-sayısını-puana-çevirmek-implicit--explicit)).
- **`persist()` + `spark_partition_id()`**: Birleşik tablo bellekte tutuluyor. Hash partition sayımı ve Parquet yazımı aynı hesaplanmış veriyi kullanıyor, yani ölçülen dağılım gerçekten yazılanın dağılımı.
- **`timed_repeats(fn, repeats=5, warmup=True)`** (`common.py`): Fonksiyonu bir kez ısınma için çalıştırıp atıyor, sonra 5 kez ölçüp medyan, ortalama, std, min ve max döndürüyor. Spark **lazy** çalıştığı için (dönüşümler ancak bir *action* çağrılınca yürür) ölçülen her fonksiyon mutlaka `count()` veya `collect()` gibi bir action içeriyor. Aksi halde sadece plan yapma süresi ölçülürdü.

### 2.2 `02_fpgrowth.py`: Birliktelik kuralları

```python
baskets = (order_products
           .groupBy("order_id", "eval_set")
           .agg(F.collect_set("product_id").alias("items"))   # her siparişin ürün kümesi
           .cache())
```
- **`collect_set`**: Bir gruptaki değerleri tekrarları atarak topluyor. FP-Growth aynı sepette aynı ürünün iki kez geçmesini kabul etmiyor.
- **Ürün ID'si üzerinden çalışmak**: Shuffle sırasında uzun metinler yerine küçük sayılar taşınıyor. İsimler en sonda `id_to_name` sözlüğüyle ekleniyor.
- **Deney döngüsü:** 4 `(minSupport, minConfidence)` ikilisi deneniyor. Ana ayar `(0.005, 0.20)`. Ana ayarın **bütün** kuralları `association_rules.csv`'ye yazılıyor (eskiden ilk 30'u yazılıyordu).
- **Holdout:** Kurallar sadece `eval_set = prior` sepetlerinden çıkarılıyor. Değerlendirme **Spark içinde** yapılıyor: birkaç yüz kural `F.broadcast` ile her işçiye kopyalanıyor, `train` sepetleriyle eşleştiriliyor (`size(array_except(kural, sepet)) == 0` → kural sepette var) ve `groupBy` ile her kural için `holdout_support`, `holdout_confidence`, `holdout_lift` toplanıyor. Böylece veri driver'a çekilmiyor; plan `outputs/plans/02_holdout_broadcast_join.txt`'de.
- **Model kaydı:** Ana model `data/models/fpgrowth_main` altına yazılıyor (`FPGrowthModel.load` ile tekrar açılabiliyor).
- **Ölçülmüş iddialar:** `rule_stats` alanı, sonucu muz olan kuralların payını ve organik/organik olmayan öncüllerde sonucun organik olma oranını tutuyor.
- **Aisle düzeyi:** Sepetteki ürünler reyon numaralarına çevrilip (`collect_set("aisle_id")`) daha yüksek eşiklerle (`0.05 / 0.30`) FP-Growth yeniden çalıştırılıyor.

### 2.3 `03_als.py`: Puan tahmini ve çeşitlilik

```mermaid
flowchart LR
    A[("unified_interactions")] --> S["randomSplit([0.8, 0.2], seed=42)"]
    S --> TR["train"]
    TR --> TUNE["Örneklem (TUNE_SAMPLE_FRACTION)<br/>TrainValidationSplit<br/>rank × regParam ızgarası<br/>→ als_tuning.csv"]
    TUNE --> FIT["ALS.fit() tüm train ile<br/>seçilen ayar → models/als_explicit"]
    TR --> DEF["ALS.fit() varsayılan<br/>rank 10, reg 0.1"]
    DEF --> TF
    S --> TE["test"] --> TF["model.transform(test)<br/>cold start → drop"]
    FIT --> TF
    TR --> BL["Baseline: kaynak başına<br/>train ortalaması"]
    TF --> EV["RMSE / MAE<br/>genel + kaynak bazında"]
    BL --> EV
    TE --> CS["Cold start ile atılan<br/>satır oranı, kaynak bazında"]
    FIT --> DIV["200 rastgele kullanıcı için Top-5<br/>filtresiz ve ≥50 alıcı filtreli<br/>→ coverage, Jaccard"]
    FIT --> SHOW["Vitrin: az/orta/çok aktif<br/>gruplardan 2'şer kullanıcı"]
    EV & CS & DIV --> J["als_metrics.json"]
    SHOW --> C["sample_recommendations.csv"]
```

- **`TrainValidationSplit`** + **`ParamGridBuilder`** (Lecture 8, s.91-94): Izgaradaki her ayar train örnekleminin %80'iyle eğitilip %20'sinde RMSE ile ölçülüyor; en iyisi tüm train ile yeniden eğitiliyor. Seçilen ayar varsayılanla aynıysa ikinci kez eğitilmiyor. Test setinde baseline, varsayılan ve seçilen model **aynı satırlarda** karşılaştırılıyor (`als_results.csv`).
- **`RegressionEvaluator`**: MLlib'in hazır hata ölçer sınıfı. Aynı tahminler `source`'a göre filtrelenip iki kaynağın RMSE'si ayrı hesaplanıyor.
- **Baseline aynı satırlarda:** Ortalama-tahmin modeli, ALS'nin değerlendirdiği satırların (cold start sonrası kalanlar) **aynısı** üzerinde ölçülüyor. Böylece karşılaştırma adil.
- **Hedef std'si:** `per_source.<kaynak>.target_std`. Ortalama-tahmin baseline'ının RMSE'si yaklaşık bu değere eşit, o yüzden ALS'nin bu değerin ne kadar altına indiği "ne kadar öğrendi?" sorusunun cevabı.
- **`Window.partitionBy("user_id").orderBy(desc("prediction"))` + `row_number()`**: **Window function** (pencere fonksiyonu) satırları gruplara bölüp her grubun içinde sıralama yapıyor. `groupBy`'dan farkı, satırları tek satıra indirmemesi. Her kullanıcının adayları kendi içinde sıralanıp ilk 5'i alınıyor.
- **Çeşitlilik metrikleri:** `catalog_coverage` = önerilen farklı ürün sayısı / aday katalog boyutu. `mean_pairwise_jaccard` = rastgele kullanıcı çiftlerinin listelerinin ortalama benzerliği (1'e yakınsa herkese aynı liste).

### 2.4 `07_als_implicit_ranking.py`: Asıl öneri testi

```mermaid
flowchart LR
    OP[("instacart_order_products")] --> PRI["prior satırları<br/>→ (user, product, count)"]
    OP --> TRN["train satırları<br/>→ kullanıcı başına gerçek son sepet"]
    PRI --> M1["global_popularity"]
    PRI --> M2["personal_popularity"]
    PRI --> VAL["Son prior sipariş = validation<br/>rank × alpha × reg ızgarası<br/>NDCG@10 ile seçim → ranking_tuning.csv"]
    PRI --> M3["explicit_als_r10<br/>(skor = 1+ln(2c))"]
    VAL --> M4["implicit_als_r{seçilen}<br/>tüm prior ile yeniden eğitim<br/>→ models/als_implicit"]
    M1 & M2 & M3 & M4 --> TOP["Her model: 20,000 değerlendirme<br/>kullanıcısına Top-10 liste"]
    TRN --> RE["RankingEvaluator<br/>precisionAtK · recallAtK<br/>ndcgAtK · meanAveragePrecisionAtK"]
    TOP --> RE
    RE --> OUT["ranking_metrics.csv / .json"]
```

- **`implicitPrefs=True`** ve ızgara (`IMPLICIT_RANK_GRID`, `IMPLICIT_ALPHA_GRID`, `IMPLICIT_REG_GRID`): Implicit ALS'de alım sayısı c, güven ağırlığına (1 + alpha·c) dönüşüyor. Ayar test siparişine bakılmadan seçiliyor: her kullanıcının son `prior` siparişi validation sepeti, ondan öncekiler eğitim verisi ([02, bölüm 7.7](02_KAVRAMLAR_VE_YONTEMLER.md#77-öneri-kalitesini-ölçmek-sıralama-metrikleri)). Test siparişi yalnızca son karşılaştırmada, bir kez kullanılıyor.
- **`recommendForUserSubset(users, 10)`**: ALS'nin seçilen kullanıcılar için en yüksek skorlu 10 ürünü doğrudan döndüren hazır metodu.
- **Neden 20,000 kullanıcı?** 131 bin kullanıcının hepsi için 49,688 ürünü puanlamak pahalı. Rastgele (seed'li) bir örneklem, metrikleri küçük bir hata payıyla tahmin etmeye yetiyor.
- Zaten alınmış ürünler bu testte **çıkarılmıyor** ([02, bölüm 7.7](02_KAVRAMLAR_VE_YONTEMLER.md#77-öneri-kalitesini-ölçmek-sıralama-metrikleri)).

### 2.5 `04_benchmark_job.py` ve `04b_parse_eventlogs.py`: Hız ölçümü
FP-Growth ve ALS'nin hafifletilmiş birer sürümü: FP-Growth `minSupport=0.010`, ALS `maxIter=5`. Her çalıştırma birkaç dakikada bitiyor, iş her seferinde aynı. `sc.setJobGroup("fpgrowth", ...)` ve `sc.setJobGroup("als", ...)`, Spark'ın ürettiği her işi bir gruba etiketliyor. `04b` bu etiketler sayesinde event log'daki her **stage**'i (aşamayı) FP-Growth'a veya ALS'ye atayabiliyor ve şu metrikleri topluyor: görev süresi, shuffle okuma/yazma baytı, fetch wait, GC süresi, spill. Script saf Python, Spark gerektirmiyor.

> ALS'nin benchmark'taki RMSE'si ana deneydekinden yüksek çıkıyor, çünkü 10 yerine 5 iterasyon yapılıyor. Bu bilinçli bir hafifletme.

### 2.6 `08_single_node_baseline.py`: pandas vs Spark, aynı makinede
Recitation 4'teki karşılaştırmanın aynısı: dört işlem (CSV yükleme, sepet sayma, ürün başına sepet, sık ürün çiftlerinden kesin kurallar) aynı makinede hem **pandas** hem **Spark `local[*]`** ile, aynı yöntemle (1 ısınma + tekrarların medyanı) ölçülüyor → `single_node_vs_spark.csv`. pandas CSV'yi hem varsayılan motorla hem çok iş parçacıklı **pyarrow** motoruyla okuyor. Ayrıca tek-makine kütüphanelerinin (örn. *mlxtend*) isteyeceği **one-hot** matrisin boyutu hesaplanıyor (bellekte kurulmadan). Küçük veride pandas'ın daha hızlı çıkması beklenen ve dürüst bir sonuç: Spark her işte görev dağıtma ve JVM maliyeti ödüyor; avantajı veri veya arama uzayı tek makineyi aştığında ortaya çıkıyor.

### 2.7 `10_spark_tuning_experiments.py`: Spark'ın kendi ayarları
Lecture 7'nin performans kontrol listesindeki (s.91) dört ayarı ölçüyor, her biri ısınma + `TUNING_REPEATS` tekrarın medyanı:
- **A. Shuffle partition sayısı × AQE**: `{çekirdek, 2×, 4×, 200}` × AQE açık/kapalı, iki iş üzerinde (sepet `groupBy`'ı ve sipariş join'i).
- **B. Join stratejisi**: `autoBroadcastJoinThreshold=-1` ile zorlanan sort-merge join vs `F.broadcast` ipucu; iki plan `outputs/plans/10_*.txt`'ye yazılıyor.
- **C. Arrow**: 1 milyon satırın `toPandas()` ile aktarımı, Arrow kapalı/açık.
- **D. Cache**: Aynı sorgu her seferinde Parquet'ten okunarak vs `cache()` edilmiş DataFrame'den.

Çıktılar `spark_tuning.csv` ve `spark_tuning.json`. Smoke testte (sentetik veri, 8 çekirdek) 200 partition AQE kapalıyken sepet `groupBy`'ını 8 partition'a göre ~15 kat yavaşlattı; AQE açıkken fark ~3 kata indi. Bu, AQE'nin küçük parçaları birleştirmesinin etkisi.

### 2.8 `05_plot_results.py`, `09_export_report_data.py`, `06_build_pptx.py`
- **`05`** grafikleri çiziyor ve her girdi dosyası varsa ilgili grafiği üretiyor (eksik adım grafiği atlatır, scripti durdurmaz): 1:1 format karşılaştırması, hash partition dengesi, FP-Growth kuralları, ALS ızgarası + baseline/varsayılan/seçilen RMSE, ranking ızgarası ve test metrikleri, ortam bazında speedup (yerel ve Dataproc), event log metrikleri, Spark ayar deneyleri, pandas vs Spark. Renkler `plot_style.py`'den.
- **`09`** projenin "tek doğruluk kaynağı" (**single source of truth**) adımı. Bütün sayıları çıktı dosyalarından okuyup `report/generated/metrics.tex` dosyasına LaTeX makroları olarak (`\newcommand{\RmseInstacart}{0.6562}` gibi), tabloları da `tab_*.tex` olarak yazıyor. Rapor ve Beamer bu dosyaları `\input` ile içeri alıyor. Eksik bir değer kırmızı **??** olarak görünüyor, yani hiçbir sayı sessizce eski kalamıyor. Henüz hiç üretilmemiş değerler de (ör. Dataproc çalıştırılmadan `\DpSpeedupTotalTwo`) `.tex` dosyaları taranarak `??` olarak tanımlanıyor; böylece derleme "undefined control sequence" hatasıyla durmuyor. Dataproc değerleri `Dp` önekiyle ayrı makrolar. Grafikleri de `report/figures` ve `presentation/figures` klasörlerine kopyalıyor.
- **`06`** PowerPoint'i **python-pptx** ile koddan üretiyor. Sayıları `09`'un yazdığı `presentation/generated/metrics.json` dosyasından okuyor.

```mermaid
flowchart LR
    O[("outputs/*.json, *.csv")] --> X["09_export_report_data.py"]
    X --> M["generated/metrics.tex<br/>\\newcommand makroları"]
    X --> T["generated/tab_*.tex<br/>tablo gövdeleri"]
    X --> JS["generated/metrics.json"]
    M & T --> TEX["yzv411_final_report.tex<br/>yzv411_presentation.tex"]
    JS --> PPT["06_build_pptx.py → .pptx"]
```

> ⚠️ Overleaf kullanılıyorsa `generated/` ve `figures/` klasörleri de yüklenmeli, yoksa derleme `\input` hatası verir.

### 2.9 `notebooks/walkthrough.ipynb`: Etkileşimli tur
Recitation notebook'larının sırasını izliyor: **SETTINGS** hücresi → ortam kontrolü (Java, pyspark/pandas/pyarrow sürümleri) → Spark oturumu → `partitionBy` ile yazılmış Parquet klasörleri → `explain("formatted")` ile lazy evaluation ve partition pruning → broadcast açık/kapalı iki planın karşılaştırması → kaydedilmiş FP-Growth ve implicit ALS modellerinin `load()` ile açılıp kural ve öneri üretmesi → `outputs/` tabloları ve grafikleri. Hiçbir modeli yeniden eğitmiyor. `USE_SMOKE_OUTPUT = True` ile smoke test çıktıları üzerinde de çalışıyor. Açmak için: `uv sync --extra notebook && .venv/bin/jupyter lab notebooks/`.

---

## 3. Hangi script hangi çıktıyı üretiyor?

```mermaid
flowchart LR
    s1["01_etl_parquet"] --> etl["etl_summary.json<br/>(data_quality, plans)"]
    s1 & s2 & s3 & s7 & s10 --> plans["plans/*.txt<br/>explain('formatted')"]
    s2 & s3 & s7 --> models[("data/models/")]
    s10["10_spark_tuning"] --> st["spark_tuning.csv / .json"]
    s1 --> pd["partition_distribution.csv<br/>read_split_distribution.csv"]
    s1 --> cvp["csv_vs_parquet_benchmark.csv"]
    s2["02_fpgrowth"] --> fs["fpgrowth_summary.json<br/>fpgrowth_experiments.csv"]
    s2 --> ar["association_rules.csv<br/>top_frequent_itemsets.csv"]
    s2 --> ho["holdout_rule_eval.csv<br/>aisle_association_rules.csv"]
    s3["03_als"] --> am["als_metrics.json · als_tuning.csv<br/>als_results.csv · sample_recommendations.csv"]
    s7["07_als_implicit_ranking"] --> rk["ranking_metrics.csv / .json<br/>ranking_tuning.csv"]
    s4["04_run_benchmarks<br/>+ 04_benchmark_job"] --> wb["worker_benchmarks.csv<br/>(Dataproc: worker_benchmarks_dataproc.csv)<br/>spark_ui_*workers.json"]
    s4 --> ev["eventlogs/"] --> s4b["04b_parse_eventlogs"] --> sm["benchmark_stage_metrics.csv"]
    s8["08_single_node_baseline"] --> sn["single_node_baseline.json<br/>single_node_vs_spark.csv"]
    etl & pd & cvp & ar & am & wb & sm & rk & st & sn --> s5["05_plot_results"]
    s5 --> fig["figures/*.png<br/>worker_benchmarks_with_speedup.csv"]
    etl & fs & ho & am & rk & wb & sn & st & fig --> s9["09_export_report_data"]
    s9 --> gen["report/generated/<br/>presentation/generated/"]
    gen --> s6["06_build_pptx"]
```

---

## 4. Sonuçların yorumu

> ⚠️ Bu bölümdeki sayılar **ilk çalıştırmadan**. Düzeltilmiş pipeline gerçek veriyle yeniden çalıştırılınca bazıları değişecek. Güncel değerler için `report/generated/metrics.json` dosyasına bakın.

### 4.1 FP-Growth: En sık tekil ürünler
| Ürün | Support | Sepet sayısı |
|---|---|---|
| Banana | %14.7 | 491,291 |
| Bag of Organic Bananas | %11.8 | 394,930 |
| Organic Strawberries | %8.2 | 275,577 |
| Organic Baby Spinach | %7.5 | 251,705 |
| Organic Hass Avocado | %6.6 | 220,877 |

Muz neredeyse her 7 sepetten birinde var. Bu yüzden pek çok kuralın sağ tarafında (*consequent*) muz görünüyor ve muz zaten popüler olduğu için bu kuralların **lift** değeri düşük (≈2) kalıyor. Lift'in confidence'tan daha bilgilendirici olmasının sebebi bu: Organic Fuji Apple → Banana en yüksek confidence'a (%37.8) sahip ama lift'i 2.58. Cilantro → Limes ise daha düşük confidence'la (%25.4) en yüksek lift'e (5.80) sahip ve **en "şaşırtıcı"**, yani en bilgilendirici kural.

**Yeniden çalıştırmada bakılacaklar:**
- `holdout_rule_eval.csv`: Kuralların holdout lift'i hâlâ 1'in belirgin üstünde mi? Kural sayısı az ve ürünler çok popüler olduğu için büyük ihtimalle evet. Ama bu artık bir varsayım değil, ölçülmüş bir sonuç olacak.
- `aisle_association_rules.csv`: Ürün düzeyinde görünmeyen, daha genel alışveriş kalıpları.

### 4.2 ALS: Neden Instacart iyi, Amazon kötü?
```mermaid
flowchart LR
    subgraph IC["Instacart → RMSE 0.66"]
        i1["Aynı kullanıcı aynı ürünü<br/>defalarca alıyor (yoğun veri)"]
        i2["Skor ayrık ve dar aralıkta<br/>(1.69, 2.39, …), çoğu alt uçta"]
    end
    subgraph AZ["Amazon → RMSE 1.78"]
        a1["Çoğu kullanıcının 1–2 yorumu var<br/>(seyrek veri, '0-core')"]
        a2["Puanlar 1 ile 5 arasında<br/>uçlara yığılı"]
    end
    IC --> G["Genel RMSE 1.24"]
    AZ --> G
    IC & AZ -.-> Q{"Baseline'dan<br/>ne kadar iyi?"}
```
**0-core** şu demek: veri setinde "her kullanıcının en az k yorumu olsun" gibi bir filtre uygulanmamış (k = 0). Hiç süzülmemiş, en seyrek hal bu.

Asıl soru "0.66 iyi mi?" değil, "0.66, herkese ortalamayı tahmin eden modelin RMSE'sinden ne kadar düşük?" Yeni `als_metrics.json` bunu `per_source.instacart.baseline_rmse` ile birlikte veriyor. Fark küçük çıkarsa bu bir başarısızlık değil, dürüst bir bulgu: ayrık ve dar bir hedefte puan tahmini zaten zor bir ölçüt. Asıl kalite testi 07'deki sıralama metrikleri.

### 4.3 Öneriler neden herkese neredeyse aynıydı?
İlk çalıştırmada en aktif 5 kullanıcının hepsine ilk iki sırada *Orange Energy Shots* ve *Pure Zero* önerildi (25 öneride 7 farklı ürün). Bu, öneri sistemlerinde sık görülen bir sorun, ama bildiğimiz klasik **popularity bias** (popülerlik yanlılığı) değil. Bu ürünler en popüler ürünler değil, **az sayıda kişinin çok sık aldığı** ürünler. Explicit ALS bu kişilerin yüksek skorlarını genelleştiriyor. Güncel kod sorunu iki yönden ele alıyor:
1. **Ölçüyor:** 200 rastgele kullanıcıda coverage ve Jaccard.
2. **Hafifletiyor:** En az 50 farklı alıcısı olan ürünlerle sınırlı bir aday filtresi, ve 07'deki implicit ALS (alım sayısını puan değil, güven olarak yorumluyor).

### 4.4 Next-basket ranking (yeni)
Bakılacak tablo `ranking_metrics.csv`. Okunuş sırası:
1. **personal_popularity, global_popularity'yi ezip geçiyor mu?** Beklenen cevap evet, çünkü market alışverişi büyük ölçüde tekrar alım.
2. **implicit_als, personal_popularity'ye yaklaşıyor veya onu geçiyor mu?** Geçiyorsa model kullanıcının geçmişinin ötesinde bir şey öğrenmiş demektir.
3. **explicit_als nerede?** Puan tahmini için eğitilmiş bir modelin sıralamada zayıf kalması beklenen bir sonuç ve "RMSE iyi = öneri iyi" değil dersini sayıyla gösteriyor.

### 4.5 Speedup
Ayrıntısı [02 / bölüm 8](02_KAVRAMLAR_VE_YONTEMLER.md#8-speedup-verimlilik-ve-neden-4-worker-bazen-daha-yavaş)'de. İlk verilerle: **ALS hesaplama ağırlıklı olduğu için ölçekleniyor, FP-Growth ise 2 worker'dan sonra kötüleşiyor. Karp–Flatt metriği FP-Growth'ta 0.37 → 0.81 artıyor, yani büyüyen bir ek yük var.** Yeniden çalıştırmada `benchmark_stage_metrics.csv` bu yükün shuffle mı, fetch wait mi yoksa GC mi olduğunu gösterecek.

---

## 5. Eleştirel notlar: ne düzeltildi, ne açık kaldı?

İlk sürümdeki gözlemler ve bugünkü durumları. Ayrıntılı kanıtlar ve bulgu numaraları [04_PROJE_REVIEW.md](04_PROJE_REVIEW.md)'de.

| # | Gözlem (ilk sürüm) | Durum |
|---|---|---|
| 1 | **Skew ölçümü yanlış yeri ölçüyordu.** 1.004, Parquet'i tekrar okurken oluşan bayt bazlı parçalara aitti (16 yerine 4 partition) | ✅ Hash partition'lar yazmadan önce ölçülüyor. Read split ayrı ve açıkça etiketli. Key skew eklendi |
| 2 | **CSV vs Parquet farklı tabloları karşılaştırıyordu,** tek ölçümle | ✅ Bire bir Parquet kopyası, aynı sorgu, warm-up + 5 tekrar. Pipeline küçülmesi ayrı raporlanıyor |
| 3 | **Instacart skoru dar aralıklı; RMSE'nin karşılaştırması yok** | ✅ Formül `1+ln(2c)` olarak sadeleşti (r = c−1 kontrolü var). Baseline RMSE ve hedef std'si eklendi |
| 4 | **İki veri seti tek ALS modelinde ama ortak kullanıcı/ürün yok** | ⚪ Tasarım kararı olarak kaldı. Matris iki bağımsız bloktan oluşuyor; Amazon, Instacart önerilerine bilgi katmıyor ama dağıtık yükü artırıyor. Rapor bunu açıkça belirtiyor; metrikler kaynak bazında |
| 5 | **Hash çakışması** (`xxhash64 % 50M`) | ✅ `zipWithIndex` ile çakışmasız ID. Eski yöntemin çakışma sayısı ölçülüyor |
| 6 | **Benchmark'lar tek seferlikti,** sabit sırayla | ✅ 3 tekrar, karışık sıra, ortalama ± std, hata çubukları, event log |
| 7 | **Rapordaki sayılar JSON'la tutarsızdı** (ör. 16.05 s ve 15.26 s) | ✅ Rapor ve sunum sayıları `09` tarafından üretiliyor. Elle yazılmış sayı kalmadı |
| 8 | **Hiperparametre araması yok** | ✅ 03: train örnekleminde `TrainValidationSplit` ile `rank × regParam`; 07: zamansal validation siparişiyle `rank × alpha × regParam`. Test verisi seçimde kullanılmıyor. Tek bölmeli TVS seçildi; **cross-validation** (veriyi k parçaya bölüp k kez eğitmek) k kat daha pahalı olduğu için kullanılmadı |
| 9 | **Öneri değerlendirmesi sadece RMSE'ydi** | ✅ 07: temporal split, implicit ALS, iki popülerlik baseline'ı, P@K/R@K/NDCG@K/MAP@K |
| 10 | **"Pandas'a sığmaz" iddiası test edilmemişti** | ✅ 08 bunu ölçüyor. İddia "one-hot matris sığmaz" olarak daraltıldı |
| 11 | **Docker imajında pandas yoktu** | ✅ Özel Dockerfile (pandas + pyarrow, derleme sırasında import kontrolü) |
| 12 | **Ders materyalleriyle uyum** (şema, explain, broadcast, partitionBy, model kaydı, ayar dosyası, Dataproc...) | ✅ Ayrıntı: [05_DERS_UYUM_REVIEW.md](05_DERS_UYUM_REVIEW.md) |

**Hâlâ geçerli sınırlılıklar** (raporda da yazıyor):
- Yerel "küme" tek fiziksel makinede çalışıyor. Ayrı makinelerle karşılaştırma için Dataproc scriptleri hazır ama **henüz çalıştırılmadı** (Google Cloud hesabı ve kredi gerekiyor).
- Düzeltilmiş kod henüz tam veriyle çalıştırılmadı. Bütün Spark adımları (01, 02, 03, 07, 04, 10, 08) Docker'da sentetik veriyle uçtan uca çalıştı (`scripts/dev/smoke_test.sh`), 05/09/06 bu çıktılarla figür, LaTeX makroları ve sunum üretti, walkthrough notebook'unun hücreleri hatasız çalıştı. Sentetik verideki sayıların anlamı yok; gerçek sonuçlar tam veriyle yeniden çalıştırınca çıkacak.

---

## 6. Sunumda gelebilecek sorular ve cevapları

**S: Neden Pandas yerine Spark?**
C: Ham sipariş tabloları aslında tek bir makinenin RAM'ine sığıyor; bunu 08 numaralı script ile ölçtük. Sığmayan şey, FP-Growth'un tek-makine kütüphanelerinin istediği one-hot sepet matrisi (150 GiB'ın üzerinde). Spark'ın FP-Growth'u ise bu matrisi hiç kurmuyor, sıkıştırılmış ağaçlarla dağıtık çalışıyor. Ayrıca bir big data dersinin amacı, veri büyüdükçe **yatayda ölçeklenebilen** bir mimari kurmak ve davranışını ölçmek.

**S: Neden HDFS kullanmadınız?**
C: Tek makinede HDFS kurmak (NameNode, DataNode vb.) yönetim yükü getiriyor ama fayda sağlamıyor, çünkü bütün işçiler zaten aynı diski görüyor. Bu yüzden ortak bir `/data` klasörü kullandık. Karar progress raporunda gerekçesiyle belirtildi.

**S: İki veri setini neden JOIN etmediniz?**
C: Ortak bir anahtar (kullanıcı ya da ürün) yok. Bunun yerine ikisini aynı `(user_id, item_id, interaction)` şemasına getirip UNION ile alt alta ekledik. Modelin bir veri setinden diğerine bilgi aktarmadığının farkındayız; metrikleri bu yüzden kaynak bazında raporluyoruz.

**S: Lift neden confidence'tan daha önemli?**
C: B ürünü zaten popülerse confidence yanıltıcı oluyor (muz örneği). Lift, A'nın B'yi alma olasılığını ne kadar **artırdığını** ölçüyor, yani popülerlik etkisini ayıklıyor.

**S: Kurallarınızın ezber olmadığını nereden biliyorsunuz?**
C: Kuralları sadece geçmiş siparişlerden çıkarıp her kullanıcının hiç görülmemiş son siparişinde sınadık (holdout). Holdout lift'i 1'in üstünde kalan kurallar genelleşiyor demektir.

**S: minSupport'u neden daha da düşürmediniz?**
C: 0.015'ten 0.005'e inince süre 51 saniyeden 231 saniyeye çıktı (≈4.5×). Daha da düşürmek kombinasyon sayısını ve süreyi hızla artırır, sonuçlar da istatistiksel olarak zayıf, nadir kurallarla dolar. Daha genel kalıplar için eşiği düşürmek yerine reyon düzeyine çıktık.

**S: RMSE 0.66 iyi mi?**
C: Tek başına bilinemez; bu yüzden aynı test satırlarında "ortalamayı tahmin et" baseline'ını ve hedefin standart sapmasını da raporluyoruz. Ayrıca puan tahmini öneri kalitesini ölçmüyor. Asıl kalite ölçümü son sepeti tahmin etme görevindeki Precision@10 ve NDCG@10.

**S: Instacart'ta puan yok, skoru nasıl ürettiniz? Formül keyfi değil mi?**
C: Logaritmik bir dönüşüm (`1 + ln(2c)`, 5'te sınırlı) kullandık: ilk tekrarlar çok, sonrakiler az bilgi taşıyor. Formülün keyfi bir yanı olduğunu kabul ediyoruz. Bu yüzden 07'de puan uydurmayı gerektirmeyen **implicit ALS**'yi de değerlendirdik; o model alım sayısını doğrudan güven ağırlığı olarak kullanıyor.

**S: coldStartStrategy="drop" ne işe yarıyor?**
C: Eğitimde hiç görülmemiş bir kullanıcı ya da ürün için model tahmin üretemiyor (NaN). "drop" bu satırları değerlendirmeden çıkarıyor, aksi halde RMSE de NaN olurdu. Kaç satırın atıldığını kaynak bazında raporluyoruz, çünkü atılanlar çoğunlukla Amazon'un tek yorumlu kullanıcıları ve bu da kalan test setini "kolaylaştırabilir".

**S: 4 worker neden 2 worker'dan yavaş?**
C: Toplam sürede öyle, çünkü FP-Growth'un shuffle yükü işçi sayısıyla büyüyor: Karp–Flatt metriği 0.37'den 0.81'e çıkıyor. Bütün işçiler aynı fiziksel makinenin diskini, belleğini ve loopback ağını paylaşıyor. Event log metrikleri (shuffle baytı, fetch wait, GC) hangisinin baskın olduğunu gösteriyor. Hesaplama ağırlıklı ALS ise 4 worker'da da hızlanmaya devam etti. Ayrı makinelerde tablonun değişip değişmediğini görmek için aynı benchmark Dataproc'ta 1/2/4 executor ile çalıştırılacak şekilde hazırlandı.

**S: Ölçümleriniz ne kadar güvenilir?**
C: Her konfigürasyon 3 kez, karışık sırayla çalıştırıldı; ortalama ± standart sapma veriyoruz. Format karşılaştırması bire bir aynı tablolarda, warm-up + 5 tekrarın medyanıyla yapıldı. Rapordaki her sayı çıktı dosyalarından otomatik üretiliyor.

**S: Hiperparametreleri nasıl seçtiniz? Test setine bakmadınız mı?**
C: Hayır. Explicit ALS'de `rank` ve `regParam`'ı train'in bir örnekleminde `TrainValidationSplit` ile seçip tüm train ile yeniden eğittik (Lecture 8: önce örneklem, sonra tam veri). Implicit ALS'de zamanı bir adım geri kaydırdık: her kullanıcının sondan bir önceki siparişi validation oldu. Test verisi her modelde sadece bir kez, en sonda kullanıldı.

**S: Spark'ın ayarlarıyla oynadınız mı?**
C: Evet, ölçerek. Shuffle partition sayısının (varsayılan 200) birkaç çekirdekli bir makinede çok fazla küçük görev ürettiğini, AQE'nin bunun büyük kısmını telafi ettiğini, küçük ürün tablosunu broadcast etmenin büyük tarafın shuffle'ını kaldırdığını gösterdik. Her iddiayı `explain("formatted")` planıyla da doğruladık (`BroadcastHashJoin`, `Exchange`, `PartitionFilters`).

**S: Bu proje dersin hangi konularını kapsıyor?**
C: Lecture 7'den şema tanımlama, bozuk satır yönetimi, lazy evaluation ve `explain()`, narrow/wide dönüşümler ve shuffle, broadcast join, AQE, `partitionBy`, cache; Lecture 8'den ML iş akışı, train/validation/test, `TrainValidationSplit`, ALS (explicit ve implicit), FP-Growth, `RankingEvaluator`, checkpoint ve model kaydetme. Recitation'lardan ise Dataproc kurulumu, Arrow, Docker smoke testi, ayar hücresi ve pandas-Spark karşılaştırması.

---

➡️ Bulguların kanıtlı ve çözümlü hali, ve uygulama durumu: [04_PROJE_REVIEW.md](04_PROJE_REVIEW.md)

⬅️ Başa dön: [01_PROJE_GENEL_BAKIS.md](01_PROJE_GENEL_BAKIS.md)

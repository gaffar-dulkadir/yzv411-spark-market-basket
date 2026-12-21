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
| [scripts/common.py](../scripts/common.py) | Bütün Spark scriptlerinin ortak yardımcıları: yollar, `get_spark()`, tekrarlı zamanlama (`timed_repeats`), boyut ölçümü |
| [scripts/bench_stats.py](../scripts/bench_stats.py) | Benchmark istatistikleri: ortalama/std, speedup, efficiency, Karp–Flatt |

> **Environment variable** (ortam değişkeni): Programa dışarıdan verilen ayar. Kod `DATA_DIR`, `OUTPUT_DIR`, `SPARK_MASTER`, `NUM_PARTITIONS`, `REPEATS`, `SPARK_EVENT_LOG_DIR` gibi değişkenleri okuyor. Böylece aynı kod hem yerel kümede hem Docker'da değiştirilmeden çalışabiliyor.

### 1.2 Tam çalıştırma sırası

```mermaid
flowchart TD
    A["00_setup.sh<br/>.venv + JDK"] --> B["00_download_data.sh<br/>data/raw/"]
    B --> C["cluster.sh start 2 2 2g"]
    C --> D["01 ETL"] --> E["02 FP-Growth"] --> F["03 ALS"] --> G["07 Ranking"]
    G --> H["cluster.sh stop"]
    H --> I["04_run_benchmarks.sh<br/>(kendi kümelerini kurar)"]
    H --> J["08 Tek makine baseline<br/>(Spark gerekmez)"]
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
./scripts/cluster.sh stop

./scripts/04_run_benchmarks.sh             # REPEATS=3 varsayılan
.venv/bin/python scripts/08_single_node_baseline.py
.venv/bin/python scripts/05_plot_results.py
.venv/bin/python scripts/09_export_report_data.py
.venv/bin/python scripts/06_build_pptx.py
cd report && pdflatex yzv411_final_report.tex && pdflatex yzv411_final_report.tex
```

Spark Master Web UI: `http://127.0.0.1:8080`.

**Docker ile:** [Dockerfile](../Dockerfile), resmi `apache/spark:3.5.5-python3` imajına pandas ve numpy ekliyor. Eklenmezse `toPandas()` çağrıları container içinde hata verir. `docker compose build && docker compose up -d --scale spark-worker=2` ile küme kalkıyor. Scriptler README'deki `docker exec ... spark-submit --driver-memory 3g` döngüsüyle çalıştırılıyor.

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
    subgraph READ["Oku (string olarak, sonra açık cast)"]
        o["orders.csv"]
        pr["order_products__prior.csv"]
        tr["order_products__train.csv"]
        p["products / aisles / departments"]
        az["amazon_grocery_reviews.csv<br/>(sütunlar İSİMLE bulunur)"]
    end
    pr & tr -->|"unionByName"| op["order_products"]
    op -->|"JOIN orders on order_id<br/>(user_id ve eval_set eklenir)"| bk["instacart_order_products<br/>eval_set KORUNUR"]
    o --> bk
    bk -->|"groupBy(user, product)<br/>c = count"| ii["instacart_interactions<br/>skor = min(5, 1+ln(2c))<br/>+ r = c−1 kontrolü"]
    az -->|"exact_index(): zipWithIndex<br/>user ve item için ayrı ayrı<br/>+ eski xxhash çakışma sayımı"| ax["amazon (sayı ID)"]
    ax -->|"groupBy(user, item)<br/>avg(rating)"| ai["amazon_interactions<br/>tekrarlı çiftler birleşir"]
    ii & ai -->|"unionByName<br/>repartition(16, user_id)<br/>persist"| un["unified"]
    un --> SK1["① Hash partition sayımı<br/>YAZMADAN ÖNCE<br/>→ partition_distribution.csv"]
    un --> KS["② Key skew<br/>top-%1 kullanıcı payı"]
    un --> W[("unified_interactions<br/>Parquet")]
    W --> SK2["③ Read split sayımı<br/>(sadece bilgi için)<br/>→ read_split_distribution.csv"]
    pr & o & az --> RAW[("data/parquet_raw/<br/>1:1 Parquet kopyaları")]
    RAW --> BM["④ CSV vs Parquet<br/>aynı tablo, aynı sorgu<br/>warm-up + 5 tekrar"]
    SK1 & KS & SK2 & BM --> J["etl_summary.json<br/>csv_vs_parquet_benchmark.csv"]
```

Önemli parçalar:

- **`inferSchema=False` + açık `cast`**: Spark'a "tipleri kendin tahmin et" demek yerine her şey metin olarak okunuyor ve tipler kod içinde belirleniyor. `inferSchema=True` olsaydı Spark tipleri anlamak için dosyayı fazladan bir kez okurdu. Sayıya çevrilemeyen değerler `null` olur ve atılır.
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
- **Holdout:** Kurallar sadece `eval_set = prior` sepetlerinden çıkarılıyor. Ardından `train` sepetleri (~131 bin, Pandas'a rahatça sığıyor) Python kümeleri (*set*) olarak çekiliyor ve her kural için `holdout_support`, `holdout_confidence` ve `holdout_lift` hesaplanıyor.
- **Ölçülmüş iddialar:** `rule_stats` alanı, sonucu muz olan kuralların payını ve organik/organik olmayan öncüllerde sonucun organik olma oranını tutuyor.
- **Aisle düzeyi:** Sepetteki ürünler reyon numaralarına çevrilip (`collect_set("aisle_id")`) daha yüksek eşiklerle (`0.05 / 0.30`) FP-Growth yeniden çalıştırılıyor.

### 2.3 `03_als.py`: Puan tahmini ve çeşitlilik

```mermaid
flowchart LR
    A[("unified_interactions")] --> S["randomSplit([0.8, 0.2], seed=42)"]
    S --> TR["train"] --> FIT["ALS.fit()<br/>rank 10, iter 10, reg 0.1"]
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
    PRI --> M3["explicit_als_r10<br/>(skor = 1+ln(2c))"]
    PRI --> M4["implicit_als_r32<br/>(ALS_RANKS ile çoklu rank)<br/>alpha=40, reg=0.1"]
    M1 & M2 & M3 & M4 --> TOP["Her model: 20,000 değerlendirme<br/>kullanıcısına Top-10 liste"]
    TRN --> RE["RankingEvaluator<br/>precisionAtK · recallAtK<br/>ndcgAtK · meanAveragePrecisionAtK"]
    TOP --> RE
    RE --> OUT["ranking_metrics.csv / .json"]
```

- **`implicitPrefs=True`, `alpha=40`, varsayılan `rank=32`**: `ALS_RANKS=10,32,64` gibi bir ortam değişkeniyle birden çok rank aynı çalıştırmada karşılaştırılabilir. Implicit ALS'de alım sayısı c, güven ağırlığına (1 + alpha·c) dönüşüyor. alpha=40, Hu ve ark. (2008) makalesindeki tipik değer.
- **`recommendForUserSubset(users, 10)`**: ALS'nin seçilen kullanıcılar için en yüksek skorlu 10 ürünü doğrudan döndüren hazır metodu.
- **Neden 20,000 kullanıcı?** 131 bin kullanıcının hepsi için 49,688 ürünü puanlamak pahalı. Rastgele (seed'li) bir örneklem, metrikleri küçük bir hata payıyla tahmin etmeye yetiyor.
- Zaten alınmış ürünler bu testte **çıkarılmıyor** ([02, bölüm 7.7](02_KAVRAMLAR_VE_YONTEMLER.md#77-öneri-kalitesini-ölçmek-sıralama-metrikleri)).

### 2.5 `04_benchmark_job.py` ve `04b_parse_eventlogs.py`: Hız ölçümü
FP-Growth ve ALS'nin hafifletilmiş birer sürümü: FP-Growth `minSupport=0.010`, ALS `maxIter=5`. Her çalıştırma birkaç dakikada bitiyor, iş her seferinde aynı. `sc.setJobGroup("fpgrowth", ...)` ve `sc.setJobGroup("als", ...)`, Spark'ın ürettiği her işi bir gruba etiketliyor. `04b` bu etiketler sayesinde event log'daki her **stage**'i (aşamayı) FP-Growth'a veya ALS'ye atayabiliyor ve şu metrikleri topluyor: görev süresi, shuffle okuma/yazma baytı, fetch wait, GC süresi, spill. Script saf Python, Spark gerektirmiyor.

> ALS'nin benchmark'taki RMSE'si ana deneydekinden yüksek çıkıyor, çünkü 10 yerine 5 iterasyon yapılıyor. Bu bilinçli bir hafifletme.

### 2.6 `08_single_node_baseline.py`: Spark'sız karşılaştırma
Pandas ile aynı sipariş-ürün verisini yüklüyor ve süreyle bellek kullanımını ölçüyor. Ardından, sık ürün çiftlerinden (pair) kesin support/confidence/lift hesaplayan küçük bir "FP-Growth benzeri" iş yapıyor. Son olarak tek-makine kütüphanelerinin (örn. *mlxtend*) isteyeceği **one-hot** matrisin boyutunu tahmin ediyor. Amaç "Spark şart" demek değil, **neyin nerede darboğaz olduğunu** sayıyla göstermek.

### 2.7 `05_plot_results.py`, `09_export_report_data.py`, `06_build_pptx.py`
- **`05`** grafikleri çiziyor: 1:1 format karşılaştırması (hata çubuklu), "hash partition vs read split" diye açıkça etiketlenmiş partition grafiği, FP-Growth kuralları, aşama bazında speedup (tekrar varsa hata çubuklu). Event log ve ranking çıktıları varsa iki ek grafik daha üretiyor. Eski formattaki çıktılarla da çalışıyor.
- **`09`** projenin "tek doğruluk kaynağı" (**single source of truth**) adımı. Bütün sayıları çıktı dosyalarından okuyup `report/generated/metrics.tex` dosyasına LaTeX makroları olarak (`\newcommand{\AlsRmseInstacart}{0.6562}` gibi), tabloları da `tab_*.tex` olarak yazıyor. Rapor ve Beamer bu dosyaları `\input` ile içeri alıyor. Eksik bir değer kırmızı **??** olarak görünüyor, yani hiçbir sayı sessizce eski kalamıyor. Grafikleri de `report/figures` ve `presentation/figures` klasörlerine kopyalıyor.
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

---

## 3. Hangi script hangi çıktıyı üretiyor?

```mermaid
flowchart LR
    s1["01_etl_parquet"] --> etl["etl_summary.json"]
    s1 --> pd["partition_distribution.csv<br/>read_split_distribution.csv"]
    s1 --> cvp["csv_vs_parquet_benchmark.csv"]
    s2["02_fpgrowth"] --> fs["fpgrowth_summary.json<br/>fpgrowth_experiments.csv"]
    s2 --> ar["association_rules.csv<br/>top_frequent_itemsets.csv"]
    s2 --> ho["holdout_rule_eval.csv<br/>aisle_association_rules.csv"]
    s3["03_als"] --> am["als_metrics.json<br/>sample_recommendations.csv"]
    s7["07_als_implicit_ranking"] --> rk["ranking_metrics.csv / .json"]
    s4["04_run_benchmarks<br/>+ 04_benchmark_job"] --> wb["worker_benchmarks.csv<br/>spark_ui_*workers.json"]
    s4 --> ev["eventlogs/"] --> s4b["04b_parse_eventlogs"] --> sm["benchmark_stage_metrics.csv"]
    s8["08_single_node_baseline"] --> sn["single_node_baseline.json"]
    etl & pd & cvp & ar & wb & sm & rk --> s5["05_plot_results"]
    s5 --> fig["figures/*.png<br/>worker_benchmarks_with_speedup.csv"]
    etl & fs & ho & am & rk & wb & sn & fig --> s9["09_export_report_data"]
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
| 8 | **Hiperparametre araması yok** | ⏳ Açık. 07, `ALS_RANKS` ile implicit ALS için birkaç `rank` denemeye izin veriyor, ama sistematik bir `CrossValidator` araması "future work" olarak kaldı. **Cross-validation** (çapraz doğrulama), veriyi k parçaya bölüp her parçayı sırayla test seti yaparak en iyi hiperparametreyi seçme yöntemi |
| 9 | **Öneri değerlendirmesi sadece RMSE'ydi** | ✅ 07: temporal split, implicit ALS, iki popülerlik baseline'ı, P@K/R@K/NDCG@K/MAP@K |
| 10 | **"Pandas'a sığmaz" iddiası test edilmemişti** | ✅ 08 bunu ölçüyor. İddia "one-hot matris sığmaz" olarak daraltıldı |
| 11 | **Docker imajında pandas yoktu** | ✅ Özel Dockerfile |

**Hâlâ geçerli sınırlılıklar** (raporda da yazıyor):
- Bütün "küme" tek fiziksel makinede çalışıyor. Ölçeklenme sonuçları ayrı sunuculara doğrudan genellenemez.
- Düzeltilmiş kod henüz tam veriyle çalıştırılmadı. Sözdizimi kontrolleri ve sentetik verili testler geçti, ama Spark scriptleri Java/PySpark olan bir makinede çalıştırılınca doğrulanmış olacak.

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
C: Toplam sürede öyle, çünkü FP-Growth'un shuffle yükü işçi sayısıyla büyüyor: Karp–Flatt metriği 0.37'den 0.81'e çıkıyor. Bütün işçiler aynı fiziksel makinenin diskini, belleğini ve loopback ağını paylaşıyor. Event log metrikleri (shuffle baytı, fetch wait, GC) hangisinin baskın olduğunu gösteriyor. Hesaplama ağırlıklı ALS ise 4 worker'da da hızlanmaya devam etti. Ayrı makinelerden oluşan bir kümede tablonun değişeceği makul bir hipotez, ama test etmedik.

**S: Ölçümleriniz ne kadar güvenilir?**
C: Her konfigürasyon 3 kez, karışık sırayla çalıştırıldı; ortalama ± standart sapma veriyoruz. Format karşılaştırması bire bir aynı tablolarda, warm-up + 5 tekrarın medyanıyla yapıldı. Rapordaki her sayı çıktı dosyalarından otomatik üretiliyor.

**S: Bu projenin derin öğrenmeyle ilgisi ne?**
C: ALS'nin öğrendiği kullanıcı ve ürün vektörleri birer **embedding**. Derin öğrenmeye dayalı öneri sistemleri (örn. *Neural Collaborative Filtering*) aynı fikirden yola çıkıp iç çarpımın yerine bir sinir ağı koyuyor. Train/test ayrımı, holdout ile genelleme testi, L2 regularization ve kare hataya dayalı loss da DL derslerindeki kavramların aynısı.

---

➡️ Bulguların kanıtlı ve çözümlü hali, ve uygulama durumu: [04_PROJE_REVIEW.md](04_PROJE_REVIEW.md)

⬅️ Başa dön: [01_PROJE_GENEL_BAKIS.md](01_PROJE_GENEL_BAKIS.md)

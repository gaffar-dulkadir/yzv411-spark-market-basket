# 05 — Ders Uyum Review'u: Projeyi YZV411E'nin Lecture ve Recitation'larına Göre İncelemek

> **Kapsam:** `review-fixes` dalındaki güncel kod (commit `13a61d5`), rapor, sunum ve Docker/kurulum dosyaları.
>
> **Ölçüt:** Bu sefer ölçüt genel "iyi mühendislik" değil, **dersin kendisi**. Proje *YZV411E Big Data Analytics* dersinin dönem projesi. Değerlendirecek kişiler de bu dersin hocası ve asistanları. Bu yüzden her bulgu, dersin materyallerinde açıkça öğretilen bir uygulamaya dayanıyor:
>
> | Kısaltma | Kaynak | İçerik |
> |---|---|---|
> | **L7** | `lecture_7.pdf`: *Spark DataFrames & Spark SQL* | şema, dosya formatları, Catalyst/`explain()`, AQE, broadcast, `partitionBy`, cache, performans kontrol listesi |
> | **L8** | `lecture_8.pdf`: *Spark MLlib* | pipeline, ALS, FP-Growth, evaluator'lar, `TrainValidationSplit`/`CrossValidator`, model kaydetme, performans ipuçları |
> | **R1** | `YZV_411E_Recitation_1.pdf` | Google Cloud kurulumu, Dataproc kümesi, Hadoop streaming |
> | **R2** | `Recit3_Part1/2.ipynb` | RDD, partition, CPU ve duvar saati süresi, `RegressionEvaluator` |
> | **R3** | `recit_xgb_modin_arrow.ipynb` | Arrow, pandas API on Spark, Modin, Dockerfile duman testi (*smoke test*) |
> | **R4** | `Recitation4_GBT.ipynb` | ayar hücresi, ön kontrol, açık şema, lazy evaluation, baseline, pandas ve Spark karşılaştırması, partition deneyi, `CrossValidator` |
> | **R5** | `Recitation5_LogisticRegression.ipynb` | stratified split, farklı seed'lerle oynaklık, düzenlileştirme ızgarası, Spark ile scikit-learn karşılaştırması |
> | **DP** | `document (6).pdf`: *Recitation 4-5 Dataproc notları* | Dataproc kümesi kurma ve silme |
>
> Ders materyalleri `D:\ITU LESSON\2026-2027\guz\big_data` klasöründe, repo dışında. Hücre ve slayt numaraları bu dosyalara göre verildi.
>
> **Önceki review'dan farkı:** [04_PROJE_REVIEW.md](04_PROJE_REVIEW.md) ölçümlerin doğruluğuna odaklanıyordu ve bulguları `review-fixes` dalında uygulandı. Bu belge bir sonraki adım: proje, dersin öğrettiği araçları ve alışkanlıkları ne kadar **gösteriyor**?
>
> Önemli bir düzeltme: [01](01_PROJE_GENEL_BAKIS.md)–[03](03_KOD_REHBERI_VE_SONUCLAR.md) arasındaki belgeler projeyi yer yer bir Deep Learning dersiyle ilişkilendiriyordu. Proje bir **Big Data** dersine ait ([D21](#d21--belgeler-projeyi-yanlış-dersle-çerçeveliyor)).

---

## 0. Yönetici özeti

Proje dersin **büyük resmini** iyi uyguluyor:
- Parquet ve sütun bazlı depolama (L7 s.20–21)
- Lazy evaluation'a uygun zamanlama: süre her zaman bir action etrafında ölçülüyor (L7 s.25, R4 hücre 12)
- MLlib'in ALS ve FP-Growth'u, `RankingEvaluator` ve zamana göre bölme (L8 s.84–90)
- `cache`/`unpersist` disiplini (L7 s.73)

Eksik olan, dersin **son iki lecture'ında ve recitation'larda tekrar tekrar gösterilen araçların** projede görünmemesi:

| Eksik | Ders kaynağı |
|---|---|
| Hiperparametre ayarı (`TrainValidationSplit`) | L8 s.91–94, R4 §11.3, R5 §11 |
| Model kaydetme | L8 s.95 |
| ALS için checkpoint dizini | L8 s.85, s.101 |
| `explain()` ile plan kanıtı ve broadcast join | L7 s.28, s.31, s.91 |
| Açık şema ve hatalı kayıt yönetimi | L7 s.16–17, s.23, R4 hücre 9 |
| `partitionBy` ile çıktı yazma | L7 s.80 |
| Arrow | R3 §4.2, R4 hücre 5 |
| Shuffle partition sayısı ve AQE deneyi | R4 §11.1, L7 s.30, s.91 |
| Dataproc üzerinde gerçek çoklu makine | R1, DP |

Kod yazımı da recitation'ların stilinden ayrışıyor: tek bir ayar noktası yok, ön kontrol yok, yorumlar iç review kodlarıyla dolu, grafiklerin ortak bir stili yok.

```mermaid
pie showData
    title 22 bulgunun önceliğe göre dağılımı
    "Yüksek (dersin yöntemi eksik)" : 8
    "Orta (dersin aracı/ölçümü eksik)" : 8
    "Düşük (yazım stili, belge)" : 6
```

**Karar:** Bulguların hepsi `course-alignment` dalında uygulanacak. Sıralama ve bağımlılıklar [bölüm 5](#5-uygulama-planı)'te.

---

## 1. Bulgu haritası: Ders konusu → proje adımı

```mermaid
flowchart LR
    subgraph L7["L7 · DataFrames & Spark SQL"]
        s1["Açık şema · bad records"]
        s2["explain · broadcast · AQE"]
        s3["partitionBy · cache"]
    end
    subgraph L8["L8 · MLlib"]
        m1["TrainValidationSplit · baseline first"]
        m2["Model save/load"]
        m3["ALS checkpoint · time split"]
    end
    subgraph REC["Recitation'lar"]
        r1["Ayar hücresi · ön kontrol · Arrow"]
        r2["pandas ve Spark aynı işlemde"]
        r3["Partition sayısı deneyi"]
        r4["Dataproc"]
    end

    s1 --> E01["01 ETL"]
    s3 --> E01
    s2 --> E01 & E02["02 FP-Growth"]
    m1 --> E03["03 ALS"] & E07["07 Ranking"]
    m2 --> E03 & E07 & E02
    m3 --> E03 & E07
    r1 --> ALL["common.py · settings.py · tüm scriptler"]
    r2 --> E08["08 Tek makine"]
    r3 --> E10["10 Spark ayar deneyi (yeni)"]
    s2 --> E10
    r4 --> E04["04 Benchmark · Dataproc"]
```

---

## 2. 🔴 Yüksek öncelik: Dersin yöntemi projede yok

### D1 — Hiperparametre ayarı hiç yapılmıyor
**Kanıt:**
- [03_als.py:88-91](../scripts/03_als.py#L88-L91): `rank=10, maxIter=10, regParam=0.1` sabit yazılmış.
- [07_als_implicit_ranking.py:66-69](../scripts/07_als_implicit_ranking.py#L66-L69): implicit ALS için tek bir `rank`, `alpha` ve `regParam` var. Hiçbiri bir doğrulama verisine göre seçilmemiş.

**Ders ne diyor:**
- L8 s.89: veri train/validation/test olarak ayrılır; "tuning on the test set gives an optimistic score".
- L8 s.91–93: `ParamGridBuilder` + `CrossValidator`/`TrainValidationSplit`. Büyük veride TVS "reliable and k× cheaper".
- L8 s.94: "Baseline first · Tune what matters (ALS: rank) · Sample, then full fit".
- R4 §11.3 ve R5 §11: aynı kalıp, `avgMetrics` tablosuyla birlikte.

**Çözüm:**
- **03:** `TrainValidationSplit(estimator=ALS, evaluator=RegressionEvaluator(rmse), trainRatio=0.8)` ile `rank` ∈ {10, 32} × `regParam` ∈ {0.05, 0.1, 0.3}. Arama train setinden alınan bir **örneklemde** yapılıyor (`TUNE_SAMPLE_FRACTION`, varsayılan 0.1), en iyi ayar tüm train setinde yeniden eğitiliyor. Izgara tablosu `als_tuning.csv` dosyasına yazılıyor.
- **07:** `RankingEvaluator`'ı TVS ile kullanmak zor, çünkü tahmin ve etiketin liste olması gerekiyor. Bu yüzden zamana dayalı **elle bir doğrulama bölmesi** kuruluyor:
  - eğitim: son-öncesi siparişler (`prior` içindeki son sipariş hariç)
  - doğrulama: her kullanıcının `prior` içindeki **son** siparişi
  - test: `train` siparişi (dokunulmamış)
  
  Izgara (`rank` × `alpha` × `regParam`) doğrulama NDCG@K'sine göre seçiliyor. Son model bütün `prior` üzerinde eğitilip test setinde **bir kez** ölçülüyor.

### D2 — ALS için checkpoint dizini yok
**Kanıt:** [common.py:31-66](../scripts/common.py#L31-L66) `setCheckpointDir` çağırmıyor.

**Ders ne diyor:** L8 s.85: "Long lineage → `sc.setCheckpointDir(...)` so `checkpointInterval` can cut it". L8 s.101: "setCheckpointDir for GBT / ALS".

**Neden önemli?** **Lineage** (soy ağacı), bir DataFrame'in hangi adımlardan üretildiğinin kaydı. ALS her iterasyonda bu ağacı uzatıyor. Checkpoint dizini yoksa `checkpointInterval=10` parametresi sessizce **yok sayılıyor**. Izgara aramasında ve yüksek `maxIter`'da yığın taşması (*StackOverflowError*) riski var.

**Çözüm:** `get_spark()` her oturumda `CHECKPOINT_DIR` adresini ayarlıyor. Varsayılan yerel kümede `<proje>/.spark-work/checkpoints`, Dataproc'ta `gs://<bucket>/checkpoints`. Eşleşme: [D14](#d14--dataproc-modu-yok-bütün-ölçeklenme-tek-makinede).

### D3 — Eğitilen modeller kaydedilmiyor
**Kanıt:** 02, 03 ve 07'de hiçbir `model.write()` çağrısı yok. Her analiz modeli yeniden eğitiyor.

**Ders ne diyor:** L8 s.95: `model.write().overwrite().save(path)` ve `ALSModel.load(path)`; "Everything is saved".

**Çözüm:** Modeller `data/models/` altına kaydediliyor:
- `als_explicit` (03'ün en iyi modeli)
- `als_implicit` (07'nin en iyi modeli)
- `fpgrowth_main` (02)

Yeni walkthrough notebook'u ([D18](#d18--recitation-tarzında-bir-anlatım-notebooku-yok)) bu modelleri **yeniden eğitmeden** yüklüyor.

### D4 — Holdout kural değerlendirmesi driver'da Python döngüsüyle yapılıyor
**Kanıt:**
- [02_fpgrowth.py:32-52](../scripts/02_fpgrowth.py#L32-L52): iç içe Python döngüsü.
- [02_fpgrowth.py:156-157](../scripts/02_fpgrowth.py#L156-L157): 131 bin sepet `toPandas()` ile driver'a çekiliyor.

**Ders ne diyor:**
- L7 s.40: "Order of preference: built-in function → SQL expression → pandas UDF → plain Python UDF".
- L7 s.91: "Never collect big data… heavy work in Spark, small result to driver".

**Çözüm:**
- Kurallar (küçük tablo) `F.broadcast` ile sepetlere bağlanıyor.
- "A öncülünün hepsi sepette mi?" kontrolü built-in `F.size(F.array_except("antecedent", "items")) == 0` ile yapılıyor.
- Sayımlar `groupBy` ile Spark'ta hesaplanıyor; driver'a sadece kural başına bir satır geliyor.

### D5 — Plan kanıtı yok ve küçük tablolar broadcast edilmiyor
**Kanıt:**
- Hiçbir scriptte `explain()` yok.
- [02_fpgrowth.py:187](../scripts/02_fpgrowth.py#L187): 49 bin satırlık ürün tablosu ile 33.8M satırlık join.
- [03_als.py:110](../scripts/03_als.py#L110): 2 satırlık `train_means` join'i.

**Ders ne diyor:**
- L7 s.28: "Reading a Plan with explain()". `Exchange` = shuffle = stage sınırı.
- L7 s.31: "Broadcast join = no shuffle".
- L7 s.91: "Measure, don't guess: use explain() and the Spark UI SQL tab".

**Çözüm:**
- `common.save_plan(df, name)` fonksiyonu fiziksel planı `explain("formatted")` biçiminde `outputs/plans/<ad>.txt` dosyasına yazıyor.
- Kaydedilen planlar: ETL join, basket `groupBy`, aisle join, holdout join, ALS baseline join.
- Küçük tablolara açık `F.broadcast(...)` ekleniyor. Planlarda `BroadcastHashJoin` ve `PartitionFilters` ([D7](#d7--çıktı-tabloları-partitionby-ile-yazılmıyor)) görünür hale geliyor. Rapor bunlardan bir alıntı yapıyor.

### D6 — CSV'ler açık şemasız okunuyor ve hatalı kayıtlar sayılmıyor
**Kanıt:**
- [01_etl_parquet.py:94-95](../scripts/01_etl_parquet.py#L94-L95): her şey string olarak okunup sonra `cast` ediliyor.
- [01_etl_parquet.py:104-121](../scripts/01_etl_parquet.py#L104-L121): `dropna` ile atılan satırların sayısı hiçbir yerde raporlanmıyor.

**Ders ne diyor:**
- L7 s.16: "Declared schema · Recommended for production pipelines".
- L7 s.17: DDL string ile şema tanımı.
- L7 s.23: `PERMISSIVE` / `DROPMALFORMED` / `FAILFAST` seçimi, "choose by use case".
- L7 s.39: "decide explicitly what null means for each column".
- R4 hücre 9: `inferSchema=True` ile açık şemanın süresi ölçülüyor.

**Çözüm:**
- Instacart tabloları için DDL şemaları tanımlanıyor. Amazon için şema **başlık satırından** kuruluyor: sütun sırası bilinmediği için isimle eşleme korunuyor ve `enforceSchema=False` ile başlık–şema uyumu Spark'a kontrol ettiriliyor.
- Okuma modu `CSV_MODE` ile seçilebiliyor (varsayılan `PERMISSIVE`).
- Her tablo için okunan, null'a düşen ve atılan satır sayıları `data_quality` alanına yazılıyor.
- `orders.csv` üzerinde `inferSchema` ile açık şemanın süresi bir kez ölçülüyor.

### D7 — Çıktı tabloları `partitionBy` ile yazılmıyor
**Kanıt:** [01_etl_parquet.py:136](../scripts/01_etl_parquet.py#L136) ve [01_etl_parquet.py:241](../scripts/01_etl_parquet.py#L241). 02 ve 07 hep `eval_set == "prior"` veya `"train"` filtresiyle okuyor, yani her seferinde bütün tabloyu tarıyor.

**Ders ne diyor:** L7 s.80: `write.partitionBy(col)`, "one sub-folder per value"; filtre bir **partition filter** olur ve diğer klasörler hiç okunmaz. L7 s.91: "Partition output wisely: low-cardinality columns".

**Çözüm:**
- `instacart_order_products` tablosu `partitionBy("eval_set")` ile yazılıyor (2 değer).
- `unified_interactions` tablosu `partitionBy("source")` ile yazılıyor (2 değer).
- [04'teki Ö8](04_PROJE_REVIEW.md#ö8--user_id-ile-partitioning-sonraki-adımlara-fayda-sağlamıyor) bulgusu ("`user_id` bölmesi sonraki adımlara fayda sağlamıyor") böylece gerçek bir faydaya dönüşüyor. Fayda planda `PartitionFilters` olarak görünüyor ([D5](#d5--plan-kanıtı-yok-ve-küçük-tablolar-broadcast-edilmiyor)).

### D8 — Explicit ALS rastgele bölmeyle değerlendiriliyor; ders zamana göre bölmeyi öneriyor
**Kanıt:** [03_als.py:81](../scripts/03_als.py#L81): `randomSplit([0.8, 0.2])`.

**Ders ne diyor:** L8 s.85: "Evaluate honestly: split by time, not randomly; implicit data → ranking metrics (RankingEvaluator)". L8 s.89: "time-dependent data: split by time instead".

**Durum:** Doğru değerlendirme zaten 07'de (temporal split + `RankingEvaluator`) yapılıyor. Ama rapor ve sunum 03'ü hâlâ "ALS'nin sonucu" diye öne çıkarıyor.

**Çözüm:**
- 03 "geçmiş sürümle karşılaştırılabilirlik için tutulan puan tahmini deneyi" olarak yeniden adlandırılıyor.
- Rapordaki ana öneri sonucu 07'nin test skoru oluyor.
- 03'ün çıktısına `split: random` etiketi ekleniyor.

---

## 3. 🟠 Orta öncelik: Dersin araçları ve ölçümleri eksik

### D9 — Spark ayarları (shuffle partition, AQE) hiç denenmemiş
**Kanıt:** [common.py:46](../scripts/common.py#L46): `shuffle.partitions` sabit 32. AQE'nin etkisi ölçülmemiş. Rapordaki "future work" listesinde duruyor ([06_build_pptx.py:376](../scripts/06_build_pptx.py#L376)).

**Ders ne diyor:**
- R4 §11.1: 1 / çekirdek / 4×çekirdek / 200 partition ile aynı iş ölçülüyor.
- L7 s.30: AQE küçük partition'ları birleştirir, join'i broadcast'e çevirir, skew'i böler.
- L7 s.91: "Tune shuffle partitions · default 200; AQE helps".

**Çözüm:** Yeni `10_spark_tuning_experiments.py`:
- Basket hazırlama ve ETL join'ini `spark.sql.shuffle.partitions` ∈ {çekirdek, 2×çekirdek, 4×çekirdek, 200} × AQE {açık, kapalı} için ölçüyor (warm-up + medyan).
- Broadcast eşiği kapalıyken ve açıkken aisle join'ini karşılaştırıyor.
- Çıktılar: `spark_tuning.csv` ve bir grafik.

### D10 — Tek makine karşılaştırması recit'lerdeki "aynı işlem, iki araç" kalıbını izlemiyor
**Kanıt:** [08_single_node_baseline.py](../scripts/08_single_node_baseline.py) sadece Pandas tarafını ölçüyor. Spark tarafının süreleri başka bir deneyden (04) geliyor ve iş birebir aynı değil.

**Ders ne diyor:**
- R4 §10: aynı 5 işlem pandas'ta ve Spark'ta `timeit` (warm-up + medyan) ile yan yana ölçülüyor, "Why is pandas faster here?" diye dürüstçe tartışılıyor.
- R3 §4: `read_csv(engine="pyarrow")` ile pandas okuması hızlandırılıyor.
- L8 s.12: "MLlib vs. scikit-learn".

**Çözüm:** 08 dört işlemi aynı veride, aynı ölçüm yöntemiyle hem Pandas'ta hem Spark'ta (`local[*]`, yani aynı makine) yapıyor ve `single_node_vs_spark.csv` tablosu üretiyor:
1. CSV okuma
2. sepet sayısı
3. ürün başına sepet sayısı
4. sık çift kuralları

Pandas okuması varsayılan ve `pyarrow` motoruyla iki kez ölçülüyor.

### D11 — Arrow açık değil ve `pyarrow` bağımlılıklarda yok
**Kanıt:** [pyproject.toml:6-13](../pyproject.toml#L6-L13) `pyarrow` içermiyor. Yine de kodda `toPandas()` 10'dan fazla yerde kullanılıyor.

**Ders ne diyor:** R3 §4.2: Arrow kapalıyken ve açıkken `toPandas` süresi ölçülüyor. R4 hücre 5: `spark.sql.execution.arrow.pyspark.enabled=true`, "faster toPandas()".

**Çözüm:**
- `pyarrow` `pyproject.toml`'a ve Dockerfile'a ekleniyor.
- `get_spark()` Arrow'u açıyor.
- `10_spark_tuning_experiments.py` Arrow'un etkisini bir `toPandas` üzerinde ölçüyor.

### D12 — Ayarlar dağınık, sihirli sayılar tekrar ediyor
**Kanıt:**
- `rank=10, maxIter=10, regParam=0.1` 03, 04 ve 07'de ayrı ayrı yazılmış ve rapora/pptx'e de elle kopyalanmış ([06_build_pptx.py:301](../scripts/06_build_pptx.py#L301)).
- Ortam değişkenleri her scriptin içinde ayrı okunuyor.

**Ders ne diyor:** R4 hücre 2 ve R5 hücre 2: "**SETTINGS: the only cell you need to edit**". `RUN_MODE`, yollar, `SEED`, model ayarları büyük harfli sabitler olarak en üstte duruyor.

**Çözüm:** Yeni `scripts/settings.py`: bütün ayarlar tek yerde, büyük harfli sabitler. Her biri ortam değişkeniyle ezilebiliyor (`env_int("ALS_RANK", 10)` gibi). Scriptler sadece buradan okuyor; 09 da ayarları rapora buradan aktarıyor.

### D13 — Ön kontrol ve oturum bilgisi yok
**Kanıt:** Java veya veri yoksa script bir Py4J ya da `AnalysisException` yığınıyla düşüyor ([run_spark.sh](../scripts/run_spark.sh) Java'yı kontrol etmiyor).

**Ders ne diyor:**
- R4 hücre 3: Java ve veri dosyası `assert` ile kontrol ediliyor, anlaşılır bir mesajla duruluyor.
- R4 hücre 5: Spark sürümü, çekirdek sayısı (`defaultParallelism`) ve UI adresi yazdırılıyor.
- L8 s.102: "the real message is the Java exception at the bottom of the Py4J traceback".

**Çözüm:**
- `common.preflight(paths)`: yerel modda Java'yı ve gereken her girdi dosyasını kontrol ediyor; eksikse ne yapılacağını söyleyerek duruyor.
- `get_spark()` açılışta Spark sürümünü, master adresini, `defaultParallelism` değerini, UI adresini ve `RUN_MODE`'u yazdırıyor.
- `run_spark.sh` `.jdk` yoksa `00_setup.sh`'ı öneriyor.

### D14 — Dataproc modu yok; bütün ölçeklenme tek makinede
**Kanıt:** README ve rapordaki sınırlılık: "all workers share one physical machine". `get_paths()` [common.py:18-24](../scripts/common.py#L18-L24) `pathlib.Path` döndürüyor. `Path("gs://b/x")` adresi `gs:/b/x`'e çeviriyor, yani kod bulut depolamaya hiç yazamıyor.

**Ders ne diyor:** R1 ve DP: dersin kümesi Google Cloud **Dataproc**. Bucket'a veri yükleme, küme kurma ve küme silme adımları anlatılıyor. R4 ve R5'te `RUN_MODE = "local" | "dataproc"`.

**Çözüm:**
- `settings.RUN_MODE` ∈ {`standalone` (varsayılan, yerel küme), `local` (`local[*]`), `dataproc`}.
- Veri yolları string URI'lar (`file://…` veya `gs://…`) olarak birleştiriliyor. Boyut ölçümü Hadoop `FileSystem` API'si üzerinden yapıldığı için yerelde ve GCS'te aynı kod çalışıyor.
- `scripts/dataproc/` altında komut dosyaları:
  - `create_cluster.sh`: R1'deki bayraklar (`pd-standard`, `--max-idle`)
  - `upload_data.sh`
  - `submit.sh`
  - `run_benchmarks.sh`: tek bir 4 worker'lı kümede `spark.executor.instances` ∈ {1, 2, 4} ve `spark.dynamicAllocation.enabled=false`. Her executor bir makinenin bütün çekirdeklerini alıyor, yani N executor ≈ N makine.
  - `delete_cluster.sh`: DP'deki "DELETE YOUR CLUSTER" uyarısı
- Benchmark grafikleri `standalone` ve `dataproc` ortamlarını ayrı serilerde gösteriyor.

### D15 — Yorumlar ve docstring'ler iç review kodlarıyla dolu
**Kanıt:** 30'dan fazla yerde "(review finding K1)", "(Ö4)", "m8:" gibi ifadeler var. Örnekler: [common.py:6](../scripts/common.py#L6), [01_etl_parquet.py:117](../scripts/01_etl_parquet.py#L117), [03_als.py:9-10](../scripts/03_als.py#L9-L10). Hoca için bu kodların bir anlamı yok.

**Ders ne diyor:** Recitation kodunun yorumları kısa ve "neden"i anlatan cümleler. Örnek, R4 hücre 10: `df = df.cache()  # keep the data in memory, because we will use it many times`.

**Çözüm:** Review kodları koddan çıkarılıyor, yerlerine sade "neden" cümleleri yazılıyor. Bulgu ve commit eşlemesi bu belgede ve [04](04_PROJE_REVIEW.md)'te kalıyor.

### D16 — Grafiklerin ortak bir stili yok
**Kanıt:** [05_plot_results.py:31-32](../scripts/05_plot_results.py#L31-L32) ve dosya genelinde her grafik kendi renklerini seçiyor (`#d95f02`, `#386cb0`, `#7570b3`, `#e41a1c` …).

**Ders ne diyor:** R4 ve R5 hücre 3: iki ana renk (`C0="#2a78d6"`, `C1="#eb6834"`) ve ortak `rcParams` (üst ve sağ kenar çizgileri kapalı, hafif grid).

**Çözüm:** `scripts/plot_style.py`: palet ve `rcParams` tek yerde, bütün grafikler buradan stil alıyor.

---

## 4. 🟡 Düşük öncelik: Yazım stili, kullanılabilirlik, belgeler

### D17 — Docker kurulumu recit'lerdeki güvenlik ve sağlamlık önlemlerini almıyor
**Kanıt:**
- [docker-compose.yml:9-11](../docker-compose.yml#L9-L11): `8080:8080` ve `7077:7077` portları **bütün ağ arayüzlerine** açık. Aynı ağdaki herkes Spark Master'a iş gönderebilir.
- [Dockerfile](../Dockerfile)'da duman testi yok.

**Ders ne diyor:**
- R2 ve R3 `start.sh`: `-p 127.0.0.1:8888:8888`, yani port sadece yerel makineye açık.
- R3 Dockerfile: "Smoke test: fail the build now, not during the recitation", yani bütün import'lar imaj üretilirken denenir.

**Çözüm:**
- Portlar `127.0.0.1:` önekiyle açılıyor.
- Dockerfile'a `pyarrow` ve bir import duman testi ekleniyor.
- Worker sayısı ve kaynakları ortam değişkenine bağlanıyor.

### D18 — Recitation tarzında bir anlatım notebook'u yok
**Kanıt:** Proje tamamen scriptlerden oluşuyor. Değerlendiren kişinin sonuçları görmesi için LaTeX derlemesi veya çıktı dosyalarını okuması gerekiyor.

**Ders ne diyor:** Bütün recitation'lar markdown açıklamalı, adım adım çalışan notebook'lar.

**Çözüm:** `notebooks/walkthrough.ipynb`, R4'ün yapısıyla:
- ayar hücresi ve ön kontrol
- Spark oturumu
- lazy evaluation ve `explain()` (bizim verimizde)
- `partitionBy` ile partition pruning
- kaydedilmiş FP-Growth ve ALS modellerini yükleyip birkaç kullanıcıya canlı öneri
- sonuç tabloları ve grafikler

Pipeline mantığı notebook'a **kopyalanmıyor**; notebook `scripts/` altındaki fonksiyonları import ediyor. Not: R3'ün de belirttiği gibi benchmark'ın notebook'ta değil script olarak kalması gerekiyor.

### D19 — Hızlı deneme modu yok; kod hiç uçtan uca çalıştırılmamış
**Kanıt:** Pipeline'ı denemenin tek yolu 1.4 GiB veriyi indirip saatlerce çalıştırmak. `review-fixes`'teki Spark kodu bu yüzden hiç çalıştırılmadı ([04 §9.2](04_PROJE_REVIEW.md#92-nasıl-doğrulandı-ve-doğrulanmadı)).

**Ders ne diyor:**
- R4 hücre 2: `SAMPLE_FRACTION`, "e.g. 0.3 = use only 30% of the rows (for slow laptops)".
- L8 s.101: "develop on a sample".

**Çözüm:**
- `SAMPLE_FRACTION` ayarı: ETL, Instacart'ta kullanıcı bazında (bir kullanıcının bütün siparişleri birlikte kalır), Amazon'da satır bazında örneklem alıyor.
- `scripts/dev/make_synthetic_data.py`: Instacart ve Amazon şemasında küçük, gerçekçi sentetik veri üretiyor.
- `scripts/dev/smoke_test.sh`: Docker içinde bütün pipeline'ı sentetik veriyle uçtan uca çalıştırıyor.

### D20 — Küçük API tercihleri
- [03_als.py:35](../scripts/03_als.py#L35): `df.rdd.isEmpty()` gereksiz yere RDD'ye iniyor. `DataFrame.isEmpty()` Spark 3.3'ten beri var (L7 s.6: "DataFrame API: you describe WHAT").
- [01_etl_parquet.py:325-328](../scripts/01_etl_parquet.py#L325-L328): özet için `orders.count()`, `products.count()` ve `amazon_raw.count()` CSV'leri **yeniden okuyor**. Bu sayılar zaten hesaplanmış durumda, tekrar kullanılmalı (L7 s.73: "cache what you reuse").
- `exact_index` içindeki `zipWithIndex`, bilinçli bir RDD kullanımı: Window ile sıra numarası vermek bütün veriyi tek partition'a toplar (L7 s.68: "a window without partitionBy moves all data into one partition"). Bu gerekçe koda yorum olarak yazılmalı.

### D21 — Belgeler projeyi yanlış dersle çerçeveliyor
**Kanıt:**
- [02 §4](02_KAVRAMLAR_VE_YONTEMLER.md#4-makine-öğrenmesinin-temel-fikirleri-deep-learning-dersiyle-bağlantı)'ün başlığı "Deep Learning dersiyle bağlantı" ve oradaki "Lecture 1/2" atıfları bir DL dersinin notlarına gidiyor.
- [02 §7.2](02_KAVRAMLAR_VE_YONTEMLER.md#72-fikir-matrix-factorization-ve-latent-factors)'de bir DL bağlantısı kutusu, [03 §6](03_KOD_REHBERI_VE_SONUCLAR.md#6-sunumda-gelebilecek-sorular-ve-cevapları)'da "Bu projenin derin öğrenmeyle ilgisi ne?" sorusu var.

**Çözüm:** Bu bölümler YZV411E'nin lecture ve recitation'larına bağlanıyor:
- MLlib iş akışı (L8 s.5)
- "MLlib vs. scikit-learn vs. Deep Learning" (L8 s.12)
- train/validation/test (L8 s.89)

Ayrıca 01–03 yeni adımları (settings, tuning, Spark ayar deneyi, Dataproc, notebook) anlatacak şekilde güncelleniyor.

### D22 — Rapor ve sunum dersin araçlarını göstermiyor
**Kanıt:** Rapor `explain()` planı, tuning tablosu, Spark ayar deneyi veya bulut ortamı içermiyor. "Future work" bölümü bunları vaat olarak listeliyor.

**Çözüm:** 09 yeni çıktıları (`als_tuning.csv`, `ranking_tuning.csv`, `spark_tuning.csv`, `single_node_vs_spark.csv`, plan alıntısı, ortam bilgisi) makrolara ve tablolara aktarıyor. Rapora ve Beamer'a "Tuning", "Spark configuration" ve "Execution plans" alt bölümleri ekleniyor; pptx'e bir slayt ekleniyor. "Future work" listesinden yapılanlar çıkarılıyor.

---

## 5. Uygulama planı

```mermaid
flowchart TD
    A["1 · settings.py + common.py<br/>D2 D11 D12 D13 D14(yol) D15 D17"] --> B["2 · 01 ETL<br/>D5 D6 D7 D19(sample) D20"]
    A --> X["dev/make_synthetic_data.py<br/>D19"]
    B --> C["3 · 02 FP-Growth<br/>D3 D4 D5"]
    B --> D["4 · 03 ALS<br/>D1 D3 D8 D20"]
    B --> E["5 · 07 Ranking<br/>D1 D3"]
    B --> F["6 · 04 Benchmark + dataproc/<br/>D14"]
    B --> G["7 · 10 Spark ayar deneyi<br/>D9 D11"]
    B --> H["8 · 08 Tek makine vs Spark<br/>D10"]
    C & D & E & F & G & H --> I["9 · 05 grafikler + plot_style<br/>D16"]
    I --> J["10 · 09 export + rapor + Beamer + pptx<br/>D22"]
    J --> K["11 · notebook<br/>D18"]
    X --> S["12 · Docker smoke test<br/>D19"]
    K & S --> L["13 · docs 01–04 + README<br/>D21"]
```

| Adım | Bulgular | Tahmini boyut |
|---|---|---|
| 1 | D2, D11, D12, D13, D14 (yol katmanı), D15, D17 | ~250 satır |
| 2 | D5, D6, D7, D19, D20 | ~150 satır |
| 3 | D3, D4, D5 | ~80 satır |
| 4 | D1, D3, D8, D20 | ~120 satır |
| 5 | D1, D3 | ~120 satır |
| 6 | D14 | ~200 satır (bash + Python) |
| 7 | D9, D11 | ~150 satır (yeni script) |
| 8 | D10 | ~100 satır |
| 9 | D16 | ~120 satır |
| 10 | D22 | ~200 satır + LaTeX |
| 11 | D18 | ~35 hücre |
| 12 | D19 | ~200 satır (üretici + smoke test) |
| 13 | D21 | belgeler |

**Doğrulama:** Bu sefer Spark kodu Docker içinde sentetik veriyle uçtan uca çalıştırılacak (D19). Dataproc betikleri, GCP hesabı ve kredi gerektirdiği için sadece sözdizimi ve parametre düzeyinde kontrol edilecek.

---

## 6. Uygulama durumu

Bütün bulgular `course-alignment` dalında uygulandı. "Doğrulama" sütunu, değişikliğin nasıl sınandığını söylüyor: **smoke** = Docker'da sentetik veriyle uçtan uca çalıştı (`scripts/dev/smoke_test.sh`), **statik** = sözdizimi/derleme kontrolü, **—** = çalıştırılamadı.

| Bulgu | Durum | Commit | Doğrulama |
|---|---|---|---|
| D1 Hiperparametre ayarı | ✅ 03: TVS (`rank × regParam`, train örneklemi); 07: zamansal validation ile `rank × alpha × reg` | `3e54ead`, `f8bbcb4` | smoke |
| D2 Checkpoint dizini | ✅ `get_spark()` her oturumda `setCheckpointDir` (yerel: `.spark-work/checkpoints`, Dataproc: `gs://.../checkpoints`) | `68b9cc6` | smoke |
| D3 Model kaydı | ✅ `data/models/{fpgrowth_main, als_explicit, als_implicit}`; notebook `load()` ile açıyor | `a209d69`, `3e54ead`, `f8bbcb4` | smoke + notebook |
| D4 Holdout Spark içinde | ✅ Kurallar broadcast, `array_except` ile eşleşme, `groupBy` ile toplama | `a209d69` | smoke (planda `BroadcastNestedLoopJoin`) |
| D5 Plan kanıtı + broadcast | ✅ `save_plan()` / `plan_facts()`, 7 plan `outputs/plans/`; ürün/reyon join'leri ve baseline join'i broadcast | `a65e2f2`…`f8bbcb4`, `f562444` | smoke |
| D6 Şema + bozuk kayıt | ✅ DDL şemalar, `mode=PERMISSIVE`, tek geçişte `data_quality` sayımı, inferSchema süresi ölçülüyor | `a65e2f2` | smoke (sentetik bozuk Amazon satırı sayıldı) |
| D7 `partitionBy` | ✅ `eval_set` ve `source`; 01 ve 07 planlarında `PartitionFilters` | `a65e2f2` | smoke |
| D8 Rastgele bölme | ✅ Bölme türü çıktıda ve raporda açıkça etiketli; zamansal değerlendirme 07'de (iki kaynağın ortak zaman ekseni yok) | `3e54ead` | smoke |
| D9 Spark ayar deneyi | ✅ `10_spark_tuning_experiments.py` (partition × AQE, join, Arrow, cache) | `5a629dc` | smoke |
| D10 pandas vs Spark | ✅ Aynı 4 işlem, aynı ölçüm; pandas pyarrow motoru | `5a629dc` | smoke |
| D11 Arrow + pyarrow | ✅ Arrow açık; `pyproject.toml`, `uv.lock`, Dockerfile'da pyarrow | `5a629dc`, `bfdfbbe`, `44a522a` | Docker derlemesinde import kontrolü |
| D12 `settings.py` | ✅ Bütün parametreler tek dosyada, env ile değiştirilebilir | `68b9cc6` | smoke (küçük ızgaralar env ile verildi) |
| D13 Preflight + banner | ✅ `preflight_java()` (JAVA_HOME dahil), açılış banner'ı | `68b9cc6`, `f562444` | smoke |
| D14 Dataproc modu | ✅ `scripts/dataproc/` (oluştur, yükle, gönder, benchmark, sil), `RUN_MODE=dataproc`, ortam bazında benchmark özetleri | `964f68b` | **statik** (`bash -n`, `py_compile`); bulutta **çalıştırılmadı** |
| D15 Review kodlu yorumlar | ✅ Scriptlerde kalmadı | `44a522a` ve önceki commit'ler | grep |
| D16 Ortak grafik stili | ✅ `plot_style.py` (C0/C1 ile başlayan, renk körlüğü kontrolünden geçmiş 4 renk) | `9b6f836` | smoke çıktısından 10 figür üretildi ve gözle kontrol edildi |
| D17 Docker sağlamlığı | ✅ Portlar `127.0.0.1`'de, worker sayısı/çekirdek/bellek parametreli, derleme sırasında import testi | `bfdfbbe` | `docker build` geçti |
| D18 Walkthrough notebook | ✅ `notebooks/walkthrough.ipynb` | `44a522a` | Hücreler Docker'da smoke verisiyle çalıştırıldı |
| D19 Hızlı deneme + smoke test | ✅ `SAMPLE_FRACTION`, `dev/make_synthetic_data.py`, `dev/smoke_test.sh` | `a65e2f2`, `bfdfbbe`, `f562444` | smoke (01→08 tüm adımlar geçti) |
| D20 Küçük API'ler | ✅ `isEmpty()`, sayımların yeniden kullanımı, `zipWithIndex` gerekçesi | `a65e2f2`, `3e54ead` | smoke |
| D21 Belgelerin çerçevesi | ✅ 01–03 Big Data dersine göre yeniden çerçevelendi ve yeni adımlarla güncellendi; README | bu belgeyle aynı commit | — |
| D22 Rapor ve sunum | ✅ Rapor: ingestion, tuning, Spark tuning, plan tablosu, Dataproc, pandas vs Spark bölümleri; Beamer +2 slayt; pptx +2 slayt; 09 yeni makro ve tablolar | `8a72820` | 09 ve 06 smoke verisiyle çalıştı; **LaTeX derlenmedi** (bu makinede TeX yok) |

**Smoke testte bulunup düzeltilen hatalar** (`f562444`): explain planında operatörlerin iki kez sayılması ve `BroadcastNestedLoopJoin`'in sayılmaması; şema çıkarımı süresine JVM ısınmasının karışması; 04b'nin benchmark dışı uygulamaları da tabloya alması; local modda çekirdek sayısının yanlış yazılması; henüz üretilmemiş LaTeX makrolarının derlemeyi durdurabilmesi (`8a72820`).

**Hâlâ yapılması gerekenler:**
1. Tam veriyle yeniden çalıştırma (01 → 10, 04, 08), ardından 05 → 09 → 06 ve LaTeX derlemesi.
2. Dataproc'ta `create_cluster.sh` → `upload_data.sh` → `run_benchmarks.sh` → `delete_cluster.sh`.
3. Gerçek sayılar geldikten sonra rapordaki yorum cümlelerinin (ör. "AQE farkın çoğunu kapatıyor") sonuçlarla uyumunun kontrolü.

---

⬅️ Diğer belgeler: [01 Genel Bakış](01_PROJE_GENEL_BAKIS.md) · [02 Kavramlar](02_KAVRAMLAR_VE_YONTEMLER.md) · [03 Kod Rehberi](03_KOD_REHBERI_VE_SONUCLAR.md) · [04 İlk Review](04_PROJE_REVIEW.md)

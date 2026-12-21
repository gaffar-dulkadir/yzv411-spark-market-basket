# 03 — Kod Rehberi, Sonuçların Yorumu ve Eleştirel Notlar

> Bu dosya projenin kodunu açıp okumak, yeniden çalıştırmak ya da sunumda sorulara cevap vermek isteyenler için yazıldı. Kavramların ne olduğu [02_KAVRAMLAR_VE_YONTEMLER.md](02_KAVRAMLAR_VE_YONTEMLER.md) dosyasında anlatılıyor. Burada onların **kodda nerede ve nasıl** kullanıldığını gösteriyoruz.
>
> Önceki dosyalar: [01_PROJE_GENEL_BAKIS.md](01_PROJE_GENEL_BAKIS.md) · [02_KAVRAMLAR_VE_YONTEMLER.md](02_KAVRAMLAR_VE_YONTEMLER.md)

## İçindekiler
1. [Çalıştırma: Küme nasıl ayağa kalkıyor?](#1-çalıştırma-küme-nasıl-ayağa-kalkıyor)
2. [Script script kod rehberi](#2-script-script-kod-rehberi)
3. [Hangi script hangi çıktıyı üretiyor?](#3-hangi-script-hangi-çıktıyı-üretiyor)
4. [Sonuçların yorumu](#4-sonuçların-yorumu)
5. [Eleştirel notlar ve sınırlılıklar](#5-eleştirel-notlar-ve-sınırlılıklar)
6. [Sunumda gelebilecek sorular ve cevapları](#6-sunumda-gelebilecek-sorular-ve-cevapları)

---

## 1. Çalıştırma: Küme nasıl ayağa kalkıyor?

Proje Python bağımlılıklarını **uv** ile yönetiyor ([pyproject.toml](../pyproject.toml)). uv, pip'e benzeyen ama çok daha hızlı çalışan bir paket ve sanal ortam (**virtual environment**: projeye özel, sistemden yalıtılmış Python kurulumu, burada `.venv/`) yöneticisi. Spark Java üzerinde çalıştığı için proje klasöründe taşınabilir bir **JDK** (*Java Development Kit*, `.jdk/` içinde OpenJDK 17) de bulunuyor. Bu ikisi sayesinde bilgisayara root yetkisiyle hiçbir şey kurmadan çalışılabiliyor.

### 1.1 Yardımcı shell scriptleri

| Script | Görevi |
|---|---|
| [scripts/cluster.sh](../scripts/cluster.sh) | `start N C M`: 1 Master ve her biri C core, M RAM'li N Worker başlatır. Tüm worker'lar Master'a kayıt olana kadar `http://127.0.0.1:8080/json/` adresini yoklar. `stop`: PID dosyalarından süreçleri kapatır. `status`: kümenin durumunu yazdırır. |
| [scripts/run_spark.sh](../scripts/run_spark.sh) | Ortam değişkenlerini (`JAVA_HOME`, `SPARK_MASTER`, `PYSPARK_PYTHON`...) ayarlar ve verilen Python scriptini `.venv` içindeki Python ile çalıştırır. |
| [scripts/04_run_benchmarks.sh](../scripts/04_run_benchmarks.sh) | 1, 2 ve 4 worker için kümeyi sırayla kurar, benchmark işini çalıştırır ve kümeyi kapatır. |

> **Environment variable** (ortam değişkeni): Programa dışarıdan verilen ayar. Kodumuz `DATA_DIR`, `OUTPUT_DIR`, `SPARK_MASTER`, `NUM_PARTITIONS` gibi değişkenleri okuyor. Böylece aynı kod hem yerel kümede hem Docker'da değiştirilmeden çalışabiliyor.

### 1.2 Benchmark döngüsü

```mermaid
sequenceDiagram
    autonumber
    participant SH as 04_run_benchmarks.sh
    participant CL as cluster.sh
    participant SP as Spark Master + Workers
    participant PY as 04_benchmark_job.py
    participant CSV as outputs/worker_benchmarks.csv

    loop W = 1, 2, 4
        SH->>CL: start W 2 2g
        CL->>SP: Master + W tane Worker başlat
        CL-->>SH: "W ALIVE worker hazır"
        SH->>SP: curl /json → spark_ui_Wworkers.json
        SH->>PY: python 04_benchmark_job.py W
        PY->>SP: FP-Growth (minSup 0.01) + ALS (maxIter 5)
        SP-->>PY: süreler + RMSE
        PY->>CSV: bir satır ekle
        SH->>CL: stop
    end
    SH-->>SH: CSV'yi ekrana bas
```

### 1.3 Komut sırası (README'den)
```bash
./scripts/cluster.sh start 2 2 2g          # 2 worker, her biri 2 core, 2 GB
./scripts/run_spark.sh scripts/01_etl_parquet.py
./scripts/run_spark.sh scripts/02_fpgrowth.py
./scripts/run_spark.sh scripts/03_als.py
./scripts/cluster.sh stop
./scripts/04_run_benchmarks.sh             # 1-2-4 worker testleri
.venv/bin/python scripts/05_plot_results.py
```
Spark Master Web UI: `http://127.0.0.1:8080`. Hangi worker'ların bağlı olduğu ve hangi işin çalıştığı buradan görülebiliyor. Rapordaki [spark_ui.jpg](../outputs/figures/spark_ui.jpg) bu sayfanın ekran görüntüsü.

---

## 2. Script script kod rehberi

### 2.1 `01_etl_parquet.py`: Temizlik, birleştirme, Parquet, ölçüm

```mermaid
flowchart TD
    subgraph READ["Oku (hepsi string olarak, inferSchema=False)"]
        o["orders.csv"]
        pr["order_products__prior.csv"]
        tr["order_products__train.csv"]
        p["products.csv"]
        az["amazon_grocery_reviews.csv"]
    end
    pr & tr -->|"unionByName"| op["order_products<br/>tipler cast edildi, null'lar atıldı"]
    o -->|"cast + dropna"| oc["orders"]
    op -->|"JOIN on order_id<br/>(user_id eklenir)"| bk["instacart_baskets<br/>repartition('user_id')"]
    oc --> bk
    bk -->|"groupBy(user, product)<br/>count, sum(reordered)"| ii["instacart_interactions<br/>skor = min(5, 1+ln(1+c+r))"]
    az -->|"xxhash64 → int + 10M offset<br/>rating 1–5 filtresi"| ai["amazon_interactions"]
    ii & ai -->|"unionByName<br/>repartition('user_id')"| un[("unified_interactions<br/>Parquet")]
    bk --> pq1[("instacart_order_products<br/>Parquet")]
    oc --> pq2[("instacart_orders")]
    p --> pq3[("instacart_products")]
    un --> SK["Skew ölçümü<br/>spark_partition_id() → groupBy → count"]
    un --> BM["CSV vs Parquet zamanlama<br/>count() ve sum/avg sorguları"]
    SK & BM --> J["etl_summary.json<br/>partition_distribution.csv"]
```

Önemli satırlar:

- **`inferSchema=False` + `.cast(IntegerType())`**: Spark'a "sütun tiplerini kendin tahmin et" demek yerine her şeyi metin olarak okuyup tipleri kendimiz belirledik. `inferSchema=True` olsaydı Spark tipleri anlamak için dosyayı fazladan bir kez okurdu. Böylece hem daha hızlı hem de daha kontrollü olduk. Sayıya çevrilemeyen değerler `null` olur ve `dropna` ile atılır.
- **`prior_raw.unionByName(train_raw)`**: Instacart'ın "prior" ve "train" sipariş tabloları aynı yapıda olduğu için alt alta eklendi. `unionByName`, sütunları sıraya göre değil **isimlerine göre** eşleştiriyor, bu yüzden daha güvenli.
- **`F.xxhash64(...)`**: Amazon'un metin ID'lerini sayıya çeviren hash fonksiyonu. `abs(...) % 50_000_000 + 10_000_000` sonucu 10M–60M aralığına sokuyor. Bu aralık 32-bit tam sayıya sığıyor ve Instacart ID'leriyle (en fazla ~206 bin) çakışmıyor.
- **`F.log1p(x)`**: `ln(1 + x)` hesaplıyor. Skor formülünün koddaki hali bu.
- **`F.spark_partition_id()`**: Her satırın hangi partition'da olduğunu döndürüyor. Skew ölçümü buna dayanıyor.
- **Zamanlama**: `time.perf_counter()` ile ölçülüyor. Spark lazy çalıştığı için ölçüm aralığının içinde mutlaka bir action (`count()`, `collect()`) bulunuyor. Aksi halde ölçülen süre sadece plan yapma süresi olurdu.

### 2.2 `02_fpgrowth.py`: Birliktelik kuralları

```python
baskets = (order_products
           .groupBy("order_id")
           .agg(F.collect_set("product_id").alias("items"))   # her siparişin ürün kümesi
           .cache())                                          # 4 deneyde tekrar kullanılacak
```
- **`collect_set`**: Bir gruptaki değerleri, tekrarları atarak bir listede topluyor. FP-Growth aynı sepette aynı ürünün iki kez geçmesini kabul etmediği için `collect_list` değil `collect_set` kullanıldı.
- **Ürün ID'si üzerinden çalışmak**: Ürün isimleri yerine tam sayı ID'ler kullanıldı. Böylece shuffle sırasında ağ üzerinden uzun metinler değil küçük sayılar taşınıyor. İsimler ancak en sonda, ilk 25–30 sonuç için `id_to_name` sözlüğüyle geri eklendi.
- **Deney döngüsü**: `configs` listesindeki 4 `(minSupport, minConfidence)` ikilisi için `FPGrowth(...).fit(baskets)` çağrılıyor. Her model için `freqItemsets` ve `associationRules` sayılıyor. Ayrıntılı çıktılar sadece ana ayar olan `(0.005, 0.20)` için kaydediliyor.
- **Çıktı tabloları**: `model.freqItemsets` sütunları `items, freq`. `model.associationRules` sütunları `antecedent, consequent, confidence, lift, support`.

### 2.3 `03_als.py`: Öneri modeli

```mermaid
flowchart LR
    A[("unified_interactions")] --> S["randomSplit([0.8, 0.2], seed=42)"]
    S --> TR["train 22.35M"] --> FIT["ALS.fit()<br/>rank 10, iter 10, reg 0.1"]
    S --> TE["test 5.59M"] --> TF["model.transform(test)<br/>cold start → drop"]
    FIT --> TF
    TF --> EV["RegressionEvaluator<br/>RMSE / MAE<br/>genel + source bazında"]
    FIT --> REC["Top-5 öneri<br/>crossJoin → left_anti → Window rank"]
    EV --> J["als_metrics.json"]
    REC --> C["sample_recommendations.csv"]
```

- **`randomSplit([0.8, 0.2], seed=42)`**: Satırları rastgele %80 ve %20 olarak ayırıyor. Seed sabit olduğu için her çalıştırmada aynı bölünme elde ediliyor.
- **`RegressionEvaluator`**: Spark MLlib'in hazır hata ölçer sınıfı. Aynı tahminler `source == "instacart"` ve `source == "amazon"` diye filtrelenip iki kaynağın RMSE'si ayrı ayrı hesaplanıyor. Projenin en öğretici sonucu bu ayrımdan çıkıyor.
- **`Window.partitionBy("user_id").orderBy(desc("prediction"))` + `row_number()`**: **Window function** (pencere fonksiyonu), satırları gruplara bölüp her grubun içinde sıralama yapmamızı sağlıyor. `groupBy`'dan farkı, satırları tek satıra indirgememesi. Burada her kullanıcının adayları kendi içinde sıralanıyor ve ilk 5'i alınıyor.

### 2.4 `04_benchmark_job.py`: Hız ölçümü işi
FP-Growth ve ALS'nin hafifletilmiş birer sürümü: FP-Growth `minSupport=0.010`, ALS `maxIter=5`. Bu sayede her çalıştırma birkaç dakika içinde bitiyor ve 1/2/4 worker karşılaştırması adil oluyor. İş her seferinde aynı. Sonuç, `worker_benchmarks.csv` dosyasına bir satır olarak **ekleniyor** (`"a"` modunda açılıyor).

> ALS'nin benchmark'taki RMSE'si (≈1.32) ana deneydekinden (1.24) yüksek. Çünkü benchmark'ta 10 yerine 5 iterasyon yapılıyor. Bu bir hata değil, bilinçli bir hafifletme.

### 2.5 `05_plot_results.py` ve `06_build_pptx.py`
- `05`: `outputs/*.json|csv` dosyalarını okuyor ve **matplotlib** (Python'un temel grafik kütüphanesi) ile 4 grafik çiziyor: CSV vs Parquet, partition dengesi, FP-Growth kuralları ve speedup. `worker_benchmarks_with_speedup.csv` dosyasını da bu script üretiyor.
- `06`: **python-pptx** kütüphanesiyle 16:9 PowerPoint sunumunu tamamen kodla oluşturuyor. Başlık, KPI kartları ve tablolar burada üretiliyor.

---

## 3. Hangi script hangi çıktıyı üretiyor?

```mermaid
flowchart LR
    s1["01_etl_parquet.py"] --> etl["etl_summary.json"]
    s1 --> pd["partition_distribution.csv"]
    s2["02_fpgrowth.py"] --> fs["fpgrowth_summary.json"]
    s2 --> fe["fpgrowth_experiments.csv"]
    s2 --> ti["top_frequent_itemsets.csv"]
    s2 --> ar["association_rules.csv"]
    s3["03_als.py"] --> am["als_metrics.json"]
    s3 --> sr["sample_recommendations.csv"]
    s4["04_run_benchmarks.sh<br/>+ 04_benchmark_job.py"] --> wb["worker_benchmarks.csv"]
    s4 --> ui["spark_ui_{1,2,4}workers.json"]
    s5["05_plot_results.py"] --> ws["worker_benchmarks_with_speedup.csv"]
    s5 --> fig["figures/*.png"]
    etl & pd & fe & ar & wb --> s5
    fig --> rep["report/ ve presentation/"]
```

---

## 4. Sonuçların yorumu

### 4.1 FP-Growth: En sık tekil ürünler
| Ürün | Support | Sepet sayısı |
|---|---|---|
| Banana | %14.7 | 491,291 |
| Bag of Organic Bananas | %11.8 | 394,930 |
| Organic Strawberries | %8.2 | 275,577 |
| Organic Baby Spinach | %7.5 | 251,705 |
| Organic Hass Avocado | %6.6 | 220,877 |

Muz neredeyse her 7 sepetten birinde var. Bu yüzden pek çok kuralın sağ tarafında (*consequent*) muz görünüyor. Muz zaten çok popüler olduğu için bu kuralların **lift** değeri düşük (≈2) kalıyor. Lift'in confidence'tan daha bilgilendirici olmasının sebebi de bu: Organic Fuji Apple → Banana kuralı en yüksek confidence'a (%37.8) sahip ama lift'i yalnızca 2.58. Cilantro → Limes ise confidence'ı daha düşük (%25.4) olmasına rağmen en yüksek lift'e (5.80) sahip ve **en "şaşırtıcı"**, yani en bilgilendirici kural.

### 4.2 ALS: Neden Instacart iyi, Amazon kötü?
```mermaid
flowchart LR
    subgraph IC["Instacart → RMSE 0.66"]
        i1["Aynı kullanıcı, aynı ürünü<br/>defalarca alıyor (yoğun veri)"]
        i2["Skor dar aralıkta<br/>(1.69 – 5.0, çoğu düşük uçta)"]
    end
    subgraph AZ["Amazon → RMSE 1.78"]
        a1["Çoğu kullanıcının 1–2 yorumu var<br/>(seyrek veri, '0-core')"]
        a2["Puanlar 1 ile 5 arasında<br/>uçlara yığılı"]
    end
    IC --> G["Genel RMSE 1.24"]
    AZ --> G
```
**0-core** şu demek: veri setinde "her kullanıcının en az k yorumu olsun" gibi bir filtre uygulanmamış (k = 0). Hiç süzülmemiş, en seyrek hal bu.

### 4.3 Öneriler neden herkese neredeyse aynı?
5 kullanıcının hepsine ilk iki sırada *Orange Energy Shots* ve *Pure Zero* önerilmiş. Rapor bunu dürüstçe belirtiyor. Bu durum, öneri sistemlerinde sık rastlanan **popularity bias** (popülerlik yanlılığı) olgusu: bazı ürünlerin vektörleri "herkesin yüksek puan verdiği" bir yöne doğru büyüyor. Bu ürünler muhtemelen az sayıda kişinin çok sık tekrar aldığı ürünler, bu yüzden skorları 5'e yakın. Raporda önerilen çözüm, implicit ALS (`implicitPrefs=True`) ve popülerlik düzeltmesi (*debiasing*).

### 4.4 Speedup
Ayrıntısı [02 / bölüm 8](02_KAVRAMLAR_VE_YONTEMLER.md#8-speedup-verimlilik-ve-neden-4-worker-bazen-daha-yavaş)'de. Özetle: **ALS hesaplama ağırlıklı olduğu için ölçekleniyor. FP-Growth ise shuffle ağırlıklı olduğu için tek makinede 2 worker'dan sonra kötüleşiyor.**

---

## 5. Eleştirel notlar ve sınırlılıklar

Kodu ve çıktıları birbiriyle karşılaştırırken dikkatimizi çeken noktalar aşağıda. Bunlar projeyi geçersiz kılmıyor, ama sunumda sorulursa hazırlıklı olmakta fayda var. Bazıları da sonraki çalışmalarda iyileştirilebilecek konular.

| # | Gözlem | Neden önemli? | Ne söylenebilir / ne yapılabilir? |
|---|---|---|---|
| 1 | **Partition sayısı tutarsız görünüyor.** Kodda varsayılan `NUM_PARTITIONS=16`, rapor ve sunum `repartition(16, "user_id")` diyor. Ama `etl_summary.json` içinde `num_partitions: 4`, `partition_distribution.csv` dosyasında da 4 partition var. | Skew ölçümü Parquet'i **tekrar okurken** yapılıyor. Spark okurken partition'ları dosya boyutuna ve core sayısına göre kendisi belirliyor, yazarken yaptığımız hash bölmesini değil. Yani 1.004 oranı büyük ihtimalle Spark'ın bayt bazlı okuma bölmelerini ölçüyor. | Rapor "when Spark read..." diyerek bunu kısmen belirtiyor. Hash dengesini doğrudan ölçmek için `repartition` sonrasında, yazmadan önce `spark_partition_id()` ile sayım yapılabilir. |
| 2 | **CSV vs Parquet testi birebir aynı tabloları okumuyor.** CSV tarafı `order_products__prior` ve `amazon` dosyalarını, Parquet tarafı ise `instacart_order_products` (prior+train) ve `unified_interactions` tablolarını okuyor. Parquet dosyaları da az önce yazıldığı için işletim sisteminin dosya önbelleğinde (*page cache*) duruyor olabilir. | 16× rakamı yön olarak doğru, çünkü Parquet'in avantajı literatürde iyi biliniyor. Ama kesin büyüklük biraz iyimser olabilir. | Aynı tabloyu iki formatta, birkaç tekrarla ve önbellek temizlenerek ölçmek daha adil olurdu. |
| 3 | **Instacart skoru yapay ve dar aralıklı.** Skor en az 1.69. Çoğu ürün 1–2 kez alındığı için değerler düşük uçta toplanıyor. | Varyansı düşük bir hedefi tahmin etmek kolaydır. Instacart RMSE'sinin (0.66) Amazon'unkinden (1.78) iyi çıkmasının bir kısmı modelin başarısından değil, bu dar aralıktan kaynaklanıyor. | "Yoğun veri" açıklaması doğru ama eksik. Hedefin standart sapması da raporlanabilir ya da her şeye ortalamayı tahmin eden basit bir **baseline** (karşılaştırma için en basit model) RMSE'si verilebilir. |
| 4 | **İki veri seti tek ALS modelinde ama hiçbir ortak kullanıcı/ürün yok.** | Matris aslında birbirine hiç bağlı olmayan iki bloktan oluşuyor. Amazon verisi Instacart önerilerine bilgi katmıyor, sadece veri hacmini (ve dolayısıyla dağıtık yükü) artırıyor. | Proje bir big data projesi olduğu için hacim zaten amaçlardan biriydi. Bu tasarım kararı progress raporunda da açıkça belirtilmiş. Sunumda "iki domain'i aynı şemaya getirdik, ama bilgi transferi beklemiyoruz" demek dürüst bir çerçeve olur. |
| 5 | **Hash çakışması ihtimali.** Amazon ID'leri `xxhash64 % 50M` ile 50 milyon olası değere indiriliyor. | Milyonlarca farklı kullanıcı varsa, **birthday paradox** (doğum günü paradoksu: çok sayıda eleman az sayıda kutuya dağıtılınca bazı kutuların çakışmasının beklenenden çok daha olası olması) yüzünden bazı farklı kullanıcılar aynı ID'yi alabilir. | Etkisi muhtemelen küçük. Çakışmasız bir çözüm, `StringIndexer` ile her ID'ye sıra numarası vermek olurdu. |
| 6 | **Benchmark'lar tek seferlik.** Her worker sayısı için bir kez ölçüm yapıldı. | Süreler çalıştırmadan çalıştırmaya birkaç saniye oynayabilir. 4-worker FP-Growth yavaşlaması (60 → 75 s) gerçek ama kesin büyüklüğü belirsiz. | 3–5 tekrar yapıp ortalama ve standart sapma raporlamak daha güvenilir olurdu. |
| 7 | **Küçük sayı farkı.** `als_metrics.json` dosyasında `eval_sec = 15.263`, final raporunda ise "16.05 seconds" yazıyor. | Raporun JSON'dan farklı bir çalıştırmadan alınmış olabileceğini düşündürüyor. | Raporu JSON'daki değerle güncellemek yeterli. |
| 8 | **Hiperparametre araması yok.** ALS için `rank`, `regParam` ve `maxIter` tek bir değerle denendi. | Daha iyi bir RMSE elde etmek mümkün olabilir. | Raporda "future work" olarak `CrossValidator` belirtilmiş. **Cross-validation** (çapraz doğrulama), veriyi k parçaya bölüp her parçayı sırayla test seti yaparak en iyi hiperparametreyi seçme yöntemi. Lecture 2'de de geçiyor. |

---

## 6. Sunumda gelebilecek sorular ve cevapları

**S: Neden Pandas yerine Spark?**
C: 33.8M + 14M satırlık veri ve bu veriler üzerinde çalışan FP-Growth ile matris ayrıştırma işlemleri tek bir makinenin RAM'ini ve tek çekirdeğini aşıyor. Spark veriyi partition'lara bölüyor ve işçilere paralel işletiyor. Ayrıca FP-Growth ve ALS'nin dağıtık sürümleri MLlib'de hazır olarak bulunuyor.

**S: Neden HDFS kullanmadınız?**
C: Tek makinede HDFS kurmak (NameNode, DataNode vb.) çok fazla yönetim yükü getiriyordu ve fayda sağlamıyordu, çünkü bütün işçiler zaten aynı diski görüyor. Bu yüzden ortak bir `/data` klasörü kullandık. Bu karar progress raporunda da gerekçesiyle belirtildi.

**S: İki veri setini neden JOIN etmediniz?**
C: Ortak bir anahtar (kullanıcı ya da ürün) yok. JOIN boş ya da anlamsız bir sonuç verirdi. Bunun yerine ikisini aynı `(user_id, item_id, interaction)` şemasına getirip UNION ile alt alta ekledik.

**S: Lift neden confidence'tan daha önemli?**
C: Confidence, B ürünü zaten popülerse yanıltıcı oluyor (muz örneği). Lift, A'nın B'yi alma olasılığını ne kadar **artırdığını** ölçüyor, yani popülerlik etkisini ayıklıyor.

**S: minSupport'u neden daha da düşürmediniz?**
C: 0.015'ten 0.005'e inince süre 51 saniyeden 231 saniyeye çıktı (≈4.5×). Daha da düşürmek kombinasyon sayısını ve süreyi üstel biçimde artırır. Ayrıca sonuçlar çok nadir, istatistiksel olarak zayıf kurallarla dolar.

**S: RMSE 1.24 iyi mi?**
C: Ölçek 1–5. Instacart tarafında 0.66 iyi bir değer. Amazon'un seyrek yapısı (çoğu kullanıcının 1–2 yorumu var) genel sonucu yukarı çekiyor. Dürüst bir değerlendirme için bunu basit bir ortalama-tahmin baseline'ıyla kıyaslamak gerekir ([bölüm 5, madde 3](#5-eleştirel-notlar-ve-sınırlılıklar)).

**S: coldStartStrategy="drop" ne işe yarıyor?**
C: Eğitimde hiç görülmemiş bir kullanıcı ya da ürün için model tahmin üretemiyor (NaN). "drop" bu satırları değerlendirmeden çıkarıyor. Aksi halde RMSE de NaN olurdu. 5.59M test satırının 4.64M'i değerlendirildi.

**S: 4 worker neden 2 worker'dan yavaş?**
C: Toplam sürede öyle, çünkü FP-Growth shuffle ağırlıklı bir iş ve 4 işçi aynı fiziksel makinenin diskini ve loopback ağını paylaşıyor. İletişim maliyeti hesaplama kazancını aştı. Hesaplama ağırlıklı ALS ise 4 worker'da da hızlanmaya devam etti (1.66×). Ayrı makinelerden oluşan gerçek bir kümede bu tablo değişirdi.

**S: Bu projenin derin öğrenmeyle ilgisi ne?**
C: ALS'nin öğrendiği kullanıcı ve ürün vektörleri birer **embedding**. Derin öğrenmeye dayalı öneri sistemleri (örn. *Neural Collaborative Filtering*) de aynı fikirden yola çıkıyor, sadece iç çarpımın yerine bir sinir ağı koyuyor. Train/test ayrımı, L2 regularization ve kare hataya dayalı loss da DL derslerindeki kavramların aynısı.

---

➡️ Bu notların genişletilmiş, kanıtlı ve çözümlü hali: [04_PROJE_REVIEW.md](04_PROJE_REVIEW.md)

⬅️ Başa dön: [01_PROJE_GENEL_BAKIS.md](01_PROJE_GENEL_BAKIS.md)

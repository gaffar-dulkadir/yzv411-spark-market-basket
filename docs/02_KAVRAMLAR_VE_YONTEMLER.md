# 02 — Kavramlar ve Yöntemler: Projede Kullanılan Her Şey, Sıfırdan

> Bu dosya projede geçen her yöntemi hiç bilmeyen birine anlatmak için yazıldı. Her bölüm aynı sırayı izliyor: önce **neden** ihtiyaç duyduk, sonra **nasıl** çalışıyor (küçük bir örnekle), en sonda **bizim projede** nasıl kullanıldı.
>
> Önceki dosya: [01_PROJE_GENEL_BAKIS.md](01_PROJE_GENEL_BAKIS.md) · Sonraki: [03_KOD_REHBERI_VE_SONUCLAR.md](03_KOD_REHBERI_VE_SONUCLAR.md)

## İçindekiler
1. [Apache Spark nasıl çalışır?](#1-apache-spark-nasıl-çalışır)
2. [Parquet: Neden CSV'den hızlı?](#2-parquet-neden-csvden-hızlı)
3. [Hash partitioning ve data skew](#3-hash-partitioning-ve-data-skew)
4. [Makine öğrenmesinin temel fikirleri (Lecture 8: MLlib)](#4-makine-öğrenmesinin-temel-fikirleri-lecture-8-mllib)
5. [Alım sayısını puana çevirmek (implicit → explicit)](#5-alım-sayısını-puana-çevirmek-implicit--explicit)
6. [FP-Growth: "Bunu alan şunu da aldı"](#6-fp-growth-bunu-alan-şunu-da-aldı)
7. [ALS: Kişiye özel öneri](#7-als-kişiye-özel-öneri)
8. [Speedup, verimlilik ve neden 4 worker bazen daha yavaş?](#8-speedup-verimlilik-ve-neden-4-worker-bazen-daha-yavaş)
9. [Kavram haritası: hepsi bir arada](#9-kavram-haritası-hepsi-bir-arada)

---

## 1. Apache Spark nasıl çalışır?

### Neden?
Bir kütüphanedeki 30 milyon kitabın sayfa sayılarını toplamanız gerektiğini düşünün. Tek başınıza yıllar sürer. 4 arkadaşınızla rafları paylaşırsanız, herkes kendi rafını toplar, en sonda 4 sayıyı toplarsınız. **Apache Spark** bilgisayarlar için bu iş bölümünü otomatik yapan bir yazılım. Biz onu Python'dan, **PySpark** kütüphanesiyle kullanıyoruz.

### Nasıl?
Spark'ta veri bir **DataFrame** olarak tutuluyor. DataFrame, Excel tablosuna benzeyen ama satırları birçok makineye dağıtılmış olabilen bir tablo. Bu tablo arka planda **partition**'lara (parçalara) bölünmüş durumda ve her partition bir **task** (görev) olarak bir worker'a gidiyor.

Spark'ın en önemli ama en az bilinen özelliği **lazy evaluation**, yani tembel değerlendirme. Spark'a "şu sütunu filtrele", "şunu grupla" dediğinizde hiçbir şey yapmıyor, sadece **plan** çıkarıyor. Bu komutlara **transformation** (dönüşüm) deniyor: `select`, `filter`, `groupBy`, `join`, `repartition`... Gerçek hesaplama ancak bir **action** (eylem) geldiğinde başlıyor. Action, Spark'tan somut bir sonuç isteyen komut: `count()` (satırları say), `collect()` (sonucu Driver'a getir), `write` (diske yaz), `toPandas()`.

Spark bu sayede bütün planı görüp optimize edebiliyor. Örneğin hiç kullanılmayan sütunları en baştan okumayabiliyor.

```mermaid
sequenceDiagram
    participant D as 🐍 Driver (Python)
    participant M as 👑 Master
    participant W1 as Worker 1
    participant W2 as Worker 2

    D->>D: df.filter(...) → sadece plan
    D->>D: .groupBy(...).agg(...) → sadece plan
    Note over D: Henüz hiçbir veri okunmadı (lazy)
    D->>M: .count() ACTION geldi, işçi lazım
    M-->>D: Worker 1 ve 2 senin
    D->>W1: Task: partition 0 ve 1'i işle
    D->>W2: Task: partition 2 ve 3'ü işle
    W1->>W1: Kendi parçasını oku, filtrele, kısmi topla
    W2->>W2: Kendi parçasını oku, filtrele, kısmi topla
    W1-->>W2: SHUFFLE: aynı anahtarlı satırları değiş tokuş et
    W2-->>W1: SHUFFLE
    W1-->>D: Kısmi sonuç
    W2-->>D: Kısmi sonuç
    D->>D: Birleştir → nihai sayı
```

### Shuffle: Dağıtık sistemlerin en pahalı adımı
Diyelim ki `groupBy("order_id")` dediniz: her siparişin ürünlerini bir araya toplamak istiyorsunuz. Ama aynı siparişin satırları farklı işçilere dağılmış olabilir. Spark bu durumda aynı `order_id`'li satırları aynı işçiye **taşımak** zorunda. İşçiler arasındaki bu yeniden dağıtım **shuffle** (karıştırma) olarak adlandırılıyor. Shuffle sırasında veri diske yazılıyor, **serialize** ediliyor (ağ üzerinden gönderilebilecek bayt dizisine çevriliyor) ve ağ üzerinden gönderiliyor. Bu yüzden yavaş. Projenin 4-worker sonucundaki yavaşlamanın ana sebebi de shuffle ([bölüm 8](#8-speedup-verimlilik-ve-neden-4-worker-bazen-daha-yavaş)).

### Cache
Aynı DataFrame'i birden çok kez kullanacaksanız Spark her seferinde baştan hesaplar (lazy olduğu için). `.cache()` ise "bunu ilk hesapladığında RAM'de tut" demek. FP-Growth scriptimizde sepet tablosu 4 farklı deneyde kullanıldığı için `cache()` edildi.

### Planı okumak: `explain()`, broadcast join ve AQE
Spark **lazy** (tembel) çalışıyor: `filter`, `join`, `groupBy` gibi **transformation**'lar sadece bir plan kuruyor; `count()`, `collect()`, `write` gibi bir **action** gelene kadar hiçbir şey hesaplanmıyor (Lecture 7). Kurulan planı `df.explain("formatted")` ile görebiliyoruz (s.28). Planda üç şeye bakıyoruz:

- **`Exchange`**: bir shuffle. Her `Exchange` verinin ağ üzerinden yeniden dağıtılması demek, yani pahalı.
- **`BroadcastHashJoin`** vs **`SortMergeJoin`** (s.31): Küçük bir tabloyla (ör. 50 bin satırlık ürün listesi) büyük bir tabloyu (33 milyon sipariş satırı) birleştirirken küçük tabloyu her işçiye **kopyalamak** (*broadcast*) büyük tabloyu hiç shuffle etmemeyi sağlar. İki taraf da büyükse Spark iki tarafı da anahtara göre shuffle edip sıralar (*sort-merge*). `F.broadcast(df)` ile Spark'a ipucu veriyoruz.
- **`PartitionFilters`**: Veri diske `partitionBy("eval_set")` ile yazıldıysa (`eval_set=prior/`, `eval_set=train/` klasörleri) `filter(eval_set == "train")` sorgusu diğer klasörü hiç okumaz. Buna **partition pruning** (bölüm budama) deniyor (s.80).

**AQE** (*Adaptive Query Execution*, uyarlamalı sorgu yürütme, s.30): Spark 3'ten beri açık. Shuffle'dan sonra gerçek veri boyutlarına bakıp planı çalışırken düzeltiyor: çok küçük parçaları birleştiriyor (*coalesce*), uygunsa join'i broadcast'e çeviriyor. `10_spark_tuning_experiments.py` bunların hepsini ölçüyor: shuffle partition sayısı × AQE açık/kapalı, sort-merge vs broadcast, Arrow ile/Arrowsuz `toPandas()`, cache vs tekrar okuma. Planlar `outputs/plans/` altına kaydediliyor.

**Arrow**: Spark'tan pandas'a veri aktarırken (`toPandas()`) satırları tek tek Python nesnesine çevirmek yerine sütun bloklarını olduğu gibi kopyalayan bir bellek formatı. `common.get_spark()` Arrow'u açıyor; bu yüzden Docker imajında ve `pyproject.toml`'da `pyarrow` var.

### Bizim projede
- Tüm ayarlar tek dosyada: [`scripts/settings.py`](../scripts/settings.py). Her ayar aynı adlı bir ortam değişkeniyle (*environment variable*) değiştirilebiliyor, ör. `SAMPLE_FRACTION=0.05` ile kullanıcıların %5'iyle hızlı deneme. Recitation notebook'larındaki "SETTINGS" hücresinin karşılığı.
- Driver bizim `scripts/0X_*.py` dosyalarımız. Nereye bağlanacakları `RUN_MODE` ile belirleniyor: `standalone` (yerel kümedeki Master, `spark://127.0.0.1:7077`), `local` (`local[*]`, küme yok, tüm çekirdekler tek süreçte) veya `dataproc` (Google Cloud'da YARN; master'ı `spark-submit` seçiyor).
- `spark.sql.shuffle.partitions = 32`: shuffle sonrasında verinin kaç parçaya bölüneceği. Varsayılan 200, 4–8 çekirdek için çok fazla; 10. adım bunu ölçüyor.
- `spark.executor.memory = 1800m`: her işçinin kullanabileceği RAM. **Executor**, Worker'ın içinde bizim işimizi fiilen çalıştıran süreç.
- Her script açılışta bir **banner** basıyor (Spark sürümü, mod, master, paralellik, veri yolu, UI adresi) ve Java kurulu değilse JVM'i başlatmadan anlaşılır bir hatayla duruyor (*preflight*).

---

## 2. Parquet: Neden CSV'den hızlı?

### Neden?
CSV düz metin. `"12345,Banana,24,4"` satırını okurken bilgisayar her karakteri tek tek okuyor, virgülleri arıyor, `"12345"` metnini sayıya çeviriyor. 33 milyon satır için bu iş çok uzun sürüyor.

### Nasıl?
**Apache Parquet** üç fikirle hızlanıyor:

**(a) Columnar storage (sütun bazlı saklama).** CSV veriyi satır satır, Parquet sütun sütun yazıyor:

```mermaid
flowchart LR
    subgraph CSV["CSV: satır satır (row-based)"]
        direction TB
        r1["1, Banana, 24, 1"]
        r2["2, Limes, 24, 0"]
        r3["3, Garlic, 16, 1"]
    end
    subgraph PQ["Parquet: sütun sütun (columnar)"]
        direction TB
        c1["id: 1, 2, 3"]
        c2["name: Banana, Limes, Garlic"]
        c3["aisle: 24, 24, 16"]
        c4["reordered: 1, 0, 1"]
    end
    Q["Sorgu: SUM(reordered)"] -.->|"Tüm satırları okumak zorunda"| CSV
    Q -.->|"Sadece bu sütunu okur ✅"| c4
```

`SUM(reordered)` gibi bir sorguda Parquet sadece `reordered` sütununu okuyor, diğer sütunların bulunduğu bölgelere hiç dokunmuyor. Buna **column pruning** (sütun budama) deniyor.

**(b) Binary + typed (ikili ve tipli).** Sayılar metin olarak değil, doğrudan sayı olarak saklanıyor. Okurken "metni sayıya çevir" adımı yok.

**(c) Compression (sıkıştırma).** Aynı sütundaki değerler birbirine benzediği için (örn. `aisle` sütununda hep 1–134 arası sayılar var) çok iyi sıkışıyorlar. Biz **Snappy** algoritmasını kullandık. Snappy en yüksek sıkıştırmayı değil, en hızlı açılmayı hedefleyen bir algoritma.

### Bizim projede: adil bir karşılaştırma nasıl yapılır?
Bir şeyin "X kat hızlı" olduğunu söylemek için **aynı işi** iki yolla yapıp karşılaştırmak gerekir. İlk sürüm bunu yapmıyordu:

| | İlk sürüm | Sorun |
|---|---|---|
| Boyut | Ham CSV (1,459 MiB) vs bütün Parquet klasörü (331 MiB) → **4.41×** | Parquet tarafında **özetlenmiş** tablolar vardı (33.8M satır → 13.9M kullanıcı-ürün çifti) ve bazı sütunlar (Amazon `timestamp`) atılmıştı. Küçülmenin bir kısmı formattan değil, veriyi azaltmaktan geliyordu |
| Sorgu süresi | 9.76 s vs 0.60 s → **16.17×** | İki taraf **farklı tabloları** okuyordu ve her biri **tek kez** ölçülmüştü |

Güncel kod (`01_etl_parquet.py`) bilimsel deneydeki "tek değişken" ilkesini uyguluyor:

```mermaid
flowchart LR
    CSV[("Ham CSV<br/>(ör. order_products__prior)")] -->|"aynı satırlar, aynı sütunlar,<br/>aynı tipler"| PQ[("1:1 Parquet kopyası<br/>data/parquet_raw/")]
    CSV --> Q1["Aynı sorgu<br/>SUM(reordered)"]
    PQ --> Q2["Aynı sorgu<br/>SUM(reordered)"]
    Q1 & Q2 --> T["1 ısınma (atılır) + 5 ölçüm<br/>medyan ± standart sapma"]
```

- **Warm-up** (ısınma): İlk çalıştırma hep yavaştır, çünkü Java kodu derleniyor (*JIT*) ve dosya henüz işletim sisteminin önbelleğinde değil. Bu çalıştırmayı atmak iki tarafı eşit şartlara getiriyor.
- **Medyan** (ortanca): 5 ölçümün ortadaki değeri. Tek bir şanssız ölçümden etkilenmez.

Pipeline'ın toplam küçülmesi (ham CSV → işlenmiş tablolar) yine raporlanıyor, ama ayrı bir sayı olarak ve "özetleme dahil" notuyla.

---

## 3. Hash partitioning ve data skew

### Neden?
Veriyi 4 işçiye böldüğünüzü düşünün ve bir işçiye 20 milyon, diğerlerine 2'şer milyon satır düşsün. Diğer üçü işini bitirip bekler, tüm iş en yavaş işçi bitirene kadar bitmez. Bu dengesizliğe **data skew** (veri çarpıklığı), en sona kalan yavaş göreve de **straggler** (geride kalan) deniyor.

### Nasıl?
**Hash partitioning**: Her satırın `user_id`'si bir **hash function**'dan geçiriliyor. Hash fonksiyonu herhangi bir değeri karışık görünen bir sayıya çeviriyor ve aynı girdi her zaman aynı sonucu veriyor. Çıkan sayının partition sayısına bölümünden kalan, satırın hangi partition'a gideceğini belirliyor:

```
partition_no = hash(user_id) mod partition_sayısı
```

```mermaid
flowchart LR
    U1["user 31310"] --> H{{"hash(user_id) mod 4"}}
    U2["user 75304"] --> H
    U3["user 151994"] --> H
    U4["user 10000123<br/>(Amazon)"] --> H
    H -->|"= 0"| P0["Partition 0"]
    H -->|"= 1"| P1["Partition 1"]
    H -->|"= 2"| P2["Partition 2"]
    H -->|"= 3"| P3["Partition 3"]
```
*(Şema 4 partition'la basitleştirildi. Kod 16 partition kullanıyor.)*

Hash çıktısı neredeyse rastgele dağıldığı için partition'lar da kendiliğinden dengeli oluyor. Önemli bir yan fayda daha var: **aynı kullanıcının bütün satırları aynı partition'a düşüyor**. Kullanıcı bazlı işlemlerde (ALS gibi) bu, shuffle ihtiyacını azaltıyor.

### Bizim projede: neyi ölçtüğünü bilmek
`repartition(16, "user_id")` ile böldük. İlk sürüm dengeyi veriyi diske **yazıp tekrar okuduktan sonra** ölçtü ve **max/min = 1.004** buldu. Ama Spark bir Parquet dosyasını okurken yazım sırasındaki bölmeyi hatırlamaz. Okuma parçalarını (**read split**) dosya **baytına** göre kendisi yeniden keser (yaklaşık "toplam bayt / çekirdek sayısı"). Bayt bazında eşit kesilen parçalar zaten eşit büyüklüktedir. Yani 1.004, hash fonksiyonumuzun başarısını değil, Spark'ın okuma davranışını gösteriyordu. Tutarsızlığın ipucu da buydu: kod 16 partition üretiyordu, ölçüm 4 parça gösteriyordu.

```mermaid
flowchart LR
    A["repartition(16, user_id)"] --> M1["✅ Güncel ölçüm:<br/>burada, yazmadan önce<br/>16 hash partition"]
    A --> W["write.parquet"] --> R["read.parquet"] --> M2["❌ Eski ölçüm:<br/>burada, bayt bazlı<br/>4 read split"]
```

Güncel kod iki şeyi ölçüyor:
1. **Hash partition dengesi:** `repartition`'dan hemen sonra, yazmadan önce.
2. **Key skew (anahtar çarpıklığı):** Hash **anahtarları** dengeler, **satırları** dengelemez. Tek bir kullanıcının çok fazla satırı varsa o kullanıcının düştüğü partition şişer. Bu yüzden en aktif %1'lik kullanıcıların toplam satırların ne kadarını taşıdığı da raporlanıyor.

> 💡 Bir ders daha: `repartition(16, "user_id")` bellekteki bölmeyi belirliyor ama `write.parquet` bu bilgiyi dosyaya kaydetmiyor. FP-Growth `order_id`'ye göre, ALS ise kendi bloklarına göre veriyi zaten yeniden dağıtıyor. Bu yüzden `user_id` ile bölmek sonraki adımları hızlandırmıyor, sadece yazma görevlerini dengeliyor. Diskte işe yarayan bölme, sonradan **filtrelenen** sütuna göre olanı: sipariş satırları `partitionBy("eval_set")`, birleşik tablo `partitionBy("source")` ile yazılıyor. `eval_set == "prior"` filtresi planda `PartitionFilters` olarak görünüyor ve `train` klasörü hiç okunmuyor ([bölüm 1](#planı-okumak-explain-broadcast-join-ve-aqe)).

---

## 4. Makine öğrenmesinin temel fikirleri (Lecture 8: MLlib)

Projenin ikinci yarısı (FP-Growth ve özellikle ALS) bir **machine learning** (makine öğrenmesi) problemi. Big Data dersinin **Lecture 8 (Spark MLlib)** notları bu işi bir **ML workflow** (iş akışı) olarak anlatıyor (s.5): veriyi hazırla → böl → modeli eğit → **validation** (doğrulama) verisinde ayar seç → **test** verisinde bir kez ölç → modeli kaydet. Bizim pipeline tam olarak bu sırayı izliyor:

```mermaid
flowchart TD
    DATA["📊 Veri<br/>(user, item, puan)"] --> SPLIT{"Train / Test Split<br/>%80 / %20"}
    SPLIT -->|"%80"| TRAIN["Training set"]
    SPLIT -->|"%20"| TEST["Test set<br/>en sonda, bir kez"]
    TRAIN --> SAMPLE["Train'den örneklem<br/>(TUNE_SAMPLE_FRACTION)"]
    SAMPLE --> TVS{"TrainValidationSplit<br/>train içinde %80 / %20"}
    GRID["Hyperparameter grid<br/>rank × regParam"] --> TVS
    TVS -->|"validation RMSE'si en iyi ayar"| BEST["Seçilen ayar"]
    BEST --> FIT["Tüm train ile yeniden eğit<br/>(refit)"]
    TRAIN --> FIT
    FIT --> SAVE["Modeli kaydet<br/>data/models/als_explicit"]
    FIT --> EVAL["Test: RMSE, MAE<br/>baseline ve varsayılan ayarla karşılaştır"]
    TEST --> EVAL
```

Her kavramın bizim projedeki karşılığı:

- **Supervised learning** (denetimli öğrenme): Modele hem girdiyi hem de doğru cevabı veriyoruz ("kullanıcı 31310, ürün 43553 → gerçek puan 4.2"), model de bu eşleşmeyi öğreniyor. Explicit ALS aslında bir **regression** (regresyon), yani sınıf değil sürekli bir sayı (puan) tahmini. FP-Growth ise doğru cevabı olmayan, **unsupervised** (denetimsiz) bir örüntü bulma yöntemi.
- **Model parameters** (model parametreleri): Modelin eğitim sırasında kendisinin ayarladığı sayılar. ALS'de bunlar her kullanıcı ve ürün için öğrenilen vektörler.
- **Hyperparameters** (hiperparametreler): Eğitimden önce **bizim** verdiğimiz ayarlar: `rank`, `maxIter`, `regParam`, implicit ALS'deki `alpha`, FP-Growth'taki `minSupport` ve `minConfidence`. Model bunları kendisi öğrenmiyor; bu yüzden ayrı bir veriyle **seçmemiz** gerekiyor.
- **Loss function** (kayıp fonksiyonu): Modelin ne kadar yanıldığını tek bir sayıyla ifade eden fonksiyon. ALS, tahmin ile gerçek puan arasındaki farkların karelerinin toplamını (artı bir ceza terimini) küçültüyor.
- **Train / validation / test** (Lecture 8, s.89): Üç ayrı rol. **Train** ile model öğrenir. **Validation** ile hiperparametreler seçilir. **Test**, seçim bittikten sonra **bir kez** kullanılır. Neden üç? Hiperparametreyi test setine bakarak seçersek test seti de "eğitime karışmış" olur ve ölçtüğümüz başarı iyimser çıkar. Bir öğrenciye sınav sorularını önceden göstermek gibi.
- **TrainValidationSplit** ve **CrossValidator** (s.91-93): MLlib'in bu seçimi otomatik yapan araçları. Her ayar için modeli eğitip validation'da bir **evaluator** (s.90, ör. `RegressionEvaluator`, RMSE) ile ölçüyorlar ve en iyisini döndürüyorlar. CrossValidator veriyi k parçaya bölüp k kez eğittiği için k kat pahalı; biz tek bölmeli `TrainValidationSplit` kullanıyoruz.
- **Önce örneklem, sonra tam veri** (s.94): Izgarayı (grid) tüm 13 milyon satırda denemek saatler sürerdi. Ders notundaki öneriyle ayarı verinin bir örnekleminde (`TUNE_SAMPLE_FRACTION`) seçiyor, sonra seçilen ayarla **tüm** train üzerinde bir kez eğitiyoruz.
- **Overfitting** (aşırı öğrenme / ezberleme): Model eğitim verisini ezberler, yeni veride kötü sonuç verir. Validation skoru train skorundan çok kötüyse bunun işareti.
- **Regularization** (düzenlileştirme): Overfitting'e karşı büyük parametre değerlerini cezalandıran ek terim: ALS'deki `regParam`. Izgaradaki 0.05 / 0.1 / 0.3 değerleri bu cezanın gücü.
- **Evaluation metric** (değerlendirme ölçütü): Explicit ALS için **RMSE** ve **MAE** ([bölüm 7.5](#75-başarıyı-ölçmek-rmse-mae-ve-baseline)), sıralama görevi için **NDCG@K** ve **Precision@K** ([bölüm 7.7](#77-öneri-kalitesini-ölçmek-sıralama-metrikleri)).
- **Model persistence** (s.95): Eğitilen modeller `model.write().overwrite().save(...)` ile `data/models/` altına kaydediliyor; walkthrough notebook'u bunları `ALSModel.load(...)` ile yeniden eğitmeden açıyor.

> 💡 **Neden MLlib, neden scikit-learn değil?** Lecture 8 (s.12) bu üçünü yan yana koyuyor: **scikit-learn** tek makinede, belleğe sığan veri için hızlı ve zengin; **MLlib** veri birden çok makineye bölündüğünde aynı algoritmaları dağıtık çalıştırıyor; derin öğrenme kütüphaneleri ise GPU'da sinir ağı eğitmek için. Bizim veri tek makineye sığıyor (bkz. 08 adımı), bu yüzden proje "pandas yetmez" demiyor; aynı kodun veri ve küme büyüdüğünde nasıl ölçeklendiğini ölçüyor. ALS'nin dağıtık çalışmaya uygun olmasının sebebi de algoritmanın kendisi: her adımda kullanıcıları (veya ürünleri) birbirinden bağımsız, kapalı formda bir **least squares** (en küçük kareler) problemiyle çözüyor, bu yüzden her executor kendi kullanıcı bloğunu ayrı hesaplayabiliyor ([bölüm 7.3](#73-alternating-least-squares-neden-alternating)).

---

## 5. Alım sayısını puana çevirmek (implicit → explicit)

### Neden?
ALS her `(kullanıcı, ürün)` çifti için bir **puan** istiyor. Amazon'da müşteri puanı kendisi vermiş: 1–5 yıldız. Buna **explicit feedback** (açık geri bildirim) deniyor. Instacart'ta ise puan yok, sadece "kaç kere aldı" bilgisi var. Bu da **implicit feedback** (örtük geri bildirim): müşteri "seviyorum" demiyor ama 20 kere alarak dolaylı olarak söylüyor.

### Nasıl?
Her `(kullanıcı, ürün)` çifti için `c` = kaç kere satın alındığı (*purchase count*). Skor:

$$\text{interaction} = \min\big(5,\; 1 + \ln(2c)\big)$$

**Neden logaritma (ln)?** 1 kere almakla 2 kere almak arasındaki fark çok anlamlı. 50 kere almakla 51 kere almak arasındaki fark ise neredeyse hiç. Logaritma büyük sayıları sıkıştırarak bu sezgiyi yakalıyor. `min(5, ...)` üst sınırı Amazon'un 5 yıldızına eşitliyor.

| c (alım) | Hesap | Skor |
|---|---|---|
| 1 | 1 + ln(2) | **1.69** |
| 2 | 1 + ln(4) | **2.39** |
| 3 | 1 + ln(6) | **2.79** |
| 10 | 1 + ln(20) | **4.00** |
| 28+ | 1 + ln(56) = 5.03 → sınır | **5.00** |

### Formül neden sadeleşti? (Veriyi tanımanın önemi)
İlk sürümdeki formül `1 + ln(1 + c + r)` idi; burada `r`, ürünün kaç kere "yeniden sipariş" (`reordered = 1`) olarak işaretlendiğiydi. Instacart'ın tanımına göre `reordered = 1`, "bu kullanıcı bu ürünü **daha önce** almıştı" demek. Bir ürünü c kez alan kullanıcının ilk alımı 0, sonraki c−1 alımı 1 olarak işaretlenir. Dolayısıyla **r her zaman c − 1**'dir ve `1 + c + r = 2c` olur. Yani "tekrar alım" sinyali yeni bilgi taşımıyordu, sadece aynı bilgiyi tekrarlıyordu. Güncel kod formülü açık haliyle yazıyor ve bu eşitliğin bütün veride sağlandığını kontrol edip raporluyor (`instacart_reorder_identity_violations`).

> ⚠️ Bu skor ayrık ve dar bir aralıkta (1.69, 2.39, 2.79, ...) ve çoğu ürün 1–2 kez alındığı için alt uçta yığılı. **Değişkenliği az olan bir hedefi tahmin etmek kolaydır.** Instacart RMSE'sinin düşük çıkmasının bir kısmı bundan kaynaklanıyor. Bu yüzden güncel kod RMSE'yi hedefin standart sapması ve basit bir baseline ile birlikte veriyor ([bölüm 7.5](#75-başarıyı-ölçmek-rmse-mae-ve-baseline)).

---

## 6. FP-Growth: "Bunu alan şunu da aldı"

### Neden?
Ödeme sayfasında "Kişniş aldınız, misket limonu da ister misiniz?" diyebilmek için hangi ürünlerin aynı sepette **sık** göründüğünü bilmemiz gerekiyor. Bu görevin adı **frequent pattern mining** (sık örüntü madenciliği) ya da **association rule mining** (birliktelik kuralı madenciliği).

### Üç temel ölçü: Support, Confidence, Lift
5 sepetlik küçük bir oyuncak örnek:

| Sepet | İçerik |
|---|---|
| S1 | ekmek, süt, yumurta |
| S2 | ekmek, süt |
| S3 | süt, yumurta |
| S4 | ekmek, süt, peynir |
| S5 | yumurta, peynir |

**Support** (destek): Bir ürünün ya da ürün grubunun (**itemset**) sepetlerin yüzde kaçında geçtiği.
- support(ekmek) = 3/5 = **0.6**
- support(süt) = 4/5 = **0.8**
- support({ekmek, süt}) = 3/5 = **0.6**

**Confidence** (güven): "A aldıysa B'yi de alma olasılığı", yani P(B | A). A → B şeklinde yazılan bu ifadeye **association rule** (birliktelik kuralı) deniyor. Soldaki A'nın adı **antecedent** (öncül), sağdaki B'nin adı **consequent** (sonuç).
- confidence(ekmek → süt) = support({ekmek, süt}) / support(ekmek) = 0.6 / 0.6 = **1.0** (ekmek alan herkes süt de almış)

**Lift** (kaldıraç): Confidence tek başına yanıltıcı olabilir. Süt zaten neredeyse herkesin sepetinde varsa (%80), "ekmek alan süt de alıyor" bilgisi pek bir şey söylemez. Lift, A'nın B'yi alma olasılığını **ne kadar artırdığını** ölçüyor:

$$\text{lift}(A \Rightarrow B) = \frac{\text{confidence}(A \Rightarrow B)}{\text{support}(B)}$$

- lift(ekmek → süt) = 1.0 / 0.8 = **1.25**: Ekmek alan biri, ortalama müşteriye göre süt alma olasılığı açısından 1.25 kat önde.
- **lift = 1**: İki ürün arasında ilişki yok, bağımsızlar.
- **lift > 1**: Birlikte alınma eğilimi var. Değer ne kadar büyükse ilişki o kadar güçlü.
- **lift < 1**: Biri alındığında öteki daha az alınıyor.

### Gerçek veriden bir hesap: Organic Cilantro → Limes
3,346,083 sepet üzerinden:
- support({Cilantro, Limes}) = 0.00555 → yaklaşık **18,570 sepette** ikisi birlikte var
- confidence = 0.254 → kişniş alanların **%25.4'ü** misket limonu da almış
- support(Limes) = 0.0438 → normalde sepetlerin sadece **%4.4'ünde** misket limonu var
- lift = 0.254 / 0.0438 = **5.80**

Kişniş alan birinin misket limonu alma ihtimali sıradan bir müşterininkinin 5.8 katı.

### FP-Growth bu sayıları nasıl hızlı buluyor?
Akla gelen ilk yöntem, tüm ürün çiftlerini ve üçlülerini tek tek saymak. 49,688 ürün için yaklaşık 1.2 milyar çift ve çok daha fazla üçlü var, yani bu yol imkânsız. Eski **Apriori** algoritması aday kombinasyonları üretip veriyi defalarca tarıyor ve bu da yavaş. **FP-Growth** (*Frequent Pattern Growth*) ise farklı bir yol izliyor:

1. Verinin üzerinden bir kez geçip her ürünün tek başına kaç kere geçtiğini sayıyor. `minSupport` altında kalan ürünleri **tamamen atıyor**.
2. Kalan sepetleri, sık ürünler önde olacak şekilde sıralayıp sıkıştırılmış bir ağaca, **FP-tree**'ye yerleştiriyor. Aynı ürünlerle başlayan sepetler ağacın aynı dalını paylaşıyor.
3. Bu ağaçtan, aday üretmeden doğrudan sık itemset'leri çıkarıyor.

Oyuncak örnekte `minSupport = 0.4` (yani en az 2 sepet) için FP-tree şöyle olur (sıklık sırası: süt 4, ekmek 3, yumurta 3, peynir 2):

```mermaid
flowchart TD
    ROOT(("null"))
    ROOT --> SUT["süt : 4"]
    ROOT --> YUM2["yumurta : 1"]
    SUT --> EKM["ekmek : 3"]
    SUT --> YUM1["yumurta : 1"]
    EKM --> YUM3["yumurta : 1"]
    EKM --> PEY1["peynir : 1"]
    YUM2 --> PEY2["peynir : 1"]
```
*S1, S2 ve S4 "süt → ekmek" dalını paylaşıyor. Bu yüzden 5 sepet, 7 düğümlük küçük bir ağaca sığdı.*

Spark MLlib bunun dağıtık sürümünü kullanıyor: **PFP** (*Parallel FP-Growth*). Her işçi ürün uzayının bir bölümüne ait küçük ağaçları kendi içinde kuruyor. Bunun için işçilerin ilgili sepet parçalarını birbirine göndermesi, yani shuffle yapması gerekiyor.

### minSupport ve minConfidence ayarı (bizim deneyler)
```mermaid
flowchart LR
    A["minSupport ↓<br/>(daha nadir kombinasyonlara da izin ver)"] --> B["Daha fazla sık itemset<br/>69 → 328"]
    B --> C["Daha fazla kural<br/>6 → 37"]
    B --> D["Daha uzun süre<br/>51 s → 231 s"]
    E["minConfidence ↑<br/>(0.20 → 0.30)"] --> F["Itemset sayısı aynı (328)<br/>ama kural 37 → 5"]
```
`minConfidence` sadece en son aşamada kuralları süzüyor, ağaç kurma maliyetini değiştirmiyor. Bu yüzden 0.20 ile 0.30 arasında süre neredeyse aynı kaldı.

### Kurallar gerçekten işe yarıyor mu? Holdout doğrulama
Kuralları bulduğumuz veriyle sınarsak, model sadece **ezberlediğini** tekrar etmiş olabilir. Bu, makine öğrenmesindeki **overfitting** kavramının aynısı ([bölüm 4](#4-makine-öğrenmesinin-temel-fikirleri-lecture-8-mllib)). Çözüm de aynı: modelin görmediği veriyle sınamak (**holdout**, kenara ayrılmış veri). Instacart bunu doğal olarak sağlıyor: her kullanıcının son siparişi (`eval_set = train`) ayrı tutulmuş.

```mermaid
flowchart LR
    P[("prior siparişler<br/>(geçmiş)")] --> FPG["FP-Growth<br/>kuralları çıkar"]
    FPG --> RU["Kurallar<br/>A → B, lift"]
    T[("train siparişleri<br/>(her kullanıcının SON sepeti)<br/>model bunları hiç görmedi")] --> EV["Her kural için:<br/>A'yı içeren son sepetlerin<br/>yüzde kaçında B de var?"]
    RU --> EV
    EV --> HL["holdout lift<br/>> 1 ise kural genelleşiyor"]
```

### Kuralların çoğu neden muzla bitiyor?
Muz sepetlerin yaklaşık %15'inde var. Lift popülerliği kısmen düzeltse de, eşiği geçebilen kuralların çoğunun sonucu yine muz oluyor. Bu "insanlar her şeyle muz alır" demek değil, "muz zaten her yerde" demek. Güncel kod bunu sayıyla raporluyor. Daha genel kalıplar için **reyon düzeyinde** (*aisle*: "taze meyve", "süt ürünleri" gibi 134 kategori) de FP-Growth çalıştırıyor. Kategoriler daha sık göründüğü için çok ürünlü kurallar da çıkabiliyor (ör. "taze meyve + paketli sebze → taze sebze").

Aynı mantıkla "organik alan organik alır" iddiası da artık bir **kontrol grubuyla** veriliyor: organik öncüllü kuralların yüzde kaçı organik ürünle bitiyor, organik olmayan öncüllülerin yüzde kaçı?

---

## 7. ALS: Kişiye özel öneri

### 7.1 Problem: Dev ve neredeyse boş bir tablo
Kullanıcıları satırlara, ürünleri sütunlara koyduğumuzu düşünelim. Her hücrede o kullanıcının o ürüne verdiği puan bulunsun. Bu tabloya **user-item matrix** (kullanıcı-ürün matrisi) deniyor:

| | 🍌 Banana | 🥑 Avocado | 🍺 IPA | 🥃 Whisky |
|---|---|---|---|---|
| **Ayşe** | 5 | 4 | ? | ? |
| **Mehmet** | ? | 5 | 4 | 5 |
| **Zeynep** | 4 | ? | ? | 1 |

Gerçekte yüz binlerce kullanıcı ve ürün var, her kullanıcı ise ürünlerin binde birini bile denememiş. Matrisin %99.9'dan fazlası boş (`?`). Bu durumun adı **sparsity** (seyreklik). Görev bu boşlukları tahmin etmek ve her kullanıcıya en yüksek tahmini alan ürünleri önermek. "Sana benzeyenlerin sevdiğini sen de seversin" mantığıyla çalışan bu yaklaşıma **collaborative filtering** deniyor.

### 7.2 Fikir: Matrix factorization ve latent factors
**Matrix factorization** (matris ayrıştırma), bu dev matrisi iki küçük matrisin çarpımı olarak yazmak demek:

$$R \;\approx\; U \times V^{T}$$

- **U**: her kullanıcı için `rank` uzunluğunda bir vektör (bizde 10 sayı)
- **V**: her ürün için yine `rank` uzunluğunda bir vektör

Bu vektörlerdeki sayılara **latent factors** (gizli faktörler) deniyor. "Gizli" denmesinin sebebi, ne anlama geldiklerini kimsenin söylememesi: model bunları veriden kendisi keşfediyor. Ama genellikle yorumlanabilir şeylere karşılık geliyorlar. 2 boyutlu bir örnekle:

| | Faktör 1 ("sağlıklı/organik") | Faktör 2 ("alkol/atıştırmalık") |
|---|---|---|
| Ayşe | 1.2 | 0.3 |
| 🥑 Avocado | 2.0 | 1.5 |

Ayşe'nin avokadoya vereceği tahmini puan bu iki vektörün **dot product**'ı (iç çarpımı: karşılıklı elemanları çarpıp toplama):

$$\hat{r} = 1.2 \times 2.0 + 0.3 \times 1.5 = 2.4 + 0.45 = \mathbf{2.85}$$

```mermaid
flowchart LR
    subgraph R["R: kullanıcı × ürün<br/>(dev, %99.9 boş)"]
        r["? 5 ? 4 ?<br/>4 ? ? ? 1<br/>? ? 5 ? ?"]
    end
    R -->|"≈"| UU
    subgraph UU["U: kullanıcı × 10"]
        u["her kullanıcıya<br/>10 sayılık bir 'zevk profili'"]
    end
    UU -->|"×"| VV
    subgraph VV["Vᵀ: 10 × ürün"]
        v["her ürüne<br/>10 sayılık bir 'özellik profili'"]
    end
    VV --> P["Boş hücre tahmini =<br/>kullanıcı vektörü · ürün vektörü"]
```

> 💡 Bu kullanıcı ve ürün vektörlerine genel olarak **embedding** de deniyor: bir nesneyi (kullanıcı, ürün, kelime), benzerlerinin uzayda birbirine yakın düştüğü bir sayı vektörüyle temsil etmek. Benzer zevkteki kullanıcıların vektörleri birbirine yakın, birlikte alınan ürünlerin vektörleri de birbirine yakın çıkıyor. MLlib'in `ALSModel`'i bu vektörleri `userFactors` ve `itemFactors` tabloları olarak saklıyor.

### 7.3 Alternating Least Squares: Neden "alternating"?
Hedefimiz, bilinen puanlar için tahmin ile gerçek arasındaki farkı küçültmek. Loss fonksiyonu:

$$\text{Loss} = \sum_{(u,i)\ \text{bilinen}} \big(r_{ui} - \mathbf{u}_u \cdot \mathbf{v}_i\big)^2 \;+\; \lambda\Big(\sum_u \|\mathbf{u}_u\|^2 + \sum_i \|\mathbf{v}_i\|^2\Big)$$

İlk terim tahmin hatalarının karelerinin toplamı. İkinci terim ise **L2 regularization**: vektörlerin aşırı büyümesini cezalandırarak ezberlemeyi engelliyor. λ, kodumuzdaki `regParam = 0.1`.

Sorun şu: hem **U** hem de **V** bilinmiyor ve çarpım halindeler. Bu durumda problem zorlaşıyor (matematikte *non-convex* problem deniyor). ALS'nin hilesi şu:

- **V'yi sabit tutarsanız**, her kullanıcı vektörünü bulmak sıradan bir **linear regression** (doğrusal regresyon) problemine dönüşüyor. Bu problemin tek bir formülle tam çözümü var: **least squares** (en küçük kareler).
- Sonra **U'yu sabit tutup** V'yi aynı şekilde çözüyorsunuz.
- Bu iki adımı **sırayla tekrarlıyorsunuz** (*alternating* = dönüşümlü).

```mermaid
flowchart TD
    S["Başlangıç: U ve V rastgele"] --> A["Adım A: V sabit<br/>Her kullanıcı için en iyi u'yu<br/>least squares ile çöz"]
    A --> B["Adım B: U sabit<br/>Her ürün için en iyi v'yi<br/>least squares ile çöz"]
    B --> C{"maxIter (10) tura<br/>ulaşıldı mı?"}
    C -->|"Hayır"| A
    C -->|"Evet"| E["Eğitilmiş model<br/>U ve V hazır"]
```

**Neden dağıtık çalışmaya çok uygun?** Adım A'da her kullanıcının vektörü diğer kullanıcılardan **bağımsız** olarak hesaplanıyor. 1 milyon kullanıcı varsa 1 milyon küçük problem aynı anda farklı işçilerde çözülebiliyor. Kodumuzdaki `numUserBlocks=16`, `numItemBlocks=16` ayarları kullanıcıları ve ürünleri 16'şar bloğa bölüp işçilere dağıtıyor. ALS'nin 4 worker'da hızlanmaya devam etmesinin sebebi de bu.

### 7.4 Bizim ALS ayarlarımız
| Parametre | Değer | Anlamı |
|---|---|---|
| `rank` | ızgaradan seçiliyor (`ALS_RANK_GRID`, varsayılan 10, 32) | Her kullanıcı ve ürün kaç latent factor ile temsil ediliyor |
| `maxIter` | 10 | A–B döngüsü 10 tur dönüyor (benchmark'ta 5) |
| `regParam` | ızgaradan seçiliyor (`ALS_REG_GRID`, varsayılan 0.05, 0.1, 0.3) | L2 regularization gücü (λ) |
| `nonnegative` | True | Faktörler negatif olamaz. Böylece yorumlanması kolaylaşıyor |
| `coldStartStrategy` | "drop" | Aşağıda açıklanıyor |
| `seed` | 42 | Rastgele başlangıcın her çalıştırmada aynı olması, yani sonuçların tekrarlanabilmesi (**reproducibility**) için |

**Ayar nasıl seçiliyor?** [Bölüm 4](#4-makine-öğrenmesinin-temel-fikirleri-lecture-8-mllib)'teki akışla: train'in bir örnekleminde `TrainValidationSplit` her `rank × regParam` kombinasyonunu deniyor (`outputs/als_tuning.csv`), en iyisi tüm train'de yeniden eğitiliyor ve `data/models/als_explicit` altına kaydediliyor. Test setinde **üç** model aynı satırlarda karşılaştırılıyor: ortalama baseline, varsayılan ayar (rank 10, regParam 0.1) ve seçilen ayar (`outputs/als_results.csv`). ALS uzun döngülerde soy ağacı (*lineage*) şişmesin diye ara sonuçları bir **checkpoint** klasörüne yazıyor (`spark.sparkContext.setCheckpointDir`, Lecture 8 s.85).

Bu bölmenin **rastgele** (`randomSplit`) olduğuna dikkat: puan tahmininde iki kaynağın ortak bir zaman ekseni yok. Zamana göre bölme sıralama görevinde ([bölüm 7.7](#77-öneri-kalitesini-ölçmek-sıralama-metrikleri)) yapılıyor.

**Cold start problem** (soğuk başlangıç problemi): Bir kullanıcı ya da ürün test setinde var ama eğitim setinde hiç yoksa, model onun için bir vektör öğrenmemiş demektir ve tahmin `NaN` (*Not a Number*, tanımsız) olur. `"drop"` bu satırları değerlendirmeden çıkarıyor. Bizde 5,590,165 test satırının **4,635,273**'ü değerlendirildi, yani yaklaşık %17'si cold start yüzünden düştü.

### 7.5 Başarıyı ölçmek: RMSE, MAE ve baseline
Test setindeki her satır için gerçek puan $r$ ve tahmin $\hat r$ olsun:

$$\text{MAE} = \frac{1}{n}\sum |r - \hat r| \qquad \text{RMSE} = \sqrt{\frac{1}{n}\sum (r - \hat r)^2}$$

- **MAE** (*Mean Absolute Error*, ortalama mutlak hata): "Ortalama kaç puan şaşıyoruz?" sorusunun cevabı. İlk çalıştırmada **0.87**.
- **RMSE**: Hataların karesini aldığı için **büyük hataları daha çok cezalandırıyor**. İlk çalıştırmada **1.24**. RMSE'nin MAE'den belirgin büyük olması, arada bir büyük hatalar yapıldığını gösteriyor (özellikle Amazon tarafında).

Örnek: Gerçek puanlar [5, 3, 4], tahminler [4, 3, 2] → hatalar [1, 0, 2] → MAE = 1.0, RMSE = √((1+0+4)/3) = √1.67 = **1.29**.

**Baseline** (karşılaştırma modeli): "RMSE 0.66" tek başına hiçbir şey söylemez. Hiç öğrenmeyen, herkese eğitim setinin ortalamasını tahmin eden bir model ne kadar hata yapıyor? Güncel kod bu baseline'ı **aynı test satırlarında** hesaplıyor. Hedefin standart sapmasını da veriyor; ortalamayı tahmin eden modelin RMSE'si yaklaşık bu değere eşittir. ALS bu değerin belirgin şekilde altına inemiyorsa öğrendiği çok az şey vardır. Ayrıca cold start yüzünden atılan test satırlarının oranı kaynak bazında raporlanıyor. Amazon'da tek yorumlu kullanıcılar çoğunlukla atıldığı için kalan test seti olduğundan daha "kolay" olabilir.

### 7.6 Öneri üretmek
Model eğitildikten sonra bir kullanıcıya öneri şöyle üretiliyor:

```mermaid
flowchart LR
    U["Kullanıcılar<br/>200 rastgele (çeşitlilik ölçümü)<br/>+ az/orta/çok aktif gruplardan 2'şer (vitrin)"] --> CJ["crossJoin<br/>kullanıcı × aday ürünler"]
    P["Instacart kataloğu<br/>(isteğe bağlı: ≥50 farklı alıcısı olanlar)"] --> CJ
    CJ --> LA["left_anti join<br/>zaten aldıklarını çıkar"]
    LA --> T["model.transform<br/>her çift için puan tahmini"]
    T --> RK["Kullanıcı başına sırala<br/>row_number()"]
    RK --> TOP["İlk 5'i al → Top-5 öneri"]
```
- **crossJoin**: iki tablonun her satırını birbiriyle eşleştirmek (ör. 200 kullanıcı × 49,688 ürün ≈ 10 milyon aday).
- **left_anti join**: sol tablodan, sağ tabloda karşılığı **olan** satırları atmak. Burada "zaten satın alınmış ürünleri önerme" anlamına geliyor.

**Çeşitlilik sorunu:** İlk sürüm sadece en aktif 5 kullanıcıya öneri üretti ve 25 öneride yalnızca **7 farklı ürün** vardı: herkese neredeyse aynı liste. Muhtemel sebep, çok az kişinin çok sık aldığı ürünlerin (enerji içeceği, özel bir bira) yüksek skor alması. Spark ALS, regularization'ı ürünün etkileşim sayısıyla ölçekliyor; az etkileşimli ürünlerin vektörleri bu yüzden kolayca aşırı uyum gösterebiliyor. Güncel kod iki ölçüm veriyor: **catalog coverage** (önerilen farklı ürün sayısının katalog boyutuna oranı) ve **Jaccard benzerliği** (iki kullanıcının listesinin ortak ürün oranı; 1 = aynı liste). Bunları filtreli ve filtresiz olarak karşılaştırıyor.

### 7.7 Öneri kalitesini ölçmek: sıralama metrikleri
RMSE "puanı ne kadar doğru tahmin ettik?" sorusunu cevaplıyor. Ama bir öneri sisteminin asıl işi, kullanıcının **gerçekten alacağı ürünleri listenin en üstüne koymak**. Bunu ölçmek için soruyu değiştiriyoruz:

> Kullanıcının geçmiş siparişlerine (`prior`) bakarak, **son siparişinde** (`train`) hangi ürünlerin olacağını tahmin et. Her kullanıcı için 10 ürünlük bir liste ver.

Bu göreve **next-basket prediction** (bir sonraki sepeti tahmin etme) deniyor. Zamana göre bölme (**temporal split**) olduğu için gelecek bilgisi geçmişe sızmıyor. Rastgele bölmede (`randomSplit`) ise bu garanti yok.

Implicit ALS'nin ayarlarını (`rank`, `alpha`, `regParam`) seçmek için test siparişine bakamayız. Bu yüzden zamanı bir adım daha geriye kaydırıp bir **validation** siparişi oluşturuyoruz:

```mermaid
flowchart LR
    subgraph U["Bir kullanıcının siparişleri (zamana göre)"]
        direction LR
        O1["1. sipariş"] --> O2["..."] --> OK["sondan bir önceki<br/>(son prior)"] --> OT["son sipariş<br/>(eval_set = train)"]
    end
    O1 -.->|"ayar seçimi: eğitim"| TUNE["tuning-train"]
    OK -.->|"ayar seçimi: ölçüm"| VAL["validation<br/>NDCG@10 ile en iyi ayar"]
    OT -.->|"bir kez, en sonda"| TEST["test"]
```

Seçilen ayarla model tüm `prior` siparişlerle yeniden eğitiliyor ve test siparişinde bir kez ölçülüyor. Izgara sonuçları `outputs/ranking_tuning.csv`'de, model `data/models/als_implicit` altında.

Kullanılan **ranking metrics** (sıralama metrikleri), K = 10 için:

| Metrik | Ne soruyor? | Örnek: liste [süt, muz, ekmek, ...], gerçek sepet {muz, yumurta} |
|---|---|---|
| **Precision@K** | Listedeki 10 ürünün kaçı gerçekten alındı? | 1/10 = 0.10 |
| **Recall@K** | Gerçek sepetteki ürünlerin kaçını yakaladık? | 1/2 = 0.50 |
| **NDCG@K** | Doğru ürünler listenin **ne kadar üstünde**? (1. sıra, 10. sıradan değerli) | muz 2. sırada → 1'den biraz düşük bir skor |
| **MAP@K** | Doğru ürünlerin sıralarına göre ortalama kesinlik | |

Karşılaştırılan modeller:

```mermaid
flowchart TD
    G["global_popularity<br/>herkese en çok satan 10 ürün<br/>(en basit baseline)"]
    PP["personal_popularity<br/>herkese KENDİ en çok aldığı 10 ürün<br/>(güçlü baseline: sepetlerin çoğu tekrar alım)"]
    EX["explicit_als<br/>03 ile aynı ayarlar, prior verisiyle eğitilir<br/>puanı tahmin etmeye göre optimize"]
    IM["implicit_als<br/>implicitPrefs=True: alım sayısını 'güven' olarak kullanır"]
    G & PP & EX & IM --> E["Aynı 20,000 kullanıcı<br/>aynı metrikler"]
```

**Implicit ALS** (Hu, Koren & Volinsky, 2008): Explicit ALS "kullanıcı bu ürüne kaç puan verir?" diye sorar. Implicit ALS ise "kullanıcı bu ürünü **tercih ediyor mu** (aldı mı)?" diye sorar ve alım sayısını bu tercihten ne kadar **emin** olduğumuzun ölçüsü (*confidence*) olarak kullanır. Hiç alınmamış ürünler de "muhtemelen tercih etmiyor, ama emin değiliz" olarak modele girer. Satın alma verisi için doğru araç bu.

> 💡 Bu bölümde zaten alınmış ürünler listeden **çıkarılmıyor**. Market alışverişinde sepettekilerin çoğu tekrar alımdır; "her hafta süt alıyor" bilgisini kullanmamak yanlış olur. Bu yüzden "herkese kendi favorilerini öner" (personal popularity) çok güçlü bir rakip. Bir modelin işe yaradığını söyleyebilmek için onu geçmesi gerekir.

---

## 8. Speedup, verimlilik ve neden 4 worker bazen daha yavaş?

### Tanımlar
- **Speedup** (hızlanma): $S_p = T_1 / T_p$. 1 worker'daki süreyi p worker'daki süreye bölüyoruz.
- **Efficiency** (verimlilik): $E_p = S_p / p$. Eklediğimiz her worker'dan ne kadar fayda aldığımızı gösteriyor. %100 ideal durum.

İlk çalıştırma (tek ölçüm):

| Worker | Toplam süre | Speedup | Verimlilik |
|---|---|---|---|
| 1 | 198.7 s | 1.00× | %100 |
| 2 | 134.6 s | 1.48× | %74 |
| 4 | 142.1 s | 1.40× | %35 |

### Güvenilir ölçüm: tekrar, karışık sıra, hata çubuğu
Tek bir ölçüm şans eseri hızlı ya da yavaş olabilir. Ölçümler hep aynı sırayla (1 → 2 → 4) yapılırsa, sonradan gelenler önbellekten faydalanmış olabilir. Güncel `04_run_benchmarks.sh` her worker sayısını **3 kez**, her turda **karışık sırayla** çalıştırıyor. Sonuçlar **ortalama ± standart sapma** olarak veriliyor; grafikteki hata çubukları bu standart sapmayı gösteriyor.

### Neden ideal (2×, 4×) olmuyor?
**Amdahl's Law** (Amdahl yasası): Bir işin bir kısmı her zaman sıralı (paralelleştirilemez) olarak çalışır. Driver'ın plan yapması, sonuçları toplaması ve işçilerin başlatılması bu kısma örnek. Bu kısım ne kadar büyükse, işçi sayısını artırmanın faydası o kadar hızlı tükenir.

Bunun üstüne bir de **iletişim maliyeti** geliyor:

```mermaid
flowchart TD
    W["Worker sayısı ↑"] --> C1["Hesaplama işçi başına ↓<br/>(iyi 👍)"]
    W --> C2["İşçiler arası shuffle ↑<br/>(kötü 👎)"]
    C2 --> X["Tek makinede tüm işçiler<br/>AYNI diski ve AYNI loopback ağını paylaşıyor"]
    X --> Y["FP-Growth: shuffle ağır<br/>→ 4 worker'da yavaşladı (60 s → 75 s)"]
    C1 --> Z["ALS: hesaplama ağır, bloklar bağımsız<br/>→ 4 worker'da hızlanmaya devam (75 s → 67 s)"]
```

**Loopback ağı**, bir bilgisayarın kendi kendisiyle konuştuğu sanal ağ (127.0.0.1). Bizim 4 "makinemiz" aslında aynı makinede çalışan 4 süreç olduğu için gerçek bir ağ kazancı yok, sadece ek koordinasyon yükü var. Bir de bellek konusu var: 4 × 2 GB worker + 3 GB driver = 15 GB'lık makinenin 11 GB'ı. Ayrı sunuculardan oluşan bir kümede FP-Growth'un daha iyi ölçekleneceği makul bir **hipotez**, ama test edilmedi. Rapor da artık bunu bir sonuç olarak değil, hipotez olarak sunuyor.

### Karp–Flatt metriği: "sorun sabit mi, büyüyor mu?"
Amdahl yasasına göre işin sabit bir kısmı (*e*) paralelleştirilemez. Ölçülen speedup'tan bu kısmı geri hesaplayabiliriz (**Karp–Flatt metriği**):

$$e_p = \frac{1/S_p - 1/p}{1 - 1/p}$$

Fikir şu: Amdahl haklıysa *e* her p için **aynı** çıkmalı. *e*, p arttıkça **büyüyorsa** sorun sabit bir sıralı kısım değildir; işçi ekledikçe artan bir yük vardır (iletişim, koordinasyon). İlk çalıştırmanın verisiyle:

| Aşama | p = 2 | p = 4 |
|---|---|---|
| FP-Growth | 0.37 | **0.81** |
| ALS | 0.34 | 0.47 |

FP-Growth'ta *e* iki kattan fazla artıyor. Bu, shuffle yükü hipotezini destekleyen sayısal bir kanıt.

### Event log: tahmin yerine ölçüm
Spark her görev için ayrıntılı bir günlük (**event log**) tutabiliyor: kaç bayt shuffle edildi, ağdan veri beklemekle (**fetch wait**) ne kadar zaman geçti, Java'nın kullanılmayan belleği temizlemesi (**GC**, *garbage collection*) ne kadar sürdü, belleğe sığmayan veri diske taşındı mı (**spill**). Güncel benchmark FP-Growth ve ALS'yi ayrı **job group**'larda (iş grupları) çalıştırıyor ve `04b_parse_eventlogs.py` bu metrikleri aşama ve worker sayısına göre topluyor. "4 worker'da FP-Growth neden yavaşladı?" sorusu böylece tahminle değil, ölçümle cevaplanıyor.

---

## 9. Kavram haritası: hepsi bir arada

```mermaid
mindmap
  root((Market Basket +<br/>Recommendation<br/>with Spark))
    Big Data altyapısı
      Apache Spark / PySpark
        Driver · Master · Worker
        Partition · Task · Shuffle
        Lazy evaluation · Cache
      Depolama
        CSV → Parquet
        Columnar · Snappy
        Column pruning
      Dağıtım
        Hash partitioning
        Yazmadan önce ölç
        Key skew
      Ölçeklenme
        Speedup · Efficiency
        Amdahl · Karp-Flatt
        Event log · shuffle · GC
      Ölçüm disiplini
        Like-for-like karşılaştırma
        Warm-up · tekrar · medyan
        Baseline
    Veri
      Instacart · implicit
      Amazon · explicit
      UNION · ortak schema
    FP-Growth
      Support
      Confidence
      Lift
      FP-tree · PFP
      Holdout doğrulama
      Aisle düzeyi kurallar
    ALS
      User-item matrix · sparsity
      Matrix factorization
      Latent factors = embedding
      L2 regularization
      Cold start
      RMSE · MAE · baseline
      Coverage · Jaccard
    Ranking
      Next-basket · temporal split
      Implicit ALS
      Precision@K · NDCG@K
      Popularity baselines
```

---

➡️ **Devam:** [03_KOD_REHBERI_VE_SONUCLAR.md](03_KOD_REHBERI_VE_SONUCLAR.md): her script satır satır ne yapıyor, sonuçlar nasıl yorumlanmalı, nerelerde dikkatli olmalı.

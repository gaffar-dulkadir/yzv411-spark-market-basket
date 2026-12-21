# 02 — Kavramlar ve Yöntemler: Projede Kullanılan Her Şey, Sıfırdan

> Bu dosya projede geçen her yöntemi hiç bilmeyen birine anlatmak için yazıldı. Her bölüm aynı sırayı izliyor: önce **neden** ihtiyaç duyduk, sonra **nasıl** çalışıyor (küçük bir örnekle), en sonda **bizim projede** nasıl kullanıldı.
>
> Önceki dosya: [01_PROJE_GENEL_BAKIS.md](01_PROJE_GENEL_BAKIS.md) · Sonraki: [03_KOD_REHBERI_VE_SONUCLAR.md](03_KOD_REHBERI_VE_SONUCLAR.md)

## İçindekiler
1. [Apache Spark nasıl çalışır?](#1-apache-spark-nasıl-çalışır)
2. [Parquet: Neden CSV'den 16 kat hızlı?](#2-parquet-neden-csvden-16-kat-hızlı)
3. [Hash partitioning ve data skew](#3-hash-partitioning-ve-data-skew)
4. [Makine öğrenmesinin temel fikirleri (Deep Learning dersiyle bağlantı)](#4-makine-öğrenmesinin-temel-fikirleri-deep-learning-dersiyle-bağlantı)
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

### Bizim projede
- Driver bizim `scripts/0X_*.py` dosyalarımız. Her biri `SparkSession.builder...master("spark://127.0.0.1:7077")` ile Master'a bağlanıyor.
- `spark.sql.shuffle.partitions = 32`: shuffle sonrasında verinin kaç parçaya bölüneceğini belirliyor.
- `spark.executor.memory = 1800m`: her işçinin kullanabileceği RAM. **Executor**, Worker'ın içinde bizim işimizi fiilen çalıştıran süreç.

---

## 2. Parquet: Neden CSV'den 16 kat hızlı?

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

### Bizim projede
| | CSV | Parquet |
|---|---|---|
| Boyut | 1,459 MB | 331 MB (**4.41×** küçük) |
| Sadece satır sayma | 2.97 s | 0.55 s (5.4×) |
| Analitik sorgu (bir sütunu topla/ortala) | 9.76 s | 0.60 s (**16.17×**) |

Analitik sorguda kazanç sayma işleminden çok daha büyük, çünkü column pruning tam olarak böyle sorgularda işe yarıyor.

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
    H -->|"= 0"| P0["Partition 0<br/>6,977,735 satır"]
    H -->|"= 1"| P1["Partition 1<br/>7,006,144 satır"]
    H -->|"= 2"| P2["Partition 2<br/>6,980,806 satır"]
    H -->|"= 3"| P3["Partition 3<br/>6,980,230 satır"]
```

Hash çıktısı neredeyse rastgele dağıldığı için partition'lar da kendiliğinden dengeli oluyor. Önemli bir yan fayda daha var: **aynı kullanıcının bütün satırları aynı partition'a düşüyor**. Kullanıcı bazlı işlemlerde (ALS gibi) bu, shuffle ihtiyacını azaltıyor.

### Bizim projede
`repartition(num_partitions, "user_id")` ile böldük. Ölçülen dağılımda **max/min = 1.004** çıktı, yani dengesizlik %0.4'ün altında.

---

## 4. Makine öğrenmesinin temel fikirleri (Deep Learning dersiyle bağlantı)

Projenin ikinci yarısı (özellikle ALS) bir **machine learning** (makine öğrenmesi) problemi. Deep Learning dersinin Lecture 2 ("Fundamentals") ve Lecture 3 ("Neural Networks, Training") notlarında geçen kavramların hepsi burada da var:

```mermaid
flowchart TD
    DATA["📊 Veri<br/>(user, item, puan)"] --> SPLIT{"Train / Test Split<br/>%80 / %20"}
    SPLIT -->|"%80"| TRAIN["Training set<br/>Model buradan öğrenir"]
    SPLIT -->|"%20"| TEST["Test set<br/>Modelin hiç görmediği veri"]
    TRAIN --> MODEL["Model<br/>(ALS: user ve item vektörleri)"]
    HP["Hyperparameter'lar<br/>rank=10, maxIter=10, regParam=0.1<br/>(insan seçer)"] --> MODEL
    MODEL --> LOSS["Loss function<br/>tahmin ile gerçek arasındaki fark²<br/>+ regularization cezası"]
    LOSS -->|"Parametreleri güncelle,<br/>tekrar et"| MODEL
    MODEL --> PRED["Test set üzerinde tahmin"]
    TEST --> EVAL["Değerlendirme<br/>RMSE, MAE"]
    PRED --> EVAL
```

Her kavramın bizim projedeki karşılığı:

- **Supervised learning** (denetimli öğrenme): Modele hem girdiyi hem de doğru cevabı veriyoruz ("kullanıcı 31310, ürün 43553 → gerçek puan 4.2"), model de bu eşleşmeyi öğreniyor. Bizim problem aslında bir **regression** (regresyon), yani sınıf değil sürekli bir sayı (puan) tahmini. Lecture 2'deki linear regression ile aynı aile.
- **Model parameters** (model parametreleri): Modelin eğitim sırasında kendisinin ayarladığı sayılar. Sinir ağında bunlar ağırlıklar (*weights*), ALS'de ise her kullanıcı ve ürün için öğrenilen vektörler.
- **Hyperparameters** (hiperparametreler): Eğitim başlamadan önce **bizim** seçtiğimiz ayarlar: `rank`, `maxIter`, `regParam`, FP-Growth'taki `minSupport` ve `minConfidence`. Model bunları kendisi öğrenmiyor.
- **Loss function** (kayıp fonksiyonu): Modelin ne kadar yanıldığını tek bir sayıyla ifade eden fonksiyon. Eğitim, bu sayıyı küçültmeye çalışmaktan ibaret. ALS, Lecture 2'deki **SSE**'ye (*Sum of Squared Errors*, hataların karelerinin toplamı) çok benzeyen bir loss kullanıyor.
- **Train/test split**: Modeli verinin %80'iyle eğitip kalan %20'yle sınadık. Neden? Bir öğrenciyi çalıştığı soruların aynısıyla sınarsanız ezber yapıp yapmadığını anlayamazsınız. Test seti modelin **görmediği** sorular.
- **Overfitting** (aşırı öğrenme / ezberleme): Model eğitim verisini ezberler, yeni veride kötü sonuç verir. Lecture 2'deki *bias-variance* tartışmasının konusu bu.
- **Regularization** (düzenlileştirme): Overfitting'e karşı, büyük parametre değerlerini cezalandıran ek bir terim. Lecture 3'te sinir ağları için anlatılan **L2 regularization** ALS'de de aynen var: `regParam = 0.1`.
- **Evaluation metric** (değerlendirme ölçütü): Test setinde ne kadar iyi olduğumuzu raporlayan sayı. Biz **RMSE** ve **MAE** kullandık ([bölüm 7.5](#75-başarıyı-ölçmek-rmse-ve-mae)).

> 💡 **Deep learning'den farkı:** Derin öğrenmede parametreler **gradient descent** ile güncellenir: loss'un türevi (eğimi) hesaplanır (Lecture 3b'deki *backpropagation*) ve parametreler küçük adımlarla "yokuş aşağı" itilir. ALS bunu yapmıyor. Her adımda kapalı formda, yani tek bir formülle tam çözümü bulduğu bir **least squares** (en küçük kareler) problemi çözüyor. Bu sayede çok hızlı ve dağıtık çalışmaya çok uygun ([bölüm 7.3](#73-alternating-least-squares-neden-alternating)).

---

## 5. Alım sayısını puana çevirmek (implicit → explicit)

### Neden?
ALS her `(kullanıcı, ürün)` çifti için bir **puan** istiyor. Amazon'da müşteri puanı kendisi vermiş: 1–5 yıldız. Buna **explicit feedback** (açık geri bildirim) deniyor. Instacart'ta ise puan yok, sadece "kaç kere aldı" bilgisi var. Bu da **implicit feedback** (örtük geri bildirim): müşteri "seviyorum" demiyor ama 20 kere alarak dolaylı olarak söylüyor.

### Nasıl?
Her `(kullanıcı, ürün)` çifti için:
- `c` = kaç kere satın alındı (*purchase count*)
- `r` = kaç kere "yeniden sipariş" olarak işaretlendi (*reorder count*)

$$\text{interaction} = \min\big(5,\; 1 + \ln(1 + c + r)\big)$$

**Neden logaritma (ln)?** 1 kere almakla 2 kere almak arasındaki fark çok anlamlı. 50 kere almakla 51 kere almak arasındaki fark ise neredeyse hiç. Logaritma büyük sayıları sıkıştırarak tam bu sezgiyi yakalıyor. `min(5, ...)` de üst sınırı Amazon'un 5 yıldızına eşitliyor.

| c (alım) | r (tekrar) | Hesap | Skor |
|---|---|---|---|
| 1 | 0 | 1 + ln(2) | **1.69** |
| 3 | 2 | 1 + ln(6) | **2.79** |
| 10 | 9 | 1 + ln(20) | **4.00** |
| 30 | 29 | 1 + ln(60) = 5.09 → sınır | **5.00** |

> ⚠️ Dikkat: Bu formülle Instacart skoru hiçbir zaman 1.69'un altına inmiyor ve değerlerin çoğu dar bir aralıkta toplanıyor. Bu durum, Instacart RMSE'sinin (0.66) Amazon'unkinden (1.78) neden çok daha düşük çıktığını kısmen açıklıyor. Ayrıntısı [03'teki eleştirel notlarda](03_KOD_REHBERI_VE_SONUCLAR.md#5-eleştirel-notlar-ve-sınırlılıklar).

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

> 💡 **Deep Learning bağlantısı:** Bu kullanıcı ve ürün vektörleri, derin öğrenmede **embedding** dediğimiz şeyin ta kendisi. Embedding, bir nesneyi (kelime, kullanıcı, ürün) benzerlerinin uzayda birbirine yakın düştüğü bir sayı vektörüyle temsil etmek demek. Lecture 1'deki "Deep **Representation** Learning" başlığı tam bu fikri anlatıyor: veriyi işe yarar bir **representation**'a (temsile) dönüştürmek.

### 7.3 Alternating Least Squares: Neden "alternating"?
Hedefimiz, bilinen puanlar için tahmin ile gerçek arasındaki farkı küçültmek. Loss fonksiyonu:

$$\text{Loss} = \sum_{(u,i)\ \text{bilinen}} \big(r_{ui} - \mathbf{u}_u \cdot \mathbf{v}_i\big)^2 \;+\; \lambda\Big(\sum_u \|\mathbf{u}_u\|^2 + \sum_i \|\mathbf{v}_i\|^2\Big)$$

İlk terim tahmin hatalarının karelerinin toplamı. İkinci terim ise **L2 regularization**: vektörlerin aşırı büyümesini cezalandırarak ezberlemeyi engelliyor. λ, kodumuzdaki `regParam = 0.1`.

Sorun şu: hem **U** hem de **V** bilinmiyor ve çarpım halindeler. Bu durumda problem zorlaşıyor (matematikte *non-convex* problem deniyor). ALS'nin hilesi şu:

- **V'yi sabit tutarsanız**, her kullanıcı vektörünü bulmak sıradan bir **linear regression** problemine dönüşüyor (Lecture 2'deki gibi). Bu problemin tek bir formülle tam çözümü var: **least squares** (en küçük kareler).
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
| `rank` | 10 | Her kullanıcı ve ürün 10 latent factor ile temsil ediliyor |
| `maxIter` | 10 | A–B döngüsü 10 tur dönüyor (benchmark'ta 5) |
| `regParam` | 0.1 | L2 regularization gücü (λ) |
| `nonnegative` | True | Faktörler negatif olamaz. Böylece yorumlanması kolaylaşıyor |
| `coldStartStrategy` | "drop" | Aşağıda açıklanıyor |
| `seed` | 42 | Rastgele başlangıcın her çalıştırmada aynı olması, yani sonuçların tekrarlanabilmesi (**reproducibility**) için |

**Cold start problem** (soğuk başlangıç problemi): Bir kullanıcı ya da ürün test setinde var ama eğitim setinde hiç yoksa, model onun için bir vektör öğrenmemiş demektir ve tahmin `NaN` (*Not a Number*, tanımsız) olur. `"drop"` bu satırları değerlendirmeden çıkarıyor. Bizde 5,590,165 test satırının **4,635,273**'ü değerlendirildi, yani yaklaşık %17'si cold start yüzünden düştü.

### 7.5 Başarıyı ölçmek: RMSE ve MAE
Test setindeki her satır için gerçek puan $r$ ve tahmin $\hat r$ olsun:

$$\text{MAE} = \frac{1}{n}\sum |r - \hat r| \qquad \text{RMSE} = \sqrt{\frac{1}{n}\sum (r - \hat r)^2}$$

- **MAE** (*Mean Absolute Error*, ortalama mutlak hata): "Ortalama kaç puan şaşıyoruz?" sorusunun cevabı. Bizde **0.87**.
- **RMSE**: Hataların karesini aldığı için **büyük hataları daha çok cezalandırıyor**. Bizde **1.24**. RMSE'nin MAE'den belirgin büyük olması, arada bir büyük hatalar yapıldığını gösteriyor (özellikle Amazon tarafında).

Örnek: Gerçek puanlar [5, 3, 4], tahminler [4, 3, 2] → hatalar [1, 0, 2] → MAE = 1.0, RMSE = √((1+0+4)/3) = √1.67 = **1.29**.

### 7.6 Öneri üretmek
Model eğitildikten sonra bir kullanıcıya öneri şöyle üretiliyor:

```mermaid
flowchart LR
    U["En aktif 5 Instacart<br/>kullanıcısı"] --> CJ["crossJoin<br/>her kullanıcı × 49,688 ürün"]
    P["Instacart ürün kataloğu"] --> CJ
    CJ --> LA["left_anti join<br/>zaten aldıklarını çıkar"]
    LA --> T["model.transform<br/>her çift için puan tahmini"]
    T --> RK["Kullanıcı başına sırala<br/>row_number()"]
    RK --> TOP["İlk 5'i al → Top-5 öneri"]
```
- **crossJoin**: iki tablonun her satırını birbiriyle eşleştirmek (5 kullanıcı × 49,688 ürün ≈ 248 bin aday).
- **left_anti join**: sol tablodan, sağ tabloda karşılığı **olan** satırları atmak. Burada "zaten satın alınmış ürünleri önerme" anlamına geliyor.

---

## 8. Speedup, verimlilik ve neden 4 worker bazen daha yavaş?

### Tanımlar
- **Speedup** (hızlanma): $S_p = T_1 / T_p$. 1 worker'daki süreyi p worker'daki süreye bölüyoruz.
- **Efficiency** (verimlilik): $E_p = S_p / p$. Eklediğimiz her worker'dan ne kadar fayda aldığımızı gösteriyor. %100 ideal durum.

| Worker | Toplam süre | Speedup | Verimlilik |
|---|---|---|---|
| 1 | 198.7 s | 1.00× | %100 |
| 2 | 134.6 s | 1.48× | %74 |
| 4 | 142.1 s | 1.40× | %35 |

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

**Loopback ağı**, bir bilgisayarın kendi kendisiyle konuştuğu sanal ağ (127.0.0.1). Bizim 4 "makinemiz" aslında aynı makinede çalışan 4 süreç olduğu için gerçek bir ağ kazancı yok, sadece ek koordinasyon yükü var. Gerçek, ayrı sunuculardan oluşan bir kümede her işçinin kendi diski ve ağ kartı olacağından FP-Growth da büyük ihtimalle daha iyi ölçeklenirdi. Raporun "future work" kısmında bu yüzden bulut üzerinde çok makineli deneme öneriliyor.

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
        Data skew = 1.004
      Ölçeklenme
        Speedup · Efficiency
        Amdahl's Law
    Veri
      Instacart · implicit
      Amazon · explicit
      UNION · ortak schema
    FP-Growth
      Support
      Confidence
      Lift
      FP-tree · PFP
    ALS
      User-item matrix · sparsity
      Matrix factorization
      Latent factors = embedding
      L2 regularization
      Cold start
      RMSE · MAE
```

---

➡️ **Devam:** [03_KOD_REHBERI_VE_SONUCLAR.md](03_KOD_REHBERI_VE_SONUCLAR.md): her script satır satır ne yapıyor, sonuçlar nasıl yorumlanmalı, nerelerde dikkatli olmalı.

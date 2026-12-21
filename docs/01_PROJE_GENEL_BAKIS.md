# 01 — Proje Genel Bakış: Ne Yaptık, Neden Yaptık?

> **Bu dosya kimin için?** Projeyi ilk kez gören, makine öğrenmesi veya büyük veri konusunda ön bilgisi olmayan biri için.
> Teknik terimler İngilizce bırakıldı (çünkü kodda, raporda ve sunumda öyle geçiyor) ama her biri ilk geçtiği yerde Türkçe olarak açıklanıyor.
>
> **Okuma sırası:**
> 1. **Bu dosya**: büyük resim, hikâye, mimari, sonuçların özeti
> 2. [02_KAVRAMLAR_VE_YONTEMLER.md](02_KAVRAMLAR_VE_YONTEMLER.md): kullanılan her yöntemin sıfırdan, örnekle anlatımı
> 3. [03_KOD_REHBERI_VE_SONUCLAR.md](03_KOD_REHBERI_VE_SONUCLAR.md): kodun satır satır ne yaptığı, sonuçların yorumu, zayıf noktalar ve olası sunum soruları
> 4. [04_PROJE_REVIEW.md](04_PROJE_REVIEW.md): PR-review tarzında bütün projenin incelemesi: bulgular, kanıtlar, çözümler ve yol haritası

---

## 0. Önce küçük bir not: Bu proje hangi ders için?

Klasör `DeepLearning` dizininin içinde duruyor, ama proje belgelerinin hepsinde (proposal, progress, final report, sunum) ders adı **YZV411E – Big Data Analytics** olarak geçiyor. Yani projenin asıl konusu derin öğrenme (*deep learning*, çok katmanlı yapay sinir ağları) değil, **büyük veri** (*big data*) üzerinde **dağıtık** (*distributed*, işi birden çok bilgisayara veya işlemciye bölen) makine öğrenmesi.

Yine de iki alan birbirine çok yakın. Üst dizindeki Deep Learning ders notlarında (Lecture 2 ve 3) anlatılan **loss function**, **train/test split**, **overfitting** ve **regularization** gibi kavramların hepsi bu projede de kullanılıyor. Projedeki ALS modelinin öğrendiği "gizli vektörler" de derin öğrenmedeki **embedding** kavramının ta kendisi. Bu bağlantıları [02 numaralı dosyada](02_KAVRAMLAR_VE_YONTEMLER.md) ayrıca gösteriyoruz.

**Ekip:** Azizagha Majidov (150230910), Gaffar Dulkadir (150210306), Hüseyin Korkut (150210314)

---

## 1. Tek cümlede proje

> 1.43 GB'lık gerçek market alışverişi verisini **Apache Spark** ile birden çok işçiye bölerek işledik. Bu veriden iki şey çıkardık: **"bunu alan şunu da aldı"** kuralları (**FP-Growth**) ve **kişiye özel ürün önerileri** (**ALS**). Son olarak işçi sayısını artırınca sistemin ne kadar hızlandığını ölçtük.

---

## 2. Problem: Neden sıradan bir Python scripti yetmiyor?

Instacart veya Amazon gibi bir online market düşünün. Her gün milyonlarca sipariş geliyor. Şirket iki şey istiyor:

1. **Ödeme sayfasında "Bunu alanlar şunları da aldı" önerisi göstermek.** Buna **market basket analysis** (alışveriş sepeti analizi) deniyor: hangi ürünler aynı sepette sık sık birlikte görünüyor?
2. **Her müşteriye kendi zevkine göre ürün önermek.** Buna **recommendation system** (öneri sistemi) deniyor. Bizim kullandığımız teknik **collaborative filtering** (işbirlikçi filtreleme): "Sana benzeyen insanlar ne sevdiyse sen de onu seversin" fikri.

Sorun şu: elimizde **33.8 milyon** sipariş-ürün satırı ve **14 milyon** müşteri puanı var. Bunu tek bilgisayarda **Pandas** (Python'un en yaygın tablo işleme kütüphanesi) ile işlemeye kalkarsak:

- Bütün veri **RAM**'e (bilgisayarın çalışma belleğine) sığmıyor ve program *out of memory* hatasıyla çöküyor.
- Sığsa bile her şey tek işlemci çekirdeğinde sırayla yapıldığı için saatler sürüyor.

**Çözüm:** **Apache Spark**. Spark, veriyi **partition** denen parçalara bölüyor ve her parçayı farklı bir **worker**'a (işçi süreç ya da makine) veriyor. İşçiler aynı anda çalışıyor, sonuçlar en sonda birleştiriliyor.

```mermaid
flowchart LR
    subgraph TEK["❌ Tek makine (Pandas)"]
        D1[("33.8M satır<br/>+ 14M puan")] --> P1["Tek çekirdek<br/>tek RAM"]
        P1 --> X1["Out of memory<br/>veya saatlerce bekleme"]
    end
    subgraph SPARK["✅ Apache Spark"]
        D2[("Aynı veri")] --> S1["Partition 1"] & S2["Partition 2"] & S3["Partition 3"] & S4["Partition 4"]
        S1 --> W1["Worker 1"]
        S2 --> W2["Worker 2"]
        S3 --> W3["Worker 3"]
        S4 --> W4["Worker 4"]
        W1 & W2 & W3 & W4 --> R["Birleştirilmiş sonuç"]
    end
```

---

## 3. Veri: Ne kullandık?

Ders, projede **1 GB'tan büyük** gerçek veri kullanmamızı şart koşuyordu. Tek veri seti bu sınırı geçmediği için aynı alandan (gıda ve market) iki veri setini birleştirdik:

| Veri seti | Ne içeriyor? | Boyut | Satır sayısı |
|---|---|---|---|
| **Instacart Market Basket Analysis** (Kaggle) | Bir online marketin gerçek siparişleri: hangi müşteri, hangi siparişte, hangi ürünleri aldı, ürünü daha önce de alıp almadığı (*reordered*) | 680.3 MB, 6 CSV dosyası | 3.42M sipariş, 33.82M sipariş-ürün satırı, 49,688 farklı ürün |
| **Amazon Reviews 2023: Grocery & Gourmet Food** | Amazon'daki gıda ürünlerine verilen 1–5 yıldız puanları | 778.9 MB, 1 CSV | 14.08M puan |
| **Toplam** | | **1,459.2 MB (1.43 GB)** | |

**CSV** (*Comma-Separated Values*), satırları virgülle ayrılmış düz metin dosyası demek. Excel'de açılabilen, en basit tablo formatı.

### Bu iki veri setini nasıl birleştirdik?

Instacart ile Amazon'un müşterileri ve ürünleri tamamen farklı. Ortak bir müşteri numarası olmadığı için iki tabloyu **JOIN** ile (ortak bir sütun üzerinden satırları eşleştirerek) birleştirmek anlamsız olurdu. Biz şunu yaptık:

```mermaid
flowchart TD
    I[("Instacart CSV'leri<br/>orders, order_products,<br/>products, aisles, departments")]
    A[("Amazon CSV<br/>user_id, parent_asin,<br/>rating, timestamp")]

    I --> B["Sepet tabloları<br/>(order_id → ürün listesi)"]
    B --> FP["🛒 FP-Growth<br/>'Birlikte alınanlar'"]

    I --> IC["Satın alma sayısını<br/>1–5 arası bir skora çevir<br/>min(5, 1 + ln(1 + alım + tekrar alım))"]
    A --> AC["Yıldız puanı zaten 1–5<br/>Metin ID'leri hash'le sayıya çevir<br/>+10,000,000 ekle"]

    IC --> U["UNION<br/>(alt alta ekle)"]
    AC --> U
    U --> UT[("Birleşik tablo<br/>(user_id, item_id, interaction, source)<br/>27.94M satır")]
    UT --> ALS["🎯 ALS<br/>Kişiye özel öneri"]
```

- **UNION**, iki tabloyu yan yana eşleştirmek yerine **alt alta ekler**. Tek şart, iki tablonun sütunlarının aynı olması. Bu yüzden önce ikisini de aynı şekle, yani **schema**'ya (tablonun hangi sütunlardan oluştuğunu ve sütun tiplerini tanımlayan yapıya) soktuk: `(user_id, item_id, interaction, source)`.
- **Instacart'ta yıldız puanı yok**, sadece "kim neyi kaç kere aldı" bilgisi var. Bu tür veriye **implicit feedback** (örtük geri bildirim) denir: müşteri "beğendim" demiyor ama tekrar tekrar alarak bunu belli ediyor. Amazon'daki yıldızlar ise **explicit feedback** (açık geri bildirim), çünkü müşteri puanı doğrudan kendisi veriyor. İkisini aynı ölçeğe getirmek için Instacart'taki alım sayısını logaritmik bir formülle 1–5 arasına sıkıştırdık. Formülün detayı [02 numaralı dosyada](02_KAVRAMLAR_VE_YONTEMLER.md#5-alım-sayısını-puana-çevirmek-implicit--explicit).
- **Amazon'daki müşteri ve ürün ID'leri metin** (örn. `AE2X...`). ALS ise sayısal ID istiyor. Metinleri bir **hash function** ile sayıya çevirdik. Hash fonksiyonu, aynı girdiye her zaman aynı sayıyı veren bir "parmak izi" fonksiyonu. Üstüne 10 milyon ekledik ki Amazon ID'leri Instacart ID'leriyle çakışmasın.

---

## 4. Sistem mimarisi: Spark kümesi nasıl kuruldu?

Gerçek bir şirkette Spark onlarca ayrı sunucuda çalışır. Biz bunu **tek bir bilgisayarın içinde** taklit ettik: aynı makinede birden fazla bağımsız Spark süreci (**JVM**, yani Java Virtual Machine: Spark Java/Scala ile yazıldığı için her Spark süreci bir Java sanal makinesi içinde çalışır) başlattık.

```mermaid
flowchart TB
    subgraph HOST["🖥️ Tek fiziksel bilgisayar (20 thread, 15 GB RAM, Linux)"]
        DRV["🐍 Driver<br/>(bizim Python scriptimiz)<br/>SparkSession, 3 GB RAM"]
        M["👑 Spark Master<br/>port 7077 (iletişim)<br/>port 8080 (Web UI)"]
        subgraph WS["Worker'lar (1, 2 veya 4 tane)"]
            W1["Worker 1<br/>2 core, 2 GB"]
            W2["Worker 2<br/>2 core, 2 GB"]
            W3["Worker 3<br/>2 core, 2 GB"]
            W4["Worker 4<br/>2 core, 2 GB"]
        end
        DATA[("📁 Ortak klasör /data<br/>raw/ (CSV)<br/>parquet/ (işlenmiş)")]
    end

    DRV -- "1. 'Bana işçi ver'" --> M
    M -- "2. İşçileri atar" --> WS
    DRV -- "3. Görevleri (task) gönderir" --> WS
    WS -- "4. Veriyi okur/yazar" --> DATA
    WS -- "5. Sonuçları döndürür" --> DRV
```

Bu yapıdaki roller şöyle:

- **Driver** (sürücü): Bizim yazdığımız Python programı. İşi planlar, parçalara böler ve sonuçları toplar. Bir orkestra şefi gibi düşünebilirsiniz.
- **Master** (ana düğüm): Kümenin yöneticisi. Hangi worker'ın boşta olduğunu bilir ve Driver'a işçi tahsis eder.
- **Worker** (işçi): Asıl hesaplamayı yapan süreçler. Her birine 2 **core** (işlemci çekirdeği) ve 2 GB RAM verdik.
- **/data ortak klasörü:** Gerçek kümelerde veri genellikle **HDFS** (*Hadoop Distributed File System*, veriyi birçok diske dağıtarak saklayan dosya sistemi) üzerinde tutulur. HDFS kurmak tek makinede çok zahmetli olduğu için herkesin erişebildiği tek bir klasör kullandık. Progress raporunda da bu karar açıkça yazıyor.

Kümeyi iki şekilde başlatabiliyoruz:
- **Docker Compose** ile ([docker-compose.yml](../docker-compose.yml)). **Docker**, programları kendi küçük, yalıtılmış ortamlarında (**container**) çalıştıran bir araç. Compose da birden fazla container'ı tek bir dosyayla birlikte ayağa kaldırıyor.
- **Root/Docker yetkisi gerektirmeyen yerel kurulum** ile ([scripts/cluster.sh](../scripts/cluster.sh)). Final raporundaki sayılar bu yolla alındı.

---

## 5. Pipeline: Adım adım ne oluyor?

**Pipeline** (veri hattı): Ham verinin bir dizi adımdan sırayla geçip sonuca dönüştüğü süreç. Bir fabrikadaki üretim bandı gibi.

```mermaid
flowchart LR
    RAW[("Ham CSV<br/>1.43 GB")] --> E

    subgraph E["Adım 1: ETL<br/>01_etl_parquet.py"]
        E1["Temizle<br/>(null at, tip düzelt)"] --> E2["Birleştir<br/>(UNION)"] --> E3["Parquet'e çevir<br/>+ user_id ile partition'la"] --> E4["Ölç:<br/>skew, CSV vs Parquet"]
    end

    E --> PQ[("Parquet<br/>330.7 MB")]

    PQ --> F["Adım 2: FP-Growth<br/>02_fpgrowth.py<br/>Birliktelik kuralları"]
    PQ --> A["Adım 3: ALS<br/>03_als.py<br/>Kişisel öneriler + RMSE"]
    PQ --> B["Adım 4: Benchmark<br/>04_run_benchmarks.sh<br/>1 vs 2 vs 4 worker"]

    F --> OUT[("outputs/<br/>CSV + JSON")]
    A --> OUT
    B --> OUT
    E --> OUT
    OUT --> PL["Adım 5: Grafikler<br/>05_plot_results.py"]
    PL --> REP["Rapor (LaTeX)<br/>Sunum (PPTX/Beamer)"]
```

| Adım | Script | Kısaca ne yapıyor? |
|---|---|---|
| 1 | `01_etl_parquet.py` | **ETL** (*Extract–Transform–Load*: veriyi kaynaktan çek, temizleyip dönüştür, hedefe yaz). CSV'leri temizliyor ve Parquet'e çeviriyor. İki veri setini birleştirip partition dengesini ve okuma hızını ölçüyor. |
| 2 | `02_fpgrowth.py` | 3.35M sepette sık birlikte alınan ürünleri buluyor. 4 farklı eşik değeriyle deniyor. |
| 3 | `03_als.py` | 27.94M etkileşim üzerinde öneri modelini eğitiyor, hatayı ölçüyor ve 5 kullanıcıya 5'er öneri üretiyor. |
| 4 | `04_run_benchmarks.sh` + `04_benchmark_job.py` | Aynı işi 1, 2 ve 4 worker ile çalıştırıp sürelerini karşılaştırıyor. |
| 5 | `05_plot_results.py` | Sonuçlardan rapor ve sunum grafiklerini çiziyor. |
| 6 | `06_build_pptx.py` | PowerPoint sunumunu kodla oluşturuyor. |

Her adımın kod düzeyinde açıklaması [03 numaralı dosyada](03_KOD_REHBERI_VE_SONUCLAR.md).

---

## 6. Sonuçlar: Ne bulduk?

### 6.1 Depolama ve okuma hızı
| | CSV | Parquet | Kazanç |
|---|---|---|---|
| Diskte boyut | 1,459.2 MB | 330.7 MB | **4.41× daha küçük** |
| Analitik sorgu süresi | 9.76 s | 0.60 s | **16.17× daha hızlı** |

**Parquet**, verileri satır satır değil **sütun sütun** saklayan, sıkıştırılmış ve ikili (*binary*) bir dosya formatı. Neden bu kadar hızlı olduğunu [02'de](02_KAVRAMLAR_VE_YONTEMLER.md#2-parquet-neden-csvden-16-kat-hızlı) anlatıyoruz.

![CSV vs Parquet](../outputs/figures/csv_vs_parquet.png)

### 6.2 Partition dengesi
Veriyi `user_id`'ye göre böldük. Her parçada 6.98M ile 7.01M arasında satır oldu, yani en büyük parça en küçükten sadece %0.4 fazla (**max/min = 1.004**). İşçilerden hiçbiri ötekilerden çok daha fazla iş yüklenip geride kalmadı. Bu dengesizlik sorununa **data skew** (veri çarpıklığı) deniyor ve bizde yok.

![Partition dengesi](../outputs/figures/partition_balance.png)

### 6.3 "Bunu alan şunu da aldı" (FP-Growth)
3,346,083 sepetten çıkan en güçlü kurallar:

| Eğer sepette bu varsa... | ...şu da olma ihtimali yüksek | Lift |
|---|---|---|
| Organic Cilantro (kişniş) | Limes (misket limonu) | **5.80×** |
| Organic Garlic (sarımsak) | Organic Yellow Onion (soğan) | **5.72×** |
| Organic Lemon | Organic Hass Avocado | 3.66× |
| Organic Raspberries (ahududu) | Organic Strawberries (çilek) | 3.03× |

**Lift = 5.80** şu anlama geliyor: kişniş alan biri, rastgele bir müşteriye göre **5.8 kat daha büyük olasılıkla** misket limonu da alıyor. Kurallar gerçek hayattaki tariflerle örtüşüyor (kişniş + lime = Meksika mutfağı, sarımsak + soğan = hemen her yemeğin temeli).

![FP-Growth kuralları](../outputs/figures/fpgrowth_rules.png)

### 6.4 Kişisel öneriler (ALS)
| Ölçüm | Değer | Ne demek? |
|---|---|---|
| Genel RMSE | 1.2386 | 1–5 arası bir puanı tahmin ederken ortalama ~1.24 puan yanılıyoruz |
| Instacart RMSE | **0.6562** | Market verisinde tahminler oldukça isabetli |
| Amazon RMSE | 1.7828 | Amazon verisinde zayıf, çünkü çoğu kullanıcının sadece 1–2 yorumu var |
| Eğitim süresi | 92.3 s | 22.35M satır, 2 worker |

**RMSE** (*Root Mean Squared Error*, hataların karelerinin ortalamasının karekökü), modelin tahminlerinin gerçek değerlerden ortalama ne kadar saptığını ölçüyor. Küçük olması iyi.

### 6.5 Dağıtık hızlanma (speedup)
| Worker | Toplam core | FP-Growth | ALS | Toplam | Speedup |
|---|---|---|---|---|---|
| 1 | 2 | 87.7 s | 111.0 s | 198.7 s | 1.00× |
| 2 | 4 | **60.0 s** | 74.6 s | **134.6 s** | **1.48×** |
| 4 | 8 | 75.4 s ⚠️ | **66.7 s** | 142.1 s | 1.40× |

```mermaid
xychart-beta
    title "Toplam süre (saniye) - worker sayısına göre"
    x-axis ["1 worker", "2 worker", "4 worker"]
    y-axis "Saniye" 0 --> 220
    bar [198.7, 134.6, 142.1]
    line [198.7, 99.4, 49.7]
```
*(Çubuklar ölçülen süreyi, çizgi "ideal" durumu gösteriyor: işçi iki katına çıkınca süre yarıya iner.)*

**Yorum:**
- 1'den 2 worker'a geçince her şey belirgin şekilde hızlandı (%74 verimlilik).
- 4 worker'da **ALS hızlanmaya devam etti** (1.66×) ama **FP-Growth yavaşladı**. Sebep **shuffle**: işçilerin birbirine veri göndermesi gereken aşama. 4 işçi aynı fiziksel makinenin diskini ve ağını paylaştığı için, iletişim maliyeti hesaplamadan kazanılan zamanı aştı. Gerçek, ayrı makinelerden oluşan bir kümede bu etki daha zayıf olurdu.

![Speedup](../outputs/figures/speedup_benchmark.png)

---

## 7. Proje zaman çizelgesi: Proposal → Progress → Final

```mermaid
timeline
    title YZV411E Proje Süreci
    Proposal : Problem tanımı (Pandas yetmiyor)
             : Veri seçimi (Instacart + Amazon > 1 GB)
             : Araçlar (Spark, MLlib, Docker, HDFS)
             : Hedef (FP-Growth, ALS, 1-2-4 worker testi)
    Progress Report : Docker Spark kümesi (1 master + 2 worker)
                    : HDFS yerine ortak /data klasörü
                    : JOIN yerine UNION ile birleştirme
                    : CSV'den Parquet'e geçiş ve user_id partition
                    : FP-Growth ve ALS hazırlığı sürüyor
    Final : FP-Growth (4 parametre denemesi, 37 kural)
          : ALS (RMSE 1.24, top-5 öneri)
          : CSV vs Parquet (4.41x küçük, 16.17x hızlı)
          : 1 / 2 / 4 worker benchmark
          : IEEE rapor + Beamer/PPTX sunum
```

**Proposal'da söz verilip finalde tutulanlar:**

| Proposal'daki hedef | Durum |
|---|---|
| >1 GB veri | ✅ 1.43 GB |
| CSV → Parquet + `user_id` hash partitioning | ✅ |
| FP-Growth ile support/confidence/lift | ✅ |
| ALS + RMSE | ✅ (MAE de eklendi) |
| 1 vs 2 vs 4 worker speedup grafiği | ✅ |
| Hadoop HDFS | 🔄 Bilinçli olarak ortak klasörle değiştirildi (progress raporunda gerekçesiyle belirtildi) |
| Docker ile çoklu düğüm | ✅ Docker Compose dosyası var. Ölçümler ise root yetkisi gerektirmeyen yerel Standalone küme ile alındı |

---

## 8. Klasör haritası

```mermaid
flowchart LR
    ROOT["yzv411_project_share/"] --> SC["scripts/<br/>tüm kod"]
    ROOT --> OUT["outputs/<br/>ölçüm sonuçları (CSV/JSON)<br/>+ figures/"]
    ROOT --> REP["report/<br/>IEEE final raporu (.tex)"]
    ROOT --> PRE["presentation/<br/>.pptx + Beamer .tex"]
    ROOT --> DOC["docs/<br/>📍 bu belgeler"]
    ROOT --> CFG["docker-compose.yml<br/>pyproject.toml, uv.lock"]
    ROOT -. ".gitignore'da, paylaşılmıyor" .-> DAT["data/<br/>raw CSV + parquet"]
```

`data/` klasörü çok büyük olduğu için paylaşılan pakette yok. Kodu yeniden çalıştırmak için veri setlerini Kaggle ve Amazon Reviews 2023 sitesinden indirip `data/raw/instacart/` ve `data/raw/amazon/amazon_grocery_reviews.csv` yollarına koymak gerekiyor.

---

➡️ **Devam:** [02_KAVRAMLAR_VE_YONTEMLER.md](02_KAVRAMLAR_VE_YONTEMLER.md): Spark, Parquet, FP-Growth ve ALS'nin nasıl çalıştığı.

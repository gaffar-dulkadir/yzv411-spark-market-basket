# 01 — Proje Genel Bakış: Ne Yaptık, Neden Yaptık?

> **Bu dosya kimin için?** Projeyi ilk kez gören, makine öğrenmesi veya büyük veri konusunda ön bilgisi olmayan biri için.
> Teknik terimler İngilizce bırakıldı (kodda, raporda ve sunumda öyle geçiyor), ama her biri ilk geçtiği yerde Türkçe olarak açıklanıyor.
>
> **Okuma sırası:**
> 1. **Bu dosya**: büyük resim, hikâye, mimari, sonuçlar
> 2. [02_KAVRAMLAR_VE_YONTEMLER.md](02_KAVRAMLAR_VE_YONTEMLER.md): kullanılan her yöntemin sıfırdan, örnekle anlatımı
> 3. [03_KOD_REHBERI_VE_SONUCLAR.md](03_KOD_REHBERI_VE_SONUCLAR.md): her scriptin ne yaptığı, nasıl çalıştırıldığı, sonuçların nasıl okunacağı
> 4. [04_PROJE_REVIEW.md](04_PROJE_REVIEW.md): PR-review tarzında bütün projenin incelemesi (bulgular, kanıtlar, çözümler) ve bu bulguların nasıl uygulandığı
> 5. [05_DERS_UYUM_REVIEW.md](05_DERS_UYUM_REVIEW.md): projenin dersin Lecture 7–8 ve recitation'larıyla karşılaştırılması ve yapılan değişiklikler

---

## 0. Önce iki not

**Bu proje hangi ders için?** **YZV411E – Big Data Analytics** dersinin dönem projesi (klasörün `DeepLearning` dizininde durması tesadüf). Konusu **büyük veri** (*big data*) üzerinde **dağıtık** (*distributed*, işi birden çok bilgisayara veya işlemciye bölen) veri işleme ve makine öğrenmesi. Dersin iki konusu projenin omurgası: **Lecture 7** (Spark DataFrame'leri ve Spark SQL: şema, lazy evaluation, `explain()`, join stratejileri, partitioning, cache) ve **Lecture 8** (Spark MLlib: ML iş akışı, train/validation/test, `TrainValidationSplit`, ALS, FP-Growth, model kaydetme). Kod yazım düzeni de recitation notebook'larını izliyor: tek bir ayar dosyası, açılışta ortam kontrolü, tekrarlı ve medyanlı zaman ölçümü.

**Proje üç aşamadan geçti.** İlk sürüm (proposal → progress → final teslim) çalışan bir pipeline üretti. Ardından yapılan inceleme ([04](04_PROJE_REVIEW.md)) bazı ölçümlerin yanıltıcı olduğunu gösterdi ve kod `review-fixes` dalında (*branch*) düzeltildi. İkinci inceleme ([05](05_DERS_UYUM_REVIEW.md)) projeyi dersin materyalleriyle karşılaştırdı; `course-alignment` dalında hiperparametre seçimi, Spark ayar deneyleri, kaydedilen modeller, Google Cloud Dataproc desteği, bir walkthrough notebook'u ve sentetik veriyle uçtan uca bir **smoke test** eklendi. Bu belge **güncel** hali anlatıyor. Eski sonuçlar, nerede geçerliliğini yitirdiği belirtilerek veriliyor.

**Ekip:** Azizagha Majidov (150230910), Gaffar Dulkadir (150210306), Hüseyin Korkut (150210314)

---

## 1. Tek cümlede proje

> Yaklaşık 1.4 GiB'lık gerçek market alışverişi verisini **Apache Spark** ile birden çok işçiye bölerek işledik. Bu veriden **"bunu alan şunu da aldı"** kurallarını (**FP-Growth**) ve **kişiye özel ürün önerilerini** (**ALS**) çıkardık. Her iddiayı ölçtük: dosya formatının etkisini, veri dağılımının dengesini, önerilerin kalitesini (basit baseline'lara karşı) ve işçi sayısını artırınca sistemin ne kadar hızlandığını.

---

## 2. Problem: Neden dağıtık sistem?

Instacart veya Amazon gibi bir online market düşünün. Şirket iki şey istiyor:

1. **Ödeme sayfasında "Bunu alanlar şunları da aldı" önerisi göstermek.** Buna **market basket analysis** (alışveriş sepeti analizi) deniyor: hangi ürünler aynı sepette sık sık birlikte görünüyor?
2. **Her müşteriye kendi zevkine göre ürün önermek.** Buna **recommendation system** (öneri sistemi) deniyor. Kullandığımız teknik **collaborative filtering** (işbirlikçi filtreleme): "Sana benzeyen insanlar ne sevdiyse sen de onu seversin."

Elimizde **33.8 milyon** sipariş-ürün satırı ve **14 milyon** müşteri puanı var. İlk sürüm "bu veri **Pandas**'a (Python'un tablo kütüphanesine) sığmaz" diyordu. Bu iddia test edilmemişti. Güncel sürüm bunu **ölçüyor** (`08_single_node_baseline.py`):

- Ham satırlar aslında tek bir bilgisayarın **RAM**'ine (çalışma belleğine) sığıyor: birkaç yüz MiB.
- Sığmayan şey, hazır tek-makine FP-Growth kütüphanelerinin istediği **one-hot matris** (her sepet bir satır, her ürün bir sütun, hücre "var/yok"): yaklaşık 3.3 milyon × 50 bin hücre, yani **150 GiB'ın üzerinde**.

Yani proje "Pandas çöker" demiyor. Söylediği şu: **veri büyüdükçe yatayda ölçeklenebilen** (daha çok makine ekleyerek büyüyebilen) **bir mimari kurduk ve davranışını ölçtük.**

**Apache Spark** bu iş için tasarlanmış bir sistem. Veriyi **partition** denen parçalara bölüyor ve her parçayı farklı bir **worker**'a (işçi süreç ya da makine) veriyor. İşçiler aynı anda çalışıyor, sonuçlar en sonda birleştiriliyor.

```mermaid
flowchart LR
    subgraph TEK["Tek makine (Pandas)"]
        D1[("33.8M satır")] --> P1["Tek çekirdek<br/>tek RAM"]
        P1 --> X1["Ham veri sığar ✅<br/>one-hot matris (~150 GiB) sığmaz ❌<br/>büyüdükçe ölçeklenemez"]
    end
    subgraph SPARK["Apache Spark"]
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

Ders **1 GB'tan büyük** gerçek veri istiyordu. Aynı alandan (gıda/market) iki veri setini birleştirdik:

| Veri seti | Ne içeriyor? | Boyut | Satır sayısı |
|---|---|---|---|
| **Instacart Market Basket Analysis** (Kaggle) | Bir online marketin gerçek siparişleri: kim, hangi siparişte, hangi ürünleri aldı. Her siparişin bir `eval_set` etiketi var: `prior` (geçmiş siparişler) ve `train` (her kullanıcının **son** siparişi) | 680.3 MiB, 6 CSV | 3.42M sipariş, 33.82M sipariş-ürün satırı, 49,688 ürün |
| **Amazon Reviews 2023: Grocery & Gourmet Food** (0-core, rating only) | Amazon'daki gıda ürünlerine verilen 1–5 yıldız puanları | 778.9 MiB, 1 CSV | 14.08M puan |
| **Toplam** | | **1,459.2 MiB ≈ 1.43 GiB** | |

**CSV** (*Comma-Separated Values*) satırları virgülle ayrılmış düz metin dosyası. **MiB/GiB**, 1024 tabanlı boyut birimleri (1 GiB = 1024 MiB). Kod boyutları bu birimle ölçüyor.

### İki veri setini nasıl birleştirdik?

İki platformun müşterileri ve ürünleri tamamen farklı, ortak bir anahtar yok. Bu yüzden **JOIN** (ortak sütun üzerinden satır eşleştirme) yapmadık. İkisini aynı **schema**'ya (sütun yapısına) getirip **UNION** ile alt alta ekledik:

```mermaid
flowchart TD
    I[("Instacart CSV'leri")]
    A[("Amazon CSV<br/>user_id, parent_asin, rating, timestamp")]

    I --> B["Sepet tabloları<br/>(sipariş → ürün kümesi, eval_set korunur)"]
    B --> FP["🛒 FP-Growth"]
    B --> NB["🎯 Next-basket ranking<br/>(prior ile eğit, son siparişi tahmin et)"]

    I --> IC["Alım sayısı c → skor<br/>min(5, 1 + ln(2c))"]
    A --> AC["Yıldız puanı (1–5)<br/>Metin ID → çakışmasız sayı ID<br/>Aynı (kullanıcı, ürün) puanları ortalaması"]

    IC --> U["UNION"]
    AC --> U
    U --> UT[("Birleşik tablo<br/>(user_id, item_id, interaction, source)<br/>~27.9M satır")]
    UT --> ALS["📉 Explicit ALS<br/>(RMSE, baseline ile)"]
```

- **Instacart'ta yıldız puanı yok**, sadece "kaç kere aldı" bilgisi var. Bu tür veriye **implicit feedback** (örtük geri bildirim) deniyor. Amazon'un yıldızları ise **explicit feedback** (açık geri bildirim). İkisini aynı ölçeğe getirmek için alım sayısını logaritmik bir formülle 1–5 arasına sıkıştırdık. İlk sürüm formülü "alım + tekrar alım" diye yazıyordu. İnceleme, tekrar alım sayısının her zaman `alım − 1` olduğunu, yani yeni bilgi taşımadığını gösterdi. Formül bu yüzden sadeleşti ([02, bölüm 5](02_KAVRAMLAR_VE_YONTEMLER.md#5-alım-sayısını-puana-çevirmek-implicit--explicit)).
- **Amazon ID'leri metin** (örn. `AE2X...`), ALS ise sayı istiyor. İlk sürüm metinleri bir **hash function** ile (aynı girdiye hep aynı sayıyı veren "parmak izi" fonksiyonu) 50 milyon kutuya dağıtıyordu. Milyonlarca kullanıcıda bu yöntem bazı farklı kişileri aynı numaraya düşürür (**collision**, çakışma). Güncel sürüm her farklı ID'ye sırayla benzersiz bir numara veriyor (`zipWithIndex`) ve eski yöntemin kaç çakışma üreteceğini de ölçüyor.

---

## 4. Sistem mimarisi: Spark kümesi

Gerçek bir şirkette Spark onlarca ayrı sunucuda çalışır. Biz bunu **tek bir bilgisayarın içinde** taklit ettik: aynı makinede birden fazla bağımsız Spark süreci (**JVM**, yani Java Virtual Machine; Spark Java ile yazıldığı için her süreç bir Java sanal makinesinde çalışır) başlattık.

```mermaid
flowchart TB
    subgraph HOST["🖥️ Tek fiziksel bilgisayar (20 thread, 15 GB RAM, Linux)"]
        DRV["🐍 Driver<br/>(Python scriptimiz)<br/>3 GB RAM"]
        M["👑 Spark Master<br/>port 7077 / Web UI 8080"]
        subgraph WS["Worker'lar (1, 2 veya 4)"]
            W1["Worker 1<br/>2 core, 2 GB"]
            W2["Worker 2<br/>2 core, 2 GB"]
            W3["Worker 3<br/>2 core, 2 GB"]
            W4["Worker 4<br/>2 core, 2 GB"]
        end
        DATA[("📁 Ortak klasör /data<br/>raw/ · parquet/ · parquet_raw/")]
        LOG[("📜 outputs/eventlogs<br/>Spark olay kayıtları")]
    end

    DRV -- "1. İşçi ister" --> M
    M -- "2. İşçileri atar" --> WS
    DRV -- "3. Görevleri gönderir" --> WS
    WS -- "4. Veriyi okur/yazar" --> DATA
    WS -- "5. Sonuçları döndürür" --> DRV
    DRV -. "benchmark sırasında" .-> LOG
```

- **Driver** (sürücü): bizim Python programımız. İşi planlar, böler ve sonuçları toplar.
- **Master** (ana düğüm): kümenin yöneticisi, Driver'a işçi tahsis eder.
- **Worker** (işçi): hesaplamayı yapan süreçler. Her birine 2 **core** (çekirdek) ve 2 GB RAM verildi.
- **/data ortak klasörü:** Gerçek kümelerde veri **HDFS**'te (*Hadoop Distributed File System*, birçok diske dağıtılmış dosya sistemi) durur. Tek makinede HDFS'in faydası olmadığı için ortak bir klasör kullanıldı.
- **Event log** (olay kaydı): Spark'ın her görevin süresini, ağdan ne kadar veri taşıdığını ve bellek temizliğine ne kadar zaman harcadığını yazdığı günlük. Hız testlerinde "neden yavaşladı?" sorusunu cevaplamak için kullanılıyor.

Aynı scriptler dört ortamda çalışıyor; hangisinde çalışacakları [scripts/settings.py](../scripts/settings.py)'deki `RUN_MODE` ayarıyla seçiliyor:
- **Yerel Standalone küme** ([scripts/cluster.sh](../scripts/cluster.sh), `RUN_MODE=standalone`): root yetkisi gerektirmiyor. Tek makinedeki ölçümler bununla alınıyor. Kurulum tek komutla yapılıyor: [scripts/00_setup.sh](../scripts/00_setup.sh) Python ortamını (**uv** ile) ve taşınabilir bir Java'yı (JDK 17) proje klasörüne kuruyor.
- **`local[*]`** (`RUN_MODE=local`): küme yok, Spark tüm çekirdekleri tek süreçte kullanıyor. Smoke test ve walkthrough notebook'u bunu kullanıyor.
- **Docker** ([Dockerfile](../Dockerfile), [docker-compose.yml](../docker-compose.yml)). **Docker** programları yalıtılmış **container**'larda çalıştırıyor. Hazır Spark imajında pandas ve pyarrow olmadığı için kendi imajımızı üretiyoruz; imaj derlenirken paketlerin import edilebildiği kontrol ediliyor (Recitation 3'teki gibi). Portlar yalnızca `127.0.0.1`'e açılıyor, yani ağdaki başka bir bilgisayar kümeye iş gönderemiyor.
- **Google Cloud Dataproc** ([scripts/dataproc/](../scripts/dataproc/), `RUN_MODE=dataproc`): Recitation 1'deki gibi gerçek bir bulut kümesi. 1 master + 4 worker VM, veri **Cloud Storage**'da (`gs://`). Scriptler `spark-submit` ile **YARN** üzerinde değişmeden çalışıyor. Hız testi burada **ayrı makinelerle** tekrarlanıyor; böylece tek makinedeki yavaşlamanın ne kadarının makinenin kendisinden (ortak disk, bellek, ağ) kaynaklandığı ayrılabiliyor. Küme 2 saat boşta kalınca kendini siliyor.

---

## 5. Pipeline: Adım adım ne oluyor?

**Pipeline** (veri hattı): ham verinin bir dizi adımdan sırayla geçip sonuca dönüştüğü süreç.

```mermaid
flowchart LR
    RAW[("Ham CSV<br/>~1.43 GiB")] --> E["01 ETL<br/>temizle · birleştir · Parquet<br/>partition ve format ölçümleri"]
    E --> PQ[("Parquet tabloları")]

    PQ --> F["02 FP-Growth<br/>kurallar + holdout + reyon düzeyi"]
    PQ --> A["03 Explicit ALS<br/>RMSE vs baseline, çeşitlilik"]
    PQ --> R["07 Next-basket ranking<br/>implicit ALS vs popülerlik"]
    PQ --> B["04 Benchmark<br/>1/2/4 worker × 3 tekrar<br/>yerel + Dataproc<br/>+ 04b event log analizi"]
    PQ --> T["10 Spark ayarları<br/>partition · AQE · join · Arrow · cache"]
    RAW --> S["08 Tek makine<br/>pandas vs Spark local"]
    F & A & R --> MOD[("data/models/<br/>kaydedilen modeller")]

    E & F & A & R & B & T & S --> OUT[("outputs/<br/>CSV + JSON + plans/")]
    OUT --> NB["notebooks/walkthrough.ipynb"]
    OUT --> PL["05 Grafikler"]
    PL --> EX["09 Rapor verisi<br/>LaTeX makroları + tablolar"]
    EX --> REP["Rapor (LaTeX)<br/>Beamer · 06 PowerPoint"]
```

| Adım | Script | Kısaca |
|---|---|---|
| – | `settings.py`, `common.py`, `plot_style.py` | Bütün ayarlar; Spark oturumu, açılış banner'ı ve Java kontrolü; tüm grafiklerin ortak renk ve stili |
| 0 | `00_setup.sh`, `00_download_data.sh` | Ortam kurulumu, veriyi indirme ve doğrulama |
| 1 | `01_etl_parquet.py` | **ETL** (*Extract–Transform–Load*: çek, dönüştür, yaz). CSV'leri **elle tanımlanmış şemayla** okur, bozuk satırları sayar, birleştirir ve Parquet'e `eval_set` / `source` klasörlerine bölerek yazar. Partition dengesini **yazmadan önce** ölçer, CSV ile Parquet'i **aynı tablolar üzerinde** karşılaştırır |
| 2 | `02_fpgrowth.py` | Birlikte alınan ürünler. Kuralları geçmiş siparişlerden çıkarıp son siparişlerde (Spark içinde, broadcast ile) sınar, reyon (*aisle*) düzeyinde de kural arar, modeli kaydeder |
| 3 | `03_als.py` | Puan tahmini yapan ALS. `rank` ve `regParam`'ı validation verisiyle seçer, hatasını (RMSE) "ortalamayı tahmin et" modeli ve varsayılan ayarla kıyaslar, önerilerin çeşitliliğini ölçer, modeli kaydeder |
| 4 | `04_run_benchmarks.sh` (+`04_benchmark_job.py`, `04b_parse_eventlogs.py`), `dataproc/run_benchmarks.sh` | 1/2/4 worker'la 3'er tekrar, karışık sırayla hız testi, hem tek makinede hem Dataproc'ta; event log'lardan shuffle ve bellek metrikleri |
| 5 | `05_plot_results.py` | Grafikler |
| 6 | `06_build_pptx.py` | PowerPoint sunumu (sayıları üretilen dosyadan okur) |
| 7 | `07_als_implicit_ranking.py` | Asıl öneri testi: geçmişe bakıp **son sepeti** tahmin etmek, sıralama metrikleriyle; implicit ALS ayarları zamanda bir önceki siparişle seçilir |
| 8 | `08_single_node_baseline.py` | Aynı dört işlemin aynı makinede pandas ve Spark `local[*]` ile yapılıp aynı yöntemle ölçülmesi |
| 9 | `09_export_report_data.py` | Bütün sayıları rapor ve sunum için LaTeX makrolarına ve tablolara dönüştürür |
| 10 | `10_spark_tuning_experiments.py` | Spark'ın kendi ayarlarının etkisi: shuffle partition sayısı × AQE, sort-merge vs broadcast join, Arrow, cache |
| dev | `dev/make_synthetic_data.py`, `dev/smoke_test.sh` | Gerçek veriyle aynı biçimde küçük sentetik veri; bütün Spark adımlarını Docker'da dakikalar içinde uçtan uca çalıştırır |

Her adımın ayrıntısı [03 numaralı dosyada](03_KOD_REHBERI_VE_SONUCLAR.md).

---

## 6. Sonuçlar

> ⚠️ **Durum:** Düzeltilmiş kod henüz tam veriyle yeniden çalıştırılmadı (ham veri bu repoda yok); yalnızca sentetik veriyle smoke test geçti. Aşağıdaki sayılar **ilk çalıştırmadan**. Her birinin yanında, yeni sürümde neyin değiştiği yazıyor. Yeniden çalıştırınca güncel değerler `report/generated/metrics.json` dosyasına yazılacak ve rapora otomatik olarak geçecek.

### 6.1 CSV vs Parquet
| | İlk çalıştırma | Ne değişti? |
|---|---|---|
| Boyut | 1,459 → 331 MiB (**4.41×**) | Bu rakam formatın etkisini değil, **pipeline**'ın etkisini gösteriyordu: Parquet tarafında özetlenmiş tablolar ve atılmış sütunlar vardı. Artık her CSV **bire bir** Parquet'e çevriliyor ve iki boyut ayrı ayrı raporlanıyor |
| Analitik sorgu | 9.76 → 0.60 s (**16.17×**) | İki taraf farklı tabloları tek seferde okuyordu. Artık aynı tablo ve aynı sorgu, 5 tekrarın medyanıyla ölçülüyor |

**Parquet**, verileri sütun sütun saklayan, sıkıştırılmış ve ikili (*binary*) bir dosya formatı. Neden hızlı olduğu [02'de](02_KAVRAMLAR_VE_YONTEMLER.md#2-parquet-neden-csvden-hızlı) anlatılıyor.

![CSV vs Parquet](../outputs/figures/csv_vs_parquet.png)

### 6.2 Partition dengesi
İlk çalıştırma **max/min = 1.004** buldu. Ama bu ölçüm, Spark'ın dosyayı tekrar okurken **bayt bazında** yaptığı bölmeyi ölçüyordu, bizim `user_id`'ye göre yaptığımız bölmeyi değil. Bayt bazlı bölme yapısı gereği zaten dengelidir. Güncel kod dengeyi **yazmadan önce**, gerçek hash partition'lar üzerinde ölçüyor. Ayrıca en aktif %1'lik kullanıcının verinin ne kadarını taşıdığını (**key skew**, anahtar çarpıklığı) da raporluyor.

### 6.3 "Bunu alan şunu da aldı" (FP-Growth)
3,346,083 sepetten çıkan en güçlü kurallar (ilk çalıştırma):

| Eğer sepette bu varsa... | ...şu da olma ihtimali yüksek | Lift |
|---|---|---|
| Organic Cilantro (kişniş) | Limes (misket limonu) | **5.80×** |
| Organic Garlic (sarımsak) | Organic Yellow Onion (soğan) | **5.72×** |
| Organic Lemon | Organic Hass Avocado | 3.66× |

**Lift = 5.80**: kişniş alan biri, ortalama müşteriye göre 5.8 kat daha büyük olasılıkla misket limonu da alıyor. Güncel sürüm iki şey ekliyor:
- **Holdout doğrulama:** Kurallar geçmiş siparişlerden çıkarılıp her kullanıcının **hiç görülmemiş son siparişinde** sınanıyor. Kural gerçekten genelleşiyor mu, ezber mi?
- **Ölçülmüş yorumlar:** Kuralların çoğunun sonucu muz (en popüler ürün). "Organik alan organik alır" iddiası artık bir kontrol grubuyla oranlanarak veriliyor.

![FP-Growth kuralları](../outputs/figures/fpgrowth_rules.png)

### 6.4 Kişisel öneriler (ALS)
| Ölçüm | İlk çalıştırma | Ne değişti? |
|---|---|---|
| Instacart RMSE | 0.6562 | Artık "herkese ortalamayı tahmin et" **baseline**'ı ve hedefin standart sapması ile birlikte veriliyor. Tek başına bir RMSE'nin iyi mi kötü mü olduğu bilinemez |
| Amazon RMSE | 1.7828 | Cold start yüzünden atılan test satırlarının oranı da raporlanıyor |
| Öneri çeşitliliği | 5 kullanıcıya 25 öneride **7 farklı ürün** | Artık 200 rastgele kullanıcı için "kaç farklı ürün önerildi" ve listelerin birbirine benzerliği ölçülüyor; çok az kişinin aldığı ürünleri ayıklayan bir filtre de var |
| Öneri kalitesi | ölçülmemişti | **Yeni:** son sepeti tahmin etme görevi, Precision@K ve NDCG@K gibi **sıralama metrikleri** ve iki popülerlik baseline'ı |

**RMSE** (*Root Mean Squared Error*) tahminlerin gerçek puanlardan ortalama ne kadar saptığını ölçüyor. Ama bir öneri sisteminin asıl işi puanı tahmin etmek değil, **doğru ürünleri en üste koymak**. Bunun ölçüsü sıralama metrikleri ([02, bölüm 7.7](02_KAVRAMLAR_VE_YONTEMLER.md#77-öneri-kalitesini-ölçmek-sıralama-metrikleri)).

### 6.5 Dağıtık hızlanma (speedup)
İlk çalıştırma (her biri **tek ölçüm**):

| Worker | Toplam core | FP-Growth | ALS | Toplam | Toplam speedup |
|---|---|---|---|---|---|
| 1 | 2 | 87.7 s | 111.0 s | 198.7 s | 1.00× |
| 2 | 4 | **60.0 s** | 74.6 s | **134.6 s** | **1.48×** |
| 4 | 8 | 75.4 s ⚠️ | **66.7 s** | 142.1 s | 1.40× |

```mermaid
xychart-beta
    title "Toplam süre (saniye) - worker sayısına göre (ilk çalıştırma)"
    x-axis ["1 worker", "2 worker", "4 worker"]
    y-axis "Saniye" 0 --> 220
    bar [198.7, 134.6, 142.1]
    line [198.7, 99.4, 49.7]
```
*(Çubuklar ölçülen süreyi, çizgi ideal durumu gösteriyor: işçi sayısı iki katına çıkınca süre yarıya iner.)*

- 2 worker'da her şey hızlandı. 4 worker'da **ALS hızlanmaya devam etti** (1.66×), **FP-Growth ise yavaşladı**.
- Güncel sürüm her ölçümü **3 kez, karışık sırayla** tekrarlıyor ve ortalama ± standart sapma veriyor. Yavaşlamanın sebebini tahmin etmek yerine **event log**'lardan ölçüyor: işçiler arası veri taşıma (**shuffle**), bekleme süresi, bellek temizliği (**GC**). Ayrıca **Karp–Flatt metriğini** hesaplıyor: ilk verilerde FP-Growth için bu değer 0.37'den 0.81'e çıkıyor. Bu da sorunun sabit bir sıralı kısımdan değil, işçi sayısıyla **büyüyen** iletişim yükünden kaynaklandığını gösteriyor ([02, bölüm 8](02_KAVRAMLAR_VE_YONTEMLER.md#8-speedup-verimlilik-ve-neden-4-worker-bazen-daha-yavaş)).

![Speedup](../outputs/figures/speedup_benchmark.png)

---

## 7. Proje zaman çizelgesi

```mermaid
timeline
    title YZV411E Proje Süreci
    Proposal : Problem tanımı
             : Veri seçimi (Instacart + Amazon)
             : Hedefler (FP-Growth, ALS, 1-2-4 worker)
    Progress Report : Spark kümesi (1 master + 2 worker)
                    : HDFS yerine ortak /data
                    : UNION ile birleştirme, Parquet
    Final (ilk sürüm) : FP-Growth, ALS, benchmark
                      : IEEE rapor + sunum
    Review : 23 bulgu (3 kritik)
           : docs/04_PROJE_REVIEW.md
    review-fixes dalı : Doğru ölçümler (skew, 1:1 Parquet)
                      : Baseline + ranking değerlendirme
                      : Tekrarlı benchmark + event log
                      : Sayılar çıktılardan otomatik
    course-alignment dalı : Ders materyalleriyle uyum (05)
                          : Hiperparametre seçimi + model kaydı
                          : Spark ayar deneyleri + explain planları
                          : Dataproc + smoke test + notebook
```

| Proposal'daki hedef | Durum |
|---|---|
| >1 GB veri | ✅ ~1.43 GiB |
| CSV → Parquet + `user_id` hash partitioning | ✅ (ölçüm yöntemi düzeltildi) |
| FP-Growth ile support/confidence/lift | ✅ (+ holdout doğrulama) |
| ALS + RMSE | ✅ (+ baseline, + sıralama metrikleri) |
| Single-node vs distributed | ✅ Pandas baseline eklendi |
| 1 vs 2 vs 4 worker speedup grafiği | ✅ (3 tekrar, hata çubuklu) |
| Hadoop HDFS | 🔄 Gerekçeli olarak ortak klasörle değiştirildi |
| Docker ile çoklu düğüm | ✅ Özel imajla düzeltildi (pyarrow + import kontrolü); smoke test Docker'da |
| Çok makineli küme | 🔄 Dataproc scriptleri hazır, henüz çalıştırılmadı |

---

## 8. Klasör haritası

```mermaid
flowchart LR
    ROOT["repo kökü"] --> SC["scripts/<br/>00–10 adımlar, settings.py, common.py<br/>dataproc/, dev/"]
    ROOT --> NBK["notebooks/<br/>walkthrough.ipynb"]
    ROOT --> OUT["outputs/<br/>CSV/JSON sonuçlar, figures/, plans/, eventlogs/"]
    ROOT --> REP["report/<br/>.tex + generated/ + figures/"]
    ROOT --> PRE["presentation/<br/>Beamer .tex, .pptx, generated/"]
    ROOT --> DOC["docs/<br/>📍 bu belgeler"]
    ROOT --> CFG["Dockerfile, docker-compose.yml<br/>pyproject.toml, uv.lock"]
    ROOT -. "git'te yok" .-> DAT["data/<br/>raw · parquet · parquet_raw · models"]
```

`data/` çok büyük olduğu için repoda yok. [scripts/00_download_data.sh](../scripts/00_download_data.sh) veriyi indirip doğru yerlere koyuyor ve dosyaları kontrol ediyor.

---

➡️ **Devam:** [02_KAVRAMLAR_VE_YONTEMLER.md](02_KAVRAMLAR_VE_YONTEMLER.md): Spark, Parquet, FP-Growth, ALS ve ölçeklenmenin nasıl çalıştığı.

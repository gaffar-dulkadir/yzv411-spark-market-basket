# 04 — Proje Review'u: Bulgular, Kanıtlar ve Önerilen Çözümler

> **Kapsam:** Proposal ([yzv411_project_proposal.pdf](../yzv411_project_proposal.pdf)), progress raporu ([yzv411_progress.pdf](../yzv411_progress.pdf)), final raporu ([report/yzv411_final_report.tex](../report/yzv411_final_report.tex) ve PDF'i), sunum ([presentation/yzv411_presentation.tex](../presentation/yzv411_presentation.tex), [scripts/06_build_pptx.py](../scripts/06_build_pptx.py)), bütün kod ([scripts/](../scripts/)), yapılandırma dosyaları ve [outputs/](../outputs/) altındaki ölçüm çıktıları.
>
> **Yöntem:** Bir PR reviewer gibi her iddiayı kaynağına kadar izledim: rapordaki cümle → onu üreten kod satırı → kodun ürettiği çıktı dosyası. Ham veri (`data/`) pakette olmadığı için kodu yeniden çalıştıramadım. Bulgular kod okuma, çıktı dosyalarının analizi ve belgeler arası karşılaştırmayla elde edildi.
>
> **Kanıt etiketleri:**
> - ✅ **Doğrulandı**: Kod veya çıktı dosyasından doğrudan gösterilebiliyor.
> - ⚠️ **Olası**: Güçlü gerekçesi var ama doğrulamak için veriye ya da çalıştırmaya ihtiyaç var.
>
> Linkler `docs/` klasörüne göre göreli yazıldı ve VS Code'da tıklanınca ilgili satıra gidiyor.
>
> **Güncelleme:** Bu bulgular `review-fixes` dalında uygulandı. Uygulama durumu için [bölüm 9](#9-uygulama-durumu). Satır numaraları **ilk sürüme** (`main`, commit `3ac2448`) ait; düzeltilmiş kodda satırlar kaydı. Eski hali görmek için: `git show 3ac2448:scripts/01_etl_parquet.py`.

---

## 0. Yönetici özeti

Proje **uçtan uca çalışan, düzenli ve büyük ölçüde tekrar üretilebilir** bir Spark pipeline'ı. Proposal'da söz verilen her teslimat yapılmış. Kod okunabilir, çıktılar JSON/CSV olarak saklanmış, grafikler koddan üretiliyor. Rapor bazı zayıflıkları (popularity bias, shuffle overhead) kendisi dürüstçe kabul ediyor.

Buna karşın raporun **öne çıkardığı üç ana sayının üçü de metodolojik olarak sorunlu**:

| Rapordaki iddia | Sorun |
|---|---|
| "Partition dengesi max/min = **1.004**" | Ölçülen şey bizim hash partition'ımız değil, Spark'ın okuma sırasında bayt bazında yaptığı bölme. Bu bölme yapısı gereği zaten dengeli ([K1](#k1--skew-ölçümü-hash-partitionı-değil-okuma-splitlerini-ölçüyor)) |
| "Parquet **4.41×** küçük, **16.17×** hızlı" | Karşılaştırılan tablolar aynı değil. Parquet tarafı türetilmiş/özetlenmiş tablolar ve atılmış sütunlar içeriyor ([K2](#k2--csv-vs-parquet-karşılaştırması-aynı-veriyi-karşılaştırmıyor)) |
| "Instacart RMSE **0.6562**" | Hedef değişken sentetik ve dar aralıklı. Karşılaştırma için bir baseline yok. Random split ve RMSE, öneri kalitesini ölçmüyor ([K3](#k3--als-değerlendirmesi-öneri-kalitesi-hakkında-sonuç-çıkarmaya-izin-vermiyor)) |

Bunlar projeyi "çalışmıyor" kılmıyor. Ama sunumda hocadan gelecek ilk sorular büyük ihtimalle bunlar olur. Çoğu **birkaç satırlık kod değişikliği ve yeniden çalıştırma** ile düzeltilebilir ([bölüm 6: yol haritası](#6-düzeltme-ve-geliştirme-yol-haritası)).

```mermaid
pie showData
    title Bulguların önem dağılımı (23 bulgu)
    "🔴 Kritik" : 3
    "🟠 Önemli" : 10
    "🟡 Minör" : 10
```

---

## 1. Bulgu haritası: Hangi bulgu pipeline'ın neresinde?

```mermaid
flowchart LR
    subgraph ETL["01_etl_parquet.py"]
        e1["Okuma ve temizlik"]
        e2["Amazon hash ID<br/>🟠Ö3 🟡m1"]
        e3["Instacart skoru<br/>🟠Ö2"]
        e4["repartition(user_id)<br/>🟠Ö8"]
        e5["Skew ölçümü<br/>🔴K1"]
        e6["CSV vs Parquet<br/>🔴K2 🟡m4"]
    end
    subgraph FP["02_fpgrowth.py"]
        f1["Sepetler + FP-Growth"]
        f2["Kural yorumu<br/>🟠Ö9 🟡m2 🟡m5"]
    end
    subgraph ALS["03_als.py"]
        a1["randomSplit + RMSE<br/>🔴K3 🟡m3"]
        a2["Top-5 öneri<br/>🟠Ö1"]
    end
    subgraph BM["04_*benchmark*"]
        b1["1/2/4 worker<br/>🟠Ö4 🟡m10"]
    end
    subgraph DOC["Rapor / Sunum / README"]
        d1["Elle yazılmış sayılar<br/>🟠Ö10"]
        d2["İfade hataları<br/>🟡m5 🟡m6 🟡m7"]
        d3["Kurulum / Docker<br/>🟠Ö6 🟠Ö7"]
        d4["Motivasyon<br/>🟠Ö5"]
    end
    ETL --> FP & ALS & BM --> DOC
```

---

## 2. Güçlü yönler (korunması gerekenler)

| # | Güçlü yön | Referans |
|---|---|---|
| G1 | Pipeline adım adım numaralı scriptlere bölünmüş. Her adım çıktısını `outputs/` altına makinece okunabilir (JSON/CSV) yazıyor | [scripts/](../scripts/), [outputs/](../outputs/) |
| G2 | Bağımlılıklar `uv.lock` ile sabitlenmiş. PySpark sürümü `3.5.5` olarak pinlenmiş | [pyproject.toml](../pyproject.toml) |
| G3 | `inferSchema=False` ile okuma ve açık `cast`: hem hızlı hem kontrollü | [01_etl_parquet.py:54-59](../scripts/01_etl_parquet.py#L54-L59) |
| G4 | FP-Growth isim yerine tam sayı `product_id` üzerinde çalışıyor (shuffle yükü azalıyor). İsimler sadece sonda geri ekleniyor | [02_fpgrowth.py:51](../scripts/02_fpgrowth.py#L51) |
| G5 | 4 deneyde tekrar kullanılan sepet tablosu `cache()` edilmiş ve sonunda `unpersist()` ile bırakılmış | [02_fpgrowth.py:52](../scripts/02_fpgrowth.py#L52) |
| G6 | RMSE kaynak bazında ayrıştırılmış (Instacart / Amazon). Projenin en öğretici analizi bu | [03_als.py:78-86](../scripts/03_als.py#L78-L86) |
| G7 | Önerilerde `left_anti` join ile zaten alınmış ürünler çıkarılmış | [03_als.py:117-118](../scripts/03_als.py#L117-L118) |
| G8 | `seed=42` ile tekrar üretilebilir bölünme ve ALS başlangıcı | [03_als.py:49](../scripts/03_als.py#L49) |
| G9 | Benchmark tamamen otomatik: küme kur → çalıştır → kapat döngüsü | [04_run_benchmarks.sh](../scripts/04_run_benchmarks.sh) |
| G10 | Bütün figürler koddan üretiliyor. `outputs/`, `report/` ve `presentation/` altındaki kopyalar **bayt bayt aynı** (md5 ile kontrol edildi) | [05_plot_results.py](../scripts/05_plot_results.py) |
| G11 | HDFS yerine ortak klasör kullanma kararı progress raporunda gerekçesiyle açıklanmış | progress §I.A |
| G12 | Rapor, popülerlik yanlılığını ve tek makinedeki shuffle maliyetini kendisi kabul ediyor | [report:278](../report/yzv411_final_report.tex#L278), [report:312](../report/yzv411_final_report.tex#L312) |

---

## 3. 🔴 Kritik bulgular

### K1 — Skew ölçümü hash partition'ı değil, okuma split'lerini ölçüyor
**Durum:** ✅ Doğrulandı (tutarsızlık) · ⚠️ Olası (sebep)

**Ne?** Rapor, `repartition(16, "user_id")` ile yapılan hash bölmenin dengeli olduğunu max/min = 1.004 değeriyle kanıtladığını söylüyor. Ama:

1. Kodda partition sayısı varsayılan olarak **16** ([01_etl_parquet.py:31](../scripts/01_etl_parquet.py#L31)). Rapor da 16 diyor ([report:98](../report/yzv411_final_report.tex#L98), [report:139](../report/yzv411_final_report.tex#L139)). Oysa ölçüm çıktısında **4** partition var ([etl_summary.json](../outputs/etl_summary.json) → `"num_partitions": 4`, [partition_distribution.csv](../outputs/partition_distribution.csv)).
2. Ölçüm, veri diske yazıldıktan sonra **tekrar okunurken** yapılıyor ([01_etl_parquet.py:165-168](../scripts/01_etl_parquet.py#L165-L168)). Parquet okunurken Spark yazım sırasındaki partition'ı hatırlamaz. Okuma bölmelerini (*input split*) **dosya baytına ve core sayısına göre** kendisi hesaplar: `maxSplitBytes = min(128MB, max(4MB, toplamBayt / defaultParallelism))`. 4 core'lu kümede bu formül ~4 eşit bayt dilimi üretir. Yani 1.004 dengesi **hash fonksiyonumuzun değil, Spark'ın bayt bazlı bölmesinin** sonucu. Hash bölme kötü olsaydı bile bu ölçüm yine ~1.0 çıkardı.
3. Sunum bu bölmeleri "**per worker** read split" olarak sunuyor ([presentation.tex:137](../presentation/yzv411_presentation.tex#L137), [06_build_pptx.py:290](../scripts/06_build_pptx.py#L290)). Oysa split'ler worker'lara bire bir karşılık gelmiyor.
4. Grafik ekseninde "Partition ID (Hash Partitioned by user_id)" yazıyor ([05_plot_results.py:77](../scripts/05_plot_results.py#L77)). Bu etiket ölçülen şeyle örtüşmüyor.

**Neden önemli?** Raporun "skew yok" sonucu kanıtsız kalıyor. Asıl risk de başka yerde: hash, **anahtarları** dengeler, **satırları** dengelemez. Çok aktif birkaç kullanıcı (*power user*) veya Amazon tarafındaki hash çakışmaları ([Ö3](#ö3--amazon-id-hashlemesi-çakışma-ve-tekrar-riski)) gerçek bir skew yaratabilir ve bu ölçüm onu hiç görmez.

**Önerilen çözüm:** Ölçümü `repartition`'dan **hemen sonra, yazmadan önce** yapın. Ayrıca anahtar düzeyindeki skew'u da raporlayın:
```python
# 01_etl_parquet.py: unified_interactions oluşturulduktan sonra, write'tan ÖNCE
hash_parts = (unified_interactions
              .withColumn("pid", F.spark_partition_id())
              .groupBy("pid").count().orderBy("pid").collect())

# Anahtar düzeyinde skew: en ağır kullanıcılar toplamın ne kadarını taşıyor?
top_users = (unified_interactions.groupBy("user_id").count()
             .orderBy(F.desc("count")).limit(20).toPandas())
```
Raporda iki sayıyı ayrı ayrı verin: "hash partition max/min" ve "en büyük kullanıcının satır payı". `NUM_PARTITIONS` hangi değerle çalıştırıldıysa ona göre rapordaki "16" ifadesini düzeltin.

---

### K2 — CSV vs Parquet karşılaştırması aynı veriyi karşılaştırmıyor
**Durum:** ✅ Doğrulandı

**Ne?** Rapor "4.41× daha küçük, 16.17× daha hızlı" diyor ([report:33](../report/yzv411_final_report.tex#L33) özet, [report:124](../report/yzv411_final_report.tex#L124) tablo). Kodda ise:

| Ölçüm | CSV tarafı | Parquet tarafı | Sorun |
|---|---|---|---|
| **Boyut** | 7 ham CSV dosyası | `parquet/` klasörünün tamamı ([L217](../scripts/01_etl_parquet.py#L217)) | Parquet tarafında Amazon'un ham hali yok. Onun yerine `unified_interactions` var: Instacart'ın **özetlenmiş** (33.8M → 13.9M satır) hali ve Amazon'un **`timestamp` sütunu atılmış** hali. Ayrıca `order_products`'a `user_id` eklenmiş. Yani boyut farkının bir kısmı formattan değil, **veri azaltmadan** geliyor |
| **Sayma** | prior + train + orders + amazon (4 dosya) | baskets + orders + unified (3 tablo) ([L187-L196](../scripts/01_etl_parquet.py#L187-L196)) | Farklı tablolar, farklı satır sayıları |
| **Analitik sorgu** | `order_products__prior` + ham amazon | `instacart_order_products` (**prior+train**) + `unified_interactions` ([L201-L210](../scripts/01_etl_parquet.py#L201-L210)) | Farklı tablolar |
| **Koşullar** | Önce ölçülüyor | Sonra ölçülüyor, dosyalar az önce yazıldığı için muhtemelen işletim sistemi önbelleğinde | Tek ölçüm, sıra etkisi, JVM ısınması (*JIT warm-up*) Parquet lehine |

**Neden önemli?** Parquet'in CSV'den hızlı olduğu tartışmasız bir gerçek, yani yön doğru. Ama **büyüklük** (4.41×, 16.17×) iddia edildiği gibi "format kazancı" değil. Hoca "aynı tabloyu mu ölçtünüz?" diye sorarsa savunmak zor.

**Önerilen çözüm:** Ham her CSV'yi **bire bir** Parquet'e çevirin (sütun atmadan, özetlemeden). Aynı sorguyu her iki formatta 5 kez çalıştırın ve ilk ölçümü ısınma sayıp atın:
```python
import statistics, time

def bench(fn, n=5):
    fn()                                   # warm-up, atılır
    ts = []
    for _ in range(n):
        t = time.perf_counter(); fn(); ts.append(time.perf_counter() - t)
    return statistics.median(ts), statistics.stdev(ts)

for name in ["order_products__prior", "orders"]:
    spark.read.csv(f"{raw}/{name}.csv", header=True) \
         .write.mode("overwrite").parquet(f"{pq_raw}/{name}")      # 1:1 dönüşüm

csv_q = lambda: spark.read.csv(f"{raw}/order_products__prior.csv", header=True) \
                    .agg(F.sum(F.col("reordered").cast("int"))).collect()
pq_q  = lambda: spark.read.parquet(f"{pq_raw}/order_products__prior") \
                    .agg(F.sum(F.col("reordered").cast("int"))).collect()
```
Raporda iki ayrı tablo verin: "format kazancı (1:1)" ve "pipeline kazancı (özetleme dahil)". İkisi de değerli ama ayrı şeyler.

---

### K3 — ALS değerlendirmesi öneri kalitesi hakkında sonuç çıkarmaya izin vermiyor
**Durum:** ✅ Doğrulandı (tasarım) · ⚠️ Olası (sayısal etki)

**Ne?** Dört sorun üst üste biniyor:

1. **Hedef sentetik:** Instacart skoru bir formülle üretiliyor ([01_etl_parquet.py:143-149](../scripts/01_etl_parquet.py#L143-L149)). Bu formül pratikte `1 + ln(2c)` ifadesine indirgeniyor ([Ö2](#ö2--reorder_count-yeni-bilgi-taşımıyor-formül-1--ln2c-ifadesine-indirgeniyor)). Değerler ayrık ve dar aralıkta: c=1 → 1.69, c=2 → 2.39, c=3 → 2.79... Instacart'ta çiftlerin büyük kısmı 1–2 kez alınmış, yani hedef birkaç değerde yığılı. **Varyansı düşük bir hedefte RMSE kendiliğinden düşük çıkar.**
2. **Baseline yok:** "Herkese eğitim ortalamasını tahmin et" gibi en basit bir modelin RMSE'si raporlanmamış. 0.66'nın iyi mi kötü mü olduğu bilinemiyor.
3. **Yanlış görev ve metrik:** Öneri sisteminin işi "puanı 0.1 hassasiyetle tahmin etmek" değil, **doğru ürünleri üst sıralara koymak**. Bunun ölçüsü RMSE değil; **Precision@K** (ilk K önerinin yüzde kaçı gerçekten alındı), **Recall@K** ve **NDCG@K** (doğru ürünler ne kadar üst sırada) gibi **ranking metrics**. Satın alma sayısı tipik bir implicit veri olduğu için literatürdeki doğru model `implicitPrefs=True` (Hu, Koren & Volinsky, 2008). Rapor bunu sadece future work olarak anıyor ([report:318](../report/yzv411_final_report.tex#L318)).
4. **Random split zamanı yok sayıyor:** `randomSplit` ([03_als.py:49](../scripts/03_als.py#L49)) geleceği geçmişle karıştırıyor. Oysa Instacart veri seti zaten doğal bir zaman bölmesiyle geliyor: `eval_set = prior` (geçmiş siparişler) ve `train` (her kullanıcının **son** siparişi). Kod bu bölmeyi `unionByName` ile birleştirip yok ediyor ([01_etl_parquet.py:76](../scripts/01_etl_parquet.py#L76)).

Ek olarak iki farklı ölçekteki ve anlamdaki veri setinin tek bir "genel RMSE" (1.2386) altında birleştirilmesi yorumlanabilir bir sayı vermiyor.

**Neden önemli?** Raporun ALS bölümündeki "classic collaborative filtering insight" yorumu ([report:243](../report/yzv411_final_report.tex#L243)) bu sorunlar nedeniyle ayakta kalamayabilir: Instacart'ın düşük RMSE'si veri yoğunluğundan çok hedefin dar aralığından kaynaklanıyor olabilir.

**Önerilen çözüm (artan iddialılıkla):**
```python
# (a) Minimum: baseline RMSE. Beş satır, mutlaka eklenmeli
mu = train_df.groupBy("source").agg(F.avg("interaction").alias("mu"))
base = test_df.join(mu, "source").withColumn("prediction", F.col("mu"))
for s in ["instacart", "amazon"]:
    print(s, rmse_eval.evaluate(base.filter(F.col("source") == s)))
# Hedefin standart sapmasını da raporlayın: RMSE'nin anlamlı olduğu üst sınır budur
```
```python
# (b) Doğru yaklaşım: Instacart için zaman bölmesi + implicit ALS + ranking metrics
from pyspark.ml.evaluation import RankingEvaluator
train = prior_counts            # (user, item, purchase_count): sadece eval_set='prior'
truth = last_order_items        # her kullanıcının 'train' siparişindeki ürünler

als = ALS(userCol="user_id", itemCol="item_id", ratingCol="purchase_count",
          implicitPrefs=True, alpha=40.0, rank=32, regParam=0.05, maxIter=10, seed=42)
model = als.fit(train)
recs = model.recommendForUserSubset(truth.select("user_id").distinct(), 10)
pred = recs.select("user_id", F.expr("transform(recommendations, r -> cast(r.item_id as double))").alias("prediction"))
lbl  = truth.groupBy("user_id").agg(F.collect_list(F.col("item_id").cast("double")).alias("label"))
ev = RankingEvaluator(predictionCol="prediction", labelCol="label", metricName="precisionAtK", k=10)
print("P@10:", ev.evaluate(pred.join(lbl, "user_id")))
```
Mutlaka bir **popularity baseline** ile karşılaştırın: herkese en çok satan 10 ürünü önermek. Öneri sistemlerinde bu baseline şaşırtıcı derecede güçlüdür. ALS onu geçemiyorsa bunu da raporlamak gerekir.

---

## 4. 🟠 Önemli bulgular

### Ö1 — Öneriler fiilen kişiselleştirilmemiş
**Durum:** ✅ Doğrulandı

- [sample_recommendations.csv](../outputs/sample_recommendations.csv) dosyasındaki 25 öneride (5 kullanıcı × 5) **yalnızca 7 farklı ürün** var. *Orange Energy Shots* 5 kullanıcının **hepsinde 1. sırada**, *Pure Zero* ise hepsinde 2. sırada.
- Rapor bu durumu "user-specific preferences surface in distinct rankings" diye yorumluyor ([report:278](../report/yzv411_final_report.tex#L278)). Veri bu iddiayı desteklemiyor.
- Muhtemel mekanizma (⚠️): *Resin IIPA* ve *Very Rare Blended Scotch Whisky* gibi **az sayıda kişinin çok sık aldığı** ürünler yüksek skor alıyor. Spark ALS, regularization'ı her ürünün etkileşim sayısıyla ölçekliyor (ALS-WR). Bu yüzden az etkileşimli ürünlerin vektörleri aşırı uyum gösterip (overfit) büyüyebiliyor.
- Örnek kullanıcılar en aktif 5 kişi ([03_als.py:103](../scripts/03_als.py#L103)). Bu kullanıcılar tipik kullanıcıyı temsil etmiyor.

**Çözüm:** (1) Aday ürünleri en az N farklı alıcısı olanlarla sınırlayın (`countDistinct("user_id") >= 50`). (2) Implicit ALS'ye geçin ([K3](#k3--als-değerlendirmesi-öneri-kalitesi-hakkında-sonuç-çıkarmaya-izin-vermiyor)). (3) **Catalog coverage** (önerilen farklı ürün sayısı / katalog boyutu) ve **intra-list diversity** metriklerini raporlayın. (4) Örnek kullanıcıları rastgele seçin, ya da hafif/orta/ağır kullanıcı gruplarından birer kişi alın. (5) Raporun 278. satırındaki ifadeyi düzeltin.

---

### Ö2 — `reorder_count` yeni bilgi taşımıyor: formül `1 + ln(2c)` ifadesine indirgeniyor
**Durum:** ✅ Doğrulandı (veri setinin tanımından)

Instacart'ta `reordered = 1` "bu kullanıcı bu ürünü **daha önce** almıştı" demek. Bir `(kullanıcı, ürün)` çifti c kez alındıysa ilk alımda `reordered=0`, sonraki c−1 alımda `1` olur. Yani **`reorder_count = c − 1`**, dolayısıyla `c + r = 2c − 1` ([01_etl_parquet.py:142-149](../scripts/01_etl_parquet.py#L142-L149)):

$$\text{interaction} = \min(5,\ 1 + \ln(2c))$$

Rapor ve sunum formülü "satın alma + reorder sinyalini birleştiriyor" gibi sunuyor ([report:93](../report/yzv411_final_report.tex#L93)), oysa reorder ek bir sinyal katmıyor.

**Çözüm:** Formülü `1 + ln(1 + c)` gibi sadeleştirin ve bunu açıkça yazın. Daha anlamlı bir sinyal istenirse kullanıcının **toplam sipariş sayısına göre normalize edilmiş** alım oranını kullanın: `c / kullanıcının_sipariş_sayısı`. Böylece "10 siparişin 10'unda aldı" ile "100 siparişin 10'unda aldı" ayrışır.

---

### Ö3 — Amazon ID hash'lemesi: çakışma ve tekrar riski
**Durum:** ✅ Doğrulandı (tasarım) · ⚠️ Olası (büyüklük)

- ID'ler `abs(xxhash64(id)) % 50_000_000` ile üretiliyor ([01_etl_parquet.py:128-129](../scripts/01_etl_parquet.py#L128-L129)). Bu, 50 milyon kutuya rastgele dağıtmak demek. **Birthday paradox** yüzünden beklenen çakışan çift sayısı yaklaşık **n² / (2m)**. Örneğin n = 5 milyon kullanıcı için ≈ **250 bin çakışma**: iki farklı kişi aynı kullanıcı sayılır. Ürünler için de aynı risk var, daha küçük ölçekte.
- Raporun "hash eliminates ID collisions" ifadesi yalnızca Instacart–Amazon **arası** çakışmayı kapsıyor ([report:97](../report/yzv411_final_report.tex#L97)). Amazon'un **kendi içindeki** çakışmalardan söz etmiyor.
- Aynı kullanıcının aynı `parent_asin`'e birden fazla puanı olabilir (ürün varyantları aynı parent'ı paylaşıyor). Bu kayıtlar tekilleştirilmiyor. `randomSplit` aynı çifti hem train hem test setine düşürebilir (**data leakage**: test bilgisinin eğitime sızması).

**Çözüm:**
```python
# Çakışmayı ölç
n_raw  = amazon_raw.select(u_col).distinct().count()
n_hash = amazon_interactions.select("user_id").distinct().count()
print("çakışan kullanıcı:", n_raw - n_hash)

# Çakışmasız, ardışık ID üret (ALS int ister)
users = amazon_raw.select(u_col).distinct().rdd.zipWithIndex() \
        .map(lambda x: (x[0][0], x[1] + AMAZON_ID_OFFSET)).toDF([u_col, "user_id"])

# Tekrar eden (user, item) puanlarını tekilleştir
amazon_interactions = amazon_interactions.groupBy("user_id", "item_id", "source") \
                                         .agg(F.avg("interaction").alias("interaction"))
```

---

### Ö4 — Benchmark metodolojisi sonuçları kesinleştirmeye yetmiyor
**Durum:** ✅ Doğrulandı (tasarım)

1. **Tek ölçüm:** Her worker sayısı için bir kez çalıştırılmış ([04_run_benchmarks.sh:15](../scripts/04_run_benchmarks.sh#L15)). Varyans bilinmiyor. FP-Growth'un 60 s'den 75 s'ye çıkması gürültü mü yoksa gerçek bir etki mi, ayırt edilemiyor.
2. **Sabit sıra:** Ölçümler hep 1 → 2 → 4 sırasıyla alınmış. İşletim sistemi dosya önbelleği sonraki koşulara avantaj sağlıyor.
3. **Shuffle hipotezi ölçülmemiş:** Rapor 4-worker yavaşlamasını shuffle ve I/O çekişmesine bağlıyor ([report:312](../report/yzv411_final_report.tex#L312)), ama hiçbir shuffle metriği (shuffle read/write baytı, GC süresi, spill) toplanmamış. Alternatif bir açıklama: 4 × 2 GB worker + 3 GB driver = **11 GB / 15 GB RAM**, yani bellek baskısı ve **GC** (*garbage collection*, Java'nın kullanılmayan belleği temizleme duraklamaları).
4. **"Gerçek kümede daha iyi ölçeklenirdi"** cümlesi desteklenmeyen bir tahmin.
5. **Amdahl yorumu eksik:** Ölçülen veriyle **Karp–Flatt metriği** (deneysel seri kesir, $e = \frac{1/S - 1/p}{1 - 1/p}$) hesaplandığında:

| Aşama | p=2 → e | p=4 → e |
|---|---|---|
| FP-Growth | 0.37 | **0.81** |
| ALS | 0.34 | 0.47 |
| Toplam | 0.36 | 0.62 |

Amdahl yasasında seri kesir sabit kalır. Burada ise **p arttıkça büyüyor**. Bu, sorunun sabit bir seri kısım değil, **worker sayısıyla artan paralelleştirme yükü** (iletişim/koordinasyon) olduğunu gösteriyor. Rapordaki hipotezi destekleyen güçlü bir argüman, ama raporda yer almıyor.

**Çözüm:**
```python
# 04_benchmark_job.py: SparkSession'a ekleyin
.config("spark.eventLog.enabled", "true")
.config("spark.eventLog.dir", f"file://{output_dir}/eventlogs")
```
```bash
# 04_run_benchmarks.sh: 3 tekrar ve karışık sıra
for REP in 1 2 3; do
  for W in $(shuf -e 1 2 4); do ...; done
done
```
Event log'lardan aşama (stage) bazında `shuffleReadBytes`, `shuffleWriteBytes`, `jvmGCTime` değerlerini çıkarıp tabloya ekleyin. Speedup değerlerini ortalama ± standart sapma olarak raporlayın. Karp–Flatt tablosunu da rapora koyun.

---

### Ö5 — Motivasyon ("Pandas yetmez") test edilmemiş. Proposal'daki tek düğüm karşılaştırması yapılmamış
**Durum:** ✅ Doğrulandı

- Proposal "single-node processing vs distributed Spark workers" karşılaştırması vaat ediyor (proposal §4). Final raporunda en küçük durum bile **Spark 1 worker** ile ölçülmüş. Spark'sız bir tek makine baseline'ı yok.
- Rapor Pandas'ın bu veriyle başa çıkamadığını söylüyor ([report:33](../report/yzv411_final_report.tex#L33)). Oysa `order_products` (33.8M × 4 sütun, int32) yaklaşık **0.5 GB** tutuyor ve deneylerin yapıldığı 15 GB'lık makinede rahatça belleğe sığar. Tek makinede çalışan bir implicit ALS kütüphanesi de bu boyutta muhtemelen saniyeler içinde biter.

**Neden önemli?** Big data dersinde "neden Spark?" sorusu kaçınılmaz. Ölçüm yoksa cevap zayıf kalır.

**Çözüm:** (1) Aynı işlemi (sepet oluşturma ve sayımlar) Pandas ile yapıp süre ve tepe bellek kullanımını ölçün. FP-Growth için one-hot matrisin (3.3M × 49.7K) belleğe sığmadığını **sayıyla** gösterin. (2) Spark'ı `local[1]` modunda çalıştırarak gerçek bir tek çekirdek baseline'ı alın. (3) Motivasyon metnini dürüstçe yeniden çerçeveleyin: "Bu veri tek makineye sığıyor. Amaç, yatay ölçeklenebilen bir mimariyi göstermek ve ölçeklenme davranışını ölçmek."

---

### Ö6 — Docker yolu büyük olasılıkla uçtan uca çalışmıyor
**Durum:** ⚠️ Olası (çalıştırılmadı)

- `02_fpgrowth.py` ve `03_als.py`, `toPandas()` kullanıyor ([02_fpgrowth.py:45](../scripts/02_fpgrowth.py#L45), [L98](../scripts/02_fpgrowth.py#L98), [L104](../scripts/02_fpgrowth.py#L104); [03_als.py:135](../scripts/03_als.py#L135)). `apache/spark:3.5.5-python3` imajında pandas kurulu değil ([docker-compose.yml:3](../docker-compose.yml#L3)), bu yüzden bu adımlar `ImportError` ile kırılır.
- README'nin Docker bölümü yalnızca 1. adımı gösteriyor ([README.md:88](../README.md#L88)).
- `spark-submit` ile çalıştırıldığında kod içindeki `spark.driver.memory=3g` ayarı **etkisiz kalır**, çünkü driver JVM'i bu satır okunmadan önce başlamış oluyor. Ayarın `--driver-memory 3g` parametresiyle verilmesi gerekir.
- Proposal ve progress raporu Docker'ı ana ortam olarak sunuyor. Final sonuçları ise Docker'sız yerel kümeyle alınmış. Rapor bunu belirtiyor, ama Docker yolunun doğrulanmadığı söylenmiyor.

**Çözüm:**
```dockerfile
# Dockerfile
FROM apache/spark:3.5.5-python3
USER root
RUN pip install --no-cache-dir "pandas>=2.2" "numpy>=1.26" "pyarrow>=15"
USER spark
```
`docker-compose.yml` içinde `image:` yerine `build: .` kullanın. README'ye beş adımın tamamını `--driver-memory 3g` ile ekleyin. Bir kez uçtan uca çalıştırıp doğrulayın.

---

### Ö7 — Tekrar üretilebilirlik: veri ve ortam kurulumu belgelenmemiş
**Durum:** ✅ Doğrulandı

- README veri setlerinin **nereden indirileceğini**, Amazon dosyasının hangi varyant olduğunu (`rating_only`, 0-core) ve `amazon_grocery_reviews.csv` adına **yeniden adlandırıldığını** söylemiyor. Linkler yalnızca raporun kaynakçasında var.
- README `.venv` ve `.jdk` klasörlerinin "bu dizinde yaşadığını" söylüyor ([README.md:68](../README.md#L68)), ama ikisi de `.gitignore`'da ([.gitignore](../.gitignore)) ve **nasıl oluşturulacakları anlatılmamış** (`uv sync`, JDK 17'nin indirilip `.jdk/` altına açılması).
- Shell scriptleri yalnızca Linux/macOS'ta çalışıyor (`.venv/bin/python`). Windows için WSL notu yok.

**Çözüm:** Bir `scripts/00_setup.sh` ekleyin (`uv sync`, JDK indirme, klasörlerin oluşturulması). Ayrıca bir `scripts/00_download_data.sh` ya da README'de bir "Data" bölümü olsun: kaynak URL, beklenen dosya adı, beklenen boyut veya satır sayısı, mümkünse SHA-256 değeri.

---

### Ö8 — `user_id` ile partitioning sonraki adımlara fayda sağlamıyor
**Durum:** ✅ Doğrulandı (tasarım)

- FP-Growth `order_id` ile grupluyor ([02_fpgrowth.py:50-51](../scripts/02_fpgrowth.py#L50-L51)). `user_id`'ye göre yazılmış veri bu adımda yine tamamen shuffle edilir.
- ALS veriyi kendi `numUserBlocks` / `numItemBlocks` bloklarına yeniden dağıtıyor ([03_als.py:62](../scripts/03_als.py#L62)), diskteki düzeni kullanmıyor.
- Düz `write.parquet()` partitioning bilgisini dosyaya kaydetmiyor. Bir sonraki okumada Spark bu düzenden habersiz ([K1](#k1--skew-ölçümü-hash-partitionı-değil-okuma-splitlerini-ölçüyor)).

Sonuç olarak proposal'da öne çıkarılan "user_id hash partitioning" stratejisinin performansa ölçülmüş bir katkısı yok.

**Çözüm:** Ya (a) stratejiyi gerçekten kalıcı hale getirin: `df.write.bucketBy(16, "user_id").sortBy("user_id").saveAsTable(...)` ile **bucketing** kullanın ve sonraki `groupBy("user_id")` işlemlerinde shuffle'ın ortadan kalktığını Spark UI'daki fiziksel planda (`Exchange` düğümünün yokluğu) gösterin; ya da (b) FP-Growth tablosunu `order_id` ile bölün ve rapordaki gerekçeyi buna göre düzeltin.

---

### Ö9 — FP-Growth kuralları doğrulanmamış ve "muz" baskın
**Durum:** ✅ Doğrulandı

- [association_rules.csv](../outputs/association_rules.csv) dosyasındaki 30 kuralın **23'ünün sonucu** (*consequent*) muz: 12'si *Bag of Organic Bananas*, 11'i *Banana*. Tüm kurallar tek ürün → tek ürün şeklinde. Bunlar çok popüler ürünlerin doğal bir yan etkisi. Lift bu etkiyi kısmen düzeltiyor ama tamamen değil.
- Kuralların gerçekten **tahmin gücü** olup olmadığı hiç sınanmamış. Kurallar ve sepetler aynı veriden geliyor, ayrı bir test seti yok.
- "Organic affinity" iddiası ([report:211](../report/yzv411_final_report.tex#L211)): organik öncüllü 22 kuralın 18'inin sonucu organik ürün, ama bunun 12'si *Bag of Organic Bananas* kaynaklı. En güçlü kural (*Organic Cilantro → Limes*) ile *Organic Fuji Apple → Banana* ise iddianın tersini gösteriyor. "Overwhelmingly" ifadesi abartılı ve bir kontrol grubuyla (organik olmayan öncüller) kıyaslanmamış.

**Çözüm:** (1) Kuralları `eval_set='prior'` siparişlerden çıkarıp `train` siparişlerinde sınayın: A'yı içeren son sepetlerde B'nin bulunma oranı, B'nin genel oranıyla karşılaştırılsın (**holdout lift**). (2) Ürün düzeyinin yanında **aisle düzeyinde** (reyon) kurallar çıkarın. Rapor `aisles` tablosunu Parquet'e yazıyor ama hiç kullanmıyor. Böylece daha genel ve çok ürünlü kurallar bulunabilir. (3) "Organic affinity" iddiasını bir oranla destekleyin ya da yumuşatın.

---

### Ö10 — Rapor ve sunumdaki sayılar elle yazılmış, şimdiden kaymaya başlamış
**Durum:** ✅ Doğrulandı

- `06_build_pptx.py` bütün sayıları sabit metin olarak içeriyor ([06_build_pptx.py:214-217](../scripts/06_build_pptx.py#L214-L217), [L376-L378](../scripts/06_build_pptx.py#L376-L378)). LaTeX tabloları da elle yazılmış.
- Kaymanın kanıtı: [als_metrics.json](../outputs/als_metrics.json) dosyasında `eval_sec = 15.263`, raporda ise "**16.05** seconds" yazıyor ([report:221](../report/yzv411_final_report.tex#L221)). Rapordaki partition sayısı da ölçülenle aynı değil ([K1](#k1--skew-ölçümü-hash-partitionı-değil-okuma-splitlerini-ölçüyor)).

**Çözüm:** `05_plot_results.py`'nin sonuna JSON/CSV çıktılarından LaTeX tablo dosyaları üreten bir adım ekleyin (`report/tables/*.tex`) ve raporda bunları `\input{tables/als.tex}` ile kullanın. `06_build_pptx.py` de sayıları JSON'dan okusun. Bu, yukarıdaki bulgular düzeltilip her şey yeniden çalıştırıldığında özellikle işe yarar.

---

## 5. 🟡 Minör bulgular

| # | Bulgu | Referans | Önerilen düzeltme |
|---|---|---|---|
| m1 | Amazon sütunları **pozisyonla** seçiliyor (`amazon_cols[0..2]`). Dosyanın sütun sırası değişirse kod sessizce yanlış sütunu okur | [01_etl_parquet.py:119-121](../scripts/01_etl_parquet.py#L119-L121) | Sütunları isimle seçin ve beklenen şemayı `assert {"user_id","parent_asin","rating"} <= set(cols)` ile kontrol edin |
| m2 | `best_cfg` deneylerden önce sabitlenmiş. "best" adı bir seçim kriteri varmış gibi gösteriyor | [02_fpgrowth.py:69](../scripts/02_fpgrowth.py#L69) | `main_cfg` olarak yeniden adlandırın ya da seçim kriterini açıkça tanımlayın (örn. "≥30 kural üreten en yüksek minSupport") |
| m3 | Cold start ile atılan %17'lik test verisi kaynak bazında raporlanmamış. Atılanların çoğu muhtemelen tek yorumlu Amazon kullanıcıları, bu da Amazon RMSE'sini olduğundan **iyimser** gösterir | [03_als.py:64](../scripts/03_als.py#L64), [als_metrics.json](../outputs/als_metrics.json) | Atılan satır sayısını `source` bazında raporlayın |
| m4 | Birim karışıklığı: `get_dir_size_mb` 1024² ile bölüyor, yani sonuç **MiB**. 1,459.2 MiB ≈ 1.43 **GiB** ≈ 1.53 GB | [01_etl_parquet.py:19-23](../scripts/01_etl_parquet.py#L19-L23), [report:62](../report/yzv411_final_report.tex#L62) | "MiB/GiB" yazın ya da 10⁶ ile bölün. >1 GB şartı her iki durumda da sağlanıyor |
| m5 | "**116 frequent items**" ifadesi yanlış: 116, sık **itemset** sayısı | [report:312](../report/yzv411_final_report.tex#L312) | "116 frequent itemsets" olarak düzeltin |
| m6 | Sunumdaki speedup tablosunda sadece **ALS speedup** sütunu var. 4 worker'daki toplam speedup (**1.40×**, yani 2 worker'dan kötü) tabloda görünmüyor | [presentation.tex:238-242](../presentation/yzv411_presentation.tex#L238-L242), [06_build_pptx.py:376-378](../scripts/06_build_pptx.py#L376-L378) | Toplam speedup ve verimlilik sütunlarını da ekleyin. Seçici raporlama izlenimi vermemek önemli |
| m7 | "Many Amazon users have only 1–2 reviews" iddiası hiç ölçülmemiş | [report:243](../report/yzv411_final_report.tex#L243) | Kullanıcı başına yorum sayısı dağılımını (medyan, %90'lık dilim) hesaplayıp ekleyin |
| m8 | `aisles` ve `departments` tablolarında tip dönüşümü yok, ID'ler string olarak yazılıyor | [01_etl_parquet.py:108](../scripts/01_etl_parquet.py#L108) | Diğer tablolar gibi `cast` uygulayın |
| m9 | SparkSession yapılandırması 4 scriptte kopyalanmış. `Window` import'u fonksiyonun içinde. Test ya da veri doğrulama (`assert`) yok | [03_als.py:121](../scripts/03_als.py#L121) | `scripts/common.py` içinde `get_spark(app_name)` fonksiyonu yazın. Kritik değişmezler için assert ekleyin (örn. Instacart ve Amazon ID aralıkları çakışmıyor, `interaction ∈ [1,5]`) |
| m10 | `spark_ui_*workers.json` görüntüleri **iş başlamadan** alınıyor (`coresused: 0`), işin çalıştığına dair kanıt değiller | [04_run_benchmarks.sh:24](../scripts/04_run_benchmarks.sh#L24) | İş çalışırken görüntü alın, ya da event log kullanın ([Ö4](#ö4--benchmark-metodolojisi-sonuçları-kesinleştirmeye-yetmiyor)) |

Ek nit'ler: Proposal'da veri tipi "user review text" olarak geçiyor ama metin hiç kullanılmadı, yalnızca puanlar kullanıldı. Ayrıca rapordaki 47.90M "raw rows" sayısı ([06_build_pptx.py:232](../scripts/06_build_pptx.py#L232)) `orders.csv`'nin 3.42M satırını içermiyor.

---

## 6. Belgeler arası izlenebilirlik

### 6.1 Proposal → Progress → Final

| Proposal'daki taahhüt | Progress | Final | Değerlendirme |
|---|---|---|---|
| >1 GB veri | ✅ | ✅ 1.43 GiB | Tamam ([m4](#5--minör-bulgular) birim notu) |
| CSV → Parquet | ✅ | ✅ | Tamam, ama karşılaştırma sorunlu ([K2](#k2--csv-vs-parquet-karşılaştırması-aynı-veriyi-karşılaştırmıyor)) |
| `user_id` hash partitioning, skew olmaması | ✅ "Spark UI'da kontrol ettik" | ✅ 1.004 | Kanıt geçersiz ([K1](#k1--skew-ölçümü-hash-partitionı-değil-okuma-splitlerini-ölçüyor)), faydası gösterilmemiş ([Ö8](#ö8--user_id-ile-partitioning-sonraki-adımlara-fayda-sağlamıyor)) |
| FP-Growth, support/confidence/lift | 🔄 | ✅ | Tamam, kurallar doğrulanmamış ([Ö9](#ö9--fp-growth-kuralları-doğrulanmamış-ve-muz-baskın)) |
| ALS + RMSE | 🔄 | ✅ (+MAE) | Tamam, ama metodoloji zayıf ([K3](#k3--als-değerlendirmesi-öneri-kalitesi-hakkında-sonuç-çıkarmaya-izin-vermiyor)) |
| Top-5 öneri | planlandı | ✅ | Kişiselleştirilmemiş ([Ö1](#ö1--öneriler-fiilen-kişiselleştirilmemiş)) |
| Single-node vs distributed | — | ⚠️ yalnızca 1/2/4 worker | Tek düğüm baseline'ı yok ([Ö5](#ö5--motivasyon-pandas-yetmez-test-edilmemiş-proposaldaki-tek-düğüm-karşılaştırması-yapılmamış)) |
| Speed-up grafiği | planlandı | ✅ | Tek ölçüm ([Ö4](#ö4--benchmark-metodolojisi-sonuçları-kesinleştirmeye-yetmiyor)) |
| Docker çoklu düğüm | ✅ | ⚠️ Dosya var, ölçümler Docker'sız | Docker yolu doğrulanmamış ([Ö6](#ö6--docker-yolu-büyük-olasılıkla-uçtan-uca-çalışmıyor)) |
| Hadoop HDFS | 🔄 ortak klasörle değiştirildi | Gerekçeli | ✅ Kabul edilebilir sapma |
| Spark UI ekran görüntüleri | planlandı | 1 adet (Master sayfası) | Stage/DAG görüntüsü yok. Shuffle iddiası görsel kanıtla desteklenebilirdi |

### 6.2 Rapor / sunum / çıktı tutarlılığı

| Değer | Çıktı dosyası | Rapor | Sunum | Durum |
|---|---|---|---|---|
| ALS değerlendirme süresi | 15.263 s | 16.05 s | — | ❌ |
| Partition sayısı | 4 | 16 | 16 | ❌ |
| Skew oranı | 1.004 | 1.004 | 1.004 | ✅ sayı aynı, anlamı yanlış ([K1](#k1--skew-ölçümü-hash-partitionı-değil-okuma-splitlerini-ölçüyor)) |
| 4 worker toplam speedup | 1.398 | 1.40× | gösterilmiyor | ⚠️ ([m6](#5--minör-bulgular)) |
| Speedup değerleri (1.46 / 1.49 / 1.66 / 1.48) | Hesapla tutarlı | ✅ | ✅ | ✅ |
| RMSE ve MAE | 1.2386 / 0.8675 | ✅ | ✅ | ✅ |
| FP-Growth deneyleri | [fpgrowth_experiments.csv](../outputs/fpgrowth_experiments.csv) | ✅ | ✅ | ✅ |
| Figürler | md5 aynı (3 klasör) | ✅ | ✅ | ✅ |

---

## 7. Düzeltme ve geliştirme yol haritası

### 7.1 Etki ve efor matrisi

```mermaid
quadrantChart
    title Bulgular - Etki ve Efor
    x-axis Düşük efor --> Yüksek efor
    y-axis Düşük etki --> Yüksek etki
    quadrant-1 Planla
    quadrant-2 HEMEN YAP
    quadrant-3 Fırsat buldukça
    quadrant-4 Gerekirse
    K1 skew: [0.2, 0.85]
    K2 parquet: [0.4, 0.8]
    K3 ALS eval: [0.75, 0.95]
    O1 öneri: [0.45, 0.7]
    O2 formül: [0.1, 0.45]
    O3 hash: [0.35, 0.5]
    O4 benchmark: [0.55, 0.65]
    O5 baseline: [0.4, 0.6]
    O6 docker: [0.3, 0.35]
    O7 kurulum: [0.2, 0.4]
    O9 FP holdout: [0.5, 0.55]
    O10 otomasyon: [0.45, 0.3]
    m5-m7 metin: [0.05, 0.3]
```

### 7.2 Önerilen sıra

```mermaid
flowchart TD
    subgraph P0["Aşama 0: Teslim öncesi, ~1 gün (yeniden çalıştırma gerektirmez)"]
        a1["m5, m6, m7: rapor ve sunum ifadelerini düzelt"]
        a2["Ö10: 16.05 → 15.26, partition sayısını düzelt"]
        a3["Ö1, Ö9: abartılı yorumları yumuşat<br/>('distinct rankings', 'overwhelmingly')"]
        a4["K1, K2: sınırlılıkları dürüstçe yaz"]
        a5["Ö4: Karp–Flatt tablosunu ekle"]
    end
    subgraph P1["Aşama 1: Hızlı ölçüm düzeltmeleri, ~2-3 gün"]
        b1["K1: skew'u yazmadan önce ölç + anahtar skew'u"]
        b2["K2: 1:1 CSV→Parquet, 5 tekrar"]
        b3["K3a: ortalama baseline RMSE + hedefin std'si"]
        b4["Ö2: formülü sadeleştir"]
        b5["Ö3: çakışmayı ölç, tekilleştir"]
        b6["Ö4: 3 tekrar, karışık sıra, event log"]
    end
    subgraph P2["Aşama 2: Metodolojik iyileştirme, ~1 hafta"]
        c1["K3b: zaman bölmesi (prior→train)<br/>implicit ALS + P@10 / NDCG@10"]
        c2["Popülerlik baseline'ı"]
        c3["Ö9: holdout lift, aisle düzeyi kurallar"]
        c4["Ö5: Pandas ve local[1] baseline"]
    end
    subgraph P3["Aşama 3: Mühendislik, opsiyonel"]
        d1["Ö10: tablolar JSON'dan otomatik"]
        d2["Ö6, Ö7: Dockerfile, setup ve download scriptleri"]
        d3["m9: common.py + assert'ler"]
    end
    P0 --> P1 --> P2 --> P3
```

### 7.3 Uzman görüşü: Projeyi bir üst seviyeye taşıyacak fikirler

1. **Instacart'ın asıl görevini çözün: "next basket prediction".** Veri seti bu amaçla yayımlandı: kullanıcının geçmiş siparişlerinden (`prior`) son siparişindeki (`train`) ürünleri tahmin etmek. Bu görev; zaman bölmesini, ranking metriklerini ve hem FP-Growth hem ALS'yi aynı ölçüde karşılaştırmayı tek hamlede sağlar. Örneğin "FP-Growth kurallarıyla önerilen ürünlerin P@10'u" ile "ALS P@10" yan yana konabilir.
2. **Hibrit öneri sistemi kurun.** Bu, FP-Growth ile ALS'nin birbirini tamamlaması demek. Kullanıcının sepetindeki ürünlerden tetiklenen kurallar (o anki bağlam) ALS skorlarıyla (uzun vadeli zevk) basit bir ağırlıklı toplamla birleştirilebilir. Bu, raporun giriş bölümündeki "two complementary tasks" iddiasını somut hale getirir.
3. **Amazon verisini ya amacına uygun kullanın ya da ayırın.** İki veri seti arasında ortak kullanıcı veya ürün olmadığı için birleşik ALS'den bilgi aktarımı beklenmez ([03 dosyası, madde 4](03_KOD_REHBERI_VE_SONUCLAR.md#5-eleştirel-notlar-ne-düzeltildi-ne-açık-kaldı)). Dürüst bir çerçeve: "Amazon verisi ölçeklenme testinin yükünü artırmak için eklendi, modeller kaynak bazında değerlendirildi." Daha iddialı bir alternatif: iki ayrı model eğitip aynı altyapının farklı yoğunluktaki veride nasıl davrandığını karşılaştırmak.
4. **Ölçeklenmeyi iki ayrı eksende ölçün.** **Strong scaling**: veri sabitken worker sayısını artırmak (şu an yapılan). **Weak scaling**: worker başına düşen veri sabitken, örneğin %25, %50 ve %100 veriyle 1, 2 ve 4 worker çalıştırmak. Weak scaling tek makinedeki I/O sınırını çok daha net gösterir.
5. **Spark ayarları ile deney yapın.** Ürün kataloğu küçük olduğu için **broadcast join** (küçük tabloyu her işçiye kopyalayıp shuffle'dan kaçınma) kullanılabilir. Ayrıca **AQE** (*Adaptive Query Execution*, `spark.sql.adaptive.enabled`) açık ve kapalı karşılaştırılabilir, `spark.sql.shuffle.partitions` için 8/32/128 denenebilir. FP-Growth'un `numPartitions` parametresi de ayarlanabilir. Her birinin 4-worker shuffle maliyetine etkisi ölçülürse rapordaki shuffle hipotezi deneysel olarak sınanmış olur.
6. **Hiperparametre araması yapın.** ALS için küçük bir ızgara (`rank` ∈ {10, 32, 64}, `regParam` ∈ {0.01, 0.05, 0.1}) `TrainValidationSplit` ile denenebilir. Bu, `CrossValidator`'dan çok daha ucuz. Sonuçları zaman/doğruluk ödünleşimi grafiği olarak verin.
7. **(Deep Learning bağlantısı, opsiyonel)** Implicit ALS'nin üzerine bir **two-tower model** ya da **Neural Collaborative Filtering** (kullanıcı ve ürün embedding'lerini iç çarpım yerine küçük bir sinir ağıyla birleştiren model) eklemek, projeyi DL dersiyle de ilişkilendirir. Next-basket görevi için sıralı modeller (GRU4Rec, SASRec) doğal bir sonraki adım olur.

---

## 8. Sunum öncesi kontrol listesi

- [x] Rapordaki `repartition(16, ...)` ifadeleri ile ölçülen 4 partition arasındaki fark açıklandı ya da düzeltildi ([K1](#k1--skew-ölçümü-hash-partitionı-değil-okuma-splitlerini-ölçüyor))
- [x] CSV vs Parquet sayılarının "format + özetleme" kazancı olduğu belirtildi ([K2](#k2--csv-vs-parquet-karşılaştırması-aynı-veriyi-karşılaştırmıyor))
- [x] RMSE'nin yanında en azından bir ortalama baseline'ı var ([K3](#k3--als-değerlendirmesi-öneri-kalitesi-hakkında-sonuç-çıkarmaya-izin-vermiyor))
- [x] "Distinct rankings" ifadesi düzeltildi, 25 öneride 7 farklı ürün olduğu kabul edildi ([Ö1](#ö1--öneriler-fiilen-kişiselleştirilmemiş))
- [x] `reorder_count = c − 1` olduğu biliniyor ve formül buna göre anlatılıyor ([Ö2](#ö2--reorder_count-yeni-bilgi-taşımıyor-formül-1--ln2c-ifadesine-indirgeniyor))
- [x] 16.05 → 15.26 düzeltildi, "116 frequent items" → "itemsets" yapıldı ([Ö10](#ö10--rapor-ve-sunumdaki-sayılar-elle-yazılmış-şimdiden-kaymaya-başlamış), [m5](#5--minör-bulgular))
- [x] Sunumdaki speedup tablosuna toplam speedup sütunu eklendi ([m6](#5--minör-bulgular))
- [x] "Neden Pandas değil?" sorusuna dürüst bir cevap hazır ([Ö5](#ö5--motivasyon-pandas-yetmez-test-edilmemiş-proposaldaki-tek-düğüm-karşılaştırması-yapılmamış))
- [x] 4-worker yavaşlaması için Karp–Flatt argümanı hazır ([Ö4](#ö4--benchmark-metodolojisi-sonuçları-kesinleştirmeye-yetmiyor))
- [ ] Pipeline gerçek veriyle yeniden çalıştırıldı, `generated/` içinde kırmızı **??** kalmadı ([bölüm 9.3](#93-sırada-ne-var))
- [ ] Rapor ve sunum derlendi, sayılar ve grafikler gözle kontrol edildi

> Kod ve rapor tarafındaki maddeler `review-fixes` dalında karşılandı. İlk iki madde hâlâ açık: makro ve tabloların gerçek değerleri, pipeline gerçek veriyle çalışınca oluşacak.

---

## 9. Uygulama durumu

Bulgular `review-fixes` dalında ([GitHub](https://github.com/gaffar-dulkadir/yzv411-spark-market-basket/tree/review-fixes)), her biri ayrı bir commit olacak şekilde uygulandı. Durum etiketleri: ✅ uygulandı · 🟡 kısmen · ⏳ açık.

### 9.1 Bulgu → çözüm eşlemesi

| Bulgu | Durum | Çözüm | Nerede |
|---|---|---|---|
| **K1** Skew yanlış yeri ölçüyor | ✅ | Hash partition'lar `persist` + `spark_partition_id()` ile **yazmadan önce** sayılıyor. Read split'ler ayrı dosyada, açık etiketle. Key skew (top-%1 kullanıcı payı, en çok satırlı kullanıcı) eklendi | [01_etl_parquet.py](../scripts/01_etl_parquet.py), [05_plot_results.py](../scripts/05_plot_results.py) · `0317ad9`, `1a2370a` |
| **K2** CSV vs Parquet aynı veriyi karşılaştırmıyor | ✅ | `data/parquet_raw/` içinde bire bir Parquet kopyaları, aynı sorgu, warm-up + 5 tekrar (medyan ± std). Format oranı ve pipeline küçülmesi ayrı raporlanıyor | aynı · `0317ad9` |
| **K3a** RMSE'nin karşılaştırması yok | ✅ | Kaynak bazında ortalama baseline (aynı satırlarda), hedef std'si, cold start oranları | [03_als.py](../scripts/03_als.py) · `57f4374` |
| **K3b** Öneri kalitesi ölçülmüyor | ✅ | Temporal split, next-basket görevi, implicit ALS, iki popülerlik baseline'ı, P/R/NDCG/MAP@10 | [07_als_implicit_ranking.py](../scripts/07_als_implicit_ranking.py) · `fa722a2` |
| **Ö1** Öneriler kişiselleştirilmemiş | ✅ | 200 rastgele kullanıcıda coverage + Jaccard, ≥50 alıcı filtresi, aktivite gruplarından vitrin kullanıcıları | `03_als.py` · `57f4374` |
| **Ö2** `reorder_count` gereksiz | ✅ | Formül `min(5, 1+ln(2c))`. Eşitliği bozan satırlar sayılıp raporlanıyor | `01_etl_parquet.py` · `0317ad9` |
| **Ö3** Amazon hash çakışması / tekrarlar | ✅ | `zipWithIndex` ile çakışmasız ID, eski yöntemin çakışma sayısı raporlanıyor, `(user,item)` tekrarlarının ortalaması alınıyor | aynı |
| **Ö4** Benchmark metodolojisi | ✅ | `REPEATS`=3, karışık sıra, job group'lar, event log, `04b` aşama metrikleri, Karp–Flatt, hata çubukları | [04_run_benchmarks.sh](../scripts/04_run_benchmarks.sh), [04_benchmark_job.py](../scripts/04_benchmark_job.py), [04b_parse_eventlogs.py](../scripts/04b_parse_eventlogs.py), [bench_stats.py](../scripts/bench_stats.py) · `aab4d44`, `1a2370a` |
| **Ö5** Pandas iddiası test edilmemiş | ✅ | Tek makine baseline'ı: yükleme süresi ve belleği, kesin pair kuralları, one-hot boyut tahmini | [08_single_node_baseline.py](../scripts/08_single_node_baseline.py) · `6ddb471` |
| **Ö6** Docker yolu çalışmıyor | ✅ | pandas/numpy içeren özel imaj, compose `build: .`, README'de `--driver-memory 3g` | [Dockerfile](../Dockerfile), [docker-compose.yml](../docker-compose.yml) · `2ceee9c` |
| **Ö7** Tekrar üretilebilirlik | ✅ | Ortam ve veri kurulum scriptleri, adım adım README | [00_setup.sh](../scripts/00_setup.sh), [00_download_data.sh](../scripts/00_download_data.sh), [README.md](../README.md) · `2ceee9c` |
| **Ö8** `user_id` partitioning'in faydası yok | ✅ | Kod değişmedi; rapor faydayı abartmak yerine "yazma görevlerini dengeler, kalıcılık için `bucketBy` gerekir" diyor | [rapor](../report/yzv411_final_report.tex) · `7399082` |
| **Ö9** Kurallar doğrulanmamış, muz baskın | ✅ | Prior→train holdout, aisle düzeyi kurallar, muz ve organik payları ölçülüyor | [02_fpgrowth.py](../scripts/02_fpgrowth.py) · `287ea16` |
| **Ö10** Sayılar elle yazılmış | ✅ | `09` bütün sayıları `generated/metrics.tex` + `tab_*.tex` + `metrics.json` olarak üretiyor; eksik değerler kırmızı ??. Rapor, Beamer ve pptx bunları kullanıyor | [09_export_report_data.py](../scripts/09_export_report_data.py), [06_build_pptx.py](../scripts/06_build_pptx.py) · `3ed6d47`, `7399082`, `57e55bd` |
| **m1** Amazon sütunları konumla | ✅ | İsimle bulunuyor, bulunamazsa açık hata | `01_etl_parquet.py` |
| **m2** `best_cfg` adı | ✅ | `MAIN_CFG` | `02_fpgrowth.py` |
| **m3** Cold start kaynak bazında yok | ✅ | `per_source.*` altında test/değerlendirilen/atılan satırlar | `03_als.py` |
| **m4** MB/MiB karışıklığı | ✅ | Kod ve rapor MiB/GiB kullanıyor | `common.py`, rapor |
| **m5** "116 frequent items" | ✅ | Sayı makrodan geliyor, "itemsets" olarak yazılıyor | rapor |
| **m6** Sunumda toplam speedup yok | ✅ | Toplam speedup ve verimlilik tabloda | Beamer, pptx |
| **m7** "1–2 yorum" iddiası ölçülmemiş | ✅ | Kullanıcı başına yorum sayısı dağılımı (medyan, p90, p99, en fazla 2 yorumlu kullanıcı payı) | `01_etl_parquet.py` |
| **m8** aisles/departments tipsiz | ✅ | `cast` eklendi | aynı |
| **m9** Kopya SparkSession, assert yok | 🟡 | `common.get_spark()` ve paylaşılan yardımcılar eklendi. Değişmezler (ör. reorder eşitliği) sayılıp **uyarı** veriyor, ama işi durduran `assert`'ler ve birim testleri yok | [common.py](../scripts/common.py) · `4a675ad` |
| **m10** UI görüntüsü iş başlamadan | ✅ | Görüntü iş çalışırken Python içinden alınıyor; asıl kanıt event log | `04_benchmark_job.py` |

Yol haritasındaki ([7.3](#73-uzman-görüşü-projeyi-bir-üst-seviyeye-taşıyacak-fikirler)) ek fikirlerden **next-basket görevi** (madde 1) uygulandı. Hibrit öneri, weak scaling, Spark ayar deneyleri, hiperparametre ızgarası ve DL modelleri ⏳ açık.

### 9.2 Nasıl doğrulandı (ve doğrulanmadı)

```mermaid
flowchart LR
    subgraph OK["✅ Yapıldı"]
        a["Bütün Python scriptleri<br/>py_compile"]
        b["04b: sentetik event log<br/>doğru gruplama"]
        c["08: sentetik veri<br/>doğru lift değerleri"]
        d["05/09/06: eski çıktılar ve<br/>sentetik yeni format çıktılarıyla<br/>grafik, makro, tablo, pptx"]
        e["LaTeX: statik kontrol<br/>(input'lar, parantezler, ortamlar,<br/>tablo sütun sayıları)"]
    end
    subgraph NO["⏳ Yapılamadı"]
        f["Spark scriptlerinin gerçek<br/>veriyle çalıştırılması<br/>(yerelde Java/PySpark yok)"]
        g["pdflatex derlemesi"]
    end
```

Eski çıktılarla hesaplanan Karp–Flatt değerleri (toplam 0.35 → 0.62, FP-Growth 0.37 → 0.81, ALS 0.34 → 0.47) bu belgedeki analizle uyumlu.

### 9.3 Sırada ne var?

1. Linux makinede: `00_setup.sh` → `00_download_data.sh` → [README'deki](../README.md) çalıştırma sırası (01, 02, 03, 07 → 04 → 08 → 05 → 09 → 06).
2. `report/generated/metrics.json` içinde `null` kalmadığını ve rapor PDF'inde kırmızı **??** görünmediğini kontrol edin.
3. Rapordaki yorum cümlelerini **yeni sayılara göre** tekrar okuyun. Özellikle: holdout lift'leri, baseline'a göre ALS kazancı, implicit ALS ile personal popularity karşılaştırması, event log'ların gösterdiği darboğaz. Sayılar otomatik güncelleniyor ama yorumlar insan işi.
4. `outputs/` klasöründeki eski çıktıları yenileriyle değiştirip commit'leyin.

---

⬅️ Diğer belgeler: [01 Genel Bakış](01_PROJE_GENEL_BAKIS.md) · [02 Kavramlar](02_KAVRAMLAR_VE_YONTEMLER.md) · [03 Kod Rehberi](03_KOD_REHBERI_VE_SONUCLAR.md)

# Deterministik demo servisi

Bu klasör, eğitim repodaki eşzamanlı örneklerin (goroutine, kanal,
`sync.WaitGroup`, döngü değişkeni yakalama) **tekrar üretilebilir** bir HTTP
servisi altında toplanmış halidir. Amaç: öğrencilerin çalıştırdığında her
seferinde farklı çıktı görmesini engellemek ve örneklerin ne anlattığını
sıralı, sabit bir sonuç listesiyle göstermek.

## Hızlı başlangıç

```bash
# Servisi başlat (varsayılan 127.0.0.1:8080)
go run ./demolar

# Desteklenen örnekler
curl http://127.0.0.1:8080/demolar

# Tek bir örneği çalıştır
curl http://127.0.0.1:8080/demo/kareler-toplami
```

`DEMO_ADRES=127.0.0.1:9090 go run ./demolar` ile adres değiştirilebilir.

## Uç noktalar

| Uç nokta | Açıklama |
| --- | --- |
| `GET /demolar` | Desteklenen demo adlarını sabit sırayla listeler. |
| `GET /demo/{ad}` | Adlı demoyu çalıştırır, deterministik JSON listesi döndürür. |
| Bilinmeyen ad | `404` + `{"durum":"bilinmeyen-demo", ...}` gövdesi. |
| Zaman aşımı | `504` + `{"durum":"zaman-asimi", ...}` gövdesi. |

Başarılı yanıt örneği:

```json
{"durum":"basarili","demo":"kareler-toplami","ogeler":[
  {"konum":0,"etiket":"1^2","deger":1},
  {"konum":1,"etiket":"2^2","deger":4},
  {"konum":2,"etiket":"3^2","deger":9},
  {"konum":3,"etiket":"4^2","deger":16},
  {"konum":4,"etiket":"5^2","deger":25},
  {"konum":5,"etiket":"6^2","deger":36},
  {"konum":6,"etiket":"toplam","deger":91}
]}
```

## Demolar

| Ad | Gösterdiği kavram | Beklenen liste |
| --- | --- | --- |
| `kareler-toplami` | Kareleri eşzamanlı hesapla, kanalla topla, konuma göre sırala | 1, 4, 9, 16, 25, 36, toplam 91 |
| `tumunu-bekle` | `sync.WaitGroup` ile tüm görevlerin bitmesini bekle | görev-1..6, biten-gorev 6 |
| `dongu-degiskeni` | Döngü değişkeninin her turda ayrı yakalanması | yakalanan-0..5, toplam 15 |
| `takilan-gorev` | Zaman aşımının zorla uygulanması (10 sn takılan görev) | her zaman `504` |

## Neden deterministik?

- Her istek kendi dilimini, kanalını ve `WaitGroup`'unu oluşturur; istekler
  arasında paylaşılan değiştirilebilir durum yoktur.
- Sonuç listesi her zaman `konum` alanına göre sıralanır. Goroutine'lerin
  bitiş sırası değişse de dönen baytlar aynı kalır.
- Yanıtta zaman damgası, rastgele kimlik veya çalışma süresi yoktur.
- Her demo `context`'i izler; süre dolduğunda `time.NewTimer` + `select` ile
  hemen çıkar, arka planda iş bırakmaz. Bu yüzden bir zaman aşımı sonraki
  isteklerin sonucunu veya gecikmesini etkilemez.

Servis bir demoyu ayrıca `context.WithTimeout` (varsayılan 700 ms) ile sarar;
demo context'i yok saysa bile üst sınır aşılmaz.

## Doğrulama

Otomatik testler tüm kabul ölçütlerini kodlar:

```bash
go test ./demolar -count=1
```

Uçtan uca doğrulama (gerçek servis süreci + HTTP üzerinden ölçüm):

```bash
go run ./demolar/dogrulama
```

Kontroller:

1. Her demo 50 kez çağrılır; gövdeler bayt bayt aynı olmalıdır.
2. Tek istek P95 ≤ 200 ms, P99 ≤ 400 ms.
3. Takılan demo 1 sn içinde `504` döndürür; sonrasında normal demolar bozulmaz.
4. 20 eşzamanlı farklı istek doğru sonuç döner, P95 ≤ 500 ms.
5. Aynı demo eşzamanlı çağrıldığında gövdeler birbirine karışmaz.
6. Bilinmeyen demo `404` + tanınabilir hata döndürür.

Yarış dedektörüyle:

```bash
go test ./demolar -race -count=1
```

## Not: ornekler/ klasörü

`ornekler/` altındaki özgün `main.go` dosyaları eğitim materyali olarak
bilinçli şekilde "çıplak" bırakılmıştır; bazıları çıktı sırasının değişmesini
veya goroutine'lerin beklenmemesini **göstermek** için yazılmıştır. Tekrar
üretilebilir sürümler burada, `demolar` paketinde yaşar.

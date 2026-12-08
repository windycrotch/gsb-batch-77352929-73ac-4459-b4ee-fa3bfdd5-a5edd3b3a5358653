package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"runtime"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"
)

// beklenenListe her demo için doğru kabul edilen sonuç listesidir.
// Testler hem içeriği hem de alanların sabit sırasını doğrular.
var beklenenListe = map[string][]Oge{
	"kareler-toplami": {
		{Konum: 0, Etiket: "1^2", Deger: 1},
		{Konum: 1, Etiket: "2^2", Deger: 4},
		{Konum: 2, Etiket: "3^2", Deger: 9},
		{Konum: 3, Etiket: "4^2", Deger: 16},
		{Konum: 4, Etiket: "5^2", Deger: 25},
		{Konum: 5, Etiket: "6^2", Deger: 36},
		{Konum: 6, Etiket: "toplam", Deger: 91},
	},
	"tumunu-bekle": {
		{Konum: 0, Etiket: "gorev-1", Deger: 2},
		{Konum: 1, Etiket: "gorev-2", Deger: 4},
		{Konum: 2, Etiket: "gorev-3", Deger: 6},
		{Konum: 3, Etiket: "gorev-4", Deger: 8},
		{Konum: 4, Etiket: "gorev-5", Deger: 10},
		{Konum: 5, Etiket: "gorev-6", Deger: 12},
		{Konum: 6, Etiket: "biten-gorev", Deger: 6},
	},
	"dongu-degiskeni": {
		{Konum: 0, Etiket: "yakalanan-0", Deger: 0},
		{Konum: 1, Etiket: "yakalanan-1", Deger: 1},
		{Konum: 2, Etiket: "yakalanan-2", Deger: 2},
		{Konum: 3, Etiket: "yakalanan-3", Deger: 3},
		{Konum: 4, Etiket: "yakalanan-4", Deger: 4},
		{Konum: 5, Etiket: "yakalanan-5", Deger: 5},
		{Konum: 6, Etiket: "toplam", Deger: 15},
	},
}

// yeniTestSunucusu gerçek HTTP üzerinden ölçüm yapmak için sunucu başlatır.
func yeniTestSunucusu(t *testing.T) (*httptest.Server, *http.Client) {
	t.Helper()
	ts := httptest.NewServer(YeniSunucu(VarsayilanZamanAsimi))
	t.Cleanup(ts.Close)
	return ts, ts.Client()
}

// istek bir demoyu çağırır; gövdeyi ve HTTP kodunu döndürür.
func istek(t *testing.T, c *http.Client, url string) (int, []byte) {
	t.Helper()
	resp, err := c.Get(url)
	if err != nil {
		t.Fatalf("istek başarısız: %v", err)
	}
	defer resp.Body.Close()
	govde, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("gövde okunamadı: %v", err)
	}
	return resp.StatusCode, govde
}

func coz(t *testing.T, govde []byte) yanit {
	t.Helper()
	var y yanit
	if err := json.Unmarshal(govde, &y); err != nil {
		t.Fatalf("JSON çözülemedi: %v\n%s", err, govde)
	}
	return y
}

// TestTekrarEdilebilirCikti aynı demoyu 50 kez çağırır; her yanıt bayt bayt
// aynı olmalı ve beklenen listeyle eşleşmelidir.
func TestTekrarEdilebilirCikti(t *testing.T) {
	ts, c := yeniTestSunucusu(t)

	for ad, beklenen := range beklenenListe {
		for i := 0; i < 50; i++ {
			url := ts.URL + "/demo/" + ad
			kod, govde := istek(t, c, url)
			if kod != http.StatusOK {
				t.Fatalf("%s tur %d: kod %d, gövde %s", ad, i, kod, govde)
			}
			y := coz(t, govde)
			if y.Durum != "basarili" || y.Demo != ad {
				t.Fatalf("%s tur %d: beklenmeyen zarf: %+v", ad, i, y)
			}
			if !ogeEsit(y.Ogeler, beklenen) {
				t.Fatalf("%s tur %d: liste yanlış:\n alınan %+v\n beklenen %+v", ad, i, y.Ogeler, beklenen)
			}
			ilk, _ := json.Marshal(yanit{Durum: "basarili", Demo: ad, Ogeler: beklenen})
			ilk = append(ilk, '\n')
			if string(govde) != string(ilk) {
				t.Fatalf("%s tur %d: baytlar beklenenden farklı:\n alınan %q\n beklenen %q", ad, i, govde, ilk)
			}
		}
	}
}

// TestGecikmeButcesi tek isteklerde P95 <= 200ms, P99 <= 400ms olmalıdır.
func TestGecikmeButcesi(t *testing.T) {
	if testing.Short() {
		t.Skip("kısa modda gecikme ölçümü atlandı")
	}
	ts, c := yeniTestSunucusu(t)

	for ad := range beklenenListe {
		sureler := make([]time.Duration, 0, 50)
		for i := 0; i < 50; i++ {
			basta := time.Now()
			kod, govde := istek(t, c, ts.URL+"/demo/"+ad)
			sureler = append(sureler, time.Since(basta))
			if kod != http.StatusOK {
				t.Fatalf("%s: kod %d", ad, kod)
			}
			if y := coz(t, govde); !ogeEsit(y.Ogeler, beklenenListe[ad]) {
				t.Fatalf("%s: liste yanlış", ad)
			}
		}
		p95, p99 := yuzdelik(sureler, 0.95), yuzdelik(sureler, 0.99)
		t.Logf("%s: p95=%v p99=%v", ad, p95, p99)
		if p95 > 200*time.Millisecond {
			t.Errorf("%s p95 %v, sınır 200ms", ad, p95)
		}
		if p99 > 400*time.Millisecond {
			t.Errorf("%s p99 %v, sınır 400ms", ad, p99)
		}
	}
}

// TestZamanAsimiVeSonrakiIstek takılan demo 1 saniye içinde net bir 504
// döndürmeli; ardından gelen normal istekler doğru ve hızlı olmalıdır.
func TestZamanAsimiVeSonrakiIstek(t *testing.T) {
	ts, c := yeniTestSunucusu(t)

	for i := 0; i < 5; i++ {
		basta := time.Now()
		kod, govde := istek(t, c, ts.URL+"/demo/takilan-gorev")
		gecen := time.Since(basta)
		if gecen > time.Second {
			t.Fatalf("zaman aşımı %v sürdü, sınır 1s", gecen)
		}
		if kod != http.StatusGatewayTimeout {
			t.Fatalf("zaman aşımı kodu %d, beklenen 504", kod)
		}
		y := coz(t, govde)
		if y.Durum != "zaman-asimi" || !strings.Contains(y.Hata, "zaman aşımı") {
			t.Fatalf("zaman aşımı gövdesi tanınmıyor: %+v", y)
		}
	}

	// Art arda zaman aşımlarından sonra normal demolar etkilenmemeli.
	for ad, beklenen := range beklenenListe {
		basta := time.Now()
		kod, govde := istek(t, c, ts.URL+"/demo/"+ad)
		if gecen := time.Since(basta); gecen > 200*time.Millisecond {
			t.Errorf("%s zaman aşımı sonrası %v sürdü", ad, gecen)
		}
		if kod != http.StatusOK {
			t.Fatalf("%s: kod %d", ad, kod)
		}
		if y := coz(t, govde); !ogeEsit(y.Ogeler, beklenen) {
			t.Fatalf("%s: liste bozuldu", ad)
		}
	}
}

// TestEszZamanliFarkliDemolar 20 eşzamanlı çağrı farklı demoları ister;
// hepsi doğru olmalı ve toplam P95 500ms'yi aşmamalıdır.
func TestEszZamanliFarkliDemolar(t *testing.T) {
	ts, c := yeniTestSunucusu(t)

	adlar := make([]string, 0, len(beklenenListe))
	for ad := range beklenenListe {
		adlar = append(adlar, ad)
	}
	sort.Strings(adlar)

	sureler := make([]time.Duration, 0, 20)
	var sureMu sync.Mutex
	var wg sync.WaitGroup
	hatalar := make(chan error, 20)
	for i := 0; i < 20; i++ {
		ad := adlar[i%len(adlar)]
		wg.Add(1)
		go func(ad string) {
			defer wg.Done()
			basta := time.Now()
			resp, err := c.Get(ts.URL + "/demo/" + ad)
			if err != nil {
				hatalar <- err
				return
			}
			defer resp.Body.Close()
			govde, err := io.ReadAll(resp.Body)
			if err != nil {
				hatalar <- err
				return
			}
			sureMu.Lock()
			sureler = append(sureler, time.Since(basta))
			sureMu.Unlock()
			if resp.StatusCode != http.StatusOK {
				hatalar <- fmt.Errorf("%s: kod %d", ad, resp.StatusCode)
				return
			}
			var y yanit
			if err := json.Unmarshal(govde, &y); err != nil {
				hatalar <- err
				return
			}
			if !ogeEsit(y.Ogeler, beklenenListe[ad]) {
				hatalar <- fmt.Errorf("%s: yanlış liste (karışma var)", ad)
			}
		}(ad)
	}
	wg.Wait()
	close(hatalar)
	for err := range hatalar {
		t.Error(err)
	}
	if len(sureler) != 20 {
		t.Fatalf("%d yanıt ölçüldü, 20 bekleniyordu", len(sureler))
	}
	p95 := yuzdelik(sureler, 0.95)
	t.Logf("eşzamanlı 20 istek: p95=%v", p95)
	if p95 > 500*time.Millisecond {
		t.Errorf("eşzamanlı p95 %v, sınır 500ms", p95)
	}
}

// TestAyniDemoEszZamanli aynı demoya 20 eşzamanlı istek atar; tüm gövdeler
// birbirinin aynısı olmalıdır (istekler birbirini kirletmemeli).
func TestAyniDemoEszZamanli(t *testing.T) {
	ts, c := yeniTestSunucusu(t)

	for ad, beklenen := range beklenenListe {
		var mu sync.Mutex
		govdeler := map[string]int{}
		var wg sync.WaitGroup
		for i := 0; i < 20; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				resp, err := c.Get(ts.URL + "/demo/" + ad)
				if err != nil {
					t.Errorf("istek hatası: %v", err)
					return
				}
				defer resp.Body.Close()
				govde, err := io.ReadAll(resp.Body)
				if err != nil {
					t.Errorf("okuma hatası: %v", err)
					return
				}
				mu.Lock()
				govdeler[string(govde)]++
				mu.Unlock()
			}()
		}
		wg.Wait()
		if len(govdeler) != 1 {
			t.Fatalf("%s: %d farklı gövde üretildi (kirletme)", ad, len(govdeler))
		}
		for govde := range govdeler {
			var y yanit
			if err := json.Unmarshal([]byte(govde), &y); err != nil {
				t.Fatalf("%s: çözümleme: %v", ad, err)
			}
			if !ogeEsit(y.Ogeler, beklenen) {
				t.Fatalf("%s: liste yanlış", ad)
			}
		}
	}
}

// TestBilinmeyenDemo tanınmayan ad için 404 ve açık hata gövdesi bekler.
func TestBilinmeyenDemo(t *testing.T) {
	ts, c := yeniTestSunucusu(t)

	kod, govde := istek(t, c, ts.URL+"/demo/olmayan-demo")
	if kod != http.StatusNotFound {
		t.Fatalf("kod %d, beklenen 404", kod)
	}
	y := coz(t, govde)
	if y.Durum != "bilinmeyen-demo" || !strings.Contains(y.Hata, "olmayan-demo") || len(y.Ogeler) != 0 {
		t.Fatalf("tanınmayan hata gövdesi: %+v", y)
	}
}

// TestDemoListesi desteklenen adları sabit sırayla döndürmelidir.
func TestDemoListesi(t *testing.T) {
	ts, c := yeniTestSunucusu(t)

	kod, govde := istek(t, c, ts.URL+"/demolar")
	if kod != http.StatusOK {
		t.Fatalf("kod %d", kod)
	}
	y := coz(t, govde)
	if len(y.Demolar) != 4 || y.Demolar[0] != "kareler-toplami" || y.Demolar[3] != "takilan-gorev" {
		t.Fatalf("demo listesi: %+v", y.Demolar)
	}
}

// TestIptalSizintisi iptal edilen çalıştırmaların arka planda iş bırakmadığını
// doğrudan fonksiyon seviyesinde kontrol eder.
func TestIptalSizintisi(t *testing.T) {
	baslangic := runtime.NumGoroutine()

	for i := 0; i < 200; i++ {
		ctx, iptal := context.WithTimeout(context.Background(), 10*time.Millisecond)
		for _, f := range []demoFunc{karelerToplami, tumunuBekle, donguDegiskeni, takilanGorev} {
			_, _ = f(ctx)
		}
		iptal()
	}

	// Kısa süre tanı, sonra sayı belirgin artmamış olmalı.
	time.Sleep(300 * time.Millisecond)
	sayac := runtime.NumGoroutine()
	t.Logf("goroutine: başlangıç=%d son=%d", baslangic, sayac)
	if sayac > baslangic+20 {
		t.Fatalf("goroutine sızıntısı: %d -> %d", baslangic, sayac)
	}
}

// ---- yardımcılar ----

func ogeEsit(a, b []Oge) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

// yuzdelik sıralı listeden p yüzdelik dilimi döndürür (nearest-rank).
func yuzdelik(sureler []time.Duration, p float64) time.Duration {
	if len(sureler) == 0 {
		return 0
	}
	s := append([]time.Duration(nil), sureler...)
	sort.Slice(s, func(i, j int) bool { return s[i] < s[j] })
	idx := int(float64(len(s))*p + 0.5)
	if idx <= 0 {
		idx = 1
	}
	if idx > len(s) {
		idx = len(s)
	}
	return s[idx-1]
}

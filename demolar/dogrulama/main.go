// Uçtan uca doğrulama aracı.
//
// Gerçek servis sürecini başlatır, ardından HTTP üzerinden tüm kabul
// ölçütlerini kontrol eder ve süreci kapatır. Tüm ölçümler tek bir araçta
// yapıldığı için platformdan bağımsız ve tekrarlanabilirdir.
//
// Kullanım:
//
//	go run ./demolar/dogrulama
//	DEMO_ADRES=127.0.0.1:19090 go run ./demolar/dogrulama
package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"syscall"
	"time"
)

// Demo listesi ve beklenen içerik işaretleri.
var demolar = []string{"kareler-toplami", "tumunu-bekle", "dongu-degiskeni"}

var isaretler = map[string]string{
	"kareler-toplami": `"etiket":"toplam","deger":91`,
	"tumunu-bekle":    `"etiket":"biten-gorev","deger":6`,
	"dongu-degiskeni": `"etiket":"toplam","deger":15`,
}

// zarf doğrulama için yanıtın ilgili alanları.
type zarf struct {
	Durum  string `json:"durum"`
	Demo   string `json:"demo"`
	Hata   string `json:"hata"`
	Ogeler []struct {
		Konum  int    `json:"konum"`
		Etiket string `json:"etiket"`
		Deger  int    `json:"deger"`
	} `json:"ogeler"`
}

type olcum struct {
	kod   int
	govde []byte
	sure  time.Duration
}

var basarisiz bool

func hata(format string, args ...any) {
	basarisiz = true
	fmt.Printf("  HATA: "+format+"\n", args...)
}

func main() {
	adres := os.Getenv("DEMO_ADRES")
	if adres == "" {
		adres = "127.0.0.1:18080"
	}
	taban := "http://" + adres

	// Servis ikilisini geçici klasöre derle.
	gecici, err := os.MkdirTemp("", "demo-dogrulama-*")
	if err != nil {
		fmt.Println("geçici klasör oluşturulamadı:", err)
		os.Exit(1)
	}
	defer os.RemoveAll(gecici)

	ikili := filepath.Join(gecici, "demo-servisi")
	if strings.HasSuffix(strings.ToLower(os.Getenv("OS")), "windows") || filepath.Separator == '\\' {
		ikili += ".exe"
	}

	derle := exec.Command("go", "build", "-o", ikili, "./demolar")
	derle.Stdout, derle.Stderr = os.Stdout, os.Stderr
	if err := derle.Run(); err != nil {
		fmt.Println("DERLEME BASARISIZ:", err)
		os.Exit(1)
	}

	// Sunucuyu başlat; DEMO_ADRES ile aynı adresi kullan.
	ctx, durdur := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer durdur()

	komut := exec.CommandContext(ctx, ikili)
	komut.Env = append(os.Environ(), "DEMO_ADRES="+adres)
	komut.Stdout, komut.Stderr = os.Stdout, os.Stderr
	if err := komut.Start(); err != nil {
		fmt.Println("SUNUCU BASLATILAMADI:", err)
		os.Exit(1)
	}
	defer func() {
		_ = komut.Process.Kill()
		_ = komut.Wait()
	}()

	if !hazirBekle(taban, 5*time.Second) {
		fmt.Println("SUNUCU HAZIR OLMADI")
		os.Exit(1)
	}

	istemci := &http.Client{Timeout: 10 * time.Second}

	fmt.Println("== 1) Tekrarlanabilirlik: her demo 50 kez ==")
	temelOzet := map[string]string{}
	for _, ad := range demolar {
		o := iste(istemci, taban+"/demo/"+ad)
		if o.kod != http.StatusOK {
			hata("%s: ilk istek kodu %d", ad, o.kod)
			continue
		}
		if !strings.Contains(string(o.govde), isaretler[ad]) {
			hata("%s: beklenen içerik yok: %s", ad, o.govde)
		}
		if !strings.Contains(string(o.govde), `"durum":"basarili"`) {
			hata("%s: başarılı zarfı yok", ad)
		}
		temelOzet[ad] = ozet(o.govde)
		farkli := 0
		for i := 0; i < 50; i++ {
			r := iste(istemci, taban+"/demo/"+ad)
			if ozet(r.govde) != temelOzet[ad] {
				farkli++
			}
		}
		if farkli == 0 {
			fmt.Printf("  %s: 50/50 bayt bayt aynı\n", ad)
		} else {
			hata("%s: 50 tekrarda %d farklı gövde", ad, farkli)
		}
	}

	fmt.Println("== 2) Gecikme bütçesi: 50 istek, P95 <= 200 ms / P99 <= 400 ms ==")
	for _, ad := range demolar {
		var sureler []time.Duration
		for i := 0; i < 50; i++ {
			r := iste(istemci, taban+"/demo/"+ad)
			sureler = append(sureler, r.sure)
			if r.kod != http.StatusOK {
				hata("%s: kod %d", ad, r.kod)
			}
		}
		p95, p99 := yuzdelik(sureler, 0.95), yuzdelik(sureler, 0.99)
		fmt.Printf("  %s: p95=%v p99=%v\n", ad, p95.Round(time.Microsecond), p99.Round(time.Microsecond))
		if p95 > 200*time.Millisecond {
			hata("%s: p95 %v > 200 ms", ad, p95)
		}
		if p99 > 400*time.Millisecond {
			hata("%s: p99 %v > 400 ms", ad, p99)
		}
	}

	fmt.Println("== 3) Zaman aşımı: takılan demo 1 sn içinde 504, ardından normal demo ==")
	for i := 0; i < 3; i++ {
		r := iste(istemci, taban+"/demo/takilan-gorev")
		if r.kod != http.StatusGatewayTimeout {
			hata("takilan-gorev: kod %d, beklenen 504", r.kod)
		}
		if !strings.Contains(string(r.govde), `"durum":"zaman-asimi"`) {
			hata("takilan-gorev: tanınabilir hata gövdesi yok: %s", r.govde)
		}
		if r.sure >= time.Second {
			hata("takilan-gorev: %v >= 1 sn", r.sure)
		}
	}
	fmt.Println("  takilan-gorev: 3/3 kez 504 ve 1 sn altında")
	for _, ad := range demolar {
		r := iste(istemci, taban+"/demo/"+ad)
		if r.kod != http.StatusOK {
			hata("%s: zaman aşımı sonrası kod %d", ad, r.kod)
		}
		if ozet(r.govde) != temelOzet[ad] {
			hata("%s: zaman aşımı sonrası gövde değişti", ad)
		}
		if r.sure > 200*time.Millisecond {
			hata("%s: zaman aşımı sonrası %v > 200 ms", ad, r.sure)
		}
	}
	fmt.Println("  zaman aşımı sonrası tüm demolar doğru ve hızlı")

	fmt.Println("== 4) Eş zamanlılık: 20 farklı istek, P95 <= 500 ms ==")
	var wg sync.WaitGroup
	var mu sync.Mutex
	var pSureler []time.Duration
	for i := 0; i < 20; i++ {
		ad := demolar[i%len(demolar)]
		wg.Add(1)
		go func(i int, ad string) {
			defer wg.Done()
			r := iste(istemci, taban+"/demo/"+ad)
			mu.Lock()
			pSureler = append(pSureler, r.sure)
			mu.Unlock()
			if r.kod != http.StatusOK {
				hata("paralel %d (%s): kod %d", i, ad, r.kod)
			}
			if ozet(r.govde) != temelOzet[ad] {
				hata("paralel %d (%s): gövde karıştı", i, ad)
			}
		}(i, ad)
	}
	wg.Wait()
	p95 := yuzdelik(pSureler, 0.95)
	fmt.Printf("  eş zamanlı 20 istek: p95=%v\n", p95.Round(time.Microsecond))
	if p95 > 500*time.Millisecond {
		hata("eş zamanlı p95 %v > 500 ms", p95)
	}

	fmt.Println("== 5) Aynı demo eş zamanlı: gövdeler aynı olmalı ==")
	for _, ad := range demolar {
		ozetler := map[string]bool{}
		var w2 sync.WaitGroup
		var m2 sync.Mutex
		for i := 0; i < 20; i++ {
			w2.Add(1)
			go func() {
				defer w2.Done()
				r := iste(istemci, taban+"/demo/"+ad)
				m2.Lock()
				ozetler[ozet(r.govde)] = true
				m2.Unlock()
			}()
		}
		w2.Wait()
		if len(ozetler) == 1 {
			fmt.Printf("  %s: 20/20 aynı gövde\n", ad)
		} else {
			hata("%s: %d farklı gövde", ad, len(ozetler))
		}
	}

	fmt.Println("== 6) Bilinmeyen demo: 404 ve tanınabilir hata ==")
	r := iste(istemci, taban+"/demo/olmayan-demo")
	if r.kod != http.StatusNotFound {
		hata("bilinmeyen demo kodu %d, beklenen 404", r.kod)
	}
	if !strings.Contains(string(r.govde), `"durum":"bilinmeyen-demo"`) {
		hata("bilinmeyen demo hata gövdesi yok: %s", r.govde)
	}
	if !strings.Contains(string(r.govde), "olmayan-demo") {
		hata("bilinmeyen demo adı gövdede yok")
	}
	var z zarf
	_ = json.Unmarshal(r.govde, &z)
	if len(z.Ogeler) != 0 {
		hata("bilinmeyen demo boş olmayan liste döndürdü")
	}
	fmt.Println("  bilinmeyen demo: 404, açık hata gövdesi")

	if basarisiz {
		fmt.Println("SONUÇ: BAŞARISIZ")
		os.Exit(1)
	}
	fmt.Println("SONUÇ: TÜM KONTROLLER GEÇTİ")
}

func iste(c *http.Client, url string) olcum {
	basla := time.Now()
	resp, err := c.Get(url)
	if err != nil {
		return olcum{kod: 0, govde: []byte(err.Error()), sure: time.Since(basla)}
	}
	defer resp.Body.Close()
	govde, err := io.ReadAll(resp.Body)
	if err != nil {
		return olcum{kod: 0, govde: []byte(err.Error()), sure: time.Since(basla)}
	}
	return olcum{kod: resp.StatusCode, govde: govde, sure: time.Since(basla)}
}

func ozet(b []byte) string {
	h := sha256.Sum256(bytes.TrimSpace(b))
	return hex.EncodeToString(h[:])
}

// hazirBekle /demolar uç noktası yanıt verene kadar bekler.
func hazirBekle(taban string, sinir time.Duration) bool {
	bitis := time.Now().Add(sinir)
	istemci := &http.Client{Timeout: 500 * time.Millisecond}
	for time.Now().Before(bitis) {
		resp, err := istemci.Get(taban + "/demolar")
		if err == nil {
			resp.Body.Close()
			return true
		}
		time.Sleep(100 * time.Millisecond)
	}
	// Dinleyicinin gerçekten açılıp açılmadığını son bir kez dene.
	_, err := net.DialTimeout("tcp", strings.TrimPrefix(taban, "http://"), 500*time.Millisecond)
	return err == nil
}

// yuzdelik nearest-rank yöntemiyle p dilimini döndürür.
func yuzdelik(sureler []time.Duration, p float64) time.Duration {
	if len(sureler) == 0 {
		return 0
	}
	s := append([]time.Duration(nil), sureler...)
	sort.Slice(s, func(i, j int) bool { return s[i] < s[j] })
	i := int(float64(len(s))*p + 0.5)
	if i <= 0 {
		i = 1
	}
	if i > len(s) {
		i = len(s)
	}
	return s[i-1]
}

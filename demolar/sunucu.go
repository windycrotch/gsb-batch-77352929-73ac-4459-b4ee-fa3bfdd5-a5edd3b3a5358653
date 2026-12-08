// Demo servisinin HTTP katmanı ve çalıştırma çerçevesi.
//
// Tasarım ilkeleri:
//   - Her istek kendi çalıştırma durumunu (slice, kanal, WaitGroup) oluşturur;
//     istekler arasında paylaşılan değiştirilebilir durum yoktur.
//   - Her demo context'e duyarlıdır: süre dolunca çalışan goroutine'ler
//     ctx.Done() üzerinden hemen çıkar, arka planda iş bırakmaz.
//   - Sonuç listesi her zaman "konum" alanına göre sıralanır; böylece aynı
//     demo her çalıştırmada bayt bayt aynı JSON'u üretir.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"time"
)

// VarsayilanZamanAsimi tek bir demo çalıştırması için üst sınırdır.
// Gereksinim en fazla 1 saniyedir; marj bırakmak için 700 ms seçildi.
const VarsayilanZamanAsimi = 700 * time.Millisecond

var (
	// ErrZamanAsimi süre dolduğunda dönen ve HTTP 504'e eşlenen hatadır.
	ErrZamanAsimi = errors.New("demo zaman aşımına uğradı")
)

// Oge sonuç listesindeki tek bir satırdır. Alanlar sabit sırada JSON'a yazılır.
type Oge struct {
	Konum  int    `json:"konum"`  // listedeki sıra; deterministik sıralamanın anahtarı
	Etiket string `json:"etiket"` // okunabilir ad
	Deger  int    `json:"deger"`  // hesaplanan değer
}

// yanit başarı, hata ve demo listesi için ortak JSON zarfıdır.
// Başarı yanıtında yalnızca durum, demo ve ogeler alanları yazılır.
type yanit struct {
	Durum   string   `json:"durum"`
	Demo    string   `json:"demo,omitempty"`
	Hata    string   `json:"hata,omitempty"`
	Demolar []string `json:"demolar,omitempty"`
	Ogeler  []Oge    `json:"ogeler,omitempty"`
}

// demoFunc bir demoyu çalıştırır. Süre dolduğunda ctx.Err() döndürmelidir.
type demoFunc func(context.Context) ([]Oge, error)

// Sunucu demo kayıt defterini ve HTTP yönlendirmesini tutar.
// Alanlar kurulumdan sonra yalnızca okunur; istekler arasında paylaşılmaz.
type Sunucu struct {
	zamanAsimi time.Duration
	demolar    map[string]demoFunc
	adlar      []string // /demolar yanıtındaki sabit sıra
	mux        *http.ServeMux
}

// YeniSunucu servisi kurar. zamanAsimi <= 0 ise varsayılan kullanılır.
func YeniSunucu(zamanAsimi time.Duration) *Sunucu {
	if zamanAsimi <= 0 {
		zamanAsimi = VarsayilanZamanAsimi
	}

	s := &Sunucu{zamanAsimi: zamanAsimi}
	// Demo adları ASCII ve sabittir; bilinmeyen ad 404 ile açıkça reddedilir.
	s.demolar = map[string]demoFunc{
		"kareler-toplami": karelerToplami,
		"tumunu-bekle":    tumunuBekle,
		"dongu-degiskeni": donguDegiskeni,
		"takilan-gorev":   takilanGorev,
	}
	s.adlar = []string{
		"kareler-toplami",
		"tumunu-bekle",
		"dongu-degiskeni",
		"takilan-gorev",
	}

	mux := http.NewServeMux()
	mux.HandleFunc("GET /demolar", s.demolarListesi)
	mux.HandleFunc("GET /demo/{ad}", s.demoCalistir)
	s.mux = mux
	return s
}

// ServeHTTP Sunucu'yu http.Handler olarak kullanılabilir yapar.
func (s *Sunucu) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	s.mux.ServeHTTP(w, r)
}

// demolarListesi desteklenen adları sabit sırayla döndürür.
func (s *Sunucu) demolarListesi(w http.ResponseWriter, r *http.Request) {
	s.yazJSON(w, http.StatusOK, yanit{Durum: "basarili", Demolar: s.adlar})
}

// demoCalistir istenen demoyu izole bir çalıştırmada koşar ve sonucu yazar.
func (s *Sunucu) demoCalistir(w http.ResponseWriter, r *http.Request) {
	ad := r.PathValue("ad")
	calistir, varMi := s.demolar[ad]
	if !varMi {
		// Boş liste değil, tanınabilir bir hata gövdesi döner.
		s.yazJSON(w, http.StatusNotFound, yanit{
			Durum: "bilinmeyen-demo",
			Demo:  ad,
			Hata:  "bilinmeyen demo adı: " + ad,
		})
		return
	}

	ogeler, err := s.calistir(r.Context(), calistir)
	if err != nil {
		switch {
		case errors.Is(err, ErrZamanAsimi):
			s.yazJSON(w, http.StatusGatewayTimeout, yanit{
				Durum: "zaman-asimi",
				Demo:  ad,
				Hata:  ErrZamanAsimi.Error(),
			})
		case errors.Is(err, context.Canceled):
			// İstemci bağlantıyı kopardı; yanıt çoğu zaman ulaşmaz.
			s.yazJSON(w, http.StatusRequestTimeout, yanit{
				Durum: "istek-iptal",
				Demo:  ad,
				Hata:  err.Error(),
			})
		default:
			s.yazJSON(w, http.StatusInternalServerError, yanit{
				Durum: "ic-hata",
				Demo:  ad,
				Hata:  err.Error(),
			})
		}
		return
	}

	s.yazJSON(w, http.StatusOK, yanit{Durum: "basarili", Demo: ad, Ogeler: ogeler})
}

// calistirmaSonucu demo goroutine'inden ana goroutine'e taşınan sonuçtur.
type calistirmaSonucu struct {
	ogeler []Oge
	err    error
}

// calistir demoyu ayrı bir goroutine'de koşar ve zaman aşımını zorla uygular.
// Demo context'i yok saysa bile üst sınır aşılmaz; kanal tamponlu olduğu için
// geride kalan goroutine engellenmeden sonucunu bırakıp çıkar.
func (s *Sunucu) calistir(ebeveyn context.Context, f demoFunc) ([]Oge, error) {
	ctx, iptal := context.WithTimeout(ebeveyn, s.zamanAsimi)
	defer iptal()

	sonuc := make(chan calistirmaSonucu, 1)
	go func() {
		// Bir demo paniklerse tüm servisi düşürmemeli; hatayı yanıta çevir.
		defer func() {
			if r := recover(); r != nil {
				sonuc <- calistirmaSonucu{err: fmt.Errorf("demo panikledi: %v", r)}
			}
		}()
		ogeler, err := f(ctx)
		sonuc <- calistirmaSonucu{ogeler: ogeler, err: err}
	}()

	select {
	case r := <-sonuc:
		if r.err != nil {
			// Demo kendi içinde süre aşımını bildirdiyse aynı hataya eşle.
			if errors.Is(r.err, context.DeadlineExceeded) {
				return nil, ErrZamanAsimi
			}
			return nil, r.err
		}
		return r.ogeler, nil
	case <-ctx.Done():
		if errors.Is(ctx.Err(), context.DeadlineExceeded) {
			return nil, ErrZamanAsimi
		}
		return nil, ctx.Err()
	}
}

// yazJSON gövdeyi tek seferde, sabit alan sırasıyla yazar.
// Zaman damgası, rastgele kimlik veya çalışma süresi eklenmez; bu yüzden
// aynı demo için üretilen baytlar tekrarlar arasında aynıdır.
func (s *Sunucu) yazJSON(w http.ResponseWriter, kod int, y yanit) {
	govde, err := json.Marshal(y)
	if err != nil {
		http.Error(w, "JSON kodlanamadı", http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(kod)
	_, _ = w.Write(append(govde, '\n'))
}

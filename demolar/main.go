// Çalıştırılabilir demo servisi giriş noktası.
//
//	Başlat:   go run ./demolar
//	Adres:    http://localhost:8080 (DEMO_ADRES ortam değişkeniyle değiştirilebilir)
//
// Uç noktalar:
//
//	GET /demolar        desteklenen demo adlarını listeler
//	GET /demo/{ad}      adlı demoyu çalıştırır, deterministik sonuç listesi döner
package main

import (
	"context"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"
)

func main() {
	adres := os.Getenv("DEMO_ADRES")
	if adres == "" {
		adres = "127.0.0.1:8080"
	}

	// Okuma ve yazma zaman aşımı, demo süre sınırını aşan istekleri de keser.
	dinleyici, err := net.Listen("tcp", adres)
	if err != nil {
		log.Fatalf("adres dinlenemedi: %v", err)
	}

	sunucu := &http.Server{
		Handler:           YeniSunucu(VarsayilanZamanAsimi),
		ReadHeaderTimeout: 2 * time.Second,
		ReadTimeout:       5 * time.Second,
		WriteTimeout:      5 * time.Second,
	}

	// İlk isteği beklemeden kapanmayı desteklemek için sinyal yakalanır.
	ktx, durdur := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer durdur()

	go func() {
		<-ktx.Done()
		// Çalışan isteklerin bitmesi için kısa bir mühlet tanınır.
		kapanis, iptal := context.WithTimeout(context.Background(), 2*time.Second)
		defer iptal()
		_ = sunucu.Shutdown(kapanis)
	}()

	log.Printf("demo servisi dinliyor: http://%s", dinleyici.Addr())
	if err := sunucu.Serve(dinleyici); err != nil && err != http.ErrServerClosed {
		log.Fatalf("sunucu durdu: %v", err)
	}
}

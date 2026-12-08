// Eşzamanlı örneklerin tekrar üretilebilir sürümleri.
//
// Ortak kural: her goroutine ctx.Done()'u izler; süre dolduğunda beklemeden
// çıkar. Sonuçlar "konum" alanına göre birleştirilir, böylece goroutine'lerin
// bitiş sırası değişse de dönen liste aynı kalır.
package main

import (
	"context"
	"fmt"
	"sort"
	"sync"
	"time"
)

// bekle süre kadar bekler; context iptal edilirse false döner.
// time.Sleep yerine seçilebilir zamanlayıcı kullanılır ki iptal anında çıkılsın.
func bekle(ctx context.Context, sure time.Duration) bool {
	if sure <= 0 {
		return ctx.Err() == nil
	}
	zamanlayici := time.NewTimer(sure)
	defer zamanlayici.Stop()
	select {
	case <-zamanlayici.C:
		return true
	case <-ctx.Done():
		return false
	}
}

// karelerToplami: 1..6 sayılarının karelerini eşzamanlı hesaplar, kanalla
// toplar ve listeyi konuma göre sıralar. Beklenen liste her zaman:
// 1, 4, 9, 16, 25, 36 ve toplam 91.
func karelerToplami(ctx context.Context) ([]Oge, error) {
	const adet = 6
	kanal := make(chan Oge, adet)

	for n := 1; n <= adet; n++ {
		go func(n int) {
			// Farklı gecikmeler bitiş sırasını karıştırır; sıralama sonra düzeltir.
			if !bekle(ctx, time.Duration(n)*time.Millisecond) {
				return
			}
			oge := Oge{Konum: n - 1, Etiket: fmt.Sprintf("%d^2", n), Deger: n * n}
			select {
			case kanal <- oge:
			case <-ctx.Done():
			}
		}(n)
	}

	ogeler := make([]Oge, 0, adet+1)
	toplam := 0
	for i := 0; i < adet; i++ {
		select {
		case oge := <-kanal:
			toplam += oge.Deger
			ogeler = append(ogeler, oge)
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	// Kanaldan geliş sırası rastgele olabilir; konuma göre sabitle.
	sort.Slice(ogeler, func(i, j int) bool { return ogeler[i].Konum < ogeler[j].Konum })
	ogeler = append(ogeler, Oge{Konum: adet, Etiket: "toplam", Deger: toplam})
	return ogeler, nil
}

// tumunuBekle: WaitGroup ile tüm görevlerin bitmesini bekler. Görevler farklı
// sürelerde bittiği için bitiş sırası değişkendir; yine de her görev kendi
// konumuna yazdığından dönen liste deterministiktir.
func tumunuBekle(ctx context.Context) ([]Oge, error) {
	const adet = 6
	var wg sync.WaitGroup
	ogeler := make([]Oge, adet)

	for i := 0; i < adet; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			// Erken başlayan görev daha uzun bekler: bitiş sırası tersine döner.
			if !bekle(ctx, time.Duration(adet-i)*time.Millisecond) {
				return
			}
			ogeler[i] = Oge{Konum: i, Etiket: fmt.Sprintf("gorev-%d", i+1), Deger: 2 * (i + 1)}
		}(i)
	}

	bitti := make(chan struct{})
	go func() {
		wg.Wait()
		close(bitti)
	}()

	select {
	case <-bitti:
	case <-ctx.Done():
		return nil, ctx.Err()
	}

	ogeler = append(ogeler, Oge{Konum: adet, Etiket: "biten-gorev", Deger: adet})
	return ogeler, nil
}

// donguDegiskeni: döngü değişkeninin her turda ayrı bir değer olarak
// yakalandığını gösterir. i := i satırı Go 1.22 öncesinde de doğru davranışı
// garanti eder; sonuç listesi yakalanan değerlerin kendisidir.
func donguDegiskeni(ctx context.Context) ([]Oge, error) {
	const adet = 6
	var wg sync.WaitGroup
	ogeler := make([]Oge, adet)

	for i := 0; i < adet; i++ {
		i := i // her tur için ayrı değişken; goroutine bunu yakalar
		wg.Add(1)
		go func() {
			defer wg.Done()
			if !bekle(ctx, time.Duration(i+1)*time.Millisecond) {
				return
			}
			ogeler[i] = Oge{Konum: i, Etiket: fmt.Sprintf("yakalanan-%d", i), Deger: i}
		}()
	}

	bitti := make(chan struct{})
	go func() {
		wg.Wait()
		close(bitti)
	}()

	select {
	case <-bitti:
	case <-ctx.Done():
		return nil, ctx.Err()
	}

	toplam := 0
	for _, oge := range ogeler {
		toplam += oge.Deger
	}
	ogeler = append(ogeler, Oge{Konum: adet, Etiket: "toplam", Deger: toplam})
	return ogeler, nil
}

// takilanGorev: kasıtlı olarak uzun süren (10 sn) bir görev içerir. Servis
// varsayılan 700 ms sınırında bu çalıştırmayı bırakır. Goroutine ctx.Done()
// ile hemen çıktığı için geride iş kalmaz ve sonraki istekler etkilenmez.
func takilanGorev(ctx context.Context) ([]Oge, error) {
	zamanlayici := time.NewTimer(10 * time.Second)
	defer zamanlayici.Stop()
	select {
	case <-ctx.Done():
		// İptal anında çık; zamanlayıcı durduruldu, arka planda iş kalmadı.
		return nil, ctx.Err()
	case <-zamanlayici.C:
		// Servis sınırı (700 ms) bu dala ulaşmadan çok önce iptal eder.
		return []Oge{{Konum: 0, Etiket: "takilan-gorev", Deger: 0}}, nil
	}
}

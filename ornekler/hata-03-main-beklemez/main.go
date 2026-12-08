// Konu: README.md, 3. main'in goroutine'leri beklemeyeceğini unutmak
// Çalıştırmak için: go run ./ornekler/hata-03-main-beklemez
package main // çalıştırılabilir program

import ( // kullanılan paketler
	"fmt"  // yazdırma
	"sync" // WaitGroup için
) // import sonu

func main() { // program buradan başlar
	var wg sync.WaitGroup     // bekleme sayacı
	for i := 1; i <= 3; i++ { // üç goroutine başlat
		wg.Add(1)        // bir goroutine bekleneceğini bildir
		go func(n int) { // goroutine başlat
			defer wg.Done()           // iş bitince sayacı bir azalt
			fmt.Println("merhaba", n) // asıl iş
		}(i) // sıra numarasını gönder
	} // for sonu
	wg.Wait()                                // sayaç sıfırlanana kadar bekle, bu satır silinirse çıktı görünmeyebilir
	fmt.Println("✅ tüm goroutine'ler bitti") // artık güvenle bitebilir
} // main sonu

package main

import (
	"log"
	"time"

	"github.com/IBM/sarama"
	"github.com/rasadov/EcommerceAPI/order/config"
	"github.com/rasadov/EcommerceAPI/order/internal"
	"github.com/tinrab/retry"
	"gorm.io/driver/postgres"
	"gorm.io/gorm"
)

func main() {
	var repository internal.Repository
	var db *gorm.DB

	producer, err := sarama.NewAsyncProducer([]string{config.BootstrapServers}, nil)
	if err != nil {
		log.Println(err)
	}
	defer func(producer sarama.AsyncProducer) {
		err := producer.Close()
		if err != nil {
			log.Println(err)
		}
	}(producer)

	retry.ForeverSleep(2*time.Second, func(_ int) (err error) {
		db, err = gorm.Open(postgres.Open(config.DatabaseUrl), &gorm.Config{})
		if err != nil {
			log.Println(err)
			return err
		}
		repository, err = internal.NewPostgresRepository(db)
		if err != nil {
			log.Println(err)
		}
		return
	})
	defer repository.Close()
	log.Println("Listening on port 8080...")
	service := internal.NewOrderService(repository, producer)

	// Terminal-guarded payment status reconciliation over the orders table.
	reconciler := internal.NewPaymentStatusReconciler(internal.NewGormOrderStatusStore(db))
	log.Fatal(internal.ListenGRPCWithReconciler(service, config.AccountUrl, config.ProductUrl, 8080, reconciler))
}
